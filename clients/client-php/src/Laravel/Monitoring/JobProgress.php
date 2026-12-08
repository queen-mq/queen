<?php

namespace Queen\Laravel\Monitoring;

use Closure;
use Illuminate\Support\Str;
use Queen\Exceptions\HttpException;
use Queen\Laravel\Queue\QueenJob;
use WeakMap;

final class JobProgress
{
    private const PREFIX = 'progress/v1/';
    private const TTL_SECONDS = 86400;

    /** Latest absolute checkpoint and last publication time, scoped to the delivery. */
    private WeakMap $checkpoints;

    public function __construct(private Closure $writer, private Closure $reader, private string $namespace)
    {
        $this->checkpoints = new WeakMap();
    }

    public function find(string $uuid): ?array
    {
        $queen = ($this->reader)();
        $key = self::PREFIX . $uuid;
        try {
            $page = $queen->admin()->listKv($this->namespace, ['prefix' => $key, 'limit' => 1]);
            $rows = $page['rows'] ?? null;
            if (!is_array($rows)) {
                throw new \UnexpectedValueException('Invalid Queen KV list response.');
            }
            if (($rows[0]['key'] ?? null) !== $key) {
                return null;
            }
            $value = $rows[0]['value'] ?? null;
        } catch (HttpException $exception) {
            if (!in_array($exception->statusCode, [403, 404], true)) {
                throw $exception;
            }
            $row = $queen->kv()->get($this->namespace, $key);
            if (($row['found'] ?? null) === false) {
                return null;
            }
            $value = $row['value'] ?? null;
        }

        if (!is_array($value) || !is_string($value['class'] ?? null)
            || !is_string($value['queue'] ?? null) || !is_int($value['attempt'] ?? null)
            || !is_string($value['updated_at'] ?? null)
            || !in_array($value['status'] ?? null, ['queued', 'running', 'retrying', 'completed', 'failed'], true)
            || !is_int($value['processed'] ?? 0) || !is_int($value['total'] ?? 0)
            || !is_string($value['phase'] ?? '')) {
            throw new \UnexpectedValueException('Invalid Queen job progress record.');
        }

        $updated = strtotime($value['updated_at']);
        if ($updated === false) {
            throw new \UnexpectedValueException('Invalid Queen job progress timestamp.');
        }
        $value['age_seconds'] = max(0, time() - $updated);

        return $value + ['processed' => null, 'total' => null, 'phase' => null];
    }

    public function queued(array $payload, string $queue): void
    {
        $this->write($payload, $queue, 0, 'queued', []);
    }

    public function report(QueenJob $job, int $processed, ?int $total, ?string $phase): void
    {
        if ($processed < 0 || ($total !== null && $total < $processed)) {
            throw new \InvalidArgumentException('Processed must be nonnegative and within the supplied total.');
        }

        $now = hrtime(true);
        $last = $this->checkpoints[$job]['published'] ?? null;
        $checkpoint = ['processed' => $processed, 'total' => $total, 'phase' => mb_strcut($phase ?? '', 0, 255)];
        $publish = $last === null || $now - $last >= 1_000_000_000;
        $this->checkpoints[$job] = ['published' => $publish ? $now : $last, 'value' => $checkpoint];
        if ($publish) {
            $this->record($job, 'running');
        }
    }

    public function record(QueenJob $job, string $status): void
    {
        $this->write($job->payload(), $job->getQueue(), $job->attempts(), $status, $this->checkpoints[$job]['value'] ?? []);
    }

    private function write(array $payload, string $queue, int $attempt, string $status, array $checkpoint): void
    {
        $generation = $payload['_queen']['progress_generation'] ?? null;
        $uuid = $payload['uuid'] ?? null;
        if (!is_int($generation) || !Str::isUuid($uuid)) {
            return;
        }

        try {
            $kv = ($this->writer)();
            $key = self::PREFIX . $uuid;
            $snapshot = $checkpoint + [
                'generation' => $generation, 'attempt' => $attempt, 'status' => $status,
                'class' => $payload['displayName'] ?? 'Unknown', 'queue' => $queue,
                'updated_at' => gmdate('Y-m-d\TH:i:s\Z'),
            ];
            $expect = 0;
            for ($tries = 0; $tries < 4; ++$tries) {
                $row = $kv->put($this->namespace, $key, $snapshot, ['expect' => $expect, 'ttlSeconds' => self::TTL_SECONDS]);
                if (($row['applied'] ?? false) === true) {
                    return;
                }
                // A competing write returns the current snapshot and version. A delayed
                // worker or dispatcher must never roll back a newer attempt or its outcome.
                $current = $row['value'] ?? null;
                if (!is_array($current) || !is_int($row['version'] ?? null)) {
                    return;
                }
                if (!is_int($current['generation'] ?? null) || !is_int($current['attempt'] ?? null)) {
                    return;
                }
                $order = [$generation, $attempt] <=> [$current['generation'], $current['attempt']];
                if ($order < 0 || ($order === 0 && $current['status'] !== 'running')) {
                    return;
                }
                $expect = $row['version'];
            }
        } catch (\Throwable) {
            // Progress is best effort, including when the broker is unavailable.
        }
    }
}
