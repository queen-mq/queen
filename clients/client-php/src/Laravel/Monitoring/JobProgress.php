<?php

namespace Queen\Laravel\Monitoring;

use Closure;
use Illuminate\Support\Str;
use Queen\JobProgress as SharedProgress;
use Queen\Laravel\Queue\QueenJob;
use Queen\Support\KvOp;
use WeakMap;

final class JobProgress
{
    /** Latest absolute checkpoint and last publication time, scoped to the delivery. */
    private WeakMap $checkpoints;

    public function __construct(private Closure $writer, private Closure $reader, private string $namespace)
    {
        $this->checkpoints = new WeakMap();
    }

    public function find(string $uuid): ?array
    {
        $value = ($this->reader)()->getProgress($uuid, $this->namespace);
        if ($value === null) {
            return null;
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

    /** New dispatches start at generation zero. A worker may already have claimed the job. */
    public function queuedBatch(array $payloads, string $queue): bool
    {
        $at = gmdate('Y-m-d\TH:i:s\Z');
        try {
            $kv = ($this->writer)();
            // The broker accepts at most 256 operations in one HTTP batch.
            foreach (array_chunk($payloads, 256) as $chunk) {
                $ops = [];
                foreach ($chunk as $payload) {
                    $ops[] = KvOp::putIfAbsent($this->namespace, SharedProgress::key($payload['uuid']), [
                        'generation' => 0, 'attempt' => 0, 'status' => 'queued',
                        'queue' => $queue, 'class' => $payload['displayName'] ?? 'Unknown', 'updated_at' => $at,
                    ], ['ttlSeconds' => 86400]);
                }
                $kv->batch($ops);
            }
            return true;
        } catch (\Throwable) {
            return false;
        }
    }

    public function report(QueenJob $job, int $processed, ?int $total, ?string $phase): void
    {
        if ($processed < 0 || ($total !== null && $total < $processed)) {
            throw new \InvalidArgumentException('Processed must be nonnegative and within the supplied total.');
        }

        $previous = $this->checkpoints[$job]['value'] ?? [];
        $total ??= $previous['total'] ?? null;
        if ($processed < ($previous['processed'] ?? 0) || ($total !== null && $processed > $total)) {
            return;
        }
        $now = hrtime(true);
        $last = $this->checkpoints[$job]['published'] ?? null;
        $phase = ($phase === null || $phase === '') ? ($previous['phase'] ?? null) : mb_strcut($phase, 0, 255, 'UTF-8');
        $checkpoint = compact('processed', 'total', 'phase');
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
            SharedProgress::report(($this->writer)(), $uuid, $checkpoint + [
                'generation' => $generation, 'attempt' => $attempt, 'status' => $status,
                'class' => $payload['displayName'] ?? 'Unknown', 'queue' => $queue,
            ], $this->namespace);
        } catch (\Throwable) {
            // Progress is best effort, including when the broker is unavailable.
        }
    }
}
