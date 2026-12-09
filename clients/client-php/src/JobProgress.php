<?php

namespace Queen;

/** The progress/v1 record shared by the SDKs and Laravel's worker listeners. */
final class JobProgress
{
    public static function key(string $id): string
    {
        if (!preg_match('/^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/iD', $id)) {
            throw new \InvalidArgumentException('Job progress requires a UUID.');
        }
        return 'progress/v1/' . strtolower($id);
    }

    public static function report(Kv $kv, string $id, array $update, string $namespace): bool
    {
        $key = self::key($id);
        $count = static fn ($n): bool => is_int($n) && $n >= 0 && $n <= 9007199254740991;
        $generation = $update['generation'] ?? 0;
        $attempt = $update['attempt'] ?? null;
        $queue = $update['queue'] ?? null;
        $status = $update['status'] ?? null;
        $class = $update['class'] ?? $queue;
        $processed = $update['processed'] ?? null;
        $total = $update['total'] ?? null;
        $phase = $update['phase'] ?? null;
        if (!$count($attempt) || !$count($generation) || !is_string($queue) || $queue === '' || !is_string($class)
            || !in_array($status, ['queued', 'running', 'retrying', 'completed', 'failed'], true)
            || ($status === 'queued') !== ($attempt === 0)
            || ($processed !== null && !$count($processed)) || ($total !== null && (!$count($total) || $total < ($processed ?? 0)))
            || ($phase !== null && !is_string($phase))) {
            throw new \InvalidArgumentException('Invalid job progress.');
        }

        $snapshot = compact('generation', 'attempt', 'status', 'queue', 'class', 'processed', 'total', 'phase');
        $snapshot['updated_at'] = gmdate('Y-m-d\TH:i:s\Z');
        $expect = 0;
        $closing = !in_array($status, ['queued', 'running'], true);
        for ($tries = 0; $tries < ($closing ? 16 : 4); ++$tries) {
            $row = $kv->put($namespace, $key, $snapshot, ['expect' => $expect, 'ttlSeconds' => 86400]);
            if (($row['applied'] ?? false) === true) {
                return true;
            }
            $old = $row['value'] ?? null;
            if (!is_int($old['generation'] ?? null) || !is_int($old['attempt'] ?? null) || !is_int($row['version'] ?? null) || $row['version'] <= 0) {
                throw new \UnexpectedValueException('Invalid KV progress conflict.');
            }
            $order = [$generation, $attempt] <=> [$old['generation'], $old['attempt']];
            if ($order < 0 || ($order === 0 && $old['status'] !== 'running')) {
                return false;
            }
            if ($order === 0) {
                $snapshot['processed'] = $processed ?? $old['processed'] ?? null;
                $snapshot['total'] = $total ?? $old['total'] ?? null;
                $snapshot['phase'] = ($phase === null || $phase === '') ? ($old['phase'] ?? null) : $phase;
                $backwards = $processed !== null && isset($old['processed']) && $processed < $old['processed'];
                if ($backwards || ($snapshot['total'] !== null && ($snapshot['processed'] ?? 0) > $snapshot['total'])) {
                    if (!$closing) {
                        return false;
                    }
                    foreach (['processed', 'total', 'phase'] as $field) {
                        $snapshot[$field] = $old[$field] ?? null;
                    }
                }
            }
            $expect = $row['version'];
        }
        throw new \RuntimeException('Concurrent job progress updates.');
    }
}
