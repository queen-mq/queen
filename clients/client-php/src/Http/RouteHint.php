<?php

namespace Queen\Http;

/**
 * What a request names that the broker routes it by under the 'namespace'
 * load-balancing strategy.
 *
 * Precedence matches the broker's router (server/src/namespaces.rs, Part 5):
 *   1. leaseId (tagged or untagged — an ack/renew goes where the lease was minted)
 *   2. partitionId
 *   3. queue
 *   4. namespace (a discovery pop)
 *   5. kvNamespace
 * An empty hint routes to the tenant's default group.
 */
final class RouteHint
{
    public function __construct(
        public readonly ?string $partitionId = null,
        public readonly ?string $leaseId = null,
        public readonly ?string $queue = null,
        public readonly ?string $namespace = null,
        public readonly ?string $kvNamespace = null,
    ) {
    }

    public static function empty(): self
    {
        return new self();
    }

    public static function forLease(?string $leaseId, ?string $partitionId = null): self
    {
        return new self(
            partitionId: $partitionId !== '' ? $partitionId : null,
            leaseId: $leaseId !== '' ? $leaseId : null,
        );
    }

    public static function forPartition(?string $partitionId, ?string $leaseId = null): self
    {
        return new self(
            partitionId: $partitionId !== '' ? $partitionId : null,
            leaseId: $leaseId !== '' ? $leaseId : null,
        );
    }

    public static function forQueue(string $queue): self
    {
        return new self(queue: $queue !== '' ? $queue : null);
    }

    public static function forNamespace(string $namespace): self
    {
        return new self(namespace: $namespace !== '' ? $namespace : null);
    }

    public static function forKVNamespace(string $kvNamespace): self
    {
        return new self(kvNamespace: $kvNamespace !== '' ? $kvNamespace : null);
    }

    /**
     * A push goes where its first item's queue lives (the broker cuts a push
     * whose items live in several groups).
     *
     * @param array<int, array<string, mixed>> $items
     */
    public static function forPush(array $items): ?self
    {
        $queue = $items[0]['queue'] ?? null;
        if (!is_string($queue) || $queue === '') {
            return null;
        }

        return self::forQueue($queue);
    }

    /**
     * A pop of a queue goes where the queue lives, a discovery pop where its
     * namespace does (a task alone: the tenant's default group).
     */
    public static function forPop(?string $queue, ?string $namespace): self
    {
        if ($queue !== null && $queue !== '') {
            return self::forQueue($queue);
        }

        return new self(namespace: ($namespace !== null && $namespace !== '') ? $namespace : null);
    }

    /**
     * A transaction goes where its first object lives, in the broker's order:
     * an operation's push queue, ack lease/partition id, or operation queue,
     * then a required lease, a KV op's namespace, or a timer's queue.
     *
     * @param array<int, array<string, mixed>> $operations
     * @param array<int, mixed> $requiredLeases
     * @param array<int, array<string, mixed>> $kv
     * @param array<int, array<string, mixed>> $timers
     */
    public static function forTransaction(
        array $operations,
        array $requiredLeases,
        array $kv,
        array $timers,
    ): ?self {
        foreach ($operations as $op) {
            if (!is_array($op)) {
                continue;
            }
            if (($op['type'] ?? null) === 'push'
                && is_array($op['items'] ?? null)
                && is_string($op['items'][0]['queue'] ?? null)
                && $op['items'][0]['queue'] !== '') {
                return self::forQueue($op['items'][0]['queue']);
            }
            $pid = self::stringifyId($op['partitionId'] ?? null);
            $lease = is_string($op['leaseId'] ?? null) && $op['leaseId'] !== '' ? $op['leaseId'] : null;
            if ($pid !== null || $lease !== null) {
                return new self(partitionId: $pid, leaseId: $lease);
            }
            if (is_string($op['queue'] ?? null) && $op['queue'] !== '') {
                return self::forQueue($op['queue']);
            }
        }

        foreach ($requiredLeases as $lease) {
            if (is_string($lease) && $lease !== '') {
                return self::forLease($lease);
            }
        }

        if ($kv !== []) {
            $ns = $kv[0]['ns'] ?? '';
            return self::forKVNamespace(is_string($ns) ? $ns : '');
        }

        foreach ($timers as $timer) {
            if (is_array($timer) && is_string($timer['queue'] ?? null) && $timer['queue'] !== '') {
                return self::forQueue($timer['queue']);
            }
        }

        return null;
    }

    private static function stringifyId(mixed $value): ?string
    {
        if (is_int($value)) {
            return (string) $value;
        }
        if (is_string($value) && $value !== '') {
            return $value;
        }

        return null;
    }
}
