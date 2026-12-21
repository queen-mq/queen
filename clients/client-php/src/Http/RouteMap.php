<?php

namespace Queen\Http;

use JsonException;
use UnexpectedValueException;

/**
 * The broker's routing map for the client's tenant (GET /api/v1/namespaces).
 *
 * Mirrors the broker's routing rules (server/src/namespaces.rs):
 *   - a queue is in a namespace only when its configure named one (listed in
 *     $queues); every other queue is in the default namespace, in $defaultGroup,
 *     whatever its name;
 *   - a lease id carries its group (`g<g>.<tail>`), and an untagged lease
 *     belongs to $defaultGroup — lease wins over partition id so acks after a
 *     move back to the default group land where the lease was minted;
 *   - a partition id carries its group (`g << 40`, for `1 <= g < 4096`); ids
 *     below that range belong to $defaultGroup;
 *   - a KV namespace is the namespace of the same name, except the broker's
 *     own (`queen-catalog`, `queen-locks`, `queen-cross`, `queen-pg`,
 *     `queen-feed` -> default; `queen-locks.<ns>`, `queen-pg.<ns>`,
 *     `queen-feed.<ns>` -> `<ns>`).
 */
final class RouteMap
{
    public const ROUTES_PATH = '/api/v1/namespaces';

    public const GROUP_HEADER = 'x-queen-group';
    public const GROUP_LEADER_HEADER = 'x-queen-group-leader';
    public const SUB_CLUSTER_HEADER = 'x-queen-sub-cluster';
    public const SUB_CLUSTER_LEADER_HEADER = 'x-queen-sub-cluster-leader';

    public const WRONG_GROUP_CODE = 'wrong_group';

    /** Group g >= 1 numbers its partitions from g << 40. */
    public const PID_GROUP_SHIFT = 40;

    /** Maximum number of raft groups / sub-clusters a cluster may ever number. */
    public const MAX_GROUPS = 4096;

    /**
     * @param array<string, int> $namespaces Placed namespace -> group id.
     * @param array<string, string> $queues Queue configured into a non-default group's namespace -> namespace name.
     * @param array<int, array{group: int, leader: ?int, hasLeader: bool, nodes: list<array{id: int, address: string, voter: bool}>}> $groups
     */
    public function __construct(
        public readonly string $version,
        public readonly int $defaultGroup,
        public readonly array $namespaces,
        public readonly array $queues,
        public readonly array $groups,
    ) {
    }

    /**
     * Parse the JSON body of GET /api/v1/namespaces.
     *
     * An answer without a non-empty `version` string or without a `routes`
     * array is from an older broker without the routing call and throws.
     *
     * @throws UnexpectedValueException
     */
    public static function parse(string $body): self
    {
        try {
            $decoded = json_decode($body, true, 512, JSON_THROW_ON_ERROR);
        } catch (JsonException $exception) {
            throw new UnexpectedValueException(
                'routing map: ' . $exception->getMessage(),
                previous: $exception,
            );
        }

        if (!is_array($decoded)) {
            throw new UnexpectedValueException('routing map: expected JSON object');
        }

        return self::fromArray($decoded);
    }

    /**
     * Build a RouteMap from a decoded JSON array.
     *
     * Accepts `subCluster` as an alias for `group` on `namespaces[]` and
     * `routes[]`, preferring `subCluster` when present.
     *
     * @throws UnexpectedValueException
     */
    public static function fromArray(array $data): self
    {
        $version = $data['version'] ?? null;
        $routes = $data['routes'] ?? null;
        if (!is_string($version) || $version === '' || !is_array($routes)) {
            throw new UnexpectedValueException(
                'routing map: no version or no routes (a broker without the routing call)',
            );
        }

        $defaultGroup = 0;
        if (is_array($data['groups'] ?? null) && is_int($data['groups']['default'] ?? null)) {
            $defaultGroup = $data['groups']['default'];
        }

        $namespaces = [];
        if (is_array($data['namespaces'] ?? null)) {
            foreach ($data['namespaces'] as $entry) {
                if (!is_array($entry) || !is_string($entry['namespace'] ?? null)) {
                    continue;
                }
                $group = array_key_exists('subCluster', $entry) && $entry['subCluster'] !== null
                    ? $entry['subCluster']
                    : ($entry['group'] ?? null);
                if (is_int($group)) {
                    $namespaces[$entry['namespace']] = $group;
                }
            }
        }

        $queues = [];
        if (is_array($data['queues'] ?? null)) {
            foreach ($data['queues'] as $entry) {
                if (!is_array($entry)
                    || !is_string($entry['queue'] ?? null)
                    || !is_string($entry['namespace'] ?? null)) {
                    continue;
                }
                $queues[$entry['queue']] = $entry['namespace'];
            }
        }

        $groups = [];
        foreach ($routes as $route) {
            if (!is_array($route)) {
                continue;
            }
            $group = array_key_exists('subCluster', $route) && $route['subCluster'] !== null
                ? $route['subCluster']
                : ($route['group'] ?? null);
            if (!is_int($group)) {
                continue;
            }
            $leader = $route['leader'] ?? null;
            $hasLeader = is_int($leader);

            $nodes = [];
            if (is_array($route['nodes'] ?? null)) {
                foreach ($route['nodes'] as $node) {
                    if (!is_array($node) || !is_int($node['id'] ?? null)) {
                        continue;
                    }
                    $nodes[] = [
                        'id' => $node['id'],
                        'address' => is_string($node['address'] ?? null) ? $node['address'] : '',
                        'voter' => (bool) ($node['voter'] ?? false),
                    ];
                }
            }

            $groups[$group] = [
                'group' => $group,
                'leader' => $hasLeader ? $leader : null,
                'hasLeader' => $hasLeader,
                'nodes' => $nodes,
            ];
        }

        return new self($version, $defaultGroup, $namespaces, $queues, $groups);
    }

    /**
     * The raft group / sub-cluster a request with hint $hint goes to.
     *
     * Lease precedence comes first (matching broker Part 5 / commit 1e88ed8c7):
     * an untagged lease belongs to the tenant's default group even when the
     * partition id carries an earlier group's high bits.
     */
    public function groupOf(RouteHint $hint): int
    {
        if ($hint->leaseId !== null && $hint->leaseId !== '') {
            return self::groupOfLease($hint->leaseId) ?? $this->defaultGroup;
        }
        if ($hint->partitionId !== null && $hint->partitionId !== '') {
            return self::groupOfPartitionId($hint->partitionId) ?? $this->defaultGroup;
        }
        if ($hint->queue !== null && $hint->queue !== '') {
            return $this->groupOfNamespace($this->queues[$hint->queue] ?? '');
        }
        if ($hint->namespace !== null && $hint->namespace !== '') {
            return $this->groupOfNamespace($hint->namespace);
        }
        if ($hint->kvNamespace !== null && $hint->kvNamespace !== '') {
            return $this->groupOfNamespace(self::namespaceOfKV($hint->kvNamespace));
        }

        return $this->defaultGroup;
    }

    public function groupOfNamespace(string $ns): int
    {
        if ($ns !== '' && isset($this->namespaces[$ns])) {
            return $this->namespaces[$ns];
        }

        return $this->defaultGroup;
    }

    /**
     * The group a lease id's tag (`g<g>.<tail>`) names, or null for an
     * untagged lease (the tenant's default group's).
     */
    public static function groupOfLease(string $lease): ?int
    {
        if (!str_starts_with($lease, 'g')) {
            return null;
        }
        $dot = strpos($lease, '.', 1);
        if ($dot === false) {
            return null;
        }
        $digits = substr($lease, 1, $dot - 1);
        $tail = substr($lease, $dot + 1);
        $len = strlen($digits);
        if ($len < 1 || $len > 4 || $digits[0] === '0' || $tail === '' || !ctype_digit($digits)) {
            return null;
        }
        $g = (int) $digits;
        if ($g < 1 || $g >= self::MAX_GROUPS) {
            return null;
        }

        return $g;
    }

    /**
     * The group a decimal partition id names (`pid >> 40`), or null for an id
     * below every group's range (the tenant's default group's) or out of range.
     */
    public static function groupOfPartitionId(string $pid): ?int
    {
        $trimmed = trim($pid);
        if ($trimmed === '' || !ctype_digit($trimmed)) {
            return null;
        }
        $canonical = ltrim($trimmed, '0');
        $canonical = $canonical === '' ? '0' : $canonical;
        $n = filter_var($canonical, FILTER_VALIDATE_INT);
        if ($n === false || $n < 0) {
            return null;
        }
        $g = $n >> self::PID_GROUP_SHIFT;
        if ($g < 1 || $g >= self::MAX_GROUPS) {
            return null;
        }

        return $g;
    }

    /**
     * The Queen namespace a KV namespace belongs to (empty string for default).
     */
    public static function namespaceOfKV(string $kvNs): string
    {
        if (in_array($kvNs, ['queen-catalog', 'queen-locks', 'queen-cross', 'queen-pg', 'queen-feed'], true)) {
            return '';
        }
        foreach (['queen-locks.', 'queen-pg.', 'queen-feed.'] as $prefix) {
            if (str_starts_with($kvNs, $prefix) && strlen($kvNs) > strlen($prefix)) {
                return substr($kvNs, strlen($prefix));
            }
        }

        return $kvNs;
    }
}
