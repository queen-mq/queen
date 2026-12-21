<?php

namespace Queen;

use GuzzleHttp\Promise\PromiseInterface;
use Queen\Http\HttpClient;
use Queen\Http\RouteHint;
use Queen\Http\RouteMap;
use Queen\Support\Where;

class Admin
{
    private HttpClient $httpClient;

    public function __construct(HttpClient $httpClient)
    {
        $this->httpClient = $httpClient;
    }

    // ===========================
    // Resources API
    // ===========================

    public function getOverview(): mixed
    {
        return $this->httpClient->get('/api/v1/resources/overview');
    }

    public function getNamespaces(): mixed
    {
        return $this->httpClient->get('/api/v1/resources/namespaces');
    }

    // ===========================
    // Namespaces in Raft Groups
    // ===========================

    /**
     * Place namespace $ns in raft group $group (PUT /api/v1/namespaces/<ns>,
     * {"group": g}).
     */
    public function placeNamespace(string $ns, int $group): mixed
    {
        return $this->httpClient->put('/api/v1/namespaces/' . rawurlencode($ns), ['group' => $group]);
    }

    /**
     * Read one namespace's placement (GET /api/v1/namespaces/<ns>).
     */
    public function getNamespace(string $ns): mixed
    {
        return $this->httpClient->get('/api/v1/namespaces/' . rawurlencode($ns));
    }

    /**
     * Read the broker's namespace routing map (GET /api/v1/namespaces).
     */
    public function routes(): RouteMap
    {
        return RouteMap::parse($this->httpClient->getRaw(RouteMap::ROUTES_PATH));
    }

    /**
     * Associate KV namespaces and lock names with namespace $ns
     * (PUT /api/v1/namespaces/<ns>/aliases, {"kv": [...], "locks": [...]}).
     *
     * @param list<string> $kv
     * @param list<string> $locks
     */
    public function setNamespaceAliases(string $ns, array $kv = [], array $locks = []): mixed
    {
        return $this->httpClient->put(
            '/api/v1/namespaces/' . rawurlencode($ns) . '/aliases',
            ['kv' => array_values($kv), 'locks' => array_values($locks)],
        );
    }

    public function getTasks(): mixed
    {
        return $this->httpClient->get('/api/v1/resources/tasks');
    }

    /**
     * One keyset page of a key/value namespace, from the route the console's
     * KV browser reads: {rows, truncated, nextAfter, bytes}, each row
     * {key, value, version, expiresAt, updatedAt}, timestamps in UTC with a
     * Z. It takes read access, so a read-only token can call it; POST
     * /api/v1/kv needs read-write access.
     *
     * $options: prefix (plain text; absent lists the whole namespace), after
     * (exclusive cursor), limit (clamped to 1-1000, default 100), keysOnly,
     * includeExpired (rows past their expiry the sweeper has not removed,
     * marked `expired`). Requires broker >= 1.6.0 — an older broker answers
     * 404 no_such_route, so fall back to Kv::getPrefix() there.
     */
    public function listKv(string $namespace, array $options = []): mixed
    {
        return $this->httpClient->post(
            '/api/v1/resources/kv/list',
            ['namespace' => $namespace] + $options,
            route: RouteHint::forKVNamespace($namespace),
        );
    }

    // ===========================
    // Queues API
    // ===========================

    public function listQueues(array $params = []): mixed
    {
        return $this->httpClient->get('/api/v1/resources/queues' . $this->buildQueryString($params));
    }

    public function getQueue(string $name): mixed
    {
        return $this->httpClient->get('/api/v1/resources/queues/' . rawurlencode($name));
    }

    /**
     * Per-partition backlog for a queue — the cheap sibling of getQueue:
     * watermark arithmetic only, no segments, no timestamps. Shape:
     * {queue, group, pending, processing, ready, partitionsPending,
     *  partitionsReady, conflation, effectivePending, effectiveReady,
     *  partitions: [{partition, pending, processing, ready}]}.
     * A null group is queue-level pending under the same worst-cursor
     * precedence the dashboard publishes; a named group is that group's own
     * backlog per partition. Requires broker >= 1.0.4 — an older broker
     * answers 404 no_such_route, so fall back to getQueue there.
     *
     * `partitionsPending` (broker >= 1.1.0) is how many partitions have
     * anything pending at all. The lease-aware fields distinguish outstanding
     * positions from work that can be claimed now:
     *
     *   pending           Total outstanding positions, including live leases.
     *   processing        Positions covered by this group's live leases.
     *   ready             pending - processing; claimable positional work.
     *   partitionsReady   Partitions with ready > 0.
     *   effectivePending  Pending work adjusted for conflation.
     *   effectiveReady    Claimable work adjusted for conflation.
     *
     * For a CONFLATING group (`conflation: true`, see
     * QueueBuilder::conflation), effective depths are partition counts because
     * one partition yields one invocation however deep it is:
     * pending 4,000,000 with effectivePending 12 is a healthy conflating queue,
     * while the same two numbers on a non-conflating group are an incident.
     * Use effectiveReady for immediately schedulable work. Brokers predating
     * lease-aware depth omit processing/ready/partitionsReady/effectiveReady;
     * callers must retain a rolling-upgrade fallback.
     */
    public function getQueueDepth(string $name, ?string $group = null, ?int $timeoutMillis = null): mixed
    {
        return $this->httpClient->get($this->queueDepthPath($name, $group), $timeoutMillis);
    }

    public function getQueueDepthAsync(string $name, ?string $group = null, ?int $timeoutMillis = null): PromiseInterface
    {
        return $this->httpClient->getAsyncWithFailover(
            $this->queueDepthPath($name, $group),
            $timeoutMillis,
            $name,
        );
    }

    public function clearQueue(string $name, ?string $partition = null): mixed
    {
        throw new \BadMethodCallException(
            'Queen does not yet expose an atomic queue-clear operation; deleting a queue is not a safe substitute.'
        );
    }

    public function getPartitions(array $params = []): mixed
    {
        return $this->httpClient->get('/api/v1/resources/partitions' . $this->buildQueryString($params));
    }

    // ===========================
    // Messages API
    // ===========================

    public function listMessages(array $params = []): mixed
    {
        return $this->httpClient->get('/api/v1/messages' . $this->buildQueryString($params));
    }

    public function getMessage(string $partitionId, string $transactionId): mixed
    {
        return $this->httpClient->get('/api/v1/messages/' . rawurlencode($partitionId) . '/' . rawurlencode($transactionId));
    }

    public function deleteMessage(string $partitionId, string $transactionId): mixed
    {
        return $this->httpClient->delete('/api/v1/messages/' . rawurlencode($partitionId) . '/' . rawurlencode($transactionId));
    }

    public function retryMessage(string $partitionId, string $transactionId): mixed
    {
        return $this->httpClient->post('/api/v1/messages/' . rawurlencode($partitionId) . '/' . rawurlencode($transactionId) . '/retry', []);
    }

    /**
     * @deprecated The 2.x broker has no route that dead-letters a message by
     *             its address, so this always throws. Ack the leased message
     *             with the `dlq` status instead.
     *
     * The old POST /api/v1/messages/:partitionId/:transactionId/dlq answers
     * 404 no_such_route on 2.x. A dead letter is filed only by an ack with the
     * `dlq` status, on a message the consumer group holds a live lease for,
     * which an address alone cannot name.
     */
    public function moveMessageToDLQ(string $partitionId, string $transactionId): mixed
    {
        throw new \BadMethodCallException(
            'Queen 2.x has no route that moves a message to the DLQ by its address. Pop the message for '
            . "its consumer group and call \$queen->ack(\$message, 'dlq', ['group' => \$group]) while you hold "
            . 'its lease.'
        );
    }

    // ===========================
    // Traces API
    // ===========================

    public function getTracesByName(string $traceName, array $params = []): mixed
    {
        return $this->httpClient->get('/api/v1/traces/by-name/' . rawurlencode($traceName) . $this->buildQueryString($params));
    }

    public function getTraceNames(array $params = []): mixed
    {
        return $this->httpClient->get('/api/v1/traces/names' . $this->buildQueryString($params));
    }

    public function getTracesForMessage(string $partitionId, string $transactionId): mixed
    {
        return $this->httpClient->get("/api/v1/traces/{$partitionId}/{$transactionId}");
    }

    // ===========================
    // Analytics/Status API
    // ===========================

    public function getStatus(array $params = []): mixed
    {
        return $this->httpClient->get('/api/v1/status' . $this->buildQueryString($params));
    }

    public function getQueueStats(array $params = []): mixed
    {
        return $this->httpClient->get('/api/v1/status/queues' . $this->buildQueryString($params));
    }

    public function getQueueDetail(string $name, array $params = []): mixed
    {
        return $this->httpClient->get('/api/v1/status/queues/' . rawurlencode($name) . $this->buildQueryString($params));
    }

    public function getAnalytics(array $params = []): mixed
    {
        return $this->httpClient->get('/api/v1/status/analytics' . $this->buildQueryString($params));
    }

    /**
     * Per-queue operation counters (pushes, pops, acks) in time buckets whose
     * width follows the window: 1 minute up to an hour, 5 up to six hours,
     * 15 up to a day, 60 up to a week. Filters: from, to, queue.
     */
    public function getQueueOps(array $params = []): mixed
    {
        return $this->httpClient->get('/api/v1/analytics/queue-ops' . $this->buildQueryString($params));
    }

    public function getQueueOpsAsync(array $params = [], ?int $timeoutMillis = null): PromiseInterface
    {
        return $this->httpClient->getAsyncWithFailover(
            '/api/v1/analytics/queue-ops' . $this->buildQueryString($params),
            $timeoutMillis,
            is_string($params['queue'] ?? null) ? $params['queue'] : null,
        );
    }

    // ===========================
    // Consumer Groups API
    // ===========================

    public function listConsumerGroups(): mixed
    {
        return $this->httpClient->get('/api/v1/consumer-groups');
    }

    public function refreshConsumerStats(): mixed
    {
        return $this->httpClient->post('/api/v1/stats/refresh', []);
    }

    public function getConsumerGroup(string $name): mixed
    {
        return $this->httpClient->get('/api/v1/consumer-groups/' . rawurlencode($name));
    }

    public function getLaggingConsumers(int $minLagSeconds = 60): mixed
    {
        return $this->httpClient->get("/api/v1/consumer-groups/lagging?minLagSeconds={$minLagSeconds}");
    }

    public function getLaggingConsumersAsync(int $minLagSeconds = 60, ?int $timeoutMillis = null): PromiseInterface
    {
        return $this->httpClient->getAsyncWithFailover(
            "/api/v1/consumer-groups/lagging?minLagSeconds={$minLagSeconds}",
            $timeoutMillis,
        );
    }

    public function deleteConsumerGroupForQueue(string $consumerGroup, string $queueName, bool $deleteMetadata = true): mixed
    {
        $dm = $deleteMetadata ? 'true' : 'false';
        return $this->httpClient->delete('/api/v1/consumer-groups/' . rawurlencode($consumerGroup) . '/queues/' . rawurlencode($queueName) . "?deleteMetadata={$dm}");
    }

    public function seekConsumerGroup(string $consumerGroup, string $queueName, array $options = []): mixed
    {
        return $this->httpClient->post('/api/v1/consumer-groups/' . rawurlencode($consumerGroup) . '/queues/' . rawurlencode($queueName) . '/seek', $options);
    }

    /**
     * Change a filtered group's where (QueueBuilder::where()) on purpose: it
     * applies from the next push, and the group's pops then send the new one.
     * $where is one string or a list of conditions (Support\Where).
     *
     *     $queen->admin()->setConsumerGroupWhere('billing', 'order-events', "data.kind = 'order.paid'");
     *
     * The broker answers 404 when the group does not filter that queue (a
     * group starts filtering at its first pop with a where), which throws an
     * HttpException. Delete a filtered group as any other:
     * deleteConsumerGroupForQueue().
     */
    public function setConsumerGroupWhere(string $consumerGroup, string $queueName, string|array $where): mixed
    {
        return $this->httpClient->post(
            '/api/v1/consumer-groups/' . rawurlencode($consumerGroup) . '/subscription',
            ['queue' => $queueName, 'where' => Where::of($where)],
        );
    }

    // ===========================
    // System API
    // ===========================

    public function health(): mixed
    {
        return $this->httpClient->get('/health');
    }

    public function metrics(): mixed
    {
        return $this->httpClient->get('/metrics');
    }

    public function getSystemMetrics(array $params = []): mixed
    {
        return $this->httpClient->get('/api/v1/analytics/system-metrics' . $this->buildQueryString($params));
    }

    public function getWorkerMetrics(array $params = []): mixed
    {
        return $this->httpClient->get('/api/v1/analytics/worker-metrics' . $this->buildQueryString($params));
    }

    // ===========================
    // Helpers
    // ===========================

    private function buildQueryString(array $params): string
    {
        $filtered = array_filter($params, fn($v) => $v !== null);
        if (empty($filtered)) {
            return '';
        }
        return '?' . http_build_query($filtered);
    }

    private function queueDepthPath(string $name, ?string $group): string
    {
        $query = $group !== null ? '?group=' . rawurlencode($group) : '';
        return '/api/v1/resources/queues/' . rawurlencode($name) . '/depth' . $query;
    }
}
