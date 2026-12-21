<?php

namespace Queen\Builders;

use GuzzleHttp\Promise\PromiseInterface;
use Queen\Queen;
use Queen\Http\HttpClient;
use Queen\Http\Retry429Policy;
use Queen\Http\RouteHint;
use Queen\Buffer\BufferManager;
use Queen\Consumer\HighLevelConsumer;
use Queen\Reads\OffsetReads;
use Queen\Exceptions\RoutingUnsupportedException;
use Queen\Support\ConflationGuard;
use Queen\Support\Defaults;
use Queen\Support\FilterGuard;
use Queen\Support\Headers;
use Queen\Support\PopAutopilot;
use Queen\Support\Uuid;
use Queen\Support\Where;

class QueueBuilder
{
    /** The config() options that only a reading queue has. */
    private const READING_OPTIONS = ['from', 'where', 'partitionBy', 'start'];

    private Queen $queen;
    private HttpClient $httpClient;
    private BufferManager $bufferManager;
    private ?string $queueName;
    private string $partition = 'Default';
    private ?string $namespace = null;
    private ?string $task = null;
    private ?string $group = null;
    private array $config = [];

    // Consume options
    private int $consumeConcurrency;
    // consumeBatch / consumeMaxPartitions hold the USER's value, and null means
    // the setter was never called -- which is the dimension pop autopilot gets to
    // choose. The client-side defaults are applied at emission time
    // (Support\PopAutopilot), not here, because filling them in here would erase
    // the difference between "never called batch()" and "called batch(1)".
    private ?int $consumeBatch = null;
    private ?int $consumeLimit;
    private ?int $consumeIdleMillis;
    // null means autoAck() was never called; consume() applies its default.
    // pop() never reads it: autoAck() never reaches the wire.
    private ?bool $consumeAutoAck = null;
    // The pop's own option for the broker's commit at delivery: pop(),
    // popResult() and popDetached() send it as autoAck=true; consume() and
    // getConsumer() refuse it.
    private bool $commitOnDelivery = false;
    private bool $consumeWait;
    private int $consumeTimeoutMillis;
    private ?int $consumeLeaseSeconds = null;
    private bool $consumeRenewLease;
    private ?int $consumeRenewLeaseIntervalMillis;
    private ?string $consumeSubscriptionMode;
    private ?string $consumeSubscriptionFrom;
    private bool $consumeEach = false;
    private ?int $consumeMaxPartitions = null;
    private bool $consumeConflation;
    /** Per-builder override: null = the client default (on unless the env turned it off). */
    private ?bool $consumeAutopilot = null;
    private ?array $consumeSupervision = null;
    /**
     * The group's filter, as Support\Where::of() returns it (one string, or a
     * list of conditions); null = the group reads every message.
     *
     * @var string|list<array>|null
     */
    private string|array|null $consumeWhere = null;

    // Buffer options
    private ?array $bufferOptions = null;

    public function __construct(Queen $queen, HttpClient $httpClient, BufferManager $bufferManager, ?string $queueName = null)
    {
        $this->queen = $queen;
        $this->httpClient = $httpClient;
        $this->bufferManager = $bufferManager;
        $this->queueName = $queueName;

        // Initialize from consume defaults
        $d = Defaults::CONSUME_DEFAULTS;
        $this->consumeConcurrency = $d['concurrency'];
        $this->consumeLimit = $d['limit'];
        $this->consumeIdleMillis = $d['idleMillis'];
        $this->consumeWait = $d['wait'];
        $this->consumeTimeoutMillis = $d['timeoutMillis'];
        $this->consumeRenewLease = $d['renewLease'];
        $this->consumeRenewLeaseIntervalMillis = $d['renewLeaseIntervalMillis'];
        $this->consumeSubscriptionMode = $d['subscriptionMode'];
        $this->consumeSubscriptionFrom = $d['subscriptionFrom'];
        $this->consumeConflation = $d['conflation'];
    }

    // ===========================
    // Affinity Key Generation
    // ===========================

    private function getAffinityKey(): ?string
    {
        if ($this->queueName !== null) {
            $partition = $this->partition ?: '*';
            $group = $this->group ?: '__QUEUE_MODE__';
            return "{$this->queueName}:{$partition}:{$group}";
        }

        if ($this->namespace !== null || $this->task !== null) {
            $ns = $this->namespace ?: '*';
            $task = $this->task ?: '*';
            $group = $this->group ?: '__QUEUE_MODE__';
            return "{$ns}:{$task}:{$group}";
        }

        return null;
    }

    // ===========================
    // Queue Configuration
    // ===========================

    public function namespace(string $name): static
    {
        $this->namespace = $name;
        return $this;
    }

    public function task(string $name): static
    {
        $this->task = $name;
        return $this;
    }

    /**
     * The queue's options, over Defaults::QUEUE_DEFAULTS.
     *
     * A READING QUEUE takes the messages of other queues that match a where,
     * without copying them: the same message, with the same id and
     * transactionId, with its own offsets, consumer groups, retries, DLQ and
     * priority.
     *
     *     $queen->queue('orders-it')->config([
     *         'from' => 'orders',                  // or ['orders', ['queue' => 'refunds', 'where' => ...]]
     *         'where' => "data.country = 'IT'",    // or a list of conditions (Support\Where)
     *         'partitionBy' => 'same',             // or 'data.<path>', 'headers.<name>'
     *         'start' => 'now',                    // or 'all': every match the sources still keep
     *         'leaseTime' => 30,
     *         'retryLimit' => 5,
     *     ])->create()->execute();
     *
     * It keeps what its sources keep, so the broker refuses the keep settings
     * on it (Defaults::READING_QUEUE_KEEPS, 400 reading_queue): with `from`,
     * `where`, `partitionBy` or `start` the defaults of those are not filled
     * in, and only the ones set here are sent. So name the `from` again in
     * every config() of a reading queue: without any of the four, this is an
     * ordinary queue's config(), keep defaults included. `from` => null stops
     * the reading. A push into a reading queue is refused (reading_queue):
     * push to its sources. Needs a cluster that reads catalogue version 8
     * (cluster_version otherwise); with `from`, create() throws
     * RoutingUnsupportedException when the answer has no `route`, the answer
     * of a broker that configured an ordinary queue instead.
     */
    public function config(array $options): static
    {
        if (array_intersect_key($options, array_flip(self::READING_OPTIONS)) === []) {
            $this->config = array_merge(Defaults::QUEUE_DEFAULTS, $options);
            return $this;
        }

        $defaults = array_diff_key(Defaults::QUEUE_DEFAULTS, array_flip(Defaults::READING_QUEUE_KEEPS));
        $this->config = array_merge($defaults, self::readingOptions($options));
        return $this;
    }

    /**
     * A reading queue's `from` and `where` in the form the broker reads: one
     * source as a name or a list of them, each a name or ['queue' => ...,
     * 'where' => ...]; each where as Where::of() writes it.
     */
    private static function readingOptions(array $options): array
    {
        $from = $options['from'] ?? null;
        if (is_array($from) && isset($from['queue'])) {
            $from = [$from];
        }
        if (is_array($from)) {
            $options['from'] = array_map(static function (mixed $source): mixed {
                if (is_array($source) && isset($source['where'])) {
                    $source['where'] = Where::of($source['where']);
                }
                return $source;
            }, $from);
        }
        if (isset($options['where'])) {
            $options['where'] = Where::of($options['where']);
        }

        return $options;
    }

    public function create(): OperationBuilder
    {
        $fullConfig = !empty($this->config) ? $this->config : Defaults::QUEUE_DEFAULTS;
        $queue = $this->queueName;

        return new OperationBuilder($this->httpClient, 'POST', '/api/v1/configure', [
            'queue' => $this->queueName,
            'namespace' => $this->namespace,
            'task' => $this->task,
            'options' => $fullConfig,
        ], ($fullConfig['from'] ?? null) === null ? null : static function (mixed $answer) use ($queue): void {
            // A broker that does not read other queues configures an ordinary
            // queue and says nothing: only the route in its answer says it
            // read the `from`.
            if (!is_array($answer) || !is_array($answer['route'] ?? null)) {
                throw new RoutingUnsupportedException(
                    RoutingUnsupportedException::READING_MESSAGE . " ('{$queue}' was configured as an ordinary queue)"
                );
            }
        });
    }

    /**
     * Delete the queue. A queue that reading queues read is refused (409
     * has_readers, naming them) unless $force: the readers then stay, and
     * their messages from this queue read as gone.
     */
    public function delete(bool $force = false): OperationBuilder
    {
        if ($this->queueName === null) {
            throw new \RuntimeException('Queue name is required for delete operation');
        }

        return new OperationBuilder(
            $this->httpClient,
            'DELETE',
            '/api/v1/resources/queues/' . rawurlencode($this->queueName) . ($force ? '?force=true' : ''),
            null
        );
    }

    // ===========================
    // Push Methods
    // ===========================

    public function partition(string $name): static
    {
        $this->partition = $name;
        return $this;
    }

    public function buffer(array $options): static
    {
        $this->bufferOptions = $options;
        return $this;
    }

    /**
     * One item, or a list: ['data' => ..., 'transactionId' => ..., 'partition'
     * => ..., 'headers' => ['type' => 'order.paid']], every key but the
     * payload optional. Headers (Support\Headers) travel beside `data` (or
     * `payload`): an item without either is the payload itself, every key
     * included, as it always was.
     */
    public function push(array $payload): PushBuilder
    {
        if ($this->queueName === null) {
            throw new \RuntimeException('Queue name is required for push operation');
        }

        $items = isset($payload[0]) || empty($payload) ? $payload : [$payload];
        $formattedItems = array_map(function (array $item) {
            $headers = null;
            if (array_key_exists('data', $item)) {
                $payloadValue = $item['data'];
                $headers = Headers::wire($item['headers'] ?? null);
            } elseif (array_key_exists('payload', $item)) {
                $payloadValue = $item['payload'];
                $headers = Headers::wire($item['headers'] ?? null);
            } else {
                $payloadValue = $item;
            }

            $result = [
                'queue' => $this->queueName,
                'partition' => $item['partition'] ?? $this->partition,
                'payload' => $payloadValue,
                'transactionId' => $item['transactionId'] ?? Uuid::v7(),
            ];

            if (isset($item['traceId'])) {
                $result['traceId'] = $item['traceId'];
            }

            // Left out when there are none: a push without headers is the
            // request every broker knows, byte for byte.
            if ($headers !== null) {
                $result['headers'] = $headers;
            }

            return $result;
        }, $items);

        return new PushBuilder(
            $this->httpClient,
            $this->bufferManager,
            $this->queueName,
            $this->partition,
            $formattedItems,
            $this->bufferOptions
        );
    }

    // ===========================
    // Consume Configuration
    // ===========================

    public function group(string $name): static
    {
        $this->group = $name;
        return $this;
    }

    /** Opt-in observations for consume()->execute(); null (default) disables them. */
    public function supervision(?array $config = null): static
    {
        $this->consumeSupervision = $config;
        return $this;
    }

    public function concurrency(int $count): static
    {
        $this->consumeConcurrency = max(1, $count);
        return $this;
    }

    /**
     * Pin the message budget for one pop.
     *
     * Leave it unset and the broker sizes it (see autopilot()), where it used to
     * mean the client-side default of 1. batch(0) is not "a batch of zero" and
     * never was: it is the absence of an opinion, so it reads as unset.
     */
    public function batch(int $size): static
    {
        $this->consumeBatch = $size > 0 ? $size : null;
        return $this;
    }

    /**
     * Pop messages from up to N partitions in a single call (v4 multi-partition pop).
     *
     * Use this to drain many sparsely-loaded partitions efficiently. With
     * partitions(N), the global batch(B) budget is shared across all
     * claimed partitions: at most B total messages, drawn from up to N
     * partitions, in a single network round-trip. All N share one leaseId
     * (renewing once extends them all).
     *
     * Leave it unset and the broker chooses the sweep width (see autopilot());
     * partitions(1) pins the legacy single-partition behaviour, which is a
     * decision the broker is told about and never overrides.
     */
    public function partitions(int $n): static
    {
        $this->consumeMaxPartitions = $n > 0 ? $n : null;
        return $this;
    }

    /**
     * Turn broker-side pop sizing on or off for this builder.
     *
     * On (the default) the broker chooses `batch` and `partitions` for the pops
     * of this builder. Even then, a batch or partitions set explicitly travels
     * on the wire as it always did and is never second-guessed: autopilot only
     * ever fills the knobs left unset.
     *
     * autopilot(false) restores this SDK's pre-1.2 behaviour byte for byte: the
     * client-side defaults come back (batch 1, partitions 1) and no autopilot
     * parameter is sent. QUEEN_SDK_POP_AUTOPILOT=off does the same for a whole
     * process; an explicit call here outranks the environment in both
     * directions.
     *
     * Setting BOTH batch and partitions leaves autopilot nothing to decide, so
     * no autopilot parameter is sent in that case either, whatever this flag
     * says.
     */
    public function autopilot(bool $enabled = true): static
    {
        $this->consumeAutopilot = $enabled;
        return $this;
    }

    /**
     * This builder's resolved autopilot decision: its own flag when set,
     * otherwise the client-wide default settled in the Queen constructor.
     */
    private function autopilotEnabled(): bool
    {
        return $this->consumeAutopilot ?? !$this->queen->autopilotOff();
    }

    public function limit(int $count): static
    {
        $this->consumeLimit = $count;
        return $this;
    }

    public function idleMillis(int $millis): static
    {
        $this->consumeIdleMillis = $millis;
        return $this;
    }

    /**
     * consume(): the loop acks after the handler and nacks when it throws. On
     * unless autoAck(false); the pop it sends stays leased either way.
     *
     * No effect on pop(): it never reaches the wire. For the broker's
     * at-most-once commit at delivery on a pop, use commitOnDelivery().
     */
    public function autoAck(bool $enabled): static
    {
        $this->consumeAutoAck = $enabled;
        return $this;
    }

    public function wait(bool $enabled): static
    {
        $this->consumeWait = $enabled;
        return $this;
    }

    public function timeoutMillis(int $millis): static
    {
        $this->consumeTimeoutMillis = $millis;
        return $this;
    }

    /**
     * Override the queue's visibility timeout for this consumer/pop.
     *
     * This is especially useful for framework queue workers: their process
     * timeout must remain shorter than the broker lease, otherwise a slow job
     * may be delivered to a second worker while the first one is still alive.
     */
    public function leaseSeconds(int $seconds): static
    {
        $this->consumeLeaseSeconds = max(1, $seconds);
        return $this;
    }

    public function renewLease(bool $enabled, ?int $intervalMillis = null): static
    {
        $this->consumeRenewLease = $enabled;
        if ($intervalMillis !== null) {
            $this->consumeRenewLeaseIntervalMillis = $intervalMillis;
        }
        return $this;
    }

    public function subscriptionMode(string $mode): static
    {
        $this->consumeSubscriptionMode = $mode;
        return $this;
    }

    public function subscriptionFrom(string $from): static
    {
        $this->consumeSubscriptionFrom = $from;
        return $this;
    }

    /**
     * Last-value delivery: under backlog, process only the NEWEST message per
     * partition and retire the rest.
     *
     * For command-style queues where one partition is one logical task key and
     * only the freshest pending message matters ("recompute entity X"). The
     * broker delivers exactly the newest visible message of a partition and the
     * ack commits the whole span behind it, so a 4,000,000-message backlog over
     * 12 dirty keys is 12 handler invocations, not 4,000,000.
     *
     * Three things to know before switching it on:
     *
     *  - It is a property of the consumer GROUP, not of this call. The first
     *    consumer to register the group fixes it; every later consumer of that
     *    group gets the stored setting whatever it asks for, and is warned once
     *    if it disagreed. That is what lets `workers` conflate while `audit`
     *    reads every message on the same queue.
     *  - It needs a group(). Queue mode is a shared cursor with no group
     *    identity to hang a policy on, and the broker answers 400.
     *  - It cannot be combined with commitOnDelivery(), which the broker also
     *    refuses with a 400: a commit at delivery takes no lease, so a crashed
     *    handler would lose the newest state — the one thing conflation exists
     *    to guarantee gets processed.
     *
     * Requires broker >= 1.1.0. Against an older one the consume loop raises
     * ConflationUnsupportedException on the first response rather than quietly
     * draining the backlog message by message.
     */
    public function conflation(bool $enabled = true): static
    {
        $this->consumeConflation = $enabled;
        return $this;
    }

    /**
     * A filtered consumer group: the group gets only the messages that match,
     * and its lag counts only those.
     *
     *     $queen->queue('order-events')->group('billing')->subscriptionMode('all')
     *         ->where('data.kind', 'in', ['order.paid', 'order.refunded'])
     *         ->consume($handler)->execute();
     *
     * where($field, $op, $value) calls are ANDed and travel as a list of
     * conditions; where("data.kind in ('order.paid', 'order.refunded') and
     * data.total > 100") says the same as one string, and is then the whole
     * filter (see Support\Where for the fields and the ops). A list of
     * conditions is taken too.
     *
     * Like subscriptionMode(), it is the GROUP's: it goes with every pop of
     * this builder, the group's first pop fixes it, and a pop with another
     * where is refused (400 where_mismatch). Admin::setConsumerGroupWhere()
     * changes it on purpose. A group that already reads the queue unfiltered
     * cannot start filtering: name a new group. subscriptionMode('all') or
     * subscriptionFrom() start it with the history (the broker catches it up;
     * the first pops may take a few seconds).
     *
     * It needs a group() (the broker refuses one without, 400) and a queue: a
     * namespace or task pop cannot filter, and throws a LogicException here.
     * Needs a cluster that reads catalogue version 8 (cluster_version
     * otherwise). A broker that filters says so on every answer, empty ones
     * too (`"filtered":true`); one that does not would hand out the whole
     * queue, so its first answer throws RoutingUnsupportedException, before a
     * message is returned.
     */
    public function where(string|array $field, ?string $op = null, mixed $value = null): static
    {
        if (is_array($field) && $op !== null) {
            throw new \InvalidArgumentException('where(): a list of conditions takes no op');
        }
        $where = is_string($field) && $op !== null
            ? [Where::condition($field, $op, $value)]
            : Where::of($field);

        if ($this->consumeWhere === null) {
            $this->consumeWhere = $where;
        } elseif (is_array($this->consumeWhere) && is_array($where)) {
            $this->consumeWhere = [...$this->consumeWhere, ...$where];
        } else {
            throw new \LogicException(
                'where(): a string is the whole filter; write every condition in it, or call where($field, $op, $value) for each'
            );
        }
        return $this;
    }

    public function each(): static
    {
        $this->consumeEach = true;
        return $this;
    }

    // ===========================
    // Consume (callback-based)
    // ===========================

    public function consume(\Closure $handler): ConsumeBuilder
    {
        $this->refuseCommitOnDelivery('consume()');

        return new ConsumeBuilder($this->httpClient, $this->queen, $handler, $this->buildConsumeOptions());
    }

    // ===========================
    // High-Level Consumer (rdkafka-style)
    // ===========================

    public function getConsumer(): HighLevelConsumer
    {
        $this->refuseCommitOnDelivery('getConsumer()');

        return new HighLevelConsumer($this->httpClient, $this->queen, $this->buildConsumeOptions());
    }

    // ===========================
    // Pop
    // ===========================

    /**
     * Commit the messages of pop(), popResult() and popDetached() at delivery.
     *
     * The broker moves the consumer group's cursor past the messages as it
     * hands them out: no lease, nothing to ack (the messages come back with an
     * empty leaseId). That is at-most-once: a crash after the pop loses them.
     * The request carries autoAck=true, the parameter every 2.x broker reads.
     *
     * A pop option only. consume() and getConsumer() always lease, so they
     * throw a LogicException when this is set. The broker refuses it together
     * with conflation() (400).
     */
    public function commitOnDelivery(bool $enabled = true): static
    {
        $this->commitOnDelivery = $enabled;
        return $this;
    }

    public function pop(): array
    {
        return $this->popWithDecision()['messages'];
    }

    /**
     * Claim messages and report what the broker chose for this pop.
     *
     * The same call as pop() — this is the shape that also carries the additive
     * `autopilot` echo, which is null when this pop did not engage autopilot or
     * the broker is older than 1.2.
     *
     *   ['messages' => array, 'autopilot' => ['partitions' => int, 'batch' => int, 'waitMillis' => int]|null]
     *
     * @return array{messages: array, autopilot: array{partitions: int, batch: int, waitMillis: int}|null}
     */
    public function popResult(): array
    {
        return $this->popWithDecision();
    }

    private function popRequestPath(): string
    {
        $path = $this->buildPopPath();

        // Batch, partitions and with them the autopilot flag. The RULE for which
        // of the three travel lives in one place (Support\PopAutopilot) because
        // this SDK has three pop param builders; only the PLACEMENT is here, and
        // it is the pre-autopilot placement so an autopilot-off request is
        // byte-identical to the one this SDK used to send.
        $sizing = PopAutopilot::sizing(
            $this->consumeBatch,
            $this->consumeMaxPartitions,
            Defaults::POP_DEFAULTS['batch'],
            $this->autopilotEnabled()
        );

        $params = [];
        if ($sizing['autopilot']) {
            $params['autopilot'] = 'true';
        }
        if ($sizing['batch'] !== null) {
            $params['batch'] = $sizing['batch'];
        }
        $params['wait'] = $this->consumeWait ? 'true' : 'false';
        $params['timeout'] = (string) $this->consumeTimeoutMillis;

        if ($this->consumeLeaseSeconds !== null) {
            $params['leaseSeconds'] = (string) $this->consumeLeaseSeconds;
        }

        if ($this->group !== null) {
            $params['consumerGroup'] = $this->group;
        }
        if ($this->namespace !== null) {
            $params['namespace'] = $this->namespace;
        }
        if ($this->task !== null) {
            $params['task'] = $this->task;
        }
        // Sent only when true, where earlier SDKs placed it: an absent autoAck
        // is the broker's leased default.
        if ($this->commitOnDelivery) {
            $params['autoAck'] = 'true';
        }
        if ($this->consumeSubscriptionMode !== null) {
            $params['subscriptionMode'] = $this->consumeSubscriptionMode;
        }
        if ($this->consumeSubscriptionFrom !== null) {
            $params['subscriptionFrom'] = $this->consumeSubscriptionFrom;
        }
        // Under autopilot a pinned width travels even when it is 1, because 1 is
        // then a decision and not the absence of one.
        if ($sizing['partitions'] !== null) {
            $params['partitions'] = $sizing['partitions'];
        }
        // Only ever sent when true: the broker treats presence as opt-in, and an explicit conflation=false would read
        // as a DISAGREEMENT with a group whose stored policy is true.
        if ($this->consumeConflation) {
            $params['conflation'] = 'true';
        }
        // Last, and only when set: a pop without a where is the request this
        // SDK has always sent.
        if ($this->consumeWhere !== null) {
            $this->refuseWhereWithoutQueue();
            $params['where'] = Where::param($this->consumeWhere);
        }

        return "{$path}?" . http_build_query($params);
    }

    /** @return array{messages: array, autopilot: array{partitions: int, batch: int, waitMillis: int}|null} */
    private function popWithDecision(): array
    {
        // wait=true is a long-poll: on 429 it should back off and keep waiting
        // rather than give up after the bounded push-like budget.
        $retryKind = $this->consumeWait ? Retry429Policy::KIND_POP : null;
        $route = RouteHint::forPop($this->queueName, $this->namespace);
        $result = $this->httpClient->get($this->popRequestPath(), $this->popRequestTimeoutMillis(), $this->getAffinityKey(), $retryKind, $route);

        return $this->popDecision($result);
    }

    /**
     * Send this pop and return as soon as it is on the wire; settlePop()
     * reads the messages. One attempt against one backend, no 429 retry.
     */
    public function popDetached(): PromiseInterface
    {
        return $this->httpClient->getDetached(
            $this->popRequestPath(),
            $this->getAffinityKey(),
            RouteHint::forPop($this->queueName, $this->namespace),
        );
    }

    /**
     * The messages of a popDetached() request, waiting at most
     * $timeoutMillis or else the pop's own request budget.
     *
     * @throws \Throwable when the request failed or got no answer in time
     */
    public function settlePop(PromiseInterface $pop, ?int $timeoutMillis = null): array
    {
        return $this->popDecision(
            $this->httpClient->settleDetached($pop, $timeoutMillis ?? $this->popRequestTimeoutMillis()),
        )['messages'];
    }

    private function popRequestTimeoutMillis(): int
    {
        return $this->consumeTimeoutMillis + 5000;
    }

    /** @return array{messages: array, autopilot: array{partitions: int, batch: int, waitMillis: int}|null} */
    private function popDecision(mixed $result): array
    {
        // Before the empty-response shortcut below, not after: an old broker's
        // empty pop is a bodiless 204 that arrives here as null, and that is
        // exactly the response an idle conflating consumer must not mistake for
        // "working" (PLAN_CONFLATION §4).
        ConflationGuard::check(
            $result,
            $this->consumeConflation,
            $this->queueName,
            $this->group,
            $this->namespace,
            $this->task
        );
        // The same for a filtered group: a broker that does not filter answers
        // a 204 or no echo, and its messages are the whole queue's.
        FilterGuard::check($result, $this->consumeWhere !== null, $this->queueName, $this->group);

        // The broker's own account of how it sized this pop, when the request
        // engaged autopilot and the answer had a body to carry it (a bodiless
        // 204 cannot, so an empty short pop reports null).
        $autopilot = PopAutopilot::decision($result);

        if (!$result || !isset($result['messages'])) {
            return ['messages' => [], 'autopilot' => $autopilot];
        }

        return [
            'messages' => array_filter($result['messages'], fn($msg) => $msg !== null),
            'autopilot' => $autopilot,
        ];
    }

    // ===========================
    // Buffer
    // ===========================

    public function flushBuffer(): void
    {
        if ($this->queueName === null) {
            throw new \RuntimeException('Queue name is required for buffer flush');
        }
        $queueAddress = "{$this->queueName}/{$this->partition}";
        $this->bufferManager->flushBuffer($queueAddress);
    }

    // ===========================
    // Reads by offset
    // ===========================

    /**
     * Every record of these partitions, read by offset: no lease, no cursor,
     * nothing to ack. Answers an array keyed by partition name of
     * ['partition', 'records', 'highWatermark', 'logStartOffset', 'nextOffset']:
     *
     *     $read = $queen->queue('orders')->fetch(['customer-42', 'customer-7']);
     *     array_column($read['customer-42']['records'], 'payload');
     *
     * $offsets (['name' => offset]) starts a partition later than its oldest
     * kept record, e.g. at the 'nextOffset' of an earlier read. $maxBytes caps
     * the payload bytes of one call. See Queen\Reads\OffsetReads.
     *
     * @param string|array<int|string> $partitions
     * @param array<string,int> $offsets
     */
    public function fetch(string|array $partitions, array $offsets = [], int $maxBytes = OffsetReads::DEFAULT_MAX_BYTES): array
    {
        if ($this->queueName === null) {
            throw new \RuntimeException('Queue name is required for fetch');
        }
        return OffsetReads::fetch($this->httpClient, $this->queueName, $partitions, $offsets, $maxBytes);
    }

    /**
     * The partitions written at or after $since (a DateTimeInterface or an
     * ISO-8601 string; null lists them all): ['partitions' => [...],
     * 'safeTime' => ...]. Pass 'safeTime' as the next $since.
     *
     *     $changed = $queen->queue('orders')->changedSince(new DateTimeImmutable('-10 minutes'));
     *     array_column($changed['partitions'], 'name');
     */
    public function changedSince(\DateTimeInterface|string|null $since = null): array
    {
        if ($this->queueName === null) {
            throw new \RuntimeException('Queue name is required for changedSince');
        }
        return OffsetReads::changedSince($this->httpClient, $this->queueName, $since);
    }

    // ===========================
    // DLQ
    // ===========================

    public function dlq(?string $consumerGroup = null): DLQBuilder
    {
        if ($this->queueName === null) {
            throw new \RuntimeException('Queue name is required for DLQ operations');
        }
        return new DLQBuilder($this->httpClient, $this->queueName, $consumerGroup, $this->partition);
    }

    // ===========================
    // Private helpers
    // ===========================

    /**
     * The read loops pop leased and cannot honour a commit at delivery; leasing
     * silently would not be what the caller asked for.
     */
    private function refuseCommitOnDelivery(string $loop): void
    {
        if ($this->commitOnDelivery) {
            throw new \LogicException("commitOnDelivery() is a pop() option; {$loop} always leases its messages");
        }
    }

    /**
     * A namespace or task pop discovers its queues, and the broker filters
     * only a named queue's group: such a pop would hand out every message.
     */
    private function refuseWhereWithoutQueue(): void
    {
        if ($this->consumeWhere !== null && $this->queueName === null) {
            throw new \LogicException(
                "where() filters a queue's consumer group: name the queue (\$queen->queue('orders')->group(..)->where(..)); a namespace or task pop cannot filter"
            );
        }
    }

    private function buildConsumeOptions(): array
    {
        $this->refuseWhereWithoutQueue();

        return [
            'queue' => $this->queueName,
            'partition' => $this->partition !== 'Default' ? $this->partition : null,
            'namespace' => $this->namespace,
            'task' => $this->task,
            'group' => $this->group,
            'concurrency' => $this->consumeConcurrency,
            'supervision' => $this->consumeSupervision,
            'batch' => $this->consumeBatch,
            'limit' => $this->consumeLimit,
            'idleMillis' => $this->consumeIdleMillis,
            'autoAck' => $this->consumeAutoAck ?? Defaults::CONSUME_DEFAULTS['autoAck'],
            'wait' => $this->consumeWait,
            'timeoutMillis' => $this->consumeTimeoutMillis,
            'leaseSeconds' => $this->consumeLeaseSeconds,
            'renewLease' => $this->consumeRenewLease,
            'renewLeaseIntervalMillis' => $this->consumeRenewLeaseIntervalMillis,
            'subscriptionMode' => $this->consumeSubscriptionMode,
            'subscriptionFrom' => $this->consumeSubscriptionFrom,
            'each' => $this->consumeEach,
            'maxPartitions' => $this->consumeMaxPartitions,
            'conflation' => $this->consumeConflation,
            'where' => $this->consumeWhere,
            // Resolved here so the consumers see a decision and not a null.
            // batch and maxPartitions keep their null when autopilot is on, and
            // that null has to survive all the way to the param builders: it is
            // the ONLY record that the user said nothing about that dimension.
            'autopilot' => $this->autopilotEnabled(),
        ];
    }

    private function buildPopPath(): string
    {
        if ($this->queueName !== null) {
            if ($this->partition !== 'Default') {
                return '/api/v1/pop/queue/' . rawurlencode($this->queueName)
                    . '/partition/' . rawurlencode($this->partition);
            }
            return '/api/v1/pop/queue/' . rawurlencode($this->queueName);
        }

        if ($this->namespace !== null || $this->task !== null) {
            return '/api/v1/pop';
        }

        throw new \RuntimeException('Must specify queue, namespace, or task for pop operation');
    }
}
