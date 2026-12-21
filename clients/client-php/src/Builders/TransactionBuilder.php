<?php

namespace Queen\Builders;

use Queen\Http\HttpClient;
use Queen\Http\RouteHint;
use Queen\Lock;
use Queen\Support\Headers;
use Queen\Support\KvOp;
use Queen\Support\TimerOp;
use Queen\Support\Uuid;

class TransactionBuilder
{
    private HttpClient $httpClient;
    private array $operations = [];
    private array $requiredLeases = [];
    private array $kvOperations = [];
    private array $timerOperations = [];
    /**
     * Lock handles whose permit this bundle commits under. Kept as handles,
     * not as operations: the token is read when commit() sends, because a
     * renew between here and there changes it.
     *
     * @var Lock[]
     */
    private array $guards = [];

    public function __construct(HttpClient $httpClient)
    {
        $this->httpClient = $httpClient;
    }

    public function ack(array|object $messages, string $status = 'completed', array $context = []): static
    {
        $msgs = is_array($messages) && (isset($messages[0]) || empty($messages)) ? $messages : [$messages];

        foreach ($msgs as $msg) {
            if (is_string($msg)) {
                $transactionId = $msg;
                $partitionId = null;
                $leaseId = null;
            } else {
                $msg = (array) $msg;
                $transactionId = $msg['transactionId'] ?? $msg['id'] ?? null;
                $partitionId = $msg['partitionId'] ?? null;
                $leaseId = $msg['leaseId'] ?? null;
            }

            if ($transactionId === null) {
                throw new \InvalidArgumentException('Message must have transactionId or id property');
            }

            if ($partitionId === null) {
                throw new \InvalidArgumentException('Message must have partitionId property to ensure message uniqueness');
            }

            $operation = [
                'type' => 'ack',
                'transactionId' => $transactionId,
                'partitionId' => $partitionId,
                'status' => $status,
            ];

            if (isset($context['consumerGroup'])) {
                $operation['consumerGroup'] = $context['consumerGroup'];
            }

            // Each ACK names its own lease. A Queen 2 broker fences an ACK
            // with the lease the operation carries, and lends it one from
            // requiredLeases only when the bundle names a single lease: in a
            // bundle spanning two leases, an ACK without its own would be
            // applied whoever holds its partition now. 1.x brokers read the
            // operation's lease before requiredLeases too.
            if (is_string($leaseId) && $leaseId !== '') {
                $operation['leaseId'] = $leaseId;
            }

            $this->operations[] = $operation;

            if ($leaseId !== null) {
                $this->requiredLeases[] = $leaseId;
            }
        }

        return $this;
    }

    /**
     * @internal Operations already in the wire format, and the leases they
     *           require, sent as they are: a hand-back that a Laravel worker
     *           journaled before it crashed (HandBackJournal).
     *
     * @param list<array> $operations
     * @param list<string> $requiredLeases
     */
    public function wire(array $operations, array $requiredLeases): static
    {
        array_push($this->operations, ...array_values($operations));
        array_push($this->requiredLeases, ...array_values($requiredLeases));

        return $this;
    }

    /**
     * Returns a sub-builder for push operations on a queue
     */
    public function queue(string $queueName): TransactionQueueBuilder
    {
        return new TransactionQueueBuilder($this, $queueName);
    }

    /**
     * Key/value writes and reads that commit WITH the acks and pushes of this
     * bundle, in one transaction.
     *
     * This — not `$queen->kv()` — is the primary fence. A marker written here
     * shares its fate with the ack: an expired lease fails the whole bundle and
     * the write never happened, which compare-and-swap cannot do, because an
     * `expect` on a still-matching version succeeds even from a zombie
     * consumer.
     *
     * `required: true` on an operation escalates a lost precondition into a
     * refusal of the WHOLE bundle. That is the idempotency idiom: put the
     * marker with required, and the redelivery that finds it already there does
     * not re-push and does not re-ack. commit() RETURNS that verdict rather
     * than throwing — see commit().
     *
     * getPrefix is deliberately absent: unbounded read work has no place inside
     * a transaction that holds the outermost lock space. get and getMany are
     * here because the caller fixes their cost.
     */
    public function kv(string $namespace): TransactionKvBuilder
    {
        return new TransactionKvBuilder($this, $namespace);
    }

    /**
     * Commit this bundle only while $lock is held.
     *
     *     $lock = $queen->lock('daily-report', ['ttlSeconds' => 30]);
     *     if (!$lock->acquire()) {
     *         return;
     *     }
     *     $result = $queen->transaction()
     *         ->guard($lock)
     *         ->queue('reports')->push([['data' => $report]])
     *         ->commit();
     *     if (($result['reason'] ?? null) === 'kv_precondition') {
     *         // The lock is somebody else's now. Nothing was pushed.
     *     }
     *
     * The guard is a `check` of the permit's row at the lock's token,
     * required: the broker judges it in the same log entry as the acks,
     * pushes, keys and timers beside it. A holder that was paused past its
     * lifetime and replaced commits NOTHING — which the lock by itself cannot
     * promise, since nobody stops an expired holder from running.
     *
     * The token is read when commit() sends. A guard that loses is the
     * verdict, returned like any lost required precondition, and the handle
     * then holds nothing.
     *
     * commit() throws LockNotHeldException when the handle holds nothing: a
     * step that asked for a guard must not go out without one.
     */
    public function guard(Lock $lock): static
    {
        $this->guards[] = $lock;
        return $this;
    }

    /**
     * Timers scheduled or cancelled WITH this bundle, in one transaction.
     *
     * The saga shape this exists for: ack the message, push the next step, and
     * schedule the compensation timer, atomically — so there is no window in
     * which the step happened and the timer did not.
     *
     * A cancel placed here inherits the transaction's class and can be refused
     * with the rest of the bundle. Timers::cancel() has a route that is never
     * blocked; use it when the cancel must land no matter what.
     */
    public function timers(string $queueName): TransactionTimerBuilder
    {
        return new TransactionTimerBuilder($this, $queueName);
    }

    /**
     * The lock whose guard is the precondition a rolled-back bundle names, if
     * it is one of this bundle's. `failedIndex` is in the FLAT space of
     * `results`: every pushed item, every link and every ack first, then the
     * `kv` rider, whose first operations are the guards.
     */
    private function failedGuard(array $result): ?Lock
    {
        $index = $result['failedIndex'] ?? null;
        if ($this->guards === [] || !is_int($index)) {
            return null;
        }

        $flatOperations = 0;
        foreach ($this->operations as $operation) {
            $flatOperations += ($operation['type'] ?? null) === 'push'
                ? count($operation['items'] ?? [])
                : 1;
        }

        return $this->guards[$index - $flatOperations] ?? null;
    }

    /**
     * @internal Used by TransactionKvBuilder
     */
    public function addKvOperation(array $operation): void
    {
        $this->kvOperations[] = $operation;
    }

    /**
     * @internal Used by TransactionTimerBuilder
     */
    public function addTimerOperation(array $operation): void
    {
        $this->timerOperations[] = $operation;
    }

    /**
     * @internal Used by TransactionQueueBuilder
     */
    public function addPushOperation(string $queueName, ?string $partition, array $items): void
    {
        $this->operations[] = [
            'type' => 'push',
            'items' => array_map(function (array $item) use ($queueName, $partition) {
                $payloadValue = $item['data'] ?? $item['payload'] ?? $item;

                // Same contract as QueueBuilder::push: the caller's transactionId
                // is what makes a retried transaction idempotent inside the dedup
                // window, so it has to reach the wire. Absent, mint one here
                // rather than leaving the broker to do it.
                $result = [
                    'queue' => $queueName,
                    'payload' => $payloadValue,
                    'transactionId' => $item['transactionId'] ?? Uuid::v7(),
                ];

                if ($partition !== null) {
                    $result['partition'] = $partition;
                }

                if (isset($item['traceId'])) {
                    $result['traceId'] = $item['traceId'];
                }

                // As in QueueBuilder::push: beside the payload, and left out
                // when there are none. An item that is its own payload keeps
                // every key in it.
                $headers = isset($item['data']) || isset($item['payload'])
                    ? Headers::wire($item['headers'] ?? null)
                    : null;
                if ($headers !== null) {
                    $result['headers'] = $headers;
                }

                return $result;
            }, $items),
        ];
    }

    /**
     * @internal Used by TransactionQueueBuilder: one `link` operation per
     *           message, so each is one result of the bundle.
     */
    public function addLinkOperation(string $queueName, ?string $partition, array|object $messages, array $headers): void
    {
        $msgs = is_array($messages) && (isset($messages[0]) || empty($messages)) ? $messages : [$messages];
        $wireHeaders = Headers::wire($headers);

        foreach ($msgs as $msg) {
            $operation = ['type' => 'link', 'queue' => $queueName];
            if ($partition !== null) {
                $operation['partition'] = $partition;
            }
            $operation['from'] = self::linkSource((array) $msg);
            if ($wireHeaders !== null) {
                $operation['headers'] = $wireHeaders;
            }

            $this->operations[] = $operation;
        }
    }

    /**
     * The message a link stands for, named as a pop returned it: its
     * partitionId, offset and transactionId, and the consumerGroup that
     * popped it, which a scoped credential must be allowed to consume the
     * source with. A feed entry's partitionId is a UUID, so a message without
     * a numeric one is named by its queue and partition instead.
     */
    private static function linkSource(array $msg): array
    {
        $transactionId = $msg['transactionId'] ?? null;
        $offset = $msg['offset'] ?? null;
        if (is_string($offset) && preg_match('/^\d+$/D', $offset) === 1) {
            $offset = (int) $offset;
        }
        if (!is_string($transactionId) || $transactionId === '' || !is_int($offset) || $offset < 0) {
            throw new \InvalidArgumentException('link: a message needs its transactionId and offset, as a pop returns them');
        }

        $partitionId = $msg['partitionId'] ?? null;
        if (is_int($partitionId)) {
            $partitionId = (string) $partitionId;
        }
        if (is_string($partitionId) && preg_match('/^\d+$/D', $partitionId) === 1) {
            $from = ['partitionId' => $partitionId];
        } elseif (is_string($msg['queue'] ?? null) && $msg['queue'] !== ''
            && is_string($msg['partition'] ?? null) && $msg['partition'] !== '') {
            $from = ['queue' => $msg['queue'], 'partition' => $msg['partition']];
        } else {
            throw new \InvalidArgumentException(
                'link: a message needs its partitionId, as a pop returns it, or its queue and partition'
            );
        }
        $from['offset'] = $offset;
        $from['transactionId'] = $transactionId;

        $group = $msg['consumerGroup'] ?? null;
        if (is_string($group) && $group !== '') {
            $from['consumerGroup'] = $group;
        }

        return $from;
    }

    /**
     * @return array the broker's answer.
     *
     * THE ONE FAILURE THAT DOES NOT THROW. When an operation carried
     * `required: true` and lost its precondition, the broker answers HTTP 200
     * with success:false and reason:"kv_precondition", plus failedIndex,
     * kvReason, version and value. That is the EXPECTED outcome of every
     * legitimate redelivery — it is the idempotency marker doing its job — so
     * commit() RETURNS it. Throwing on the single most frequent outcome of the
     * product's number-one use case would put the happy path inside every
     * caller's catch block, and would put it in their error metrics and retry
     * policies too.
     *
     *     $result = $tx->ack($msg)
     *         ->kv('saga')->putIfAbsent($orderId, ['step' => 'reserved'],
     *                                   ['ttlSeconds' => 86400, 'required' => true])
     *         ->queue('payments')->push([['data' => $charge]])
     *         ->commit();
     *
     *     if (($result['reason'] ?? null) === 'kv_precondition') {
     *         // Somebody already did this. Nothing was pushed, nothing acked.
     *     }
     *
     * `failedIndex` is in the FLAT index space: `operations` first, then the kv
     * array, then timers.
     *
     * Every other failure still throws, exactly as before.
     */
    public function commit(): array
    {
        if (empty($this->operations) && empty($this->kvOperations) && empty($this->timerOperations)
            && empty($this->guards)) {
            throw new \RuntimeException('Transaction has no operations to commit');
        }

        $body = [
            'operations' => $this->operations,
            'requiredLeases' => array_values(array_unique($this->requiredLeases)),
        ];

        // TOP-LEVEL arrays, never elements of `operations`, and OMITTED when
        // empty, never sent as null or []: a bundle with no riders is
        // byte-for-byte the bundle this client has always sent. The guards go
        // first: guard i is op i of the rider. Lock::guard() throws for a
        // handle that holds nothing, before anything is sent.
        $kv = array_merge(
            array_map(static fn(Lock $lock): array => $lock->guard(), $this->guards),
            array_values($this->kvOperations)
        );
        if ($kv !== []) {
            $body['kv'] = $kv;
        }
        if ($this->timerOperations !== []) {
            $body['timers'] = array_values($this->timerOperations);
        }

        $route = RouteHint::forTransaction(
            $this->operations,
            $body['requiredLeases'],
            $kv,
            $this->timerOperations,
        );
        $result = $this->httpClient->post('/api/v1/transaction', $body, route: $route);

        if (!($result['success'] ?? false)) {
            if (($result['reason'] ?? null) === 'kv_precondition') {
                // The guard of one of this bundle's locks: the permit expired,
                // was released, or is somebody else's. The handle says so.
                $lock = $this->failedGuard($result);
                if ($lock !== null) {
                    $lock->markLost();
                }
                return $result;
            }

            $error = $result['error'] ?? 'Transaction failed';
            $txId = $result['transactionId'] ?? null;
            $msg = $txId ? "Transaction {$txId} failed: {$error}" : "Transaction failed: {$error}";
            throw new \RuntimeException($msg);
        }

        return $result;
    }
}

/**
 * KV operations scoped to one namespace, inside a transaction.
 *
 * Every method returns the parent builder, so a bundle reads as one chain. The
 * operation shapes come from Queen\Support\KvOp, shared with the standalone
 * client, so the two surfaces cannot drift.
 */
class TransactionKvBuilder
{
    private TransactionBuilder $parent;
    private string $namespace;

    public function __construct(TransactionBuilder $parent, string $namespace)
    {
        $this->parent = $parent;
        $this->namespace = $namespace;
    }

    public function get(string $key): TransactionBuilder
    {
        $this->parent->addKvOperation(KvOp::get($this->namespace, $key));
        return $this->parent;
    }

    public function getMany(array $keys): TransactionBuilder
    {
        $this->parent->addKvOperation(KvOp::getMany($this->namespace, $keys));
        return $this->parent;
    }

    public function put(string $key, mixed $value, array $opts = []): TransactionBuilder
    {
        $this->parent->addKvOperation(KvOp::put($this->namespace, $key, $value, $opts));
        return $this->parent;
    }

    public function putIfAbsent(string $key, mixed $value, array $opts = []): TransactionBuilder
    {
        $this->parent->addKvOperation(KvOp::putIfAbsent($this->namespace, $key, $value, $opts));
        return $this->parent;
    }

    public function delete(string $key, array $opts = []): TransactionBuilder
    {
        $this->parent->addKvOperation(KvOp::delete($this->namespace, $key, $opts));
        return $this->parent;
    }

    public function incr(string $key, int|float $delta, array $opts = []): TransactionBuilder
    {
        $this->parent->addKvOperation(KvOp::incr($this->namespace, $key, $delta, $opts));
        return $this->parent;
    }

    /**
     * A precondition on a key the bundle does not write: `expect` is the
     * version it must be at, or 0 for a key that must not exist. With
     * `required: true` it is the bundle's gate; without, only a look.
     */
    public function check(string $key, array $opts = []): TransactionBuilder
    {
        $this->parent->addKvOperation(KvOp::check($this->namespace, $key, $opts));
        return $this->parent;
    }
}

/**
 * Timer operations scoped to one destination queue, inside a transaction.
 */
class TransactionTimerBuilder
{
    private TransactionBuilder $parent;
    private string $queueName;

    public function __construct(TransactionBuilder $parent, string $queueName)
    {
        $this->parent = $parent;
        $this->queueName = $queueName;
    }

    public function schedule(string $timerKey, int $delayMs, mixed $payload, array $opts = []): TransactionBuilder
    {
        $this->parent->addTimerOperation(TimerOp::schedule($this->queueName, $timerKey, $delayMs, $payload, $opts));
        return $this->parent;
    }

    public function reschedule(string $timerKey, int $delayMs, mixed $payload, array $opts = []): TransactionBuilder
    {
        $this->parent->addTimerOperation(TimerOp::reschedule($this->queueName, $timerKey, $delayMs, $payload, $opts));
        return $this->parent;
    }

    /**
     * A cancel here shares the bundle's fate — and its class, so a blocked
     * cluster can refuse it. Timers::cancel() is the route that never is.
     */
    public function cancel(string $timerKey, ?string $txn = null): TransactionBuilder
    {
        $this->parent->addTimerOperation(TimerOp::cancel($this->queueName, $timerKey, $txn));
        return $this->parent;
    }
}

class TransactionQueueBuilder
{
    private TransactionBuilder $parent;
    private string $queueName;
    private ?string $partition = null;

    public function __construct(TransactionBuilder $parent, string $queueName)
    {
        $this->parent = $parent;
        $this->queueName = $queueName;
    }

    public function partition(string $partition): static
    {
        $this->partition = $partition;
        return $this;
    }

    public function push(array $items): TransactionBuilder
    {
        $this->parent->addPushOperation($this->queueName, $this->partition, $items);
        return $this->parent;
    }

    /**
     * Forward messages this worker holds to this queue without sending their
     * payloads again: each becomes a message here with the same id and
     * transactionId, committed with the rest of the bundle or not at all.
     *
     *     $queen->transaction()
     *         ->ack($message, 'completed', ['consumerGroup' => 'review'])
     *         ->queue('manual-review')->partition($message['partition'])
     *         ->link([$message], ['review-reason' => 'amount'])
     *         ->commit();
     *
     * $messages is one message or a list, as a pop returned them (their
     * partitionId, offset and transactionId name them). $headers are this
     * link's own, over the message's: a reader gets the message's headers
     * with these written over them. A second link of one message into one
     * partition is a duplicate inside its dedup window, so a retried bundle
     * links once.
     *
     * commit() throws when a link cannot be made: the message is gone
     * (source_gone), the offset holds another message (source_mismatch), the
     * target is a reading queue (reading_queue), or the cluster is older than
     * catalogue version 8 (cluster_version).
     */
    public function link(array|object $messages, array $headers = []): TransactionBuilder
    {
        $this->parent->addLinkOperation($this->queueName, $this->partition, $messages, $headers);
        return $this->parent;
    }
}
