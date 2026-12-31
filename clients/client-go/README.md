# QueenMQ Go Client

A high-performance Go client for [QueenMQ](https://github.com/queen-mq/queen), a kernel for distributed systems: what a kernel gives a program (queues, memory, timers, locks), QueenMQ gives a distributed system, and they commit together, in its own replicated log.

## Installation

```bash
go get github.com/smartpricing/queen/clients/client-go/v3
```

## Quick Start

```go
package main

import (
    "context"
    "fmt"
    "log"

    queen "github.com/smartpricing/queen/clients/client-go/v3"
)

func main() {
    // Create client
    client, err := queen.New("http://localhost:6632")
    if err != nil {
        log.Fatal(err)
    }
    defer client.Close(context.Background())

    ctx := context.Background()

    // Create a queue
    _, err = client.Queue("my-queue").Create().Execute(ctx)
    if err != nil {
        log.Fatal(err)
    }

    // Push a message
    _, err = client.Queue("my-queue").Push(map[string]interface{}{
        "hello": "world",
    }).Execute(ctx)
    if err != nil {
        log.Fatal(err)
    }

    // Consume messages
    err = client.Queue("my-queue").
        Limit(1).
        Consume(ctx, func(ctx context.Context, msg *queen.Message) error {
            fmt.Printf("Received: %v\n", msg.Data)
            return nil
        }).Execute(ctx)
    if err != nil {
        log.Fatal(err)
    }
}
```

## Streaming SDK (`streams` subpackage)

The `streams` subpackage adds a fluent streaming pipeline builder with
windowing, aggregation, gates (rate limiting), and exactly-once semantics
via `/streams/v1/cycle`. 1:1 feature-equivalent with the JS / Python
streaming SDKs.

```go
import (
    queen "github.com/smartpricing/queen/clients/client-go/v3"
    "github.com/smartpricing/queen/clients/client-go/v3/streams"
    "github.com/smartpricing/queen/clients/client-go/v3/streams/helpers"
)

q, _ := queen.New("http://localhost:6632")

// Token-bucket rate limiter via .Gate()
gateFn := helpers.TokenBucketGate(helpers.TokenBucketGateOptions{
    Capacity:     100,
    RefillPerSec: 100,
})

stream := streams.From(q.Queue("requests").AsStreamSource()).
    Gate(gateFn).
    To(q.Queue("approved"))

runner, _ := stream.Run(context.Background(), streams.RunOptions{
    QueryID: "rate-limiter.airbnb",
    URL:     "http://localhost:6632",
})
defer runner.Stop()
```

**Available operators:** `Map`, `Filter`, `FlatMap`, `KeyBy`,
`WindowTumbling`, `WindowSliding`, `WindowSession`, `WindowCron`,
`Reduce`, `Aggregate`, `Gate`, `To`, `Foreach`.

**Helpers:** `helpers.TokenBucketGate(...)`, `helpers.SlidingWindowGate(...)`.

**Cross-language compatibility:** the SHA-256 `config_hash` of an operator
chain is identical across the JS, Python, and Go SDKs for the same logical
shape, so a query registered by one client can be resumed by a worker
written in another. Pass an explicit `fieldOrder` to `Aggregate` to
guarantee deterministic hashing across languages.

See [`examples/00-demo`](examples/00-demo/main.go) and
[`examples/01-stateless-enrichment`](examples/01-stateless-enrichment/main.go)
for runnable starting points.

## Features

- **Fluent API** - Intuitive builder pattern for all operations
- **Load Balancing** - Namespace-based (the default), affinity-based, round-robin and session strategies
- **Failover** - Automatic failover with health tracking
- **Client-side Buffering** - Batch messages for improved throughput
- **Consumer Groups** - Kafka-style consumer groups
- **Transactions** - Atomic ack + push operations
- **Lease Renewal** - Automatic lease renewal for long-running tasks
- **Pop Autopilot** - The broker sizes the knobs you did not set
- **Binary Wire Forms** - Opt-in binary push, compression in the client and framed pop
- **Tracing** - Built-in message tracing support

## Configuration

```go
// Single server
client, _ := queen.New("http://localhost:6632")

// Multiple servers with load balancing
client, _ := queen.New(queen.ClientConfig{
    URLs: []string{
        "http://server1:6632",
        "http://server2:6632",
    },
    LoadBalancingStrategy: "namespace", // or "affinity", "round-robin", "session"
    EnableFailover:        true,
    TimeoutMillis:         30000,
    RetryAttempts:         3,
    BearerToken:           "your-token",
})
```

## Queue Operations

### Create/Delete Queue

```go
// Create queue with default settings
client.Queue("my-queue").Create().Execute(ctx)

// Create queue with configuration
client.Queue("my-queue").Config(queen.QueueConfig{
    LeaseTime:         60,    // seconds
    RetryLimit:        3,     // retries before DLQ
    Priority:          10,    // higher = processed first
    MaxSize:           1000,  // max messages
    EncryptionEnabled: true,
}).Create().Execute(ctx)

// Delete queue
client.Queue("my-queue").Delete().Execute(ctx)
```

### Push Messages

```go
// Simple push
client.Queue("my-queue").Push(map[string]interface{}{
    "data": "value",
}).Execute(ctx)

// Push to specific partition
client.Queue("my-queue").Partition("partition-1").Push(data).Execute(ctx)

// Push with custom transaction ID
client.Queue("my-queue").Push(data).TransactionID("custom-id").Execute(ctx)

// Push multiple messages
client.Queue("my-queue").Push([]interface{}{msg1, msg2, msg3}).Execute(ctx)

// Buffered push (batches messages). The buffer is bounded: at MaxSize waiting
// messages (default 4 x MessageCount) Execute blocks, honoring ctx, until the
// flusher drains. A failed flush batch is re-queued at the front and retried
// every RetryDelayMillis — never dropped.
client.Queue("my-queue").Buffer(queen.BufferConfig{
    MessageCount: 100,  // flush after 100 messages
    TimeMillis:   1000, // or after 1 second
}).Push(data).Execute(ctx)

// Flush buffer manually
client.Queue("my-queue").FlushBuffer(ctx)
```

### Pop Messages

```go
// Pop, broker-sized (see Pop Autopilot)
messages, err := client.Queue("my-queue").Pop(ctx)

// Pop with long polling
messages, err := client.Queue("my-queue").
    Wait(true).
    TimeoutMillis(30000).
    Pop(ctx)

// Pop batch
messages, err := client.Queue("my-queue").
    Batch(10).
    Pop(ctx)

// Pop with consumer group
messages, err := client.Queue("my-queue").
    Group("my-group").
    Pop(ctx)

// Pop that commits at delivery: no lease, nothing to ack
messages, err := client.Queue("my-queue").
    Group("my-group").
    CommitOnDelivery(true).
    Pop(ctx)
```

A pop is leased: ack what it returns (see Acknowledge Messages), or the
messages come back when the lease expires. With `CommitOnDelivery(true)` the
broker moves the group's cursor past the messages as it hands them out: there
is no lease and nothing to ack. That is at-most-once, because a crash after the
pop loses the messages. It is an option of `Pop` and `PopResult`. A consumer
always leases its messages, so `Consume(...).Execute` returns
`queen.ErrCommitOnDeliveryConsume` before any request when the builder has it.

### Consume Messages

```go
// Basic consumer
client.Queue("my-queue").
    Consume(ctx, func(ctx context.Context, msg *queen.Message) error {
        // Process message
        return nil
    }).Execute(ctx)

// Consumer with options
client.Queue("my-queue").
    Group("my-group").           // Consumer group
    Concurrency(5).              // 5 parallel workers
    Batch(10).                   // 10 messages per poll
    Limit(100).                  // Stop after 100 messages
    IdleMillis(30000).           // Stop after 30s idle
    AutoAck(true).               // Auto-ack on success
    RenewLease(true, 10000).     // Renew lease every 10s
    Consume(ctx, handler).
    Execute(ctx)

// Batch consumer
client.Queue("my-queue").
    Batch(10).
    ConsumeBatch(ctx, func(ctx context.Context, msgs []*queen.Message) error {
        for _, msg := range msgs {
            // Process
        }
        return nil
    }).Execute(ctx)

// Consumer with subscription mode
client.Queue("my-queue").
    Group("my-group").
    SubscriptionMode(queen.SubscriptionModeNew). // Skip historical
    Consume(ctx, handler).
    Execute(ctx)
```

With `AutoAck(false)` the handler acks by itself and the loop sends no ack or
nack. A handler error stops the worker that ran it, and `Execute` returns the
error once every worker has stopped (at once with `Concurrency(1)`). Under
`Each()` the worker stops at the failed message, and the rest of the popped
batch does not reach the handler. The failed message comes back when its lease
expires, which spends no retry: nack it in the handler
(`client.Ack(ctx, msg, false, ...)`) when it should count against `RetryLimit`.

### Multi-Partition Pop (Drain Many Partitions Per Call)

```go
// One round-trip drains up to 200 messages spread across up to 50 partitions.
// Batch(200) is the GLOBAL cap on total messages; Partitions(50) is the
// hard cap on partitions claimed. All claimed partitions share one LeaseID
// — a single Renew() call extends every partition's lease atomically.
messages, err := client.Queue("events").
    Batch(200).
    Partitions(50).
    Wait(true).
    Pop(ctx)

// Each message carries its own partition info (per-message PartitionID,
// Partition name, LeaseID) — ACK and renew always work message-by-message
// regardless of how many partitions the batch spans.
for _, m := range messages {
    fmt.Printf("from %s: %v\n", m.Partition, m.Data)
}

// Same builder works on .Consume() for long-running workers.
// Batch(B) becomes a global cap on total messages across all claimed partitions.
client.Queue("events").
    Batch(100).
    Partitions(8).
    ConsumeBatch(ctx, func(ctx context.Context, msgs []*queen.Message) error {
        for _, m := range msgs {
            // m.PartitionID / m.Partition baked in by the server
            if err := process(m.Data); err != nil { return err }
        }
        return nil
    }).Execute(ctx)
```

**When to use:** queues with many partitions where each partition only has
a handful of new messages per polling interval (per-customer event streams,
per-tenant work queues, per-device telemetry). Reduces network round-trips
from O(P) to O(P / N) while preserving per-partition FIFO ordering.

**When not to use:** few partitions, or each one busy enough to fill
`Batch(B)` on its own. Leaving `Partitions()` unset hands the sweep width to
the broker (see Pop Autopilot below); `Partitions(1)` pins the legacy
single-partition behaviour.

`.Partitions(N)` only applies to **wildcard** pops; specifying
`.Partition("name")` ignores the cap.

### Pop Autopilot (Let the Broker Size the Pop)

Since 1.2, `Batch` and `Partitions` that you do **not** set are chosen by the
broker, per pop, from state the client cannot see: how many partitions of the
group are ready, how old their oldest ready message is, how fast messages are
arriving. The knobs you *do* set are never touched.

```go
// Both knobs are the broker's: it picks the sweep width and the budget.
client.Queue("events").Group("workers").
    Consume(ctx, handler).Execute(ctx)

// One knob pinned, one delegated: this consumer stays on one partition
// forever, and the broker sizes the batch for it.
client.Queue("events").Group("workers").Partitions(1).
    Consume(ctx, handler).Execute(ctx)
```

The request carries `autopilot=true` and simply omits the delegated knobs.
Setting both leaves nothing to decide, so nothing changes on the wire at all.

**Two ways to switch it off**, both restoring the previous client-side
defaults (batch 1, partitions 1) byte for byte:

```go
client.Queue("events").Autopilot(false).Consume(ctx, handler).Execute(ctx)
```

```bash
QUEEN_SDK_POP_AUTOPILOT=off   # whole process, read once at client creation
```

**What the broker chose** rides back on the response and is there for the
reading, along with an optional pacing hint the consume loop honours in place
of its own delay between empty polls:

```go
res, err := client.Queue("events").Group("workers").PopResult(ctx)
if res.Autopilot != nil {
    log.Printf("%d partitions, batch %d, poll again in %dms",
        res.Autopilot.Partitions, res.Autopilot.Batch, res.Autopilot.WaitMillis)
}
```

**Requires broker >= 1.2.** An older broker ignores the parameter, so the
omitted knobs take *its* defaults (batch 200, partitions 1) instead of the old
client-side ones. That is a sizing difference and nothing else — no message is
lost, reordered or duplicated — so unlike conflation it degrades silently and
on purpose. Pin the values explicitly, or turn autopilot off, if you need the
old numbers against an old broker.

### Conflation (Last-Value Delivery)

For queues where one partition is one logical key and only the newest pending
message matters ("recompute entity X", dirty-flag work): a conflating pop
returns only the **newest visible** message of a partition and commits
everything below it. A 4M-message backlog on 12 dirty partitions costs 12
handler invocations, not 4M.

```go
client.Queue("recompute").
    Group("workers").
    Conflation(true).
    Consume(ctx, func(ctx context.Context, msg *queen.Message) error {
        return recompute(msg.Partition, msg.Data) // newest state only
    }).Execute(ctx)
```

**It is a group policy, not a call flag.** The first consumer to register the
group persists it; from then on the stored value wins for every consumer of
that group. A consumer that declares the opposite is warned **once** per
`(queue, group)` per process and keeps running on the stored policy — so a
rolling deploy where half the fleet has the flag never breaks. To change a
group's policy, delete and recreate the group.

**The guarantee** is unchanged by conflation: after the last push to a
partition, at least one handler invocation *starts* after that push commits.
The broker never commits past an offset it did not observe at pop time, so a
message pushed while your handler is running is delivered on the next pop.

**Requires broker >= 1.1.0**, and the client checks rather than assumes: an
older broker ignores the query parameter and answers with the whole backlog, so
`Pop` and the consume loop fail with `queen.ErrConflationUnsupported` on the
first response instead of silently draining it message by message.

```go
if errors.Is(err, queen.ErrConflationUnsupported) {
    // the broker on the other end is older than 1.1.0
}
```

Two notes on sizing and on reading the depth endpoint:

* A conflating pop yields at most one message per partition, so `Batch(N)`
  alone does not size it — leave `Partitions()` unset and the broker sizes the
  claim from `Batch` (capped at 64 partitions per round trip), or set it.
* `Admin().GetQueueDepth()` reports both numbers: `pending` is log depth
  (positions to retire) and `effectivePending` is work depth (handler
  invocations remaining). `pending: 4000000, effectivePending: 12` is healthy
  on a conflating group and an incident on any other.

### Acknowledge Messages

```go
// Ack single message
client.Ack(ctx, msg, true, queen.AckOptions{})

// Nack (reject) message
client.Ack(ctx, msg, false, queen.AckOptions{
    Error: "Processing failed",
})

// Batch ack
client.Ack(ctx, messages, true, queen.AckOptions{
    ConsumerGroup: "my-group",
})
```

### Renew Lease

```go
// Renew single message
client.Renew(ctx, msg)

// Renew multiple messages
client.Renew(ctx, messages)

// Renew by lease ID
client.Renew(ctx, "lease-id-123")

// The broker answers 200 either way: read Success on each result. It is false,
// with Error set, when the lease expired or an ack or nack released it.
results, err := client.Renew(ctx, msg)
if err == nil && !results[0].Success {
    // The lease is gone: the message can already be with another consumer.
}
```

## Transactions

Atomic operations that either all succeed or all fail:

```go
result, err := client.Transaction().
    Ack(inputMsg, queen.AckStatusCompleted, queen.AckOptions{}).
    Queue("output-queue").Push(processedData).
    Commit(ctx)

if result.Success {
    fmt.Println("Transaction committed")
}
```

## Headers, Filtered Groups, Reading Queues and Link

Routing without copies. Everything here needs a cluster whose every broker
reads catalogue version 8: an older cluster refuses it with `cluster_version`.

### Headers

A message can carry headers: a map of strings, names of 1-64 bytes of
`a-z 0-9 . _ -` (`queen-` is the broker's prefix). They are stored in clear
(never encrypted, so no secrets or personal data), never part of deduplication,
and every read returns them: `Message.Headers`, `FetchedRecord.Headers`,
`FeedEntry.Headers`. The broker takes 64 headers and 8 KiB of them per message
by default and refuses more (400 `bad_body`).

```go
// Headers on every message of a push
client.Queue("orders").Partition("order-9137").
    Push(map[string]interface{}{"orderId": 9137, "total": 120}).
    Headers(map[string]string{"type": "order.paid", "traceparent": "00-4bf9..."}).
    Execute(ctx)

// Or per message: a PushItem brings its own transaction id and headers
client.Queue("orders").Partition("order-9137").Push([]queen.PushItem{
    {Payload: paid, TransactionID: "order-9137-paid", Headers: map[string]string{"type": "order.paid"}},
}).Execute(ctx)
```

A transaction's `Push` takes the same `PushItem`. With `BinaryPush` and
`PushCompression` the headers travel in the frames; with `BinaryPush` alone a
push whose messages carry headers goes as JSON.

### Filtered consumer groups

`Where` makes a group read only the messages that match. Several calls are
ANDed; `WhereExpr` takes the same as one string:

```go
client.Queue("order-events").Group("billing").SubscriptionMode("all").
    Where("data.kind", "in", []string{"order.paid", "order.refunded"}).
    Where("headers.region", "=", "eu").
    Consume(ctx, handler).Execute(ctx)

client.Queue("order-events").Group("audit").
    WhereExpr("data.kind in ('order.paid', 'order.refunded') and data.total > 100").
    Consume(ctx, handler).Execute(ctx)
```

Fields: `queue`, `partition`, `transactionId`, `data.<path>`, `headers.<name>`.
Ops: `=` `!=` `<` `<=` `>` `>=` `in` `exists` `prefix` `!prefix` (AND only, 16
conditions). A where is a group setting: every pop sends it and the broker fixes
it at the group's first pop. Another where for the same group, or a where on a
group that already reads the queue unfiltered, is refused (400
`where_mismatch`); change one on purpose with
`client.Admin().SetConsumerGroupWhere(ctx, "billing", "order-events", where)`.
A where needs `Group` and a queue name: `Pop` and `Consume` return
`ErrWhereNeedsGroup` or `ErrWhereNeedsQueue` before any request otherwise. A
broker that filters says so on every answer (`"filtered": true`); against one
that does not, the first pop returns `ErrWhereUnsupported` instead of handing
the group every message.

### Reading queues

A reading queue takes no pushes: it reads the matching messages of its sources,
as links (the same message, same id and transactionId, its payload stored once):

```go
client.Queue("orders-it").Config(queen.QueueConfig{
    From:        queen.ReadFrom("orders"),   // or ReadSources{{Queue: "orders", Where: ...}, {Queue: "refunds"}}
    Where:       "data.country = 'IT'",      // or conditions, as Where takes them
    PartitionBy: "same",                     // or "data.customerId", "headers.customer"
    Start:       "all",                      // "now" (the default) or every match the sources keep
    LeaseTime:   30,
    RetryLimit:  5,
}).Create().Execute(ctx)
```

A reading queue keeps what its sources keep: the broker refuses
`retentionEnabled`, `retentionSeconds`, `completedRetentionSeconds`,
`maxWaitTimeSeconds`, `dedupWindowSeconds`, `encryptionEnabled`, `maxSize` and
the `retentionSinkHold` options beside `from` (400 `reading_queue`). This SDK
sends only the options you set, so leave them unset. `Option("from", nil)` stops
reading. The answer names the queue's `route`; a broker older than reading
queues answers without one, and `Execute` returns `ErrReadingQueuesUnsupported`.
A source that reading queues read is deleted only with
`client.Queue("orders").Delete().Force(true).Execute(ctx)` (otherwise 409
`has_readers`, naming them); their links then read as gone.

### Link

`Link` hands a message to another queue without sending its payload again,
in the same commit as the rest of the transaction:

```go
client.Transaction().
    Ack(msg, queen.AckStatusCompleted, queen.AckOptions{ConsumerGroup: "workers"}).
    Queue("manual-review").Partition(msg.Partition).
    Link(msg, queen.LinkOptions{Headers: map[string]string{"review-reason": "amount"}}).
    Commit(ctx)
```

It takes popped messages (named by `PartitionID`, `Offset`, `TransactionID` and
their `ConsumerGroup`), feed entries (by queue, partition and offset) or
`LinkSource` values. The target keeps the message's transactionId, so linking
the same message into the same partition again is a no-op the transaction
survives (its result says `"duplicate": true`). A source no longer kept rolls
the transaction back (`source_gone`), as does a reading queue as the target
(`reading_queue`).

**Streams link too.** A `.To()` whose output is its input message unchanged
(the chain only filters, wheres, keys or gates) writes a link instead of a copy,
on a queue source and on the feed. `ToWith(q.Queue("out"),
streams.ToOptions{Link: streams.Bool(false)})` pushes copies as before. A broker
that cannot link turns linking off for the runner, which then pushes. Readers of
the target, the feed included, see linked outputs as the target's messages, with
the source's id and transactionId. On the feed, an output into a queue the
stream reads itself is pushed, so the stream never reads its own outputs back.

## Binary Push, Push Compression and Framed Pop

Three opt-in forms of the push, pop and transaction requests. They change how
the messages travel between the client and the broker and nothing else: the
calls, their results, deduplication and the delivery guarantees stay the same.
All three are off by default, and with them off the client sends and reads the
JSON every broker knows.

```go
client, err := queen.New(queen.ClientConfig{
    URLs:            []string{"http://localhost:6632"},
    BinaryPush:      true, // a push travels as a binary body
    PushCompression: true, // with BinaryPush: framed and compressed here
    FramedPop:       true, // a pop returns the stored records, unpacked here
})
```

| Option | What it does |
|--------|--------------|
| `BinaryPush` | A push, direct or buffered, sends its items as one length-prefixed binary body instead of a JSON document. The answer is the same list, one entry per item. |
| `PushCompression` | Needs `BinaryPush`. The client frames each partition's batch the way the broker stores it, mints the message ids (UUIDv7) and compresses the batch with zstd, once. The broker checks the frames and, when it has nothing to add to them, stores those bytes without compressing them again. A transaction that pushes sends its pushes the same way, with the rest of the bundle as JSON in front of them. |
| `FramedPop` | A pop, and so the consume loop, asks for the stored records (`frames=true`) and unpacks them here into the same `Message` values, instead of a JSON answer that the broker renders message by message. |

Turn them on when the broker's CPU or the network limits a high message rate:
the framing, the compression and the unpacking then run in the clients, and the
batches cross the network compressed. zstd comes with the module
(`github.com/klauspost/compress`), so there is nothing to install.

**What stays JSON**, with no action from you:

* A push that carries a trace id, and one whose messages carry headers when
  `PushCompression` is off (the frames carry them).
* A transaction with no push, or with a trace id on one of its pushes, or with
  a `Link` after a push into the same partition.
* A pop the broker cannot answer in frames: a pop of a conflating group, a pop
  whose records hold headers or links (a filtered group, a reading queue), and
  every pop on a broker that runs with an encryption key
  (`QUEEN_ENCRYPTION_KEY`). The client reads the JSON answer as always.
* Acks, KV, timers, locks and the admin calls. Ephemeral queues have their own
  routes and do not change either.

A transaction's `Results` come back in the order you added the operations, as
with JSON. The broker answers a binary transaction with the acks first and the
pushes after them, and the client puts them back.

**Requires broker 2.3.0 or later** for `BinaryPush` and `PushCompression`.
A broker up to 2.2.0 answers 400 to the binary bodies and the client does not
fall back to JSON, so turn the two on after every broker of the cluster is
upgraded. `FramedPop` is safe against any broker: an older one ignores the
parameter and answers JSON.

## Key/Value

Transactional state in the same broker, and on the same commit as your
messages. Every write states its lifetime: exactly one of a TTL and `Forever`,
never neither.

```go
kv := client.KV()

// putIfAbsent is the idempotency marker: applied answers "did I win?", and the
// LOSER gets the winner's value in the same answer, with no second round trip.
res, err := kv.PutIfAbsent(ctx, "saga", "order-7", map[string]any{"owner": "worker-1"}, queen.TTLSeconds(3600))
if err != nil {
    return err
}
if !res.Applied {
    // res.Reason == queen.KVReasonExists, res.Value is the winner's
    return nil // somebody else owns this order
}

// Reads. KVGetAs is the only generic function of the package.
type state struct{ Step string `json:"step"` }
s, found, err := queen.KVGetAs[state](ctx, kv, "saga", "order-7")

// A rate limiter in ONE call: with Max, Applied IS the admission decision, and
// a refused request has consumed no budget.
hit, err := kv.Incr(ctx, "quota", "acme:2026-08-17", 1, queen.TTL(time.Hour), queen.KVIncrOptions{Max: queen.Int64(1000)})
if !hit.Applied {
    return errTooManyRequests
}
```

**`applied:false` is not an error.** A lost race, a missing key, a delete that
hit nothing and an incr over its ceiling are all successful calls with an
explicit field in the body: check `Applied`/`Found`, not `err`.

The whole point is the transaction: the write and the messages commit together.

```go
resp, err := client.Transaction().
    Ack(msg, queen.AckStatusCompleted, queen.AckOptions{}).
    Queue("emails").Push(email).
    KV(queen.KVPutIfAbsentOp("sent", msg.TransactionID, true, queen.TTLSeconds(86400),
        queen.KVWriteOptions{Required: true})).
    Commit(ctx)

if err != nil {
    return err // the bundle did not commit
}
if resp.IsKVPrecondition() {
    // A redelivery: somebody already sent this email, so nothing was pushed and
    // nothing was acked. This is RETURNED, not raised -- it is the expected
    // outcome of a legitimate redelivery, not a failure.
}
```

`Required: true` is what makes it a gate: without it a lost precondition is only
a verdict in the results and the messages still go out.

## Timers

A message you schedule now and the broker delivers later, into a real queue.

```go
timers := client.Timers()

_, err := timers.Schedule(ctx, queen.TimerSchedule{
    Queue:    "compensations",
    TimerKey: "order-7",          // identity: scheduling it again is an upsert
    Delay:    30 * time.Minute,   // milliseconds on the wire; DeliverAt is sugar
    Payload:  map[string]any{"orderId": 7},
})

// Cancel goes through its own route, the one that is never blocked.
res, err := timers.Cancel(ctx, "compensations", "order-7")
```

Three things the API cannot hide from you:

- **`deliverAt` is "no earlier than", never "exactly at".**
- **`absent` on a cancel may mean ALREADY DELIVERED.** There is no tombstone: a
  fired timer has no row. The answer carries the `txn` of the message, so the
  authority is the destination queue. Any saga that cancels a compensation timer
  must have the compensation consumer check the saga's KV state before acting.
- **`too_late` is a verdict**, not a failure: a broker is already committing that
  payload. Bounded by the lease.

Both surfaces are **always there**. There is no flag to turn on first: KV and
timers are part of the engine, the way push and pop are, and every broker that
answers has them.

What an operator can still do, live and during an incident, is **pause** one of
them (`kv_enabled`, `timers_schedule_enabled`, `timers_fire_enabled`, the
broker's runtime switches). That is a **503** with `Retry-After` and the code
`kv_disabled` / `timers_disabled` on `/api/v1/kv` and `/api/v1/timers` — back off
and come back — and a **403** on a `kv`/`timers` rider inside
`POST /api/v1/transaction`, permanent on purpose, because a bundle carries
messages and retrying it in a loop against a paused cell is a storm on the hot
path. Both arrive as `*queen.SurfaceError` (the transaction also hands back its
`TransactionResponse`, whose `Reason` carries the code): branch on `Code` or
`Reason`, never on the prose.

## Locks and semaphores

A lock is a lease: one holder at a time, for a lifetime the holder renews, with a
token that fences a holder that outlived it. `client.Semaphore(name, n, ttl)` is
the same with `n` permits.

```go
lock := client.Lock("daily-report", 30*time.Second)

ok, err := lock.TryAcquire(ctx) // once; lock.Acquire(ctx) waits until ctx is done
if err != nil || !ok {
    return err // somebody else holds it
}
defer lock.Release(context.Background())

res, err := client.Transaction().
    Guard(lock). // commits only while the lock is ours
    Queue("reports").Push(report).
    Commit(ctx)
```

It is a lease, not a mutex: it expires, and nobody tells the holder. A paused or
partitioned process carries on past its lifetime while somebody else acquires, so
the lock alone never makes two holders impossible. The guard is what keeps the
old holder's work out: a guarded transaction rolls back with `kv_precondition`
once the lock is no longer this handle's. Outside Queen, fence with the token,
which only rises on a lock. The token changes at every renew, so read it when you
use it.

The handle renews in the background, every third of the lifetime
(`LockOptions{ManualRenew: true}` to call `lock.Renew` yourself), and says when
the lock is gone: `<-lock.Lost()`. Nothing stops your code: select on it in a
long loop.

`client.Locks()` is the wire, with no state kept: `Send`, `Batch` and `Get`.
`KV().Check(ctx, ns, key, version)` is the precondition on its own, and
`queen.KVCheckOp(ns, key, version)` rides a transaction.

## Reads by offset

Two queue methods read a partition's log by position, over `POST /api/v1/fetch`
and `POST /api/v1/partitions/changed`. Neither takes a lease, moves a cursor or
needs an ack: two readers asking the same question get the same answer, and no
consumer group notices them. They suit a replay, an audit, a sink that keeps its
own position, and a service that rebuilds an entity from its partition.

```go
// Every record of these partitions, from the oldest one still kept.
read, err := client.Queue("orders").Fetch(ctx, []string{"customer-42", "customer-7"})
part := read["customer-42"]
// part.Records: []FetchedRecord{Offset, TransactionID, Payload (json.RawMessage), Ts}
// part.NextOffset: where to start next time to read only what is new
// part.HighWatermark, part.LogStartOffset: where the partition ends and starts

// Only what came after an earlier read.
later, err := client.Queue("orders").Fetch(ctx, []string{"customer-42"}, queen.FetchOptions{
    Offsets: map[string]int64{"customer-42": part.NextOffset},
})

// The partitions written at or after a time, every page of them, in creation order.
changed, err := client.Queue("orders").ChangedSince(ctx, time.Now().Add(-10*time.Minute))
for _, p := range changed.Partitions {
    fmt.Println(p.Name, p.LastOffset, p.LastWriteAt)
}

// Next time, only what changed after that answer.
newer, err := client.Queue("orders").ChangedSince(ctx, changed.SafeTime)
```

`Fetch` reads each partition up to where it ended when the call first read it:
it asks for 1000 partitions per request, and asks again until each one is read.
A partition whose start retention deleted is read from its oldest kept record. A
partition nobody wrote, or of a queue that does not exist, has no records.
`FetchOptions.MaxBytes` caps the payload bytes of one request (default 8 MiB).
Offsets decode as `int64` all the way, not through `float64`.

`ChangedSince` with a zero `time.Time` lists every partition of the queue.
`SafeTime` is the broker's time up to which every write is counted in the
answer: pass it as the next `since`, and never compare it with your own clock.

## The Tenant Feed

Every push to the tenant's queues, in the order the broker's log committed them
(`POST /api/v1/feed`). Each entry carries its `Position`: one number across every queue, shared by
the pushes of one transaction. Nothing is leased or acked, and every consumer group still gets its
messages. Followers serve it: when the client reaches the leader, it moves to a follower by itself.

```go
// A question: what happened to one booking in the last day, then stop.
follow := false
reader, err := q.Feed(queen.FeedOptions{Partitions: []string{"booking-9137"}, Since: "1d", Follow: &follow})
if err != nil {
    log.Fatal(err)
}
for e, err := range reader.Entries(ctx) {
    if err != nil {
        log.Fatal(err)
    }
    fmt.Println(e.Position, e.Queue, e.Partition, e.Data)
}

// Live: every Italian order from now on, filtered by the broker.
live, _ := q.Feed(queen.FeedOptions{
    Queues: []string{"orders"},
    Where:  []queen.FeedCondition{{Field: "data.country", Op: "=", Value: "IT"}},
})
defer live.Close()
```

| Option | Meaning |
|---|---|
| `Queues` | Names or patterns (`orders*`); every queue when nil |
| `Partitions` | Partition names |
| `Where` | Conditions the broker checks: fields `queue`, `partition`, `transactionId`, `offset`, `position`, `data.<path>`; ops `= != < <= > >= in exists prefix !prefix` |
| `From` | A position, `"now"` (default) or `"earliest"` (default with `Since`) |
| `Since` | `"15m"`, `"1d"`, a `time.Time`, epoch ms or an ISO time: only messages created since then |
| `Follow` | nil or `true` keeps waiting for new entries; `false` stops once caught up |
| `FollowerURLs` | Nodes to read from first |

`reader.Read(ctx, nil)` answers one page (`Entries`, `Next`, `CaughtUp`, `ResolvedTS`, `Applied`)
and moves the reader to `Next`.

### Streams from the feed

```go
handle, err := streams.FromFeed(q, streams.FeedSource{Queues: []string{"orders"}}).
    Where("data.country", "=", "IT").                             // sent to the broker, filtered there
    Filter(func(m interface{}, _ streams.EmitCtx) (bool, error) { // your code, runs here
        total, _ := data(m)["total"].(float64)
        return total >= 10, nil
    }).
    To(q.Queue("orders-it")).
    RunFeed(ctx, streams.FeedRunOptions{QueryID: "orders-it"})
if err != nil {
    log.Fatal(err)
}
defer handle.Stop(ctx)
```

A feed message is a `map[string]interface{}` with the JS fields (`position`, `queue`, `partition`,
`transactionId`, `data`, `ts`, ...), and numbers in it are `float64`. (`data` and `queueOf` in
these examples are two-line helpers: `m["data"]` as a map, and `m["queue"]`.) The stream keeps its
position in KV (`queen-feed` / queryId) and commits it with its outputs in one transaction: a
restart carries on where it stopped, with no duplicates. The state of its windows and patterns is not written at every commit:
now and then a snapshot, and a restart reads the feed again from the snapshot to the committed
position, sending nothing. One process runs a `QueryID` (or a shard of it) at a time: another one
with the same `QueryID` waits, and takes over when the first stops or dies. The KV records, the
snapshots and the output ids are the same as the JS SDK's: a stream started in JS can go on in Go,
and back.

```go
// Batches: up to 500 results per call, at the end of each read or once the first has waited 1 s.
// The position moves only after the function returns: a crash delivers the batch again, with the
// same IDs (a key for an upsert). A batch that fails is tried again whole, then item by item.
streams.FromFeed(q, streams.FeedSource{Queues: []string{"orders"}}).
    ForeachBatch(func(items []streams.BatchItem) error {
        return upsert(items) // each item: it.Value, it.Ctx (what Foreach gets), it.ID
    }, streams.WithMaxItems(500), streams.WithMaxWaitMillis(1000))

// Routing: a function picks the queue (or a list, or a streams.Target, or nil for nowhere).
streams.FromFeed(q, streams.FeedSource{Queues: []string{"orders"}}).
    ToFunc(func(order, _ interface{}) (interface{}, error) {
        return fmt.Sprintf("orders-%v", order.(map[string]interface{})["country"]), nil
    })

// Windows on the log's clock, one for every queue: a quiet feed still closes them on time.
streams.FromFeed(q, streams.FeedSource{Queues: []string{"orders", "payments"}}).
    WindowTumbling(60).
    AggregateFields(
        streams.AggregateField{Name: "count", Fn: func(interface{}) (interface{}, error) { return 1, nil }},
        streams.AggregateField{Name: "sum", Fn: func(e interface{}) (interface{}, error) { return e.(map[string]interface{})["total"], nil }},
    ).
    To(q.Queue("per-minute"))

// An order, then its payment within 15 minutes; a reminder when none comes.
streams.FromFeed(q, streams.FeedSource{Queues: []string{"orders", "payments"}}).
    Pattern(streams.PatternOptions{
        Start:  func(m interface{}) (bool, error) { return queueOf(m) == "orders", nil },
        Then:   func(m interface{}) (bool, error) { return queueOf(m) == "payments", nil },
        Within: "15m",
        OnMatch: func(order, payment interface{}) (interface{}, error) {
            return map[string]interface{}{"order": data(order)["id"], "paid": data(payment)["amount"]}, nil
        },
        OnTimeout: func(order interface{}) (interface{}, error) {
            return map[string]interface{}{"order": data(order)["id"], "remind": true}, nil
        },
    }).
    To(q.Queue("order-followups"))

// A join of three queues; the missing sides named at the deadline.
streams.FromFeed(q, streams.FeedSource{Queues: []string{"orders", "payments", "shipments"}}).
    JoinSides(streams.JoinSidesOptions{
        Sides:  []streams.Part{{Name: "order", Queue: "orders"}, {Name: "paid", Queue: "payments"}, {Name: "sent", Queue: "shipments"}},
        Within: "2d",
        Select: func(got interface{}, order string) (interface{}, error) {
            return map[string]interface{}{"order": order, "carrier": data(got.(map[string]interface{})["sent"])["carrier"]}, nil
        },
        OnTimeout: func(got, missing interface{}, order string) (interface{}, error) {
            return map[string]interface{}{"order": order, "missing": missing}, nil
        },
    })

// The latest row of a table queue, as of each message's own position.
streams.FromFeed(q, streams.FeedSource{Queues: []string{"bookings"}}).
    JoinTable(streams.TableOptions{
        Queue: "property-settings",
        On:    func(m, _ interface{}) (interface{}, error) { return data(m)["propertyId"], nil },
        Select: func(booking, settings, _ interface{}) (interface{}, error) {
            currency := interface{}(nil)
            if s, ok := settings.(map[string]interface{}); ok {
                currency = s["currency"]
            }
            return map[string]interface{}{"booking": booking, "currency": currency}, nil
        },
    })

// Steps in a chain: a per-minute count, then a pattern over the counts.
streams.FromFeed(q, streams.FeedSource{Queues: []string{"clicks"}}).
    WindowTumbling(60).
    AggregateFields(streams.AggregateField{Name: "clicks", Fn: func(interface{}) (interface{}, error) { return 1, nil }}).
    Name("perMinute").
    Pattern(streams.PatternOptions{
        Start:  func(m interface{}) (bool, error) { c, _ := data(m)["clicks"].(float64); return c >= 100, nil },
        Then:   func(m interface{}) (bool, error) { c, _ := data(m)["clicks"].(float64); return c < 100, nil },
        Within: "10m",
    })

// Event time: history imported today, or producers that send late. The step takes its
// messages in event-time order (each waits AllowedLateness), and Idle lets a quiet feed
// move the watermark on. A step after it runs on event time too, and follows its watermark.
streams.FromFeed(q, streams.FeedSource{Queues: []string{"gh-issues", "gh-comments"}, From: "earliest"}).
    Pattern(streams.PatternOptions{
        Start: func(m interface{}) (bool, error) { return queueOf(m) == "gh-issues", nil },
        Then:  func(m interface{}) (bool, error) { return queueOf(m) == "gh-comments", nil },
        Key: func(m, _ interface{}) (interface{}, error) {
            return fmt.Sprintf("%v#%v", m.(map[string]interface{})["partition"], data(m)["number"]), nil
        },
        Within: "1h",
        StepTime: streams.StepTime{
            EventTime:       func(m interface{}) (interface{}, error) { return data(m)["created_at"], nil },
            AllowedLateness: "5m",
            Idle:            "1m",
        },
        OnTimeout: func(issue interface{}) (interface{}, error) {
            return map[string]interface{}{"repo": issue.(map[string]interface{})["partition"], "issue": data(issue)["number"]}, nil
        },
    })

// A message whose function keeps failing (3 retries): "stop" (default), "skip", or a queue.
streams.FeedRunOptions{QueryID: "enrich", OnPoison: "enrich-dlq"}

// Shards: each reads its partitions (filtered by the broker), with its own position and lock.
streams.FeedRunOptions{QueryID: "per-minute", Shards: 4}

// The live state, from any process.
view, _ := streams.View(q, "bursts", streams.ViewOptions{})
got, _ := view.Get(ctx, "perMinute", "tenant-42") // got["found"], got["value"]
```

`.Join(streams.JoinOptions{Left, Right, Within, Select})` pairs two messages of an entity in either
order; `.JoinSides` joins named sides, `.Gather` collects the parts of a run. The entity is the
partition name by default (`Key` or `KeyBy()` to choose). Windows take the feed options
`streams.WithIdle`, `streams.WithEventTimeOf`, `streams.WithEventTimeOff` and
`streams.WithAllowedLatenessSpan` next to the queue-stream ones; patterns, joins and gathers take
a `StepTime` (`EventTime`, `EventTimeOff`, `AllowedLateness`, `OnLate`, `Idle`). A function answers
`streams.Undefined` for "nothing", as `undefined` does in JS. `handle.Metrics().Steps` shows each
step's clock, watermark and the messages it holds. `FeedRunOptions`: `Exclusive` (true), `LockTTL`
(15 s), `OnPoison` ("stop"), `Retries` (3), `CommitEveryMillis` (1000), `MaxPendingOutputs`
(5000), `SnapshotEveryMillis` (60000), `SnapshotMaxEntries` (200000), `Shards` / `Shard` /
`ShardBy`, `ServeState` (true), `Reset` (or `ResetToken`, to start over once). The options whose
zero is a value are pointers: `CommitEveryMillis: streams.Int(0)`, `Exclusive: streams.Bool(false)`.
The handle has `Stop(ctx)`, `Metrics()` (with `Role`: active or standby), `State(step)` and
`Done()`. `Metrics()` and `Done()` never wait for the runner: a stream function may call them (a
foreach that logs progress); `Metrics()` is a snapshot, at most a millisecond old while the stream
works. `State(step).Get` and `List` read the live state while the runner waits on the network, so
they wait for that: never call them, or `Stop`, from inside a stream function, which would wait for
itself.

## Dead Letter Queue

```go
// Query DLQ
response, err := client.Queue("my-queue").
    DLQ("my-group").
    Limit(100).
    From("2024-01-01T00:00:00Z").
    To("2024-01-02T00:00:00Z").
    Get(ctx)

for _, msg := range response.Messages {
    fmt.Printf("DLQ message: %v\n", msg.Data)
}
```

## Admin API

```go
admin := client.Admin()

// Health check
health, _ := admin.Health(ctx)

// List queues
queues, _ := admin.ListQueues(ctx, queen.ListQueuesParams{})

// Get queue details
queue, _ := admin.GetQueue(ctx, "my-queue")

// Consumer groups
groups, _ := admin.ListConsumerGroups(ctx)
group, _ := admin.GetConsumerGroup(ctx, "my-group")

// System metrics
metrics, _ := admin.GetSystemMetrics(ctx, "", "")
```

## Message Tracing

```go
client.Queue("my-queue").
    Consume(ctx, func(ctx context.Context, msg *queen.Message) error {
        // Add trace to message
        msg.Trace(ctx, queen.TraceConfig{
            TraceName: "processing-started",
            EventType: "info",
            Data: map[string]interface{}{
                "processor": "worker-1",
            },
        })
        
        // Process...
        
        msg.Trace(ctx, queen.TraceConfig{
            TraceName: "processing-completed",
            Data: map[string]interface{}{
                "duration_ms": 150,
            },
        })
        
        return nil
    }).Execute(ctx)
```

## Error Handling

```go
// Check HTTP errors
if httpErr, ok := err.(*queen.HTTPError); ok {
    fmt.Printf("HTTP %d: %s\n", httpErr.StatusCode, httpErr.Body)
}

// Transaction errors
result, err := client.Transaction().Ack(msg, "completed", queen.AckOptions{}).Commit(ctx)
if err != nil {
    // Network/request error
}
if !result.Success {
    // Transaction failed
    fmt.Printf("Transaction error: %s\n", result.Error)
}
```

## Logging

Enable debug logging with the `QUEEN_CLIENT_LOG` environment variable:

```bash
QUEEN_CLIENT_LOG=debug ./myapp
```

Log levels: `debug`, `info`, `warn`, `error`

## Testing

Run the test suite (requires a running Queen server):

```bash
# Set server URL
export QUEEN_SERVER_URL=http://localhost:6632

# Run tests
cd clients/client-go
go test ./tests/... -v
```

## API Reference

### Types

- `Queen` - Main client
- `QueueBuilder` - Fluent API for queue operations
- `PushBuilder` - Fluent API for push operations
- `ConsumeBuilder` - Fluent API for consume operations
- `TransactionBuilder` - Fluent API for transactions
- `KV` - Key/value API (`client.KV()`), plus `Expiry`, `KVOp`, `KVResult` and `KVGetAs[T]`
- `Timers` - Timer API (`client.Timers()`), plus `TimerSchedule`, `TimerOp`, `TimerResult`
- `SurfaceError` - Error envelope of the kv/timer surfaces (`Code`, `Reason`, `Detail`)
- `Admin` - Administrative API
- `Message` - Message structure
- `PopResult` - Messages plus the broker's `AutopilotDecision` (`PopResult(ctx)`)
- `FetchOptions`, `FetchedPartition`, `FetchedRecord` - Reads by offset (`Fetch`)
- `ChangedPartitions`, `ChangedPartition` - Partition discovery (`ChangedSince`)
- `ClientConfig` - Client configuration
- `QueueConfig` - Queue configuration
- `BufferConfig` - Buffer configuration

### Default Values

| Setting | Default |
|---------|---------|
| Timeout | 30 seconds |
| Retry attempts | 3 |
| Retry delay | 1 second (exponential) |
| Load balancing | namespace (as affinity on a cluster without sub-clusters) |
| Concurrency | 1 |
| Batch size | broker-chosen (autopilot); 1 with autopilot off |
| Partitions per pop | broker-chosen (autopilot); 1 with autopilot off |
| Pop autopilot | on (`QUEEN_SDK_POP_AUTOPILOT=off` to disable) |
| Auto-ack | true |
| Commit on delivery (pop) | false |
| Wait (long poll) | true (consume), false (pop) |
| Buffer count | 100 |
| Buffer time | 1 second |
| Buffer max size (backpressure bound) | 400 (4 x MessageCount) |
| Buffer flush retry delay | 250 ms |
| Binary push | off |
| Push compression | off (needs binary push) |
| Framed pop | off |

## License

Apache-2.0

### Optional consumer supervision

```go
err := client.Queue("orders").Group("billing").
    Supervision(&queen.SupervisionConfig{Group: "billing-production"}).
    Concurrency(4).Each().Consume(ctx, handler).Execute(ctx)
```

Supervision defaults to nil/off. `Supervision(nil)` disables it. The publication
group identifies the application/deployment, separately from the consumer group.
Each consume invocation publishes a unique `queen.consumer.status/v1` instance to
`queen-supervisor` KV every 10 seconds, with a 30-second heartbeat timeout and
60-second TTL, plus stopped status on orderly exit. The credential needs KV write
access. Publications use the existing authenticated transport, run serially in a
background goroutine, and have a two-second total deadline. Failures do not change
consumption, cancellation, ACKs or lease renewal.

The compatible Supervisors dashboard shows live goroutines, busy handlers,
successful/failed handler calls, last completion and oldest in-flight duration.
Batch handlers count as one call; completion does not assert ACK success. No
payloads or error text are published. A heartbeat does not prove handler progress.
Reporting does not restart tasks/processes, autoscale, or allow remote commands.
Disabled reporting creates no background goroutine or KV traffic.

#### Match supervision to the consumer lifetime

Each `Consume(...).Execute(...)` execution gets a new instance ID and fresh
counters, even when it reuses the client, builder, queue, hostname and publication
group. A normal exit caused by `Limit(...)` or `IdleMillis(...)` publishes
`stopped` with zero running workers. The final observation has a 60-second TTL;
expired records can remain visible until the broker sweeps them. Repeated short
executions can show many stopped instances for a process whose outer loop is
still running. Compare instance IDs and application logs before diagnosing it.

For a persistent consumer, enable supervision on one execution and omit limits
that deliberately end it. On shutdown, cancel its context, wait for `Execute`
to return, then close the client. Several persistent executions in one process
have separate instances and concurrency budgets.

If an outer scheduler rotates queues through short executions, keep per-call
supervision off when you need the scheduler's lifetime status. Publish the
[consumer status contract](https://queenmq.com/reference/supervisor-status/#reporting-an-application-owned-scheduler)
with one ID per scheduler lifetime, stable worker pool names and counters across
turns. The fluent supervision option does not share a reporter or override its
instance ID. Preserve limits used for fairness, the shared worker budget and
existing ACK/NACK, lease renewal and cancellation behavior.
