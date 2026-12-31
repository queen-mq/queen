# QueenMQ Rust Client

Rust client for [QueenMQ](https://github.com/queen-mq/queen), a kernel for distributed systems:
queues per entity, state, timers and locks that commit together, in its own replicated log.

```toml
[dependencies]
queen-mq = "3.0.0"
tokio = { version = "1", features = ["rt-multi-thread", "macros"] }
serde_json = "1"
```

For Laravel Rust applications, see the [Queen queue driver](laravel/README.md).

## Upgrading from 2.9

A handler that panics no longer ends `consume()` or `consume_batch()`. In 2.9 the panic ended its
worker, the call returned `Error::Network("consumer task panicked: …")`, which is retryable, and
with `concurrency(n)` the other workers ran on. In 2.12 the message fails like one whose handler
returned `Err`: it is nacked, and the consumer goes on. Dropping the consume future now stops the
consumer and its lease renewals; in 2.9 its workers kept running.

## Upgrading from 2.8

2.9.0 takes `queen-protocol` 1.7.0, whose request types gained fields: `headers` on `PushItem`,
`TxnPushItem`, `TimerOperation` and `SinkPushItem`, and the variant `KvReason::Expired`. Code that
writes one of those types as a struct literal no longer compiles: build it with `new(...)` and its
setters, which work on 2.8 too, or add `headers: None`. A `match` on `KvReason` needs an arm for
`Expired`.

```rust,no_run
use queen_mq::TxnPushItem;
use serde_json::json;
let item = TxnPushItem::new("shipments", json!({ "orderId": 9137 }))
    .partition("order-9137")
    .transaction_id("ship-9137");
```

## Quick start

```rust
use queen_mq::{Config, Queen};

#[tokio::main]
async fn main() -> queen_mq::Result<()> {
    let queen = Queen::connect(Config::new("http://localhost:6632"))?;

    // A queue is created on first push; configure it only when you want
    // something other than the defaults.
    queen.queue("orders")
        .partition("customer-42")
        .push(serde_json::json!({ "total": 19.99 }))
        .await?;

    queen.queue("orders")
        .group("fulfilment")
        .batch(10)
        .consume(|msg| async move {
            println!("{}", msg.data);
            Ok::<_, std::convert::Infallible>(())
        })
        .await?;

    Ok(())
}
```

The handler's return value settles the message: `Ok` acks it, `Err` nacks it and records the
reason on the DLQ row if that nack exhausts the retry budget. Turn that off with
`.auto_ack(false)` and call `queen.ack(&msg)` yourself. The loop then sends nothing: an `Err` is
logged, not nacked, and the message comes back when its lease expires. The broker refuses an ack on
an expired lease with HTTP 200 and `success: false`; the loop logs that refusal at error level and
carries on. The `acked` and `nacked` counts in `ConsumeSummary` say what the loop decided, not what
the broker accepted.

A handler that panics fails its message like one that returns `Err`: the message is nacked with
`handler panicked: <text>` as the reason and the consumer goes on, so a message that always panics
ends in the DLQ instead of stopping the consumer. To stop a consumer, give it a `Cancel`
(`.cancel(token.clone())`) and call `token.cancel()`: each worker finishes the message in hand and
the call returns its summary. Dropping the `consume()` future instead (a timeout, the losing branch
of a `select!`) stops it at once: its workers and their lease renewals are aborted, and a message
whose handler was running comes back when its lease expires.

A single `pop()` hands you leased messages: ack them with `queen.ack(&msg)`, or they come back
when the lease expires. With `.commit_on_delivery(true)` the broker moves the group's cursor past
the messages as it hands them out, so there is no lease and nothing to ack:

```rust
let msgs = queen.queue("orders").group("audit")
    .commit_on_delivery(true)
    .pop()
    .await?;
```

That is at-most-once delivery, because a crash after the pop loses the messages. It is an option
of `pop()` and `pop_result()`. A consumer always leases its messages, so `consume` and
`consume_batch` return an error before any request when the builder has it.

## Sharing the protocol with the broker

This client is built on [`queen-protocol`](../../crates/queen-protocol), the crate that writes
down the `/api/v1` wire format. The broker depends on the same crate in its tests, where
conformance cases round-trip its own request parsers and rendered responses through these
types. A field that drifts on either side fails a test rather than reaching a client.

## What is here

Core protocol: push (with client-side batching), pop, consume, ack, transactions, DLQ,
consumer groups, leases, traces, and the observability endpoints — plus the full streams
DSL.

Key/value state (`queen.kv()`) and scheduled deliveries (`queen.timers()`), including their
riders on `queen.transaction()`, which is the reason they exist: a marker written in the same
transaction as the ack it guards, one broker command, all or nothing. There is nothing to turn on: both surfaces ship
with the broker, on every cell, like push and pop. An operator can still *pause* one during an
incident through the runtime kill switch, and that is a 503 with `Retry-After` on the routes
(403, terminal, on a transaction rider) — a live surface stopped on purpose, never a broker
that was built without it.

```rust
use queen_mq::Expiry;
use std::time::Duration;

// Every write states its lifetime: Expiry::seconds, ::until or ::forever, never
// none of them. The builders end in .send().
let claimed = queen.kv()
    .put_if_absent("saga", "order-7", serde_json::json!({"step": "reserved"}), Expiry::seconds(86_400))
    .send()
    .await?;
if !claimed.applied() {
    return Ok(()); // somebody else won, and claimed.value is theirs: no second round trip
}

// With .max(), applied() IS the admission decision: a refusal spends no budget.
let hit = queen.kv().incr("quota", "acme:2026-08", 1, Expiry::seconds(3600))
    .max(1000)
    .send()
    .await?;

queen.timers()
    .schedule("reminders", "order-7", Duration::from_secs(1800))
    .payload_json(&serde_json::json!({ "orderId": 7 }))?
    .send()
    .await?;
queen.timers().cancel("reminders", "order-7").await?;

// The reason the riders exist: marker, push and ack on one commit.
let resp = queen.transaction()
    .ack(&message)
    .push("emails", mail)?
    .kv_put_if_absent("sent", &message.transaction_id, serde_json::json!(true), Expiry::seconds(86_400))?
    .commit()
    .await?;
if resp.lost_precondition().is_some() {
    return Ok(()); // a redelivery. Nothing was pushed, nothing was acked.
}
```

Reads are `get`, `get_many` and `get_prefix(..)` (a builder: `.after`, `.limit`, `.keys_only`);
writes are `put`, `put_if_absent`, `delete` and `incr`, each a builder taking `.expect(version)`
or `.required()`. Timers are `schedule` (an upsert, so `.reschedule()` is the same call under
another name), `cancel`, `cancel_expecting`, `peek` and `list`. On a transaction the riders are
`kv`, `kv_put`, `kv_put_if_absent`, `kv_delete`, `timer`, `schedule` and `cancel_timer`.

Two behaviours worth reading before using them:

* `commit()` **returns** on `{success: false, reason: "kv_precondition"}` instead of raising. A
  redelivery meeting its own idempotency marker is the system working, so it must not land in a
  retry policy. Read it with `resp.lost_precondition()`; `resp.success` is what says the bundle
  landed.
* Nothing else on these surfaces turns a verdict into an error. A lost `putIfAbsent`, a missing
  key, a cancel that found nothing: all `Ok`, with `applied()`, `found()` or `ok` saying so.

## Locks and semaphores

A lock is a lease: one holder at a time, for a lifetime the holder renews, with a
token that fences a holder that outlived it. `queen.semaphore(name, n, ttl)` is the
same with `n` permits.

```rust
let lock = queen.lock("daily-report", Duration::from_secs(30));
if !lock.acquire_within(Duration::from_secs(5)).await? {
    return Ok(()); // somebody else holds it
}

let res = queen
    .transaction()
    .guard(&lock) // commits only while the lock is ours
    .push("reports", json!({ "report": 1 }))?
    .commit()
    .await?;

lock.release().await?;
```

It is a lease, not a mutex: it expires, and nobody tells the holder. A paused or
partitioned process carries on past its lifetime while somebody else acquires, so
the lock alone never makes two holders impossible. The guard is what keeps the
old holder's work out: a guarded transaction rolls back with `kv_precondition`
once the lock is no longer this handle's. Outside Queen, fence with the token,
which only rises on a lock. The token changes at every renew, so read it when you
use it.

The handle renews in the background, every third of the lifetime
(`LockOptions::new(ttl).manual_renew()` with `queen.lock_with` to call
`lock.renew()` yourself), and says when the lock is gone: `lock.lost().await`
resolves and `lock.is_lost()` is true. Nothing stops your code: select on it in a
long loop. Dropping the handle stops the renewal; the lock then ends with its
lifetime, so release it.

`queen.locks()` is the wire, with no state kept: `send`, `batch` and `get`.
`queen.kv().check(ns, key, version)` is the precondition on its own, and
`transaction().kv_check(ns, key, version)` is the same, `required`, in a
transaction.

## Reads by offset

Two queue methods read a partition's log by position, over `POST /api/v1/fetch` and
`POST /api/v1/partitions/changed`, with the request and answer types of `queen-protocol`. Neither
takes a lease, moves a cursor or needs an ack: two readers asking the same question get the same
answer, and no consumer group notices them. They suit a replay, an audit, a sink that keeps its own
position, and a service that rebuilds an entity from its partition.

```rust
use queen_mq::{FetchOptions, Since};
use std::time::{Duration, SystemTime};

// Every record of these partitions, from the oldest one still kept.
let read = queen.queue("orders").fetch(["customer-42", "customer-7"]).await?;
let part = &read["customer-42"];
// part.records: Vec<FetchRecord> { offset, transaction_id, payload, ts }, in offset order
// part.next_offset: where to start next time to read only what is new
// part.high_watermark, part.log_start_offset: where the partition ends and starts

// Only what came after an earlier read.
let later = queen
    .queue("orders")
    .fetch_with(["customer-42"], FetchOptions::new().offset("customer-42", part.next_offset))
    .await?;

// The partitions written at or after a time, every page of them, in creation order.
let changed = queen
    .queue("orders")
    .changed_since(SystemTime::now() - Duration::from_secs(600))
    .await?;
let names: Vec<&str> = changed.partitions.iter().map(|p| p.name.as_str()).collect();

// Next time, only what changed after that answer. Since::All lists every partition.
let newer = queen.queue("orders").changed_since(changed.safe_time.as_str()).await?;
```

`fetch` reads each partition up to where it ended when the call first read it: it asks for 1000
partitions per request, and asks again until each one is read. A partition whose start retention
deleted is read from its oldest kept record. It answers a `HashMap` with one `FetchedPartition` per
partition named; a partition nobody wrote, or of a queue that does not exist, has no records.
`FetchOptions::max_bytes` caps the payload bytes of one request (default 8 MiB).

`changed_since` takes an ISO-8601 `&str`/`String`, a `SystemTime`, `Since::All`, or an `Option`
of those (`None` is all). `safe_time` is the broker's time up to which every write is counted in
the answer: pass it as the next `since`, and never compare it with your own clock.

## Pop autopilot: the broker sizes the pop (broker >= 1.2)

`batch` and `partitions` that you do **not** set are chosen by the broker, per pop, from state
this client cannot see: how many partitions of the group are ready, how old their oldest ready
message is, how fast messages are arriving. The knobs you *do* set are never touched — the
choice is per dimension.

```rust
// Both knobs are the broker's: it picks the sweep width and the budget.
queen.queue("events").group("workers")
    .consume(|msg| async move { handle(msg).await })
    .await?;

// One knob pinned, one delegated: this consumer stays on one partition forever,
// and the broker sizes the batch for it.
queen.queue("events").group("workers").partitions(1)
    .consume(|msg| async move { handle(msg).await })
    .await?;
```

The request carries `autopilot=true` and simply omits the delegated knobs. Setting both leaves
nothing to decide, so nothing changes on the wire at all.

Two ways to switch it off, both restoring the previous client-side defaults (batch 1,
partitions 1) byte for byte: `.autopilot(false)` on a builder, or `QUEEN_SDK_POP_AUTOPILOT=off`
for a whole process, read once at `Queen::connect`.

What the broker chose rides back on the response, along with an optional pacing hint the
consume loop honours in place of its own delay between empty polls:

```rust
let out = queen.queue("events").group("workers").pop_result().await?;
if let Some(ap) = out.autopilot {
    println!("{} partitions, batch {}, poll again in {:?}ms",
             ap.partitions, ap.batch, ap.wait_ms);
}
```

**A broker older than 1.2 ignores the parameter**, so the omitted knobs take *its* defaults
(batch 200, partitions 1) instead of the old client-side ones. That is a sizing difference and
nothing else — no message is lost, reordered or duplicated — so unlike conflation it degrades
silently and on purpose. Pin the values explicitly, or turn autopilot off, if you need the old
numbers against an old broker.

## Conflation: last-value delivery (broker >= 1.1.0)

For command-style queues where one partition is one logical task key and only the newest
"recompute entity X" matters. With `.conflation(true)` a pop of a partition delivers just the
newest message in it and the ack retires everything behind that message in one step, so a
backlog costs one handler run per partition instead of one per message. Nothing on disk
changes: retention still governs storage, and a second group reading the same queue without
the flag still sees every message.

```rust
queen.queue("recompute")
    .group("workers")
    .conflation(true)
    .partitions(64)          // a conflating pop yields <= 1 message per partition
    .consume(|msg| async move { recompute(msg).await })
    .await?;
```

It is a property of the **group**, not of the call: the value is persisted the first time the
group registers on the queue, and from then on the stored value is what the broker applies to
every consumer of that group. A later consumer declaring the opposite does not flip it — it
keeps working under the stored policy, and this client logs one warning per (queue, group).
Needs a `.group(..)`, and the broker refuses it together with `.commit_on_delivery(true)`.

The guarantee it buys: after the last push to a partition, at least one run of that partition's
handler *starts* after that push committed. The broker never commits past an offset it did not
observe when it took the claim, so a message that lands mid-handler leaves the partition
pending for the next pop.

**A broker older than 1.1.0 drops the parameter silently** and answers with the whole backlog.
Rather than let that pass as "conflation is on", every pop checks the broker's echo and returns
an error naming the version — on the first round trip, including an empty one, so no message
from a backlog you asked to skip is ever handed to your handler.

`admin().queue_depth(..)` is where a conflating queue stops looking like an incident:
`pending` is log depth, `effectivePending` is handler invocations remaining, and
`pending: 4_000_000, effectivePending: 12` is healthy.

## Binary push, push compression and framed pop (broker 2.3.0 or later)

Three opt-in forms of the push, pop and transaction requests. They change how the messages
travel between the client and the broker and nothing else: the calls, their results,
deduplication and the delivery guarantees stay the same. All three are off by default, and with
them off the client sends and reads the JSON every broker knows.

```rust
let queen = Queen::connect(
    Config::new("http://localhost:6632")
        .binary_push(true)       // a push travels as a binary body
        .push_compression(true)  // with binary_push: framed and compressed here
        .framed_pop(true),       // a pop returns the stored records, unpacked here
)?;
```

| Option | What it does |
|---|---|
| `binary_push` | A push, direct or buffered, sends its items as one length-prefixed binary body instead of a JSON document. The answer is the same list, one entry per item. |
| `push_compression` | Needs `binary_push`. The client frames each partition's batch the way the broker stores it, mints the message ids (UUIDv7) and compresses the batch with zstd, once. The broker checks the frames and, when it has nothing to add to them, stores those bytes without compressing them again. A transaction that pushes sends its pushes the same way, with the rest of the bundle as JSON in front of them. |
| `framed_pop` | `pop()` and the consume loop ask for the stored records (`frames=true`) and unpack them here into the same `Message` values, instead of a JSON answer that the broker renders message by message. |

Turn them on when the broker's CPU or the network limits a high message rate: the framing, the
compression and the unpacking then run in the clients, and the batches cross the network
compressed. zstd is the `zstd` crate, a dependency of this client, so there is nothing to
install.

What stays JSON, with no action from you:

* A transaction with no push, or with a trace id on one of its pushes (`TxnPushItem`).
* A pop the broker cannot answer in frames: a pop of a conflating group, and every pop on a
  broker that runs with an encryption key (`QUEEN_ENCRYPTION_KEY`). The client reads the JSON
  answer as always.
* Acks, KV, timers, locks and the admin calls. Ephemeral queues have their own routes and do
  not change either.

A transaction's `results` come back in the order you added the operations, as with JSON. The
broker answers a binary transaction with the acks first and the pushes after them, and the
client puts them back.

**A broker up to 2.2.0 answers 400 to the binary bodies**, and the client does not fall back to
JSON: turn `binary_push` and `push_compression` on after every broker of the cluster is
upgraded. `framed_pop` is safe against any broker: an older one ignores the parameter and
answers JSON.

## Streams

```rust
use queen_mq::streams::{RunOptions, Stream};

let handle = Stream::from(queen.queue("clicks"))
    .filter(|r| r.text("kind") == Some("purchase"))
    .window_tumbling(60)
    .aggregate_count("count")
    .aggregate_sum("revenue", |r| r.number("amount"))
    .to(queen.queue("revenue-per-minute"))
    .run(&queen, RunOptions::new("revenue-rollup"))
    .await?;
```

Tumbling, sliding, session and wall-clock (`cron`) windows; event time with watermarks and a
late-event policy; `reduce` and the named aggregates; `key_by`; `gate` for rate limiting; and
`to` / `foreach` terminals. Each cycle commits its state change, its output and its source ack
in **one broker command**, so a window cannot advance without its output being written.

The chain's `config_hash` is computed byte-identically to the JS, Go and Python SDKs — the test
suite pins it against vectors captured from the JS implementation — so the same query can be
redeployed in a different language without tripping the "changed operator chain" guard.

## Headers, filtered groups, reading queues and link (broker catalogue version 8)

A message can carry **headers**: names of 1 to 64 bytes of `a-z 0-9 . _ -` (`queen-` is the
broker's) to string values. They are stored in clear whatever the queue's encryption, so no
secrets in them, and they are not part of dedup.

```rust
queen.queue("orders").partition("order-9137")
    .headers([("type", "order.paid")])         // every message push / push_many sends
    .push(json!({ "orderId": 9137, "total": 120 }))
    .await?;
queen.queue("orders")
    .push_items(vec![PushItem::new("orders", json!({ "n": 1 })).headers([("type", "a")])])
    .await?;
```

`TxnPushItem::headers` does the same in a transaction, and `timers().schedule(..).headers(..)`
for the message a timer fires. A popped message has them in `msg.headers`, a fetched record in
`record.headers`, a feed entry in `entry.headers`. A name the broker would refuse fails the call
before anything is sent or buffered. The plain binary push has no place for headers, so a push
with some goes framed (`push_compression`) or as JSON.

A **filtered group** gets only the messages its `where` takes. Conditions are ANDed:
`.where_(field, op, value)` sends the list form, `.where_str("...")` the string form, on every pop
of the group.

```rust
queen.queue("orders")
    .group("billing")
    .subscription_mode(SubscriptionMode::All)     // start with the history the queue keeps
    .where_("headers.type", "in", json!(["order.paid", "order.refunded"]))
    .consume(handler)
    .await?;
```

The broker fixes the `where` at the group's first pop; change it with
`admin().set_consumer_group_where(group, queue, where)`. Like conflation, it degrades loudly: a
broker that filters says `"filtered": true` on every answer, and an answer without it (an older
broker, which would hand the group the whole queue) is an error before any message is handed
over.

A **reading queue** holds links to the messages of the queues it reads, never copies:

```rust
queen.queue("orders-it").configure(QueueOptions {
    from: Some(json!("orders")),                  // or [{"queue": .., "where": ..}, "refunds"]
    where_: Where::text("data.country = 'IT'").to_value()?,
    partition_by: Some("same".into()),            // or "data.<path>", "headers.<name>"
    start: Some("all".into()),                    // or "now", the default
    lease_time: Some(30),
    ..Default::default()
}).await?;
```

It keeps what its sources keep: leave `retention_*`, `max_wait_time_seconds`,
`dedup_window_seconds`, `encryption_enabled`, `max_size` and the sink hold unset (this client
sends only the options you set). An answer without `route`, from a broker that does not read
other queues, is an error. A source that reading queues read is deleted only with
`queen.queue("orders").delete_with(true)` (otherwise 409 `has_readers`, naming them); their links
then read as gone.

**`link`** hands a message on without its payload: the target gets the same message, id and
transaction id included, and a target partition that already holds it makes the link a no-op.

```rust
queen.transaction()
    .ack(&msg)
    .link_with_headers("manual-review", &msg.partition, [&msg], [("review-reason", "amount")])?
    .commit()
    .await?;
```

A message is named as the pop returned it (`partitionId`, `offset`, `transactionId`, its
group), a feed entry by queue and partition, or by hand with `LinkFrom`. A bundle with a link
always goes as JSON.

**Streams link by themselves.** When the chain before `.to()` lets the input message through
unchanged (`filter`, `gate` and `where` only, a payload the sink would write as it is, into the
message's own partition), the sink writes a link to it instead of a push:
`RunOptions::link(false)` (queue streams) and `FeedSink::link(false)` (feed streams) turn it
off. A queue stream keeps the
payload in its cycle beside the link, which is what a broker older than links stores. A feed
stream does not link into a queue it reads: the feed shows a linked message in its target like
any other, so the stream would read its own outputs back. A broker that refuses links gets
pushes from then on.

## Deliberate differences from the other SDKs

Each of these is a place where matching the other clients would have meant shipping something
worse:

| | Here | Elsewhere |
|---|---|---|
| A failed `pop` | returns `Err` | returns an empty list |
| Consumer group on an ack | read from the message | passed as a separate argument |
| `traceId` on a plain push | not offered | accepted, then dropped by the broker |
| Signal handlers | opt-in (`signals` feature) | installed by default |
| `limit` during consume | across all workers | per worker |
| `clearQueue`, `moveMessageToDLQ` | not offered | call routes that 404 |

The `pop` one matters most: turning a 403 or an exhausted retry budget into "no messages" makes
an outage look like an idle queue. An *empty* claim still returns `Ok` with nothing in it.

The `traceId` one is not a choice so much as a fact. The broker's push path has nowhere to store
a trace id — neither its request struct nor the frame it builds carries one — so a trace id sent
with a push is silently discarded and the message comes back with `traceId: null`. It *does*
work inside a transaction, so `TxnPushItem` exposes it there.

## Several brokers

```rust
let queen = Queen::connect(
    Config::urls(["http://broker-a:6632", "http://broker-b:6632"])
)?;
```

Brokers are stateless and interchangeable, but consumers should not bounce between them: two
replicas polling the same partition for the same group contend for the same claim. The default is
`Strategy::Namespace`: on a cluster with sub-clusters each request goes to a node of the one that
holds its namespace. On any other cluster it works as `Strategy::Affinity`, which hashes each poll's
`(queue, partition, group)` onto a consistent ring, so a consumer stays put while its backend is
healthy, and moves only when it is not.

## Behind a proxy

```rust
let queen = Queen::connect(
    Config::new("http://cell.eu1.queenmq.cloud")
        .bearer_token(std::env::var("QUEEN_TOKEN")?)
        .host_header("acme.eu1.queenmq.cloud")?
)?;
```

`host_header` advertises one Host while dialling another address, the way `curl --resolve` does.
It exists because a proxy picks the tenant cluster from the Host header's first DNS label, so
pointing a base URL at a shared address without it either 421s or — on a cell with a default
cluster — lands the traffic in another tenant's data. Setting a `Host` through `headers` is
rejected at construction rather than silently overridden.

HTTP 429 is retried in place with jittered backoff rather than failed over, since the backend is
alive and asking for less traffic. Long-poll pops retry unboundedly by default; everything else
gets ten attempts. HTTP 403 is terminal and stops a consumer instead of hot-looping.

## Tests

```bash
cargo test
```

Unit tests run anywhere. The integration suites need a broker and skip with a notice unless
`QUEEN_TEST_URL` is set:

```bash
QUEEN_TEST_URL=http://localhost:6632 cargo test
```

They cover the union of the JS, Go and Python suites — including areas only one of those three
tested — plus a breadth pass of their own:

| file | what it pins |
|---|---|
| `tests/core.rs` | push, pop, queue lifecycle, consume, buffering, discovery |
| `tests/semantics.rs` | ack-as-commit, retry budget, leases, dead-lease consumer behaviour |
| `tests/admin.rs` | transactions, DLQ, consumer groups, traces, failover |
| `tests/streams.rs` | every window kind, event time, gates, sinks, restart recovery |
| `tests/coverage.rs` | queue options, payload shapes, naming, ordering under concurrency |
| `tests/kv_timers_wire.rs` | the exact JSON body of every kv and timer operation, against a scripted server, no broker needed |
| `tests/kv_timers.rs` | kv and timers live: the transaction gate, the fence, the counter ceiling, a timer becoming a message |
| `tests/routing_wire.rs` | headers on every push and read, a filtered group's `where` and its echo, reading-queue options, `link` in a transaction and a stream's cycle, against a scripted server, no broker needed |

`tests/kv_timers.rs` needs nothing beyond `QUEEN_TEST_URL`. It used to probe the broker and skip
when the surfaces answered 404, behind a `QUEEN_TEST_KVT` escape; both are gone with the boot
flags that made a 404 a legitimate answer. A kv call that fails is now a failure.

The repo-wide harness runs this as the `rust-client` suite:

```bash
test/run.sh --suite rust-client
```

### Optional consumer supervision

```rust,no_run
use queen_mq::SupervisionConfig;
# async fn example(client: queen_mq::Queen) -> queen_mq::Result<()> {
client.queue("orders").group("billing")
    .supervision(Some(SupervisionConfig::new("billing-production")))
    .concurrency(4)
    .consume(|message| async move { /* process message */ Ok::<(), String>(()) })
    .await?;
# Ok(()) }
```

Supervision defaults to `None`/off; `.supervision(None)` disables it. The group
names an application/deployment independently of the consumer group. Each consume
invocation publishes a unique `queen.consumer.status/v1` instance into the
broker's `queen-supervisor` KV namespace every 10 seconds (30-second heartbeat
timeout, 60-second TTL), plus stopped status when its tasks exit. Credentials
need KV write access. One background task serializes authenticated publications
with a two-second total deadline; errors do not change ACK/lease behavior.

The compatible Supervisors dashboard shows actual live tasks, busy handlers,
successful/failed handler calls, last completion and oldest in-flight duration.
Batch callbacks count as one call; panicked/dropped handler futures count as
failed calls. Completion does not imply ACK success. Hostname is read from
`HOSTNAME` or `COMPUTERNAME` when available. No payloads or error text are published.
Runtime starvation can stop heartbeats. Reporting does not restart tasks or
processes, autoscale or enable remote commands. Disabled reporting creates no
background task or KV traffic.

#### Match supervision to the consumer lifetime

Each awaited `consume()` or `consume_batch()` execution gets a new instance ID
and fresh counters, even when it reuses the client, builder, queue, hostname and
publication group. A normal exit caused by `.limit(...)` or `.idle(...)`
publishes `stopped` with zero running workers. The final observation has a
60-second TTL; expired records can remain visible until the broker sweeps them.
Repeated short executions can show many stopped instances for a process whose
outer loop is still running. Compare instance IDs and application logs before
diagnosing it.

For a persistent consumer, enable supervision on one execution and omit limits
that deliberately end it. Use the consumer's cooperative shutdown mechanism and
await its completion. Several persistent executions in one process have
separate instances and concurrency budgets.

If an outer scheduler rotates queues through short executions, keep per-call
supervision off when you need the scheduler's lifetime status. Publish the
[consumer status contract](https://queenmq.com/reference/supervisor-status/#reporting-an-application-owned-scheduler)
with one ID per scheduler lifetime, stable worker pool names and counters across
turns. The fluent supervision option does not share a reporter or override its
instance ID. Preserve limits used for fairness, the shared worker budget and
existing ACK/NACK, lease renewal and cancellation behavior.

## The tenant feed and feed streams (broker built with the feed)

Every push to the tenant's queues, in the order the broker's log committed them
(`POST /api/v1/feed`). Each entry carries its `position`: one number across every queue, shared by
the pushes of one transaction. Nothing is leased or acked, and every consumer group still gets its
messages. Followers serve it: when the client reaches the leader, it moves to the followers the
leader names (a 421), by itself.

```rust
use queen_mq::feed::FeedOptions;
use serde_json::json;

// A question: what happened to one booking in the last day, then stop.
let mut reader = queen.feed(FeedOptions::new().partitions(["booking-9137"]).since("1d").follow(false))?;
while let Some(e) = reader.next_entry().await? {
    println!("{} {} {} {}", e.position, e.queue, e.partition, e.data);
}

// Live: every Italian order from now on, filtered by the broker.
let mut live = queen.feed(FeedOptions::new().queues(["orders"]).where_("data.country", "=", json!("IT")))?;
```

`FeedOptions` takes `queues` (names or patterns, `orders*`), `partitions`, `where_` (fields `queue`,
`partition`, `transactionId`, `offset`, `position`, `data.<path>`; ops `= != < <= > >= in exists
prefix !prefix`), `from` (`FeedFrom::Position(n)`, `Now` by default, `Earliest` by default with
`since`), `since` (`"15m"`, `"1d"`, an ISO time, a `SystemTime` or epoch milliseconds), `follow`
(true: keep waiting) and `follower_urls`. `reader.read(wait)` answers one page (`entries`, `next`,
`caught_up`, `resolved_ts`, `applied`) and moves the reader to `next`.

### Streams from the feed

```rust
use queen_mq::streams::feed::{FeedRunOptions, FeedSource};
use queen_mq::streams::Stream;

let handle = Stream::from_feed(&queen, FeedSource::new().queues(["orders"]))
    .where_("data.country", "=", json!("IT")) // sent to the broker, filtered there
    .filter(|m, _| m["data"]["total"].as_f64().unwrap_or(0.0) >= 10.0) // your code, runs here
    .to("orders-it")
    .run(FeedRunOptions::new("orders-it"))
    .await?;
```

The same engine as the JS SDK's `Stream.fromFeed`, and the same records in KV: a stream started in
one SDK can be stopped and started again in the other, and carries on. The stream keeps its
position in KV (`queen-feed` / queryId) and commits it with its outputs in one transaction: a
restart carries on where it stopped, with no duplicates. Its windows and patterns are not written
at every commit: now and then a snapshot (layers, in pieces), and a restart reads the feed again
from the snapshot to the committed position, sending nothing. One process runs a `queryId` (or a
shard of it) at a time: another one with the same `queryId` waits, and takes over when the first
stops or dies.

```rust
use queen_mq::streams::feed::{
    BatchOptions, FeedAggregate, FeedSink, Gather, Join, Pattern, Poison, TableJoin, ViewOptions,
};

// Routing: a function picks the queue (or a list, or { queue, partition }, or null).
feed.to(FeedSink::route(|order: Option<Value>, _msg: Value| async move {
    json!(format!("orders-{}", order.unwrap_or_default()["country"].as_str().unwrap_or("xx")))
}));

// Windows on the log's clock, one for every queue: a quiet feed still closes them on time.
feed.map(|m, _| m["data"].clone())
    .window_tumbling(60.0)
    .aggregate(FeedAggregate::new().count("count").field("sum", |e: &Value| e["total"].clone()))
    .to("per-minute");

// An order, then its payment within 15 minutes; a reminder when none comes.
feed.pattern(
    Pattern::new(|m| m["queue"] == "orders", |m| m["queue"] == "payments", "15m")
        .on_match(|order, payment| json!({ "order": order["data"]["id"], "paid": payment["data"]["amount"] }))
        .on_timeout(|order| json!({ "order": order["data"]["id"], "remind": true })),
);

// A join of three queues; the missing sides named at the deadline.
feed.join(
    Join::sides("2d")
        .side_queue("order", "orders").side_queue("paid", "payments").side_queue("sent", "shipments")
        .select_all(|got, order| json!({ "order": order, "carrier": got["sent"]["data"]["carrier"] }))
        .on_timeout_all(|_got, missing, order| json!({ "order": order, "missing": missing })),
);

// The parts of a run: as many as the messages say.
feed.gather(
    Gather::count("10m", |m, _| m["data"]["of"].clone())
        .key(|m, _| m["data"]["batch"].clone())
        .on_complete(|got, batch| json!({ "batch": batch, "parts": got.as_array().map_or(0, |g| g.len()) })),
);

// The latest row of a table queue, as of each message's own position.
feed.join_table(TableJoin::new("property-settings", |m, _| m["data"]["propertyId"].clone()).select(
    |booking, settings, _| {
        let mut out = booking.cloned().unwrap_or_default();
        out["currency"] = settings.map_or(Value::Null, |s| s["currency"].clone());
        out
    },
));

// Event time: the step takes its messages in event-time order (each waits allowed_lateness),
// and idle lets a quiet feed move the watermark on. A step after it follows its watermark.
feed.pattern(
    Pattern::new(|m| m["queue"] == "gh-issues", |m| m["queue"] == "gh-comments", "1h")
        .key(|m, _| json!(format!("{}#{}", m["partition"].as_str().unwrap_or(""), m["data"]["number"])))
        .event_time(|m| m["data"]["created_at"].clone())
        .allowed_lateness("5m")
        .idle("1m")
        .on_timeout(|issue| json!({ "repo": issue["partition"], "issue": issue["data"]["number"] })),
);

// A function may fail: an Err (or a panic) is retried, then meets the poison policy.
feed.map(|m, _| -> Result<Value, String> {
        let total = m["data"]["total"].as_f64().ok_or("no total")?;
        Ok(json!({ "total": total }))
    })
    .to("enriched")
    .run(FeedRunOptions::new("enrich").on_poison(Poison::DeadLetter("enrich-dlq".into())))
    .await?;

// The results in batches, each item { value, ctx, id }: the position moves only after the
// function returns, and a batch delivered again carries the same ids (a key for an upsert).
feed.foreach_batch(
    |items| async move {
        for it in &items {
            println!("upsert {} {:?}", it.id, it.value);
        }
        Ok::<(), String>(())
    },
    BatchOptions::new().max_items(500).max_wait_millis(1000),
);

// Shards: each reads its partitions (filtered by the broker), with its own position and lock.
feed.to("copy").run(FeedRunOptions::new("per-minute").shards(4)).await?;

// The live state, from any process: { found, value }.
let got = Stream::view(&queen, "bursts", ViewOptions::default())?.get("perMinute", "tenant-42").await?;
```

`FeedRunOptions` has the JS options and defaults, in snake case: `exclusive` (true), `lock_ttl`
("15s"), `on_poison` (`Poison::Stop`, `Skip` or `DeadLetter(queue)`), `retries` (3),
`commit_every_millis` (1000), `position_commit_millis` (5000), `max_pending_outputs` (5000),
`snapshot_every_millis` (60000), `snapshot_max_entries` (200000), `shards` / `shard` / `shard_by`,
`serve_state` (true), `reset` (`Reset::No`, `Always`, or `Token(s)` to start over once), `on_error`
and `now`. The handle has `stop()`, `done()`, `metrics()` (with `role`: active or standby;
`batches` and `pendingBatch` for a `.foreach_batch()`) and `state(step)`. A batch that fails is
tried again whole (`retries`), then item by item, so `on_poison` meets only the item that fails.

Where Rust differs:

| | Here | JS |
|---|---|---|
| A user function that fails | returns `Err` (any `Display`), or panics | throws |
| A chain that cannot run | `run()` fails, with the JS message | the call throws |
| `.foreach()` and a routing function | async closures | async or not |
| A queue source with routing, a pattern, a join or `foreach_batch` | does not compile (`Stream::from` has none of them) | `run()` fails |
| The `error.name` of a dead letter | `"Error"` | the class of what was thrown |
| The keys of a JSON object written to KV | sorted (serde_json) | in the order they were set |
| A date-time without an offset (`event_time`, `since`) | UTC | local time |

The conformance runner of `clients/conformance/feed` is `examples/feed_conformance.rs`:

```bash
cargo build --example feed_conformance                  # in clients/client-rust
node clients/conformance/feed/harness.mjs --sdk rust    # in the repo root
```

`tests/feed_reader.rs`, `tests/feed_runner.rs` and `tests/feed_state.rs` run against the kit's
fake broker (it needs `node`); `tests/feed_live.rs` runs on a broker built with the feed and skips
unless `QUEEN_FEED_TEST_URL` is set (`QUEEN_FEED_TEST_NODES`: the nodes of a cluster).
