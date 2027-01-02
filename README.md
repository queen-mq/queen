<div align="center">

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/redesign/logo/queenmq-duck-logo-on-dark.svg">
  <img src="assets/redesign/logo/queenmq-duck-logo.svg" alt="QueenMQ" width="403">
</picture>

# A kernel for distributed systems.

[Website](https://queenmq.com) | [Documentation](https://queenmq.com/introduction/) | [The little book (PDF)](https://queenmq.com/book/) | [Benchmarks](https://queenmq.com/benchmarks/) | [Changelog](https://queenmq.com/reference/changelog/) | [MCP for agents](https://queenmq.com/writing-applications/ai-agents/)

</div>
<p align="center">
  <a title="Releases" target="_blank" href="https://github.com/queen-mq/queen/releases"><img alt="Latest Release" src="https://img.shields.io/github/v/release/queen-mq/queen?style=flat-square&color=9CF"></a>
  <a title="JavaScript" target="_blank" href="https://www.npmjs.com/package/queen-mq"><img alt="npm" src="https://img.shields.io/npm/v/queen-mq?label=npm&logo=npm&style=flat-square"></a>
  <a title="Python" target="_blank" href="https://pypi.org/project/queen-mq/"><img alt="PyPI" src="https://img.shields.io/pypi/v/queen-mq?label=pypi&logo=pypi&style=flat-square"></a>
  <a title="Go" target="_blank" href="https://pkg.go.dev/github.com/smartpricing/queen/clients/client-go/v3"><img alt="Go Reference" src="https://img.shields.io/badge/go-reference-007D9C?logo=go&style=flat-square"></a>
  <a title="Rust" target="_blank" href="https://crates.io/crates/queen-mq"><img alt="Crate" src="https://img.shields.io/crates/v/queen-mq?label=rust&logo=rust&style=flat-square"></a>
  <a title="PHP" target="_blank" href="https://packagist.org/packages/queen-mq/php-client"><img alt="Packagist" src="https://img.shields.io/packagist/v/queen-mq/php-client?label=packagist&logo=packagist&style=flat-square"></a>
  <a title="Apache 2.0" target="_blank" href="https://github.com/queen-mq/queen/blob/master/LICENSE.md"><img alt="License: Apache 2.0" src="https://img.shields.io/badge/license-Apache%202.0-blue.svg?style=flat-square"></a>
  <br>
  <a title="Container image" target="_blank" href="https://github.com/queen-mq/queen/pkgs/container/queen"><img alt="Container image" src="https://img.shields.io/badge/ghcr.io-queen--mq%2Fqueen-2496ED?logo=docker&style=flat-square"></a>
  <a title="Jepsen" target="_blank" href="https://queenmq.com/benchmarks/jepsen/"><img alt="1,206 Jepsen tests passed" src="https://img.shields.io/badge/jepsen-1%2C206%20passed-brightgreen?style=flat-square"></a>
  <a title="GitHub Pull Requests" target="_blank" href="https://github.com/queen-mq/queen/pulls"><img alt="Closed Pull Requests" src="https://img.shields.io/github/issues-pr-closed/queen-mq/queen.svg?style=flat-square&color=FF9966"></a>
  <a title="GitHub Commits" target="_blank" href="https://github.com/queen-mq/queen/commits/master"><img alt="Monthly Commit Activity" src="https://img.shields.io/github/commit-activity/m/queen-mq/queen.svg?style=flat-square"></a>
  <a title="Last Commit" target="_blank" href="https://github.com/queen-mq/queen/commits/master"><img alt="Last Commit" src="https://img.shields.io/github/last-commit/queen-mq/queen.svg?style=flat-square&color=FF9900"></a>
</p>

**Contents:** [What is QueenMQ?](#what-is-queenmq) ·
[Features](#features) ·
[Why a kernel](#why-a-kernel) ·
[Architecture](#architecture) ·
[Clustering](#clustering) ·
[Scaling out](#scaling-out) ·
[Version](#version) ·
[Supported languages SDK](#supported-languages-sdk) ·
[Console](#console) ·
[CLI](#cli) ·
[Connectors](#connectors) ·
[Kafka clients](#kafka-clients) ·
[Laravel](#laravel) ·
[Model Context Protocol](#model-context-protocol) ·
[Docker](#docker) ·
[Kubernetes](#kubernetes) ·
[Terraform](#terraform) ·
[Configuration](#configuration) ·
[QueenMQ in five minutes](#queenmq-in-five-minutes) ·
[Examples](#examples) ·
[Benchmarks](#benchmarks) ·
[Proven](#proven) ·
[Documentation](#documentation) ·
[Contributing](#contributing)

---

## What is QueenMQ?

**QueenMQ** is a kernel for distributed systems. What a kernel gives a program (queues, memory,
timers, locks), QueenMQ gives a distributed system. **And they commit together.**

Every queue splits into **FIFO subqueues, one per entity**, each with its own state.

Pop a message, update state, publish the next events: **all in one transaction**.

All in **one log**. So it's also **a full broker**: multiple consumer groups and replay from any point.

**One Rust binary, replicated with Raft**, Apache-2.0. Nothing else to deploy.

**Proof:** [1,206 Jepsen tests passed](https://queenmq.com/benchmarks/jepsen/) (our own suite built with the Jepsen library) · [3M msg/s](https://queenmq.com/benchmarks/queen-vs-kafka/#3000000-msgs-of-256-byte-messages) on three nodes across 10 million partitions · [48.9M msg/s](https://queenmq.com/benchmarks/sub-clusters/) for 70 minutes on sixty. Every write is fsynced on two nodes before it's confirmed. Running in production at [Smartness](https://www.smartness.com/en).

Why we built it: head-of-line blocking in Kafka led to a Postgres poller, then a broker in C++, and
finally this Rust broker with its own on-disk log. [Read the story](https://queenmq.com/introduction/why/).

<div align="center">

<img src="assets/console-60-brokers.png" alt="The QueenMQ console's Overview: 60 of 60 nodes are voting, 48,500,068 messages a second come in and 48,499,697 are acked, in 200,000,000 partitions, with 43,920,604,300 messages stored" width="820">

<sub>**48.5 million messages a second** on 60 brokers, in 20 sub-clusters of three: 200 million
partitions, 43.9 billion messages stored. A pre-release build of 3.0, 65 minutes into
[its run](https://queenmq.com/benchmarks/sub-clusters/).</sub>

</div>

---

## Features

- **A FIFO queue per entity**: one partition per customer, order, or conversation. Created automatically on first push, strictly ordered inside, and benchmarked up to **50 million partitions** in one queue and **1 billion** in one cluster
- **One transaction per step**: ack inputs, update state, publish follow-up messages, and schedule timers as **one atomic log entry**, all or nothing
- **Consumer groups** for fan-out with independent cursors, or **queue mode** without a group so each message goes to a single worker
- **Leases** instead of static partition assignment: workers lease a batch for `leaseTime`, renew for long jobs, and expired leases automatically redeliver (**at-least-once**)
- **Replay from any point**: consuming doesn't delete messages. Start a new group from any timestamp, seek an existing group, or read by offset with `fetch` without a group
- **Deduplication** by `transactionId`: retries within the dedup window (1 hour by default) skip the write and return `duplicate`
- **Retries and dead letters**: failed messages retry with backoff, then move to the dead-letter queue so the rest of the partition keeps moving
- **State per entity** in a built-in key-value store with TTLs and conditional writes inside your transactions
- **Timers** that fire as real messages, keyed so rescheduling replaces the previous timer cleanly
- **Locks and semaphores** with fencing tokens that guard transactions so only the active holder can commit
- **Streams with windows**: tumbling, sliding, and session windows over any queue in JavaScript, Python, Go, and Rust
- **Conflation**: deliver only the latest message per partition for a consumer group
- **Ephemeral queues** kept strictly in RAM outside the log for low-latency request/reply
- **A Kafka port**: point existing Kafka producers and consumers straight at QueenMQ with no client changes
- **Connectors run by the broker**: PostgreSQL in and out, MySQL in, and S3 out with no separate connector cluster to manage
- **Tenants, API keys and quotas** behind the built-in proxy, plus **client tokens** scoped to specific queues and keys
- **Encryption** at rest for queue payloads using `QUEEN_ENCRYPTION_KEY`
- **Replicated with Raft**: writes aren't confirmed until a majority of nodes (two of three) fsync them to disk
- **Scales out with sub-clusters**: add three machines, get a second leader, and move an application's queues, state, locks, and timers there while its clients keep working. A transaction across two sub-clusters is still all or nothing
- **A standby cluster** in another region or site that promotes to primary with one API call
- **A plain HTTP and JSON interface** on port 6632, backed by thin SDKs for JavaScript, Python, Go, Rust, PHP, and C++
- **The console** served from the same binary, alongside **Prometheus metrics** at `/metrics/prometheus` and a 0–100 **health score**
- **Backups** taken directly from a running node's data directory
- **One binary, no external database**: a single container image for `linux/amd64` and `linux/arm64`

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/readme/kafka-vs-queen.dark.svg">
  <img src="assets/readme/kafka-vs-queen.svg" alt="Left, a Kafka topic with three partitions: a slow message of customer B holds up customers D and E behind it. Right, a QueenMQ queue with one partition per customer: customer B's slow message delays only customer B." width="820">
</picture>

---

## Why a kernel

A program does not build its own queues, memory, timers and locks: the kernel gives it those, and
they work together. A distributed system usually builds them out of separate services and glues
them with code. QueenMQ gives them to it the way a kernel does:

| A kernel gives a program | QueenMQ gives a distributed system |
| --- | --- |
| message queues and pipes | a FIFO queue per entity, consumer groups, replay |
| memory and files | state, in a key-value store |
| timers and alarms | timers that fire as messages |
| mutexes and semaphores | locks and semaphores |
| atomic system calls | one transaction: the ack, the state, the next messages, the timer |

They all live in one replicated log, so a step that touches all of them is one entry: it all
applies, or none of it does. A worker that dies halfway leaves nothing half-done, and its message
comes back.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/readme/one-step-one-commit.dark.svg">
  <img src="assets/readme/one-step-one-commit.svg" alt="Left, without transactions: a worker's step talks to four systems, each with its own commit, and a crash between two commits leaves the step half done. Right, with QueenMQ: one transaction, one log entry, holding the ack, the state, the next messages and the timer." width="820">
</picture>

- **It replaces** the broker (Kafka, RabbitMQ, SQS) and the glue around it: the Redis lock, the
  cron job, the retry table, the idempotency table. With the PostgreSQL connector, Debezium too.
- **You keep** your database. QueenMQ's state has no queries, so the records you search stay in
  PostgreSQL, or wherever they live today.

---

## Architecture

A QueenMQ node is one process. On port 6632 it serves the HTTP API, the console, `/health` and the
Prometheus metrics, and it keeps its data in one directory. The clients are thin: the SDKs and curl
speak JSON over HTTP, Kafka clients the Kafka protocol, and the broker holds all the logic: the
order of each partition, leases, retries and the dead-letter queue, deduplication, timers, state
and the transactions that tie them together.

Every write is decided once, on one leader, then applied on every node that keeps a copy. A
transaction is one log entry. The [architecture docs](https://queenmq.com/architecture/) go from
the write path and Raft down to the bytes on disk.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/readme/thin-clients.dark.svg">
  <img src="assets/readme/thin-clients.svg" alt="Clients on the left: the JavaScript, Python, Go, Rust, PHP and C++ SDKs, curl, and Kafka clients. The SDKs and curl speak JSON over HTTP on port 6632, Kafka clients the Kafka protocol on port 9092. On the right, the broker holds all the logic." width="820">
</picture>

---

## Clustering

A cluster is three copies of the same binary, each on its own machine. Together they keep one log:
the leader puts every write in it and sends it to the others, and a write is answered only when a
majority of the nodes (two of three) has it on disk. Any node serves any client. Losing one node
costs nothing, and five nodes survive two.

Many [tenants](https://queenmq.com/manage/tenants/) share a cluster through the built-in proxy, and
each one sees only its own queues. A [standby cluster](https://queenmq.com/manage/standby/) in
another site takes over with one call.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/readme/cluster-write.dark.svg">
  <img src="assets/readme/cluster-write.svg" alt="A client pushes to the leader of a three-node cluster. As soon as one follower has written and fsynced the entry, two of three nodes hold it on disk: it is committed and the client gets its answer." width="820">
</picture>

---

## Scaling out

One log has one leader, and one leader has the cores, the disk and the network of one machine. When
that isn't enough, start three more nodes as a second
[sub-cluster](https://queenmq.com/architecture/sub-clusters/): a log of its own with its own leader,
inside the same cluster. No other node restarts, and clients can still use any node.

Then move a [namespace](https://queenmq.com/writing-applications/namespaces/) there. A namespace is
what one application owns: its queues with every message in them, its state, its locks and its
timers. Its clients keep working during the move, and you can undo it for an hour.

```bash
queenctl cluster move tracking --to 1 --wait
```

A transaction that touches two sub-clusters commits in both or in neither. Every step, with a
cluster to try on your laptop: [Scale out with sub-clusters](https://queenmq.com/manage/sub-clusters/).

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/readme/sub-clusters.dark.svg">
  <img src="assets/readme/sub-clusters.svg" alt="One cluster made of two sub-clusters. Sub-cluster 0 has three nodes, a leader and one log, and holds the namespaces shop and billing. Its three nodes also keep the catalog, the list of nodes and sub-clusters. Sub-cluster 1 has three more nodes, its own leader and its own log, and holds the namespace tracking. A client sends a push for the queue scans, in the namespace tracking, to a node of sub-cluster 0. That node sends it on to sub-cluster 1, whose leader commits it, and the answer comes back the same way." width="820">
</picture>

---

## Version

**3.0.0 is the newest version**, and every command on this page runs it. Found something wrong?
[Open an issue](https://github.com/queen-mq/queen/issues).

Each release is on [GitHub Releases](https://github.com/queen-mq/queen/releases) and in the
[changelog](https://queenmq.com/reference/changelog/). The broker ships as one image,
`ghcr.io/queen-mq/queen`, for linux/amd64 and linux/arm64. `latest` is 3.0.0: name the version in
production, so that a new one never arrives by itself.
The clients are versioned on their own, on the registry of their language: 3.0.0 works with a broker
of 3.0 and of 2.12.

3.0 brings sub-clusters. A cluster on 2.12 upgrades to it one node at a time, keeps its
data, and works as before until you add one. The way back closes when the last node runs the
new release, so copy your data first: see [upgrades](https://queenmq.com/manage/upgrades-monitoring/). Version 2.0.0 (2026-10-03)
replaced the PostgreSQL storage of 1.x with QueenMQ's own log, and 1.x gets no more security fixes.

---

## Supported languages SDK

- [JavaScript and TypeScript](https://www.npmjs.com/package/queen-mq): `npm install queen-mq`
- [Python](https://pypi.org/project/queen-mq/): `pip install queen-mq`
- [Go](https://pkg.go.dev/github.com/smartpricing/queen/clients/client-go/v3): `go get github.com/smartpricing/queen/clients/client-go/v3`
- [Rust](https://crates.io/crates/queen-mq): `cargo add queen-mq`
- [PHP and Laravel](https://packagist.org/packages/queen-mq/php-client): `composer require queen-mq/php-client`
- [C++](clients/client-cpp/README.md): one header, `queen_client.hpp`

Any other language speaks JSON over HTTP: every call is in the
[HTTP reference](https://queenmq.com/reference/http/). The SDKs side by side:
[Client SDKs](https://queenmq.com/writing-applications/clients/).

---

## Console

The web console ships inside the broker binary at http://localhost:6632, showing cluster health,
every queue and partition, messages, dead letters, KV state, timers, streams, and connectors. Behind
the built-in proxy, users sign in and each tenant sees only its own queues. Its Overview screen is
shown [above](#what-is-queenmq).

---

## CLI

`queenctl` is the command line for operators: tail a queue, push NDJSON, replay a group to a point
in time, read the cluster's status and the lag. One static binary, built on the Go client.

```text
queenctl tail orders --cg debug --follow | jq '.data'
queenctl push events --batch 500 --partition-key user_id < events.ndjson
queenctl replay orders --cg analyzer --to '15m ago'
queenctl status                # cluster overview
queenctl lag --min-seconds 30  # alert-friendly view
queenctl cluster status        # every sub-cluster, its leader and its load
```

Binaries for Linux, macOS and Windows are on [GitHub Releases](https://github.com/queen-mq/queen/releases),
or `go install github.com/smartpricing/queen/clients/client-cli/v3/cmd/queenctl@latest`. See
[its README](clients/client-cli/README.md).

---

## Connectors

The broker runs the connectors itself, with no other process to deploy:

- **PostgreSQL** 17+: a table into a queue through logical replication, and a queue into a table, with exactly-once effects
- **MySQL**: a table into a queue from the binlog, with exactly-once effects
- **S3**: the messages of chosen queues into a bucket, as JSONL or Parquet, once each

Each one is set up with one HTTP call to the broker (`PUT /api/v1/connectors/:name`), not in your
code. See [Integrations](https://queenmq.com/integrations/).

---

## Kafka clients

Turn on the Kafka port (`QUEEN_KAFKA_EMBEDDED`) and point unchanged Kafka producers and consumers at
QueenMQ: a topic is a queue, a key is a partition, and consumer groups are QueenMQ's groups. Kafka
Streams, Kafka Connect, Flink, Spring Kafka and more run against it. See
[Kafka](https://queenmq.com/integrations/kafka/) and [Kafka frameworks](https://queenmq.com/integrations/kafka-frameworks/).

---

## Laravel

Run your Laravel jobs on QueenMQ: keep your job classes and workers, order jobs per entity, and let
worker pools follow the backlog, with the PHP engine or the low-memory Rust
[supervisor](supervisor/README.md). A panel at `/queen` shows every host, queue and job class, and
a guide moves you from Horizon step by step. See [Laravel](https://queenmq.com/integrations/laravel/)
and the [Laravel Rust queue driver](clients/client-rust/laravel/README.md).

---

## Model Context Protocol

The [Model Context Protocol](https://modelcontextprotocol.io) (MCP) lets an AI agent call tools.
QueenMQ has two MCP servers:

- **For coding agents**, `https://queenmq.com/mcp`: it teaches the agent the model, the traps and
  tested code for the SDK you use, and checks the agent's code against them. It holds no state and
  needs no sign-in.

  ```bash
  claude mcp add --transport http queen https://queenmq.com/mcp
  ```

- **For a running cluster**, [queen-debug](deploy/queen-debug/README.md): which node is sick, why a
  queue stopped, where a message went, and what to do about it. It reads and never repairs: a
  person runs the fix.

---

## Docker

The image is `ghcr.io/queen-mq/queen`, for linux/amd64 and linux/arm64. To try QueenMQ, with no
settings:

```bash
docker run -p 6632:6632 ghcr.io/queen-mq/queen:3.0.0
```

Without a volume, the data lives inside the container and is gone when the container is removed.
For a small production, one node with its data on a volume:

```bash
docker run -d --name queen --restart unless-stopped --stop-timeout 60 \
  -p 6632:6632 -v /var/lib/queen:/var/lib/queen/raft \
  ghcr.io/queen-mq/queen:3.0.0
```

Out of the box a node checks nobody: keep port 6632 on a private network, or turn on the
[built-in proxy](https://queenmq.com/manage/security/). Three nodes on one machine, with Docker
Compose: [deploy/compose/three-node](deploy/compose/three-node). Two sub-clusters of three:
[deploy/compose/sub-clusters](deploy/compose/sub-clusters).

---

## Kubernetes

On Kubernetes a cluster is a StatefulSet of three pods. The repository ships no Helm chart: use
[the manifest](https://queenmq.com/manage/kubernetes/), or the operator, which runs the same cluster
from one object, rolls upgrades one node at a time, replaces a node that lost its disk, and adds
sub-clusters (with [the operator's image of 3.0](https://queenmq.com/manage/operator/#install)):

```bash
kubectl apply -f \
  https://raw.githubusercontent.com/queen-mq/queen/master/deploy/operator/install.yaml
```

```yaml
apiVersion: queenmq.com/v1alpha1
kind: QueenCluster
metadata:
  name: queen
  namespace: queen
spec:
  version: "3.0.0"
  replicas: 3
  secretName: queen
  storage:
    size: 50Gi
```

---

## Terraform

Declare queues, their options and the proxy's tenants and keys as
[Terraform or OpenTofu resources](https://queenmq.com/manage/terraform/). The provider is in
[deploy/terraform-provider-queen](deploy/terraform-provider-queen).

---

## Configuration

Every setting is an environment variable, and most installations need very few of them. A node
prints the settings it is really using when it starts, in lines that begin with `config:`.

| You need | What to set |
| --- | --- |
| To try QueenMQ, or to develop | Nothing |
| A small production | One node with a volume, and backups |
| To survive the loss of a machine | Three nodes; five to survive two |
| To keep strangers out | Broker JWT, or the built-in proxy |
| Many teams or customers on one cluster | The proxy |
| More writes than one leader can take | A second sub-cluster |
| Payloads that must not sit on disk in clear | `QUEEN_ENCRYPTION_KEY` |
| Disk that does not fill up | Retention on the queues |
| Many short-lived partitions | `PARTITION_CLEANUP_SECONDS` and one more |
| Kafka clients | `QUEEN_KAFKA_EMBEDDED` |
| Thousands of queues | `QUEEN_QLOG_SHARDS`, before the first start |
| To survive the loss of a whole site | A standby cluster |

Each need, with its settings: [Configuration](https://queenmq.com/manage/configuration/).

---

## QueenMQ in five minutes

The short version, in JavaScript. The [docs](https://queenmq.com/writing-applications/) have
every step, and more, in the language you pick. Every snippet, here and on the site, is cut from
[a program that runs them all](examples/tutorials/js/00-five-minutes.mjs) and checks each one.

### 1. Run a node

```bash
docker run -p 6632:6632 ghcr.io/queen-mq/queen:3.0.0
npm install queen-mq
```

The dashboard is at http://localhost:6632, served by the same process.

### 2. Connect, and configure a queue

Optional: the first push creates a queue with the defaults.

<!-- guide: configure -->
```js
import { Queen } from 'queen-mq'

const queen = new Queen({ url: 'http://localhost:6632' })

await queen.queue('orders')
  .namespace('shop')              // the application that owns this queue
  .config({
    leaseTime: 30,                // seconds a worker holds a message before it is redelivered
    retryLimit: 3,                // failures before the message goes to the dead-letter queue
    retentionEnabled: true,       // retention runs only when this is on
    retentionSeconds: 86400,      // then messages older than a day are removed
  })
  .create()
```

### 3. Push to a partition

**Partitions are for ordering. Not for scaling.** In Kafka, you pick a fixed partition count and
hash keys onto them, so one slow customer stalls every other customer sharing that partition. In
QueenMQ, each entity gets its own partition: a customer, an order, or a conversation. The first push
creates it automatically, order holds inside it, and we've benchmarked fifty million partitions in
a single queue.

<!-- guide: push -->
```js
await queen.queue('orders')
  .partition('customer-42')       // one ordered partition per customer, created by this push
  .push([{
    transactionId: 'order-1001',  // the dedup key: pushing the same id again is a no-op
    data: { orderId: 1001, customer: 42, total: 59.9 },
  }])
```

### 4. Consume

Without a consumer group, each message goes to one worker. Consumer groups, leases and every pop
option are in the docs: [Pop and consume](https://queenmq.com/writing-applications/pop/).

<!-- guide: consume -->
```js
await queen.queue('orders')
  .each()                         // the handler gets one message at a time
  .limit(1)                       // stop after one message; a worker leaves this out
  .consume(async (msg) => {       // acked when the handler returns, retried if it throws
    console.log(msg.data)
  })
```

### 5. One step, one commit

Acknowledge the input, update the order's state, publish the next event, and schedule tomorrow's
reminder as a single log entry, all or nothing. That one call replaces your outbox table,
idempotency table, and cron job.

<!-- guide: transaction -->
```js
await queen.queue('orders')
  .group('fulfillment')
  .subscriptionMode('all')
  .autoAck(false)
  .each()
  .limit(1)
  .consume(async (msg) => {
    const { orderId, customer } = msg.data
    await queen.transaction()
      .ack(msg, 'completed', { consumerGroup: 'fulfillment' })  // the input is done
      .kv.put('orders', `order-${orderId}`, { status: 'paid' }, { ttl: '7d' })
      .queue('shipments').partition(msg.partition)              // the next event
      .push([{ transactionId: `ship-${orderId}`, data: { orderId } }])
      .timer('reminders').key(`review-${orderId}`).delay('24h') // a message tomorrow
      .payload({ orderId, customer }).schedule()
      .commit()
  })
```

### 6. Read it again

Consuming does not delete: the queue is a log, kept for its retention. A new group can start from
a point in time and read the same orders again.

<!-- guide: replay -->
```js
await queen.queue('orders')
  .group('audit')                           // a new group, with its own cursor
  .subscriptionFrom('2026-10-22T00:00:00Z') // everything pushed from this time on
  .each()
  .limit(1)
  .consume(async (msg) => {
    console.log('again:', msg.data)
  })
```

Or read a partition by offset, with no group, lease or ack:

<!-- guide: fetch -->
```js
const read = await queen.queue('orders').fetch(['customer-42']) // no group, lease or ack
for (const record of read.get('customer-42').records) {
  console.log(record.offset, record.payload)
}
```

The [docs](https://queenmq.com/writing-applications/) go on with locks, stream windows and request/reply
over in-memory queues, in every language.

---

## Examples

Whole programs, in every language, are under [examples/tutorials](examples/tutorials):
[JavaScript](examples/tutorials/js), [Python](examples/tutorials/py), [Go](examples/tutorials/go),
[Rust](examples/tutorials/rust), [PHP](examples/tutorials/php), [C++](examples/tutorials/cpp) and
[plain HTTP](examples/tutorials/http). The snippets in this README and in the docs are cut from
them, and the tests run them.

---

## Benchmarks

Measured in December 2026 on pre-release builds of 3.0, on three 24-vCPU GCP nodes with local NVMe.
Writes aren't confirmed until two nodes fsync them to disk. Kafka ran on equal machines.

- [**3M msg/s**](https://queenmq.com/benchmarks/queen-vs-kafka/#3000000-msgs-of-256-byte-messages) in and out of one queue, at 16-29 ms p99 from 100 to 10M partitions. Kafka is faster up to 1,000 partitions (8-12 ms) and couldn't hold this rate at 25,000.
- [**1M msg/s**](https://queenmq.com/benchmarks/queen-vs-kafka/#1000000-msgs-of-1-kb-messages) with 1 KB messages (about 1 GB/s), 18-23 ms p99 from 100 to 10M partitions.
- [**4.5M msg/s**](https://queenmq.com/benchmarks/queen-vs-kafka/#the-ceiling-at-1000-partitions) at most on a single queue of 1,000 partitions, and 5M with deduplication off. Kafka goes to 8M.
- **100 GB of backlog drained in 32 seconds** (3.4 GB/s sustained).
- [**28 s**](https://queenmq.com/manage/recovery/) for a node offline for five minutes to rejoin a cluster storing 521 GB per node: it streams only the 1.1 GB delta it missed, and restarts read hash sidecars instead of scanning full logs (20 s vs. 171-201 s before).
- [**28,800 transactions/s**](https://queenmq.com/benchmarks/transactions/) of 10 messages, with a 5 ms p99 to commit. Kafka held 3,600.

With [sub-clusters](https://queenmq.com/benchmarks/sub-clusters/), on 32-vCPU GCP nodes with network
disks and 256-byte messages:

- **48.9M msg/s** on average for 70 minutes, over 200 million partitions, on 60 nodes (20 sub-clusters).
- **1 billion partitions** at 20M msg/s for an hour, on the same 60 nodes.
- **18M msg/s** for ten minutes on 18 nodes, six times one sub-cluster, at 27-37 ms p99 for a push. One alone has 26 ms.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/bench-queen-e2e-dark.svg">
  <img src="assets/bench-queen-e2e-light.svg" alt="QueenMQ 3.0 end to end p99 as one queue grows from 10 to 10 million partitions on three GCP nodes with local NVMe. At 3M msg/s of 256-byte messages: 88 ms with 10 partitions, then 16 to 29 ms. At 1M msg/s of 1 KB messages: 40 ms with 10, then 18 to 23 ms" width="820">
</picture>

<sub>A pre-release build of 3.0 on three GCP c4-standard-24-lssd nodes, 2026-12-28: end to end p99, the slowest load
process, the median of the 10-second windows in seconds 30-60 of 70. With ten partitions each one takes 300,000 messages
a second, and the duplicate check gets slow: 29 ms with deduplication off.</sub>

Full details: [queenmq.com/benchmarks](https://queenmq.com/benchmarks/)

---

## Proven

- Running in production at [Smartness](https://www.smartness.com/en).
- [1,206 Jepsen tests](https://queenmq.com/benchmarks/jepsen/) (our own suite built with the Jepsen library) passed for 3.0, 531 of them on clusters with several leaders: no acknowledged message lost, no overlapping leases, no transaction applied in one sub-cluster and not in the other.
- Written in Rust, open source under Apache-2.0.

---

## Documentation

- [The little book of QueenMQ](https://queenmq.com/book/): the whole story in one free PDF, from what QueenMQ is to the bytes on disk.
- [The model](https://queenmq.com/introduction/model/): partitions, leases, transactions and a plain HTTP interface; [guarantees](https://queenmq.com/introduction/guarantees/).
- [Writing applications](https://queenmq.com/writing-applications/): queues, push, pop, acks, retries, transactions, KV, locks, timers, ephemeral queues and streams, every example in six languages.
- [Patterns](https://queenmq.com/patterns/): work queue, pub/sub, request/reply, workflows, windowed aggregation, rate limiting, delayed messages and more.
- [Integrations](https://queenmq.com/integrations/): Kafka clients, S3, PostgreSQL, Laravel PHP and the [Laravel Rust queue driver](clients/client-rust/laravel/README.md).
- [Manage clusters](https://queenmq.com/manage/): [Docker](https://queenmq.com/manage/docker/), [Kubernetes](https://queenmq.com/manage/kubernetes/), [upgrades and monitoring](https://queenmq.com/manage/upgrades-monitoring/), [recovery](https://queenmq.com/manage/recovery/), [scaling out](https://queenmq.com/manage/sub-clusters/), [tenants](https://queenmq.com/manage/tenants/).
- [Architecture](https://queenmq.com/architecture/): one leader for each log, the write path, Raft, sub-clusters, storage down to the bytes.
- [Compared to Kafka, RabbitMQ, SQS, NATS, Redis and Temporal](https://queenmq.com/introduction/compare/).

---

## Contributing

Read [CONTRIBUTING.md](CONTRIBUTING.md): how to build the broker and the clients, run the tests and
the tutorial programs, and the rules a change follows. For a bug, a question or a feature, open an
issue with one of the [issue templates](https://github.com/queen-mq/queen/issues/new/choose); for a
code change, open an issue first. Report a vulnerability privately, as [SECURITY.md](SECURITY.md)
says.

The maintainers are in [MAINTAINERS.md](MAINTAINERS.md), and [GOVERNANCE.md](GOVERNANCE.md) says how
decisions are made. Everyone who takes part follows the [Code of Conduct](CODE_OF_CONDUCT.md).
Running QueenMQ in production? Add your organization to [ADOPTERS.md](ADOPTERS.md).

Apache-2.0, see [LICENSE.md](LICENSE.md).

---

<div align="center">

**Nothing happens halfway.**

QueenMQ is built at<br><br>
<a href="https://www.smartness.com/en"><picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/readme/smartness-on-dark.svg">
  <img src="assets/readme/smartness.svg" alt="Smartness" height="28">
</picture></a>

</div>
