# Queen Layer-3 Chaos & Porcupine Linearizability Suite

Real-binary black-box linearizability and multi-group 2PC chaos harness for
Queen (`namespaces` / multi-group Raft + Phase 5 partial store cache).

Unlike `test/raft/checker/` (which stays stdlib-only for lightweight VM rsync),
this standalone Go module (`GOWORK=off`) embeds
[`github.com/anishathalye/porcupine`](https://github.com/anishathalye/porcupine)
and the local Go SDK (`clients/client-go/v2`) to check real concurrent HTTP
histories under live node crashes, pauses, leader handoffs, and optional Linux
network partitions.

## What it launches

A **4-node, 2-group** real `queen` cluster on localhost:

- **Group 0** (`default`, `core` KV, `queen-locks`): voters `1, 2, 3`
- **Group 1** (`billing` queues, KV, `queen-locks.billing`): voters `2, 3, 4`
- `QUEEN_RAFT_GROUP_PORTS=0` (single multiplexed Raft port per node)
- `QUEEN_STORE_CACHE=1` with a small default budget (`1 MiB`) so Phase 5
  eviction, LMDB cold misses, and restart recovery run under chaos.

Nodes `2` and `3` belong to **both** groups, so killing or pausing either one
exercises concurrent failover across both Raft groups while preserving a 2-of-3
quorum in each.

## Workloads

| Workload | Scope | Oracle |
| --- | --- | --- |
| `kv-cas` | Concurrent `get` / `putIfAbsent` / `cas` across `core` (Group 0) and `billing` (Group 1) | Porcupine linearizability (partitioned by `ns/key`) + timeout reconciliation |
| `locks` | Concurrent `acquire` / `renew` / `release` / `get` on `default` (Go SDK) and `billing` (HTTP `namespace: "billing"`) | Porcupine mutual-exclusion & strictly-monotonic fencing-token linearizability |
| `cross-kv` | 2-group atomic KV transfers (`core` ↔ `billing`) + concurrent single-group readers in short windows | Porcupine multi-key linearizability + exact balance conservation + zero leaked `h/*` holds |
| `cross-ack-push-kv` | High-concurrency 2-group `ack` (Group 1) → `push` (Group 0) + KV ledger (Group 0) across 4 partitions with 2s leases | Polynomial-time checker: 0 redelivered committed acks, 0 lost messages, exact 1:1:1 ack/push/KV match, 0 leaked `p/*`/`h/*`/`a/*` rows |

Every workload runs against **both** client load-balancing modes by default:
- `round-robin` (hits any node, exercising broker-side forwarding & cross-group routing)
- `namespace` (`NamespaceRoutingConfig{Members: true}`, matching the production VM finding)

## Nemesis faults

- `SIGKILL` + restart with the same `QUEEN_RAFT_DIR` (65% biased toward active Group 0 / Group 1 leaders)
- `SIGSTOP` (1.1–2.0s VM/GC freeze) + `SIGCONT` (stale leader wake-up & fencing)
- `SIGTERM` graceful leader handoff + restart
- `-net-faults` (**Linux root only**): private `iptables` chain dropping a target node's Raft port while keeping HTTP reachable (true stale-leader partition) + `tc netem` loopback latency/loss, with guaranteed `defer`/signal cleanup.

## Usage

### 1. Run offline model mutation self-tests (no binary needed, <1s)

Proves each Porcupine model rejects injected bugs (stale reads, split-brain
locks, non-monotonic fencing tokens, torn 2PC reads, broken conservation):

```bash
cd test/raft/porcupine
GOWORK=off go test -v -race ./...
```

### 2. Build `queen` and run the full live chaos suite

```bash
cargo build --manifest-path server/Cargo.toml --bin queen
cd test/raft/porcupine
GOWORK=off go run . -queen-bin ../../../server/target/debug/queen
```

### 3. Common flags

```bash
# Replay an exact chaos schedule from a previous run
GOWORK=off go run . -seed 1797531234567890

# Always emit interactive Porcupine HTML timelines (open in any browser)
GOWORK=off go run . -viz-dir ./viz-out -duration 8s

# Run a single workload with one routing mode and preserve node logs
GOWORK=off go run . -workloads cross-kv -routing namespace -duration 15s -keep-dir

# Linux VM with real iptables Raft-port partitions and tc netem delay/loss
sudo env GOWORK=off go run . -queen-bin ../../../server/target/release/queen -net-faults -duration 30s
```

Whenever Porcupine detects a non-linearizable history, it automatically writes
an interactive HTML timeline (`<workDir>/porcupine-viz/*.html`) and preserves
all 4 node logs so you can inspect the exact overlapping calls and failing
linearization point in a browser.
