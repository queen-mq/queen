# QueenMQ 3.0 (c62fbed09) against Kafka 4.3.1: October's experiments again, 2026-12-28

**In short**

- **Up to 10,000 partitions Kafka is faster and cheaper**: 6 / 8 ms against 7 / 17 ms at 1,000 partitions, and it carried 10M msg/s
  there against 5M. At 10,000 the two are equal in time, and Kafka uses twice the cores (52 against 25).
- **From 25,000 partitions Kafka does not hold 3M msg/s**; at 50,000 it falls to 0.11M. QueenMQ is the same at 10 million as at 1,000.
- **Transactions**: QueenMQ held 288,000 msg/s with a commit of 3 / 5 ms, Kafka 36,000.
- **Against October** both are about where they were. QueenMQ with deduplication off, p99 at 3M: 1,000 partitions 16.5 both times; the
  largest differences are 29 against 24 at 10 partitions and 18 against 15 at 100,000, each point run once. New is deduplication on:
  about the same times from 1,000 partitions on, and at most 4.5M instead of 5M msg/s.
- **One bad point: 10 partitions with deduplication on**, 32 / 88 ms and climbing (last 10 s: 241). The duplicate check looks into
  every id filter of a partition, one per ~1M ids: 27 filters after 70 s at 300,000 msg/s a partition. With deduplication off: 11 / 29.

Numbers are p50 / p99 in ms from push to consume, unless a column says something else. **QueenMQ is a pre-release build of 3.0
(c62fbed09), not 3.0.0 itself.** The release candidate rc.2 was measured at the same load on [2026-12-31](../2026-12-31-ab-rc2/README.md).
The pages that read these files: [QueenMQ vs Kafka](https://queenmq.com/benchmarks/queen-vs-kafka/),
[partition count](https://queenmq.com/benchmarks/partitions/), [transactions](https://queenmq.com/benchmarks/transactions/) and
[Kafka clients](https://queenmq.com/benchmarks/kafka-clients/).

## How it was measured

Two equal sets of machines at the same time, one per system: 3 brokers `c4-standard-24-lssd` (24 vCPU, 4 local NVMe in RAID 0, XFS) and
3 loaders `c4-highcpu-16`, as in October. A new cluster, a trimmed disk and an empty page cache for every point; 70 s of load. A number
is the median of the 10 s windows between second 30 and 60, of the slowest of 9 loader processes; "worst 10 s" is shown when it is over
three times that. QueenMQ: 3 copies, fsync before the answer. Kafka: 3 copies, `acks=all`, no fsync (its own default). "Not held": the
loaders could not send everything in time.

Are the two sets equal? Kafka on QueenMQ's machines: 7.9 ms p99 at 1,000 partitions (8.2 on its own), 20.6 at 10,000 (21.6).

### 3M msg/s of 256 bytes

| Partitions | QueenMQ, dedup off | cores | October | QueenMQ, dedup on | Kafka today | cores | October |
|---|---|---|---|---|---|---|---|
| 10 | 10.9 / 29.1 | 21 | 10.3 / 24.2 | 32.4 / 87.6 | 6.8 / 11.7 (worst 10 s: 281) | 12 | 6.4 / 10.7 (worst 10 s: 45.3) |
| 100 | 9.0 / 19.8 | 28 | 7.5 / 17.3 | 10.2 / 28.5 | 6.2 / 7.6 (worst 10 s: 58.6) | 15 | 6.0 / 7.5 |
| 1,000 | 7.2 / 16.5 | 25 | 6.9 / 16.5 | 7.5 / 17.3 | 6.1 / 8.2 | 20 | 6.0 / 8.1 |
| 10,000 | 7.6 / 17.5 | 25 | 7.2 / 20.4 | 7.8 / 22.9 | 8.3 / 21.6 (worst 10 s: 92.7) | 52 | 8.4 / 20.9 (worst 10 s: 78.3) |
| 25,000 | not run | - | not run | not run | **not held**, 56.1 / 89.6 | 55 | **not held**, 57.6 / 105 |
| 50,000 | 7.8 / 19.1 | 25 | 7.7 / 19.8 | 7.8 / 20.1 | **fails**, 0.16M pushed | 53 | **fails**, 0.60M |
| 100,000 | 7.5 / 17.8 | 25 | 7.1 / 14.8 | 7.4 / 16.3 | **fails**, 0.17M pushed | 59 | **fails**, 0.17M |
| 1 million | 7.5 / 17.3 | 26 | 7.5 / 20.4 | 7.7 / 17.8 | not run | - | not run |
| 10 million | 7.8 / 24.7 | 26 | 8.9 / 24.7 | 8.9 / 20.1 | not run | - | not run |

### 1M msg/s of 1 KB

| Partitions | QueenMQ, dedup off | cores | October | QueenMQ, dedup on | Kafka today | cores | October |
|---|---|---|---|---|---|---|---|
| 10 | 9.5 / 21.9 | 15 | 9.7 / 20.4 | 9.8 / 39.7 | 7.8 / 9.5 | 7 | 7.9 / 9.4 |
| 100 | 6.6 / 15.4 | 19 | 6.7 / 19.1 | 7.0 / 22.9 | 7.3 / 9.2 | 8 | 7.4 / 9.4 |
| 1,000 | 7.1 / 18.8 | 17 | 7.1 / 16.2 | 6.8 / 19.8 | 7.3 / 9.4 | 10 | 7.4 / 9.4 |
| 10,000 | 7.3 / 19.8 | 17 | 7.0 / 16.5 | 6.9 / 22.1 | 8.6 / 212 | 28 | not run |
| 25,000 | not run | - | not run | not run | **not held**, 14.0 / 45.3 | 53 | **not held**, 15.3 / 44.8 |
| 50,000 | not run | - | not run | not run | **fails**, 0.18M | 60 | not run |
| 100,000 | 7.4 / 18.6 | 17 | 6.9 / 20.4 | 7.0 / 17.8 | **fails**, 0.16M pushed | 57 | **fails**, 0.02M |
| 1 million | 7.3 / 17.8 | 17 | 7.4 / 17.3 | 7.1 / 18.8 | not run | - | not run |
| 10 million | 7.2 / 23.2 | 17 | 7.1 / 22.1 | 7.0 / 22.9 | not run | - | not run |

### Highest rate, 1,000 partitions

| Offered | QueenMQ, dedup off | October | QueenMQ, dedup on | Kafka today | October |
|---|---|---|---|---|---|
| 3.0M | 7.2 / 16.5 | 6.9 / 16.5 | 7.5 / 17.3 | 6.1 / 8.2 | 6.0 / 8.1 |
| 3.5M | 10.0 / 20.6 | 10.0 / 27.8 | 9.2 / 23.2 | not run | not run |
| 4.0M | 14.1 / 34.6 | 16.1 / 52.0 | 13.8 / 31.1 | 5.7 / 8.2 | 5.7 / 8.3 |
| 4.5M | 23.4 / 59.1 | 26.2 / 62.2 | 24.4 / 48.4 | not run | not run |
| 5.0M | 37.6 / 78.3 | 39.7 / 86.5 | **fails**, 4.56M | 5.8 / 8.8 | 5.5 / 8.8 |
| 5.5M | **fails**, 4.90M | **fails**, 5.03M | not run | not run | not run |
| 6.0M | not run | not run | not run | 5.5 / 9.9 | 5.6 / 10.8 |
| 7.0M | not run | not run | not run | 5.5 / 9.8 | 5.9 / 10.3 |
| 8.0M | not run | not run | not run | 5.7 / 11.1 (worst 10 s: 81.4) | 5.8 / 12.5 (worst 10 s: 293) |
| 10.0M | not run | not run | not run | 7.3 / 16.8 (worst 10 s: 255) | 9.4 / 375 |

### Kafka's other settings, 3M msg/s

| Partitions | fsync on every write | again | October | queue mode (share groups) | October |
|---|---|---|---|---|---|
| 100 | 7.4 / 14.4 | not run | 7.5 / 11.7 | 6.3 / 9.2 | 6.3 / 9.3 |
| 1,000 | 16.3 / 73.2 | 11.1 / 91.6 | 7.6 / 198 | 6.4 / 21.4 | 6.4 / 22.7 |
| 10,000 | 338 / 758 | 444 / 1,073 | **not held**, 94.7 / 281 | 74.2 / 153 | 78.3 / 163 |

| Partitions | XFS | ext4 lazytime | October | ext4, 1 GB of dirty pages | October | ext4 | October |
|---|---|---|---|---|---|---|---|
| 10 | 6.8 / 11.7 (worst 10 s: 281) | 6.6 / 117 | not run | 6.8 / 489 | 6.5 / 506 | 6.9 / 586 | 7.2 / 938 |
| 100 | 6.2 / 7.6 (worst 10 s: 58.6) | 6.1 / 17.3 (worst 10 s: 64.3) | 6.1 / 12.6 | 6.2 / 67.1 | 6.0 / 50.4 | 6.0 / 30.8 | 6.2 / 95.7 |
| 1,000 | 6.1 / 8.2 | 6.1 / 14.0 (worst 10 s: 46.3) | 6.2 / 15.2 | 6.0 / 71.2 | 6.3 / 87.6 | 6.2 / 76.3 | 6.1 / 43.3 (worst 10 s: 148) |
| 10,000 | 8.3 / 21.6 (worst 10 s: 92.7) | 8.4 / 28.0 | 8.6 / 33.5 | 8.5 / 61.2 | 9.0 / 61.2 | 8.6 / 125 | 8.9 / 45.8 (worst 10 s: 138) |

### Ordinary clients

| Point | QueenMQ's own clients | cores | Kafka clients through QueenMQ | cores | Kafka | cores |
|---|---|---|---|---|---|---|
| 300k, 200 partitions | 2.7 / 3.9 | 8 | 7.3 / 8.8 | 11 | 6.7 / 8.1 | 2 |
| 600k, 200 partitions | 2.9 / 4.4 | 12 | 7.3 / 9.3 | 14 | 6.6 / 8.1 | 4 |
| 1,000k, 200 partitions | 3.3 / 5.4 | 15 | 7.3 / 10.0 | 17 | 6.4 / 8.0 | 7 |
| 1,500k, 200 partitions | 4.1 / 6.6 | 18 | 8.6 / 15.6 | 19 | 6.3 / 7.8 | 10 |
| 2,000k, 200 partitions | 4.8 / 7.9 | 21 | 85.5 / 155 | 18 | 6.2 / 7.6 | 12 |
| 1,000k, 10,000 partitions | 3.2 / 5.0 | 16 | 59.6 / 144 | 15 | 7.7 / 17.0 | 28 |
| 1,000k, 50,000 partitions | 3.2 / 4.9 | 16 | refused: at most 10,000 partitions | - | **fails**, 0.13M | 46 |
| 1,000k, 100,000 partitions | 3.2 / 5.0 | 16 | refused: at most 10,000 partitions | - | **fails**, 0.17M | 64 |

### Transactions

| Partitions, messages per transaction, offered msg/s | QueenMQ commit | end to end | cores | Kafka commit | end to end | cores |
|---|---|---|---|---|---|---|
| 200, 10, 9,000 | 1 / 1 | 4 / 5 | 5 | 3 / 11 | 10 / 19 | 4 |
| 200, 10, 18,000 | 1 / 1 | 4 / 5 | 8 | 3 / 23 | 10 / 32 | 8 |
| 200, 10, 36,000 | 1 / 1 | 4 / 6 | 12 | 3 / 45 | 10 / 196 | 15 |
| 200, 10, 72,000 | 1 / 2 | 5 / 7 | 17 | **behind: 58.4k** | - | 22 |
| 200, 10, 144,000 | 1 / 2 | 5 / 8 | 23 | not run | - | - |
| 200, 10, 288,000 | 3 / 5 | 10 / 17 | 29 | not run | - | - |
| 200, 10, 576,000 | **behind: 260.7k** | - | 31 | not run | - | - |
| 900, 10, 288,000 | 3 / 5 | 10 / 16 | 29 | not run | - | - |
| 900, 10, 576,000 | **behind: 372.0k** | - | 36 | not run | - | - |
| 200, 1, 9,000 | 1 / 1 | 13 / 22 | 16 | **behind: 6.5k** | - | 21 |
| 200, 100, 9,000 | 3 / 5 | 1991 / 4358 | 2 | 4 / 24 | 922 / 2023 | 1 |
| 10,000, 10, 9,000 | 1 / 1 | 4 / 8 | 5 | **behind: 5.8k** | - | 30 |
| 100,000, 10, 9,000 | 1 / 1 | 4 / 5 | 5 | not run | - | - |

## Read with care

- **October's pages on transactions and ordinary clients were measured on other machines.** Compare the systems within today's tables,
  not today with those pages. The other tables ran on the same machine types.
- Kafka's first pass of the transactions had batches of 100 messages, not 10 as in every published point: repeated with 10, the first
  pass is kept in `runs/k/kafka-pulsar/runs/txn/kafka-b100`. The same for QueenMQ, cut early (`queen-b100-cut`).
- Three Kafka points were unsteady and ran twice; the table shows the first run. 1 KB at 10,000 partitions: 8.6 / 212, then
  8.5 / 19.1. 10M msg/s: 7.3 / 16.8, then 8.0 / 243. fsync: both are in the table.
- QueenMQ's door for Kafka clients refuses topics of more than 10,000 partitions, a fixed limit since 2026-10-30 (3e6b92631); October's
  page has points at 50,000 and 100,000.
- 100 messages per transaction at 9,000 msg/s waits for the batch to fill: that is the 1 to 4 s end to end, on both.
- Not run again: Pulsar and Redpanda.

## Files

- `results/results.jsonl`: one row per point. `e50` and `e99` are the median of the three windows, `e99_worst` the worst of them,
  `pushed` and `consumed` messages a second, `shed` the messages the load program could not send in time, `cores` of each broker.
- `results/txn-queen.csv`, `results/txn-kafka.csv`: the transactions, with the verifier's answer for each.
- `ctl/`: the scripts that ran every point. They call the harness of `../2026-10-12-three-node-new-forms/scripts` and of
  `../2026-09-30-kafka-pulsar`. `ctl/row.py` makes a row from a run.
- `readme_svg.py`: draws the chart of the README from `results.jsonl`.

The load program's raw files are 370 MB and are not in the repository.
