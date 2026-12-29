# Scaling out with sub-clusters, 2026-12-20 to 28

What one QueenMQ cluster carries when leaders are added: from 3 brokers to 60. The page that reads
these files is [Scaling out](https://queenmq.com/benchmarks/sub-clusters/).

**Every run here is on a pre-release build of 3.0.** No number of this folder was measured on the
released 3.0.0.

## The runs

| Files | Date | Sub-clusters, brokers | Load | Time |
|---|---|---|---|---|
| `one-sub-cluster.csv` | 12-22, 12-28 | 1, 3 | 2,000,000 and 3,000,000 msg/s | 3 to 55 min |
| `eighteen-million-*` | 12-22 | 6, 18 | 3,000,000 msg/s each, 1,000 partitions each | 10 min |
| `forty-five-million-*` | 12-22 | 15, 45 | 3,000,000 msg/s each, 1,000 partitions each | 10 min |
| `fifty-million-*` | 12-28 | 20, 60 | 2,500,000 msg/s each, 10,000,000 partitions each | 70 min |
| `one-billion-partitions-*` | 12-28 | 20, 60 | 1,000,000 msg/s each, 50,000,000 partitions each | 61 min |
| `crossing-transactions.csv` | 12-20 | 2, 6 | 3,000 transactions/s of 10 messages beside 270,000 msg/s of plain pushes | 60 s, twice |

- `*-sub-clusters.csv`: one row per sub-cluster, the whole run. `messages_not_sent` are messages the
  load program dropped because its sub-cluster didn't keep up. Latencies are in milliseconds.
- `*-minutes.csv`: messages a second offered and pushed, summed over the sub-clusters, minute by
  minute. The first and the last minute are not whole.
- `summary.py` makes both from the load program's result files (one JSON per process, 16 processes
  per sub-cluster). A latency above 67 seconds is outside its histogram and reads 134217.7.

The load program's raw files are about 200 MB and are not in the repository.

## The machines

Google Cloud, one zone.

- **Brokers of 12-22 and 12-28:** `n4-standard-32` (32 vCPU, 128 GB) with a Hyperdisk Balanced data
  disk of 600 GB (750 GB for the first three of 12-22), 40,000 IOPS and 1,200 MB/s.
- **Load machines:** `n4-highcpu-80`, two sub-clusters each.
- **Brokers of 12-20:** six `e2-standard-8` (8 vCPU), one load machine `c4-highcpu-24`.

## The load

`qload`, open loop: it sends on schedule whether or not the broker answers. Messages of 256 bytes
(289 on average with the JSON around them), 100 a push into one partition, in the binary form with zstd.
One queue and one namespace per sub-cluster. 272 consumers of one queue read up to 1,000 messages from
10 partitions a pop and ack everything.
Three copies, and every answer after an fsync on two nodes.

## The settings

| | 12-22 | 12-28 |
|---|---|---|
| Build | `6127b799c` | 3.0.0-smartness-alpha-4 (`6a7978994`) with fixes to the dashboard's counts that were committed later |
| `QUEEN_MEMORY_LIMIT_BYTES` | 80 GiB | 112 GiB |
| `QUEEN_MEMGUARD_SOFT_PCT`, `_HARD_PCT` | 70, 80 (default) | 85, 90 (the runs on one sub-cluster: see the file) |
| `QUEEN_RAFT_LOG_CACHE_MB` | 512 (default) | 16384 on 20 sub-clusters, 512 on one |
| `dedupWindowSeconds` | 3600 | 900 |
| `completedRetentionSeconds` | not set | 900 |
| Messages deleted during the run | none: no message was old enough | from minute 15 on |

The runs of 12-20 used that day's branch with openraft 0.10.2, the change committed as `7191354e3`.

At one billion partitions two reads of the dashboard were switched off, because on that build each
of them listed every partition on every leader.

## What did not hold

- **51,000,000 msg/s on 17 sub-clusters** (12-22): held for one minute. In the ten-minute run two of
  the 17 fell behind, and it was stopped after 8 minutes.
- **45,000,000 msg/s on 15** (12-22): sub-cluster 14 fell behind after 7 minutes and didn't recover.
  Sub-cluster 0 had a push p99 of 1.2 s for 4 minutes and recovered.
- **50,000,000 msg/s on 20** (12-28): held for 13 minutes. Then the first large deletion of old messages
  began, and every leader took twice as long to plan. Sub-cluster 15 stopped for 2 minutes and recovered.
  Sub-clusters 5, 16 and 2 didn't, and their load was started again by hand at 2,000,000 msg/s each,
  at minute 20 (5 and 16) and minute 47 (2).
- **One billion partitions at more than 1,000,000 msg/s for each sub-cluster** (12-28, a trial of 30 minutes with
  different rates at once): at 2,000,000 and 2,500,000 all ten sub-clusters stopped keeping up, at
  1,500,000 three of five, at 1,000,000 one of five.
- **Sub-cluster 0 in the one-billion run:** 18 slow minutes, all through one follower. Push p99 up to
  12 s, 0.4% of its messages not sent. The cause was not found.
- **One sub-cluster at 3,000,000 msg/s for an hour** (12-28, 10,000,000 partitions): broke after 13 minutes
  with default memory levels, when the leader passed 65% of its limit, and after 23 minutes with the
  levels at 85 and 90, when a follower fell a second behind and never caught up.
