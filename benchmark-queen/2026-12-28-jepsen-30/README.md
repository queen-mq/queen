# Jepsen for 3.0, 2026-12-28 and 29

Branch `namespaces`. **1,006 tests, 1,004 valid at their first run.** One of the other two found a
bug in the broker, the other a mistake in the test program. Both are fixed, and 36 tests on the
fixed code, these two and their neighbours, are all valid.

Twelve test clusters, each a control machine (8 vCPU, 64 GB, checker heap 48 GB) and six nodes
(2 vCPU, 8 GB each) on Google Cloud: `n1` to `n5` for the five-node tests, all six for the tests
with two sub-clusters of three and for the standby failovers. The list was cut into twelve shares.

## The builds

| Tests | Build | md5 of the broker |
|-------|-------|-----|
| 1,006, the campaign | the broker and the harness (`test/jepsen`) of `20836b19c`, 3.0.0-smartness-alpha-5, built on the first cluster and copied to the others | `a0e9212a9f0753629e64ba5a3b81b165` |
| 36, the repeats | the same with the two fixes, which became `9fe8f1099` (the broker) and `4e7d471cb` (the pipeline test) | `7dd2e4a66b27660e0dd0a654787ff480` |

Between `20836b19c` and 3.0.0-smartness.1 (`54935ff89`) the server changed only in that fix, with
its test, and in its version lines.

**The nine tests with `--nemesis upgrade` upgraded nothing.** They were meant to start on the released
2.12.3 and restart node by node on the build above. `upgrade-test?` (`test/jepsen/src/jepsen/queen/db.clj`)
looks for the fault under `:nemesis`, where a test map holds the nemesis itself, so it is always
false: every node started on the new build, and each `results.edn` says `:upgrades {}`. They are valid
tests of that build, six of them standby failovers, and no test of an upgrade. Found on 2026-12-29.

## The list

`matrix/nodes-5.txt` (707 tests) and `matrix/nodes-6.txt` (299): the shares of the twelve clusters
one after the other, each run top to bottom, `nodes-6` first.

Three shapes of cluster:

- **577 tests on one group of nodes**, the cluster of 2.x: 577 valid.
- **241 tests on two sub-clusters of three nodes** (`--sub-clusters 3,3`). In 229 of them namespaces
  move from one sub-cluster to the other while the clients work, one move at a time, some of them
  called off or undone; in 56 the tenant's home moves too, and in 54 a node of the move is killed
  or paused when the move reaches a step picked at random. 12 arm crash points inside the move.
- **188 tests on one set of nodes with two more raft groups** (`--namespace-groups 2`), where a
  call over two namespaces is a call over two groups.

By workload, as the harness names them: log 99, pipeline 91, queue 87, failover 58, txnelle 52,
txnmix 50, kafka 45, bank 37, register 35, dedup 32, duppush 32, locks 30, streams 27, claim 25,
semaphore 24, elle 24, timers 23, dlq 20, counter 20, retention 20, feed 18, kvttl 13, lists 13,
ephemeral 13, reading 13, filtered 13, seek 12, dlqops 12, s3sink 11, tenants 10, link 10,
queueopts 9, feedstream 8, pgsource 6, pgsink 6, scoped 4, lifecycle 4.

By fault (a test can have two): kill 307, move 175, partition 135, pause 82, none 66, restart 65,
move-step 54, clock 47, leader-deaf 42, membership 39, group-quorum 30, packet 26, group-leader 15,
bridge 14, upgrade 9 (which upgraded nothing), pause-kill 7, part-kill 7, corrupt 6, all 5, runner 5, disk-full 3,
snap-kill 1. 112 tests run on lazyfs, with power loss.

## Not valid at their first run, and what became of them

| Test | What the checker found | Now |
|------|------------------------|-----|
| `mv-eph-kill` | one ephemeral push, answered 201 once, was in its partition twice: 1 of 27,440. A node that passes a push on to another sub-cluster sent it to the next node there after any error, also when the first one had passed it on already and was killed before it answered | the broker fix `9fe8f1099`: the push goes to the next node only when the one before was not reached, else the client gets a 503. 8 of 8 valid |
| `ns-pipe-lz-kill` | 1,236 acknowledged inputs without an output. They were waiting, not lost: the last kill had interrupted steps over two namespaces, which let go of their partitions 22.5 s after the last restart, and the test had stopped asking after 15 s | the test waits 45 s before its last reads when a cluster has several groups (`4e7d471cb`). 6 of 6 valid |

## Timeline

| When (UTC) | What |
|---|---|
| 12-28 22:36 | the twelve clusters are set up; the first builds the broker |
| 12-28 22:55 | the campaign starts, after one short valid test on each cluster |
| 12-29 07:22 to 07:33 | the twelve shares end: 102 hours of tests, 5.9 minutes a test at the median |
| 12-29 08:26 to 10:34 | the 36 repeats, on two of the clusters |

## Files

- `verdicts.tsv`: every test with its start, end, cluster, verdict and arguments. `repeats.tsv`: the
  same for the 36 repeats.
- `matrix/`: the lists as they ran.
- `results.tar.xz`: each test's `results.edn` as Jepsen left it, in `results/`, and those of the
  repeats in `results-repeat/`. The nodes' private addresses are replaced with `<node>`.
