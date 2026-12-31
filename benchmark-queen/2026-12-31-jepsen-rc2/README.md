# Jepsen for the two fixes of 3.0.0-rc.2, 2026-12-31

Branch `namespaces`, `2e0b80fde`: the broker of 3.0.0-rc.2, and the harness with the two new workloads. **90 tests, all valid at
their first run.**

Eight test clusters, each a control machine and six nodes on Google Cloud, 56 machines.

## Why these tests

3.0.0-rc.2 is the code of rc.1, which passed 1,206 tests (`../2026-12-30-jepsen-full`), with two fixes for lost messages. None of
the 1,206 had seen the two faults: no test had both a completed retention and a reader of old messages, and the ephemeral test
declares its queue before the first push.

| Tests | What |
|---|---|
| 18, new | W35 `history`: reading queues, filtered groups and links that read a queue with `completedRetentionSeconds` from its beginning. Nine kinds of fault, each with the default settings and with small files, early seals and rows that live two seconds |
| 6, new | W36 `ephdeclare`: every six seconds an ephemeral queue is declared in another sub-cluster's namespace, and all nodes push to it at once. Three sub-clusters |
| 66, again | the tests of `../2026-12-30-jepsen-full` that run the changed code, arguments unchanged: retention 20, filtered groups 13, reading queues 13, links 10, ephemeral queues on two sub-clusters 10 |

## The new tests on rc.1

In containers on one machine, runs of 60 to 110 seconds:

| Test | rc.1 | rc.2 |
|---|---|---|
| W35, no fault | 276 of 861 old messages lost | none of 837 lost |
| W35, kills | 162 old messages and 153 linked ones lost | none lost |
| W36, no fault | 21 acknowledged pushes lost, in 4 of 10 queues | none of 3,837 lost |
| W36, pauses | 26 acknowledged pushes lost, in 5 of 12 queues | none lost |

## What the new tests judged on the clusters

- W35: 13,188 messages a reader had to get after they were older than the retention, 338 or more in every test, and 22,229 links
  made for such messages. None was lost.
- W36: 62,255 acknowledged pushes to 167 queues, none lost. A queue is judged when no fault is near its first 12 seconds: ephemeral
  messages live in memory, and a node that dies takes its share with it. Outside those 167 queues 29 pushes were lost, 28 of them
  under kills and 1 under pauses.

## The run

18:29 to 19:47 UTC: 4.5 million calls, 3.8 million of them answered "ok". No node log has a panic or a fatal error.

- `verdicts.tsv`: every test with its start, end, cluster, verdict and arguments.
- `matrix/nodes-<n>.txt`: the lists as they ran, the shares of the eight clusters one after the other.
- `results.tar.xz`: each test's `results.edn` as Jepsen left it.
