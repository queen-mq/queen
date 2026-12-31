# Jepsen for 3.0.0-rc.1, 2026-12-30 and 31

Branch `namespaces`. **1,206 tests, all valid at their first run**: 1,110 tests, then 96 of them
again on a later commit.

Sixteen test clusters, each a control machine and six nodes on Google Cloud, 112 machines: `n1` to
`n3` or `n5` for the tests with three or five nodes, all six for the tests with two sub-clusters of
three and for the standby failovers.

## The builds

| Tests | Build |
|-------|-------|
| 1,110, the campaign | the broker and the harness (`test/jepsen`) of `98069e5f9` |
| 96, again | the same of `61c612f85`, whose one change to the broker is `387afc7aa`: a namespace placed in a home that has moved keeps the home's feed numbers |

After `61c612f85` the server changed in one thing before the release: the delete of an ephemeral
queue whose name has a slash (`0130335a8`), with its tests.

## The lists

`matrix/nodes-<n>.txt`: the shares of the sixteen clusters one after the other. The 1,110 are:

- the **1,006** of `../2026-12-28-jepsen-30`, arguments unchanged. Its 9 upgrade tests start on the
  released 2.12.3 now, and restart node by node on the build above (`upgrade-log` four nodes of its
  five, the others all of them);
- **96** with `--nemesis switch`: a plain cluster becomes sub-cluster 0, one node after the other,
  while the clients work;
- **8**: two more runs of each of the four tests that had not been valid in the campaigns before.

577 run on one group of nodes, the cluster of 2.x. 245 run on two sub-clusters of three nodes
(`--sub-clusters 3,3`), and in 233 of them namespaces move while the clients work; in 56 the tenant's
home moves too. 190 run on one set of nodes with two more raft groups (`--namespace-groups 2`), and 98
turn a cluster into sub-cluster 0.

`matrix/again-nodes-<n>.txt`, the 96: every test that moves a tenant's home (56), 11 more with moves
and Kafka clients, 22 with a move stopped at one of its steps, and 7 with placed namespaces. 89 of
them run on two sub-clusters, 87 with moves.

By workload, as the harness names them, for the 1,110: log 109, pipeline 101, queue 95, txnmix 58,
failover 58, kafka 53, txnelle 52, register 43, dedup 40, locks 38, bank 37, streams 35, elle 32,
duppush 32, timers 31, semaphore 26, claim 25, ephemeral 23, dlq 20, counter 20, retention 20, feed 18,
kvttl 13, lists 13, reading 13, filtered 13, seek 12, dlqops 12, s3sink 11, link 10, tenants 10,
queueopts 9, feedstream 8, pgsink 6, pgsource 6, lifecycle 4, scoped 4.

By fault (a test can have two): kill 349, move 179, partition 161, switch 98, pause 94, none 66,
restart 65, move-step 54, clock 47, leader-deaf 42, membership 39, group-quorum 30, packet 26,
group-leader 15, bridge 14, upgrade 9, pause-kill 7, part-kill 7, corrupt 6, all 5, runner 5,
disk-full 3, snap-kill 1. 140 tests run on lazyfs, with power loss.

## Timeline

| When (UTC) | What |
|---|---|
| 12-30 22:30 to 12-31 05:45 | the 1,110: 43.6 million calls, 32.2 million of them answered "ok" |
| 12-31 05:23 to 06:32 | the 96: 3.0 million calls, 2.4 million answered "ok" |

No node log has a panic or a fatal error outside the tests that damage files on purpose.

## Files

- `verdicts.tsv`: every test with its start, end, cluster, verdict and arguments. `repeats.tsv`: the
  same for the 96.
- `matrix/`: the lists as they ran.
- `results.tar.xz`: each test's `results.edn` as Jepsen left it, in `results/`, and those of the 96 in
  `results-repeat/`. The nodes' private addresses are replaced with `<node>`.
