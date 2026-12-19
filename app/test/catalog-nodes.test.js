// Every node of a cluster made of sub-clusters, from GET /api/v1/cluster
// (src/console/cluster/catalogNodes.js): each sub-cluster's nodes judged as a
// Raft group of their own, then all of them as one status and one view.

import { test } from 'node:test'
import assert from 'node:assert/strict'

import { membersOf, memberOfNode, subClustersOf, wholeStatus, wholeView } from '../src/console/cluster/catalogNodes.js'
import { nodeCells, storeCells, cellNumbers } from '../src/console/cluster/clusterRows.js'
import { verdictOf } from '../src/console/cluster/clusterViews.js'

const GiB = 1024 ** 3

// One node row as readCluster keeps it (server/src/rsm/catalog/overview.rs).
const node = (sc, id, over = {}) => ({
  name: `sc${sc}-node-${id}`,
  subCluster: sc,
  id,
  state: 'up',
  role: id === 1 ? 'leader' : 'follower',
  term: 2,
  lagEntries: id === 1 ? 0 : 3,
  heartbeatAgeMs: id === 1 ? null : 41,
  applied: 85_428,
  holdsCatalog: sc === 0,
  version: '2.12.3',
  clientAddress: `127.0.0.1:1765${sc * 3 + id}`,
  raftAddress: `127.0.0.1:1775${sc * 3 + id}`,
  uptimeSeconds: 1_200,
  cpu: { cores: 10, usedCores: 0.6 },
  memory: { limitBytes: 24 * GiB, usedBytes: 105 * 1024 ** 2, anonBytes: 105 * 1024 ** 2 },
  disk: { totalBytes: 460 * GiB, usedBytes: 419 * GiB, gate: true, lowPct: 98.5, highPct: 99, writesRefused: false },
  network: { receivedBytesPerSecond: null, sentBytesPerSecond: null },
  log: { bytes: 24 * 1024 ** 2, files: 8 },
  store: { mapBytes: 2 * GiB, usedBytes: 6_710_886, mapUsedPct: 0.31, readers: 1, maxReaders: 126 },
  raft: { sentBytesPerSecond: 270_000, receivedBytesPerSecond: 1_200, snapshotSentBytesPerSecond: 0, snapshotReceivedBytesPerSecond: 0, windowSeconds: 5 },
  work: { commitsPerSecond: 40, commandsPerSecond: 60, transactionsPerSecond: 0, connections: 10, windowSeconds: 5 },
  ...over,
})

const six = () => ({
  nodes: [node(0, 1), node(0, 2), node(0, 3), node(1, 1), node(1, 2), node(1, 3)],
  subClusters: [{ id: 0, state: 'active' }, { id: 1, state: 'active' }],
})

test('a node row reads as a members block, its log, store and traffic included', () => {
  const m = memberOfNode(node(1, 2))
  assert.equal(m.nodeId, 2)
  assert.equal(m.hostname, 'sc1-node-2')
  assert.equal(m.state, 'follower')
  assert.equal(m.reachable, true)
  assert.equal(m.appliedIndex, 85_428)
  assert.equal(m.heartbeatAgeMs, 41)
  assert.deepEqual(m.log, { bytes: 24 * 1024 ** 2, files: 8 })
  assert.equal(m.store.readersInUse, 1)
  assert.equal(m.host.cpuPct, 60, 'percent of one core')
  assert.equal(m.host.disk.highPct, 99)
  assert.equal(m.traffic.raft.sentBytesPerSec, 270_000)
  assert.equal(m.work.commitsPerSec, 40)
  assert.deepEqual(m.work.connections, { all: 10 })
  // A node that stopped reporting is a member nobody reached.
  const gone = memberOfNode(node(1, 3, { state: 'notReporting', reportedAt: '2026-12-19T10:00:00.000Z' }))
  assert.equal(gone.state, 'unreachable')
  assert.equal(gone.reachable, false)
  assert.match(gone.error, /has not reported since/)
  // A node of an older release says none of the new numbers: null, never 0.
  const old = memberOfNode(node(1, 2, { log: undefined, store: undefined, raft: undefined, work: undefined }))
  assert.equal(old.log.bytes, null)
  assert.equal(old.traffic, null)
  assert.equal(old.work, null)
})

test('each sub-cluster is a members answer of its own, with its leader', () => {
  const p = membersOf(six(), 1)
  assert.equal(p.members.length, 3)
  assert.equal(p.leaderId, 1)
  assert.equal(p.voters, 3)
  assert.deepEqual(p.members.map((m) => m.hostname), ['sc1-node-1', 'sc1-node-2', 'sc1-node-3'])
  const subs = subClustersOf(six())
  assert.deepEqual(subs.map((s) => s.id), [0, 1])
  assert.equal(subs[1].status.raft.leader, 'sc1-node-1')
})

test('all six nodes vote, each sub-cluster with its leader', () => {
  const subs = subClustersOf(six())
  const st = wholeStatus(subs)
  assert.equal(st.nodes.length, 6)
  assert.equal(st.raft.voters, 6)
  assert.equal(st.raft.up, 6)
  assert.equal(st.raft.leader, 'sc0-node-1, sc1-node-1')
  assert.deepEqual(st.raft.leaders, [{ subCluster: 0, name: 'sc0-node-1' }, { subCluster: 1, name: 'sc1-node-1' }])
  assert.equal(st.raft.alert, null)
  assert.equal(st.raft.wire, 6 * 270_000, 'every node’s sent bytes')
  // each sub-cluster's log commits apart: their commits add up
  assert.equal(st.work.commits, 80)
  assert.equal(st.work.connections, 60)
  assert.equal(st.disk.top.name, 'sc0-node-1')
})

test('a sub-cluster that loses two of its three voters is the cluster’s alert, whatever the other does', () => {
  const data = six()
  for (const n of data.nodes) if (n.subCluster === 1 && n.id > 1) n.state = 'notReporting'
  data.nodes.find((n) => n.subCluster === 1 && n.id === 1).role = 'unknown'
  const st = wholeStatus(subClustersOf(data))
  assert.equal(st.raft.up, 4)
  assert.equal(st.raft.voters, 6)
  assert.equal(st.raft.hasQuorum, false, 'four of six answer, but sub-cluster 1 has one of three')
  assert.match(st.raft.alert.title, /^Sub-cluster 1: Quorum lost/)
  assert.equal(st.raft.leader, null, 'one sub-cluster has none')
})

test('the Nodes and Log tables list every node, keyed apart across sub-clusters', () => {
  const subs = subClustersOf(six())
  const st = wholeStatus(subs)
  const view = wholeView(subs)
  assert.deepEqual(view.subClusters, [0, 1])
  assert.deepEqual(view.rows.map((r) => r.key), ['0:1', '0:2', '0:3', '1:1', '1:2', '1:3'])
  assert.deepEqual(view.rows.map((r) => r.subCluster), [0, 0, 0, 1, 1, 1])
  const nodes = nodeCells(st, view)
  assert.deepEqual(nodes.map((r) => r.name), ['sc0-node-1', 'sc0-node-2', 'sc0-node-3', 'sc1-node-1', 'sc1-node-2', 'sc1-node-3'])
  assert.equal(nodes[4].cells.heard.text, '41 ms')
  assert.equal(nodes[3].cells.role.text, 'leader')
  const log = storeCells(st, view)
  assert.equal(log.length, 6)
  assert.equal(log[5].cells.log.text, '24 MB')
  assert.equal(log[5].cells.readers.text, '1')
  const cell = cellNumbers(st, view)
  assert.equal(cell.leader, 'sc0-node-1, sc1-node-1')
  assert.equal(cell.leaderNeeds, false)
  assert.equal(cell.behind, 3)
  assert.equal(cell.slowest, 41)
  // The page's verdict: each sub-cluster keeps its own log, with its leader and majority.
  const v = verdictOf({ status: st, view, issues: [] })
  assert.equal(v.text, 'All 6 nodes are voting; each sub-cluster has its leader (`sc0-node-1`, `sc1-node-1`).')
  assert.equal(v.sub, 'Each sub-cluster’s writes go on with one node of it down.')
})
