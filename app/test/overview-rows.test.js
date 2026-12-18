// The Overview's "In this cluster" rows that the page header said until the
// one-column frame, and the top of its first card (src/console/overviewRows.js).

import { test } from 'node:test'
import assert from 'node:assert/strict'

import { overviewTop, partitionsRow } from '../src/console/overviewRows.js'

test('"In this cluster" says how many partitions there are, and what the window made and removed', () => {
  const row = partitionsRow({ total: 88214, made: 304, gone: 514, settled: true, windowLong: 'last hour, live' })
  assert.equal(row.label, 'Partitions')
  assert.equal(row.value, '88,214')
  // Both fit the note column, short; the tooltip says them in words.
  assert.equal(row.note, '+304/−514')
  assert.equal(row.title, 'Now, in every queue. 304 new and 514 removed, last hour, live.')
  assert.equal(row.to, '/queues')
  // Only what happened is said beside it.
  assert.equal(partitionsRow({ total: 12, made: 3, gone: 0 }).note, '+3/−0')
  assert.equal(partitionsRow({ total: 12, made: 1234, gone: 150000 }).note, '+1.2k/−150k')
  assert.equal(partitionsRow({ total: 12, made: 0, gone: 0 }).note, '')
  assert.equal(partitionsRow({ total: 12 }).note, '')
  assert.equal(partitionsRow({ total: 12 }).title, 'Now, in every queue.')
  // Still reading: the row waits; read and not answered: a dash.
  assert.equal(partitionsRow({ total: null, settled: false }).value, null)
  assert.equal(partitionsRow({ total: null, settled: true }).value, '–')
  assert.equal(partitionsRow({ total: 0, settled: true }).value, '0')
})

// 12-03, her design: the Overview's card opens with the nodes, from the health
// score's cluster, capacity and data-at-risk parts, never its apps part
const system = [{ id: 'cpu', value: '3%' }, { id: 'mem', value: '17%' }, { id: 'disk', value: '3%' }, { id: 'commits', value: '13/s' }, { id: 'voting', value: '3 of 3' }]
const reason = (part, check, score, text, subject = null) => ({ part, check, score, text, subject })
// a cluster whose score is 84, all of it from one queue's old unread messages
const stage = { score: 84, band: 'watch', reasons: [reason('apps', 'unreadAge', 19.5, 'orders.out: oldest unread message is 1.6 h old (10 waiting)', { queue: 'orders.out' })] }

test('the nodes on top: "Cluster is up" while the cluster, capacity and data at risk are, whatever the queues do', () => {
  assert.deepEqual(overviewTop(stage, { system, canOperate: true }), {
    tone: 'ok',
    title: 'Cluster is up',
    checks: [
      { id: 'voters', tone: 'ok', name: '3 of 3 nodes voting', fact: '13 commits a second, none behind' },
      { id: 'limits', tone: 'ok', name: 'Every node under its limits', fact: 'Disk 3%, memory 17%, CPU 3%' },
      { id: 'risk', tone: 'ok', name: 'No message at risk', fact: 'None near its queue’s retention' },
    ],
  })
  // a check still in the fine band (90 and up) lowers nothing here
  assert.equal(overviewTop({ reasons: [reason('capacity', 'cpu', 92, 'node 1 (queen-0) CPU at 76% of the 8 CPUs it may use', { nodeId: 1 })] }, { system }).title, 'Cluster is up')
  // no numbers (not an operator): nothing made up
  const tenant = overviewTop(stage, { system: [] })
  assert.deepEqual(tenant.checks.slice(0, 2).map((c) => [c.name, c.fact]), [['Every voter answers', 'None behind'], ['Every node under its limits', '']])
  assert.equal(overviewTop(stage, { system: [{ id: 'voting', value: '1 of 1' }, { id: 'commits', value: '1/s' }] }).checks[0].name, '1 of 1 node voting')
  assert.equal(overviewTop(stage, { system: [{ id: 'voting', value: '1 of 1' }, { id: 'commits', value: '1/s' }] }).checks[0].fact, '1 commit a second, none behind')
})

test('the nodes on top: what to watch keeps a grey ring and says what it is', () => {
  const after = { reasons: [
    reason('cluster', 'restart', 80, 'node 2 (queen-1) started 4 min ago', { nodeId: 2, hostname: 'queen-1' }),
    reason('cluster', 'restart', 82, 'node 3 (queen-2) started 7 min ago', { nodeId: 3, hostname: 'queen-2' }),
  ] }
  const top = overviewTop(after, { system, canOperate: true })
  assert.equal(top.tone, 'watch')
  assert.equal(top.title, '2 things to watch')
  // the worst first, its host for "node 2 (…)", and how many more; no button
  assert.deepEqual(top.checks[0], { id: 'voters', tone: 'watch', name: 'queen-1 started 4 min ago', fact: 'And 1 more' })
  assert.equal(top.checks[1].tone, 'ok')
  assert.equal(overviewTop({ reasons: [after.reasons[0]] }, { system }).title, 'One thing to watch')
})

test('the nodes on top: what needs you has the yellow ring, its words and where it is mended', () => {
  const memory = reason('cluster', 'memory', 35, 'node 2 (queen-1) memory at 82% of its limit (70% soft, 80% hard): over the hard line', { nodeId: 2, hostname: 'queen-1' })
  const top = overviewTop({ reasons: [memory] }, { system, canOperate: true })
  assert.equal(top.tone, 'needs')
  assert.equal(top.title, 'A node needs you')
  assert.deepEqual(top.checks[1], {
    id: 'limits', tone: 'needs', name: 'queen-1 memory at 82% of its limit (70% soft, 80% hard)', fact: 'Over the hard line',
    act: 'Open Cluster', to: { path: '/cluster', query: { tab: 'health' } },
  })
  // not an operator: the words, no button
  assert.equal(overviewTop({ reasons: [memory] }, { system }).checks[1].to, undefined)
  // two nodes; then a cluster without a leader, which is no one node's
  const cpu = reason('capacity', 'cpu', 50, 'node 3 (queen-2) CPU at 93% of the 8 CPUs it may use (average of 10 min)', { nodeId: 3, hostname: 'queen-2' })
  assert.equal(overviewTop({ reasons: [memory, cpu] }, { system }).title, '2 nodes need you')
  const leader = reason('cluster', 'leader', 0, 'no node leads: nothing new commits')
  const lost = overviewTop({ reasons: [leader, memory] }, { system })
  assert.equal(lost.title, 'The cluster needs you')
  assert.deepEqual([lost.checks[0].tone, lost.checks[0].name, lost.checks[0].fact], ['needs', 'no node leads', 'Nothing new commits'])
  // messages that retention is about to delete unread: the queue, and its button
  const risk = reason('dataAtRisk', 'retention', 35, 'orders: the oldest unread message is 5.8 d old, and retention deletes it unread in 1.2 d', { queue: 'orders' })
  const lose = overviewTop({ reasons: [risk] }, { system })
  assert.equal(lose.title, 'Messages are at risk')
  assert.deepEqual(lose.checks[2], {
    id: 'risk', tone: 'needs', name: 'orders', fact: 'The oldest unread message is 5.8 d old, and retention deletes it unread in 1.2 d',
    act: 'Open the queue', to: '/queues/orders',
  })
  // a node before the messages
  assert.equal(overviewTop({ reasons: [risk, memory] }, { system }).title, 'A node needs you')
})

test('the nodes on top: with no score, the console\'s own reading of the nodes; with neither, nothing', () => {
  assert.equal(overviewTop(null, { system, cell: null }), null)
  const calm = overviewTop(null, { system, cell: [] })
  assert.equal(calm.title, 'Cluster is up')
  assert.deepEqual(calm.checks.map((c) => c.id), ['voters', 'limits'])
  const short = overviewTop(null, { system, canOperate: true, cell: [{ key: 'cell:queen-1:memory', words: 'queen-1 is short of memory', why: 'Memory 86% of its limit' }] })
  assert.equal(short.title, 'A node needs you')
  assert.deepEqual(short.checks[1], { id: 'limits', tone: 'needs', name: 'queen-1 is short of memory', fact: 'Memory 86% of its limit', act: 'Open Cluster', to: '/cluster' })
  const quorum = overviewTop(null, { system, cell: [{ key: 'cell:quorum', words: 'No quorum', why: 'No quorum: 1 of 3 voters answer' }] })
  assert.deepEqual([quorum.title, quorum.checks[0].tone], ['The cluster needs you', 'needs'])
})

// The cluster of sub-clusters (console/cluster/catalog.js clusterNeeds): what
// needs a person there joins the voters, worst first, and opens its own tab.
test('a sub-cluster without a leader, a node not reporting and a failed move need you on top, and open their tab', () => {
  const cluster = [
    { key: 'sc:2:leader', title: 'Sub-cluster 2 has no leader', why: 'Its 3 nodes report, but none leads.', tab: 'subclusters', open: { sc: '2' } },
    { key: 'node:queen-1-2:silent', title: 'queen-1-2 is not reporting', why: 'Its last report was 3 min ago.', node: 'queen-1-2', tab: 'nodes', open: { node: 'queen-1-2' } },
  ]
  const top = overviewTop(stage, { system, canOperate: true, cluster })
  assert.equal(top.tone, 'needs')
  assert.equal(top.title, 'The cluster needs you')
  assert.deepEqual(top.checks[0], {
    id: 'voters', tone: 'needs', name: 'Sub-cluster 2 has no leader', fact: 'Its 3 nodes report, but none leads, and 1 more',
    act: 'Open Cluster', to: { path: '/cluster', query: { tab: 'subclusters', sc: '2' } },
  })
  // a node alone: a node needs you, and its button opens it
  const one = overviewTop(stage, { system, canOperate: true, cluster: [cluster[1]] })
  assert.equal(one.title, 'A node needs you')
  assert.deepEqual(one.checks[0].to, { path: '/cluster', query: { tab: 'nodes', node: 'queen-1-2' } })
  // a tenant cannot open Cluster: no button
  assert.equal(overviewTop(stage, { system, cluster }).checks[0].act, undefined)
  // without the console's own reading of the nodes, and with no score, nothing is said yet
  assert.equal(overviewTop(null, { cluster }), null)
  // nothing to say: as before
  assert.deepEqual(overviewTop(stage, { system, canOperate: true, cluster: [] }), overviewTop(stage, { system, canOperate: true }))
})
