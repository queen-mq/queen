// The rows and details of the Cluster page's Sub-clusters and Namespaces tabs,
// and what the Nodes tab adds (src/console/cluster/catalogRows.js), from a
// made-up cluster.
import { test } from 'node:test'
import assert from 'node:assert/strict'

import { readCluster } from '../src/console/cluster/catalog.js'
import {
  coresText, historyCharts, listedNamespaces, manyTenants, moveTargets, namespaceDetail, namespaceOrder, namespaceRows, namespacesAnswer, nodeReport, nodeStateWords,
  nsKey, otherNodes, pairRows, pairsOf, restRow, roleWords, subClusterDetail, subClusterOrder, subClusterRows, subClustersAnswer,
} from '../src/console/cluster/catalogRows.js'
import { NOW, iso, move, node, payload, sub } from './fixtures/catalog.js'

const GB = 1024 ** 3
const ns = (name, sc, over = {}) => ({ tenant: '', name, subCluster: sc, placementVersion: 1, state: 'active', move: null, queues: 4, partitions: 100, storedBytes: GB, stateRows: 10, pushPerSecond: 10, popPerSecond: 10, ackPerSecond: 10, crossStepsPerSecond: 0, ...over })

test('a node in words: its part and its state, with no raft word', () => {
  assert.equal(roleWords('leader'), 'leader')
  assert.equal(roleWords('catchingUp'), 'catching up')
  assert.equal(roleWords(''), '–')
  assert.equal(nodeStateWords('joining'), 'joining')
  assert.equal(nodeStateWords('notReporting'), 'not reporting')
  assert.equal(nodeStateWords('up'), '')
  assert.equal(coresText(7.14, 8), '7.1 of 8')
  assert.equal(coresText(12.4, 16), '12 of 16')
  assert.equal(coresText(null, 8), '–')
})

test('the sub-clusters in rows: a ring for what needs a person, words for the rest', () => {
  const nodes = [...payload().nodes.map((n) => (n.name === 'queen-1-2' ? { ...n, state: 'notReporting' } : n)), node('queen-3-0', 3, { state: 'joining', role: 'catchingUp' }), node('queen-5-0', 5)]
  const c = readCluster(payload({
    nodes,
    subClusters: [
      sub(0, { busiestNode: { name: 'queen-0-2', usedCores: 7.14, cores: 8 }, hot: true, crossSteps: true, storedBytes: 2 * GB }),
      sub(1), sub(2, { leader: null }), sub(3, { state: 'joining', nodes: ['queen-3-0', 'queen-3-1', 'queen-3-2'] }),
      sub(4, { state: 'retired', leader: null }), sub(5, { nodes: ['queen-5-0'], crossSteps: false }),
    ],
  }))
  const rows = subClusterRows(c)
  assert.deepEqual(rows.map((r) => [r.id, r.needs, r.tag]), [[0, false, ''], [1, true, ''], [2, true, ''], [3, false, 'joining'], [4, false, 'retired'], [5, false, 'one node']])
  assert.equal(rows[1].nodesText, '2 of 3', 'a node not reporting')
  assert.deepEqual(rows[0].busiest, { name: 'queen-0-2', text: '7.1 of 8', level: 7.14 / 8, hot: true })
  assert.deepEqual([rows[0].crossSteps, rows[1].crossSteps, rows[5].crossSteps], [true, null, false], 'unknown stays unknown')
  assert.equal(rows[2].leaderless, true)
  assert.deepEqual(subClusterOrder(rows).map((r) => r.id), [1, 2, 0, 3, 5, 4], 'what needs a person first, the retired last')
})

test('what the Sub-clusters tab says first', () => {
  assert.equal(subClustersAnswer(null), null)
  assert.deepEqual(subClustersAnswer(readCluster(payload())), { text: '3 sub-clusters, all have a leader' })
  assert.deepEqual(subClustersAnswer(readCluster(payload({ subClusters: [sub(0)] }))), { text: 'One sub-cluster, with its leader' })
  assert.deepEqual(subClustersAnswer(readCluster(payload({ subClusters: [sub(0), sub(1), sub(2), sub(3, { state: 'joining' })] }))), { text: '3 sub-clusters, all have a leader, and sub-cluster 3 is joining' })
  assert.deepEqual(subClustersAnswer(readCluster(payload({ subClusters: [sub(0), sub(1), sub(2, { leader: null })] }))), { needs: true, text: 'Sub-cluster 2 has no leader' })
  assert.deepEqual(subClustersAnswer(readCluster(payload({ subClusters: [sub(0), sub(1, { leader: null }), sub(2, { leader: null })] }))), { needs: true, text: '2 sub-clusters have no leader' })
  const silent = payload().nodes.map((n) => (n.name === 'queen-1-2' ? { ...n, state: 'notReporting' } : n))
  assert.deepEqual(subClustersAnswer(readCluster(payload({ nodes: silent }))), { needs: true, text: 'queen-1-2 is not reporting' })
})

test('a sub-cluster in full: what it says, its nodes, what it owns, and whether it can be retired', () => {
  const nodes = payload().nodes.map((n) => (n.name === 'queen-1-2' ? { ...n, state: 'notReporting', reportedAt: iso(120_000) } : n.name === 'queen-1-1' ? { ...n, lagEntries: 3, zone: 'zone-b' } : n))
  const c = readCluster(payload({
    nodes,
    subClusters: [sub(0, { tenantsAtHome: 1 }), sub(1, { namespaces: 3, lagEntriesMax: 3, holdsHistoryFor: [{ tenant: '', namespace: 'billing', bytes: 8 * GB }] }), sub(2, { namespaces: 0 }), sub(6, { namespaces: 0, nodes: ['queen-6-0'], crossSteps: false })],
    namespaces: { total: 3, shown: [ns('orders', 1, { pushPerSecond: 50 }), ns('inventory', 1, { pushPerSecond: 80 }), ns('billing', 0)], rest: null },
  }))
  const d = subClusterDetail(c, 1, { now: NOW })
  assert.equal(d.title, 'Sub-cluster 1')
  assert.deepEqual(d.says, [{ needs: true, text: 'queen-1-2 is not reporting. queen-1-0 still leads, so its namespaces take writes.' }])
  assert.deepEqual(d.nodes.map((n) => [n.name, n.role, n.sub, n.state, n.needs]), [
    ['queen-1-0', 'leader', 'term 12', '', false],
    ['queen-1-1', 'follower', 'term 12, behind by 3 entries', '', false],
    ['queen-1-2', 'follower', 'term 12', 'not reporting', true],
  ])
  assert.equal(d.nodes[2].ago, 'last report 2 min ago')
  assert.deepEqual(d.nodes.map((n) => n.line), [
    'leader in term 12',
    'follower in term 12, behind by 3 entries, zone-b',
    'follower in term 12, last report 2 min ago',
  ])
  assert.deepEqual(d.namespaces.map((x) => x.name), ['inventory', 'orders'], 'the busiest first')
  assert.equal(d.more, 1, 'it owns one the answer did not name')
  assert.deepEqual(d.history.map((h) => [h.label, h.bytes]), [['billing', 8 * GB]])
  assert.equal(d.retire.can, false, 'it owns namespaces')
  // a calm one says who leads and how far behind the furthest is
  const calm = subClusterDetail(readCluster(payload({ subClusters: [sub(0, { lagEntriesMax: 0 })] })), 0, { now: NOW })
  assert.deepEqual(calm.says, [{ text: 'queen-0-0 leads in term 12, and every follower keeps up.' }])
  // one that owns nothing can be retired, unless a node holds the catalog or a tenant's home is there; sub-cluster 0 never is
  assert.deepEqual(subClusterDetail(c, 2).retire, { can: true, note: '' })
  assert.equal(subClusterDetail(c, 0).retire.note, 'Sub-cluster 0 always stays: it is the home of every tenant without one of its own.')
  const kept = readCluster(payload({
    nodes: payload().nodes.map((n) => (n.name === 'queen-1-2' ? { ...n, holdsCatalog: true } : n)),
    subClusters: [sub(0), sub(1, { namespaces: 0 }), sub(2, { namespaces: 0, tenantsAtHome: 1 })],
  }))
  assert.match(subClusterDetail(kept, 1).retire.note, /^One of its nodes holds the catalog/)
  assert.match(subClusterDetail(kept, 2).retire.note, /^A tenant’s home is there/)
  // a sub-cluster of one node keeps one copy of its data
  const one = subClusterDetail(c, 6)
  assert.deepEqual(one.says.map((s) => s.text), ['queen-6-0 leads in term 12.', 'One node: it keeps one copy of its data. It takes no part in steps across namespaces.'])
  assert.equal(one.facts.find(([k]) => k === 'Nodes')[1], 'one')
  assert.equal(subClusterDetail(c, 9), null)
})

test('a sub-cluster without a leader, joining, or retired, in its detail', () => {
  const nodes = payload().nodes.map((n) => (n.name.startsWith('queen-2-') && n.name !== 'queen-2-0' ? { ...n, state: 'notReporting' } : n))
  const c = readCluster(payload({ nodes, subClusters: [sub(0), sub(2, { leader: null }), sub(3, { state: 'joining', namespaces: 0 }), sub(4, { state: 'retired', leader: null, namespaces: 0 })] }))
  assert.deepEqual(subClusterDetail(c, 2).says, [{ needs: true, text: 'It has no leader: queen-2-1 and queen-2-2 are not reporting. Its namespaces take no writes until most of its nodes are back.' }])
  assert.match(subClusterDetail(c, 3).says[0].text, /^Joining: it reports to the catalog and queen-3-0 leads it\./)
  assert.equal(subClusterDetail(c, 3).says[0].needs, undefined, 'joining is said in words, not in red')
  assert.deepEqual(subClusterDetail(c, 4).retire, { can: false, note: '' }, 'retired already')
})

test('the namespaces in rows: their state only when there is one, the moving ones first', () => {
  const c = readCluster(payload({
    namespaces: {
      total: 40,
      shown: [ns('billing', 0, { pushPerSecond: 200 }), ns('analytics', 1, { move: 'm-1', pushPerSecond: 5 }), ns('ledger', 0, { state: 'frozen' }), ns('orders', 1, { crossStepsPerSecond: 6.1, pushPerSecond: 90 }), ns('', 0, { pushPerSecond: 1 })],
      rest: { count: 35, pushPerSecond: 3.1, popPerSecond: 3, ackPerSecond: 3, storedBytes: 1048576 },
    },
    moves: [move('m-1', { namespaces: ['analytics'], from: 1, to: 2 })],
  }))
  const rows = namespaceRows(c)
  const by = Object.fromEntries(rows.map((r) => [r.name, r]))
  assert.deepEqual([by.analytics.state, by.analytics.moving, by.analytics.to], ['moving to 2', true, 2])
  assert.equal(by.analytics.stateTitle, 'From sub-cluster 1: copying messages')
  assert.equal(by.ledger.state, 'paused')
  assert.equal(by.billing.state, '')
  assert.deepEqual([by[''].label, by[''].words], ['no namespace', true])
  assert.equal(by.orders.crossing, true)
  assert.deepEqual(namespaceOrder(rows).map((r) => r.name), ['analytics', 'billing', 'orders', 'ledger', ''])
  assert.deepEqual(listedNamespaces(rows, { show: 'moving' }).map((r) => r.name), ['analytics'])
  assert.deepEqual(listedNamespaces(rows, { show: 'crossing' }).map((r) => r.name), ['orders'])
  assert.deepEqual(listedNamespaces(rows, { find: 'LED' }).map((r) => r.name), ['ledger'])
  assert.deepEqual(listedNamespaces(rows, { find: 'no name' }).map((r) => r.name), [''])
  assert.deepEqual(restRow(c), { count: 35, push: 3.1, pop: 3, ack: 3, stored: 1048576, label: 'and 35 more namespaces' })
  assert.equal(restRow(readCluster(payload())), null)
  assert.deepEqual(namespacesAnswer(c), { text: '40 namespaces in 2 sub-clusters, 1 moving' })
  assert.equal(manyTenants(c), false)
  assert.equal(manyTenants(readCluster(payload({ namespaces: { total: 2, shown: [ns('a', 0), { ...ns('b', 1), tenant: 'lab' }] } }))), true)
  // a move that is over leaves the namespace's state to its owner
  const over = readCluster(payload({ namespaces: { total: 1, shown: [ns('analytics', 2, { move: 'm-1' })] }, moves: [move('m-1', { step: 'done', namespaces: ['analytics'] })] }))
  assert.equal(namespaceRows(over)[0].moving, false)
})

test('the pairs: the other namespace, its steps a second, and whether they share a sub-cluster', () => {
  const c = readCluster(payload({
    namespaces: { total: 4, shown: [ns('orders', 1), ns('inventory', 1), ns('payments', 0), ns('shop', 2)] },
    pairs: [
      { tenant: '', a: 'orders', b: 'inventory', sameSubCluster: true, stepsPerSecond: 14.2 },
      { tenant: '', a: 'payments', b: 'orders', sameSubCluster: false, stepsPerSecond: 6.1 },
      { tenant: '', a: 'shop', b: 'orders', sameSubCluster: false, stepsPerSecond: 0.5 },
    ],
  }))
  assert.deepEqual(pairsOf(c, '', 'orders').map((p) => [p.other, p.steps, p.said]), [['inventory', 14.2, 'same sub-cluster'], ['payments', 6.1, 'crosses'], ['shop', 0.5, 'crosses']])
  assert.deepEqual(pairRows(c).map((p) => `${p.a}-${p.b}`), ['payments-orders', 'shop-orders', 'orders-inventory'], 'those that cross first')
  // moving orders: to 0 its steps with payments stop crossing and those with inventory start; to 2, those with shop stop
  const targets = moveTargets(c, '', 'orders')
  assert.deepEqual(targets.map((t) => [t.id, t.start, t.stop]), [[0, 14.2, 6.1], [2, 14.2, 0.5]])
  assert.match(targets[0].note, /14\.2 steps a second would start crossing, 6\.10 would stop crossing$/)
})

test('where a namespace can move: every other sub-cluster, with its load; not one that joins', () => {
  const c = readCluster(payload({
    subClusters: [sub(0, { busiestNode: { name: 'queen-0-2', usedCores: 3.1, cores: 8 }, storedBytes: 21 * GB }), sub(1), sub(2, { nodes: ['queen-2-0'], crossSteps: false }), sub(3, { state: 'joining' }), sub(4, { state: 'retired' })],
    namespaces: { total: 1, shown: [ns('billing', 1)] },
  }))
  const t = moveTargets(c, '', 'billing')
  assert.deepEqual(t.map((x) => [x.id, x.off]), [[0, ''], [2, ''], [3, 'It is joining.']])
  assert.equal(t[0].label, 'Sub-cluster 0')
  assert.equal(t[0].note, 'busiest node 3.1 of 8 cores, 21 GB stored')
  assert.equal(t[1].note, 'one node, one copy, no steps across namespaces')
})

test('a namespace in full; the default one stays in its tenant’s home', () => {
  const c = readCluster(payload({
    namespaces: { total: 3, shown: [ns('billing', 0, { crossStepsPerSecond: 1.9 }), ns('', 0), ns('analytics', 1, { move: 'm-1' })] },
    moves: [move('m-1', { namespaces: ['analytics'], from: 1, to: 2, step: 'frozen' })],
  }))
  const d = namespaceDetail(c, nsKey({ tenant: '', name: 'billing' }))
  assert.deepEqual(d.says, [{ text: 'It lives in sub-cluster 0. 1.90 steps a second cross to another sub-cluster.' }])
  assert.equal(d.canMove, true)
  assert.equal(d.facts.find(([k]) => k === 'Tenant'), undefined, 'one tenant: not said')
  assert.deepEqual(d.facts.map(([k]) => k), ['Sub-cluster', 'Placement'])
  assert.deepEqual(d.numbers.find(([k]) => k === 'Stored'), ['Stored', '1 GB'])
  const home = namespaceDetail(c, nsKey({ tenant: '', name: '' }))
  assert.equal(home.canMove, false)
  assert.equal(home.noMove, 'The default namespace stays in its tenant’s home, which does not move.')
  const moving = namespaceDetail(c, nsKey({ tenant: '', name: 'analytics' }))
  assert.equal(moving.says[0].text, 'Moving to sub-cluster 2: paused, last changes going over.')
  assert.equal(moving.canMove, false)
  assert.equal(namespaceDetail(c, 'nothing'), null)
})

test('what the Nodes tab adds to a node, and the nodes it does not list', () => {
  const c = readCluster(payload({
    nodes: [node('queen-0-0', 0, { zone: 'zone-a', cpu: { cores: 8, usedCores: 3.2 }, memory: { limitBytes: 32 * GB, usedBytes: 8.5 * GB }, disk: { totalBytes: 750 * GB, usedBytes: 85 * GB }, network: { receivedBytesPerSecond: 2 * 1024 ** 2, sentBytesPerSecond: 4 * 1024 ** 2 } }), node('queen-1-1', 1, { state: 'notReporting', holdsCatalog: false, lagEntries: 7 })],
  }))
  const a = nodeReport(c, 'queen-0-0', { now: NOW })
  assert.equal(a.tag, 'sub-cluster 0, catalog')
  assert.deepEqual(a.facts.slice(0, 4), [['Sub-cluster', '0, leader in term 12'], ['Catalog', 'holds it'], ['State', 'up'], ['Zone', 'zone-a']])
  assert.deepEqual(a.machine, [['CPU', '3.2 of 8 cores'], ['Memory', '8.5 GB of 32 GB'], ['Disk', '85 GB of 750 GB'], ['Network', '2 MB/s in, 4 MB/s out']])
  const b = nodeReport(c, 'queen-1-1', { now: NOW })
  assert.deepEqual([b.tag, b.needs], ['sub-cluster 1, not reporting', true])
  assert.equal(b.facts[0][1], '1, follower in term 12, behind by 7 entries')
  assert.equal(nodeReport(c, 'someone-else'), null)
  assert.deepEqual(otherNodes(c, ['queen-0-0']).map((n) => n.name), ['queen-1-1'])
})

test('a sub-cluster\'s last hour, as its charts draw it: a point in the middle of each minute, a gap where no report covers one', () => {
  const h = {
    stepSeconds: 60, from: '2026-12-18T08:00:00.000Z', to: '2026-12-18T08:04:00.000Z',
    subClusters: { 1: { pushPerSecond: [10, null, 30, 40], ackPerSecond: [9, null, 29, 39], busiestNodeUsedCores: [3.1, 3.2, null, 3.4] } },
  }
  const t0 = Date.parse(h.from)
  const c = historyCharts(h, 1)
  assert.deepEqual(c.traffic[0].points, [[t0 + 30_000, 10], [t0 + 90_000, null], [t0 + 150_000, 30], [t0 + 210_000, 40]])
  assert.equal(c.traffic[1].second, true, 'acked is the second line')
  // the number beside a chart never counts the minute still filling
  assert.deepEqual([c.nowIn, c.nowAck, c.nowCores], [30, 29, 3.2])
  assert.deepEqual([c.has, c.hasCores, c.none], [true, true, false])
  assert.deepEqual(historyCharts(h, 2), { none: true }, 'nothing of it in the answer')
  assert.equal(historyCharts(null, 1), null, 'not read yet')
  const quiet = historyCharts({ ...h, subClusters: { 1: { pushPerSecond: [null, null], ackPerSecond: [], busiestNodeUsedCores: 'x' } } }, 1)
  assert.deepEqual([quiet.has, quiet.hasCores, quiet.cores[0].points], [false, false, []])
})
