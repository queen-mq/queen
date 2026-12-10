// The Cluster page's rows, numbers, header and charts (src/console/cluster/
// clusterRows.js), from made-up nodes.
import { test } from 'node:test'
import assert from 'node:assert/strict'

import { brokerStatus, cellIssues } from '../src/composables/useBrokerStatus.js'
import { clusterView } from '../src/composables/useRaftCluster.js'
import { verdictOf } from '../src/console/cluster/clusterViews.js'
import { cellAnswer, cellNumbers, chartToDraw, figure, nodeCells, standbyWords, storeCells, termNote, versionFact, versionRow } from '../src/console/cluster/clusterRows.js'

const GiB = 1024 ** 3
const member = (id, over = {}) => ({
  nodeId: id, hostname: `node-${id}`, role: 'voter', state: id === 1 ? 'leader' : 'follower', reachable: true,
  httpAddr: `node-${id}:6632`, raftAddr: `node-${id}:7400`, term: 7, appliedIndex: 5000, committedIndex: 5000, durableIndex: 4990,
  lagEntries: id === 1 ? null : 0, heartbeatAgeMs: id === 1 ? null : 40 * id, inflight: 0,
  log: { bytes: 200 * 1024 ** 2, files: 12 },
  store: { mapBytes: 64 * GiB, mapUsedPct: 1.2, maxReaders: 1024, readersInUse: 21, usedBytes: 0.8 * GiB },
  host: {
    anonBytes: 2 * GiB, rssBytes: 3 * GiB, memLimitBytes: 8 * GiB, cpuPct: 80, cpuWindowSeconds: 60, cpus: 8,
    disk: { gate: true, highPct: 85, lowPct: 80, totalBytes: 100 * GiB, usedBytes: 10 * GiB, usedPct: 10, writesRefused: false },
  },
  traffic: { windowSeconds: 60, network: { receivedBytesPerSec: 1000, sentBytesPerSec: 2000 }, raft: {} },
  uptimeSeconds: 3600, version: '2.11.0', local: id === 1, ...over,
})
const down = (id) => ({ nodeId: id, role: 'voter', reachable: false, state: 'unreachable', httpAddr: `node-${id}:6632`, raftAddr: `node-${id}:7400`, error: 'connection refused' })
const read = (members = [member(1), member(2), member(3)]) => {
  const payload = { clusterId: 'test', leaderId: 1, term: 7, self: 1, members }
  const status = brokerStatus(payload)
  const view = clusterView(payload)
  return { status, view, issues: cellIssues(status) }
}
const words = (row) => JSON.stringify(row)

test('a node in its cells: levels from 0 to 1, and where its disk stops taking writes', () => {
  const { status, view } = read()
  const [leader, follower] = nodeCells(status, view)
  assert.deepEqual([leader.needs, leader.leader, leader.cells.role.bold], [false, true, true])
  assert.deepEqual([leader.cells.behind, leader.cells.heard], [{ text: '0', dim: true }, { text: 'now', dim: true }], 'a leader is behind nobody')
  assert.equal(leader.cells.cpu.level, 0.1)
  assert.equal(leader.cells.memory.text, '2 GB')
  assert.equal(leader.cells.memory.title, '25% of 8 GB')
  assert.deepEqual([leader.cells.disk.level, leader.cells.disk.tick], [0.1, 0.85])
  assert.match(leader.cells.disk.title, /85%/)
  assert.equal(follower.cells.heard.text, '80 ms')
  assert.equal(follower.cells.behind.dim, true)
  assert.ok(Object.values(follower.cells).every((c) => !c.mark), 'nothing needs you')
})

test('a node that needs you says which reading does, and one nobody reached says why', () => {
  const full = member(2, { host: { ...member(2).host, disk: { gate: true, highPct: 85, lowPct: 80, totalBytes: 100 * GiB, usedBytes: 84 * GiB, usedPct: 84, writesRefused: false } } })
  const { status, view } = read([member(1), full, down(3)])
  const rows = nodeCells(status, view)
  assert.deepEqual(rows.map((r) => r.needs), [false, true, true])
  assert.deepEqual(Object.entries(rows[1].cells).filter(([, c]) => c.mark).map(([k]) => k), ['disk'])
  assert.deepEqual([rows[2].error, rows[2].role, rows[2].cells], ['connection refused', 'unreachable', {}])
  const stores = storeCells(status, view)
  assert.deepEqual(stores.map((r) => r.name), rows.map((r) => r.name), 'the same order on both tabs')
  assert.equal(stores[2].error, 'connection refused')
})

test('a reading that is missing is "–", never 0 and never NaN', () => {
  const bare = member(2, { host: null, traffic: null, log: null, store: null, uptimeSeconds: null, version: null, heartbeatAgeMs: null })
  const { status, view } = read([member(1), bare, member(3)])
  const row = nodeCells(status, view)[1]
  for (const k of ['cpu', 'memory', 'disk', 'heard']) assert.deepEqual(row.cells[k], { text: '–', dim: true }, k)
  const store = storeCells(status, view)[1]
  for (const k of ['log', 'files', 'map', 'used', 'readers']) assert.deepEqual(store.cells[k], { text: '–', dim: true }, k)
  assert.equal(/NaN|undefined/.test(words(row) + words(store)), false)
  assert.deepEqual([nodeCells(null, null), storeCells(null, null)], [[], []])
})

test('the whole cell: the furthest behind, the slowest answer, and everyone’s network', () => {
  const { status, view } = read([member(1), member(2, { lagEntries: 12 }), member(3, { lagEntries: 3 })])
  const n = cellNumbers(status, view)
  assert.deepEqual([n.leader, n.followers, n.behind, n.slowest, n.network], ['node-1', 2, 12, 120, 9000])
  assert.deepEqual([n.behindNeeds, n.slowNeeds], [false, false])
  assert.equal(cellNumbers(null), null)
  const alone = read([member(1, { traffic: null })])
  assert.deepEqual([cellNumbers(alone.status, alone.view).behind, cellNumbers(alone.status, alone.view).network], [null, null], 'nobody says it')
})

test('the header: what needs you, else that every node votes', () => {
  const says = (members, o = {}) => {
    const r = read(members)
    return cellAnswer(verdictOf(r), { ...r, ...o })
  }
  assert.equal(says().text, 'All 3 nodes are voting')
  assert.ok(!says().needs)
  const one = says([member(1), member(2), down(3)])
  assert.deepEqual([one.text, one.needs], ['1 of 3 voters unreachable', true])
  assert.equal(says([member(1)]).text, 'One node, so nothing replicates its log')
  assert.equal(says(undefined, { link: { tone: 'red' } }).text, 'The standby link needs you')
  assert.equal(says([member(1), member(2), member(3), member(4, { role: 'learner', state: 'learner' })]).text, 'All 3 voters are voting')
  assert.equal(cellAnswer({ loading: true }), null, 'still read: no answer yet')
  assert.equal(cellAnswer({}, { status: null }), false, 'it cannot be read, and the page says why')
})

test('the standby, in a word or two', () => {
  assert.equal(standbyWords(null), null)
  assert.equal(standbyWords({ loading: true }), null)
  assert.equal(standbyWords({ role: 'standby' }).value, 'of another')
  assert.equal(standbyWords({ role: 'promoted' }).value, 'promoted')
  assert.equal(standbyWords({ role: 'primary', readers: ['copy'] }).value, 'copy')
  assert.equal(standbyWords({ role: 'primary', readers: ['a', 'b'] }).value, '2')
  assert.equal(standbyWords({ role: 'primary', readers: [] }).value, 'no')
  assert.equal(standbyWords({}).value, '–')
})

// ---- the charts ----
const line = (id, ...values) => ({ id, label: id, points: values.map((v, i) => [i * 1000, v]) })

test('a chart is in one unit, the leader’s line first', () => {
  const c = chartToDraw({ id: 'memory', title: 'Memory', unit: 'bytes', sub: '', has: true, series: [line('node-2', GiB, 1.5 * GiB), line('node-1', 2 * GiB, 3 * GiB)] }, 'node-1')
  assert.deepEqual(c.series.map((s) => [s.id, s.second]), [['node-1', false], ['node-2', true]])
  assert.deepEqual(c.series[0].points.map((p) => p[1]), [2, 3])
  assert.equal(c.what, 'resident, GB')
  assert.deepEqual([c.lead, c.rest, c.between], ['3', ['1.5'], 'and'])
  assert.equal(c.format(2.5), '2.5 GB')
})

test('the network and the Raft port are in bits a second: their values are bytes, their unit Mb/s or Gb/s', () => {
  // 12-07 the two charts moved to 'bits' (Mb/Gb a second, as a link's speed is said): bytes a second in, 1000-based bits out
  const net = chartToDraw({ id: 'network', title: 'Network', unit: 'bits', sub: 'in and out', has: true, series: [line('node-2', 247134, 597878), line('node-1', 583228, 1500000)] }, 'node-1')
  assert.equal(net.what, 'in and out, Mb/s')
  assert.deepEqual(net.series[0].points.map((p) => p[1]), [583228 * 8 / 1e6, 12])
  assert.deepEqual([net.lead, net.rest], ['12', ['4.78']])
  assert.equal(net.format(4.67), '4.67 Mb/s')
  const raft = chartToDraw({ id: 'raft', title: 'Raft port', unit: 'bits', sub: 'in and out', has: true, series: [line('node-1', 2e8, 3e8)] }, 'node-1')
  assert.equal(raft.what, 'in and out, Gb/s')
  assert.equal(raft.lead, '2.4')
})

test('live, it says the last value there is; on a past window, the mean', () => {
  const chart = { id: 'cpu', title: 'CPU', unit: 'pct', sub: '', has: true, series: [line('node-1', 10, 20, null), line('node-2', 0.4, 0.2, null)] }
  const now = chartToDraw(chart, 'node-1', true)
  assert.deepEqual([now.lead, now.rest], ['20%', ['0.2%']])
  assert.equal(chartToDraw(chart, 'node-1', false).lead, '15%')
  assert.equal(now.floor, 10, 'a share never fills a chart because it is small')
  assert.equal(now.series[0].points[2][1], null, 'a gap stays one')
})

test('more than two followers are said as a range, and with no leader every line is equal', () => {
  const series = ['a', 'b', 'c', 'd'].map((id, i) => line(id, 10 + i))
  const c = chartToDraw({ id: 'connections', title: 'Connections', unit: 'count', sub: '', has: true, series }, 'a')
  assert.deepEqual([c.lead, c.rest, c.between], ['10', ['11', '13'], 'to'])
  const nobody = chartToDraw({ id: 'connections', title: 'Connections', unit: 'count', sub: '', has: true, series }, null)
  assert.equal(nobody.lead, null)
  assert.ok(nobody.series.every((s) => s.second))
  const empty = chartToDraw({ id: 'disk', title: 'Disk', unit: 'pct', sub: '', has: false, none: 'Not recorded', series: [] }, 'a')
  assert.deepEqual([empty.lead, empty.rest, empty.none], [null, [], 'Not recorded'])
})

test('a figure has as many digits as it needs', () => {
  assert.deepEqual([453.4, 22.44, 2.413, 0.25, 3, 0, null, NaN].map(figure), ['453', '22.4', '2.41', '0.25', '3', '0', '–', '–'])
})

test('the version: one for every node, or each that runs', () => {
  assert.deepEqual(versionFact({ list: ['2.11.0'], mixed: false }), { value: '2.11.0', label: 'on every node' })
  assert.deepEqual(versionFact({ list: ['2.10.0', '2.11.0'], mixed: true }), { value: '2.10.0, 2.11.0', label: 'in use' })
  assert.equal(versionFact({ list: [], mixed: false }), null)
})

test('"In this cell" says the version: one for every node, or each that runs', () => {
  assert.deepEqual(versionRow({ list: ['2.12.0'], mixed: false }, true), { label: 'Version', value: '2.12.0', note: 'every node', needs: false })
  assert.deepEqual(versionRow({ list: ['2.11.0', '2.12.0'], mixed: true }, true), {
    label: 'Version', value: '2.11.0, 2.12.0', note: 'mixed', needs: true,
    title: 'The nodes run different versions: a rolling upgrade, or a node left behind',
  })
  // Before the nodes are read the row waits; read, with no version said, a dash.
  assert.deepEqual(versionRow({ list: [], mixed: false }, false), { label: 'Version', value: null, note: '', needs: false })
  assert.deepEqual(versionRow({ list: [], mixed: false }, true), { label: 'Version', value: '–', note: '', needs: false })
})

test('"In this cell" says the term beside the leader', () => {
  assert.equal(termNote(77), 'term 77')
  assert.equal(termNote(1234), 'term 1,234')
  assert.equal(termNote(null), '')
  assert.equal(termNote(undefined), '')
})

