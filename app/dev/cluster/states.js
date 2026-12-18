// The dev fixture's cluster, in each of its states: what a broker with a
// catalog would hold (PLAN_GROUPS_AND_MOVES_API.md 2.1). Times are relative to
// the moment the dev server builds it, so "the last 24 hours" is always now's.
// Invented names only. Used by dev/cluster/fixture.js; never in a build.
//
//   calm     three sub-clusters of three nodes, two tenants, a move kept for an undo
//   moving   four sub-clusters: one move copying messages, another following changes;
//            the answer leaves 12 quiet namespaces out (its `rest`)
//   advice   a `move` piece and a `resize` piece waiting, one dismissed earlier
//   joining  a fourth sub-cluster joining
//   trouble  a sub-cluster without a leader, two nodes not reporting, a failed move
//   single   a sub-cluster of one node, which takes no part in steps across namespaces
//   none     no catalog: every route answers 404 no_catalog

export const STATES = ['calm', 'moving', 'advice', 'joining', 'trouble', 'single', 'none']

const GB = 1024 ** 3
const MIN = 60_000
const H = 60 * MIN

// tenant, name, sub-cluster, queues, partitions, stored (GB), rows of state, in a second
const NAMESPACES = [
  ['', '', 0, 6, 1200, 0.4, 2100, 12],
  ['', 'billing', 0, 24, 6893, 2.25, 31022, 211],
  ['', 'ledger', 0, 9, 2210, 5.1, 412900, 340],
  ['', 'payments', 0, 14, 4120, 1.6, 22800, 176],
  ['', 'invoices', 0, 7, 880, 0.7, 9100, 38],
  ['', 'shop', 1, 31, 15400, 3.4, 120300, 820],
  ['', 'orders', 1, 18, 22100, 6.2, 640200, 1460],
  ['', 'inventory', 1, 11, 9800, 2.8, 288000, 910],
  ['', 'analytics', 1, 6, 3100, 12, 15000, 2400],
  ['', 'search', 1, 4, 640, 1.1, 4000, 120],
  ['', 'notifications', 2, 12, 18200, 1.9, 52000, 640],
  ['', 'mail', 2, 8, 7300, 4.4, 18000, 230],
  ['', 'reports', 2, 5, 410, 0.9, 2300, 22],
  ['', 'audit', 2, 3, 120, 9.8, 600, 95],
  ['', 'sessions', 2, 6, 31000, 0.3, 410000, 1120],
]
// a second tenant, in the calm cluster: the list then says each namespace's tenant
const LAB = [['lab', '', 1, 2, 40, 0.05, 120, 3], ['lab', 'trials', 1, 3, 260, 0.2, 900, 18]]
// tenant, a, b, steps a second
const PAIRS = [
  ['', 'billing', 'ledger', 22.4], ['', 'orders', 'inventory', 14.2], ['', 'shop', 'orders', 9.8], ['', 'payments', 'orders', 6.1],
  ['', 'billing', 'invoices', 4.0], ['', 'mail', 'notifications', 3.3], ['', 'analytics', 'reports', 0.4],
]

const ZONES = ['zone-a', 'zone-b', 'zone-c']
const iso = (ms) => new Date(ms).toISOString()

function namespace([tenant, name, sc, queues, partitions, stored, rows, push]) {
  return {
    tenant, name, subCluster: sc, placementVersion: 1, state: 'active', move: null,
    queues, partitions, storedBytes: Math.round(stored * GB), stateRows: rows,
    pushPerSecond: push, popPerSecond: Math.round(push * 998) / 1000, ackPerSecond: Math.round(push * 996) / 1000,
    crossStepsPerSecond: 0, aliases: { kv: [], locks: [] },
  }
}

/** A node and its last report; `load` is the cores its sub-cluster's traffic takes. */
function node(sc, i, { size = 3, load = 3, now, term = 12, over = {} }) {
  const leader = i === 0
  // with clients on the followers, a follower is the busiest
  const used = Math.min(7.9, Math.round((1.1 + load * (leader ? 0.45 : i === 1 ? 0.62 : 0.7)) * 10) / 10)
  const memUsed = Math.round((5.6 + load * 0.9 + i * 0.4) * GB)
  return {
    name: `queen-${sc}-${i}`, subCluster: sc, id: i, zone: size === 1 ? ZONES[0] : ZONES[i % 3],
    state: 'up', role: leader ? 'leader' : 'follower', term, lagEntries: leader ? 0 : i === 2 ? 2 : 0,
    holdsCatalog: sc === 0, version: '2.13.0',
    clientAddress: `queen-${sc}-${i}.queen:6632`, raftAddress: `queen-${sc}-${i}.queen:6633`,
    reportedAt: iso(now - 1200 - i * 900), uptimeSeconds: 3 * 86400 + sc * 3600 + i * 60,
    cpu: { cores: 8, usedCores: used },
    memory: { limitBytes: 32 * GB, usedBytes: memUsed, anonBytes: Math.round(memUsed * 0.66) },
    disk: { totalBytes: 750 * GB, usedBytes: Math.round((48 + load * 9 + i) * GB), readBytesPerSecond: 0, writeBytesPerSecond: Math.round((4 + load * 2.4) * 1024 ** 2) },
    network: { receivedBytesPerSecond: Math.round((1 + load * 0.6) * 1024 ** 2), sentBytesPerSecond: Math.round((2 + load * 1.1) * 1024 ** 2) },
    ...over,
  }
}

function subCluster(id, { size = 3, now, term = 12, over = {} } = {}) {
  return {
    id, state: 'active', nodes: Array.from({ length: size }, (_, i) => `queen-${id}-${i}`),
    leader: `queen-${id}-0`, term, lagEntriesMax: size > 1 ? 2 : 0, clusterVersion: 10,
    tenantsAtHome: id === 0 ? 1 : 0,
    pending: 0, processing: 0, deadLetters: [17, 3, 41, 0][id] ?? 0,
    hot: false, crossSteps: size > 1, crossStepsWaiting: 0, movesRunning: 0,
    holdsHistoryFor: [], ...over,
  }
}

function move(id, over) {
  return {
    id, tenant: '', namespaces: [], from: 0, to: 1, step: 'done', startedBy: 'person',
    startedAt: null, endedAt: null, messages: { bytesCopied: 0, bytesTotal: 0 }, rows: { copied: 0, total: 0, passes: 0, lastPassRows: null },
    estimatedPauseMs: null, frozenAt: null, freezeDeadlineAt: null, pausedMs: null, keepUntil: null, error: null, canCancel: false, canUndo: false,
    ...over,
  }
}

/**
 * The world of one state: { catalog, nodes, subClusters, namespaces (every
 * one), pairs, moves, advice, history }. The answers are made from it each
 * time they are asked (fixture.js), so a move started here changes them.
 */
export function buildState(state, now = Date.now()) {
  if (!STATES.includes(state)) throw new Error(`QUEEN_DEV_CLUSTER_FIXTURE=${state}: the states are ${STATES.join(', ')}`)
  if (state === 'none') return null
  const four = state === 'moving' || state === 'joining'
  const ids = four ? [0, 1, 2, 3] : [0, 1, 2]
  let namespaces = NAMESPACES.map(namespace)
  if (state === 'calm') namespaces.push(...LAB.map(namespace))
  if (state === 'moving') for (const n of namespaces) if (n.name === 'search' || n.name === 'audit') n.subCluster = 3
  if (state === 'single') {
    // the one-node sub-cluster holds one namespace; the others hold the rest
    for (const n of namespaces) if (n.subCluster === 2) n.subCluster = n.name === 'sessions' ? 2 : ['mail', 'audit'].includes(n.name) ? 0 : 1
  }
  const pairs = PAIRS.map(([tenant, a, b, steps]) => ({ tenant, a, b, sameSubCluster: false, stepsPerSecond: steps }))

  const load = (id) => namespaces.filter((n) => n.subCluster === id).reduce((s, n) => s + n.pushPerSecond, 0) / 1000 * 1.3
  const terms = [12, 9, 15, 4]
  const subClusters = ids.map((id) => subCluster(id, { now, term: terms[id], size: state === 'single' && id === 2 ? 1 : 3 }))
  let nodes = subClusters.flatMap((s) => s.nodes.map((_, i) => node(s.id, i, { size: s.nodes.length, load: load(s.id), now, term: s.term })))
  if (state === 'single') {
    const one = subClusters.find((s) => s.id === 2)
    Object.assign(one, { crossSteps: false, lagEntriesMax: 0 })
  }
  if (state === 'calm') subClusters.find((s) => s.id === 1).tenantsAtHome = 1
  if (state === 'joining') {
    const s3 = subClusters.find((s) => s.id === 3)
    Object.assign(s3, { state: 'joining', lagEntriesMax: 18_400, tenantsAtHome: 0 })
    nodes = nodes.map((n) => (n.subCluster !== 3 ? n : {
      ...n, state: n.id === 0 ? 'up' : 'joining', role: n.id === 0 ? 'leader' : 'catchingUp', lagEntries: n.id === 0 ? 0 : 18_400 - n.id * 6100,
      uptimeSeconds: 240 - n.id * 30, cpu: { cores: 8, usedCores: 0.4 + n.id * 0.3 },
    }))
  }
  if (state === 'advice') {
    // sub-cluster 1's busiest node over its line; sub-cluster 0's too, where what it holds must stay together
    nodes = nodes.map((n) => (n.name === 'queen-1-2' ? { ...n, cpu: { cores: 8, usedCores: 7.4 } } : n.name === 'queen-0-2' ? { ...n, cpu: { cores: 8, usedCores: 7.6 } } : n))
    for (const s of subClusters) if (s.id === 0 || s.id === 1) s.hot = true
  }
  if (state === 'trouble') {
    const s2 = subClusters.find((s) => s.id === 2)
    Object.assign(s2, { leader: null, term: 17, lagEntriesMax: null })
    nodes = nodes.map((n) => (n.subCluster !== 2 ? n : n.id === 0
      ? { ...n, role: 'follower', term: 17, lagEntries: null }
      : { ...n, state: 'notReporting', role: 'follower', reportedAt: iso(now - (n.id === 1 ? 190_000 : 160_000)) }))
  }

  const moves = []
  if (state !== 'single') {
    moves.push(move('m-01JF9Q2D7X', {
      namespaces: ['reports'], from: 1, to: 2, startedAt: iso(now - 5 * H - 12 * MIN), endedAt: iso(now - 5 * H - 4 * MIN),
      messages: { bytesCopied: Math.round(0.9 * GB), bytesTotal: Math.round(0.9 * GB) }, rows: { copied: 2300, total: 2300, passes: 2, lastPassRows: 14 },
      estimatedPauseMs: 1100, frozenAt: iso(now - 5 * H - 4 * MIN - 2000), pausedMs: 840, keepUntil: iso(now - 4 * H - 4 * MIN),
    }))
  } else {
    moves.push(move('m-01JF9P0B1C', {
      namespaces: ['sessions'], from: 0, to: 2, startedBy: 'placement', startedAt: iso(now - 6 * H), endedAt: iso(now - 6 * H + 3 * MIN),
      messages: { bytesCopied: Math.round(0.3 * GB), bytesTotal: Math.round(0.3 * GB) }, rows: { copied: 410000, total: 410000, passes: 4, lastPassRows: 310 },
      estimatedPauseMs: 1600, frozenAt: iso(now - 6 * H + 3 * MIN - 2000), pausedMs: 1320, keepUntil: iso(now - 5 * H + 3 * MIN),
    }))
  }
  if (state === 'calm') {
    moves.push(move('m-01JFA8M0QH', {
      namespaces: ['invoices'], from: 2, to: 0, step: 'keeping', startedAt: iso(now - 21 * MIN), endedAt: iso(now - 12 * MIN),
      messages: { bytesCopied: Math.round(0.7 * GB), bytesTotal: Math.round(0.7 * GB) }, rows: { copied: 9100, total: 9100, passes: 3, lastPassRows: 40 },
      estimatedPauseMs: 1500, frozenAt: iso(now - 12 * MIN - 2000), pausedMs: 1350, keepUntil: iso(now + 48 * MIN), canUndo: true,
    }))
  }
  if (state === 'moving') {
    moves.push(move('m-01JFAB3K9Q', {
      namespaces: ['analytics'], from: 1, to: 3, step: 'copyingMessages', startedBy: 'advice', startedAt: iso(now - 8 * MIN),
      messages: { bytesCopied: Math.round(7.9 * GB), bytesTotal: 12 * GB }, rows: { copied: 0, total: 15000, passes: 0, lastPassRows: null },
      estimatedPauseMs: 1800, canCancel: true,
    }))
    moves.push(move('m-01JFAC1R2T', {
      namespaces: ['mail'], from: 2, to: 0, step: 'following', startedAt: iso(now - 14 * MIN),
      messages: { bytesCopied: Math.round(4.4 * GB), bytesTotal: Math.round(4.4 * GB) }, rows: { copied: 18000, total: 18000, passes: 3, lastPassRows: 210 },
      estimatedPauseMs: 600, canCancel: true,
    }))
    namespaces.find((n) => n.name === 'analytics').move = 'm-01JFAB3K9Q'
    namespaces.find((n) => n.name === 'mail').move = 'm-01JFAC1R2T'
  }
  if (state === 'trouble') {
    moves.push(move('m-01JFA2W8KD', {
      namespaces: ['payments'], from: 0, to: 1, step: 'failed', startedAt: iso(now - 47 * MIN), endedAt: iso(now - 41 * MIN),
      messages: { bytesCopied: Math.round(1.6 * GB), bytesTotal: Math.round(1.6 * GB) }, rows: { copied: 0, total: 22800, passes: 0, lastPassRows: null },
      estimatedPauseMs: 14200, error: { code: 'pause_too_long', message: 'the pause would be about 14 s, over the 10 s a move may take' },
    }))
  }

  const advice = []
  if (state === 'advice') {
    advice.push({
      id: 'a-01JFAB7ZX2', kind: 'move', what: 'Move analytics from sub-cluster 1 to sub-cluster 2',
      why: 'queen-1-2 has used 7.4 of its 8 cores for 10 minutes',
      move: { tenant: '', namespaces: ['analytics'], from: 1, to: 2 },
      cost: { bytesToCopy: 12 * GB, pauseMs: 2000, estimatedSeconds: 210, crossStepsPerSecondDelta: 0 },
      after: 'queen-1-2 at about 5.2 cores', state: 'waiting', createdAt: iso(now - 30_000), endedAt: null, startedMove: null,
    })
    advice.push({
      id: 'a-01JFAB9K4M', kind: 'resize', what: 'Give the nodes of sub-cluster 0 bigger machines',
      why: 'queen-0-2 has used 7.6 of its 8 cores for 14 minutes, and billing, ledger and payments must stay together',
      move: null, cost: null, after: '', state: 'waiting', createdAt: iso(now - 4 * MIN), endedAt: null, startedMove: null,
    })
    advice.push({
      id: 'a-01JF9X4T6P', kind: 'move', what: 'Move mail from sub-cluster 2 to sub-cluster 0',
      why: 'queen-2-1 had used 7.1 of its 8 cores for 10 minutes',
      move: { tenant: '', namespaces: ['mail'], from: 2, to: 0 },
      cost: { bytesToCopy: Math.round(4.4 * GB), pauseMs: 900, estimatedSeconds: 75, crossStepsPerSecondDelta: 3.3 },
      after: 'queen-2-1 at about 5.0 cores', state: 'dismissed', createdAt: iso(now - 3 * H - 20 * MIN), endedAt: iso(now - 3 * H), startedMove: null,
    })
  }

  // the bigger cluster's answer leaves some namespaces out (the reports name each sub-cluster's busiest)
  const rest = state === 'moving' ? { count: 12, pushPerSecond: 3.1, popPerSecond: 3.0, ackPerSecond: 3.0, storedBytes: 1048576 } : null
  return {
    catalog: { members: ['queen-0-0', 'queen-0-1', 'queen-0-2'], leader: 'queen-0-1', hasMajority: true },
    nodes, subClusters, namespaces, pairs, moves, advice, rest, version: 1287,
  }
}

/**
 * The last `from`..`to` of every node and sub-cluster, a value a minute, made
 * up from what each reports now: a slow wave and a little noise. A node that
 * is not reporting, and a sub-cluster with no leader, have no values for their
 * last minutes.
 */
export function historyOf(world, current, { from, to }) {
  const step = 60_000
  const start = Math.floor(from / step) * step
  const count = Math.max(1, Math.min(1440, Math.round((to - start) / step)))
  const wave = (seed, i, amp = 0.08) => 1 + amp * Math.sin(i / 7 + seed) + (amp / 2) * Math.sin(i / 2.3 + seed * 3)
  const series = (base, seed, gapFrom = Infinity, amp) => Array.from({ length: count }, (_, i) => (base == null || start + i * step >= gapFrom ? null : Math.round(base * wave(seed, i, amp) * 1000) / 1000))
  const nodes = {}
  for (const n of current.nodes) {
    const gap = n.state === 'notReporting' ? Date.parse(n.reportedAt) : Infinity
    const seed = n.subCluster * 3 + n.id
    nodes[n.name] = {
      cpuUsedCores: series(n.cpu.usedCores, seed, gap),
      memoryUsedBytes: series(n.memory.usedBytes, seed + 1, gap, 0.01),
      diskUsedBytes: series(n.disk.usedBytes, seed + 2, gap, 0.002),
      diskWriteBytesPerSecond: series(n.disk.writeBytesPerSecond, seed + 3, gap),
      networkSentBytesPerSecond: series(n.network.sentBytesPerSecond, seed + 4, gap),
      networkReceivedBytesPerSecond: series(n.network.receivedBytesPerSecond, seed + 5, gap),
    }
  }
  const subClusters = {}
  for (const s of current.subClusters) {
    const gap = s.leader ? Infinity : to - 4 * step
    const rates = world.namespaces.filter((n) => n.subCluster === s.id)
    const push = rates.reduce((a, n) => a + n.pushPerSecond, 0)
    subClusters[String(s.id)] = {
      pushPerSecond: series(push, s.id, gap),
      popPerSecond: series(push * 0.998, s.id + 0.2, gap),
      ackPerSecond: series(push * 0.996, s.id + 0.4, gap),
      pending: series(Math.round(push * 0.8), s.id + 0.6, gap, 0.3),
      busiestNodeUsedCores: series(s.busiestNode?.usedCores ?? null, s.id + 0.8, gap, 0.05),
    }
  }
  return { stepSeconds: 60, from: iso(start), to: iso(start + count * step), nodes, subClusters }
}
