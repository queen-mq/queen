// The nodes of a cluster made of sub-clusters (PLAN_GROUPS_AND_MOVES.md), from
// the one read that names them all: GET /api/v1/cluster, as readCluster
// (catalog.js) keeps it. GET /api/v1/raft/members names the nodes of ONE
// sub-cluster, the group of the node asked.
//
// Each node row is read as a block of GET /api/v1/raft/members, and each
// sub-cluster's nodes as a members answer of their own, so its Raft group is
// judged as a group (its leader, its majority) by the code that reads a
// cluster of one group (useBrokerStatus.js brokerStatus, useRaftCluster.js
// clusterView). Then all of them together: one status and one view, sub-cluster
// after sub-cluster, for the top bar and the Cluster page's Nodes and Log and
// store tabs. A node row says its log, store, Raft traffic, work and disk gate
// from 2.13 (`log`, `store`, `raft`, `work`, `disk.highPct`); a node of an
// older release says none of it, and its cells read "–".
// Pure: test/catalog-nodes.test.js.
import { brokerStatus } from '../../composables/useBrokerStatus.js'
import { clusterView } from '../../composables/useRaftCluster.js'
import { SEV_BAD, SEV_NONE, SEV_WARN } from '../../composables/useSeverity.js'

const num = (v) => {
  if (v === null || v === undefined || v === '') return null
  const x = Number(v)
  return Number.isFinite(x) ? x : null
}
const obj = (v) => (v && typeof v === 'object' ? v : {})

const RANK = { [SEV_NONE]: 0, [SEV_WARN]: 1, [SEV_BAD]: 2 }
const worst = (a, b) => ((RANK[b] || 0) > (RANK[a] || 0) ? b : a)
const sumOrNull = (vs) => {
  const known = vs.filter((v) => v !== null && v !== undefined)
  return known.length ? known.reduce((a, b) => a + b, 0) : null
}

// The overview's role (in its sub-cluster's group) as a member's state: a node
// catching up is a follower behind; one whose group has no leader it knows is
// waiting for an election.
const STATE = { leader: 'leader', follower: 'follower', catchingUp: 'follower', unknown: 'candidate' }

/** One node row of GET /api/v1/cluster as a block of GET /api/v1/raft/members. */
export function memberOfNode(n) {
  const silent = n.state === 'notReporting'
  const cpu = obj(n.cpu)
  const mem = obj(n.memory)
  const disk = obj(n.disk)
  const log = obj(n.log)
  const store = obj(n.store)
  const raft = obj(n.raft)
  const work = obj(n.work)
  const net = obj(n.network)
  const total = num(disk.totalBytes)
  const used = num(disk.usedBytes)
  const sent = num(raft.sentBytesPerSecond)
  const received = num(raft.receivedBytesPerSecond)
  const netIn = num(net.receivedBytesPerSecond)
  const netOut = num(net.sentBytesPerSecond)
  const connections = num(work.connections)
  const rates = ['commitsPerSecond', 'commandsPerSecond', 'transactionsPerSecond'].map((k) => num(work[k]))
  return {
    nodeId: num(n.id),
    hostname: n.name || null,
    raftAddr: n.raftAddress || null,
    httpAddr: n.clientAddress || null,
    role: 'voter',
    state: silent ? 'unreachable' : STATE[n.role] || 'candidate',
    reachable: !silent,
    error: silent ? (n.reportedAt ? `It has not reported since ${n.reportedAt}.` : 'It has not reported.') : null,
    term: num(n.term),
    appliedIndex: num(n.applied),
    lagEntries: num(n.lagEntries),
    heartbeatAgeMs: num(n.heartbeatAgeMs),
    log: { bytes: num(log.bytes), files: num(log.files) },
    store: {
      mapBytes: num(store.mapBytes), usedBytes: num(store.usedBytes), mapUsedPct: num(store.mapUsedPct),
      readersInUse: num(store.readers), maxReaders: num(store.maxReaders),
    },
    version: n.version || null,
    uptimeSeconds: num(n.uptimeSeconds),
    host: {
      // percent of ONE core, as a member block says it
      cpuPct: num(cpu.usedCores) === null ? null : num(cpu.usedCores) * 100,
      cpus: num(cpu.cores),
      rssBytes: num(mem.usedBytes),
      anonBytes: num(mem.anonBytes),
      memLimitBytes: num(mem.limitBytes),
      disk: total === null || used === null ? null : {
        totalBytes: total, usedBytes: used, usedPct: total > 0 ? (used * 100) / total : 0,
        gate: disk.gate !== false, highPct: num(disk.highPct), lowPct: num(disk.lowPct), writesRefused: disk.writesRefused === true,
      },
    },
    traffic: sent === null && received === null ? null : {
      windowSeconds: num(raft.windowSeconds),
      raft: {
        sentBytesPerSec: sent,
        receivedBytesPerSec: received,
        snapshot: { sentBytesPerSec: num(raft.snapshotSentBytesPerSecond), receivedBytesPerSec: num(raft.snapshotReceivedBytesPerSecond) },
      },
      network: netIn === null && netOut === null ? null : { receivedBytesPerSec: netIn, sentBytesPerSec: netOut },
    },
    work: connections === null && rates.every((r) => r === null) ? null : {
      windowSeconds: num(work.windowSeconds),
      commitsPerSec: rates[0],
      commandsPerSec: rates[1],
      transactionsPerSec: rates[2],
      connections: connections === null ? {} : { all: connections },
    },
  }
}

/** The sub-clusters the overview names, by number. */
export function subClusterIds(data) {
  const ids = new Set()
  for (const n of data?.nodes || []) if (num(n.subCluster) !== null) ids.add(num(n.subCluster))
  for (const s of data?.subClusters || []) if (num(s.id) !== null && s.state !== 'retired') ids.add(num(s.id))
  return [...ids].sort((a, b) => a - b)
}

/** Sub-cluster `sc`'s nodes as a GET /api/v1/raft/members answer of their own. */
export function membersOf(data, sc) {
  const nodes = (data?.nodes || []).filter((n) => num(n.subCluster) === sc).slice().sort((a, b) => (num(a.id) ?? 0) - (num(b.id) ?? 0))
  const leader = nodes.find((n) => n.role === 'leader' && n.state !== 'notReporting')
  return {
    engine: 'raft',
    clusterId: `sub-cluster-${sc}`,
    leaderId: leader ? num(leader.id) : null,
    term: leader ? num(leader.term) : null,
    self: null,
    voters: nodes.length,
    members: nodes.map(memberOfNode),
  }
}

/**
 * Every sub-cluster with a node: `[{ id, payload, status, view }]`, its
 * members answer and what brokerStatus and clusterView make of it.
 */
export function subClustersOf(data) {
  return subClusterIds(data)
    .map((id) => {
      const payload = membersOf(data, id)
      return { id, payload, status: brokerStatus(payload), view: clusterView(payload) }
    })
    .filter((s) => s.payload.members.length)
}

function summarise(parts, key) {
  let top = null
  let sev = SEV_NONE
  const per = []
  for (const p of parts) {
    const m = p.status[key]
    if (m.top && (!top || m.top.share > top.share)) top = m.top
    sev = worst(sev, m.sev)
    per.push(...m.per)
  }
  return { top, sev, per }
}

/**
 * Every sub-cluster's status as one, in brokerStatus's shape: the nodes,
 * sub-cluster after sub-cluster; each measure's fullest node; the voters of
 * all of them, and the gravest sub-cluster's alert (a majority is a
 * sub-cluster's own). Commits are each group's own log's, added. `leaders`
 * says each sub-cluster's leader; `leader` is them all, or null while one
 * sub-cluster has none. null when no sub-cluster is read.
 */
export function wholeStatus(subs) {
  const parts = (subs || []).filter((s) => s.status)
  if (!parts.length) return null
  const raft = parts.map((p) => p.status.raft)
  const alerts = parts
    .filter((p) => p.status.raft.alert)
    .map((p) => ({ ...p.status.raft.alert, title: `Sub-cluster ${p.id}: ${p.status.raft.alert.title}` }))
    .sort((a, b) => (RANK[b.level] || 0) - (RANK[a.level] || 0))
  const leaders = parts.map((p) => ({ subCluster: p.id, name: p.status.raft.leader || null }))
  const lags = raft.map((r) => r.lagMax).filter((v) => v !== null)
  const works = parts.map((p) => p.status.work).filter(Boolean)
  const of = (k) => works.map((w) => w[k])
  const commits = sumOrNull(of('commits'))
  const commands = sumOrNull(of('commands'))
  const byListener = {}
  for (const w of works) for (const [k, v] of Object.entries(w.byListener || {})) byListener[k] = (byListener[k] || 0) + v
  const windows = of('windowSeconds').filter((v) => v !== null)
  const cpu = summarise(parts, 'cpu')
  const mem = summarise(parts, 'mem')
  const disk = summarise(parts, 'disk')
  const raftSev = raft.reduce((s, r) => worst(s, r.sev), SEV_NONE)
  return {
    nodes: parts.flatMap((p) => p.status.nodes),
    cpu,
    mem,
    disk,
    raft: {
      single: false,
      voters: raft.reduce((s, r) => s + (r.voters || 0), 0),
      up: raft.reduce((s, r) => s + (r.up || 0), 0),
      hasQuorum: raft.every((r) => r.hasQuorum !== false),
      leader: leaders.every((l) => l.name) ? leaders.map((l) => l.name).join(', ') : null,
      leaders,
      term: null,
      lagMax: lags.length ? Math.max(...lags) : null,
      sev: raftSev,
      alert: alerts[0] || null,
      wire: sumOrNull(raft.map((r) => r.wire)),
    },
    work: works.length ? {
      commits,
      commands,
      perCommit: commits && commands !== null ? commands / commits : null,
      transactions: sumOrNull(of('transactions')),
      connections: sumOrNull(of('connections')),
      byListener,
      nodes: works.reduce((s, w) => s + (w.nodes || 0), 0),
      windowSeconds: windows.length ? Math.max(...windows) : null,
    } : null,
    sev: [cpu.sev, mem.sev, disk.sev, raftSev].reduce(worst, SEV_NONE),
    subClusters: parts.map((p) => p.id),
  }
}

/**
 * Every sub-cluster's view as one, in clusterView's shape: its rows in the
 * order of wholeStatus's nodes, each with its `subCluster` and a key unique in
 * the cluster (node ids repeat across sub-clusters); the voters of all.
 */
export function wholeView(subs) {
  const parts = (subs || []).filter((s) => s.view)
  if (!parts.length) return null
  const q = parts.map((p) => p.view.quorum)
  const rows = parts.flatMap((p) => p.view.rows.map((r) => ({ ...r, key: `${p.id}:${r.key}`, subCluster: p.id })))
  return {
    clusterId: null,
    leaderId: null,
    leader: parts.length === 1 ? parts[0].view.leader : null,
    term: parts.length === 1 ? parts[0].view.term : null,
    self: null,
    rows,
    quorum: {
      voters: q.reduce((s, x) => s + x.voters, 0),
      up: q.reduce((s, x) => s + x.up, 0),
      down: q.reduce((s, x) => s + x.down, 0),
      learners: q.reduce((s, x) => s + x.learners, 0),
      majority: null,
      hasQuorum: q.every((x) => x.hasQuorum !== false),
      spare: Math.min(...q.map((x) => x.spare)),
      severity: q.reduce((s, x) => worst(s, x.severity), SEV_NONE),
    },
    singleNode: false,
    subClusters: parts.map((p) => p.id),
  }
}
