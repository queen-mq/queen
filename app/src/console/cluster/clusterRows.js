// The Cluster page's two tables, its charts and its words, from the models of
// clusterViews.js. Pure: test/cluster-rows.test.js.
import { formatMapPct } from '../../composables/useRaftCluster.js'
import { niceUnit, plainValue } from '../../ui/chartMath.js'
import { BIT_UNITS } from '../../composables/useTraffic.js'
import { count, ms, nameOf, nodeRows, pct, size, storeRows, toneOf } from './clusterViews.js'

const num = (v) => (v === null || v === undefined || v === '' || !Number.isFinite(Number(v)) ? null : Number(v))
const none = { text: '–', dim: true }

// ---- the tables -------------------------------------------------------------

/**
 * The nodes, one row each, in node-id order: { key, name, needs, error, cells }.
 * A cell is { text, level, tick, dim, strong, mark, title }: `mark` is a red
 * ring, `level` and `tick` (where writes stop) are 0..1.
 */
export function nodeCells(status, view) {
  return nodeRows(status, view).map((row, i) => {
    const n = status.nodes[i]
    const base = { key: row.name, name: row.name, leader: row.leader }
    if (row.unreachable) return { ...base, needs: true, error: row.error || 'It did not answer.', role: row.role.toLowerCase(), cells: {} }
    const held = num(n.mem?.held)
    const limit = num(n.mem?.limit)
    const cells = {
      role: { text: row.role.toLowerCase(), bold: row.leader, mark: !!row.roleTone },
      version: { text: row.version },
      up: { text: row.up },
      cpu: num(n.cpu?.share) === null ? none : { text: row.cpu, level: n.cpu.share, mark: !!row.cpuTone, title: n.cpu.cpus ? `Of its ${n.cpu.cpus} cores` : '' },
      memory: held === null ? none : { text: size(held), mark: !!row.memoryTone, title: limit ? `${pct(held / limit)} of ${size(limit)}` : '' },
      disk: row.disk.used === null ? none : {
        text: row.disk.text, level: row.disk.used / 100, tick: row.disk.gate === null ? null : row.disk.gate / 100, mark: !!row.disk.tone,
        title: row.disk.gate === null ? '' : `It stops taking writes at ${row.disk.gate}%`,
      },
      behind: row.leader ? { text: '0', dim: true } : { text: row.behind, dim: row.behind === '0' || row.behind === '–', mark: !!row.behindTone, title: 'Log entries behind the leader' },
      heard: row.leader ? { text: 'now', dim: true } : n.heartbeatMs === null || n.heartbeatMs === undefined ? none : { text: ms(n.heartbeatMs), mark: !!row.heardTone, title: 'How long ago the leader heard from it' },
    }
    return { ...base, needs: Object.values(cells).some((c) => c.mark), cells }
  })
}

/** Each node's log and store, in the same order and the same shape. */
export function storeCells(status, view) {
  return storeRows(status, view).map((row, i) => {
    const r = view?.rows?.[i] || {}
    const base = { key: row.name, name: row.name, leader: row.leader }
    if (row.unreachable) return { ...base, needs: true, error: row.error || 'It did not answer.', role: 'unreachable', cells: {} }
    const cell = (v, text, more = {}) => (num(v) === null ? none : { text, ...more })
    return {
      ...base, needs: !!row.mapTone,
      cells: {
        applied: cell(r.applied, row.applied, { bold: true, title: row.appliedNote }),
        log: cell(r.logBytes, row.log),
        files: cell(r.logFiles, count(r.logFiles)),
        map: cell(r.mapBytes, size(r.mapBytes)),
        used: cell(r.mapUsed, row.used, { mark: !!row.mapTone, title: r.mapPct == null ? '' : `${formatMapPct(r.mapPct)} of its map. From 85% it takes no new writes.` }),
        readers: cell(r.readers, count(r.readers), { title: r.maxReaders == null ? '' : `Of ${count(r.maxReaders)} at once` }),
      },
    }
  })
}

// ---- beside them: the whole cell ----------------------------------------------

/**
 * The cell in numbers, all its nodes together: who leads (each sub-cluster's
 * leader, in a cluster made of sub-clusters), how far behind the furthest
 * follower is and which answered the longest ago, the network and the
 * connections. A value is null when no node says it.
 */
export function cellNumbers(status, view) {
  if (!status) return null
  const followers = status.nodes.filter((n) => !n.isLeader && !n.unreachable)
  const most = (of) => followers.reduce((m, n) => (num(of(n)) === null ? m : Math.max(m ?? 0, of(n))), null)
  const network = status.nodes.reduce((s, n) => (n.traffic?.network ? (s ?? 0) + (n.traffic.network.received || 0) + (n.traffic.network.sent || 0) : s), null)
  const at = status.nodes.findIndex((n) => n.isLeader)
  // A cluster made of sub-clusters (catalogNodes.js wholeStatus): each
  // sub-cluster's group has its leader.
  const leaders = (status.raft?.leaders?.length || 0) > 1 ? status.raft.leaders : null
  return {
    leader: leaders ? leaders.map((l) => l.name || 'none').join(', ') : at < 0 ? null : nameOf(status.nodes[at], view?.rows?.[at]),
    leaders,
    leaderNeeds: !!leaders && leaders.some((l) => !l.name),
    followers: followers.length,
    behind: most((n) => n.lag),
    slowest: most((n) => n.heartbeatMs),
    network,
    connections: status.work?.connections ?? null,
    behindNeeds: followers.some((n) => toneOf(n.lagSeverity)),
    slowNeeds: followers.some((n) => toneOf(n.heartbeatSeverity)),
  }
}

/**
 * What the header says: { text, needs, title }; null while it is read, false
 * when it cannot be (the page says why).
 * @param {object} v clusterViews verdictOf's answer
 */
export function cellAnswer(v, { issues = [], status = null, view = null, link = null } = {}) {
  if (v.loading) return null
  if (!status) return false
  if (issues.length) return { text: issues.length === 1 ? issues[0].title : `${issues.length} things need you`, needs: true, title: issues.length === 1 ? issues[0].why || '' : '' }
  if (link?.tone) return { text: 'The standby link needs you', needs: true }
  if (status.raft.single) return { text: 'One node, so nothing replicates its log' }
  if (!status.raft.leader) return { text: 'No node leads', needs: true }
  const learners = view?.quorum?.learners || 0
  const voters = status.raft.voters || status.nodes.length
  return { text: learners ? `All ${voters} voters are voting` : `All ${voters} nodes are voting`, title: v.sub || '' }
}

/** The Standby line: { value, title }, from clusterViews linkModel; null while it is read. */
export function standbyWords(link) {
  if (!link || link.loading) return null
  if (link.role === 'standby') return { value: 'of another', title: 'This cluster is a standby' }
  if (link.role === 'promoted') return { value: 'promoted', title: 'It was a standby, and takes writes now' }
  if (link.readers?.length) return { value: link.readers.length === 1 ? link.readers[0] : String(link.readers.length), title: 'What follows this cluster' }
  return link.role === 'primary' ? { value: 'no', title: '' } : { value: '–', title: '' }
}

// ---- the charts ---------------------------------------------------------------

const UNITS = {
  bytes: [['B', 1], ['KB', 1024], ['MB', 1024 ** 2], ['GB', 1024 ** 3], ['TB', 1024 ** 4]],
  rate: [['B/s', 1], ['KB/s', 1024], ['MB/s', 1024 ** 2], ['GB/s', 1024 ** 3]],
  // the network and the Raft port (12-07): bits a second, 1000-based, from the bytes the broker gives
  // (useTraffic.js BIT_UNITS, whose `div` is in bytes); without it they drew bare bytes a second
  bits: BIT_UNITS.map((u) => [u.label, u.div]),
}
// What each is, in the words beside its title.
const WHAT = {
  cpu: 'of its cores, %', memory: 'resident', disk: 'of the data disk, %', network: 'in and out', raft: 'in and out', connections: 'open',
  commits: 'entries into the log, a second', transactions: 'committed, a second', log: 'size on its disk', store: 'used of its map, %',
}
const WHY = {
  memory: 'Resident memory: what the broker holds, and the store’s file pages, which the kernel drops first',
  connections: 'Clients, and the other nodes',
  transactions: 'As each node answered them',
}
/** A value with as many digits as it needs: 453, 22.4, 2.41, 0.25. */
export function figure(v) {
  const x = num(v)
  if (x === null) return '–'
  const a = Math.abs(x)
  return a >= 100 ? Math.round(x).toLocaleString('en-US') : String(parseFloat(x.toFixed(a >= 10 ? 1 : 2)))
}
/** A share of the charts, as the table says it: whole, but for a sliver. */
const percentOf = (v) => `${v >= 1 || v === 0 ? Math.round(v) : parseFloat(v.toFixed(2))}%`
const lastOf = (points) => { for (let i = points.length - 1; i >= 0; i--) if (points[i][1] !== null) return points[i][1]; return null }
const meanOf = (points) => { const v = points.map((p) => p[1]).filter((x) => x !== null); return v.length ? v.reduce((a, b) => a + b, 0) / v.length : null }

/**
 * One chart of clusterViews chartsOf, ready to draw: its values in one unit,
 * so its axis is round, the leader's line first (bright) and the others'
 * after it, and what each stands at (its mean, when the window is past).
 *
 * @param {object} c       one of chartsOf().charts
 * @param {string|null} leader  the leader's name
 * @param {boolean} live   the window ends now
 * @returns {{ id, title, what, extra, why, floor, has, none, series, lead, rest, between, format, axis }}
 *   `lead` is the leader's number, `rest` the others': "12% and 11%", or
 *   "9% to 12%" for more than two
 */
export function chartToDraw(c, leader, live = true) {
  let top = 0
  for (const s of c.series) for (const [, v] of s.points) if (v !== null && v > top) top = v
  const [unit, div] = UNITS[c.unit] ? niceUnit(UNITS[c.unit], top) : [c.unit === 'pct' ? '%' : '', 1]
  const said = (v) => (c.unit === 'pct' ? percentOf(v) : figure(v))
  const lines = c.series.map((s) => ({ id: s.id, label: s.label, points: s.points.map(([t, v]) => [t, v === null ? null : v / div]) }))
  const first = lines.find((s) => s.id === leader)
  const others = lines.filter((s) => s !== first)
  const stands = (s) => (live ? lastOf(s.points) : meanOf(s.points))
  const values = others.map(stands).filter((v) => v !== null)
  const words = values.length > 2
    ? [Math.min(...values), Math.max(...values)].map(said)
    : values.map(said)
  const lead = first ? stands(first) : null
  return {
    id: c.id, title: c.title, why: WHY[c.id] || '', has: c.has, none: c.none, floor: c.unit === 'pct' ? 10 : c.unit === 'count' ? 4 : 0,
    what: c.has && c.sub === '% of one core' ? 'of one core, %' : c.has && UNITS[c.unit] ? `${WHAT[c.id]}, ${unit}` : WHAT[c.id] || '',
    // how many commands each commit took in
    extra: /commands each$/.test(c.sub) ? c.sub.split(', ').pop() : '',
    series: [...(first ? [{ ...first, second: false }] : []), ...others.map((s) => ({ ...s, second: true }))],
    lead: lead === null ? null : said(lead),
    rest: words, between: values.length > 2 ? 'to' : 'and',
    format: (v) => `${figure(v)}${c.unit === 'pct' ? '%' : unit ? ` ${unit}` : ''}`,
    axis: plainValue,
  }
}

/** What the header says of the versions: one, or that they differ. */
export const versionFact = (versions) => (!versions.list.length ? null : versions.mixed
  ? { value: versions.list.join(', '), label: 'in use' }
  : { value: versions.list[0], label: 'on every node' })

/**
 * The note beside "In this cell"'s leader: the term it leads in (a node's
 * details say it too). The header said it until the one-column frame.
 */
export const termNote = (term) => (term == null || !Number.isFinite(Number(term)) ? '' : `term ${count(term)}`)

/**
 * "In this cell"'s row of the versions the nodes run: one for every node, or
 * each while they differ (a rolling upgrade, or a node left behind). The
 * one-column frame shows no header facts, so the version is said here too.
 * `loaded`: the nodes were read; until then the row waits.
 */
export function versionRow(versions, loaded) {
  const fact = loaded ? versionFact(versions) : null
  return {
    label: 'Version',
    value: !loaded ? null : fact ? fact.value : '–',
    note: !fact ? '' : versions.mixed ? 'mixed' : 'every node',
    needs: !!fact && versions.mixed,
    ...(fact && versions.mixed ? { title: 'The nodes run different versions: a rolling upgrade, or a node left behind' } : {}),
  }
}
