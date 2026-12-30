// The rows and the details of the Cluster page's Sub-clusters and Namespaces
// tabs, and what the Nodes tab adds to each node, from catalog.js readCluster.
// Pure: test/catalog-rows.test.js.

import { bytes, plural, whole } from '../../ui/numbers.js'
import { rate, span } from '../words.js'
import { isRunning, namesText, nsLabel, num, scName, scNeeds } from './catalog.js'
import { stepWords } from './moves.js'

const ROLE = { leader: 'leader', follower: 'follower', catchingUp: 'catching up' }
/** A node's part in its sub-cluster's group, in words: "leader", "follower", "catching up". */
export const roleWords = (role) => ROLE[role] || (role ? String(role) : '–')
const STATE = { joining: 'joining', notReporting: 'not reporting' }
/** A node's state when it is not plainly up: "joining", "not reporting"; '' when up. */
export const nodeStateWords = (state) => STATE[state] || ''

/** Cores used of the cores it may use: "7.1 of 8". */
export function coresText(used, cores) {
  const u = num(used); const c = num(cores)
  if (u === null) return '–'
  const said = u >= 10 ? String(Math.round(u)) : String(parseFloat(u.toFixed(1)))
  return c === null ? said : `${said} of ${whole(c)}`
}
const behindWords = (lag) => (num(lag) ? `behind by ${whole(lag)} ${num(lag) === 1 ? 'entry' : 'entries'}` : '')

// ---- the sub-clusters ----------------------------------------------------------

/**
 * One row a sub-cluster: { key, id, needs, leaderless, joining, retired,
 * single, tag, nodes, nodesText, leader, push, pop, ack, stored, namespaces,
 * queues, partitions, busiest, crossSteps }. `needs`: no leader, or a node of
 * it not reporting (the red ring); `tag` is its state in words when it is not
 * plainly active, said in words, never in red.
 */
export function subClusterRows(c) {
  if (!c) return []
  const byName = new Map(c.nodes.map((n) => [n.name, n]))
  return c.subClusters.map((s) => {
    const silent = s.nodes.filter((name) => byName.get(name)?.state === 'notReporting').length
    const joining = s.state === 'joining'
    const retired = s.state === 'retired'
    const single = s.nodes.length === 1
    const b = s.busiestNode && typeof s.busiestNode === 'object' ? s.busiestNode : null
    return {
      key: String(s.id), id: s.id,
      needs: scNeeds(s, c.nodes), leaderless: !retired && !joining && !s.leader, joining, retired, single,
      tag: retired ? 'retired' : joining ? 'joining' : single ? 'one node' : '',
      nodes: s.nodes.length, silent,
      nodesText: silent ? `${whole(s.nodes.length - silent)} of ${whole(s.nodes.length)}` : whole(s.nodes.length),
      leader: s.leader, term: num(s.term),
      push: num(s.pushPerSecond), pop: num(s.popPerSecond), ack: num(s.ackPerSecond),
      stored: num(s.storedBytes), namespaces: num(s.namespaces), queues: num(s.queues), partitions: num(s.partitions),
      busiest: b?.name ? { name: b.name, text: coresText(b.usedCores, b.cores), level: num(b.cores) ? Math.min(1, (num(b.usedCores) || 0) / num(b.cores)) : null, hot: s.hot === true } : null,
      crossSteps: typeof s.crossSteps === 'boolean' ? s.crossSteps : null,
    }
  })
}

/** The order the list takes once: what needs a person first, the retired last, else by number. */
export function subClusterOrder(rows) {
  const rank = (r) => (r.needs ? 0 : r.retired ? 2 : 1)
  return [...rows].sort((a, b) => rank(a) - rank(b) || a.id - b.id)
}

/**
 * What the Sub-clusters tab says first: { text, needs }. A sub-cluster
 * without a leader, then a node that is not reporting; else how many there are
 * and that each has its leader, and which are joining.
 */
export function subClustersAnswer(c) {
  if (!c) return null
  const rows = subClusterRows(c).filter((r) => !r.retired)
  const leaderless = rows.filter((r) => r.leaderless)
  if (leaderless.length) return { needs: true, text: leaderless.length === 1 ? `${scName(leaderless[0].id, true)} has no leader` : `${leaderless.length} sub-clusters have no leader` }
  const silent = c.nodes.filter((n) => n.state === 'notReporting')
  if (silent.length) return { needs: true, text: silent.length === 1 ? `${silent[0].name} is not reporting` : `${silent.length} nodes are not reporting` }
  if (!rows.length) return { text: 'No sub-cluster yet' }
  const joining = rows.filter((r) => r.joining)
  const active = rows.length - joining.length
  const base = active === 1 ? 'One sub-cluster, with its leader' : `${active} sub-clusters, all have a leader`
  if (!joining.length) return { text: base }
  return { text: `${active ? `${base}, and ` : ''}${joining.length === 1 ? `${scName(joining[0].id)} is joining` : `${joining.length} sub-clusters are joining`}`.replace(/^./, (x) => x.toUpperCase()) }
}

/**
 * One sub-cluster in full, for its detail: what it says first, its facts, its
 * nodes, the namespaces it owns, the old messages it holds for namespaces that
 * moved away, and whether it can be retired. null: no such sub-cluster.
 */
export function subClusterDetail(c, id, { now = Date.now() } = {}) {
  const s = c?.subClusters.find((x) => x.id === num(id))
  if (!s) return null
  const row = subClusterRows({ ...c, subClusters: [s] })[0]
  const byName = new Map(c.nodes.map((n) => [n.name, n]))
  const nodes = s.nodes.map((name) => {
    const n = byName.get(name) || { name, state: null, role: '' }
    const state = nodeStateWords(n.state)
    return {
      key: name, name, role: roleWords(n.role), term: num(n.term),
      sub: [n.term != null ? `term ${whole(n.term)}` : '', behindWords(n.lagEntries), n.holdsCatalog ? 'holds the catalog' : ''].filter(Boolean).join(', '),
      behind: behindWords(n.lagEntries), catalog: n.holdsCatalog === true,
      // what it is, in one line: "follower in term 12, behind by 2 entries, holds the catalog, zone-b"
      line: [`${roleWords(n.role)}${n.term != null ? ` in term ${whole(n.term)}` : ''}`, behindWords(n.lagEntries), n.holdsCatalog ? 'holds the catalog' : '', typeof n.zone === 'string' ? n.zone : '',
        n.state === 'notReporting' && n.reported != null ? `last report ${span(Math.max(0, now - n.reported) / 1000)} ago` : ''].filter(Boolean).join(', '),
      state, needs: n.state === 'notReporting', zone: typeof n.zone === 'string' ? n.zone : '',
      ago: n.state === 'notReporting' && n.reported != null ? `last report ${span(Math.max(0, now - n.reported) / 1000)} ago` : '',
    }
  })
  const silent = nodes.filter((n) => n.needs)
  const says = []
  if (row.retired) says.push({ text: 'Retired: it owns nothing, and its nodes can be deleted.' })
  else if (row.joining) says.push({ text: `Joining: it reports to the catalog${s.leader ? ` and ${s.leader} leads it` : ''}. It owns nothing until a namespace is placed or moved there.` })
  else if (!s.leader) {
    says.push({
      needs: true,
      text: silent.length
        ? `It has no leader: ${namesText(silent.map((n) => n.name))} ${silent.length === 1 ? 'is' : 'are'} not reporting. Its namespaces take no writes until most of its nodes are back.`
        : 'It has no leader, though its nodes report. Its namespaces take no writes until one of them leads.',
    })
  } else if (silent.length) {
    says.push({ needs: true, text: `${namesText(silent.map((n) => n.name))} ${silent.length === 1 ? 'is' : 'are'} not reporting. ${s.leader} still leads, so its namespaces take writes.` })
  } else {
    const lag = num(s.lagEntriesMax)
    says.push({ text: `${s.leader} leads${s.term != null ? ` in term ${whole(s.term)}` : ''}${row.single ? '.' : lag ? `; the furthest follower is ${behindWords(lag)}.` : ', and every follower keeps up.'}` })
  }
  if (row.single && !row.retired) says.push({ text: `One node: it keeps one copy of its data.${row.crossSteps === false ? ' It takes no part in steps across namespaces.' : ''}` })

  // short facts first (a detail's list of facts has a narrow column for their names)
  const facts = [
    ['Nodes', row.single ? 'one' : `${whole(row.nodes)}${row.silent ? `, ${whole(row.silent)} not reporting` : ''}`],
    ['Busiest', row.busiest ? `${row.busiest.name}, ${row.busiest.text} cores${row.busiest.hot ? ', over its line' : ''}` : '–'],
    ['Version', s.clusterVersion != null ? `cluster version ${whole(s.clusterVersion)}` : '–'],
  ]
  if (num(s.tenantsAtHome)) facts.push(['Home of', plural(s.tenantsAtHome, 'tenant')])
  if (num(s.movesRunning)) facts.push(['Moves', `${whole(s.movesRunning)} running`])

  const holds = [
    ['Namespaces', whole(s.namespaces)],
    ['Queues', whole(s.queues)],
    ['Partitions', whole(s.partitions)],
    ['Stored', bytes(s.storedBytes)],
    ['Rows of state', whole(s.stateRows)],
    ['Waiting', whole(s.pending)],
    ['Being worked on', whole(s.processing)],
    ['Dead letters', whole(s.deadLetters)],
    ['Steps across namespaces', row.crossSteps == null ? '–' : row.crossSteps ? 'takes part' : 'takes no part'],
  ]
  const owned = c.namespaces.shown.filter((x) => x.subCluster === s.id)
  const namespaces = owned
    .sort((a, b) => (num(b.pushPerSecond) || 0) - (num(a.pushPerSecond) || 0) || a.name.localeCompare(b.name))
    .map((x) => ({ key: nsKey(x), tenant: x.tenant, name: x.name, label: nsLabel(x.name), words: !x.name, push: num(x.pushPerSecond), stored: num(x.storedBytes) }))
  const history = s.holdsHistoryFor.map((h) => ({ key: `${h.tenant || ''}\u0000${h.namespace || ''}`, label: nsLabel(h.namespace), words: !h.namespace, bytes: num(h.bytes) }))
  const owns = (num(s.namespaces) || 0) > 0 || history.length > 0
  const catalog = s.nodes.some((name) => byName.get(name)?.holdsCatalog)
  const home = (num(s.tenantsAtHome) || 0) > 0
  return {
    id: s.id, title: scName(s.id, true), row, says, facts, holds, nodes,
    namespaces, more: Math.max(0, (num(s.namespaces) || 0) - namespaces.length),
    history,
    retire: {
      can: !row.retired && !owns,
      // what the broker would refuse, said before it is asked
      note: s.id === 0 ? 'Sub-cluster 0 always stays: it is the home of every tenant without one of its own.'
        : catalog ? 'One of its nodes holds the catalog, so the broker will refuse it until another node holds it instead.'
          : home ? 'A tenant’s home is there, so the broker will refuse it.' : '',
    },
  }
}

// ---- the namespaces ------------------------------------------------------------

/** A namespace's key: its tenant and its name. */
export const nsKey = (x) => `${x.tenant || ''}\u0000${x.name || ''}`
export const SHOWS = ['all', 'moving', 'crossing']

/**
 * One row a namespace the overview names: { key, tenant, name, label, words,
 * sc, state, moving, to, crossing, queues, partitions, stored, push, pop,
 * ack, cross }. `state` is said only when there is something to say:
 * "moving to 2", "paused".
 */
export function namespaceRows(c) {
  if (!c) return []
  const moves = new Map(c.moves.map((m) => [m.id, m]))
  return c.namespaces.shown.map((x) => {
    const m = x.move ? moves.get(x.move) : null
    const moving = !!x.move && (!m || isRunning(m))
    const frozen = x.state === 'frozen'
    return {
      key: nsKey(x), tenant: x.tenant, name: x.name, label: nsLabel(x.name), words: !x.name,
      sc: x.subCluster, placement: num(x.placementVersion),
      moving, move: x.move, to: m?.to ?? null,
      state: moving ? (m?.to != null ? `moving to ${m.to}` : 'moving') : frozen ? 'paused' : '',
      stateTitle: moving && m ? `From ${scName(m.from)}: ${stepWords(m)}` : frozen ? 'Its owner says it is frozen: reads work, writes wait' : '',
      crossing: (num(x.crossStepsPerSecond) || 0) > 0,
      queues: num(x.queues), partitions: num(x.partitions), stored: num(x.storedBytes), rows: num(x.stateRows),
      push: num(x.pushPerSecond), pop: num(x.popPerSecond), ack: num(x.ackPerSecond), cross: num(x.crossStepsPerSecond),
    }
  })
}

/** The order taken once: what moves first, then the busiest, then by name. */
export function namespaceOrder(rows) {
  return [...rows].sort((a, b) => Number(b.moving) - Number(a.moving) || (b.push || 0) - (a.push || 0) || a.name.localeCompare(b.name) || a.tenant.localeCompare(b.tenant))
}

/** Whether a row is in the switch's choice: every one, the moving ones, those whose steps cross. */
export const inNsShow = (r, show) => (show === 'moving' ? r.moving : show === 'crossing' ? r.crossing : true)

/** The rows the search and the switch leave: a name or a tenant that holds the words. */
export function listedNamespaces(rows, { find = '', show = 'all' } = {}) {
  const f = find.trim().toLowerCase()
  return rows.filter((r) => inNsShow(r, show) && (!f || r.name.toLowerCase().includes(f) || (r.tenant && r.tenant.toLowerCase().includes(f)) || (!r.name && 'no namespace'.includes(f))))
}

/** Whether the answer has namespaces of more than one tenant: then the list says each one's. */
export const manyTenants = (c) => new Set((c?.namespaces.shown || []).map((x) => x.tenant)).size > 1

/** The namespaces the answer left out, in one row, or null. */
export function restRow(c) {
  const r = c?.namespaces.rest
  if (!r || !num(r.count)) return null
  return { count: num(r.count), push: num(r.pushPerSecond), pop: num(r.popPerSecond), ack: num(r.ackPerSecond), stored: num(r.storedBytes), label: `and ${plural(r.count, 'more namespace')}` }
}

/** What the Namespaces tab says first. */
export function namespacesAnswer(c) {
  if (!c) return null
  const total = num(c.namespaces.total) ?? c.namespaces.shown.length
  const scs = new Set(c.namespaces.shown.map((x) => x.subCluster).filter((x) => x != null)).size
  const moving = namespaceRows(c).filter((r) => r.moving).length
  if (!total) return { text: 'No namespace yet' }
  const base = `${plural(total, 'namespace')}${scs ? ` in ${plural(scs, 'sub-cluster')}` : ''}`
  return { text: moving ? `${base}, ${whole(moving)} moving` : base }
}

/** The pairs a namespace is in: the other one, its steps a second, and whether the two share a sub-cluster today. */
export function pairsOf(c, tenant, name) {
  if (!c) return []
  return c.pairs
    .filter((p) => p.tenant === tenant && (p.a === name || p.b === name))
    .map((p) => {
      const other = p.a === name ? p.b : p.a
      return { key: `${p.tenant}\u0000${other}`, other, label: nsLabel(other), words: !other, steps: p.stepsPerSecond, same: p.sameSubCluster, said: p.sameSubCluster ? 'same sub-cluster' : 'crosses' }
    })
    .sort((a, b) => (b.steps || 0) - (a.steps || 0) || a.other.localeCompare(b.other))
}

/** Every pair, those that cross first, then the busiest. */
export function pairRows(c) {
  if (!c) return []
  return c.pairs.map((p) => ({
    key: `${p.tenant}\u0000${p.a}\u0000${p.b}`, tenant: p.tenant, a: p.a, b: p.b, aLabel: nsLabel(p.a), bLabel: nsLabel(p.b),
    steps: p.stepsPerSecond, same: p.sameSubCluster, said: p.sameSubCluster ? 'same sub-cluster' : 'crosses',
  })).sort((x, y) => Number(x.same) - Number(y.same) || (y.steps || 0) - (x.steps || 0) || x.a.localeCompare(y.a))
}

/**
 * One namespace in full: what it says first, its facts and its pairs. The
 * default namespace stays in its tenant's home: it cannot move (`canMove`).
 */
export function namespaceDetail(c, key) {
  const row = namespaceRows(c).find((r) => r.key === key)
  if (!row) return null
  const m = row.move ? c.moves.find((x) => x.id === row.move) : null
  const says = []
  if (row.moving) says.push({ text: `Moving to ${scName(row.to)}${m ? `: ${stepWords(m)}` : ''}.`, move: row.move })
  else if (row.state === 'paused') says.push({ text: `Paused: ${scName(row.sc)} says it is frozen. Reads work; writes wait.` })
  else says.push({ text: `It lives in ${scName(row.sc)}.${row.cross ? ` ${rate(row.cross)} steps a second cross to another sub-cluster.` : ''}` })
  // short facts, then its numbers, which have long names
  const facts = []
  if (row.tenant || manyTenants(c)) facts.push(['Tenant', row.tenant || 'the default one'])
  facts.push(
    ['Sub-cluster', row.sc == null ? '–' : String(row.sc)],
    ['Placement', row.placement == null ? '–' : `version ${whole(row.placement)}`],
  )
  const numbers = [
    ['Queues', whole(row.queues)],
    ['Partitions', whole(row.partitions)],
    ['Stored', bytes(row.stored)],
    ['Rows of state', whole(row.rows)],
    ['In a second', rate(row.push)],
    ['Read a second', rate(row.pop)],
    ['Acked a second', rate(row.ack)],
    ['Steps across sub-clusters', row.cross == null ? '–' : `${rate(row.cross)} a second`],
  ]
  return {
    ...row, says, facts, numbers, pairs: pairsOf(c, row.tenant, row.name),
    canMove: !!row.name && !row.moving,
    noMove: !row.name ? 'The default namespace stays in its tenant’s home, which does not move.' : row.moving ? 'It is moving now.' : '',
  }
}

/**
 * Where a namespace can be moved: every other sub-cluster, with its load (its
 * busiest node and what it stores), and what the move would change in the
 * steps across namespaces: the pairs whose other namespace stays behind start
 * to cross, those whose other namespace lives there stop. A sub-cluster that
 * is not active cannot take it.
 *   [{ id, label, note, start, stop, single, off }]
 */
export function moveTargets(c, tenant, name) {
  if (!c) return []
  const from = c.namespaces.shown.find((x) => x.tenant === tenant && x.name === name)?.subCluster ?? null
  const where = new Map(c.namespaces.shown.filter((x) => x.tenant === tenant).map((x) => [x.name, x.subCluster]))
  const pairs = pairsOf(c, tenant, name)
  return subClusterRows(c).filter((r) => r.id !== from && !r.retired).map((r) => {
    let start = 0; let stop = 0
    for (const p of pairs) {
      const at = where.get(p.other)
      if (at == null) continue
      if (at === r.id) stop += p.steps || 0
      else if (p.same) start += p.steps || 0
    }
    const load = [r.busiest ? `busiest node ${r.busiest.text} cores` : '', r.stored != null ? `${bytes(r.stored)} stored` : ''].filter(Boolean).join(', ')
    const cross = [start ? `${rate(start)} steps a second would start crossing` : '', stop ? `${rate(stop)} would stop crossing` : ''].filter(Boolean).join(', ')
    return {
      id: r.id, label: scName(r.id, true), single: r.single,
      note: [load, r.single ? `one node, one copy${r.crossSteps === false ? ', no steps across namespaces' : ''}` : '', cross].filter(Boolean).join('; '),
      start, stop,
      off: r.joining ? 'It is joining.' : r.needs && r.leaderless ? 'It has no leader.' : '',
    }
  })
}

// ---- what the Nodes tab adds -----------------------------------------------------

/**
 * What the catalog says of one node, for the Nodes tab: its sub-cluster, its
 * part there, whether it holds the catalog, its state and its zone. `tag` is
 * the quiet words after its name; `needs` when it is not reporting. null when
 * the catalog does not name it.
 */
export function nodeReport(c, name, { now = Date.now() } = {}) {
  const n = c?.nodes.find((x) => x.name === name)
  if (!n) return null
  const state = nodeStateWords(n.state)
  const cpu = n.cpu && typeof n.cpu === 'object' ? n.cpu : {}
  const mem = n.memory && typeof n.memory === 'object' ? n.memory : {}
  const disk = n.disk && typeof n.disk === 'object' ? n.disk : {}
  const net = n.network && typeof n.network === 'object' ? n.network : {}
  const facts = [
    ['Sub-cluster', n.subCluster == null ? '–' : `${n.subCluster}, ${roleWords(n.role)}${n.term != null ? ` in term ${whole(n.term)}` : ''}${num(n.lagEntries) ? `, ${behindWords(n.lagEntries)}` : ''}`],
    ['Catalog', n.holdsCatalog ? 'holds it' : 'does not hold it'],
    ['State', state || 'up'],
    ['Zone', typeof n.zone === 'string' && n.zone ? n.zone : '–'],
  ]
  if (n.reported != null) facts.push(['Last report', `${span(Math.max(0, now - n.reported) / 1000)} ago`])
  const machine = []
  if (num(cpu.usedCores) != null) machine.push(['CPU', `${coresText(cpu.usedCores, cpu.cores)} cores`])
  if (num(mem.usedBytes) != null) machine.push(['Memory', `${bytes(mem.usedBytes)}${num(mem.limitBytes) ? ` of ${bytes(mem.limitBytes)}` : ''}`])
  if (num(disk.usedBytes) != null) machine.push(['Disk', `${bytes(disk.usedBytes)}${num(disk.totalBytes) ? ` of ${bytes(disk.totalBytes)}` : ''}`])
  if (num(net.receivedBytesPerSecond) != null || num(net.sentBytesPerSecond) != null) machine.push(['Network', `${bytes(net.receivedBytesPerSecond)}/s in, ${bytes(net.sentBytesPerSecond)}/s out`])
  return {
    name: n.name, sc: n.subCluster, role: roleWords(n.role), state, needs: n.state === 'notReporting',
    catalog: n.holdsCatalog === true, zone: typeof n.zone === 'string' ? n.zone : '',
    tag: [n.subCluster != null ? scName(n.subCluster) : '', n.holdsCatalog ? 'catalog' : '', state].filter(Boolean).join(', '),
    facts, machine, version: typeof n.version === 'string' ? n.version : '',
  }
}

/** The nodes the catalog names that a list of names leaves out: the other sub-clusters' nodes. */
export function otherNodes(c, listed = []) {
  if (!c) return []
  const shown = new Set(listed)
  return c.nodes.filter((n) => !shown.has(n.name))
}

// ---- a sub-cluster's last hour (GET /api/v1/cluster/history) --------------------

/**
 * One sub-cluster's last hour, as charts draw it: its traffic (in, and acked)
 * and its busiest node's cores, each point at the middle of its minute. null
 * while it is not read; `none` when the answer has nothing of it.
 */
export function historyCharts(h, id) {
  if (!h) return null
  const s = h.subClusters?.[String(id)]
  const step = (Number(h.stepSeconds) || 60) * 1000
  const from = Date.parse(h.from)
  if (!s || !Number.isFinite(from)) return { none: true }
  const line = (values) => (Array.isArray(values) ? values.map((v, i) => [from + i * step + step / 2, v == null || !Number.isFinite(Number(v)) ? null : Number(v)]) : [])
  const push = line(s.pushPerSecond)
  const ack = line(s.ackPerSecond)
  const cores = line(s.busiestNodeUsedCores)
  const last = (pts) => { for (let i = pts.length - 2; i >= 0; i--) if (pts[i][1] != null) return pts[i][1]; return null }
  return {
    none: false,
    traffic: [{ id: 'in', label: 'In', points: push }, { id: 'acked', label: 'Acked', points: ack, second: true }],
    cores: [{ id: 'cores', label: 'Busiest node', points: cores }],
    nowIn: last(push), nowAck: last(ack), nowCores: last(cores),
    has: push.some((p) => p[1] != null),
    hasCores: cores.some((p) => p[1] != null),
  }
}
