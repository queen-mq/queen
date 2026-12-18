// The cluster of sub-clusters, as GET /api/v1/cluster says it
// (PLAN_GROUPS_AND_MOVES_API.md, version 2.1): the nodes, the sub-clusters,
// the namespaces they own, the moves between them and the catalog's advice.
// The Cluster page's tabs, the Nodes tab, the Overview and the Queues page read
// it. Pure: no Vue, no '@/' (test/catalog.test.js).
//
// A sub-cluster is a number. The branch's routes say `group` until the rename
// (decision 2 of the plan), so every number is read from `subCluster`, then
// from `group`. A cluster without a catalog answers 404 `no_catalog` on every
// route: then nothing of this is shown and the page is as it was.

import { isMissingRouteError } from '../../api/errors.js'
import { span } from '../words.js'

export const num = (v) => (v === null || v === undefined || v === '' || !Number.isFinite(Number(v)) ? null : Number(v))
const arr = (v) => (Array.isArray(v) ? v : [])
const isObj = (v) => !!v && typeof v === 'object' && !Array.isArray(v)
const str = (v) => (typeof v === 'string' ? v : '')
const names = (v) => arr(v).filter((x) => typeof x === 'string')
/** A time the broker wrote (ISO-8601) in epoch ms, or null. */
export const timeOf = (v) => {
  const t = typeof v === 'string' ? Date.parse(v) : NaN
  return Number.isFinite(t) ? t : null
}

/** The number of the sub-cluster something names: `subCluster`, or `group` until the rename. */
export const subClusterOf = (o) => (isObj(o) ? num(o.subCluster ?? o.group) : null)

/** The cluster has no catalog (404 `no_catalog`), or its broker has no such route: the views are hidden. */
export const isNoCatalog = (err) => isMissingRouteError(err)

/** "sub-cluster 2" in a sentence, "Sub-cluster 2" at its start; "–" when it is not known. */
export const scName = (n, start = false) => (n == null ? '–' : `${start ? 'Sub-cluster' : 'sub-cluster'} ${n}`)

/** The default namespace ('') is said as the queues with none are (console/namespaces.js). */
export const nsLabel = (name) => (name ? name : 'no namespace')

/** A list of names in words: "billing", "billing and ledger", "billing, ledger and 2 more". */
export function namesText(list, most = 2) {
  const all = arr(list).map((n) => nsLabel(n))
  if (all.length <= most + 1) return all.length <= 1 ? all[0] || '–' : `${all.slice(0, -1).join(', ')} and ${all[all.length - 1]}`
  return `${all.slice(0, most).join(', ')} and ${all.length - most} more`
}

const capital = (s) => (s ? s.charAt(0).toUpperCase() + s.slice(1) : s)
export { capital }

// ---- the moves' steps, as the contract orders them ------------------------------

/** Steps after which a move is over: what it did is done, or called off. */
const OVER = new Set(['keeping', 'cleaning', 'done', 'calledOff', 'failed'])
export const isRunning = (m) => !!m && !OVER.has(m.step)

function readMove(m) {
  return {
    ...m,
    id: String(m.id),
    tenant: str(m.tenant),
    namespaces: names(m.namespaces),
    from: num(m.from),
    to: num(m.to),
    step: str(m.step),
    started: timeOf(m.startedAt),
    ended: timeOf(m.endedAt),
    messages: isObj(m.messages) ? m.messages : {},
    rows: isObj(m.rows) ? m.rows : {},
    error: isObj(m.error) ? { code: str(m.error.code), message: str(m.error.message) } : null,
    canCancel: m.canCancel === true,
    canUndo: m.canUndo === true,
  }
}

function readAdvice(a) {
  const move = isObj(a.move) ? { ...a.move, tenant: str(a.move.tenant), namespaces: names(a.move.namespaces), from: num(a.move.from), to: num(a.move.to) } : null
  return {
    ...a,
    id: String(a.id),
    kind: a.kind === 'resize' ? 'resize' : 'move',
    what: str(a.what), why: str(a.why), after: str(a.after),
    state: str(a.state) || 'waiting',
    move,
    cost: isObj(a.cost) ? a.cost : null,
    created: timeOf(a.createdAt),
    ended: timeOf(a.endedAt),
  }
}

/**
 * GET /api/v1/cluster as the views read it: every list a list, every
 * sub-cluster a number (from `subCluster` or `group`), every time in epoch ms
 * beside the string. null when the answer is not one.
 */
export function readCluster(raw) {
  if (!isObj(raw)) return null
  const t = isObj(raw.totals) ? raw.totals : {}
  const ns = isObj(raw.namespaces) ? raw.namespaces : {}
  const cat = isObj(raw.catalog) ? raw.catalog : {}
  return {
    version: num(raw.catalogVersion),
    at: timeOf(raw.at),
    catalog: { members: names(cat.members), leader: str(cat.leader) || null, hasMajority: cat.hasMajority !== false },
    totals: {
      nodes: num(t.nodes), nodesUp: num(t.nodesUp), subClusters: num(t.subClusters ?? t.groups),
      namespaces: num(t.namespaces), movesRunning: num(t.movesRunning), adviceWaiting: num(t.adviceWaiting),
    },
    nodes: arr(raw.nodes).filter((n) => isObj(n) && str(n.name)).map((n) => ({
      ...n, name: n.name, subCluster: subClusterOf(n), state: str(n.state) || 'up', role: str(n.role), reported: timeOf(n.reportedAt),
    })),
    subClusters: arr(raw.subClusters ?? raw.groups).filter(isObj)
      .map((s) => ({ ...s, id: num(s.id ?? s.subCluster ?? s.group), state: str(s.state) || 'active', nodes: names(s.nodes), leader: str(s.leader) || null, holdsHistoryFor: arr(s.holdsHistoryFor).filter(isObj) }))
      .filter((s) => s.id != null),
    namespaces: {
      total: num(ns.total),
      shown: arr(ns.shown).filter(isObj).map((x) => ({ ...x, tenant: str(x.tenant), name: str(x.name), subCluster: subClusterOf(x), state: str(x.state) || 'active', move: str(x.move) || null })),
      rest: isObj(ns.rest) ? ns.rest : null,
    },
    pairs: arr(raw.pairs).filter(isObj).map((p) => ({
      ...p, tenant: str(p.tenant), a: str(p.a), b: str(p.b), sameSubCluster: (p.sameSubCluster ?? p.sameGroup) === true, stepsPerSecond: num(p.stepsPerSecond),
    })),
    moves: arr(raw.moves).filter((m) => isObj(m) && m.id != null).map(readMove),
    advice: arr(raw.advice).filter((a) => isObj(a) && a.id != null).map(readAdvice),
  }
}

// ---- what needs a person -------------------------------------------------------

const overlaps = (a, b) => a.some((x) => b.includes(x))

/**
 * The failed moves that still need a person: a later move of one of their
 * namespaces (a try again, or a move back) settles one.
 */
export function failedMoves(moves = []) {
  return moves.filter((m) => m.step === 'failed' && !moves.some((x) => x !== m && x.tenant === m.tenant && overlaps(x.namespaces, m.namespaces) && (x.started ?? 0) > (m.started ?? 0)))
}

/** A sub-cluster that needs a person: it has no leader, or one of its nodes is not reporting. Not while it joins, nor once it is retired. */
export function scNeeds(s, nodes = []) {
  if (!s || s.state === 'retired') return false
  if (s.state !== 'joining' && !s.leader) return true
  return s.nodes.some((name) => nodes.find((n) => n.name === name)?.state === 'notReporting')
}

/**
 * Everything of the catalog that needs a person, the worst first: a catalog
 * without a majority, a sub-cluster without a leader, a node that is not
 * reporting, a failed move. Each says where it is explained: the Cluster
 * page's `tab`, and what to `open` there.
 *   [{ key, kind, sev: 'bad', title, why, tab, open }]
 */
export function clusterNeeds(c, { now = Date.now() } = {}) {
  if (!c) return []
  const out = []
  const add = (x) => out.push({ sev: 'bad', ...x })
  if (!c.catalog.hasMajority) {
    add({
      key: 'catalog:majority', kind: 'catalog', title: 'The catalog has no majority',
      why: 'No sub-cluster can join, and no placement or move can start, until most of its members are back. Traffic goes on.',
      tab: 'subclusters', open: {},
    })
  }
  const byName = new Map(c.nodes.map((n) => [n.name, n]))
  for (const s of c.subClusters) {
    if (s.state === 'retired' || s.state === 'joining' || s.leader) continue
    const silent = s.nodes.filter((n) => byName.get(n)?.state === 'notReporting').length
    const all = s.nodes.length
    const why = silent
      ? `${silent === all ? (all === 1 ? 'Its one node is' : `All ${all} of its nodes are`) : `${silent} of its ${all} nodes ${silent === 1 ? 'is' : 'are'}`} not reporting. Its namespaces take no writes until most of its nodes are back.`
      : `Its ${all === 1 ? 'one node reports' : `${all} nodes report`}, but none leads. Its namespaces take no writes until one does.`
    add({ key: `sc:${s.id}:leader`, kind: 'leader', title: `${scName(s.id, true)} has no leader`, why, tab: 'subclusters', open: { sc: String(s.id) } })
  }
  for (const n of c.nodes) {
    if (n.state !== 'notReporting') continue
    const ago = n.reported != null ? `Its last report was ${span(Math.max(0, now - n.reported) / 1000)} ago` : 'It has sent no report'
    add({ key: `node:${n.name}:silent`, kind: 'node', node: n.name, title: `${n.name} is not reporting`, why: `${ago}. It is in ${scName(n.subCluster)}.`, tab: 'nodes', open: { node: n.name } })
  }
  for (const m of failedMoves(c.moves)) {
    add({
      key: `move:${m.id}:failed`, kind: 'move', title: `The move of ${namesText(m.namespaces)} failed`,
      why: m.error?.message ? capital(m.error.message.replace(/\.$/, '')) + '.' : 'The broker did not say why.',
      tab: 'moves', open: { move: m.id },
    })
  }
  return out
}

/**
 * The counts on the labels of the Cluster page's tabs: only what waits for a
 * person. A ring for what needs one; advice waiting is counted, not an alarm.
 *   { subclusters: { n?, ring?, title? }, namespaces: {}, moves: { n?, ring?, title? } }
 */
export function catalogTabs(c) {
  if (!c) return { subclusters: {}, namespaces: {}, moves: {} }
  const sc = c.subClusters.filter((s) => scNeeds(s, c.nodes)).length
  const failed = failedMoves(c.moves).length
  const waiting = c.advice.filter((a) => a.state === 'waiting').length
  const parts = [
    failed ? `${failed === 1 ? 'A move' : `${failed} moves`} failed` : '',
    waiting ? `${waiting === 1 ? 'one piece' : `${waiting} pieces`} of advice ${waiting === 1 ? 'waits' : 'wait'}` : '',
  ].filter(Boolean)
  return {
    subclusters: sc ? { n: sc, ring: true, title: `${sc === 1 ? 'A sub-cluster needs' : `${sc} sub-clusters need`} you` } : {},
    namespaces: {},
    moves: failed + waiting ? { n: failed + waiting, ring: failed > 0, title: capital(parts.join(', and ')) } : {},
  }
}

/**
 * Where each namespace lives, for the pages that show namespaces: name ->
 * sub-cluster, for the tenant `tenant` when the answer has several, else for
 * the one there is. A name two tenants share, with no tenant said, is left
 * out: it would be a guess.
 */
export function placesOf(c, tenant = null) {
  const out = new Map()
  if (!c) return out
  const only = tenant != null && c.namespaces.shown.some((x) => x.tenant === tenant) ? tenant : null
  const twice = new Set()
  for (const x of c.namespaces.shown) {
    if (only != null && x.tenant !== only) continue
    if (out.has(x.name)) twice.add(x.name)
    out.set(x.name, x.subCluster)
  }
  for (const n of twice) out.delete(n)
  return out
}
