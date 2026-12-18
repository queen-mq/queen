// The dev fixture of the cluster API (PLAN_GROUPS_AND_MOVES_API.md 2.1): the
// contract's routes, answered from one state of dev/cluster/states.js held in
// memory. A start, a cancel, an undo, an advice's start or dismissal, a
// retire and a placement change it, so every button can be tried; a move
// started here goes through its steps in about 40 seconds, then keeps the old
// copy for an hour. What a broker would refuse, this refuses with the same
// codes, and a few names refuse on purpose:
//   orders alone      422 splits_a_route (shop must come with it)
//   search            409 pause_too_long
//   ledger            409 clock_skew
//   audit             409 no_room
//   reports           409 version_too_old
// In the state `none` every cluster route answers 404 no_catalog.
//
// createFixture() is plain: a request in ({ method, path, query, body }), an
// answer out ({ status, body }), or null when the route is not the contract's
// (the dev server sends it on to the broker). test/dev-fixture.test.js.

import { STATES, buildState, historyOf } from './states.js'

const MS = { registered: 3, copyingMessages: 23, copyingRows: 29, following: 37, frozen: 39, givenAway: 40, taken: 41 }
const KEEP_MS = 3_600_000
const iso = (ms) => (ms == null ? null : new Date(ms).toISOString())
const refuse = (status, code, error, more = {}) => ({ status, body: { code, error, ...more } })
const ok = (body, status = 200) => ({ status, body })
const OVER = new Set(['keeping', 'cleaning', 'done', 'calledOff', 'failed'])
const running = (m) => !OVER.has(m.step)

export { STATES }

export function createFixture(state, { now = () => Date.now() } = {}) {
  let name = state
  let world = buildState(state, now())
  let seq = 0
  // the moves started here: their plan in time
  let started = new Map()

  function reset(to) {
    name = to
    world = buildState(to, now())
    started = new Map()
  }

  // ---- a move started here goes on by itself ----
  function advance(t) {
    for (const [id, born] of started) {
      const m = world.moves.find((x) => x.id === id)
      if (!m || m.step === 'calledOff' || m.step === 'failed' || m.step === 'done') continue
      const s = (t - born) / 1000
      const total = m.messages.bytesTotal
      // it can be called off until it is given away
      m.canCancel = s < MS.frozen
      if (s < MS.registered) m.step = 'registered'
      else if (s < MS.copyingMessages) { m.step = 'copyingMessages'; m.messages.bytesCopied = Math.round(total * (s - MS.registered) / (MS.copyingMessages - MS.registered)) }
      else if (s < MS.copyingRows) { m.step = 'copyingRows'; m.messages.bytesCopied = total; m.rows.copied = Math.round(m.rows.total * (s - MS.copyingMessages) / (MS.copyingRows - MS.copyingMessages)) }
      else if (s < MS.following) { m.step = 'following'; m.rows.copied = m.rows.total; m.rows.passes = 1 + Math.floor((s - MS.copyingRows) / 3); m.rows.lastPassRows = Math.max(12, Math.round(m.rows.total / (20 * m.rows.passes))) }
      else if (s < MS.frozen) { m.step = 'frozen'; m.frozenAt = iso(born + MS.following * 1000); m.freezeDeadlineAt = iso(born + MS.following * 1000 + 10_000) }
      else if (s < MS.givenAway) m.step = 'givenAway'
      else if (s < MS.taken) m.step = 'taken'
      else {
        const ended = born + MS.taken * 1000
        if (m.endedAt == null) {
          Object.assign(m, { endedAt: iso(ended), pausedMs: 1900, keepUntil: iso(ended + KEEP_MS), canUndo: true, freezeDeadlineAt: null })
          for (const n of world.namespaces) {
            if (n.tenant === m.tenant && m.namespaces.includes(n.name)) Object.assign(n, { subCluster: m.to, placementVersion: n.placementVersion + 1, move: null })
          }
        }
        const kept = Date.parse(m.keepUntil)
        m.step = t < kept ? 'keeping' : t < kept + 30_000 ? 'cleaning' : 'done'
        if (m.step !== 'keeping') m.canUndo = false
      }
    }
  }

  // ---- the answers, made from the world each time ----
  const ownerOf = (tenant, ns) => world.namespaces.find((n) => n.tenant === tenant && n.name === ns)
  function subClusters() {
    return world.subClusters.map((s) => {
      const own = world.namespaces.filter((n) => n.subCluster === s.id)
      const sum = (k) => own.reduce((a, n) => a + (n[k] || 0), 0)
      const nodes = world.nodes.filter((n) => n.subCluster === s.id && n.state !== 'notReporting')
      const busiest = nodes.sort((a, b) => b.cpu.usedCores - a.cpu.usedCores)[0]
      // without a leader nobody reports its rates and counts: unknown, never 0
      const known = !!s.leader
      const push = sum('pushPerSecond')
      return {
        ...s,
        namespaces: own.length,
        queues: known ? sum('queues') : null, partitions: known ? sum('partitions') : null,
        storedBytes: known ? sum('storedBytes') : null, stateRows: known ? sum('stateRows') : null,
        pushPerSecond: known ? Math.round(push * 10) / 10 : null, popPerSecond: known ? Math.round(sum('popPerSecond') * 10) / 10 : null, ackPerSecond: known ? Math.round(sum('ackPerSecond') * 10) / 10 : null,
        pending: known ? Math.round(push * 0.8) : null, processing: known ? Math.round(push * 0.05) : null, deadLetters: known ? s.deadLetters : null,
        busiestNode: busiest ? { name: busiest.name, usedCores: busiest.cpu.usedCores, cores: busiest.cpu.cores } : null,
        movesRunning: world.moves.filter((m) => running(m) && (m.from === s.id || m.to === s.id)).length,
      }
    })
  }
  function pairs() {
    return world.pairs.map((p) => {
      const a = ownerOf(p.tenant, p.a)?.subCluster
      const b = ownerOf(p.tenant, p.b)?.subCluster
      return { ...p, sameSubCluster: a != null && a === b }
    })
  }
  function namespaces() {
    const pp = pairs()
    const leaderless = new Set(world.subClusters.filter((s) => !s.leader).map((s) => s.id))
    return world.namespaces.map((n) => {
      const cross = pp.filter((p) => p.tenant === n.tenant && !p.sameSubCluster && (p.a === n.name || p.b === n.name)).reduce((a, p) => a + p.stepsPerSecond, 0)
      const quiet = leaderless.has(n.subCluster)
      const { aliases, ...rest } = n
      return {
        ...rest, crossStepsPerSecond: quiet ? null : Math.round(cross * 10) / 10,
        ...(quiet ? { pushPerSecond: null, popPerSecond: null, ackPerSecond: null, queues: null, partitions: null, storedBytes: null, stateRows: null } : {}),
      }
    }).sort((a, b) => (b.pushPerSecond ?? 0) - (a.pushPerSecond ?? 0))
  }
  function movesList(t) {
    const day = t - 86_400_000
    const live = world.moves.filter(running).sort((a, b) => Date.parse(b.startedAt) - Date.parse(a.startedAt))
    const ended = world.moves.filter((m) => !running(m) && Date.parse(m.endedAt ?? m.startedAt) >= day).sort((a, b) => Date.parse(b.endedAt ?? b.startedAt) - Date.parse(a.endedAt ?? a.startedAt))
    return [...live, ...ended].map((m) => ({ ...m, messages: { ...m.messages }, rows: { ...m.rows } }))
  }
  function adviceList(t) {
    const day = t - 86_400_000
    return [...world.advice.filter((a) => a.state === 'waiting'), ...world.advice.filter((a) => a.state !== 'waiting' && Date.parse(a.endedAt ?? a.createdAt) >= day)]
  }
  function overview(t) {
    const scs = subClusters()
    const shown = namespaces()
    const moves = movesList(t)
    const advice = adviceList(t)
    const nodes = world.nodes.map((n) => ({ ...n }))
    return {
      catalogVersion: world.version, at: iso(t),
      catalog: world.catalog,
      totals: {
        nodes: nodes.length, nodesUp: nodes.filter((n) => n.state !== 'notReporting').length, subClusters: scs.filter((s) => s.state !== 'retired').length,
        namespaces: shown.length, movesRunning: moves.filter(running).length, adviceWaiting: advice.filter((a) => a.state === 'waiting').length,
      },
      nodes, subClusters: scs, namespaces: { total: shown.length + (world.rest?.count || 0), shown, rest: world.rest || null }, pairs: pairs(), moves, advice,
    }
  }

  // ---- the changes ----
  const bump = () => { world.version += 1 }
  function newId(kind) {
    seq += 1
    return `${kind}-01JFD${String(seq).padStart(5, '0')}`
  }
  function startMove({ tenant = '', namespaces: names = [], to }, t, by) {
    if (!Array.isArray(names) || !names.length) return refuse(400, 'bad_request', 'name at least one namespace')
    const own = names.map((n) => ownerOf(tenant, n))
    const missing = names.find((_, i) => !own[i])
    if (missing !== undefined) return refuse(404, 'unknown_namespace', `no namespace ${JSON.stringify(missing)}`)
    if (names.includes('')) return refuse(409, 'is_home', 'the default namespace stays in its tenant\'s home')
    const target = world.subClusters.find((s) => s.id === Number(to))
    if (!target) return refuse(404, 'unknown_sub_cluster', `no sub-cluster ${to}`)
    const from = own[0].subCluster
    if (own.some((n) => n.subCluster !== from)) return refuse(409, 'bad_request', 'the namespaces of a move live in one sub-cluster')
    if (from === target.id) return refuse(409, 'same_sub_cluster', `it lives in sub-cluster ${from} already`)
    if (target.state !== 'active') return refuse(409, 'sub_cluster_not_active', `sub-cluster ${target.id} is ${target.state}`)
    const busy = world.moves.find((m) => running(m) && [m.from, m.to].some((x) => x === from || x === target.id))
    if (busy) return refuse(409, 'move_running', 'one move at a time per sub-cluster', { move: busy.id, subCluster: [busy.from, busy.to].find((x) => x === from || x === target.id) })
    if (names.includes('orders') && !names.includes('shop')) return refuse(422, 'splits_a_route', 'a route crosses the set', { needs: ['shop.checkout', 'orders.placed'] })
    if (names.includes('search')) return refuse(409, 'pause_too_long', 'the pause would be too long', { estimatedPauseMs: 14200, limitMs: 10000 })
    if (names.includes('ledger')) return refuse(409, 'clock_skew', 'the leaders\' clocks differ', { skewMs: 820 })
    if (names.includes('audit')) return refuse(409, 'no_room', `sub-cluster ${target.id} has no room`)
    if (names.includes('reports')) return refuse(409, 'version_too_old', 'upgrade it first', { subCluster: target.id })
    const id = newId('m')
    world.moves.push({
      id, tenant, namespaces: [...names], from, to: target.id, step: 'registered', startedBy: by,
      startedAt: iso(t), endedAt: null,
      messages: { bytesCopied: 0, bytesTotal: own.reduce((a, n) => a + n.storedBytes, 0) },
      rows: { copied: 0, total: own.reduce((a, n) => a + n.stateRows, 0), passes: 0, lastPassRows: null },
      estimatedPauseMs: 1900, frozenAt: null, freezeDeadlineAt: null, pausedMs: null, keepUntil: null, error: null, canCancel: true, canUndo: false,
    })
    for (const n of own) n.move = id
    started.set(id, t)
    bump()
    return ok({ id }, 201)
  }

  function retire(n) {
    const s = world.subClusters.find((x) => x.id === Number(n))
    if (!s) return refuse(404, 'unknown_sub_cluster', `no sub-cluster ${n}`)
    if (s.state === 'retired') return ok(subClusters().find((x) => x.id === s.id))
    const owns = world.namespaces.filter((x) => x.subCluster === s.id)
    if (owns.length || s.holdsHistoryFor.length) return refuse(409, 'not_empty', 'it owns namespaces', { namespaces: owns.map((x) => x.name), holdsHistoryFor: s.holdsHistoryFor })
    if (world.nodes.some((x) => x.subCluster === s.id && x.holdsCatalog)) return refuse(409, 'holds_catalog', 'a node of it holds the catalog')
    if (s.tenantsAtHome > 0) return refuse(409, 'is_home', 'a tenant\'s home is there')
    Object.assign(s, { state: 'retired', leader: null })
    world.nodes = world.nodes.filter((x) => x.subCluster !== s.id)
    bump()
    return ok(subClusters().find((x) => x.id === s.id))
  }

  // ---- the routes ----
  const CLUSTER = /^\/api\/v1\/cluster(\/.*)?$/
  const NAMESPACES = /^\/api\/v1\/namespaces(\/.*)?$/
  /** Whether this is the contract's route: the dev server reads the body only then. */
  function owns(method, path) {
    if (CLUSTER.test(path)) return true
    if (!NAMESPACES.test(path)) return false
    return method === 'PUT' || name !== 'none'
  }

  function handle({ method = 'GET', path, query = {}, body = null }) {
    if (!owns(method, path)) return null
    const t = now()
    if (!world) return refuse(404, 'no_catalog', 'this cluster has no catalog: its cluster version is below 10')
    advance(t)
    const m = (re) => re.exec(path)
    let x
    if (method === 'GET') {
      if (path === '/api/v1/cluster') return ok(overview(t))
      if (path === '/api/v1/cluster/history') {
        const to = Date.parse(query.to) || t
        const from = Date.parse(query.from) || to - 3_600_000
        return ok(historyOf(world, { nodes: world.nodes, subClusters: subClusters() }, { from: Math.max(from, to - 86_400_000), to }))
      }
      if (path === '/api/v1/cluster/sub-clusters') return ok({ subClusters: subClusters() })
      if (path === '/api/v1/cluster/moves') return ok({ moves: movesList(t).filter((mv) => query.state !== 'running' || running(mv)) })
      if ((x = m(/^\/api\/v1\/cluster\/moves\/([^/]+)$/))) {
        const mv = movesList(t).find((y) => y.id === decodeURIComponent(x[1])) || world.moves.find((y) => y.id === decodeURIComponent(x[1]))
        return mv ? ok(mv) : refuse(404, 'unknown_move', 'no such move')
      }
      if (path === '/api/v1/cluster/advice') return ok({ advice: adviceList(t) })
      if (path === '/api/v1/namespaces') return ok({ namespaces: world.namespaces.map((n) => ({ ...n })) })
      if ((x = m(/^\/api\/v1\/namespaces\/([^/]*)$/))) {
        const n = ownerOf('', decodeURIComponent(x[1]))
        return n ? ok({ ...n }) : refuse(404, 'unknown_namespace', 'no such namespace')
      }
      return refuse(404, 'not_found', 'no such route')
    }
    if (method === 'POST') {
      if (path === '/api/v1/cluster/moves') return startMove(body || {}, t, 'person')
      if ((x = m(/^\/api\/v1\/cluster\/sub-clusters\/([^/]+)\/retire$/))) return retire(decodeURIComponent(x[1]))
      if ((x = m(/^\/api\/v1\/cluster\/moves\/([^/]+)\/(cancel|undo)$/))) {
        const mv = world.moves.find((y) => y.id === decodeURIComponent(x[1]))
        if (!mv) return refuse(404, 'unknown_move', 'no such move')
        if (x[2] === 'cancel') {
          if (!mv.canCancel || !running(mv)) return refuse(409, 'move_given_away', 'it is past the point of return')
          Object.assign(mv, { step: 'calledOff', endedAt: iso(t), canCancel: false, pausedMs: mv.frozenAt ? t - Date.parse(mv.frozenAt) : null, freezeDeadlineAt: null })
          for (const n of world.namespaces) if (n.move === mv.id) n.move = null
          started.delete(mv.id)
          bump()
          return ok({ ...mv })
        }
        if (mv.step !== 'keeping' || !mv.canUndo) return refuse(409, 'move_not_kept', 'the old copy is no longer kept')
        const back = startMove({ tenant: mv.tenant, namespaces: mv.namespaces, to: mv.from }, t, 'person')
        if (back.status === 201) mv.canUndo = false
        return back
      }
      if ((x = m(/^\/api\/v1\/cluster\/advice\/([^/]+)\/(start|dismiss)$/))) {
        const a = world.advice.find((y) => y.id === decodeURIComponent(x[1]))
        if (!a) return refuse(404, 'unknown_advice', 'no such advice')
        if (a.state !== 'waiting') return refuse(409, 'advice_not_waiting', `it is ${a.state}`)
        if (x[2] === 'dismiss') { Object.assign(a, { state: 'dismissed', endedAt: iso(t) }); bump(); return ok({ ...a }) }
        if (!a.move) return refuse(409, 'advice_not_waiting', 'only bigger machines help: there is no move to start')
        const answer = startMove(a.move, t, 'advice')
        if (answer.status === 201) { Object.assign(a, { state: 'started', endedAt: iso(t), startedMove: answer.body.id }); bump() }
        return answer
      }
      return refuse(404, 'not_found', 'no such route')
    }
    if (method === 'PUT') {
      if ((x = m(/^\/api\/v1\/namespaces\/([^/]*)\/aliases$/))) {
        const n = ownerOf('', decodeURIComponent(x[1]))
        if (!n) return refuse(404, 'unknown_namespace', 'no such namespace')
        const kv = Array.isArray(body?.kv) ? body.kv : []
        if (kv.includes('shared-state')) return refuse(409, 'alias_elsewhere', 'that KV namespace holds data in another sub-cluster')
        n.aliases = { kv, locks: Array.isArray(body?.locks) ? body.locks : [] }
        bump()
        return ok({ ...n })
      }
      if ((x = m(/^\/api\/v1\/namespaces\/([^/]*)$/))) {
        const n = ownerOf('', decodeURIComponent(x[1]))
        if (!n) return refuse(404, 'unknown_namespace', 'no such namespace')
        let to = body?.subCluster ?? body?.group
        if (to === 'auto') {
          const room = subClusters().filter((s) => s.state === 'active' && s.leader).sort((a, b) => (a.storedBytes ?? 0) - (b.storedBytes ?? 0))
          to = room[0]?.id
        }
        if (Number(to) === n.subCluster) return ok({ ...n })
        const answer = startMove({ tenant: '', namespaces: [n.name], to }, t, 'placement')
        return answer.status === 201 ? ok({ move: answer.body.id }, 202) : answer
      }
    }
    return refuse(405, 'method_not_allowed', 'not on this route')
  }

  return { handle, owns, reset, get state() { return name }, get version() { return world?.version ?? 0 } }
}

/**
 * The dev server's switch (vite.config.js): QUEEN_DEV_CLUSTER_FIXTURE=<state>
 * answers the contract's routes from this fixture and lets every other call
 * go to the broker as before. Open /__cluster-fixture/<state> to start again
 * in another state. Only `vite` (serve) uses it; a build never does.
 */
export function clusterFixture(state) {
  if (!STATES.includes(state)) throw new Error(`QUEEN_DEV_CLUSTER_FIXTURE=${state}: the states are ${STATES.join(', ')}`)
  return {
    name: 'queen-dev-cluster-fixture',
    apply: 'serve',
    configureServer(server) {
      const fx = createFixture(state)
      server.httpServer?.once('listening', () => server.config.logger.info(`  The cluster API answers from the fixture "${state}" (dev/cluster). Another state: /__cluster-fixture/<${STATES.join('|')}>`))
      server.middlewares.use((req, res, next) => {
        const url = new URL(req.url, 'http://dev')
        const send = (status, body, headers = {}) => {
          res.statusCode = status
          for (const [k, v] of Object.entries(headers)) res.setHeader(k, v)
          res.end(body)
        }
        const pick = /^\/__cluster-fixture\/([a-z]+)\/?$/.exec(url.pathname)
        if (pick) {
          if (!STATES.includes(pick[1])) return send(404, `No such state. The states are ${STATES.join(', ')}.`, { 'content-type': 'text/plain' })
          fx.reset(pick[1])
          return send(302, '', { location: '/cluster' })
        }
        if (!fx.owns(req.method, url.pathname)) return next()
        let raw = ''
        req.on('data', (c) => { raw += c })
        req.on('end', () => {
          let body = null
          try { body = raw ? JSON.parse(raw) : null } catch { return send(400, JSON.stringify({ code: 'bad_request', error: 'the body is not JSON' }), { 'content-type': 'application/json' }) }
          const answer = fx.handle({ method: req.method, path: url.pathname, query: Object.fromEntries(url.searchParams), body })
          if (!answer) return next()
          send(answer.status, JSON.stringify(answer.body), { 'content-type': 'application/json', 'x-queen-catalog-version': String(fx.version) })
        })
      })
    },
  }
}
