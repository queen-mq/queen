/**
 * Namespace-aware client routing (PLAN_NAMESPACES.md / PLAN_GROUPS_AND_MOVES.md).
 *
 * A cluster with several sub-clusters / raft groups keeps each namespace in one
 * group. Any node takes any request and forwards it to the owning group, so a
 * stale map only ever costs a hop and never breaks correctness. A client that
 * runs `loadBalancingStrategy: 'namespace'` (the default) reads the routing map
 * (`GET /api/v1/namespaces`) and sends each request directly to a member of its
 * namespace's group — by default a sticky follower, to keep leader CPU free for
 * raft log replication and commits.
 *
 * Two rules make it safe as the default:
 *  - The router sleeps until an answer names the sub-cluster that served it. A
 *    cluster without sub-clusters, or a proxy, never does: the client then
 *    sends no request of its own.
 *  - The map names each node by the address the cluster uses inside, which a
 *    client outside its network may not reach. No request ever waits for such
 *    an address: it is asked in the background, and used once it has answered.
 *    Until then requests go to the configured URLs.
 *
 * Routing rules mirror the broker (`server/src/namespaces.rs`):
 *  - Lease ID first (`g<g>.<lease>`, 1 <= g < 4096; untagged → default group),
 *    because after a namespace moves back to the tenant's default group, leases
 *    minted there are untagged while the partition ID keeps its original group.
 *  - Partition ID (`n >> 40n`, 1 <= g < 4096; below range → default group).
 *  - Queue: only queues listed in the map's catalog belong to another namespace;
 *    every other queue is in the default namespace, whatever its name.
 *  - Namespace (e.g. discovery pop, scoped feed).
 *  - KV namespace: the namespace of the same name, except broker namespaces
 *    (`queen-catalog`, `queen-locks`, `queen-cross`, `queen-pg`, `queen-feed` →
 *    default; `queen-locks.<ns>`, `queen-pg.<ns>`, `queen-feed.<ns>` → `<ns>`).
 */

import * as logger from '../utils/logger.js'

/** Broker routing map endpoint. */
export const ROUTES_PATH = '/api/v1/namespaces'
/** Response header naming the raft group that served the request. */
export const GROUP_HEADER = 'x-queen-group'
/** Response header naming the node that leads that group, when known. */
export const GROUP_LEADER_HEADER = 'x-queen-group-leader'
/** Response header naming the sub-cluster that served the request (alias of x-queen-group). */
export const SUB_CLUSTER_HEADER = 'x-queen-sub-cluster'
/** Response header naming the node that leads that sub-cluster (alias of x-queen-group-leader). */
export const SUB_CLUSTER_LEADER_HEADER = 'x-queen-sub-cluster-leader'
/** Error code when a request reached a group that does not own its object. */
export const WRONG_GROUP_CODE = 'wrong_group'

/** Group g >= 1 numbers its partitions in [g << 40n, (g + 1) << 40n). */
export const PID_GROUP_SHIFT = 40n
/** Maximum number of group/sub-cluster IDs (0..4095). */
export const MAX_GROUPS = 4096

const MAX_GROUPS_BIGINT = BigInt(MAX_GROUPS)

/** A map read that failed is tried again this soon. */
const READ_AGAIN_MILLIS = 5000
/** An address that never answers is asked again at least this often. */
const MAX_ASK_AGAIN_MILLIS = 60000
const DEFAULT_KV_NAMESPACES = new Set([
  'queen-catalog',
  'queen-locks',
  'queen-cross',
  'queen-pg',
  'queen-feed'
])
const SCOPED_KV_PREFIXES = ['queen-locks.', 'queen-pg.', 'queen-feed.']

/**
 * Extract the group number from a lease tag (`g<digits>.<tail>`), or `null`
 * for an untagged / invalid lease (which belongs to the tenant's default group).
 *
 * Rules: 1..4 ASCII digits, no leading '0', 1 <= g < 4096, non-empty tail.
 */
export function groupOfLease(lease) {
  if (typeof lease !== 'string' || !lease.startsWith('g')) return null
  const dot = lease.indexOf('.')
  if (dot <= 1) return null
  const digits = lease.slice(1, dot)
  const tail = lease.slice(dot + 1)
  if (digits.length === 0 || digits.length > 4 || digits[0] === '0' || tail.length === 0) {
    return null
  }
  for (let i = 0; i < digits.length; i++) {
    const c = digits.charCodeAt(i)
    if (c < 48 || c > 57) return null
  }
  const g = Number(digits)
  if (g < 1 || g >= MAX_GROUPS) return null
  return g
}

/**
 * Extract the group number from a decimal unsigned partition ID (`n >> 40n`),
 * or `null` for an ID below group 1's floor or past MAX_GROUPS.
 */
export function groupOfPartitionId(pid) {
  let n
  if (typeof pid === 'bigint') {
    if (pid < 0n) return null
    n = pid
  } else if (typeof pid === 'number') {
    if (!Number.isSafeInteger(pid) || pid < 0) return null
    n = BigInt(pid)
  } else if (typeof pid === 'string') {
    const s = pid.trim()
    if (s.length === 0 || !/^\d+$/.test(s)) return null
    try {
      n = BigInt(s)
    } catch {
      return null
    }
  } else {
    return null
  }
  const g = n >> PID_GROUP_SHIFT
  if (g < 1n || g >= MAX_GROUPS_BIGINT) return null
  return Number(g)
}

/**
 * Map a KV namespace to the Queen namespace it belongs to (`''` for default).
 */
export function namespaceOfKV(kvNs) {
  if (typeof kvNs !== 'string' || kvNs.length === 0) return ''
  if (DEFAULT_KV_NAMESPACES.has(kvNs)) return ''
  for (const prefix of SCOPED_KV_PREFIXES) {
    if (kvNs.startsWith(prefix) && kvNs.length > prefix.length) {
      return kvNs.slice(prefix.length)
    }
  }
  return kvNs
}

/**
 * The broker's routing map for the client's tenant (`GET /api/v1/namespaces`).
 */
export class RouteMap {
  #version
  #defaultGroup
  #namespaces
  #queues
  #groups

  constructor({ version = '', defaultGroup = 0, namespaces = new Map(), queues = new Map(), groups = new Map() } = {}) {
    this.#version = version
    this.#defaultGroup = defaultGroup
    this.#namespaces = namespaces instanceof Map ? namespaces : new Map(Object.entries(namespaces || {}))
    this.#queues = queues instanceof Map ? queues : new Map(Object.entries(queues || {}))
    this.#groups = groups instanceof Map
      ? groups
      : new Map(Object.entries(groups || {}).map(([k, v]) => [Number(k), v]))
  }

  get version() { return this.#version }
  get defaultGroup() { return this.#defaultGroup }
  get namespaces() { return this.#namespaces }
  get queues() { return this.#queues }
  get groups() { return this.#groups }

  /**
   * Resolve the raft group / sub-cluster a request with `hint` belongs to.
   * Precedence (matching broker Part 5 / commit 1e88ed8c7):
   *   1. leaseId (tagged → its group; untagged → defaultGroup)
   *   2. partitionId (in [1..4096) << 40 → its group; else → defaultGroup)
   *   3. queue (looked up in catalog queues map)
   *   4. namespace
   *   5. kvNamespace (via namespaceOfKV)
   *   6. fallback → defaultGroup
   */
  groupOf(hint) {
    if (!hint || typeof hint !== 'object') return this.#defaultGroup
    if (typeof hint.leaseId === 'string' && hint.leaseId.length > 0) {
      return groupOfLease(hint.leaseId) ?? this.#defaultGroup
    }
    if (hint.partitionId !== undefined && hint.partitionId !== null && hint.partitionId !== '') {
      return groupOfPartitionId(hint.partitionId) ?? this.#defaultGroup
    }
    if (typeof hint.queue === 'string' && hint.queue.length > 0) {
      return this.#groupOfNamespace(this.#queues.get(hint.queue) || '')
    }
    if (typeof hint.namespace === 'string' && hint.namespace.length > 0) {
      return this.#groupOfNamespace(hint.namespace)
    }
    if (typeof hint.kvNamespace === 'string' && hint.kvNamespace.length > 0) {
      return this.#groupOfNamespace(namespaceOfKV(hint.kvNamespace))
    }
    return this.#defaultGroup
  }

  #groupOfNamespace(ns) {
    if (ns && this.#namespaces.has(ns)) {
      return this.#namespaces.get(ns)
    }
    return this.#defaultGroup
  }
}

/**
 * Parse the response of `GET /api/v1/namespaces` (parsed object, JSON string,
 * or UTF-8 bytes) into a `RouteMap`.
 *
 * Throws on responses without a non-empty `version` string or non-null `routes`
 * array (brokers predating the routing endpoint). Accepts `"subCluster"` as an
 * alias for `"group"` on `namespaces[]` and `routes[]`, preferring `subCluster`
 * when present.
 */
export function parseRouteMap(body) {
  let w
  if (body instanceof Uint8Array) {
    try {
      w = JSON.parse(new TextDecoder('utf-8').decode(body))
    } catch (err) {
      throw new Error(`routing map: ${err.message}`, { cause: err })
    }
  } else if (typeof body === 'string') {
    try {
      w = JSON.parse(body)
    } catch (err) {
      throw new Error(`routing map: ${err.message}`, { cause: err })
    }
  } else if (body && typeof body === 'object') {
    w = body
  } else {
    throw new Error('routing map: expected JSON object, string, or bytes')
  }

  if (!w || typeof w !== 'object' || typeof w.version !== 'string' || w.version.length === 0 || !Array.isArray(w.routes)) {
    throw new Error('routing map: no version or no routes (a broker without the routing call)')
  }

  const defaultGroup = Number.isInteger(w.groups?.default) ? w.groups.default : 0

  const namespaces = new Map()
  for (const n of w.namespaces || []) {
    if (!n || typeof n.namespace !== 'string') continue
    const g = n.subCluster !== undefined && n.subCluster !== null ? n.subCluster : n.group
    if (Number.isInteger(g)) {
      namespaces.set(n.namespace, g)
    }
  }

  const queues = new Map()
  for (const q of w.queues || []) {
    if (!q || typeof q.queue !== 'string' || typeof q.namespace !== 'string') continue
    queues.set(q.queue, q.namespace)
  }

  const groups = new Map()
  for (const r of w.routes) {
    if (!r || typeof r !== 'object') continue
    const group = r.subCluster !== undefined && r.subCluster !== null ? r.subCluster : r.group
    if (!Number.isInteger(group)) continue
    const hasLeader = r.leader !== undefined && r.leader !== null
    const leader = hasLeader ? Number(r.leader) : null
    const nodes = Array.isArray(r.nodes)
      ? r.nodes.map((n) => ({
          id: Number(n.id),
          address: typeof n.address === 'string' ? n.address : '',
          voter: Boolean(n.voter)
        }))
      : []
    groups.set(group, { group, leader, hasLeader, nodes })
  }

  return new RouteMap({ version: w.version, defaultGroup, namespaces, queues, groups })
}

function getHeader(headers, name) {
  if (!headers) return ''
  if (typeof headers.get === 'function') {
    return headers.get(name) || ''
  }
  const lower = name.toLowerCase()
  for (const [k, v] of Object.entries(headers)) {
    if (k.toLowerCase() === lower) {
      return v === undefined || v === null ? '' : String(v)
    }
  }
  return ''
}

/**
 * Client-side namespace router: maintains the broker's routing map and selects
 * the target node for each request hint.
 */
export class NamespaceRouter {
  #fetch
  #probe
  #refreshMillis
  #minRefreshGapMillis
  #suspectMillis
  #members
  #followers
  #sticky
  #seed
  #knownUrlsOnly
  #seeds = new Map()
  #seedUrls = new Set()
  #scheme = 'http'

  #state = null
  // url → { until, misses }: not used before `until`
  #suspects = new Map()
  // The nodes the map named that have answered this client, and those being asked
  #reached = new Set()
  #asking = new Set()
  #rr = 0
  #reads = 0

  #started = false
  #closed = false
  #inFlight = null
  #lastReadAt = 0
  #readFailed = false
  #periodicTimer = null
  #kickTimer = null
  #kickQueued = false
  #abort = new AbortController()

  constructor(options = {}) {
    const o = options || {}
    this.#fetch = typeof o.fetch === 'function' ? o.fetch : null
    this.#probe = typeof o.probe === 'function' ? o.probe : null
    this.#refreshMillis = o.refreshMillis > 0 ? o.refreshMillis : 60000
    this.#minRefreshGapMillis = o.minRefreshGapMillis > 0 ? o.minRefreshGapMillis : 500
    this.#suspectMillis = o.suspectMillis > 0 ? o.suspectMillis : 5000
    // Default when omitted: sticky followers (members: true, followers: true, sticky: true).
    // leaderOnly: true forces leader mode (members = false).
    this.#members = o.leaderOnly === true ? false : o.members !== false
    this.#followers = o.followers !== false
    this.#sticky = o.sticky !== false
    this.#knownUrlsOnly = o.knownUrlsOnly === true
    if (o.seed !== undefined && o.seed !== null && Number.isFinite(Number(o.seed))) {
      this.#seed = Math.abs(Math.trunc(Number(o.seed)))
    } else {
      this.#seed = Math.floor(Math.random() * 0x100000000)
    }

    const urls = Array.isArray(o.urls) ? o.urls : []
    for (let i = 0; i < urls.length; i++) {
      const trimmed = String(urls[i]).replace(/\/+$/, '')
      let parsed
      try {
        parsed = new URL(trimmed)
      } catch {
        continue
      }
      if (!parsed.host) continue
      if (i === 0 && parsed.protocol) {
        this.#scheme = parsed.protocol.replace(/:$/, '')
      }
      if (!this.#seeds.has(parsed.host)) {
        this.#seeds.set(parsed.host, trimmed)
        this.#seedUrls.add(trimmed)
      }
    }
  }

  /** The current routing map, or `null` before the first successful refresh. */
  get map() {
    return this.#state ? this.#state.map : null
  }

  /** Number of completed reads of the routing map. */
  get reads() {
    return this.#reads
  }

  /** Begin reading the routing map now and periodically until `close()`. */
  start() {
    if (this.#started || this.#closed) return
    this.#started = true
    this.#runRead()
  }

  /**
   * Look at the headers of any answer: the first one that names a sub-cluster
   * starts the router.
   */
  wake(headers) {
    if (this.#started || this.#closed) return
    if (getHeader(headers, SUB_CLUSTER_HEADER) || getHeader(headers, GROUP_HEADER)) this.start()
  }

  /** Stop background refreshes and abort any in-flight refresh. */
  close() {
    if (this.#closed) return
    this.#closed = true
    this.#kickQueued = false
    if (this.#periodicTimer) {
      clearTimeout(this.#periodicTimer)
      this.#periodicTimer = null
    }
    if (this.#kickTimer) {
      clearTimeout(this.#kickTimer)
      this.#kickTimer = null
    }
    this.#abort.abort()
  }

  /** Read and apply the routing map now. A failed read keeps the existing map. */
  async refresh() {
    if (!this.#fetch) {
      throw new Error('routing map: no fetch')
    }
    const raw = await this.#fetch(this.#abort.signal)
    const map = parseRouteMap(raw)
    const nextState = this.#derive(map)
    const prevVersion = this.#state?.map.version ?? null
    this.#state = nextState
    // A node that left the cluster: another one may get its address.
    const named = new Set([...nextState.members.values()].flat())
    for (const url of this.#reached) if (!named.has(url)) this.#reached.delete(url)
    for (const url of this.#suspects.keys()) if (!named.has(url)) this.#suspects.delete(url)
    this.#reads++
    this.#lastReadAt = Date.now()
    if (prevVersion !== map.version) {
      logger.log('NamespaceRouter.map', { version: map.version, groups: map.groups.size })
    }
    return map
  }

  /**
   * Pick `{ url, group }` for `hint`, or `null` when the router cannot place it
   * (no map yet, no leader/member known, or no candidate this client can use now).
   */
  route(hint) {
    const st = this.#state
    if (!st) return null
    const group = st.map.groupOf(hint)

    const pools = []
    if (this.#members) {
      if (this.#followers) pools.push(st.followers.get(group) || [])
      pools.push(st.members.get(group) || [])
    } else {
      const leader = st.nodeUrl.get(group)?.get(st.leader.get(group))
      pools.push(leader ? [leader] : [])
    }
    const url = this.#pick(pools)
    return url ? { url, group } : null
  }

  /**
   * Inspect response headers of a routed request:
   *  - reads `x-queen-sub-cluster` falling back to `x-queen-group`;
   *  - reads `x-queen-sub-cluster-leader` falling back to `x-queen-group-leader`;
   *  - refreshes when another group served it, when no leader is named, or when
   *    another leader is named (immediately updating leader if known).
   */
  observe(base, group, headers) {
    const gs = (getHeader(headers, SUB_CLUSTER_HEADER) || getHeader(headers, GROUP_HEADER)).trim()
    if (!gs || !/^\d+$/.test(gs)) return
    const g = Number(gs)
    if (!Number.isSafeInteger(g)) return

    const st = this.#state
    if (!st) return

    if (g !== group) {
      this.#refreshSoon()
      return
    }

    const ls = (getHeader(headers, SUB_CLUSTER_LEADER_HEADER) || getHeader(headers, GROUP_LEADER_HEADER)).trim()
    if (!ls) {
      this.#refreshSoon()
      return
    }
    if (!/^\d+$/.test(ls)) return
    const id = Number(ls)
    if (!Number.isSafeInteger(id)) return

    if (st.leader.has(g) && st.leader.get(g) === id) {
      return
    }
    if (st.nodeUrl.get(g)?.get(id)) {
      this.#follow(g, id)
    }
    this.#refreshSoon()
  }

  /**
   * Mark `base` suspected for `suspectMillis` and schedule a map refresh. A node
   * the map named has to answer in the background before it is used again.
   */
  failed(base) {
    if (base) {
      this.#suspects.set(base, { until: Date.now() + this.#suspectMillis, misses: 0 })
      this.#reached.delete(base)
    }
    this.#refreshSoon()
  }

  /** Trigger a map refresh after a `wrong_group` refusal from the broker. */
  wrongGroup() {
    this.#refreshSoon()
  }

  /**
   * The first node of `pools`, in their order, that this client can use now.
   * One it would have preferred but has never reached is asked meanwhile.
   */
  #pick(pools) {
    const start = this.#sticky ? this.#seed : this.#rr++
    let picked = null
    let unreached = null
    for (const pool of pools) {
      for (let off = 0; off < pool.length && !picked; off++) {
        const candidate = pool[(start + off) % pool.length]
        if (this.#isSuspected(candidate)) continue
        if (this.#isReached(candidate)) picked = candidate
        else unreached ??= candidate
      }
    }
    if (unreached) this.#ask(unreached)
    return picked
  }

  #isSuspected(base) {
    const suspect = this.#suspects.get(base)
    return suspect !== undefined && Date.now() < suspect.until
  }

  /** A configured URL is the user's word; an address of the map has to answer first. */
  #isReached(base) {
    return !this.#probe || this.#seedUrls.has(base) || this.#reached.has(base)
  }

  /**
   * Read the map from `url` itself, in the background. It is one of this
   * cluster's nodes when its map is the same as ours: at a private address
   * something else can answer, another cluster too.
   */
  #ask(url) {
    if (this.#closed || this.#asking.has(url)) return
    this.#asking.add(url)
    this.#probe(url, this.#abort.signal)
      .then(async (raw) => {
        const { version } = parseRouteMap(raw)
        // Ours may only be older.
        if (version !== this.#state.map.version) await this.refresh()
        if (version !== this.#state.map.version) throw new Error('it has another routing map')
        this.#suspects.delete(url)
        this.#reached.add(url)
      })
      .catch((err) => {
        const misses = (this.#suspects.get(url)?.misses ?? 0) + 1
        const wait = Math.min(this.#suspectMillis * 2 ** (misses - 1), MAX_ASK_AGAIN_MILLIS)
        this.#suspects.set(url, { until: Date.now() + wait, misses })
        if (!this.#closed) logger.log('NamespaceRouter.unreachable', { url, error: err?.message, askAgainMillis: wait })
      })
      .finally(() => this.#asking.delete(url))
  }

  #derive(map) {
    const nodeUrl = new Map()
    const leader = new Map()
    const members = new Map()
    const followers = new Map()
    for (const [g, route] of map.groups.entries()) {
      const byId = new Map()
      const mList = []
      const fList = []
      for (const n of route.nodes) {
        const u = this.#urlOf(n.address)
        byId.set(n.id, u)
        if (u) {
          mList.push(u)
          if (!route.hasLeader || n.id !== route.leader) {
            fList.push(u)
          }
        }
      }
      nodeUrl.set(g, byId)
      members.set(g, mList)
      followers.set(g, fList)
      if (route.hasLeader && route.leader !== null) {
        leader.set(g, route.leader)
      }
    }
    return { map, nodeUrl, leader, members, followers }
  }

  #follow(g, id) {
    const st = this.#state
    if (!st) return
    if (st.leader.has(g) && st.leader.get(g) === id) return
    const nextLeader = new Map(st.leader)
    nextLeader.set(g, id)
    const nextFollowers = new Map(st.followers)
    const route = st.map.groups.get(g)
    if (route) {
      const byId = st.nodeUrl.get(g)
      const fList = []
      for (const n of route.nodes) {
        const u = byId?.get(n.id)
        if (u && n.id !== id) fList.push(u)
      }
      nextFollowers.set(g, fList)
    }
    this.#state = {
      map: st.map,
      nodeUrl: st.nodeUrl,
      leader: nextLeader,
      members: st.members,
      followers: nextFollowers
    }
  }

  #urlOf(address) {
    if (!address) return ''
    if (this.#seeds.has(address)) return this.#seeds.get(address)
    // Normalize default ports (:80 for http, :443 for https) when checking seeds.
    const candidate = /^https?:\/\//.test(address) ? address.replace(/\/+$/, '') : `${this.#scheme}://${address}`
    try {
      const host = new URL(candidate).host
      if (this.#seeds.has(host)) return this.#seeds.get(host)
    } catch {
      return ''
    }
    if (this.#knownUrlsOnly) return ''
    return candidate
  }

  #runRead() {
    if (this.#closed || this.#inFlight) return
    clearTimeout(this.#periodicTimer)
    this.#inFlight = this.refresh()
      .then(() => { this.#readFailed = false })
      .catch((err) => {
        // Refused (a 4xx): no sooner than usual. Anything else may pass.
        this.#readFailed = !(err?.status >= 400 && err.status < 500)
        if (!this.#closed) {
          logger.log('NamespaceRouter.refresh', { error: err?.message })
        }
      })
      .finally(() => {
        this.#inFlight = null
        this.#lastReadAt = Date.now()
        if (this.#closed) return
        const next = this.#readFailed ? Math.min(this.#refreshMillis, READ_AGAIN_MILLIS) : this.#refreshMillis
        this.#periodicTimer = setTimeout(() => this.#runRead(), next)
        this.#periodicTimer.unref?.()
        if (this.#kickQueued) {
          this.#kickQueued = false
          this.#refreshSoon()
        }
      })
  }

  #refreshSoon() {
    if (this.#closed || !this.#started) return
    if (this.#inFlight) {
      this.#kickQueued = true
      return
    }
    if (this.#kickTimer) return
    const wait = this.#minRefreshGapMillis - (Date.now() - this.#lastReadAt)
    if (wait <= 0) {
      this.#runRead()
      return
    }
    this.#kickTimer = setTimeout(() => {
      this.#kickTimer = null
      this.#runRead()
    }, wait)
    this.#kickTimer.unref?.()
  }
}

// ---------------------------------------------------------------------------
// Route hint builders for each client request surface
// ---------------------------------------------------------------------------

/** Push route: first item's queue (or null when empty). */
export function pushRoute(items) {
  if (!Array.isArray(items) || items.length === 0 || !items[0]?.queue) return null
  return { queue: items[0].queue }
}

/** Pop route: queue if set, else discovery namespace. */
export function popRoute(queue, namespace) {
  if (queue) return { queue }
  return { namespace: namespace || '' }
}

/**
 * Transaction route: first object in broker order (push queue, ack lease/partition,
 * link/other op queue, required lease, first KV op namespace, first timer queue).
 */
export function transactionRoute(operations, requiredLeases, kv, timers) {
  for (const op of operations || []) {
    if (!op) continue
    if (op.type === 'push' && Array.isArray(op.items) && op.items.length > 0 && op.items[0]?.queue) {
      return { queue: op.items[0].queue }
    }
    if (op.leaseId || op.partitionId) {
      return {
        leaseId: op.leaseId || '',
        partitionId: op.partitionId !== undefined && op.partitionId !== null ? String(op.partitionId) : ''
      }
    }
    if (op.queue) {
      return { queue: op.queue }
    }
  }
  for (const l of requiredLeases || []) {
    if (l) return { leaseId: l }
  }
  if (Array.isArray(kv) && kv.length > 0 && kv[0]?.ns) {
    return { kvNamespace: kv[0].ns }
  }
  for (const t of timers || []) {
    if (t && t.queue) return { queue: t.queue }
  }
  return null
}

/** Feed route: explicit namespace if set, else first literal (non-glob) queue name. */
export function feedRoute(options) {
  if (!options || typeof options !== 'object') return null
  if (options.namespace) return { namespace: options.namespace }
  const queues = options.queues
  if (Array.isArray(queues)) {
    for (const q of queues) {
      if (typeof q === 'string' && q.length > 0 && !/[*?]/.test(q)) {
        return { queue: q }
      }
    }
  }
  return null
}
