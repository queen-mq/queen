/**
 * Namespace routing (`loadBalancingStrategy: 'namespace'`) unit and mock-HTTP
 * cluster tests. Mirrors Go's `namespace_router_test.go` plus JS-specific
 * broker Part 5 parity (lease-first precedence, 4096 sub-clusters, subCluster
 * wire aliases, x-queen-sub-cluster headers, sticky-follower default, suspect
 * failover between followers, and noFailoverRetry).
 */

import { describe, it, afterEach } from 'node:test'
import assert from 'node:assert/strict'
import { createServer } from 'node:http'
import { createServer as createTcpServer } from 'node:net'

import {
  Queen,
  RouteMap,
  NamespaceRouter,
  parseRouteMap,
  groupOfLease,
  groupOfPartitionId,
  namespaceOfKV,
  ROUTES_PATH,
  GROUP_HEADER,
  GROUP_LEADER_HEADER,
  SUB_CLUSTER_HEADER,
  SUB_CLUSTER_LEADER_HEADER,
  PID_GROUP_SHIFT,
  MAX_GROUPS
} from '../../client-v2/index.js'
import { LoadBalancer } from '../../client-v2/http/LoadBalancer.js'

const cleanups = []
afterEach(async () => {
  while (cleanups.length) {
    await cleanups.pop()().catch(() => {})
  }
})

async function waitFor(what, pred, timeoutMs = 3000) {
  const end = Date.now() + timeoutMs
  while (!pred()) {
    if (Date.now() > end) assert.fail(`timed out waiting for ${what}`)
    await new Promise((r) => setTimeout(r, 5))
  }
}

/**
 * In-process fake cluster of real HTTP servers: each node records non-routing
 * requests and serves GET /api/v1/namespaces from `cluster.routes`.
 */
async function createFakeCluster(...ids) {
  const cluster = {
    nodes: new Map(),
    routes: null,
    reads: 0,
    addr(id) {
      return cluster.nodes.get(id).url.replace(/^http:\/\//, '')
    },
    url(id) {
      return cluster.nodes.get(id).url
    },
    setMap({ version, defaultGroup = 0, namespaces = {}, queues = {}, groups = [], useSubCluster = false }) {
      const nsList = Object.entries(namespaces).map(([namespace, g]) =>
        useSubCluster ? { namespace, subCluster: g } : { namespace, group: g }
      )
      const qList = Object.entries(queues).map(([queue, namespace]) => ({ queue, namespace }))
      const rList = groups.map((g) => {
        const entry = {
          ...(useSubCluster ? { subCluster: g.group } : { group: g.group }),
          leader: g.leader ?? null,
          nodes: g.members.map((m) => ({ id: m, address: cluster.addr(m), voter: true }))
        }
        return entry
      })
      cluster.routes = JSON.stringify({
        version,
        namespaces: nsList,
        queues: qList,
        groups: { default: defaultGroup, tenantGroups: 1 },
        routes: rList
      })
    },
    /**
     * Standard billing map:
     *   group 0 (default): leader 1, members [1, 2] (follower 2)
     *   group 1 (billing): leader 4, members [3, 4, 5] (followers 3, 5)
     *   queue 'invoices' -> namespace 'billing'
     */
    billingMap(version = 'v1', { useSubCluster = false, followersOf1 = [3] } = {}) {
      cluster.setMap({
        version,
        defaultGroup: 0,
        namespaces: { billing: 1 },
        queues: { invoices: 'billing' },
        groups: [
          { group: 0, leader: 1, members: [1, 2] },
          { group: 1, leader: 4, members: [...followersOf1, 4] }
        ],
        useSubCluster
      })
    },
    answers(id, handler) {
      cluster.nodes.get(id).answer = handler
    },
    answersHeaders(id, headers, status = 200, body = '{}') {
      cluster.answers(id, (req, res) => {
        res.writeHead(status, { 'Content-Type': 'application/json', ...headers })
        res.end(typeof body === 'string' ? body : JSON.stringify(body))
      })
    },
    took(id) {
      const n = cluster.nodes.get(id)
      const out = n.hits
      n.hits = []
      return out
    },
    clear() {
      for (const id of cluster.nodes.keys()) cluster.took(id)
    },
    whoTook() {
      let who = 0
      let hits = []
      for (const id of [...cluster.nodes.keys()].sort((a, b) => a - b)) {
        const h = cluster.took(id)
        if (h.length > 0) {
          if (who !== 0) return { who: 0, hits: [...hits, ...h] }
          who = id
          hits = h
        }
      }
      return { who, hits }
    }
  }

  for (const id of ids) {
    const node = { id, hits: [], answer: null, server: null, url: '' }
    node.server = createServer((req, res) => {
      let raw = ''
      req.on('data', (c) => { raw += c })
      req.on('end', () => {
        const pathname = new URL(req.url, 'http://localhost').pathname
        if (req.method === 'GET' && pathname === ROUTES_PATH) {
          cluster.reads++
          if (!cluster.routes) {
            res.writeHead(404, { 'Content-Type': 'application/json' })
            res.end('{"error":"not found"}')
            return
          }
          res.writeHead(200, { 'Content-Type': 'application/json' })
          res.end(cluster.routes)
          return
        }
        node.hits.push({ method: req.method, path: pathname, url: req.url, body: raw ? JSON.parse(raw) : null, raw })
        if (node.answer) {
          node.answer(req, res, raw)
          return
        }
        // Default answers matching each route's expected envelope so callers don't throw
        let resp = {}
        if (pathname === '/api/v1/push') {
          const parsed = raw ? JSON.parse(raw) : {}
          resp = (parsed.items || []).map((it) => ({ status: 'queued', transactionId: it.transactionId }))
        } else if (pathname === '/api/v1/ack' || pathname === '/api/v1/ack/batch') {
          const parsed = raw ? JSON.parse(raw) : {}
          const count = Array.isArray(parsed.acknowledgments) ? parsed.acknowledgments.length : 1
          resp = Array.from({ length: count }, (_, i) => ({ index: i, success: true }))
        } else if (pathname.startsWith('/api/v1/lease/')) {
          resp = { success: true, newExpiresAt: new Date(Date.now() + 60000).toISOString() }
        } else if (pathname === '/api/v1/kv') {
          const parsed = raw ? JSON.parse(raw) : {}
          resp = { results: (parsed.operations || []).map((op, i) => ({ index: i, op: op.op, key: op.key, found: false, applied: true, version: 1, value: 1 })) }
        } else if (pathname === '/api/v1/locks') {
          const parsed = raw ? JSON.parse(raw) : {}
          resp = { results: (parsed.operations || []).map((op, i) => ({ index: i, op: op.op, name: op.name, held: false, holders: [], acquired: true, renewed: true, released: true, slot: 0, token: 1, owner: op.owner || 'o', guard: { op: 'check', ns: op.namespace ? `queen-locks.${op.namespace}` : 'queen-locks', key: `${op.name}#0`, expect: 1, required: true } })) }
        } else if (pathname === '/api/v1/timers') {
          resp = { results: [{ ok: true, status: 'scheduled' }] }
        } else if (pathname === '/api/v1/transaction') {
          resp = { success: true, results: [] }
        } else if (pathname === '/api/v1/feed') {
          resp = { entries: [], next: 1, caughtUp: true, applied: 0, resolvedTs: new Date().toISOString() }
        } else if (pathname === '/api/v1/fetch') {
          const parsed = raw ? JSON.parse(raw) : {}
          resp = { entries: (parsed.entries || []).map(() => ({ records: [], highWatermark: 0, logStartOffset: 0 })) }
        } else if (pathname === '/api/v1/partitions/changed') {
          resp = { safeTime: new Date().toISOString(), entries: [{ partitions: [] }] }
        }
        res.writeHead(200, { 'Content-Type': 'application/json' })
        res.end(JSON.stringify(resp))
      })
    })
    await new Promise((resolve) => node.server.listen(0, '127.0.0.1', resolve))
    node.url = `http://127.0.0.1:${node.server.address().port}`
    cluster.nodes.set(id, node)
    cleanups.push(() => new Promise((resolve) => node.server.close(resolve)))
  }

  return cluster
}

function makeNamespaceQueen(urls, namespaceRouting, extra = {}) {
  const queen = new Queen({
    urls,
    loadBalancingStrategy: 'namespace',
    namespaceRouting,
    retryAttempts: 2,
    retryDelayMillis: 1,
    enableFailover: true,
    handleSignals: false,
    ...extra
  })
  cleanups.push(() => queen.close())
  // The router sleeps until an answer names a sub-cluster, which this fake
  // cluster's answers do not. Tests of the waking itself do not use this helper.
  queen.namespaceRouter?.start()
  return queen
}

/** Wait for the map, then until every one of `urls` has answered the router and is routed to. */
async function reaches(q, hint, ...urls) {
  const seen = new Set()
  await waitFor(`${JSON.stringify(hint)} routed to ${urls}`, () => {
    const url = q.namespaceRouter.route(hint)?.url
    if (url) seen.add(url)
    return urls.every((u) => seen.has(u))
  })
}

// ---------------------------------------------------------------------------
// 1. Pure routing rules & parseRouteMap
// ---------------------------------------------------------------------------

describe('NamespaceRouter — broker rules and parseRouteMap', () => {
  it('exports broker-aligned constants', () => {
    assert.equal(ROUTES_PATH, '/api/v1/namespaces')
    assert.equal(PID_GROUP_SHIFT, 40n)
    assert.equal(MAX_GROUPS, 4096)
    assert.equal(SUB_CLUSTER_HEADER, 'x-queen-sub-cluster')
    assert.equal(SUB_CLUSTER_LEADER_HEADER, 'x-queen-sub-cluster-leader')
    assert.equal(GROUP_HEADER, 'x-queen-group')
    assert.equal(GROUP_LEADER_HEADER, 'x-queen-group-leader')
  })

  it('decodes partition IDs using BigInt up to 4095 (4-digit sub-cluster IDs)', () => {
    const cases = [
      ['0', null],
      ['1', null],
      ['17', null],
      [String((1n << 40n) - 1n), null],
      [String(1n << 40n), 1],
      [String((2n << 40n) + 99n), 2],
      [String((63n << 40n) + 1n), 63],
      [String((64n << 40n) + 1n), 64],
      [String((100n << 40n) + 42n), 100],
      [String((4095n << 40n) + 1n), 4095],
      [String((4096n << 40n) - 1n), 4095],
      [String(4096n << 40n), null],
      ['x', null],
      ['-1', null],
      ['', null],
      [null, null],
      [Number(1n << 40n), 1],
      [(4095n << 40n) + 7n, 4095]
    ]
    for (const [pid, want] of cases) {
      assert.equal(groupOfPartitionId(pid), want, `pid=${String(pid)}`)
    }
  })

  it('decodes lease tags up to 4 digits (< 4096) and rejects invalid tags', () => {
    const cases = [
      ['g1.abc', 1],
      ['g12.x', 12],
      ['g123.uuid-here', 123],
      ['g4095.uuid', 4095],
      ['g7.a.b.c', 7],
      ['abc', null],
      ['g0.x', null],
      ['g01.x', null],
      ['g001.x', null],
      ['g1.', null],
      ['g.x', null],
      ['g4096.x', null],
      ['g10000.x', null],
      ['G1.x', null],
      ['g1', null],
      ['gx.y', null],
      ['', null],
      [null, null]
    ]
    for (const [lease, want] of cases) {
      assert.equal(groupOfLease(lease), want, `lease=${String(lease)}`)
    }
  })

  it('maps broker KV namespaces to their Queen namespace', () => {
    const cases = [
      ['billing', 'billing'],
      ['sessions', 'sessions'],
      ['queen-catalog', ''],
      ['queen-locks', ''],
      ['queen-cross', ''],
      ['queen-pg', ''],
      ['queen-feed', ''],
      ['queen-locks.billing', 'billing'],
      ['queen-pg.billing', 'billing'],
      ['queen-feed.billing', 'billing'],
      ['queen-locks.', 'queen-locks.'],
      ['queen-pg.', 'queen-pg.'],
      ['queen-feed.', 'queen-feed.'],
      ['', '']
    ]
    for (const [kv, want] of cases) {
      assert.equal(namespaceOfKV(kv), want, `kv=${kv}`)
    }
  })

  it('RouteMap.groupOf enforces LEASE-FIRST precedence (including untagged lease after move back to default)', () => {
    const m = new RouteMap({
      version: 'v1',
      defaultGroup: 0,
      namespaces: { billing: 1, analytics: 2048 },
      queues: { invoices: 'billing', events: 'analytics' }
    })
    const pidGroup1 = String((1n << 40n) + 5n)
    const pidGroup2048 = String((2048n << 40n) + 9n)

    // Lease beats partitionId even when untagged (namespace moved back to group 0)
    assert.equal(m.groupOf({ leaseId: 'untagged-uuid', partitionId: pidGroup1 }), 0)
    assert.equal(m.groupOf({ leaseId: 'g2048.uuid', partitionId: pidGroup1 }), 2048)
    assert.equal(m.groupOf({ leaseId: 'g1.uuid', queue: 'orders' }), 1)
    // Empty leaseId falls through to partitionId
    assert.equal(m.groupOf({ leaseId: '', partitionId: pidGroup1 }), 1)
    assert.equal(m.groupOf({ partitionId: pidGroup2048, queue: 'orders' }), 2048)
    assert.equal(m.groupOf({ partitionId: '17', queue: 'invoices' }), 0)
    // Queue uses catalog row, never its name
    assert.equal(m.groupOf({ queue: 'invoices' }), 1)
    assert.equal(m.groupOf({ queue: 'events' }), 2048)
    assert.equal(m.groupOf({ queue: 'billing.x' }), 0)
    // Namespace & KV namespace
    assert.equal(m.groupOf({ namespace: 'billing' }), 1)
    assert.equal(m.groupOf({ namespace: 'shop' }), 0)
    assert.equal(m.groupOf({ kvNamespace: 'queen-locks.billing' }), 1)
    assert.equal(m.groupOf({ kvNamespace: 'queen-pg.billing' }), 1)
    assert.equal(m.groupOf({ kvNamespace: 'queen-feed.billing' }), 1)
    assert.equal(m.groupOf({ kvNamespace: 'queen-feed.analytics' }), 2048)
    assert.equal(m.groupOf({ kvNamespace: 'queen-feed' }), 0)
    assert.equal(m.groupOf({ kvNamespace: 'queen-locks' }), 0)
    assert.equal(m.groupOf({}), 0)
    assert.equal(m.groupOf(null), 0)
  })

  it('parseRouteMap validates version/routes and prefers subCluster over group', () => {
    // Older broker response without version or routes throws
    assert.throws(() => parseRouteMap({ namespaces: [], queues: [], groups: { default: 0 } }), /no version or no routes/)
    assert.throws(() => parseRouteMap('{"version":"","routes":[]}'), /no version or no routes/)
    assert.throws(() => parseRouteMap('{"version":"v1","routes":null}'), /no version or no routes/)

    // Accepts subCluster alias and prefers it over group (including subCluster: 0)
    const json = JSON.stringify({
      version: 'v42',
      namespaces: [
        { namespace: 'billing', subCluster: 12, group: 99 },
        { namespace: 'legacy', group: 3 },
        { namespace: 'pinned0', subCluster: 0, group: 5 }
      ],
      queues: [{ queue: 'invoices', namespace: 'billing' }],
      groups: { default: 0 },
      routes: [
        { subCluster: 0, group: 99, leader: 1, nodes: [{ id: 1, address: '10.0.0.1:6632', voter: true }] },
        { subCluster: 12, leader: null, nodes: [{ id: 2, address: '10.0.0.2:6632', voter: true }] }
      ]
    })
    const m = parseRouteMap(Buffer.from(json, 'utf8'))
    assert.equal(m.version, 'v42')
    assert.equal(m.defaultGroup, 0)
    assert.equal(m.namespaces.get('billing'), 12)
    assert.equal(m.namespaces.get('legacy'), 3)
    assert.equal(m.namespaces.get('pinned0'), 0)
    assert.equal(m.queues.get('invoices'), 'billing')
    assert.equal(m.groups.get(0).hasLeader, true)
    assert.equal(m.groups.get(0).leader, 1)
    assert.equal(m.groups.get(12).hasLeader, false)
    assert.equal(m.groups.get(12).leader, null)
  })
})

// ---------------------------------------------------------------------------
// 2. Routing modes & defaults against fake multi-node HTTP cluster
// ---------------------------------------------------------------------------

describe('NamespaceRouter — modes, defaults, and request path routing', () => {
  it('defaults to sticky followers when namespaceRouting is omitted', async () => {
    const c = await createFakeCluster(1, 2, 3, 4, 5)
    c.billingMap('v1', { followersOf1: [3, 5] })

    // Single seed URL, namespaceRouting omitted -> sticky followers!
    const q = makeNamespaceQueen([c.url(2)], undefined)
    await waitFor('map', () => q.namespaceRouter.map !== null)
    await waitFor('a follower of group 1', () => q.namespaceRouter.route({ queue: 'invoices' }))
    c.clear()

    for (let i = 0; i < 6; i++) {
      await q.queue('invoices').partition('p').push([{ data: { n: i } }])
    }
    const g1Hits = { 3: c.took(3).length, 4: c.took(4).length, 5: c.took(5).length }
    assert.equal(g1Hits[4], 0, 'default sticky followers must not send to leader 4')
    assert.equal(g1Hits[3] + g1Hits[5], 6, 'all 6 requests go to group 1 followers')
    assert.ok(g1Hits[3] === 6 || g1Hits[5] === 6, `must stick to one follower, got ${JSON.stringify(g1Hits)}`)

    // Default group 0 has single follower node 2 (leader is node 1)
    c.clear()
    for (let i = 0; i < 4; i++) {
      await q.queue('orders').push([{ data: { n: i } }])
    }
    assert.equal(c.took(2).length, 4, 'group 0 requests go to follower 2')
    assert.equal(c.took(1).length, 0, 'group 0 leader 1 receives no routed traffic')

    // Explicit seeds select distinct followers deterministically
    const q0 = makeNamespaceQueen([c.url(1)], { seed: 0, refreshMillis: 60000 })
    const q1 = makeNamespaceQueen([c.url(1)], { seed: 1, refreshMillis: 60000 })
    await reaches(q0, { queue: 'invoices' }, c.url(3))
    await reaches(q1, { queue: 'invoices' }, c.url(5))
    c.clear()
    await q0.queue('invoices').push([{ data: { a: 1 } }])
    assert.equal(c.whoTook().who, 3)
    await q1.queue('invoices').push([{ data: { a: 2 } }])
    assert.equal(c.whoTook().who, 5)
  })

  it('routes every request path to its group leader in explicit leader mode (leaderOnly / members: false)', async () => {
    const c = await createFakeCluster(1, 2, 3, 4)
    c.billingMap('v1', { useSubCluster: true })

    // Test both leaderOnly: true and members: false
    const q = makeNamespaceQueen([c.url(2)], { leaderOnly: true, refreshMillis: 60000 })
    await reaches(q, { queue: 'invoices' }, c.url(4))
    await reaches(q, { queue: 'orders' }, c.url(1))
    const pidGroup1 = String((1n << 40n) + 5n)

    const cases = [
      ['push to billing queue', () => q.queue('invoices').partition('p').push([{ data: { n: 1 } }]), 4],
      ['push to default queue', () => q.queue('orders').push([{ data: { n: 1 } }]), 1],
      ['push to billing-named unconfigured queue', () => q.queue('billing.x').push([{ data: { n: 1 } }]), 1],
      ['buffered durable push to billing queue', async () => {
        await q.queue('invoices').buffer({ messageCount: 1, timeMillis: 60000 }).push([{ data: { n: 2 } }])
        await q.flushAllBuffers()
      }, 4],
      ['pop of billing queue', () => q.queue('invoices').batch(1).wait(false).pop(), 4],
      ['discovery pop of billing namespace', () => q.queue(null).namespace('billing').batch(1).wait(false).pop(), 4],
      ['consume pop of billing queue', async () => {
        const ac = new AbortController()
        c.answers(4, (_req, res) => {
          ac.abort()
          res.writeHead(200, { 'Content-Type': 'application/json' })
          res.end(JSON.stringify({ messages: [] }))
        })
        try {
          await q.queue('invoices').wait(false).consume(async () => {}, { signal: ac.signal })
        } finally {
          c.answers(4, null)
        }
      }, 4],
      ['ack with group 1 lease & pid', () => q.ack({ transactionId: 't1', partitionId: pidGroup1, leaseId: 'g1.l' }, true), 4],
      ['ack with untagged lease after move back to default (lease beats pid)', () =>
        q.ack({ transactionId: 't2', partitionId: pidGroup1, leaseId: 'untagged-l' }, true), 1],
      ['ack with no leaseId routes by pid', () => q.ack({ transactionId: 't3', partitionId: pidGroup1 }, true), 4],
      ['ack of default group message', () => q.ack({ transactionId: 't4', partitionId: '17', leaseId: 'l' }, true), 1],
      ['batch ack in group 1', () => q.ack([
        { transactionId: 'a', partitionId: pidGroup1, leaseId: 'g1.l' },
        { transactionId: 'b', partitionId: pidGroup1, leaseId: 'g1.l' }
      ], true), 4],
      ['renew group 1 lease', () => q.renew('g1.lease'), 4],
      ['renew untagged lease', () => q.renew('lease'), 1],
      ['KV get of billing', () => q.kv.get('billing', 'k'), 4],
      ['KV get of queen-locks.billing', () => q.kv.get('queen-locks.billing', 'k'), 4],
      ['KV get of queen-pg.billing', () => q.kv.get('queen-pg.billing', 'p'), 4],
      ['KV get of queen-feed.billing', () => q.kv.get('queen-feed.billing', 'q1'), 4],
      ['KV get of unplaced namespace', () => q.kv.get('shop', 'k'), 1],
      ['locks getIn billing', () => q.locks.getIn('billing', 'invoice-run'), 4],
      ['locks get default', () => q.locks.get('daily-report'), 1],
      ['feed probe in billing namespace', async () => {
        const r = q.feed({ namespace: 'billing' })
        try { await r.probe() } finally { await r.close() }
      }, 4],
      ['feed probe on literal billing queue', async () => {
        const r = q.feed({ queues: ['invoices'] })
        try { await r.probe() } finally { await r.close() }
      }, 4],
      ['timers peek/list/schedule/cancel on billing queue', async () => {
        await q.timer('invoices').key('t1').peek()
        await q.timer('invoices').list()
        await q.timer('invoices').key('t1').delay('10s').payload({ a: 1 }).schedule()
        await q.timer('invoices').key('t1').cancel()
      }, 4],
      ['offset fetch on billing queue', () => q.queue('invoices').fetch(['p1']), 4],
      ['changedSince on billing queue', () => q.queue('invoices').changedSince(), 4],
      ['transaction acking in group 1', () =>
        q.transaction()
          .ack({ transactionId: 't1', partitionId: pidGroup1, leaseId: 'g1.l' })
          .queue('invoices').push([{ data: { n: 1 } }])
          .commit(), 4],
      ['transaction with KV in billing only', () =>
        q.transaction().kv.put('billing', 'k', { v: 1 }, { ttl: '1m' }).commit(), 4],
      ['transaction with timer in invoices only', () =>
        q.transaction().timer('invoices').key('tk').delay('5s').payload({ x: 1 }).schedule().commit(), 4]
    ]

    for (const [label, fn, want] of cases) {
      c.clear()
      await fn()
      const { who, hits } = c.whoTook()
      assert.equal(who, want, `${label}: reached node ${who} (${JSON.stringify(hits.map((h) => `${h.method} ${h.path}`))}), want ${want}`)
    }

    // Verify members: false also routes to leader
    const qLeader = makeNamespaceQueen([c.url(2)], { members: false, refreshMillis: 60000 })
    await reaches(qLeader, { queue: 'invoices' }, c.url(4))
    c.clear()
    await qLeader.queue('invoices').push([{ data: { ok: true } }])
    assert.equal(c.whoTook().who, 4)
  })

  it('supports members round-robin, followers round-robin, and knownUrlsOnly', async () => {
    const c = await createFakeCluster(1, 2, 3, 4, 5)
    c.billingMap('v1', { followersOf1: [3, 5] })

    // Members round-robin (followers: false, sticky: false)
    const qMembers = makeNamespaceQueen([c.url(1)], { refreshMillis: 60000, members: true, followers: false, sticky: false })
    await reaches(qMembers, { queue: 'invoices' }, c.url(3), c.url(4), c.url(5))
    c.clear()
    for (let i = 0; i < 9; i++) {
      await qMembers.queue('invoices').push([{ data: { i } }])
    }
    assert.equal(c.took(3).length, 3)
    assert.equal(c.took(4).length, 3)
    assert.equal(c.took(5).length, 3)
    assert.equal(c.took(1).length, 0)
    assert.equal(c.took(2).length, 0)

    // Followers round-robin (members: true, followers: true, sticky: false)
    const qFollowers = makeNamespaceQueen([c.url(1)], { refreshMillis: 60000, members: true, followers: true, sticky: false })
    await reaches(qFollowers, { queue: 'invoices' }, c.url(3), c.url(5))
    c.clear()
    for (let i = 0; i < 6; i++) {
      await qFollowers.queue('invoices').push([{ data: { i } }])
    }
    assert.equal(c.took(3).length, 3)
    assert.equal(c.took(5).length, 3)
    assert.equal(c.took(4).length, 0, 'leader 4 skipped in followers mode')

    // knownUrlsOnly: true only routes to configured URLs
    const qKnown = makeNamespaceQueen([c.url(1), c.url(3)], { refreshMillis: 60000, leaderOnly: true, knownUrlsOnly: true })
    await waitFor('map', () => qKnown.namespaceRouter.map !== null)
    c.clear()
    await qKnown.queue('invoices').push([{ data: { i: 1 } }])
    assert.equal(c.took(4).length, 0, 'unknown leader 4 must not be dialed when knownUrlsOnly: true')
    c.clear()
    await qKnown.queue('orders').push([{ data: { i: 2 } }])
    assert.equal(c.whoTook().who, 1, 'known leader 1 is dialed directly')
  })
})

// ---------------------------------------------------------------------------
// 3. Header observation, wrong_group, periodic refresh, suspect failover
// ---------------------------------------------------------------------------

describe('NamespaceRouter — failover, header observation, and wrong_group', () => {
  it('follows failover named by x-queen-sub-cluster-leader and x-queen-group-leader headers', async () => {
    const c = await createFakeCluster(1, 2, 3, 4)
    // Node 3 led before, so it has answered this client already.
    c.setMap({
      version: 'v0',
      namespaces: { billing: 1 },
      queues: { invoices: 'billing' },
      groups: [{ group: 0, leader: 1, members: [1, 2] }, { group: 1, leader: 3, members: [3, 4] }]
    })
    const q = makeNamespaceQueen([c.url(1)], { leaderOnly: true, refreshMillis: 60000, minRefreshGapMillis: 5 })
    await reaches(q, { queue: 'invoices' }, c.url(3))
    c.billingMap('v1')
    await q.namespaceRouter.refresh()
    await reaches(q, { queue: 'invoices' }, c.url(4))
    const readsBefore = c.reads

    // Node 4 answers using new x-queen-sub-cluster headers naming node 3 as leader
    c.answersHeaders(4, {
      [SUB_CLUSTER_HEADER]: '1',
      [SUB_CLUSTER_LEADER_HEADER]: '3',
      [GROUP_HEADER]: '1',
      [GROUP_LEADER_HEADER]: '4'
    }, 200, [{ status: 'queued' }])

    c.clear()
    await q.queue('invoices').push([{ data: { n: 1 } }])
    assert.equal(c.whoTook().who, 4)

    // Immediately follows node 3 without waiting for map refresh!
    await q.queue('invoices').push([{ data: { n: 2 } }])
    assert.equal(c.whoTook().who, 3)
    await waitFor('map refresh triggered by header', () => c.reads > readsBefore)

    // Legacy x-queen-group headers also work when x-queen-sub-cluster is absent
    await waitFor('map reverted to leader 4', () => q.namespaceRouter.route({ queue: 'invoices' })?.url === c.url(4))
    c.answersHeaders(4, { [GROUP_HEADER]: '1', [GROUP_LEADER_HEADER]: '3' }, 200, [{ status: 'queued' }])
    c.clear()
    await q.queue('invoices').push([{ data: { n: 3 } }])
    assert.equal(c.whoTook().who, 4)
    await q.queue('invoices').push([{ data: { n: 4 } }])
    assert.equal(c.whoTook().who, 3)

    // Agreeing headers trigger zero extra reads
    c.answersHeaders(4, { [SUB_CLUSTER_HEADER]: '1', [SUB_CLUSTER_LEADER_HEADER]: '4' }, 200, [{ status: 'queued' }])
    await waitFor('map back to 4', () => q.namespaceRouter.route({ queue: 'invoices' })?.url === c.url(4))
    await new Promise((r) => setTimeout(r, 25))
    const settled = c.reads
    for (let i = 0; i < 5; i++) {
      await q.queue('invoices').push([{ data: { n: i } }])
    }
    await new Promise((r) => setTimeout(r, 40))
    assert.equal(c.reads, settled, 'agreeing headers must not trigger refreshes')

    // In default sticky follower mode, failover header immediately shifts follower traffic off the new leader
    const qSticky = makeNamespaceQueen([c.url(1)], { refreshMillis: 60000, minRefreshGapMillis: 60000 })
    await reaches(qSticky, { queue: 'invoices' }, c.url(3))
    c.answersHeaders(3, { [SUB_CLUSTER_HEADER]: '1', [SUB_CLUSTER_LEADER_HEADER]: '3' }, 200, [{ status: 'queued' }])
    c.clear()
    await qSticky.queue('invoices').push([{ data: { n: 10 } }])
    assert.equal(c.whoTook().who, 3, 'before failover, follower 3 serves')
    await reaches(qSticky, { queue: 'invoices' }, c.url(4))
    await qSticky.queue('invoices').push([{ data: { n: 11 } }])
    assert.equal(c.whoTook().who, 4, 'after node 3 announces itself leader, follower traffic shifts to node 4')
  })

  it('refreshes map when another group served, leader header is missing, or broker returns wrong_group', async () => {
    const c = await createFakeCluster(1, 2, 3, 4)
    c.billingMap('v1')
    const q = makeNamespaceQueen([c.url(1)], { leaderOnly: true, refreshMillis: 60000, minRefreshGapMillis: 5 })
    await waitFor('map', () => q.namespaceRouter.map !== null)

    // 1. Another group served it
    let reads = c.reads
    c.answersHeaders(4, { [SUB_CLUSTER_HEADER]: '0', [SUB_CLUSTER_LEADER_HEADER]: '1' }, 200, [{ status: 'queued' }])
    c.setMap({
      version: 'v2',
      defaultGroup: 0,
      namespaces: { billing: 1 },
      queues: {},
      groups: [
        { group: 0, leader: 1, members: [1, 2] },
        { group: 1, leader: 4, members: [3, 4] }
      ]
    })
    await q.queue('invoices').push([{ data: { n: 1 } }])
    await waitFor('v2 map', () => q.namespaceRouter.map.version === 'v2')
    assert.ok(c.reads > reads)
    c.clear()
    await q.queue('invoices').push([{ data: { n: 2 } }])
    assert.equal(c.whoTook().who, 1)

    // 2. Missing leader header triggers refresh
    c.billingMap('v3')
    await q.namespaceRouter.refresh()
    reads = c.reads
    c.answersHeaders(4, { [GROUP_HEADER]: '1' }, 200, [{ status: 'queued' }])
    await q.queue('invoices').push([{ data: { n: 3 } }])
    await waitFor('refresh on missing leader header', () => c.reads > reads)

    // 3. wrong_group 400 refusal triggers refresh without marking node suspected
    reads = c.reads
    c.answersHeaders(4, {}, 400, { error: 'wrong_group: not in this raft group; group=0 placed=0', code: 'wrong_group' })
    await assert.rejects(async () => await q.queue('invoices').push([{ data: { n: 4 } }]), (err) => err.code === 'wrong_group')
    await waitFor('refresh on wrong_group', () => c.reads > reads)
    // Node 4 is NOT suspected
    assert.equal(q.namespaceRouter.route({ queue: 'invoices' })?.url, c.url(4))
  })

  it('backs off suspected followers, fails over to healthy follower, then leader, then recovers', async () => {
    const c = await createFakeCluster(1, 2, 3, 4, 5)
    c.billingMap('v1', { followersOf1: [3, 5] })

    const q = makeNamespaceQueen([c.url(1)], { seed: 0, refreshMillis: 60000, suspectMillis: 200 })
    await reaches(q, { queue: 'invoices' }, c.url(3))

    // Drop connections on follower 3 (seed 0's primary sticky follower)
    c.answers(3, (req) => req.socket.destroy())
    c.clear()

    // First push tries follower 3, fails over to configured seed node 1 and succeeds
    await q.queue('invoices').push([{ data: { n: 1 } }])
    assert.equal(c.took(3).length, 1, 'initial attempt went to sticky follower 3')
    assert.equal(c.took(1).length, 1, 'failover retry went to configured seed node 1')

    // Next push skips suspected follower 3 and routes straight to healthy follower 5!
    await reaches(q, { queue: 'invoices' }, c.url(5))
    await q.queue('invoices').push([{ data: { n: 2 } }])
    assert.equal(c.whoTook().who, 5, 'failed over to healthy follower 5')

    // Now break follower 5 too -> falls back to group leader 4!
    c.answers(5, (_req, res) => { res.writeHead(503); res.end('{"error":"busy"}') })
    await q.queue('invoices').push([{ data: { n: 3 } }])
    assert.equal(c.took(5).length, 1)
    assert.equal(c.took(1).length, 1)

    await reaches(q, { queue: 'invoices' }, c.url(4))
    await q.queue('invoices').push([{ data: { n: 4 } }])
    assert.equal(c.whoTook().who, 4, 'all followers suspected -> falls back to leader 4')

    // Restore follower 3 and wait out suspectMillis -> returns to sticky follower 3
    c.answers(3, null)
    c.answers(5, null)
    await new Promise((r) => setTimeout(r, 240))
    await reaches(q, { queue: 'invoices' }, c.url(3))
    c.clear()
    await q.queue('invoices').push([{ data: { n: 5 } }])
    assert.equal(c.whoTook().who, 3, 'recovered sticky follower 3 after suspect backoff')
  })

  it('refreshes periodically and falls back to affinity on older brokers without /api/v1/namespaces', async () => {
    // Older broker (404 on /api/v1/namespaces)
    const oldCluster = await createFakeCluster(1, 2)
    const qOld = makeNamespaceQueen([oldCluster.url(1), oldCluster.url(2)], { refreshMillis: 60000 })
    await waitFor('attempted read', () => oldCluster.reads > 0)
    assert.equal(qOld.namespaceRouter.map, null)
    oldCluster.clear()
    const lbOld = new LoadBalancer([oldCluster.url(1), oldCluster.url(2)], 'namespace', { affinityHashRing: 128 })
    const lbAffinity = new LoadBalancer([oldCluster.url(1), oldCluster.url(2)], 'affinity', { affinityHashRing: 128 })
    const used = new Set()
    for (let i = 0; i < 50; i++) {
      used.add(lbOld.getNextUrl(`q${i}:*:g`))
      assert.equal(lbOld.getNextUrl(`q${i}:*:g`), lbAffinity.getNextUrl(`q${i}:*:g`))
    }
    assert.equal(used.size, 2, 'the keys spread over both nodes')
    // The client itself: every pop of one queue goes to the node its key names.
    for (let i = 0; i < 6; i++) {
      await qOld.queue('invoices').batch(1).wait(false).pop()
    }
    assert.deepEqual([oldCluster.took(1).length, oldCluster.took(2).length].sort(), [0, 6])

    // Periodic refresh picks up leader move without any request headers
    const c = await createFakeCluster(1, 2, 3, 4)
    c.billingMap('v1')
    const q = makeNamespaceQueen([c.url(1)], { leaderOnly: true, refreshMillis: 30 })
    await waitFor('v1', () => q.namespaceRouter.map?.version === 'v1')
    c.setMap({
      version: 'v2',
      defaultGroup: 0,
      namespaces: { billing: 1 },
      queues: { invoices: 'billing' },
      groups: [
        { group: 0, leader: 1, members: [1, 2] },
        { group: 1, leader: 3, members: [3, 4] }
      ]
    })
    await waitFor('v2 periodic refresh', () => q.namespaceRouter.map?.version === 'v2')
    await reaches(q, { queue: 'invoices' }, c.url(3))
    c.clear()
    await q.queue('invoices').push([{ data: { n: 1 } }])
    assert.equal(c.whoTook().who, 3)
  })

  it('respects noFailoverRetry on non-idempotent KV and lock ops while allowing failover on idempotent ones', async () => {
    const c = await createFakeCluster(1, 2, 3, 4)
    c.billingMap('v1')
    const q = makeNamespaceQueen([c.url(1)], { leaderOnly: true, refreshMillis: 60000, suspectMillis: 10 })
    const onNode4 = () => reaches(q, { queue: 'invoices' }, c.url(4))
    await onNode4()

    // Node 4 returns 500
    c.answers(4, (_req, res) => {
      res.writeHead(500, { 'Content-Type': 'application/json' })
      res.end('{"error":"internal"}')
    })

    // Non-idempotent KV incr -> single attempt on node 4, NO failover to node 1
    c.clear()
    await assert.rejects(() => q.kv.incr('billing', 'cnt', 1, { ttl: '1m' }))
    assert.equal(c.took(4).length, 1)
    assert.equal(c.took(1).length, 0, 'incr must not fail over on 500')

    // Non-idempotent lock release -> single attempt, NO failover
    await new Promise((r) => setTimeout(r, 20))
    await onNode4()
    c.clear()
    await assert.rejects(() => q.locks.release('inv', { token: 1, namespace: 'billing' }))
    assert.equal(c.took(4).length, 1)
    assert.equal(c.took(1).length, 0, 'lock release must not fail over on 500')

    // Non-idempotent owner-less acquire -> single attempt, NO failover
    await new Promise((r) => setTimeout(r, 20))
    await onNode4()
    c.clear()
    await assert.rejects(() => q.locks.acquire('inv', { ttl: '10s', namespace: 'billing' }))
    assert.equal(c.took(4).length, 1)
    assert.equal(c.took(1).length, 0, 'owner-less acquire must not fail over on 500')

    // Idempotent KV get -> fails over to node 1 and succeeds
    await new Promise((r) => setTimeout(r, 20))
    await onNode4()
    c.clear()
    await q.kv.get('billing', 'k')
    assert.equal(c.took(4).length, 1)
    assert.equal(c.took(1).length, 1, 'KV get fails over to healthy seed node')

    // Idempotent owner-bearing acquire -> fails over to node 1 and succeeds
    await new Promise((r) => setTimeout(r, 20))
    await onNode4()
    c.clear()
    await q.locks.acquire('inv', { ttl: '10s', owner: 'w1', namespace: 'billing' })
    assert.equal(c.took(4).length, 1)
    assert.equal(c.took(1).length, 1, 'owner-bearing acquire fails over')
  })

  it('Admin placeNamespace, getNamespace, routes, and setNamespaceAliases hit the exact endpoints', async () => {
    const c = await createFakeCluster(1, 2, 3, 4)
    c.billingMap('v9')
    c.answers(1, (req, res, raw) => {
      const p = new URL(req.url, 'http://localhost').pathname
      res.writeHead(200, { 'Content-Type': 'application/json' })
      if (p === '/api/v1/namespaces/billing/aliases') {
        res.end(JSON.stringify({ namespace: 'billing', aliases: JSON.parse(raw) }))
      } else if (p === '/api/v1/namespaces/billing') {
        res.end(JSON.stringify({ namespace: 'billing', group: 1, subCluster: 1, declared: true }))
      } else {
        res.end('{}')
      }
    })
    const q = new Queen({ url: c.url(1), handleSignals: false })
    cleanups.push(() => q.close())

    await q.admin.placeNamespace('billing', 1)
    await q.admin.placeNamespace('billing', 'auto')
    await q.admin.placeNamespace('billing', { subCluster: 2, skipConsumed: true })
    const info = await q.admin.getNamespace('billing')
    assert.equal(info.declared, true)
    assert.equal(info.group, 1)
    await q.admin.setNamespaceAliases('billing', { kv: ['sessions'], locks: ['invoice-job'] })
    const map = await q.admin.routes()
    assert.ok(map instanceof RouteMap)
    assert.equal(map.version, 'v9')
    assert.equal(map.namespaces.get('billing'), 1)
    assert.equal(map.queues.get('invoices'), 'billing')

    const hits = c.took(1)
    assert.equal(hits.length, 5)
    assert.deepEqual(hits[0], { method: 'PUT', path: '/api/v1/namespaces/billing', url: '/api/v1/namespaces/billing', body: { group: 1 }, raw: '{"group":1}' })
    assert.deepEqual(hits[1].body, { subCluster: 'auto' })
    assert.deepEqual(hits[2].body, { subCluster: 2, skipConsumed: true })
    assert.equal(hits[3].method, 'GET')
    assert.equal(hits[3].path, '/api/v1/namespaces/billing')
    assert.equal(hits[4].method, 'PUT')
    assert.equal(hits[4].path, '/api/v1/namespaces/billing/aliases')
    assert.deepEqual(hits[4].body, { kv: ['sessions'], locks: ['invoice-job'] })
  })
})

// ---------------------------------------------------------------------------
// 4. The default: nodes this client cannot reach, clusters without sub-clusters
// ---------------------------------------------------------------------------

/** A listener that accepts connections and never answers: a request to it waits for its timeout. */
async function silentAddress() {
  const sockets = new Set()
  const server = createTcpServer((s) => { sockets.add(s); s.on('error', () => {}); s.on('close', () => sockets.delete(s)) })
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve))
  cleanups.push(() => new Promise((resolve) => {
    for (const s of sockets) s.destroy()
    server.close(resolve)
  }))
  return { address: `127.0.0.1:${server.address().port}`, get connections() { return sockets.size } }
}

/** One node, whose map puts every queue in a group of other addresses. */
function mapNaming(version, ...addresses) {
  return JSON.stringify({
    version,
    namespaces: [],
    queues: [],
    groups: { default: 0, tenantGroups: 1 },
    routes: [{ group: 0, leader: 1, nodes: addresses.map((address, i) => ({ id: i + 1, address, voter: true })) }]
  })
}

describe('NamespaceRouter — as the default strategy', () => {
  it('never lets a request wait for an address of the map that does not answer', async () => {
    const c = await createFakeCluster(1)
    const silent = [await silentAddress(), await silentAddress(), await silentAddress()]
    c.routes = mapNaming('v1', ...silent.map((s) => s.address))
    const q = makeNamespaceQueen([c.url(1)], { suspectMillis: 20 })
    await waitFor('map', () => q.namespaceRouter.map !== null)

    for (let i = 0; i < 20; i++) {
      const t = performance.now()
      await q.queue('invoices').push([{ data: { i } }])
      const took = performance.now() - t
      assert.ok(took < 1000, `push ${i} took ${took.toFixed(0)} ms`)
      await new Promise((r) => setTimeout(r, 5))
    }
    assert.equal(c.took(1).length, 20, 'the configured node took them all')
    assert.ok(silent.some((s) => s.connections > 0), 'the addresses were tried, in the background')
  })

  it('does not use an address where another cluster answers', async () => {
    const mine = await createFakeCluster(1)
    const other = await createFakeCluster(9)
    mine.routes = mapNaming('mine', other.addr(9))
    other.routes = mapNaming('other', other.addr(9))
    const q = makeNamespaceQueen([mine.url(1)], { suspectMillis: 10 })
    await waitFor('map', () => q.namespaceRouter.map !== null)
    for (let i = 0; i < 10; i++) {
      await q.queue('invoices').push([{ data: { i } }])
      await new Promise((r) => setTimeout(r, 10))
    }
    assert.ok(other.reads > 0, 'it was asked for its map')
    assert.equal(other.took(9).length, 0, 'and got no request')
    assert.equal(mine.took(1).length, 10)
  })

  it('asks a node that failed again before it sends it a request', async () => {
    const c = await createFakeCluster(1, 2)
    c.routes = mapNaming('v1', c.addr(2))
    const q = makeNamespaceQueen([c.url(1)], { suspectMillis: 10, minRefreshGapMillis: 60000 })
    await reaches(q, { queue: 'invoices' }, c.url(2))

    c.answers(2, (req) => req.socket.destroy())
    c.clear()
    await q.queue('invoices').push([{ data: { n: 1 } }])
    assert.equal(c.took(2).length, 1, 'the request it failed on')
    // From here it answers nothing, the map neither.
    let asked = 0
    const listeners = c.nodes.get(2).server.listeners('request')
    c.nodes.get(2).server.removeAllListeners('request')
    c.nodes.get(2).server.on('request', (req) => { asked++; req.socket.destroy() })
    for (let i = 0; i < 10; i++) {
      await new Promise((r) => setTimeout(r, 15))
      await q.queue('invoices').push([{ data: { n: i } }])
    }
    assert.ok(asked > 0 && asked < 10, `asked ${asked} times, less and less often`)
    assert.equal(c.took(1).length, 11, 'and every request went to the configured node')

    c.nodes.get(2).server.removeAllListeners('request')
    for (const l of listeners) c.nodes.get(2).server.on('request', l)
    c.answers(2, null)
    await reaches(q, { queue: 'invoices' }, c.url(2))
  })

  it('is the default, and sends nothing of its own until an answer names a sub-cluster', async () => {
    const c = await createFakeCluster(1, 2)
    c.routes = mapNaming('v1', c.addr(2))
    const q = new Queen({ url: c.url(1), handleSignals: false })
    cleanups.push(() => q.close())
    for (let i = 0; i < 3; i++) await q.queue('invoices').push([{ data: { i } }])
    await new Promise((r) => setTimeout(r, 50))
    assert.equal(c.reads, 0, 'no read of the map')
    assert.equal(c.took(1).length, 3)

    c.answersHeaders(1, { [SUB_CLUSTER_HEADER]: '0', [SUB_CLUSTER_LEADER_HEADER]: '1' }, 200, [{ status: 'queued' }])
    await q.queue('invoices').push([{ data: { n: 4 } }])
    await reaches(q, { queue: 'invoices' }, c.url(2))
    c.clear()
    await q.queue('invoices').push([{ data: { n: 5 } }])
    assert.equal(c.whoTook().who, 2)
  })

  it('gives a single configured node the attempts and waits it always had', async () => {
    const c = await createFakeCluster(1)
    for (const strategy of [undefined, 'namespace', 'affinity']) {
      const q = new Queen({ url: c.url(1), handleSignals: false, retryDelayMillis: 5, ...(strategy ? { loadBalancingStrategy: strategy } : {}) })
      cleanups.push(() => q.close())
      let n = 0
      c.answers(1, (_req, res) => {
        n++
        res.writeHead(n < 3 ? 503 : 200, { 'Content-Type': 'application/json' })
        res.end(n < 3 ? '{"error":"no leader"}' : '[{"status":"queued"}]')
      })
      await q.queue('invoices').push([{ data: { n: 1 } }])
      assert.equal(n, 3, `${strategy ?? 'default'}: third attempt`)
    }

    // The same when that node is the one the map routes to.
    c.routes = mapNaming('v1', c.addr(1))
    const q = makeNamespaceQueen([c.url(1)], {}, { retryAttempts: 3, retryDelayMillis: 5 })
    await reaches(q, { queue: 'invoices' }, c.url(1))
    let n = 0
    c.answers(1, (_req, res) => {
      n++
      res.writeHead(n < 3 ? 503 : 200, { 'Content-Type': 'application/json' })
      res.end(n < 3 ? '{"error":"no leader"}' : '[{"status":"queued"}]')
    })
    await q.queue('invoices').push([{ data: { n: 1 } }])
    assert.equal(n, 3, 'routed: third attempt')
  })
})
