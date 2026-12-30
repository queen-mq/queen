/**
 * Feed reader and Feed streams namespace scoping (`queen-feed.<ns>` +
 * `queen-locks.<ns>` + isolated `queryQueueName`) tests.
 */

import { describe, it, afterEach } from 'node:test'
import assert from 'node:assert/strict'
import crypto from 'node:crypto'
import { createServer } from 'node:http'

import { Queen, Stream, FeedReader, POSITION_NAMESPACE, positionNamespaceOf } from '../../client-v2/index.js'
import { queryQueueName } from '../../client-v2/streams/runtime/feed/query.js'
import { aboutKey } from '../../client-v2/streams/runtime/feed/about.js'
import { fakeBroker, fakeQueen, until } from './fakeBroker.js'

const cleanups = []
afterEach(async () => {
  while (cleanups.length) {
    await cleanups.pop()().catch(() => {})
  }
})

describe('Feed namespace helpers & validation', () => {
  it('computes positionNamespaceOf and isolated queryQueueName matching Go SDK', () => {
    assert.equal(POSITION_NAMESPACE, 'queen-feed')
    assert.equal(positionNamespaceOf(), 'queen-feed')
    assert.equal(positionNamespaceOf(''), 'queen-feed')
    assert.equal(positionNamespaceOf('billing'), 'queen-feed.billing')

    // Default namespace hash is byte-identical to pre-namespace hash
    const legacy = `queen-feed-q.${crypto.createHash('sha256').update('queen-feed\norders-agg').digest('hex').slice(0, 16)}.0`
    assert.equal(queryQueueName('orders-agg', 0), legacy)
    assert.equal(queryQueueName('orders-agg', 0, ''), legacy)

    // Scoped namespace hashes `${positionNamespaceOf(ns)}\n${queryId}`
    const scoped = `queen-feed-q.${crypto.createHash('sha256').update('queen-feed.billing\norders-agg').digest('hex').slice(0, 16)}.2`
    assert.equal(queryQueueName('orders-agg', 2, 'billing'), scoped)
    assert.notEqual(queryQueueName('orders-agg', 0, 'billing'), queryQueueName('orders-agg', 0, ''))
    assert.notEqual(queryQueueName('orders-agg', 0, 'billing'), queryQueueName('orders-agg', 0, 'shop'))
  })

  it('rejects invalid namespaces and mismatched source/run namespaces', async () => {
    const b = fakeBroker()
    const queen = fakeQueen(b, 'q', { ephemeral: true })

    const badNames = ['Billing', '-a', '.a', '_a', 'a b', 'a/b', 'queen-feed', 'queen-x', 'a'.repeat(53)]
    for (const bad of badNames) {
      await assert.rejects(
        () => Stream.fromFeed(queen, { namespace: bad }).to(queen.queue('out')).run({ queryId: 'q1' }),
        /namespace must match/,
        `expected rejection for ${bad}`
      )
      await assert.rejects(
        () => Stream.fromFeed(queen).to(queen.queue('out')).run({ queryId: 'q1', namespace: bad }),
        /namespace must match/,
        `expected rejection on run for ${bad}`
      )
      assert.throws(() => Stream.view(queen, 'q1', { namespace: bad }), /namespace must match/)
    }

    // Mismatch between source and run options
    await assert.rejects(
      () => Stream.fromFeed(queen, { namespace: 'billing' }).to(queen.queue('out')).run({ queryId: 'q1', namespace: 'shop' }),
      /disagree/
    )
  })
})

describe('FeedReader — namespace wire contract', () => {
  it('includes namespace in read() and probe() bodies only when non-empty', async () => {
    const calls = []
    const http = {
      async post(path, body, _t, _a, _rk, _sig, reqOpts) {
        calls.push({ path, body: JSON.parse(JSON.stringify(body)), reqOpts })
        return { entries: [], next: 1, caughtUp: true, applied: 0, resolvedTs: '2026-11-06T09:00:00.000Z' }
      },
      async destroy() {}
    }

    const scoped = new FeedReader(http, () => http, 'http', { namespace: 'billing', queues: ['invoices*'] })
    await scoped.probe()
    await scoped.read({ waitMillis: 0 })
    await scoped.close()

    assert.equal(calls[0].body.namespace, 'billing')
    assert.deepEqual(calls[0].reqOpts, { route: { namespace: 'billing' } })
    assert.equal(calls[1].body.namespace, 'billing')
    assert.deepEqual(calls[1].reqOpts, { route: { namespace: 'billing' } })

    const plain = new FeedReader(http, () => http, 'http', { queues: ['orders'] })
    await plain.probe()
    await plain.read({ waitMillis: 0 })
    await plain.close()

    assert.equal('namespace' in calls[2].body, false, 'probe omits namespace when default')
    assert.deepEqual(calls[2].reqOpts, { route: { queue: 'orders' } })
    assert.equal('namespace' in calls[3].body, false, 'read omits namespace when default')

    // Glob-only queue with no namespace has no route hint
    const globOnly = new FeedReader(http, () => http, 'http', { queues: ['orders*'] })
    await globOnly.probe()
    await globOnly.close()
    assert.equal(calls[4].reqOpts, null)
  })

  it('probe() asks about the queues the reader reads', async () => {
    let asked = null
    const http = {
      async post(_path, body) {
        asked = JSON.parse(JSON.stringify(body))
        return { entries: [], next: 1, caughtUp: true, applied: 0, resolvedTs: '2026-11-06T09:00:00.000Z' }
      },
      async destroy() {}
    }
    const probed = async (options) => {
      const r = new FeedReader(http, () => http, 'http', options)
      await r.probe()
      await r.close()
      return asked
    }
    const nothing = { from: 'now', maxWaitMs: 0, maxRecords: 1 }
    assert.deepEqual(await probed({ queues: ['orders', 'inv*'] }), { ...nothing, queues: ['orders', 'inv*'] })
    assert.deepEqual(await probed({ queues: ['invoices'], namespace: 'billing' }), { ...nothing, queues: ['invoices'], namespace: 'billing' })
    // A namespace alone: its queues live together, and the call says which.
    assert.deepEqual(await probed({ namespace: 'billing' }), { ...nothing, namespace: 'billing' })
    // Neither: every queue, by a pattern.
    assert.deepEqual(await probed({}), { ...nothing, queues: ['*'] })
  })

  it('run() fails at its start, with the code, when the queues live in two sub-clusters', async () => {
    const b = fakeBroker()
    const queen = fakeQueen(b)
    b.push({ queue: 'orders', partition: 'c1', data: { n: 1 } })
    // As the broker: refused when a pattern, or no queue at all, selects one
    // that lives elsewhere. A call that asks for a position alone is not.
    const read = b.read
    b.read = async (body, again) => {
      const positionOnly = body.from === 'now' && !body.maxWaitMs && !body.queues
      const byPattern = !body.queues || body.queues.some((q) => /[*?]/.test(q))
      if (!body.namespace && byPattern && !positionOnly) {
        throw Object.assign(new Error('queue invoices of namespace billing lives in another sub-cluster'), { status: 400, code: 'cross_namespace' })
      }
      return read(body, again)
    }
    const started = async (source) => {
      const runner = await Stream.fromFeed(queen, { ...source, from: 'earliest' })
        .to(queen.queue('out'))
        .run({ queryId: 'q1', waitMillis: 20, commitEveryMillis: 0, onError: () => {} })
      cleanups.push(() => runner.stop())
    }
    for (const source of [{}, { queues: ['inv*'] }, { queues: ['orders', 'inv*'] }]) {
      await assert.rejects(() => started(source), { status: 400, code: 'cross_namespace' }, JSON.stringify(source))
    }
    // It stopped before it took a lock or wrote anything.
    assert.equal(b.lockCalls.length, 0)
    assert.equal(b.txns.length, 0)

    await started({ queues: ['orders'] })
    await until(() => b.messages('out').length === 1, 3000, 'a stream over one sub-cluster')
  })
})

describe('FeedRunner & FeedView — full namespace isolation (queen-feed.<ns> + queen-locks.<ns>)', () => {
  it('writes position, snapshots, #about, and locks exclusively in queen-feed.billing and queen-locks.billing', async () => {
    const T0 = Date.parse('2026-11-06T09:00:00.000Z')
    const b = fakeBroker({ start: T0 })
    const queen = fakeQueen(b, 'billing-runner', { ephemeral: true })

    b.push({ queue: 'invoices', partition: 'c1', data: { amount: 10 } })
    b.push({ queue: 'invoices', partition: 'c1', data: { amount: 25 } })

    const runner = await Stream.fromFeed(queen, { queues: ['invoices'], namespace: 'billing', from: 'earliest' })
      .windowTumbling({ seconds: 10 })
      .aggregate({ sum: (v) => v.amount, count: () => 1 })
      .name('totals')
      .to(queen.queue('invoice-totals'))
      .run({
        queryId: 'billing-agg',
        namespace: 'billing', // matching on both source and run is allowed
        waitMillis: 20,
        commitEveryMillis: 0,
        snapshotEveryMillis: 0,
        serveWaitMillis: 50
      })
    cleanups.push(() => runner.stop())

    await until(() => b.kvGet('queen-feed.billing', 'billing-agg') !== undefined, 3000, 'position in queen-feed.billing')

    // Live state view scoped to 'billing' finds the open window state
    const view = Stream.view(queen, 'billing-agg', { namespace: 'billing', timeoutMillis: 1000 })
    const live = await view.get('totals', 'c1')
    assert.equal(live.found, true)

    // Advance clock to close window & trigger snapshot
    b.nowMs = T0 + 20_000
    b.push({ queue: 'invoices', partition: 'c2', data: { amount: 5 } })
    await until(() => b.messages('invoice-totals').length >= 1, 3000, 'window output')
    await runner.stop()

    // Verify ZERO KV ops touched bare 'queen-feed' or bare 'queen-locks'!
    for (const ops of b.kvCalls) {
      for (const op of ops) {
        assert.notEqual(op.ns, 'queen-feed', `unexpected KV op on bare queen-feed: ${JSON.stringify(op)}`)
        assert.notEqual(op.ns, 'queen-locks', `unexpected KV op on bare queen-locks: ${JSON.stringify(op)}`)
      }
    }
    for (const txn of b.txns) {
      for (const op of txn.kv) {
        assert.notEqual(op.ns, 'queen-feed', `unexpected tx KV op on bare queen-feed: ${JSON.stringify(op)}`)
        assert.notEqual(op.ns, 'queen-locks', `unexpected tx KV op on bare queen-locks: ${JSON.stringify(op)}`)
      }
    }
    assert.equal(b.kvKeys('queen-feed').length, 0, 'zero keys in bare queen-feed')
    assert.ok(b.kvKeys('queen-feed.billing').length >= 2, 'position and #about exist in queen-feed.billing')

    // Verify #about has namespace: 'billing'
    const about = b.kvGet('queen-feed.billing', aboutKey('billing-agg'))?.value
    assert.ok(about, '#about written to queen-feed.billing')
    assert.equal(about.namespace, 'billing')

    // Verify every lock op carried namespace: 'billing'
    assert.ok(b.lockCalls.length >= 2, 'lock acquired and released')
    for (const ops of b.lockCalls) {
      for (const op of ops) {
        assert.equal(op.namespace, 'billing', `lock op missing namespace: ${JSON.stringify(op)}`)
      }
    }

    // Verify every feed read carried namespace: 'billing'
    assert.ok(b.feedReads.length >= 2)
    for (const read of b.feedReads) {
      assert.equal(read.namespace, 'billing', `feed read missing namespace: ${JSON.stringify(read)}`)
    }
  })

  it('isolates sharded streams and Stream.view between two namespaces sharing the same queryId', async () => {
    const b = fakeBroker()
    const queenA = fakeQueen(b, 'a', { ephemeral: true })
    const queenB = fakeQueen(b, 'b', { ephemeral: true })

    b.push({ queue: 'q', partition: 'p1', data: { tag: 'x' } })

    const runA = await Stream.fromFeed(queenA, { queues: ['q'], from: 'earliest' })
      .windowTumbling({ seconds: 60 })
      .aggregate({ count: () => 1 })
      .name('counts')
      .to(queenA.queue('out-a'))
      .run({ queryId: 'shared-id', namespace: 'billing', shards: 2, waitMillis: 20, commitEveryMillis: 0, serveWaitMillis: 50 })
    cleanups.push(() => runA.stop())

    const runB = await Stream.fromFeed(queenB, { queues: ['q'], from: 'earliest' })
      .windowTumbling({ seconds: 60 })
      .aggregate({ count: () => 10 })
      .name('counts')
      .to(queenB.queue('out-b'))
      .run({ queryId: 'shared-id', namespace: 'shop', shards: 2, waitMillis: 20, commitEveryMillis: 0, serveWaitMillis: 50 })
    cleanups.push(() => runB.stop())

    await until(() =>
      b.kvGet('queen-feed.billing', 'shared-id#layout') !== undefined &&
      b.kvGet('queen-feed.shop', 'shared-id#layout') !== undefined,
      3000,
      'layouts in both namespaces'
    )
    assert.equal(b.kvGet('queen-feed', 'shared-id#layout'), undefined, 'bare queen-feed untouched')

    const viewBilling = Stream.view(queenA, 'shared-id', { namespace: 'billing', timeoutMillis: 1500 })
    const viewShop = Stream.view(queenB, 'shared-id', { namespace: 'shop', timeoutMillis: 1500 })

    const stBilling = await viewBilling.status()
    const stShop = await viewShop.status()
    assert.equal(stBilling.length, 2)
    assert.equal(stShop.length, 2)

    const gotBilling = await viewBilling.get('counts', 'p1')
    const gotShop = await viewShop.get('counts', 'p1')
    assert.equal(gotBilling.found, true)
    assert.equal(gotShop.found, true)
    // Verify each namespace saw its own distinct aggregate (1 vs 10)
    assert.equal(gotBilling.value.windows[0].value.count, 1)
    assert.equal(gotShop.value.windows[0].value.count, 10)
  })

  it('routes a namespaced FeedRunner over HTTP straight to its namespace sub-cluster', async () => {
    const hitsByNode = { 1: [], 2: [], 3: [], 4: [] }
    const servers = {}
    const urls = {}
    const broker = fakeBroker()
    broker.push({ queue: 'invoices', partition: 'p1', data: { n: 1 } })

    let routesJson = ''
    for (const id of [1, 2, 3, 4]) {
      const s = createServer((req, res) => {
        let raw = ''
        req.on('data', (c) => { raw += c })
        req.on('end', async () => {
          const p = new URL(req.url, 'http://localhost').pathname
          if (req.method === 'GET' && p === '/api/v1/namespaces') {
            res.writeHead(200, { 'Content-Type': 'application/json' })
            res.end(routesJson)
            return
          }
          hitsByNode[id].push(`${req.method} ${p}`)
          const body = raw ? JSON.parse(raw) : {}
          let out = {}
          if (p === '/api/v1/feed') out = await broker.read(body)
          else if (p === '/api/v1/kv') out = broker.kvCall(body.operations)
          else if (p === '/api/v1/locks') out = broker.locksCall(body.operations)
          else if (p === '/api/v1/transaction') out = broker.transaction(body)
          res.writeHead(200, { 'Content-Type': 'application/json' })
          res.end(JSON.stringify(out))
        })
      })
      await new Promise((resolve) => s.listen(0, '127.0.0.1', resolve))
      servers[id] = s
      urls[id] = `http://127.0.0.1:${s.address().port}`
      cleanups.push(() => new Promise((resolve) => s.close(resolve)))
    }

    const addr = (id) => urls[id].replace(/^http:\/\//, '')
    routesJson = JSON.stringify({
      version: 'v1',
      namespaces: [{ namespace: 'billing', subCluster: 1 }],
      queues: [{ queue: 'invoices', namespace: 'billing' }, { queue: 'out', namespace: 'billing' }],
      groups: { default: 0, tenantGroups: 1 },
      routes: [
        { subCluster: 0, leader: 1, nodes: [{ id: 1, address: addr(1), voter: true }, { id: 2, address: addr(2), voter: true }] },
        { subCluster: 1, leader: 4, nodes: [{ id: 3, address: addr(3), voter: true }, { id: 4, address: addr(4), voter: true }] }
      ]
    })

    // Seed with node 1 (default group), default sticky followers -> billing goes to follower 3!
    const queen = new Queen({
      url: urls[1],
      loadBalancingStrategy: 'namespace',
      namespaceRouting: { refreshMillis: 60000 },
      handleSignals: false
    })
    cleanups.push(() => queen.close())
    // These nodes name no sub-cluster in their answers, so the router is started by hand.
    queen.namespaceRouter.start()
    await until(() => queen.namespaceRouter.route({ namespace: 'billing' })?.url === urls[3], 3000, 'follower 3 reached')

    const runner = await Stream.fromFeed(queen, { queues: ['invoices'], namespace: 'billing', from: 'earliest' })
      .map((m) => ({ n: m.data.n * 2 }))
      .to(queen.queue('out'))
      .run({ queryId: 'http-billing', waitMillis: 20, commitEveryMillis: 0, serveState: false })
    cleanups.push(() => runner.stop())

    await until(() => broker.messages('out').length >= 1, 3000, 'output pushed')
    await runner.stop()

    // Every single feed, lock, kv, and transaction call went to billing's follower (node 3), ZERO to default group nodes 1 & 2 or leader 4!
    assert.equal(hitsByNode[1].length, 0, `node 1 got ${JSON.stringify(hitsByNode[1])}`)
    assert.equal(hitsByNode[2].length, 0, `node 2 got ${JSON.stringify(hitsByNode[2])}`)
    assert.equal(hitsByNode[4].length, 0, `leader 4 got ${JSON.stringify(hitsByNode[4])}`)
    assert.ok(hitsByNode[3].includes('POST /api/v1/feed'))
    assert.ok(hitsByNode[3].includes('POST /api/v1/locks'))
    assert.ok(hitsByNode[3].includes('POST /api/v1/kv'))
    assert.ok(hitsByNode[3].includes('POST /api/v1/transaction'))
  })
})
