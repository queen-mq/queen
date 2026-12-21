/**
 * Namespaced locks (`queen-locks.<ns>`) wire contract and handle tests.
 */

import { describe, it } from 'node:test'
import assert from 'node:assert/strict'

import { Queen, LOCK_NAMESPACE, lockKVNamespace } from '../../client-v2/index.js'
import { withPlanServer, ok } from './_planServer.js'

const guardIn = (ns, name, slot, token) => ({
  op: 'check',
  ns: lockKVNamespace(ns),
  key: `${name}#${slot}`,
  expect: token,
  required: true
})

async function withQueen(plan, run) {
  await withPlanServer(plan, ok({ results: [] }), async (url, hits) => {
    const queen = new Queen({ url, handleSignals: false })
    try {
      await run(queen, hits)
    } finally {
      await queen.close()
    }
  })
}

describe('Locks — namespace scoping (queen-locks.<ns>)', () => {
  it('exports LOCK_NAMESPACE and lockKVNamespace', () => {
    assert.equal(LOCK_NAMESPACE, 'queen-locks')
    assert.equal(lockKVNamespace(), 'queen-locks')
    assert.equal(lockKVNamespace(''), 'queen-locks')
    assert.equal(lockKVNamespace(null), 'queen-locks')
    assert.equal(lockKVNamespace('billing'), 'queen-locks.billing')
  })

  it('stateless ops send namespace only when non-empty, and getIn scopes get', async () => {
    const plan = [
      ok({ results: [{ index: 0, op: 'acquire', name: 'job', acquired: true, slot: 0, token: 1, owner: 'w1', guard: guardIn('billing', 'job', 0, 1) }] }),
      ok({ results: [{ index: 0, op: 'renew', name: 'job', renewed: true, slot: 0, token: 2, guard: guardIn('billing', 'job', 0, 2) }] }),
      ok({ results: [{ index: 0, op: 'release', name: 'job', released: true, slot: 0 }] }),
      ok({ results: [{ index: 0, op: 'get', name: 'job', held: true, holders: [] }] }),
      ok({ results: [{ index: 0, op: 'get', name: 'job', held: false, holders: [] }] }),
      ok({ results: [{ index: 0, op: 'get', name: 'job', held: false, holders: [] }] }),
      ok({ results: [{ index: 0, op: 'get', name: 'job', held: false, holders: [] }] })
    ]
    await withQueen(plan, async (queen, hits) => {
      await queen.locks.acquire('job', { ttl: '30s', owner: 'w1', namespace: 'billing' })
      await queen.locks.renew('job', { token: 1, ttl: '30s', owner: 'w1', namespace: 'billing' })
      await queen.locks.release('job', { token: 2, namespace: 'billing' })
      await queen.locks.getIn('billing', 'job')
      await queen.locks.get('job', { namespace: 'billing' })
      await queen.locks.getIn('', 'job')
      await queen.locks.batch([{ op: 'get', name: 'job', namespace: '' }])

      assert.deepEqual(hits[0].body, {
        operations: [{ op: 'acquire', name: 'job', ttlSeconds: 30, namespace: 'billing', owner: 'w1' }]
      })
      assert.deepEqual(hits[1].body, {
        operations: [{ op: 'renew', name: 'job', token: 1, ttlSeconds: 30, namespace: 'billing', owner: 'w1' }]
      })
      assert.deepEqual(hits[2].body, {
        operations: [{ op: 'release', name: 'job', token: 2, namespace: 'billing' }]
      })
      assert.deepEqual(hits[3].body, {
        operations: [{ op: 'get', name: 'job', namespace: 'billing' }]
      })
      assert.deepEqual(hits[4].body, {
        operations: [{ op: 'get', name: 'job', namespace: 'billing' }]
      })
      // Empty namespace must NOT appear on the wire
      assert.deepEqual(hits[5].body, {
        operations: [{ op: 'get', name: 'job' }]
      })
      assert.deepEqual(hits[6].body, {
        operations: [{ op: 'get', name: 'job' }]
      })
    })
  })

  it('Lock and Semaphore handles carry namespace on acquire/renew/release and guard transactions in queen-locks.<ns>', async () => {
    const plan = [
      ok({ results: [{ index: 0, op: 'acquire', name: 'invoice-run', acquired: true, slot: 0, token: 10, owner: 'w1', guard: guardIn('billing', 'invoice-run', 0, 10) }] }),
      ok({ success: true, results: [] }),
      ok({ results: [{ index: 0, op: 'renew', name: 'invoice-run', renewed: true, slot: 0, token: 11, guard: guardIn('billing', 'invoice-run', 0, 11) }] }),
      ok({ success: true, results: [] }),
      ok({ results: [{ index: 0, op: 'release', name: 'invoice-run', released: true, slot: 0 }] }),
      // Semaphore in billing
      ok({ results: [{ index: 0, op: 'acquire', name: 'workers', acquired: true, slot: 2, token: 20, owner: 's1', guard: guardIn('billing', 'workers', 2, 20) }] }),
      ok({ results: [{ index: 0, op: 'release', name: 'workers', released: true, slot: 2 }] })
    ]

    await withQueen(plan, async (queen, hits) => {
      const defLock = queen.lock('plain', { ttl: '10s', autoRenew: false })
      assert.equal(defLock.namespace, '')

      const lock = queen.lock('invoice-run', { ttl: '30s', owner: 'w1', autoRenew: false, namespace: 'billing' })
      assert.equal(lock.namespace, 'billing')

      assert.equal(await lock.acquire(), true)
      assert.deepEqual(lock.guard(), guardIn('billing', 'invoice-run', 0, 10))

      await queen.transaction()
        .guard(lock)
        .kv.put('billing', 'state', { ok: true }, { ttl: '1m' })
        .commit()

      assert.equal(await lock.renew(), true)
      assert.deepEqual(lock.guard(), guardIn('billing', 'invoice-run', 0, 11))

      await queen.transaction()
        .guard(lock)
        .queue('invoices').push([{ data: { n: 1 }, transactionId: 'tx-1' }])
        .commit()

      assert.equal(await lock.release(), true)

      const sem = queen.semaphore('workers', 4, { ttl: '30s', owner: 's1', autoRenew: false, namespace: 'billing' })
      assert.equal(sem.namespace, 'billing')
      assert.equal(await sem.acquire(), true)
      assert.deepEqual(sem.guard(), guardIn('billing', 'workers', 2, 20))
      assert.equal(await sem.release(), true)

      assert.equal(hits[0].body.operations[0].namespace, 'billing')
      assert.deepEqual(hits[1].body.kv[0], guardIn('billing', 'invoice-run', 0, 10))
      assert.equal(hits[2].body.operations[0].namespace, 'billing')
      assert.deepEqual(hits[3].body.kv[0], guardIn('billing', 'invoice-run', 0, 11))
      assert.equal(hits[4].body.operations[0].namespace, 'billing')
      assert.equal(hits[5].body.operations[0].namespace, 'billing')
      assert.equal(hits[5].body.operations[0].limit, 4)
      assert.equal(hits[6].body.operations[0].namespace, 'billing')
      assert.equal(hits[6].body.operations[0].slot, 2)
    })
  })
})
