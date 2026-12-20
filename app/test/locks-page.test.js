import { test } from 'node:test'
import assert from 'node:assert/strict'

import {
  LOCKS_NAMESPACE, isLocksNamespace, lockAppNamespace, locksListBody, permitOf, permitsOf, splitPermitKey,
} from '../src/composables/useLocks.js'

// The Locks page's pure half. A permit is a KV row (server/src/locks.rs), so
// everything here is how a row of the console's KV listing reads as one, and
// what the page may say about it.

// A row as `POST /api/v1/resources/kv/list` answers it, six fractional digits
// trimmed of their zeros as the broker prints them.
const row = (over = {}) => ({
  key: 'daily-report#0',
  value: { owner: 'cron-7' },
  version: 210,
  expiresAt: '2026-10-08T09:37:22.87144+00:00',
  updatedAt: '2026-10-08T09:35:22.87144+00:00',
  expired: false,
  ...over,
})

// ---------------------------------------------------------------------------
// The request body
// ---------------------------------------------------------------------------

test('the page asks for the lock namespace, live permits only', () => {
  assert.equal(LOCKS_NAMESPACE, 'queen-locks')
  assert.deepEqual(locksListBody({ limit: 100 }), {
    namespace: 'queen-locks', includeExpired: false, limit: 100,
  })
  // The opposite of the KV page, on purpose: a permit past its expiry is held
  // by nobody, and "who holds this now" is the only question here.
  for (const body of [locksListBody(), locksListBody({ prefix: 'sync:', after: 'sync:a#0', limit: 50 })]) {
    assert.equal(body.includeExpired, false)
  }
})

test('a prefix and a cursor travel only when they exist', () => {
  const first = locksListBody({ prefix: '', after: null })
  assert.equal('prefix' in first, false)
  assert.equal('after' in first, false)
  const next = locksListBody({ prefix: 'sync:', after: 'sync:crm#0' })
  assert.equal(next.prefix, 'sync:')
  assert.equal(next.after, 'sync:crm#0')
})

// ---------------------------------------------------------------------------
// A key is a name and a slot
// ---------------------------------------------------------------------------

test('the slot is what follows the last #', () => {
  assert.deepEqual(splitPermitKey('daily-report#0'), { name: 'daily-report', slot: 0 })
  assert.deepEqual(splitPermitKey('gpu#1023'), { name: 'gpu', slot: 1023 })
  assert.deepEqual(splitPermitKey('order/9137:sync#12'), { name: 'order/9137:sync', slot: 12 })
})

test('a key the broker would not have written is not a permit', () => {
  // The broker writes the plain decimal and nothing looser, and a name is
  // never empty: these are somebody's hand-written rows.
  for (const key of ['daily-report', 'gpu#', 'gpu#x', 'gpu#07', 'gpu#+7', 'gpu#-1', '#0', 'gpu#1 ', '', null, 7]) {
    assert.equal(splitPermitKey(key), null, String(key))
  }
})

// ---------------------------------------------------------------------------
// A row is a permit
// ---------------------------------------------------------------------------

test('a permit never renewed was taken when it was written', () => {
  const p = permitOf(row())
  assert.equal(p.name, 'daily-report')
  assert.equal(p.slot, 0)
  assert.equal(p.owner, 'cron-7')
  assert.equal(p.token, 210)
  assert.equal(p.since, '2026-10-08T09:35:22.87144+00:00')
  assert.equal(p.renewedAt, p.since)
  assert.equal(p.foreign, false)
})

test('a renewed permit keeps the acquire in its value', () => {
  // The first renewal copies the acquire's time into the value; every later
  // one carries it. `updatedAt` then says only when the holder last renewed.
  const p = permitOf(row({ value: { owner: 'cron-7', since: '2026-10-08T03:21:07.5+00:00' } }))
  assert.equal(p.since, '2026-10-08T03:21:07.5+00:00')
  assert.equal(p.renewedAt, '2026-10-08T09:35:22.87144+00:00')
})

test('a permit without an owner is held all the same', () => {
  const p = permitOf(row({ value: { owner: null } }))
  assert.equal(p.owner, null)
  assert.equal(p.foreign, false)
})

test('a row somebody wrote by hand is listed as a row, not as a lock', () => {
  // It occupies its key, so hiding it would hide the reason an acquire fails.
  const noSlot = permitOf(row({ key: 'scratch' }))
  assert.equal(noSlot.foreign, true)
  assert.equal(noSlot.name, 'scratch')
  assert.equal(noSlot.slot, null)
  const noOwner = permitOf(row({ value: 'written by hand' }))
  assert.equal(noOwner.foreign, true)
  assert.equal(noOwner.owner, null)
})

test('a page tells a semaphore by what it can see of it', () => {
  const page = permitsOf([
    row({ key: 'daily-report#0' }),
    row({ key: 'gpu#0', value: { owner: 'a' } }),
    row({ key: 'gpu#2', value: { owner: 'b' } }),
    row({ key: 'pool#3', value: { owner: 'c' } }),
  ])
  assert.deepEqual(page.map((p) => [p.name, p.slot, p.shared]), [
    ['daily-report', 0, false],
    ['gpu', 0, true],
    ['gpu', 2, true],
    ['pool', 3, true],
  ])
  assert.deepEqual(permitsOf(null), [])
  assert.deepEqual(permitsOf([null, {}, { key: 7 }]), [])
})

test('namespaced locks namespaces (`queen-locks.<ns>`) are recognized and tagged', () => {
  assert.equal(isLocksNamespace('queen-locks'), true)
  assert.equal(isLocksNamespace('queen-locks.billing'), true)
  assert.equal(isLocksNamespace('queen-locks.'), false)
  assert.equal(isLocksNamespace('billing'), false)
  assert.equal(lockAppNamespace('queen-locks'), '')
  assert.equal(lockAppNamespace('queen-locks.billing'), 'billing')
  assert.deepEqual(locksListBody({ namespace: 'queen-locks.billing', limit: 50 }), {
    namespace: 'queen-locks.billing', includeExpired: false, limit: 50,
  })
  const [p] = permitsOf([row({ key: 'invoice#0', value: { owner: 'w1' } })], 'queen-locks.billing')
  assert.equal(p.namespace, 'billing')
  assert.equal(p.kvNamespace, 'queen-locks.billing')
  assert.equal(p.name, 'invoice')
})
