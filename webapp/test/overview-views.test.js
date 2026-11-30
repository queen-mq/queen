// The Overview page's three views (Overview, Queues, Server), its fixed sub
// sidebar and the numbers each view draws: composables/overviewViews.js.

import { test } from 'node:test'
import assert from 'node:assert/strict'

import { rollupQueueOps } from '../src/composables/overviewViews.js'

const q = (name, namespace, messages = {}, extra = {}) => ({ name, namespace, partitions: 4, messages: { pending: 0, ...messages }, ...extra })
const g = (queueName, maxTimeLag, extra = {}) => ({ name: `${queueName}-reader`, queueName, state: 'Stable', maxTimeLag, partitionsWithLag: 0, ...extra })

// ---------------------------------------------------------------------------
// Queues
// ---------------------------------------------------------------------------

const ops = [
  { bucket: '2026-10-30T10:01:00Z', queueName: 'orders', pushPerSecond: 2, popPerSecond: 1, ackPerSecond: 1, pushMessages: 120, popMessages: 60, ackSuccess: 58, ackFailed: 2, avgLagMs: 100, maxLagMs: 400, parkedCount: 1 },
  { bucket: '2026-10-30T10:00:00Z', queueName: 'orders', pushPerSecond: 1, popPerSecond: 1, pushMessages: 60, popMessages: 60, avgLagMs: 50, maxLagMs: 90 },
  // No pops: its lag is no measurement and must not pull the bucket's down.
  { bucket: '2026-10-30T10:01:00Z', queueName: 'refunds', pushPerSecond: 0.5, pushMessages: 30, popMessages: 0, avgLagMs: 0, maxLagMs: null },
  { bucket: '2026-10-30T10:01:00Z', queueName: 'mail', pushPerSecond: 4, popPerSecond: 3, pushMessages: 240, popMessages: 180, avgLagMs: 400, maxLagMs: 900, fetchMessages: 6, fetchPerSecond: 0.1 },
  // A deleted queue: in the tenant's traffic, in no namespace.
  { bucket: '2026-10-30T10:00:00Z', queueName: 'gone', pushPerSecond: 9, pushMessages: 540 },
]

test('rollupQueueOps: every row for the tenant, oldest bucket first', () => {
  const rows = rollupQueueOps(ops)
  assert.deepEqual(rows.map((r) => r.bucket), ['2026-10-30T10:00:00Z', '2026-10-30T10:01:00Z'])
  assert.equal(rows[0].pushPerSecond, 10)
  assert.equal(rows[1].pushPerSecond, 6.5)
  assert.equal(rows[1].fetchMessages, 6)
  assert.equal(rows[1].parkedTotal, 1)
  // (100·60 + 400·180) / 240: refunds popped nothing and is left out.
  assert.equal(rows[1].avgLagMs, 325)
  assert.equal(rows[1].maxLagMs, 900)
  assert.equal(rows[0].avgLagMs, 50)
})

test('rollupQueueOps: a namespace is the rows of its queues only', () => {
  const rows = rollupQueueOps(ops, new Set(['orders', 'refunds']))
  assert.equal(rows.length, 2)
  assert.equal(rows[0].pushPerSecond, 1, 'the deleted queue is in no namespace')
  assert.equal(rows[1].pushPerSecond, 2.5)
  assert.equal(rows[1].ackFailed, 2)
  assert.equal(rows[1].avgLagMs, 100)
  assert.deepEqual(rollupQueueOps(ops, new Set()), [])
  assert.deepEqual(rollupQueueOps(null), [])
})

// ---------------------------------------------------------------------------
// Server
// ---------------------------------------------------------------------------

