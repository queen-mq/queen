// An entity's timeline (src/pages/entities/events.js): what an event says is
// what its app wrote, and where it was is read from the events alone.
import { test } from 'node:test'
import assert from 'node:assert/strict'

import { eventRows, othersOf, placesOf, queuesOf, wordsOf } from '../src/pages/entities/events.js'

test('an event says its text, or the best field of its data', () => {
  assert.equal(wordsOf(' Order paid '), 'Order paid')
  assert.equal(wordsOf({ status: 'paid', message: 'Order paid' }), 'Order paid')
  assert.equal(wordsOf({ id: 7, status: 'paid' }), 'paid')
  assert.equal(wordsOf({ error: { message: 'card declined' } }), 'card declined')
  assert.equal(wordsOf({ message: '  ', step: 'ship' }), 'ship')
  for (const none of [null, undefined, '', 3, ['a'], {}, { total: 12 }, { message: 5 }]) assert.equal(wordsOf(none), '')
})

const list = [
  { traceId: 't1', createdAt: '2026-11-30T10:00:00Z', eventType: 'received', queue_name: 'orders', partition_name: 'order-1', transactionId: 'x1', data: { text: 'New order' }, trace_names: ['order-1', 'customer-9'] },
  { trace_id: 't3', created_at: '2026-11-30T10:02:00Z', event_type: 'payment_failed', queueName: 'payments', partitionName: 'order-1', transaction_id: 'x3', consumerGroup: 'billing', names: ['customer-9', 'card-4', 7, ''] },
  { traceId: 't2', createdAt: '2026-11-30T10:01:00Z', queue_name: 'orders', partition_name: 'order-1', data: 'Checked' },
  null,
  'not an event',
]

test('the events, the newest first, whichever names their fields have', () => {
  const rows = eventRows(list, 'order-1')
  assert.deepEqual(rows.map((r) => r.key), ['t3', 't2', 't1'])
  assert.deepEqual(rows.map((r) => r.type), ['payment_failed', 'event', 'received'])
  assert.deepEqual(rows.map((r) => r.says), ['', 'Checked', 'New order'])
  assert.deepEqual(rows.map((r) => r.queue), ['payments', 'orders', 'orders'])
  assert.deepEqual(rows.map((r) => r.txn), ['x3', '', 'x1'])
  assert.deepEqual(rows.map((r) => r.group), ['billing', '', ''])
  assert.equal(rows[2].at, Date.parse('2026-11-30T10:00:00Z'))
})

test('only an event whose type says it failed needs you', () => {
  const needs = (eventType, data) => eventRows([{ eventType, data }])[0].needs
  for (const t of ['payment_failed', 'Error', 'dead-letter', 'TimeoutException']) assert.equal(needs(t), true, t)
  for (const t of ['received', 'shipped', 'retry']) assert.equal(needs(t), false, t)
  assert.equal(needs('received', { error: 'old' }), false, 'its data may only quote one')
})

test('an event with no id or no time is still shown, last', () => {
  const rows = eventRows([{ eventType: 'a' }, { eventType: 'b', createdAt: 'no' }, list[0]])
  assert.deepEqual(rows.map((r) => r.type), ['received', 'a', 'b'])
  assert.equal(new Set(rows.map((r) => r.key)).size, 3)
  assert.equal(rows[1].at, null)
  for (const none of [null, undefined, {}, 'x']) assert.deepEqual(eventRows(none), [])
})

test('where it was, the last place first; its queues and its other names, the most first', () => {
  const rows = eventRows(list, 'order-1')
  assert.deepEqual(placesOf(rows).map((p) => [p.queue, p.partition]), [['payments', 'order-1'], ['orders', 'order-1']])
  assert.deepEqual(queuesOf(rows), [['orders', 2], ['payments', 1]])
  assert.deepEqual(rows[2].others, ['customer-9'], 'not the name that is open')
  assert.deepEqual(othersOf(rows), ['customer-9', 'card-4'])
  assert.deepEqual([placesOf(), queuesOf(), othersOf()], [[], [], []])
  assert.deepEqual(placesOf(eventRows([{ queue_name: 'orders' }])), [], 'a queue alone is no place')
})
