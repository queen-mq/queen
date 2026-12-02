// "In this queue"'s rows that the queue page's header said until the
// one-column frame (src/console/queues/queueFactsRows.js).

import { test } from 'node:test'
import assert from 'node:assert/strict'

import { readerRows, taskRow } from '../src/console/queues/queueFactsRows.js'

test('"In this queue" says its task, or that it has none', () => {
  const to = { query: { tab: 'settings' } }
  assert.deepEqual(taskRow({ task: 'billing' }, to), { label: 'Task', value: 'billing', mono: true, to })
  assert.deepEqual(taskRow({ task: '' }, to), { label: 'Task', value: 'none', mono: false, to })
  assert.equal(taskRow(null, to).value, null)
})

test('"In this queue" says it is a Kafka topic and which feed streams read it, only when so', () => {
  assert.deepEqual(readerRows(null), [])
  assert.deepEqual(readerRows({ kafkaTopic: false, feedReaders: [] }), [])
  const one = readerRows({ kafkaTopic: true, feedReaders: [{ name: 'orders-feed' }] })
  assert.deepEqual(one.map((r) => [r.label, r.value]), [['Kafka topic', 'yes'], ['Feed streams', '1']])
  assert.deepEqual(one[1].to, { path: '/streams', query: { name: 'feed:orders-feed' } })
  const two = readerRows({ feedReaders: [{ name: 'a' }, { name: 'b' }] })
  assert.deepEqual(two.map((r) => [r.label, r.value, r.to, r.title]), [['Feed streams', '2', '/streams', 'Read by a, b']])
})
