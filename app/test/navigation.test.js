import { test } from 'node:test'
import assert from 'node:assert/strict'
import { queueMatches, readRouteValue } from '../src/composables/navigation.js'

test('query decoding distinguishes the default namespace and rejects malformed pages', () => {
  assert.equal(readRouteValue('', null), '')
  assert.equal(readRouteValue(undefined, null), null)
  for (const raw of ['-2', '1.5', 'NaN', 'Infinity', ['2']]) assert.equal(readRouteValue(raw, 1), 1)
  assert.equal(readRouteValue('2', 1), 2)
})

test('the queue list and the Queues table match a term the same way', () => {
  const q = { name: 'orders', namespace: 'shop', task: 'billing' }
  for (const term of ['', '  ', 'ORD', 'sho', 'bill']) assert.equal(queueMatches(q, term), true)
  assert.equal(queueMatches(q, 'zzz'), false)
  assert.equal(queueMatches({ name: 'x' }, 'shop'), false)
})
