import { test } from 'node:test'
import assert from 'node:assert/strict'

import { isQueueGone, partitionRows } from '../src/composables/useEphemeralSide.js'

// The Ephemeral sub sidebar's pure half: every queue by name with its depth,
// a list a 2 s poll cannot reorder.

test('partitionRows: the depth route\'s partitions by name, unreported figures kept null', () => {
  // As GET /api/v1/ephemeral/queues/:queue/depth answers it.
  const payload = {
    queue: 'inbox-demo', tier: 'implicit', pending: 4, bytes: 28,
    partitions: [{ partition: 'b', pending: 1, bytes: 7 }, { partition: 'Default', pending: 3, bytes: 21 }, { partition: 'c' }, null],
    groups: [],
  }
  assert.deepEqual(partitionRows(payload), [
    { name: 'b', depth: 1, bytes: 7 },
    { name: 'c', depth: null, bytes: null },
    { name: 'Default', depth: 3, bytes: 21 },
  ])
  assert.equal(partitionRows({ partitions: 2 }), null, 'a count is not a list')
  assert.equal(partitionRows(null), null)
})

test('isQueueGone: a missing queue is gone, a missing route is not', () => {
  assert.equal(isQueueGone({ status: 404, code: 'ephemeral_queue_not_found' }), true)
  assert.equal(isQueueGone({ status: 404, code: null }), false, 'no route: the class itself is absent')
  assert.equal(isQueueGone({ status: 503, code: 'ephemeral_queue_not_found' }), false)
  assert.equal(isQueueGone(null), false)
})
