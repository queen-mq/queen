// The Dead letter tab's "Why they failed", pinned: the broker's signatures
// matched back to the page's rows for the full text and the table's filter.
// Stage, 2026-10-30: 8,625 rows of one error, shown as 25 copies cut off.

import { test } from 'node:test'
import assert from 'node:assert/strict'

import { midCut } from '../src/composables/dlqWhy.js'

test('midCut keeps the head and the tail of a long id', () => {
  assert.equal(midCut('poll-28cade7a-0726-59e1-bc2a-ae36cf0f8e92', 28), 'poll-28cade7a-…-ae36cf0f8e92')
  assert.equal(midCut('short-id', 28), 'short-id')
  assert.equal(midCut('poll-28cade7a-0726-59e1-bc2a-ae36cf0f8e92', 28).length, 28)
})
