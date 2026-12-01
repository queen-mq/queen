import { test } from 'node:test'
import assert from 'node:assert/strict'

import { missingNodes, partialText, withoutText } from '../src/composables/usePartial.js'

test('missingNodes: every answer that says, once each, ascending; silence is not completeness', () => {
  assert.deepEqual(missingNodes({ nodesMissing: [] }), [])
  assert.deepEqual(missingNodes({ series: [] }), [], 'an older broker says nothing')
  assert.deepEqual(missingNodes(null, undefined), [])
  assert.deepEqual(missingNodes({ nodesMissing: [3, 2] }, { nodesMissing: [2] }, null), [2, 3])
  assert.deepEqual(missingNodes({ nodesMissing: [10, 9] }), [9, 10], 'numeric, not text, order')
})

test('a missing node in words: as a sentence, and beside a title', () => {
  assert.equal(partialText([2]), 'Node 2 did not answer: its traffic is missing.')
  assert.equal(partialText([1, 2, 3]), 'Nodes 1, 2 and 3 did not answer: their traffic is missing.')
  assert.equal(withoutText([2]), 'without node 2')
  assert.equal(withoutText([1, 3]), 'without nodes 1 and 3')
  for (const none of [[], null, undefined]) assert.deepEqual([partialText(none), withoutText(none)], ['', ''])
})
