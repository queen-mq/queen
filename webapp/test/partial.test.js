import { test } from 'node:test'
import assert from 'node:assert/strict'

import { missingNodes } from '../src/composables/usePartial.js'

test('missingNodes: every answer that says, once each, ascending; silence is not completeness', () => {
  assert.deepEqual(missingNodes({ nodesMissing: [] }), [])
  assert.deepEqual(missingNodes({ series: [] }), [], 'an older broker says nothing')
  assert.deepEqual(missingNodes(null, undefined), [])
  assert.deepEqual(missingNodes({ nodesMissing: [3, 2] }, { nodesMissing: [2] }, null), [2, 3])
  assert.deepEqual(missingNodes({ nodesMissing: [10, 9] }), [9, 10], 'numeric, not text, order')
})
