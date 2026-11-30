import { test } from 'node:test'
import assert from 'node:assert/strict'

import { namespaceTotal } from '../src/composables/useKvSide.js'

// The KV sub sidebar's pure half: a fixed list of the tenant's namespaces, by
// name, from the listing the page read. No key prefixes: those filter the keys
// on the right.

const opt = (namespace, keys) => ({ namespace, keys, label: namespace })

test('namespaceTotal: the sum of exact counts, or nothing when one is missing', () => {
  assert.equal(namespaceTotal([opt('a', 2), opt('b', 3)]), 5)
  assert.equal(namespaceTotal([]), 0)
  assert.equal(namespaceTotal([opt('a', 2), opt('b', null)]), null)
  assert.equal(namespaceTotal(null), 0)
})
