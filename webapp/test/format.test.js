import { test } from 'node:test'
import assert from 'node:assert/strict'

import { formatTimestamp } from '../src/composables/useFormat.js'

const instant = '2026-09-03T14:03:06.000Z'
const options = { timeZone: 'Europe/Rome' }

test('absolute timestamps use one compact browser-local format', () => {
  assert.equal(
    formatTimestamp(instant, 'en-US', options),
    'Sep 3, 2026, 04:03:06 PM',
  )
})

test('timestamp formatting degrades safely for missing and invalid values', () => {
  assert.equal(formatTimestamp(null), '–')
  assert.equal(formatTimestamp('not-a-date'), 'not-a-date')
})
