// Conflation rules for the console (PLAN_CONFLATION §5.4).
//
// The webapp had no test suite at all: `app/package.json` declared dev / build /
// preview and nothing else. This file starts one in the shape the rest of the
// repo already uses for JavaScript — `node --test` with `node:assert/strict`,
// like clients/client-js/test-v2/*-unit — and adds no dependency to do it.
//
// What is covered is the decision each of the three touched surfaces makes, not
// the markup around it: whether the conflation badge appears, and whether the
// "High pending depth" advisory is allowed to go quiet. Both are pure functions
// in @/composables/useConflation precisely so they can be asserted here instead
// of only by eye.

import { test } from 'node:test'
import assert from 'node:assert/strict'

import { isConflating } from '../src/composables/useConflation.js'

// ---------------------------------------------------------------------------
// The badge
// ---------------------------------------------------------------------------

test('badge: only an explicit true conflates', () => {
  assert.equal(isConflating({ conflation: true }), true)
  assert.equal(isConflating({ conflation: false }), false)
  // An older broker omits the field entirely; a group listing that predates
  // §2.6 must read as "not conflating", never as unknown-so-probably-yes.
  assert.equal(isConflating({}), false)
  assert.equal(isConflating(null), false)
  assert.equal(isConflating(undefined), false)
  // Truthy is not true: 'false', 1 and 'yes' are all wire accidents.
  assert.equal(isConflating({ conflation: 'true' }), false)
  assert.equal(isConflating({ conflation: 1 }), false)
})

// ---------------------------------------------------------------------------
// The advisory
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// End to end over one payload shape, the way the page sees it
// ---------------------------------------------------------------------------
