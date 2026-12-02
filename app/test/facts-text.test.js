// A page's facts as one line for a card's header (src/console/words.js).

import { test } from 'node:test'
import assert from 'node:assert/strict'

import { factsText } from '../src/console/words.js'

test('a page says its facts in the header of the card that lists the things', () => {
  assert.equal(factsText([{ value: '2', label: 'sources' }, { value: '1', label: 'sink' }]), '2 sources, 1 sink')
  // What is still being read is left out, and nothing known says nothing.
  assert.equal(factsText([{ value: null, label: 'events' }, { value: '3', label: 'queues' }]), '3 queues')
  assert.equal(factsText([{ value: null, label: 'waiting' }]), '')
  assert.equal(factsText([]), '')
  assert.equal(factsText(undefined), '')
  // A label that reads first.
  assert.equal(factsText([{ value: 'billing', label: 'task', after: true }]), 'task billing')
})
