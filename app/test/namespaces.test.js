// The namespace the console is narrowed to (src/console/namespaces.js).

import { test } from 'node:test'
import assert from 'node:assert/strict'

import { inNs, nsByQueue, nsOf, nsOptions, spellNs, touchesNs } from '../src/console/namespaces.js'

test('the address spells every namespace, the queues with none, or a name', () => {
  assert.equal(nsOf(''), null)
  assert.equal(nsOf(undefined), null)
  assert.equal(nsOf('-'), '')
  assert.equal(nsOf('smartchat'), 'smartchat')
  for (const ns of [null, '', 'smartchat']) assert.equal(nsOf(spellNs(ns)), ns)
})

test('a row is in the namespace when one of its queues is', () => {
  const by = nsByQueue([{ name: 'a', namespace: 'shop' }, { name: 'b', namespace: '' }, { name: 'c' }])
  assert.equal(inNs(by.get('a'), 'shop'), true)
  assert.equal(inNs(by.get('a'), 'ops'), false)
  assert.equal(inNs(by.get('b'), ''), true)
  assert.equal(inNs(by.get('c'), ''), true)
  assert.equal(inNs(by.get('a'), null), true)
  assert.equal(touchesNs(['b', 'a'], by, 'shop'), true)
  assert.equal(touchesNs(['b'], by, 'shop'), false)
  // A stream that reads every queue is in every namespace.
  assert.equal(touchesNs(null, by, 'shop'), true)
  assert.equal(touchesNs([], by, 'shop'), false)
})

test('the picker lists every namespace, each by name, then the queues with none', () => {
  const opts = nsOptions([{ namespace: 'smartchat' }, { namespace: 'channel' }, { namespace: '' }, { namespace: 'channel' }])
  assert.deepEqual(opts.map((o) => [o.value, o.label]), [['', 'All'], ['channel', 'channel'], ['smartchat', 'smartchat'], ['-', 'None']])
  assert.deepEqual(nsOptions([{ namespace: 'a' }]).map((o) => o.value), ['', 'a'])
})
