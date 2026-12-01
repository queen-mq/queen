// A stream's state in words, and the hour of all of them
// (src/pages/streams/streamWords.js).
import { test } from 'node:test'
import assert from 'node:assert/strict'

import { behindOf, streamsAnswer, streamsHour, streamState } from '../src/pages/streams/streamWords.js'

const ofQueue = (o = {}) => ({ kind: 'queue', name: 'totals', group: 'streams.totals', lag: 0, source: 'orders', sink: 'totals.out', ...o })
const feed = (o = {}) => ({ kind: 'feed', name: 'audit', status: 'running', behindMs: 0, ...o })

test('a stream that runs and keeps up says nothing', () => {
  assert.equal(streamState(ofQueue()), null)
  assert.equal(streamState(feed()), null)
  assert.equal(streamState(ofQueue({ lag: 900 })), null, 'behind, but within its line')
})

test('a stream that needs you says why in a word or two', () => {
  assert.deepEqual(streamState(ofQueue({ needs: 'red', lag: 900 })), { word: 'Behind', needs: true })
  assert.deepEqual(streamState(ofQueue({ overdue: 2 })), { word: 'Not closing', needs: true })
  assert.deepEqual(streamState(ofQueue({ overdue: 2, needs: 'red', lag: 900 })), { word: 'Not closing', needs: true })
  assert.deepEqual(streamState(feed({ status: 'failed', needs: 'red' })), { word: 'Stopped', needs: true })
  assert.deepEqual(streamState(feed({ status: 'stopped' })), { word: 'Stopped', needs: false }, 'stopped on purpose')
  assert.deepEqual(streamState(feed({ status: 'starting' })), { word: 'Starting', needs: false })
})

test('how far behind is known only while it runs', () => {
  assert.equal(behindOf(ofQueue({ lag: 12 })), 12)
  assert.equal(behindOf(ofQueue({ lag: null })), 0)
  assert.equal(behindOf(ofQueue({ group: null })), null)
  assert.equal(behindOf(feed({ behindMs: 1500 })), 1.5)
  assert.equal(behindOf(feed({ behindMs: null })), null)
  assert.equal(behindOf(feed({ status: 'gone', behindMs: 1500 })), null)
})

test('the header says how many need you, or that they keep up', () => {
  assert.equal(streamsAnswer([]), null)
  assert.deepEqual(streamsAnswer([ofQueue()]), { text: 'It keeps up' })
  assert.deepEqual(streamsAnswer([ofQueue(), feed()]), { text: 'All of them keep up' })
  // When some could not be read it does not speak for them.
  assert.deepEqual(streamsAnswer([ofQueue()], true), { text: 'What was read keeps up' })
  assert.deepEqual(streamsAnswer([ofQueue({ needs: 'red', lag: 900 })], true), { text: '1 is behind', needs: true })
  const behind = ofQueue({ needs: 'red', lag: 900 })
  assert.deepEqual(streamsAnswer([behind, feed()]), { text: '1 is behind', needs: true })
  assert.deepEqual(streamsAnswer([behind, behind]), { text: '2 are behind', needs: true })
  assert.deepEqual(streamsAnswer([feed({ status: 'gone', needs: 'red' }), ofQueue()]), { text: 'One has no runner', needs: true })
  assert.deepEqual(streamsAnswer([ofQueue({ overdue: 1, needs: 'red' })]), { text: 'One has windows that never closed', needs: true })
  assert.deepEqual(streamsAnswer([behind, feed({ status: 'failed', needs: 'red' })]), { text: '2 need you', needs: true })
})

// ---- the hour ----
const MIN = 60_000
const START = Date.parse('2026-11-30T10:00:00Z')
const buckets = Array.from({ length: 6 }, (_, i) => new Date(START + i * MIN).toISOString())
const hour = (rows, series) => streamsHour(rows, new Map(Object.entries(series)), buckets)

test('what arrives in the queues they read, and in those they write to, a second', () => {
  const { in: came, out } = hour([ofQueue()], {
    orders: { push: [60, 120, 180, 240, 300, 7] },
    'totals.out': { push: [6, 6, 6, 6, 6, 1] },
    other: { push: [999, 999, 999, 999, 999, 999] },
  })
  assert.deepEqual(came.map((p) => p[1]), [1, 2, 3, 4, 5], 'the last minute is still filling')
  assert.deepEqual(out.map((p) => p[1]), [0.1, 0.1, 0.1, 0.1, 0.1])
  assert.equal(came[0][0], START + MIN / 2, 'in the middle of its minute')
})

test('an empty minute is a 0 once any queue has a minute; before it nothing is known', () => {
  const { in: came } = hour([ofQueue()], {
    orders: { push: [null, null, 60, null, 60, null] },
    other: { push: [null, 5, 5, 5, 5, 5] },
  })
  assert.deepEqual(came.map((p) => p[1]), [null, 0, 1, 0, 1])
  // Reads without a push count too: the minute was recorded.
  const popped = hour([ofQueue()], { orders: { push: [null, null, 60, 60, 60, null], pop: [null, 3, null, null, null, null] } })
  assert.deepEqual(popped.in.map((p) => p[1]), [null, 0, 1, 1, 1])
})

test('with nothing to go by there is no line', () => {
  assert.deepEqual(streamsHour([ofQueue()], null, buckets), { in: [], out: [] })
  assert.deepEqual(hour([ofQueue()], { other: { push: [1, 1, 1, 1, 1, 1] } }), { in: [], out: [] })
  assert.deepEqual(hour([ofQueue()], { orders: { push: [null, null, null, null, null, null] } }), { in: [], out: [] })
  assert.deepEqual(streamsHour([ofQueue()], new Map([['orders', { push: [1] }]]), []), { in: [], out: [] })
})

test('a feed stream reads the queues its description names, patterns too; none named is every queue', () => {
  const series = { 'shop.orders': { push: [60, 60] }, 'shop.payments': { push: [120, 60] }, mail: { push: [600, 60] } }
  const two = buckets.slice(0, 2)
  const read = (queues) => streamsHour([feed({ reads: { queues } })], new Map(Object.entries(series)), two).in.map((p) => p[1])
  assert.deepEqual(read(['shop.*']), [3])
  assert.deepEqual(read(['mail']), [10])
  assert.deepEqual(read(null), [13])
  assert.deepEqual(read(['nothing.*']), [])
  // Not described: what it reads is not known.
  assert.deepEqual(streamsHour([feed()], new Map(Object.entries(series)), two).in, [])
})
