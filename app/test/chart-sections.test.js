// The Workload's charts on the whole screen: a section for each namespace,
// with its total and its queues (src/console/workload/chartSections.js).

import { test } from 'node:test'
import assert from 'node:assert/strict'

import { chartSections } from '../src/console/workload/chartSections.js'

const T = Date.parse('2026-12-03T08:00:00Z')
const buckets = [0, 1, 2].map((i) => new Date(T + i * 60_000).toISOString())
const row = (key, push, pop = [0, 0, 0]) => ({
  key,
  window: { pushMessages: push.reduce((a, b) => a + b, 0), popMessages: pop.reduce((a, b) => a + b, 0) },
  series: { push, pop },
})
const NS = { 'a.1': 'a', 'a.2': 'a', 'b.1': 'b', 'b.2': 'b', 'c.1': 'c', x: '' }
const groupOf = (q) => NS[q] ?? ''
const at = (i) => T + i * 60_000 + 30_000
const rows = () => [
  row('a.1', [60, 120, 0]),
  row('a.2', [0, 0, 0]),
  row('b.1', [600, 0, 60]),
  row('b.2', [0, 6, 0]),
  row('c.1', [0, 0, 0], [60, 0, 0]),
  row('x', [60, 60, 60]),
]
const opts = { groupOf, measure: 'push', buckets, bucketMinutes: 1, seconds: 180, sig: 's1' }

test('a section for each namespace, the busiest first, with its total and the queues that did any of it', () => {
  const { sections, idle } = chartSections(rows(), opts)
  // b pushed 666, then a and the queues without a namespace 180 each: the
  // empty one goes last of the two.
  assert.deepEqual(sections.map((s) => s.key), ['b', 'a', ''])
  // c pushed nothing (it only delivered): named, not drawn.
  assert.deepEqual(idle, ['c'])

  const [b, a, none] = sections
  // A namespace is the sum of its queues, a second.
  assert.deepEqual(b.points, [[at(0), 10], [at(1), 0.1], [at(2), 1]])
  assert.equal(b.now, 666 / 180)
  assert.equal(b.queues, 2)
  assert.deepEqual(b.charts.map((c) => c.key), ['b.1', 'b.2'])
  assert.deepEqual(b.charts[1].points, [[at(0), 0], [at(1), 0.1], [at(2), 0]])
  // A queue that pushed nothing is named under its namespace, not drawn.
  assert.deepEqual(a.charts.map((c) => c.key), ['a.1'])
  assert.deepEqual(a.quiet, ['a.2'])
  assert.equal(a.queues, 2)
  assert.deepEqual(none.points, [[at(0), 1], [at(1), 1], [at(2), 1]])
})

test('another measure draws its own numbers, and ranks again', () => {
  const { sections, idle } = chartSections(rows(), { ...opts, measure: 'pop', sig: 's1|pop' })
  assert.deepEqual(sections.map((s) => s.key), ['c'])
  assert.deepEqual(idle, ['a', 'b', ''])
  assert.deepEqual(sections[0].points, [[at(0), 1], [at(1), 0], [at(2), 0]])
})

test('before the history begins nothing is known; what is no rate is drawn as it is', () => {
  const early = chartSections(rows(), { ...opts, from: T + 60_000 })
  assert.deepEqual(early.sections[0].points, [[at(0), null], [at(1), 0.1], [at(2), 1]])

  const parked = [{ key: 'b.1', window: { parkedAvg: 2.5 }, series: { parked: [2, 3, 2.5] } }]
  const s = chartSections(parked, { ...opts, measure: 'parked' }).sections[0]
  assert.equal(s.now, 2.5)
  assert.deepEqual(s.points, [[at(0), 2], [at(1), 3], [at(2), 2.5]])
})

test('a refresh moves no section and no chart; a new choice ranks them again', () => {
  const first = chartSections(rows(), opts)
  // a.1 and b.2 are now the busiest of all: on screen nothing moves.
  const busier = rows().map((r) => (r.key === 'a.1' ? row('a.1', [6000, 0, 0]) : r.key === 'b.2' ? row('b.2', [0, 900, 0]) : r))
  const again = chartSections(busier, { ...opts, kept: first.order })
  assert.deepEqual(again.sections.map((s) => s.key), ['b', 'a', ''])
  assert.deepEqual(again.sections[0].charts.map((c) => c.key), ['b.1', 'b.2'])
  // A queue that starts pushing joins its namespace at the end.
  const woke = chartSections(busier.map((r) => (r.key === 'a.2' ? row('a.2', [0, 0, 6000]) : r)), { ...opts, kept: again.order })
  assert.deepEqual(woke.sections[1].charts.map((c) => c.key), ['a.1', 'a.2'])
  assert.deepEqual(woke.sections[1].quiet, [])
  // Another window or measure (its `sig`) ranks again.
  const fresh = chartSections(busier, { ...opts, kept: first.order, sig: 's2' })
  assert.deepEqual(fresh.sections.map((s) => s.key), ['a', 'b', ''])
  assert.deepEqual(fresh.sections[1].charts.map((c) => c.key), ['b.2', 'b.1'])
})

test('nothing read, nothing drawn', () => {
  assert.deepEqual(chartSections([], opts).sections, [])
  assert.deepEqual(chartSections(null, opts).idle, [])
})
