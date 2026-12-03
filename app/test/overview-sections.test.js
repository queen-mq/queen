// The Overview's Traffic and Delay on the whole screen: a section for each
// namespace, with its total and its queues (src/console/overviewSections.js).

import { test } from 'node:test'
import assert from 'node:assert/strict'

import { overviewSections } from '../src/console/overviewSections.js'

const MIN = 60_000
const T = Date.parse('2026-12-03T08:00:00Z')
const win = { live: false, from: T, to: T + 3 * MIN }
const bucket = (i) => new Date(T + i * MIN).toISOString()
const at = (i) => T + i * MIN + MIN / 2
const row = (q, i, o = {}) => ({ bucket: bucket(i), queueName: q, pushPerSecond: (o.pushMessages || 0) / 60, pushMessages: 0, popMessages: 0, ackSuccess: 0, ackFailed: 0, avgLagMs: null, ...o })
const data = () => ({
  bucketMinutes: 1,
  series: [
    row('a.1', 0, { pushMessages: 180, ackSuccess: 120 }),
    row('a.1', 1, { pushMessages: 60 }),
    row('b.1', 0, { pushMessages: 600, ackSuccess: 600, popMessages: 600, avgLagMs: 2000 }),
    row('b.1', 2, { pushMessages: 60, popMessages: 60, avgLagMs: 30_000 }),
    row('c.1', 1, { ackSuccess: 6, popMessages: 6, avgLagMs: 500 }),
  ],
  // Every minute was recorded: one with no row is a quiet minute, a 0.
  backlog: [0, 1, 2].map((i) => ({ bucket: bucket(i), pending: 0 })),
})
const NS = { 'a.1': 'a', 'a.2': 'a', 'b.1': 'b', 'c.1': 'c', 'd.1': 'd' }
const opts = { queues: ['a.1', 'a.2', 'b.1', 'c.1', 'd.1'], groupOf: (q) => NS[q] ?? '', sig: 'h' }

test('Traffic: a section for each namespace, the busiest first, with the queues that did any of it', () => {
  const { sections, idle } = overviewSections(data(), win, opts)
  assert.deepEqual(sections.map((s) => s.key), ['b', 'a', 'c'])
  assert.deepEqual(idle, ['d'])
  const [b, a] = sections
  // A minute with no row, but recorded, is a 0; the window's mean counts it.
  assert.deepEqual(b.series[0].points, [[at(0), 10], [at(1), 0], [at(2), 1]])
  assert.deepEqual(b.series[1].points, [[at(0), 10], [at(1), 0], [at(2), 0]])
  assert.equal(b.series[1].second, true)
  assert.equal(b.in, 11 / 3)
  assert.equal(b.acked, 10 / 3)
  // a.2 has no row in the window: it is named, not drawn.
  assert.deepEqual(a.charts.map((c) => c.key), ['a.1'])
  assert.deepEqual(a.quiet, ['a.2'])
  assert.equal(a.queues, 2)
  assert.deepEqual(a.charts[0].series[0].points, [[at(0), 3], [at(1), 1], [at(2), 0]])
})

test('Delay: the slowest first, in milliseconds, and what was never read is named', () => {
  const { sections, idle } = overviewSections(data(), win, { ...opts, chart: 'delay', sig: 'h|delay' })
  assert.deepEqual(sections.map((s) => s.key), ['b', 'c'])
  assert.deepEqual(idle, ['a', 'd'])
  const [b, c] = sections
  // The reads' mean: 600 at 2 s and 60 at 30 s.
  assert.equal(b.delay, (600 * 2000 + 60 * 30_000) / 660)
  assert.deepEqual(b.series[0].points, [[at(0), 2000], [at(2), 30_000]])
  assert.equal(c.delay, 500)
  assert.deepEqual(c.charts.map((x) => x.key), ['c.1'])
})

test('a refresh moves no section and no chart; another chart ranks again', () => {
  const first = overviewSections(data(), win, opts)
  const busier = data()
  busier.series.push(row('c.1', 2, { pushMessages: 6000 }))
  const again = overviewSections(busier, win, { ...opts, kept: first.order })
  assert.deepEqual(again.sections.map((s) => s.key), ['b', 'a', 'c'])
  const fresh = overviewSections(busier, win, { ...opts, kept: first.order, sig: 'other' })
  assert.deepEqual(fresh.sections.map((s) => s.key), ['c', 'b', 'a'])
})

test('nothing read yet is no section', () => {
  assert.equal(overviewSections(null, win, opts), null)
  const empty = overviewSections({ bucketMinutes: 1, series: [], backlog: [] }, win, opts)
  assert.deepEqual(empty.sections, [])
  assert.deepEqual(empty.idle, ['a', 'b', 'c', 'd'])
})
