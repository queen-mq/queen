// The three charts of the Overview and of a queue (src/console/trafficCharts.js):
// what a quiet minute, a minute that is still filling and a gap in the reads
// look like, and that each figure is the number its line ends on.
import { test } from 'node:test'
import assert from 'node:assert/strict'

import { trafficCharts, waitingFigure } from '../src/console/trafficCharts.js'
import { trimIncompleteBuckets } from '../src/composables/buckets.js'

const MIN = 60_000
// The charts ask for the time themselves, so the answers are built around now.
const NOW = Math.floor(Date.now() / MIN) * MIN + 20_000
const minute = (ago) => new Date(Math.floor(NOW / MIN) * MIN - ago * MIN).toISOString()
const live = { live: true, from: NOW - 60 * MIN, to: NOW }
const row = (ago, o = {}) => ({
  bucket: minute(ago), queueName: 'orders', pushPerSecond: 0, ackSuccess: 0, ackFailed: 0, pushMessages: 0, popMessages: 0, avgLagMs: 0, ...o,
})
const at = (points, ago) => points.find((p) => p[0] === Date.parse(minute(ago)) + MIN / 2)

test('a node that did not answer is said: its traffic is in none of the numbers', () => {
  const of = (nodesMissing) => trafficCharts({ bucketMinutes: 1, series: [], backlog: [], nodesMissing }, live).missing
  assert.deepEqual(of([3, 1]), [1, 3])
  assert.deepEqual(of([]), [], 'every node answered')
  assert.deepEqual(of(undefined), [], 'an older broker does not say')
  assert.deepEqual(trafficCharts(null, live).missing, [], 'nothing read yet')
})

test('nothing read yet is not zero traffic', () => {
  const c = trafficCharts(null, live, { pendingNow: 5 })
  assert.deepEqual([c.pushed, c.acked, c.failed, c.waiting, c.delay], [[], [], null, [], []])
  assert.deepEqual([c.pushedNow, c.ackedNow, c.failedNow, c.waitingMost, c.delayNow, c.quiet], [null, null, null, null, null, false])
})

test('an answer with no row is a quiet hour', () => {
  const c = trafficCharts({ series: [], backlog: [], bucketMinutes: 1 }, live, { pendingNow: 0 })
  assert.equal(c.quiet, true)
  assert.deepEqual([c.pushedNow, c.ackedNow, c.delayNow], [0, 0, null])
})

test('a quiet minute that was recorded is a 0; one nobody recorded stays out', () => {
  const c = trafficCharts({
    bucketMinutes: 1,
    series: [row(20, { pushPerSecond: 3, pushMessages: 180 }), row(10, { pushPerSecond: 6, pushMessages: 360 })],
    // What waited was counted from 20 to 8 minutes ago, but not 15 minutes ago.
    backlog: Array.from({ length: 13 }, (_, i) => 20 - i).filter((ago) => ago !== 15).map((ago) => ({ bucket: minute(ago), pending: 0 })),
  }, live)
  assert.deepEqual(at(c.pushed, 20).slice(1), [3])
  assert.deepEqual(at(c.pushed, 10).slice(1), [6])
  for (const ago of [19, 16, 14, 11, 9, 8]) assert.equal(at(c.pushed, ago)?.[1], 0, `${ago} minutes ago`)
  assert.equal(at(c.pushed, 15), undefined, 'neither a row nor a count: not recorded')
  assert.equal(at(c.pushed, 25), undefined)
  assert.equal(at(c.acked, 14)[1], 0)
  const times = c.pushed.map((p) => p[0])
  assert.deepEqual(times, [...times].sort((a, b) => a - b), 'in order')
  assert.equal(new Set(times).size, times.length, 'a minute is there once')
})

test('a minute nobody recorded is no 0, even with a new partition in it', () => {
  const busy = (ago) => row(ago, { pushPerSecond: 3, pushMessages: 180 })
  const backlog = [8, 7, 5, 4].map((ago) => ({ bucket: minute(ago), pending: 2 }))
  const c = trafficCharts({ bucketMinutes: 1, series: [busy(8), busy(7), row(6, { partitionsCreated: 12 }), busy(5), busy(4)], backlog }, live)
  assert.equal(at(c.pushed, 6), undefined, 'no count of what waits: not recorded')
  assert.equal(at(c.acked, 6), undefined)
  assert.deepEqual(c.pushed.map((p) => p[1]), [3, 3, 3, 3])
  // Counted, it was quiet. With something done in it, it was recorded. And a
  // broker that never counts what waits cannot say either way.
  assert.equal(at(trafficCharts({ bucketMinutes: 1, series: [busy(8), row(6, { partitionsCreated: 12 })], backlog: [...backlog, { bucket: minute(6), pending: 2 }] }, live).pushed, 6)[1], 0)
  assert.equal(at(trafficCharts({ bucketMinutes: 1, series: [busy(8), row(6, { popEmpty: 1 })], backlog }, live).pushed, 6)[1], 0)
  assert.equal(at(trafficCharts({ bucketMinutes: 1, series: [busy(8), row(6, { partitionsCreated: 12 })], backlog: [] }, live).pushed, 6)[1], 0)
})

test('the figures come from the rows alone: the minutes filled in change none', () => {
  const series = [row(4, { pushPerSecond: 10, ackSuccess: 600, pushMessages: 600 }), row(2, { pushPerSecond: 5, ackSuccess: 300, pushMessages: 300 })]
  const bare = trafficCharts({ bucketMinutes: 1, series, backlog: [] }, live)
  const filled = trafficCharts({ bucketMinutes: 1, series, backlog: [5, 4, 3, 2, 1].map((ago) => ({ bucket: minute(ago), pending: 1 })) }, live)
  assert.equal(filled.pushed.length, 5)
  assert.equal(bare.pushed.length, 2)
  for (const k of ['pushedNow', 'ackedNow', 'failedNow', 'delayNow', 'quiet']) assert.equal(filled[k], bare[k], k)
})

test('the minute still filling, and one cut by the window, are left out: no false drop at the edges', () => {
  const series = [row(0, { pushPerSecond: 0.1 }), row(1, { pushPerSecond: 8 }), row(60, { pushPerSecond: 8 }), row(61, { pushPerSecond: 8 })]
  const backlog = [0, 1].map((ago) => ({ bucket: minute(ago), pending: 4 }))
  const c = trafficCharts({ bucketMinutes: 1, series, backlog }, live)
  assert.deepEqual(c.pushed.map((p) => p[1]), [8])
  // Nor is it filled in as a 0 from its count.
  const quiet = trafficCharts({ bucketMinutes: 1, series: [row(2, { pushPerSecond: 8 })], backlog: [{ bucket: minute(1), pending: 0 }, { bucket: minute(0), pending: 0 }] }, live)
  assert.equal(at(quiet.pushed, 0), undefined)
  assert.equal(at(quiet.pushed, 1)[1], 0)
})

test('failed acks have a line only when some failed', () => {
  const ok = trafficCharts({ bucketMinutes: 1, series: [row(3, { ackSuccess: 60 })], backlog: [] }, live)
  assert.equal(ok.failed, null)
  const bad = trafficCharts({
    bucketMinutes: 1, series: [row(5, { ackFailed: 120 }), row(3, { ackSuccess: 60 })], backlog: [{ bucket: minute(4), pending: 0 }],
  }, live)
  assert.deepEqual(bad.failed.map((p) => p[1]), [2, 0, 0])
  assert.ok(bad.failedNow > 0)
})

test('live, the Waiting line ends on the number the page says; a past one on its own', () => {
  const data = { bucketMinutes: 1, series: [], backlog: [{ bucket: minute(3), pending: 40 }, { bucket: minute(2), pending: null }, { bucket: minute(1), pending: '7' }] }
  const c = trafficCharts(data, live, { pendingNow: 11 })
  assert.deepEqual(c.waiting.map((p) => p[1]), [40, 7, 11])
  assert.equal(c.waiting[2][0], live.to)
  assert.equal(c.waitingMost, 40)
  assert.deepEqual(trafficCharts(data, { ...live, live: false }, { pendingNow: 11 }).waiting.map((p) => p[1]), [40, 7])
})

test('the delay line ends where nothing was read, and starts again at the next read', () => {
  const read = (ago, ms) => row(ago, { popMessages: 10, avgLagMs: ms })
  const c = trafficCharts({ bucketMinutes: 1, series: [read(40, 500), read(39, 500), read(34, 500), read(20, 500), row(10, { pushPerSecond: 1 })], backlog: [] }, live)
  const gaps = c.delay.map((p) => p[1] === null)
  // Five empty minutes do not break it; more do, once.
  assert.deepEqual(gaps, [false, false, false, true, false])
  assert.equal(c.delayUnit.name, 'ms')
  for (let i = 1; i < c.delay.length; i++) assert.ok(c.delay[i][0] > c.delay[i - 1][0], 'in order')
})

test('the delay is the mean of the messages read, in the unit its highest reads best in', () => {
  const c = trafficCharts({
    bucketMinutes: 1,
    series: [row(3, { popMessages: 30, avgLagMs: 1000 }), { ...row(3, { popMessages: 10, avgLagMs: 5000 }), queueName: 'payments' }, row(30, { popMessages: 1, avgLagMs: 90_000 })],
    backlog: [],
  }, live)
  assert.equal(c.delayNow, 2000, 'weighted by what each read, over the last minutes')
  assert.equal(c.delayUnit.name, 's')
  assert.deepEqual(c.delay.filter((p) => p[1] !== null).map((p) => p[1]), [90, 2])
})

test('a bucket is complete when its time is over, whatever its size', () => {
  const rows = [{ bucket: minute(12) }, { bucket: minute(5) }, { bucket: minute(5) }]
  assert.equal(trimIncompleteBuckets(rows, { bucketMinutes: 5 }).length, 3)
  assert.equal(trimIncompleteBuckets(rows, { bucketMinutes: 10 }).length, 1, 'every row of it goes')
  assert.deepEqual(trimIncompleteBuckets([], {}), [])
  assert.deepEqual(trimIncompleteBuckets(null), [])
  assert.equal(trimIncompleteBuckets([{ timestamp: minute(0) }], { bucketKey: 'timestamp' }).length, 0)
})

// 12-03, her pick: the slowest read of each minute, over the average
test('the slowest read: the oldest message read in each minute, over every queue, in the unit it reads best in', () => {
  const c = trafficCharts({
    bucketMinutes: 1,
    series: [
      row(3, { popMessages: 30, avgLagMs: 1000, maxLagMs: 4000 }),
      { ...row(3, { popMessages: 10, avgLagMs: 5000, maxLagMs: 180_000 }), queueName: 'payments' },
      row(2, { popMessages: 5, avgLagMs: 800, maxLagMs: 2000 }),
      row(30, { popMessages: 1, avgLagMs: 90_000, maxLagMs: 600_000 }),
    ],
    backlog: [],
  }, live)
  // one unit for both lines: the slowest read's, minutes here
  assert.equal(c.delayUnit.ms, 60_000)
  // the worst queue of each minute; the line ends where nothing was read for long
  assert.deepEqual(c.slowest.map((p) => p[1]), [10, null, 3, 2000 / 60_000])
  assert.deepEqual(c.delay.filter((p) => p[1] !== null).map((p) => p[1]), [1.5, 2000 / 60_000, 800 / 60_000])
  // the figure is the slowest of the last minutes, live; of the whole window, past
  assert.equal(c.slowestNow, 180_000)
  assert.equal(trafficCharts({ bucketMinutes: 1, series: [row(30, { popMessages: 1, avgLagMs: 1, maxLagMs: 600_000 }), row(3, { popMessages: 1, avgLagMs: 1, maxLagMs: 9 })], backlog: [] }, { ...live, live: false }).slowestNow, 600_000)
})

test('a read that did not say how long the oldest waited: no slowest line, no figure', () => {
  const c = trafficCharts({ bucketMinutes: 1, series: [row(3, { popMessages: 4, avgLagMs: 1500 })], backlog: [] }, live)
  assert.deepEqual([c.slowest, c.slowestNow], [[], null])
  assert.equal(c.delayUnit.name, 's')
})

// 12-07, her sketch: the Overview has no Waiting chart; what waits is a figure in Delay's legend
test('what waits, in Delay\'s legend: how many, and in how many queues; over a past window, the most', () => {
  assert.deepEqual(waitingFigure({ live: true, waiting: 4, queues: 2 }), { value: '4', words: 'waiting in 2 queues' })
  assert.deepEqual(waitingFigure({ live: true, waiting: 1, queues: 1 }), { value: '1', words: 'waiting in 1 queue' })
  assert.deepEqual(waitingFigure({ live: true, waiting: 14200, queues: 51 }), { value: '14,200', words: 'waiting in 51 queues' })
  // nothing waits: no queue to name
  assert.deepEqual(waitingFigure({ live: true, waiting: 0, queues: 0 }), { value: '0', words: 'waiting' })
  // not read yet: nothing is said
  assert.equal(waitingFigure({ live: true }), null)
  // a window of the past: the most there was, never the count of now
  assert.deepEqual(waitingFigure({ live: false, waiting: 3, queues: 1, most: 950 }), { value: '950', words: 'waiting at most' })
  assert.equal(waitingFigure({ live: false, waiting: 3, queues: 1 }), null)
})
