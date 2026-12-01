// How the work changes (src/console/workload/workloadTrend.js): a window is
// compared only with one that was recorded, and a quiet minute is a 0.
import { test } from 'node:test'
import assert from 'node:assert/strict'

import {
  change, changeWords, chartsOf, comparable, comparedWords, countGroups, linePoints, moverKeys, rateOver, recordedSpan, sumRows, valuesOf, workAnswer,
} from '../src/console/workload/workloadTrend.js'

const MIN = 60_000
const T = Date.parse('2026-11-30T10:00:00Z')
const iso = (i) => new Date(T + i * MIN).toISOString()
const row = (key, push, o = {}) => ({ key, level: 'namespace', queues: 1, window: { pushMessages: push, ...o }, now: {}, series: {} })

// ---- how many groups ----
test('the groups are those of the groups list: the workload read leaves out filtered ones', () => {
  const rows = [{ ...row('shop', 1), now: { groups: 7, pending: 3 }, groupsN: 8 }, { ...row('audit', 1), now: { groups: 1 }, groupsN: 1 }]
  const counted = countGroups(rows)
  assert.deepEqual(counted.map((r) => r.now.groups), [8, 1])
  assert.equal(counted[0].now.pending, 3, 'the rest is as it was')
  assert.equal(sumRows(counted).now.groups, 9)
  assert.equal(rows[0].now.groups, 7, 'and so are the rows it was given')
})

// ---- what was recorded ----
test('a window is recorded from its first minute with anything in it', () => {
  const answer = (pop, n = pop.length) => ({ bucketMinutes: 1, buckets: Array.from({ length: n }, (_, i) => iso(i)), tenant: { series: { pop, push: Array(n).fill(null) } } })
  const win = { from: T, to: T + 60 * MIN }
  const full = recordedSpan(answer([5, ...Array(59).fill(null)]), win)
  assert.deepEqual([full.from, full.whole, full.seconds, full.share], [T, T, 3600, 1])
  assert.equal(comparable(full), true)
  // The broker began to record half way: its rate is over that half, and it compares with nothing.
  const half = recordedSpan(answer([...Array(30).fill(null), 5, ...Array(29).fill(null)]), win)
  assert.deepEqual([half.from, half.seconds, half.share], [T + 30 * MIN, 1800, 0.5])
  assert.equal(half.whole, T + 31 * MIN, 'the minute it began in is cut')
  assert.equal(comparable(half), false)
  assert.equal(recordedSpan(answer(Array(60).fill(null)), win), null)
  assert.equal(recordedSpan(null, win), null)
  assert.equal(comparable(null), false)
  // A zero was recorded; a window that starts inside a bucket is whole.
  assert.equal(recordedSpan(answer([0, 1]), win).from, T)
  assert.equal(recordedSpan(answer([null, null, 1]), { from: T + 20_000, to: T + 60 * MIN }).share, 1)
})

// ---- changes ----
test('a change in words', () => {
  assert.equal(change(185, 100).text, '+85%')
  assert.equal(change(97, 100).text, '−3%')
  assert.equal(change(100.2, 100).text, '0%')
  assert.equal(change(1200, 100).text, '×12')
  assert.equal(change(5, 0).text, 'new')
  assert.equal(change(5, 0).by, Infinity)
  assert.equal(change(0, 0).text, '–')
  assert.equal(change(0, 50).text, '−100%')
  for (const [a, b] of [[null, 1], [1, null], [undefined, 1], [1, undefined]]) assert.equal(change(a, b), null, 'nothing to compare with')
})

test('a rate is over the time that was recorded; parked polls are no rate', () => {
  const r = row('shop', 7200, { parkedAvg: 12 })
  assert.equal(rateOver(r, 'push', 3600), 2)
  assert.equal(rateOver(r, 'push', 1800), 4)
  assert.equal(rateOver(r, 'parked', 3600), 12)
  assert.equal(rateOver(r, 'push', 0), 7200, 'never divided by 0')
  assert.equal(rateOver(undefined, 'push', 60), 0)
})

test('the rows added up: counts are, waits are not', () => {
  const s = sumRows([
    { level: 'namespace', queues: 3, window: { pushMessages: 10, maxLagMs: 50 }, now: { pending: 1, note: 'x' } },
    { level: 'namespace', queues: '2', window: { pushMessages: 5, maxLagMs: 70 }, now: { pending: 4 } },
    { level: 'queue', queues: 9, window: {}, now: {} },
  ])
  assert.deepEqual(s, { queues: 6, window: { pushMessages: 15 }, now: { pending: 5 } })
  assert.deepEqual(sumRows(null), { queues: 0, window: {}, now: {} })
})

// ---- the charts ----
test('a line is a second; a minute with no row is 0, before the history nothing is known', () => {
  const buckets = [iso(0), iso(1), iso(2), iso(3)]
  const pts = linePoints([null, 120, null, 60], { buckets, from: T + MIN })
  assert.deepEqual(pts, [[T + MIN / 2, null], [T + 1.5 * MIN, 2], [T + 2.5 * MIN, 0], [T + 3.5 * MIN, 1]])
  // The window compared with lies over this one, and its buckets may be wider.
  assert.deepEqual(linePoints([600], { buckets: [iso(0)], bucketMinutes: 5, shift: 1000 }), [[T + 2.5 * MIN + 1000, 2]])
  assert.deepEqual(linePoints([7], { buckets: [iso(0)], measure: 'parked' }).map((p) => p[1]), [7])
  assert.deepEqual(linePoints(undefined, { buckets: [iso(0)] }).map((p) => p[1]), [0])
})

test('what changed the most, either way; with nothing to compare with, the busiest', () => {
  const rows = [row('steady', 1000), row('grew', 300), row('fell', 10), row('idle', 0), row('gone', 0)]
  const prev = new Map([['steady', row('steady', 1010)], ['grew', row('grew', 100)], ['fell', row('fell', 500)], ['idle', row('idle', 0)], ['gone', row('gone', 80)]])
  assert.deepEqual(moverKeys(rows, prev), ['fell', 'grew'])
  assert.deepEqual(moverKeys(rows, prev, { count: 9 }), ['fell', 'grew', 'gone', 'steady'], 'a row that did nothing then and now is none of them')
  assert.deepEqual(moverKeys(rows, null), ['steady', 'grew'])
  assert.deepEqual(moverKeys(null, null), [])
})

test('three charts: the whole, then what changed; with one row, its next measures', () => {
  const two = [row('a', 1), row('b', 1)]
  assert.deepEqual(chartsOf(two, ['b', 'a'], 'pop').map((c) => [c.key, c.measure]), [[null, 'pop'], ['b', 'pop'], ['a', 'pop']])
  assert.deepEqual(chartsOf([row('a', 1)], ['a'], 'push').map((c) => [c.key, c.measure]), [[null, 'push'], [null, 'pop'], [null, 'popEmpty']])
  assert.deepEqual(chartsOf(two, ['b'], 'pop').map((c) => [c.key, c.measure]), [[null, 'pop'], ['b', 'pop'], [null, 'push']])
  for (const c of [chartsOf(two, ['b', 'a'], 'pop'), chartsOf([], [], 'ackFailed')]) assert.equal(new Set(c.map((x) => x.id)).size, 3)
})

test('one row’s values, or everyone’s', () => {
  const rows = [{ key: 'a', series: { push: [1, null] } }, { key: 'b', series: { push: [2, null] } }]
  assert.deepEqual(valuesOf(rows, 'b', [iso(0), iso(1)], 'push'), [2, null])
  assert.deepEqual(valuesOf(rows, null, [iso(0), iso(1)], 'push'), [3, null])
  assert.deepEqual(valuesOf(rows, 'gone', [], 'push'), [])
})

// ---- the header ----
test('what the window is compared with, in words', () => {
  assert.deepEqual(comparedWords('previous', { minutes: 60 }), { in: 'in an hour', ago: 'an hour ago', short: 'the hour before', then: 'before' })
  assert.deepEqual(comparedWords('yesterday', { minutes: 60 }), { in: 'in a day', ago: 'a day ago', short: 'a day ago', then: 'yesterday' })
  assert.equal(comparedWords('lastWeek', { minutes: 60 }).then, 'last week')
  assert.equal(comparedWords('off', { minutes: 60 }).short, '')
  assert.equal(comparedWords('previous', { minutes: 95, custom: true }).in, 'in 1 h 35 min')
})

test('the header says how the measure changed, or who does the most work', () => {
  const words = comparedWords('previous', { minutes: 60 })
  const says = (now, then, measure = 'push') => workAnswer({ measure, now, then, words })
  assert.equal(says(185, 100), 'Pushes grew 85% in an hour')
  assert.equal(says(50, 100, 'pop'), 'Deliveries fell 50% in an hour')
  assert.equal(says(1500, 100), 'Pushes grew 15 times over in an hour')
  assert.equal(says(102, 100), 'Pushes are as they were an hour ago')
  assert.equal(says(5, 0, 'ackFailed'), 'No ack failed an hour ago')
  assert.equal(says(0, 5, 'ackFailed'), 'No ack failed in the last hour')
  assert.equal(workAnswer({ now: 5, then: null, words, top: { name: 'shop', share: 0.36 } }), 'shop has 36% of the reads')
  assert.equal(workAnswer({ now: 5, then: null, words }), 'Pushes, and no reads, in the last hour')
  assert.equal(workAnswer({ now: 0, then: 0, words }), 'Nothing was pushed or read in the last hour')
  assert.equal(changeWords({ now: 0, then: 0, words }), '')
})
