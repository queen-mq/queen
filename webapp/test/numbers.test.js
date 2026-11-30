// Numbers as the console writes them (src/ui/numbers.js), and the two shared
// ones of src/console/words.js: a rate a second and a time span.
import { test } from 'node:test'
import assert from 'node:assert/strict'

import { bytes, percent, plural, short, wait, waitUnit, whole } from '../src/ui/numbers.js'
import { liveMean, perSecond, rate, span, windowMean } from '../src/console/words.js'

const UNKNOWN = [null, undefined, '', NaN, 'nope']

test('what is not known is "–", never 0', () => {
  for (const v of UNKNOWN) for (const f of [whole, short, bytes, percent, wait]) assert.equal(f(v), '–', `${f.name}(${String(v)})`)
  for (const v of [null, undefined, NaN, 'nope']) assert.equal(span(v), '–')
  for (const v of [null, undefined, NaN]) assert.equal(rate(v), '–')
})

test('a whole number, and its short form for a narrow column', () => {
  assert.equal(whole(8_898_832), '8,898,832')
  assert.equal(whole('12'), '12')
  assert.equal(whole(1.6), '2')
  assert.equal(short(99_999), '99,999')
  assert.equal(short(126_400), '126 K')
  assert.equal(short(1_300_000), '1.3 M')
  assert.equal(short(2_000_000_000), '2 B')
  assert.equal(short(-150_000), '-150 K')
  // Rounding never gives 1,000 of a unit.
  assert.equal(short(999_499), '999 K')
  assert.equal(short(999_500), '1 M')
  assert.equal(short(99_999.6), '100 K')
})

test('bytes: one decimal under 10, and never 1024 of a unit', () => {
  assert.equal(bytes(0), '0 B')
  assert.equal(bytes(1023), '1023 B')
  assert.equal(bytes(1023.7), '1 KB')
  assert.equal(bytes(1024 * 1024 - 1), '1 MB')
  assert.equal(bytes(4.2 * 1024 ** 2), '4.2 MB')
  assert.equal(bytes(37 * 1024 ** 3), '37 GB')
})

test('one or many', () => {
  assert.equal(plural(1, 'queue'), '1 queue')
  assert.equal(plural(0, 'queue'), '0 queues')
  assert.equal(plural(1200, 'key'), '1,200 keys')
  assert.equal(plural(2, 'entry', 'entries'), '2 entries')
})

test('a share: little is not none', () => {
  assert.equal(percent(0), '0%')
  assert.equal(percent(0.004), '<1%')
  assert.equal(percent(0.356), '36%')
  assert.equal(percent(1), '100%')
})

test('a wait, in the unit it reads best in', () => {
  assert.deepEqual([0, 999, 1000, 119_999, 120_000, 7_199_999, 7_200_000].map((m) => waitUnit(m).name), ['ms', 'ms', 's', 's', 'min', 'min', 'h'])
  assert.equal(waitUnit(null).name, 'ms')
  assert.equal(wait(0), '0 ms')
  assert.equal(wait(0.4), '<1 ms')
  assert.equal(wait(12.4), '12 ms')
  assert.equal(wait(999.6), '1 s')
  assert.equal(wait(1700), '1.7 s')
  assert.equal(wait(9960), '10 s')
  assert.equal(wait(45_000), '45 s')
  assert.equal(wait(59_600), '1 min')
  assert.equal(wait(200_000), '3 min 20 s')
  assert.equal(wait(7_500_000), '2 h 5 min')
  assert.equal(wait(3_599_700), '1 h')
})

test('a rate a second: the numbers of a column line up, and little is not none', () => {
  assert.equal(rate(0), '0')
  assert.equal(rate(0.001), '<0.01')
  assert.equal(rate(0.27), '0.27')
  assert.equal(rate(9.994), '9.99')
  assert.equal(rate(9.996), '10.0')
  assert.equal(rate(99.96), '100')
  assert.equal(rate(1234.5), '1,235')
})

test('a time span is rounded once, then split', () => {
  assert.equal(span(59.4), '59 s')
  assert.equal(span(3599), '1 h')
  assert.equal(span(7199), '2 h')
  assert.equal(span(86_399), '1 d')
  assert.equal(span(90_000), '1 d 1 h')
  assert.equal(span('120'), '2 min')
  assert.equal(span(-5), '0 s')
})

test('a rate from minutes: an empty minute is 0 once the series has begun', () => {
  // The last minute is still filling, so it never counts.
  assert.equal(perSecond([60, 60, 60, 60, 60, 999]), 1)
  assert.equal(perSecond([600, null, null, null, null, null, 5]), 0, 'a burst fades out in five minutes')
  assert.equal(perSecond([null, null, null, null, 120, 120, 1]), 2, 'a queue two minutes old')
  assert.equal(perSecond([null, null, 5]), null)
  assert.equal(perSecond([]), null)
  assert.equal(perSecond(null), null)
})

test('the mean of a window counts its empty minutes; a live one the last five', () => {
  const MIN = 60_000
  const now = 100 * MIN + 30_000
  const pts = [[60.5 * MIN, 30], [61.5 * MIN, 30]]
  assert.equal(windowMean(pts, { from: 40 * MIN, to: 100 * MIN, bucketMs: MIN, now }), 1)
  assert.equal(windowMean([], { from: now, to: now, bucketMs: MIN, now }), null)
  assert.equal(liveMean(pts, { bucketMs: MIN, now }), 0)
  assert.equal(liveMean([[50.5 * MIN, 1], [98.5 * MIN, 10], [100.2 * MIN, 99]], { bucketMs: MIN, now }), 2)
  assert.equal(liveMean([[98.5 * MIN, 10], [99.5 * MIN, 20]], { bucketMs: MIN, now }), 15, 'a series that began inside it')
  assert.equal(liveMean([], { bucketMs: MIN, now }), null)
})
