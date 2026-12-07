// The arithmetic of a chart (src/ui/chartMath.js): round values, round times,
// the runs of its line, and where the pointer and the arrow keys stop.
process.env.TZ = 'Europe/Rome'
import { test } from 'node:test'
import assert from 'node:assert/strict'

const { barRects, nearest, niceScale, niceUnit, plainValue, runs, sparkPath, stops, timeTicks, valueLines } = await import('../src/ui/chartMath.js')

test('a chart has three value lines, whatever its highest value: 0, the middle and the top, and the line reaches at least half way', () => {
  for (let e = -3; e < 9; e++) {
    for (let m = 1; m < 10; m += 0.13) {
      const max = m * 10 ** e
      const scale = niceScale(max, 2)
      const lines = valueLines(scale)
      assert.equal(lines.length, 3, `${max}: ${lines}`)
      assert.ok(scale.top >= max * (1 - 1e-9) && scale.top <= 2 * max * (1 + 1e-9), `${max} of ${scale.top}`)
    }
  }
  assert.deepEqual(valueLines(niceScale(100, 2)), [0, 50, 100])
  assert.deepEqual(valueLines(niceScale(15, 2)), [0, 10, 20])
  assert.deepEqual(valueLines(niceScale(0, 2)), [0, 1, 2], 'nothing to draw')
})

test('the value lines are round, start at 0 and end over the highest value', () => {
  assert.deepEqual(niceScale(1600), { step: 500, top: 2000 })
  assert.deepEqual(niceScale(17.2), { step: 5, top: 20 })
  assert.deepEqual(niceScale(9.9), { step: 2.5, top: 10 })
  // A highest value on a line adds no empty line over it.
  assert.deepEqual(niceScale(4), { step: 1, top: 4 })
  for (const max of [0.003, 0.07, 0.4, 1, 3, 7.5, 12, 99, 100, 101, 1234, 98_765, 3e9]) {
    const { step, top } = niceScale(max)
    assert.ok(top >= max - 1e-9, `${max} is under ${top}`)
    assert.ok(top - step < max, `${max} needs the line at ${top}`)
    const n = Math.round(top / step)
    assert.ok(n >= 2 && n <= 4, `${max} has ${n} lines`)
  }
})

test('with nothing to draw the scale is still one', () => {
  for (const v of [0, -3, NaN, undefined]) assert.deepEqual(niceScale(v), { step: 1, top: 4 })
})

test('a value line never reads 0.30000000000000004', () => {
  assert.deepEqual(valueLines({ step: 0.1, top: 0.4 }), [0, 0.1, 0.2, 0.3, 0.4])
  assert.deepEqual(valueLines(niceScale(0.07)), [0, 0.02, 0.04, 0.06, 0.08])
})

test('a value on the axis: whole from 10 up, else two decimals at most', () => {
  assert.equal(plainValue(12_345.6), '12,346')
  assert.equal(plainValue(10), '10')
  assert.equal(plainValue(9.876), '9.88')
  assert.equal(plainValue(0.5), '0.5')
  assert.equal(plainValue(0), '0')
  for (const v of [null, undefined, NaN, Infinity]) assert.equal(plainValue(v), '–')
})

test('the unit is the largest one the highest value fills', () => {
  const units = [['B', 1], ['KB', 1024], ['MB', 1024 ** 2]]
  assert.equal(niceUnit(units, 0)[0], 'B')
  assert.equal(niceUnit(units, 1023)[0], 'B')
  assert.equal(niceUnit(units, 1024)[0], 'KB')
  assert.equal(niceUnit(units, 5e9)[0], 'MB')
})

const at = (h, m = 0, day = 30) => new Date(2026, 10, day, h, m).getTime()

test('the times under a chart are round, and as many as have room', () => {
  const wide = timeTicks(at(13, 7), at(14, 7), 300)
  assert.deepEqual(wide.map((x) => x.label), ['13:15', '13:30', '13:45', '14:00'])
  assert.equal(wide[0].t, at(13, 15))
  const narrow = timeTicks(at(13, 7), at(14, 7), 150)
  assert.deepEqual(narrow.map((x) => x.label), ['13:30', '14:00'])
  // Never two closer than the room they need.
  for (const width of [90, 160, 240, 333, 500, 800]) {
    const t = timeTicks(at(13, 7), at(14, 7), width)
    for (let i = 1; i < t.length; i++) assert.ok(((t[i].t - t[i - 1].t) / 3_600_000) * width >= 70 - 1e-6, `${width} px`)
  }
})

test('a long window says its days; a midnight among times says its day', () => {
  const week = timeTicks(at(10, 0, 23), at(10, 0, 30), 900)
  assert.deepEqual(week.map((x) => x.label), ['Tue 24', 'Wed 25', 'Thu 26', 'Fri 27', 'Sat 28', 'Sun 29', 'Mon 30'])
  const day = timeTicks(at(15, 0, 29), at(15, 0, 30), 500)
  assert.ok(day.some((x) => x.label === 'Mon 30'), day.map((x) => x.label).join(' '))
  assert.ok(day.every((x) => x.label === 'Mon 30' || /^\d\d:00$/.test(x.label)))
  // Within a few hours, midnight is a time like the others.
  assert.ok(timeTicks(at(23, 0, 29), at(1, 0, 30), 500).some((x) => x.label === '00:00'))
})

test('the night the clocks change keeps its times round and in order', () => {
  for (const [from, to] of [
    [new Date(2026, 9, 24, 22).getTime(), new Date(2026, 9, 25, 8).getTime()],   // back, at 03:00
    [new Date(2026, 2, 28, 22).getTime(), new Date(2026, 2, 29, 8).getTime()],   // forward, at 02:00
  ]) {
    const t = timeTicks(from, to, 900)
    assert.ok(t.length >= 8)
    for (let i = 1; i < t.length; i++) assert.ok(t[i].t > t[i - 1].t)
    assert.ok(t.every((x) => new Date(x.t).getMinutes() === 0))
  }
})

test('no time window, or no width: no times', () => {
  assert.deepEqual(timeTicks(5, 5, 300), [])
  assert.deepEqual(timeTicks(10, 5, 300), [])
  assert.deepEqual(timeTicks(at(1), at(2), 0), [])
})

test('a line is drawn in runs: a missing value ends one, and what is outside the window is left out', () => {
  const pts = [[0, 9], [100, 1], [110, 2], [120, null], [130, 3], [140, NaN], [150, 4], [160, 5], [300, 9]]
  assert.deepEqual(runs(pts, 100, 200), [[[100, 1], [110, 2]], [[130, 3]], [[150, 4], [160, 5]]])
  // A point a hair outside (2% of the window) still joins the line.
  assert.deepEqual(runs([[99, 1], [150, 2], [201.5, 3]], 100, 200), [[[99, 1], [150, 2], [201.5, 3]]])
  assert.deepEqual(runs(null, 0, 1), [])
})

test('the pointer takes the nearest point, when it is near enough and has a value', () => {
  const pts = [[0, 1], [10, 2], [20, null], [30, 4]]
  assert.deepEqual(nearest(pts, 4), [0, 1])
  assert.deepEqual(nearest(pts, 6), [10, 2])
  assert.equal(nearest(pts, 21), null, 'the nearest has no value')
  assert.deepEqual(nearest(pts, 99), [30, 4])
  assert.equal(nearest(pts, 99, 10), null, 'too far')
  assert.deepEqual(nearest([[5, 1]], 7), [5, 1])
  assert.equal(nearest([], 1), null)
})

test('the arrow keys stop at every moment some line has a value', () => {
  const series = [{ points: [[10, 1], [20, null], [30, 1]] }, { points: [[20, 5], [30, 2], [90, 1]] }, {}]
  assert.deepEqual(stops(series, 0, 50), [10, 20, 30])
  assert.deepEqual(stops(null, 0, 50), [])
})

test('a small line: gaps stay gaps, and a value alone can still be seen', () => {
  assert.equal(sparkPath([1], 100, 20), '')
  assert.equal(sparkPath(null, 100, 20), '')
  assert.equal(sparkPath([0, 10], 100, 20, { room: 1 }), 'M0.0,20.0L100.0,0.0')
  const gap = sparkPath([1, 1, null, 1, 1], 100, 20)
  assert.equal(gap.match(/M/g).length, 2)
  assert.match(sparkPath([null, 4, null, null], 90, 20), /^M30\.0,[\d.]+h\d/)
  // A fixed top: higher values are cut at it. All zeros lie on the ground.
  assert.equal(sparkPath([5, 50], 100, 20, { top: 10 }), 'M0.0,10.0L100.0,0.0')
  assert.equal(sparkPath([0, 0], 100, 20), 'M0.0,20.0L100.0,20.0')
})

// 12-07, her pick: what waits as bars along the bottom of the Overview's Delay chart
test('a band of bars: one a point in the window, centred on its time, cut at the edges, as tall as its share of the top', () => {
  const M = 60_000
  const box = { x0: 40, x1: 440, base: 200, height: 50, top: 100 }
  const pts = [[-M, 7], [0, 0], [M, 25], [2 * M, 100], [3 * M, 400], [4 * M, null], [5 * M, 1e-6], [6 * M, 9]]
  const bars = barRects(pts, 0, 5 * M, box)
  // outside the window, and a point with no value, draw nothing
  assert.deepEqual(bars.map((b) => b.t), [0, M, 2 * M, 3 * M, 5 * M])
  // 62% of a slot: 400 px over 5 bars
  const w = (400 / 5) * 0.62
  assert.ok(Math.abs(bars[1].w - w) < 1e-9 && Math.abs(bars[1].x - (40 + 80 - w / 2)) < 1e-9, 'centred on its time')
  // the first and the last are cut where the plot ends
  assert.equal(bars[0].x, 40)
  assert.ok(Math.abs(bars[0].w - w / 2) < 1e-9)
  assert.ok(Math.abs(bars[4].x + bars[4].w - 440) < 1e-9)
  // heights: 0 is no bar, a quarter of the top a quarter of the band, past the top the whole band, a crumb one pixel
  assert.deepEqual(bars.map((b) => b.h), [0, 12.5, 50, 50, 1])
  for (const b of bars) assert.equal(b.y + b.h, 200, 'every bar stands on the base')
  assert.deepEqual(barRects([], 0, M, box), [])
})

