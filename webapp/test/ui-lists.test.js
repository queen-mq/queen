// The small helpers behind the lists: rows that never move (src/ui/steady.js),
// the rows that fit (src/ui/fit.js), a table's columns (src/ui/grid.js) and
// the cells of the activity map (src/ui/heat.js).
import { test } from 'node:test'
import assert from 'node:assert/strict'

import { cellAt, heatPaths, stepOf, STEPS } from '../src/ui/heat.js'
import { col, colClass, gridOf, nameCol, skelOf } from '../src/ui/grid.js'
import { makeSteady } from '../src/ui/steady.js'
import { pickRows } from '../src/ui/fit.js'

// ---- rows that never move ----
const named = (s) => s.split('').map((id) => ({ id }))
const ids = (list) => list.map((x) => x.id).join('')

test('the first order stays; a new row goes last, one that comes back has its place', () => {
  const steady = makeSteady()
  const key = (x) => x.id
  const first = named('bca')
  assert.equal(ids(steady(first, key)), 'bca')
  assert.equal(ids(steady(named('abc'), key)), 'bca', 'another order from the broker moves nothing')
  assert.equal(ids(steady(named('dabc'), key)), 'bcad', 'a new row goes last')
  assert.equal(ids(steady(named('dab'), key)), 'bad', 'one that left leaves the others where they are')
  assert.equal(ids(steady(named('cdab'), key)), 'bcad', 'and comes back to its own place')
  assert.equal(ids(first), 'bca', 'the list it was given is as it was')
  assert.equal(ids(makeSteady()(named('cab'), key)), 'cab', 'a new page view starts over')
})

// ---- the rows that fit ----
test('only whole rows show, and the rest are counted by their group', () => {
  const rows = [
    { kind: 'needs', cost: 80 }, { kind: 'needs', cost: 80 },
    { kind: 'busy', cost: 40, label: 30 }, { kind: 'busy', cost: 40 }, { kind: 'busy', cost: 40 },
  ]
  assert.deepEqual(pickRows(rows, 1000), { shown: [true, true, true, true, true], out: { needs: 0, busy: 0 } })
  assert.deepEqual(pickRows(rows, 270), { shown: [true, true, true, true, false], out: { needs: 0, busy: 1 } })
  // A group's label needs its first row: with no room for both, neither shows.
  assert.deepEqual(pickRows(rows, 229), { shown: [true, true, false, false, false], out: { needs: 0, busy: 3 } })
  assert.deepEqual(pickRows(rows, 230).shown, [true, true, true, false, false])
})

test('a group stops at its first row that does not fit: none is skipped', () => {
  const rows = [{ kind: 'a', cost: 50 }, { kind: 'a', cost: 90 }, { kind: 'a', cost: 10 }, { kind: 'b', cost: 10 }]
  assert.deepEqual(pickRows(rows, 100), { shown: [true, false, false, true], out: { a: 2, b: 0 } })
  assert.deepEqual(pickRows([], 100), { shown: [], out: {} })
  assert.equal(pickRows([{ kind: 'a', cost: 100.4 }], 100).shown[0], true, 'half a pixel is nothing')
})

// ---- a table's columns ----
const columns = [
  nameCol('Queue'),
  col('in', 'In /s', 70),
  col('share', 'Share', 120, 90, { level: true }),
  col('oldest', 'Oldest', 80, 0),
  col('state', 'State', 110, 0, { left: true }),
]

test('a narrow card keeps only the columns that have a width for it', () => {
  assert.deepEqual(gridOf(columns), {
    '--w': 'minmax(0, 1fr) 70px 120px 80px 110px',
    '--n': 'minmax(0, 1fr) 70px 90px',
  })
  assert.equal(gridOf(columns, 44)['--pc'], '44px')
  assert.deepEqual(columns.map((c, i) => colClass(c, i)['c-wide']), [false, false, false, true, true])
})

test('numbers are on the right; names, words and shares are not', () => {
  assert.deepEqual(columns.map((c, i) => colClass(c, i).r), [false, true, false, true, false])
  assert.deepEqual(columns.map((c, i) => colClass(c, i).share), [false, false, true, false, false])
})

test('the placeholders stand in the columns the rows have', () => {
  const sk = skelOf(columns)
  assert.equal(sk.length, columns.length)
  assert.equal(sk[0], '62%')
  assert.deepEqual(sk[1], { r: 40, cls: '' })
  assert.deepEqual(sk[2], { w: '78%', cls: 'share' })
  assert.deepEqual(sk[3], { r: 40, cls: 'c-wide' }, 'a column that goes when it is narrow goes here too')
  assert.deepEqual(sk[4], { w: '60%', cls: 'c-wide' })
})

// ---- the activity map ----
test('a cell is empty only when nothing happened', () => {
  assert.equal(stepOf(0, 100), 0)
  assert.equal(stepOf(null, 100), 0)
  assert.equal(stepOf(0.001, 1e9), 1, 'little is not none')
  assert.equal(stepOf(100, 100), STEPS)
  assert.equal(stepOf(500, 100), STEPS, 'never past the last step')
  assert.equal(stepOf(5, 0), 0)
  const steps = Array.from({ length: 101 }, (_, i) => stepOf(i, 100))
  for (let i = 1; i < steps.length; i++) assert.ok(steps[i] >= steps[i - 1], 'more is never lighter')
})

test('a row is a path a step, and a minute that is not known has no cell', () => {
  const paths = heatPaths([0, 100, null, 100, 1], 100)
  assert.deepEqual(paths.map((p) => p.step), [0, 1, 5])
  assert.equal(paths.find((p) => p.step === 5).d, 'M1 0h0.86v1h-0.86zM3 0h0.86v1h-0.86z')
  assert.equal(paths.map((p) => p.d).join('').includes('M2 '), false)
  assert.deepEqual(heatPaths([null, null], 10), [])
})

test('the cell under the pointer', () => {
  assert.equal(cellAt(0, 60), 0)
  assert.equal(cellAt(0.999, 60), 59)
  assert.equal(cellAt(1, 60), null)
  assert.equal(cellAt(-0.01, 60), null)
  assert.equal(cellAt(0.5, 0), null)
})
