// The Overview's "In this cluster" rows that the page header said until the
// one-column frame (src/console/overviewRows.js).

import { test } from 'node:test'
import assert from 'node:assert/strict'

import { partitionsRow } from '../src/console/overviewRows.js'

test('"In this cluster" says how many partitions there are, and what the window made and removed', () => {
  const row = partitionsRow({ total: 88214, made: 304, gone: 514, settled: true, windowLong: 'last hour, live' })
  assert.equal(row.label, 'Partitions')
  assert.equal(row.value, '88,214')
  // Both fit the note column, short; the tooltip says them in words.
  assert.equal(row.note, '+304/−514')
  assert.equal(row.title, 'Now, in every queue. 304 new and 514 removed, last hour, live.')
  assert.equal(row.to, '/queues')
  // Only what happened is said beside it.
  assert.equal(partitionsRow({ total: 12, made: 3, gone: 0 }).note, '+3/−0')
  assert.equal(partitionsRow({ total: 12, made: 1234, gone: 150000 }).note, '+1.2k/−150k')
  assert.equal(partitionsRow({ total: 12, made: 0, gone: 0 }).note, '')
  assert.equal(partitionsRow({ total: 12 }).note, '')
  assert.equal(partitionsRow({ total: 12 }).title, 'Now, in every queue.')
  // Still reading: the row waits; read and not answered: a dash.
  assert.equal(partitionsRow({ total: null, settled: false }).value, null)
  assert.equal(partitionsRow({ total: null, settled: true }).value, '–')
  assert.equal(partitionsRow({ total: 0, settled: true }).value, '0')
})
