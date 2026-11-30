// The three tables of Workload (src/pages/workload/workRows.js): which columns
// there are, what a cell says, when it needs you, and how a column sorts.
import { test } from 'node:test'
import assert from 'node:assert/strict'

import { enrichRows } from '../src/composables/useWorkload.js'
import { tableRows } from '../src/console/workload/workloadViews.js'
import { cellOf, columnsOf, mostOf, smallOf, sortedKeys, sortValue } from '../src/pages/workload/workRows.js'

const windowOf = (o) => ({
  pushMessages: 0, popMessages: 0, fetchMessages: 0, popEmpty: 0, ackSuccess: 0, ackFailed: 0,
  partitionsCreated: 0, partitionsDeleted: 0, parkedAvg: 0, avgLagMs: null, maxLagMs: null, ...o,
})
const nowOf = (o) => ({ pending: 0, processing: 0, deadLetter: 0, retainedBytes: 0, partitions: 0, groups: 0, pendingWithoutGroup: 0, queuesTouched: 1, ...o })
const payload = {
  bucketMinutes: 1, buckets: [],
  rows: [
    { key: 'shop', queues: 4, window: windowOf({ pushMessages: 7200, popMessages: 3600, ackSuccess: 3600, popEmpty: 400, avgLagMs: 20, maxLagMs: 90 }), now: nowOf({ partitions: 900, groups: 3, retainedBytes: 8_000_000 }), series: {} },
    { key: 'mail', queues: 1, window: windowOf({ pushMessages: 360, popMessages: 400, ackSuccess: 300, ackFailed: 100 }), now: nowOf({ pending: 12, deadLetter: 1, partitions: 90, groups: 1, retainedBytes: 2_000_000 }), series: {} },
    { key: '', queues: 2, window: windowOf({}), now: nowOf({ queuesTouched: 0 }), series: {} },
  ],
  tenant: { queues: 7, window: windowOf({ popMessages: 4000 }), now: nowOf({ partitions: 990, retainedBytes: 10_000_000 }) },
}
const rows = enrichRows(payload, new Map(), new Map(), 'namespace')
const table = new Map(tableRows(rows, rows.map((r) => r.key), { tenantNow: payload.tenant.now }).map((t) => [t.key, t]))
const byKey = new Map(rows.map((r) => [r.key, r]))
const most = mostOf(rows)
const cell = (key, name, o = {}) => cellOf(key, table.get(name), byKey.get(name), { seconds: 3600, most, ...o })

test('the measure that is picked has its column first, and only the columns there is something for', () => {
  const keys = (o) => columnsOf(o).map((c) => c.key)
  assert.deepEqual(keys({ measure: 'push' }), ['name', 'share', 'push', 'change', 'pop'])
  assert.deepEqual(keys({ measure: 'pop' }), ['name', 'share', 'pop', 'change', 'push'])
  assert.deepEqual(keys({ measure: 'push', compared: false }), ['name', 'share', 'push', 'pop'])
  assert.deepEqual(keys({ measure: 'ackFailed', kafka: true }), ['name', 'share', 'ackFailed', 'change', 'push', 'pop', 'fetch'])
  assert.ok(keys({ tab: 'footprint' }).includes('queues'))
  assert.ok(!keys({ tab: 'footprint', level: 'queue' }).includes('queues'), 'a queue holds no queues')
  for (const tab of ['work', 'backlog', 'footprint']) {
    const cols = columnsOf({ tab, level: 'task' })
    assert.equal(cols[0].label, 'Task')
    assert.ok(cols.every((c) => c.label && c.says), `${tab}: each says what it sorts by`)
    assert.equal(new Set(cols.map((c) => c.key)).size, cols.length)
  }
})

test('every column of every table has a cell for every row', () => {
  for (const tab of ['work', 'backlog', 'footprint']) {
    for (const c of columnsOf({ tab, kafka: true }).slice(1)) {
      for (const r of rows) {
        const x = cell(c.key, r.key)
        assert.equal(typeof x.text, 'string', `${tab} ${c.key} ${r.key}`)
        assert.ok(x.text.length > 0, `${tab} ${c.key} ${r.key}`)
        assert.ok(!/NaN|undefined|null/.test(`${x.text} ${x.title ?? ''}`), `${tab} ${c.key} ${r.key}: ${x.text} / ${x.title}`)
      }
    }
  }
})

test('a rate is a second, and its total is said on hover', () => {
  assert.deepEqual(cell('push', 'shop'), { text: '2.00', dim: false, title: '7,200 in all' })
  assert.equal(cell('push', 'shop', { seconds: 1800 }).text, '4.00')
  assert.deepEqual(cell('push', ''), { text: '0', dim: true, title: '' })
})

test('a full level is the row with the most', () => {
  assert.equal(cell('share', 'shop').level, 1)
  assert.equal(Math.round(cell('share', 'mail').level * 100), 11)
  assert.equal(cell('partitions', 'mail').level, 0.1)
  assert.equal(cell('retained', '').level, 0)
  assert.deepEqual(mostOf([]), { share: 0, partitions: 0, retained: 0 })
  assert.equal(cellOf('share', table.get(''), byKey.get(''), { most: mostOf([]) }).level, 0, 'nothing is never a full level')
})

test('only what needs you has a red ring', () => {
  assert.equal(cell('ack', 'mail').mark, true, 'a quarter of its acks fail')
  assert.equal(cell('ack', 'shop').mark, false)
  assert.ok(!cell('dlq', 'mail').mark, 'dead letters kept from before are no alarm')
  assert.ok(!cell('lag', 'shop').mark)
})

test('the change is from the window compared with, or nothing', () => {
  const trend = { change: { text: '+50%', by: 0.5 }, now: 3, then: 2 }
  assert.deepEqual(cell('change', 'shop', { trend }), { text: '+50%', dim: false, title: '3.00 now, 2.00 then' })
  assert.deepEqual(cell('change', 'shop'), { text: '–', dim: true, title: '' })
  assert.deepEqual(cell('nothing', 'shop'), { text: '–', dim: true, title: '' })
})

test('on a phone a row says its main number and what matters under it', () => {
  const small = (tab, name, o) => smallOf(tab, table.get(name), byKey.get(name), o)
  assert.deepEqual(small('work', 'shop', { trend: { change: { text: '+50%' } } }), { main: '2.00 /s', dim: false, mark: false, sub: '90% of the reads', side: '+50%' })
  assert.equal(small('work', 'shop', { measure: 'parked' }).main, '0', 'parked polls are no rate')
  const mail = small('backlog', 'mail')
  assert.deepEqual([mail.main, mail.sub, mail.mark], ['12 waiting', '1 dead letter', true])
  const shop = small('backlog', 'shop')
  assert.deepEqual([shop.main, shop.dim, shop.mark, shop.sub], ['nothing waits', true, false, '100% of acks ok'])
  assert.deepEqual([small('footprint', 'mail').sub, small('footprint', 'mail').side], ['90 partitions', '1 queue'])
})

test('a column sorts by its value; what is not known is last both ways, and a tie keeps its place', () => {
  const list = [{ key: 'a', v: 2 }, { key: 'b', v: null }, { key: 'c', v: 9 }, { key: 'd', v: 2 }, { key: 'e', v: Infinity }]
  const by = (dir) => sortedKeys(list, { key: 'x', dir }, (_, r) => r.v).join('')
  assert.equal(by('desc'), 'ecadb')
  assert.equal(by('asc'), 'adceb')
  assert.equal(sortedKeys([{ key: 'b' }, { key: 'A' }, { key: 'c' }], { key: 'name', dir: 'asc' }, (_, r) => r.key).join(''), 'Abc')
  assert.deepEqual(list.map((r) => r.key).join(''), 'abcde', 'the rows are as they were')
})

test('every column can be sorted by', () => {
  for (const tab of ['work', 'backlog', 'footprint']) {
    for (const c of columnsOf({ tab, kafka: true })) {
      const v = rows.map((r) => sortValue(c.key, r, { trend: { change: { by: 1 } } }))
      assert.ok(v.every((x) => x === null || typeof x === 'string' || Number.isFinite(x)), `${tab} ${c.key}: ${v}`)
      if (!['oldest', 'lag', 'fill', 'ack'].includes(c.key)) assert.ok(v.every((x) => x !== null), `${tab} ${c.key}: ${v}`)
    }
  }
  assert.equal(sortValue('change', rows[0]), null, 'with nothing to compare with')
})
