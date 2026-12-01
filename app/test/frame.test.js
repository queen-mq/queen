// What every page shares: the time window that goes with you from page to
// page (src/router/keepWindow.js), the sidebar's small lines (src/frame/hour.js),
// the letter that stands for you (src/frame/you.js) and what a search finds
// (src/frame/searchItems.js).
import { test } from 'node:test'
import assert from 'node:assert/strict'
import { readdirSync, readFileSync } from 'node:fs'

import { ICONS } from '../src/ui/icons.js'
import { windowFor } from '../src/router/keepWindow.js'
import { addReading, hourOf, lineOf, MINUTES, newest } from '../src/frame/hour.js'
import { findItems, looksLikeId } from '../src/frame/searchItems.js'
import { inkMiddle, letterOf } from '../src/frame/you.js'

// ---- the Actions menu ----
test('every action has an icon, someone who may do it, and a page that opens it', () => {
  const read = (path) => readFileSync(new URL(`../src/${path}`, import.meta.url), 'utf8')
  const list = /export const ACTIONS = \[\n([\s\S]*?)\n\]/.exec(read('frame/sections.js'))[1]
  const actions = [...list.matchAll(/id: '(\w+)'.*?do: '(\w+)'.*?can: \[([^\]]*)\]/g)]
  assert.equal(actions.length, list.split('\n').length, 'each line is one action')
  const pages = readdirSync(new URL('../src/pages', import.meta.url), { recursive: true }).filter((f) => f.endsWith('.vue')).map((f) => read(`pages/${f}`))
  for (const [, id, what, can] of actions) {
    assert.ok(ICONS[id], `${id} has no icon`)
    assert.ok(can.trim(), `${id}: who may do it?`)
    assert.ok(pages.some((p) => p.includes(`what !== '${what}'`)), `no page opens ?do=${what}`)
  }
})

// ---- the time window ----
const page = (path, query = {}) => ({ path, query, matched: [{}] })

test('a link with no time of its own takes the one you are in', () => {
  assert.deepEqual(windowFor(page('/queues'), page('/', { range: '6h' })), { range: '6h' })
  assert.deepEqual(windowFor(page('/queues', { view: 'dlq' }), page('/', { from: '1', to: '2', q: 'x' })), { view: 'dlq', from: '1', to: '2' })
})

test('a link with its own time keeps it, and the same page may go back to live', () => {
  assert.equal(windowFor(page('/queues', { range: '24h' }), page('/', { range: '6h' })), null)
  assert.equal(windowFor(page('/'), page('/', { range: '6h' })), null)
  assert.equal(windowFor(page('/queues'), page('/')), null, 'live goes with you as no time at all')
  assert.equal(windowFor(page('/queues'), { path: '/', query: { range: '6h' }, matched: [] }), null, 'the first page opened')
  assert.equal(windowFor(page('/queues'), page('/', { range: '' })), null)
  assert.equal(windowFor(page('/queues'), page('/', { range: ['6h', '1h'] })), null)
})

// ---- the sidebar's small lines ----
const MIN = 60_000
const T = Date.parse('2026-11-30T10:30:00Z')
const point = (ago, net, commits) => ({
  timestamp: new Date(T - ago * MIN + 5000).toISOString(),
  metrics: { network: net == null ? {} : { received_bytes_per_sec: { avg: net }, sent_bytes_per_sec: { avg: 1 } }, work: commits == null ? {} : { commits_per_sec: { avg: commits } } },
})

test('the network is every node’s, added; a minute one of them did not report is left out', () => {
  const h = hourOf({ replicas: [{ timeSeries: [point(2, 10, 5), point(1, 20, 6), point(0, 30, 7)] }, { timeSeries: [point(2, 100, 5), point(0, 300, 9)] }, { timeSeries: [] }] })
  const of = (m, ago) => m.get(Math.floor((T - ago * MIN) / MIN))
  assert.equal(of(h.net, 2), 112)
  assert.equal(of(h.net, 1), undefined, 'it would read as a dip')
  assert.equal(of(h.net, 0), 332)
  assert.deepEqual([2, 1, 0].map((ago) => of(h.commits, ago)), [5, 6, 9], 'every node sees the same commits')
  assert.deepEqual(hourOf(null), { net: new Map(), commits: new Map() })
  assert.deepEqual(hourOf({ replicas: [{ timeSeries: [{ timestamp: 'x' }, null] }] }).net.size, 0)
})

test('a new reading is a minute more, and the hour stays an hour', () => {
  let h = { net: new Map(), commits: new Map() }
  const first = h
  for (let i = 0; i <= 70; i++) h = addReading(h, T + i * MIN, { net: i, commits: null })
  assert.equal(h.net.size, MINUTES)
  assert.equal(Math.min(...h.net.values()), 11)
  assert.equal(h.commits.size, 0, 'nothing known adds nothing')
  assert.equal(first.net.size, 0, 'the one it was given is as it was')
  assert.equal(newest(h), T + 70 * MIN)
  assert.equal(newest({ net: new Map(), commits: new Map() }), null)
  assert.equal(addReading(null, T, { net: 3 }).net.size, 1)
})

test('the line is the hour up to now, with its gaps, and needs a quarter of it', () => {
  const end = Math.floor(T / MIN)
  const some = [[end - 59, 1], [end - 10, 2], ...Array.from({ length: 12 }, (_, i) => [end - 30 + i, 4]), [end - 1, 3]]
  const line = lineOf(new Map(some), T)
  assert.equal(line.length, 59, 'what has not come yet is no gap')
  assert.deepEqual([line[0], line[1], line[49], line[58]], [1, null, 2, 3])
  assert.equal(some.length, 15)
  assert.deepEqual(lineOf(new Map(some.slice(1)), T), [], 'fourteen minutes are not enough')
  assert.deepEqual(lineOf(new Map([[end, 1]]), T), [])
  assert.deepEqual(lineOf(null, T), [])
})

// ---- you ----
test('the letter that stands for you is the first letter or number of your name, small', () => {
  const names = ['ada', 'Ada', '_ada', '"ada b"', '42nd', 'Émile', 'Ωmega', '李雷', '𐐀x']
  assert.deepEqual(names.map((n) => letterOf(n)), ['a', 'a', 'a', 'a', '4', 'é', 'ω', '李', '𐐨'])
  for (const none of ['', '...', null, undefined]) assert.equal(letterOf(none), '', 'a person stands for you')
})

test('the middle of a letter is the middle of its ink, right of its start and above its line', () => {
  const ink = (left, right, up, down) => inkMiddle({ actualBoundingBoxLeft: left, actualBoundingBoxRight: right, actualBoundingBoxAscent: up, actualBoundingBoxDescent: down })
  assert.deepEqual(ink(-1, 9, 8, 0), { x: 5, y: 4 }, 'an a: its ink starts 1 px after it does')
  assert.deepEqual(ink(-1, 3, 12, 0), { x: 2, y: 6 }, 'an l is tall: its middle is higher')
  assert.deepEqual(ink(2, 4, 12, 4), { x: 1, y: 4 }, 'a j starts before it does, and goes below its line')
})

// ---- search ----
const items = [
  { kind: 'page', label: 'Overview', icon: 'overview', to: '/' },
  { kind: 'page', label: 'Queues', icon: 'queues', to: '/queues' },
  { kind: 'queue', label: 'mail.orders', icon: 'queues', to: '/queues/mail.orders' },
  { kind: 'queue', label: 'reorders', icon: 'queues', to: '/queues/reorders' },
  { kind: 'queue', label: 'orders.eu', icon: 'queues', to: '/queues/orders.eu' },
  { kind: 'queue', label: 'orders', icon: 'queues', to: '/queues/orders' },
  { kind: 'group', label: 'billing', sub: 'on orders', icon: 'group', to: '/queues/orders' },
]
const found = (text) => findItems(items, text).map((g) => [g.title, g.rows.map((r) => r.label)])

test('with no words a search lists the pages', () => {
  assert.deepEqual(found(''), [['Pages', ['Overview', 'Queues']]])
  assert.deepEqual(found('   '), [['Pages', ['Overview', 'Queues']]])
})

test('the name itself comes first, then one that starts so, a word of it, and the rest', () => {
  assert.deepEqual(found('orders'), [
    ['Queues', ['orders', 'orders.eu', 'mail.orders', 'reorders']],
    ['Consumer groups', ['billing']],
  ])
  assert.deepEqual(found('ORDERS')[0][1][0], 'orders')
  assert.deepEqual(found('nothing here'), [])
})

test('every row has its place in the whole list, for the arrow keys', () => {
  const rows = findItems(items, 'o').flatMap((g) => g.rows)
  assert.deepEqual(rows.map((r) => r.i), rows.map((_, i) => i))
})

test('a long list is cut, and what may be an id can always be looked up, last', () => {
  const many = Array.from({ length: 30 }, (_, i) => ({ kind: 'queue', label: `job-${i}`, icon: 'queues', to: `/queues/job-${i}` }))
  const groups = findItems(many, 'job-1')
  assert.equal(groups[0].rows.length, 10)
  assert.equal(groups[1].title, 'Look it up')
  assert.deepEqual(groups[1].rows.map((r) => r.to.path), ['/entities', '/queues'])
  assert.equal(groups[1].rows[0].to.query.name, 'job-1')
  assert.equal(groups[1].rows[1].to.query.mtx, 'job-1')
  assert.equal(new Set(groups.flatMap((g) => g.rows).map((r) => `${r.kind} ${r.label}`)).size, 12, 'no two rows are the same')
})

test('what may be an id: digits or a long word, and no spaces', () => {
  for (const id of ['A-1177', 'order-9137', 'x'.repeat(20), ' 123 ']) assert.equal(looksLikeId(id), true, id)
  for (const not of ['', 'orders', '12', 'order 9137', 'a b c 1']) assert.equal(looksLikeId(not), false, not)
})
