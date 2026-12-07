// What every page shares: the time window that goes with you from page to
// page (src/router/keepWindow.js), the letter that stands for you
// (src/frame/you.js) and what a search finds (src/frame/searchItems.js).
import { test } from 'node:test'
import assert from 'node:assert/strict'
import { readdirSync, readFileSync } from 'node:fs'

import { ICONS } from '../src/ui/icons.js'
import { windowFor } from '../src/router/keepWindow.js'
import { findItems, looksLikeId } from '../src/frame/searchItems.js'
import { inkMiddle, letterOf } from '../src/frame/you.js'
import { frameEdges } from '../src/frame/frameEdges.js'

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

// ---- the page bar's tabs (one-column trial) ----
test("the page bar's tab slot stays in the page, so a page's tabs come back after a phone width", () => {
  // QTabs teleports into `.phead .htabs`, and a Teleport keeps the element it found. Made again
  // by a v-if after a phone width, the slot would be a new element and the tabs would stay in
  // the lost one: on every page, until a reload (seen 12-02 on 600 px and back to 1440).
  const read = (path) => readFileSync(new URL(`../src/${path}`, import.meta.url), 'utf8')
  assert.match(read('ui/QTabs.vue'), /<Teleport defer to="\.phead \.htabs"/)
  const slot = /<div [^>]*class="htabs"[^>]*\/>/.exec(read('frame/PageHead.vue'))
  assert.ok(slot, 'PageHead has the tab slot')
  assert.doesNotMatch(slot[0], /v-if/, 'the slot is hidden, never made again')
})

// ---- the lines that do not touch the frame (12-07) ----
test('a card says which of its sides lie on the frame: the top bar, the column, the window\'s edge, the page\'s end', () => {
  // 1470 x 836: the top bar ends at 48 (its line at 48), the column at 88
  const frame = { top: 48, left: 88, right: 1470, bottom: 836 }
  // the Overview: the main card over both rows, "In this cluster" beside it, Delay under that
  assert.equal(frameEdges({ top: 49, left: 88, right: 1009, bottom: 836 }, frame), 'top left bottom')
  assert.equal(frameEdges({ top: 49, left: 1010, right: 1470, bottom: 489 }, frame), 'top right')
  assert.equal(frameEdges({ top: 490, left: 1010, right: 1470, bottom: 836 }, frame), 'right bottom')
  // under a page's own bar: not on the top bar
  assert.equal(frameEdges({ top: 98, left: 88, right: 1009, bottom: 538 }, frame), 'left')
  // in the middle: none
  assert.equal(frameEdges({ top: 539, left: 549, right: 1009, bottom: 700 }, frame), '')
  // a page that scrolls: its end is the page's, not the window's
  assert.equal(frameEdges({ top: 1200, left: 88, right: 1470, bottom: 1610 }, { ...frame, bottom: 1610 }), 'left right bottom')
  assert.equal(frameEdges({ top: 1200, left: 88, right: 1470, bottom: 1610 }, { ...frame, bottom: 2400 }), 'left right')
  // a phone: no column, the screen's edge on both sides
  assert.equal(frameEdges({ top: 140, left: 0, right: 390, bottom: 600 }, { top: 52, left: 0, right: 390, bottom: 2000 }), 'left right')
  // a pixel off is still on it; three are not
  assert.equal(frameEdges({ top: 50, left: 90, right: 1468, bottom: 834 }, frame), 'top left right bottom')
  assert.equal(frameEdges({ top: 51, left: 91, right: 1467, bottom: 833 }, frame), '')
})

