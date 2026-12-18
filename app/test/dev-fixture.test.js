// The dev fixture of the cluster API (dev/cluster): each state says what it
// promises, the changes change it, and it refuses what a broker refuses, with
// the contract's codes. A fixed clock moves a started move through its steps.
import { test } from 'node:test'
import assert from 'node:assert/strict'

import { STATES, createFixture } from '../dev/cluster/fixture.js'
import { clusterNeeds, readCluster } from '../src/console/cluster/catalog.js'
import { namespaceRows, subClusterRows } from '../src/console/cluster/catalogRows.js'
import { moveRows } from '../src/console/cluster/moves.js'

const T0 = Date.parse('2026-12-18T09:00:00.000Z')
function at(state) {
  const clock = { t: T0 }
  const fx = createFixture(state, { now: () => clock.t })
  const ask = (method, path, body = null, query = {}) => fx.handle({ method, path, body, query })
  const read = () => readCluster(ask('GET', '/api/v1/cluster').body)
  return { fx, clock, ask, read }
}

test('every state builds, and reads as the console reads it', () => {
  assert.deepEqual(STATES, ['calm', 'moving', 'advice', 'joining', 'trouble', 'single', 'none'])
  for (const s of STATES.filter((x) => x !== 'none')) {
    const c = at(s).read()
    assert.ok(c && c.subClusters.length >= 3 && c.nodes.length >= 7, s)
    assert.ok(subClusterRows(c).length && namespaceRows(c).length, s)
    moveRows(c)
  }
  assert.throws(() => createFixture('stormy'), /the states are calm, moving/)
})

test('none: no catalog, and the namespaces as they are today go to the broker', () => {
  const { ask } = at('none')
  for (const path of ['/api/v1/cluster', '/api/v1/cluster/history', '/api/v1/cluster/moves', '/api/v1/cluster/advice', '/api/v1/cluster/sub-clusters']) {
    assert.deepEqual([ask('GET', path).status, ask('GET', path).body.code], [404, 'no_catalog'], path)
  }
  assert.equal(ask('PUT', '/api/v1/namespaces/billing', { subCluster: 1 }).body.code, 'no_catalog')
  assert.equal(ask('GET', '/api/v1/namespaces'), null, 'not the fixture\'s: the broker answers')
  assert.equal(ask('GET', '/api/v1/queues'), null)
})

test('each state is what it says', () => {
  const calm = at('calm').read()
  assert.deepEqual(clusterNeeds(calm), [])
  assert.deepEqual(calm.moves.map((m) => [m.step, m.canUndo]), [['keeping', true], ['done', false]])
  assert.equal(new Set(calm.namespaces.shown.map((x) => x.tenant)).size, 2, 'two tenants')

  const moving = at('moving').read()
  assert.deepEqual(moving.moves.filter((m) => m.canCancel).map((m) => m.step).sort(), ['copyingMessages', 'following'])
  assert.equal(moving.subClusters.length, 4)
  assert.deepEqual([moving.namespaces.rest.count, moving.namespaces.total], [12, moving.namespaces.shown.length + 12], 'the answer left some out')

  const advice = at('advice').read()
  assert.deepEqual(advice.advice.map((a) => [a.kind, a.state]), [['move', 'waiting'], ['resize', 'waiting'], ['move', 'dismissed']])

  const joining = at('joining').read()
  assert.equal(joining.subClusters.find((s) => s.id === 3).state, 'joining')

  const trouble = at('trouble').read()
  assert.deepEqual(clusterNeeds(trouble, { now: T0 }).map((x) => x.key), ['sc:2:leader', 'node:queen-2-1:silent', 'node:queen-2-2:silent', 'move:m-01JFA2W8KD:failed'])
  const s2 = trouble.subClusters.find((s) => s.id === 2)
  assert.equal(s2.pushPerSecond, null, 'without a leader its rates are unknown, not 0')

  const single = at('single').read()
  const one = single.subClusters.find((s) => s.nodes.length === 1)
  assert.deepEqual([one.id, one.crossSteps], [2, false])
})

test('a move started here goes through its steps, then keeps the old copy for an undo', () => {
  const { ask, read, clock } = at('calm')
  const started = ask('POST', '/api/v1/cluster/moves', { tenant: '', namespaces: ['shop', 'orders'], to: 2 })
  assert.equal(started.status, 201)
  const id = started.body.id
  const step = () => read().moves.find((m) => m.id === id)
  assert.equal(step().step, 'registered')
  assert.equal(read().namespaces.shown.find((x) => x.name === 'shop').move, id)
  clock.t += 13_000
  assert.equal(step().step, 'copyingMessages')
  assert.ok(step().messages.bytesCopied > 0)
  clock.t += 20_000
  assert.equal(step().step, 'following')
  clock.t += 5_000
  assert.equal(step().step, 'frozen')
  // past the point of return: no cancel
  clock.t += 2_500
  assert.equal(ask('POST', `/api/v1/cluster/moves/${id}/cancel`).body.code, 'move_given_away')
  clock.t += 5_000
  const m = step()
  assert.deepEqual([m.step, m.canUndo, m.canCancel], ['keeping', true, false])
  assert.equal(read().namespaces.shown.find((x) => x.name === 'orders').subCluster, 2)
  // the undo is a move back
  const back = ask('POST', `/api/v1/cluster/moves/${id}/undo`)
  assert.equal(back.status, 201)
  assert.equal(read().moves.find((x) => x.id === back.body.id).to, 1)
  assert.equal(ask('POST', `/api/v1/cluster/moves/${id}/undo`).body.code, 'move_not_kept')
})

test('a cancel before the switch: nothing changed', () => {
  const { ask, read } = at('moving')
  const off = ask('POST', '/api/v1/cluster/moves/m-01JFAB3K9Q/cancel')
  assert.deepEqual([off.status, off.body.step], [200, 'calledOff'])
  assert.equal(read().namespaces.shown.find((x) => x.name === 'analytics').move, null)
})

test('it refuses what a broker refuses, with the contract\'s codes', () => {
  const { ask } = at('moving')
  const start = (namespaces, to) => ask('POST', '/api/v1/cluster/moves', { tenant: '', namespaces, to }).body
  assert.equal(start(['billing'], 0).code, 'same_sub_cluster')
  assert.equal(start(['billing'], 9).code, 'unknown_sub_cluster')
  assert.equal(start(['nothing'], 1).code, 'unknown_namespace')
  const busy = start(['billing'], 1)
  assert.deepEqual([busy.code, busy.move], ['move_running', 'm-01JFAB3K9Q'])
  const { ask: ask2 } = at('calm')
  const start2 = (namespaces, to) => ask2('POST', '/api/v1/cluster/moves', { tenant: '', namespaces, to }).body
  assert.deepEqual(start2(['orders'], 2).needs, ['shop.checkout', 'orders.placed'])
  assert.deepEqual([start2(['search'], 2).code, start2(['search'], 2).estimatedPauseMs], ['pause_too_long', 14200])
  assert.equal(start2(['ledger'], 2).code, 'clock_skew')
  assert.equal(start2(['audit'], 0).code, 'no_room')
  assert.equal(start2(['reports'], 0).code, 'version_too_old')
  const { ask: ask3 } = at('joining')
  assert.equal(ask3('POST', '/api/v1/cluster/moves', { tenant: '', namespaces: ['mail'], to: 3 }).body.code, 'sub_cluster_not_active')
})

test('advice: started once, dismissed once', () => {
  const { ask, read } = at('advice')
  const go = ask('POST', '/api/v1/cluster/advice/a-01JFAB7ZX2/start')
  assert.equal(go.status, 201)
  const a = read().advice.find((x) => x.id === 'a-01JFAB7ZX2')
  assert.deepEqual([a.state, a.startedMove], ['started', go.body.id])
  assert.equal(read().moves.find((m) => m.id === go.body.id).startedBy, 'advice')
  assert.equal(ask('POST', '/api/v1/cluster/advice/a-01JFAB7ZX2/start').body.code, 'advice_not_waiting')
  assert.equal(ask('POST', '/api/v1/cluster/advice/a-01JFAB9K4M/dismiss').body.state, 'dismissed')
  assert.equal(ask('POST', '/api/v1/cluster/advice/a-01JFAB9K4M/dismiss').body.code, 'advice_not_waiting')
})

test('a retire: refused while it owns something, done once it owns nothing', () => {
  const { ask, read } = at('joining')
  const full = ask('POST', '/api/v1/cluster/sub-clusters/1/retire')
  assert.equal(full.body.code, 'not_empty')
  assert.ok(full.body.namespaces.includes('orders'))
  const done = ask('POST', '/api/v1/cluster/sub-clusters/3/retire')
  assert.deepEqual([done.status, done.body.state], [200, 'retired'])
  assert.equal(read().subClusters.find((s) => s.id === 3).state, 'retired')
  const { ask: ask2 } = at('calm')
  // sub-cluster 0 holds the catalog: emptied by hand here, it is still refused
  assert.equal(ask2('POST', '/api/v1/cluster/sub-clusters/0/retire').body.code, 'not_empty')
})

test('a placement by number or "auto", and aliases', () => {
  const { ask, read } = at('calm')
  assert.equal(ask('PUT', '/api/v1/namespaces/billing', { subCluster: 0 }).status, 200, 'it lives there already')
  const placed = ask('PUT', '/api/v1/namespaces/mail', { subCluster: 1 })
  assert.equal(placed.status, 202)
  assert.equal(read().moves.find((m) => m.id === placed.body.move).startedBy, 'placement')
  // the most room is sub-cluster 0, where invoices lives: nothing to do
  assert.equal(ask('PUT', '/api/v1/namespaces/invoices', { subCluster: 'auto' }).status, 200)
  assert.equal(ask('PUT', '/api/v1/namespaces/', { subCluster: 1 }).body.code, 'is_home', 'the default namespace stays home')
  assert.deepEqual(ask('PUT', '/api/v1/namespaces/billing/aliases', { kv: ['billing-state'], locks: ['invoice-run'] }).body.aliases, { kv: ['billing-state'], locks: ['invoice-run'] })
  assert.equal(ask('PUT', '/api/v1/namespaces/billing/aliases', { kv: ['shared-state'] }).body.code, 'alias_elsewhere')
})
