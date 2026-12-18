// The cluster of sub-clusters as the console reads it (src/console/cluster/
// catalog.js): the answer of GET /api/v1/cluster, the `group` fallback, what
// needs a person, the tabs' counts, and where each namespace lives. Made-up
// names only.
import { test } from 'node:test'
import assert from 'node:assert/strict'

import { ApiError } from '../src/api/errors.js'
import {
  catalogTabs, clusterNeeds, failedMoves, isNoCatalog, isRunning, namesText, nsLabel, placesOf, readCluster, scName, scNeeds, subClusterOf,
} from '../src/console/cluster/catalog.js'
import { NOW, iso, move, node, payload, sub } from './fixtures/catalog.js'

test('the answer is read as the views read it: lists, numbers, times, and null for what is no answer', () => {
  assert.equal(readCluster(null), null)
  assert.equal(readCluster('<html>'), null)
  const c = readCluster(payload({ moves: [move('m-1')] }))
  assert.equal(c.version, 1287)
  assert.equal(c.at, NOW)
  assert.deepEqual(c.catalog, { members: ['queen-0-0', 'queen-0-1', 'queen-0-2'], leader: 'queen-0-1', hasMajority: true })
  assert.equal(c.subClusters.length, 3)
  assert.equal(c.nodes[3].subCluster, 1)
  assert.equal(c.moves[0].started, NOW - 600_000)
  assert.equal(c.moves[0].ended, null)
  // a part that is missing is empty, not an error
  const bare = readCluster({ catalogVersion: 2 })
  assert.deepEqual([bare.nodes, bare.subClusters, bare.namespaces.shown, bare.pairs, bare.moves, bare.advice], [[], [], [], [], [], []])
  assert.equal(bare.catalog.hasMajority, true, 'a majority nobody denied is not an alarm')
  assert.equal(bare.totals.nodes, null, 'unknown is null, never 0')
})

test('a sub-cluster is read from `subCluster`, then from `group` until the rename', () => {
  assert.equal(subClusterOf({ subCluster: 2, group: 5 }), 2)
  assert.equal(subClusterOf({ group: 5 }), 5)
  assert.equal(subClusterOf({ subCluster: 0 }), 0, 'sub-cluster 0 is a number, not nothing')
  assert.equal(subClusterOf({}), null)
  assert.equal(subClusterOf(null), null)
  const c = readCluster({
    nodes: [{ name: 'queen-1-0', group: 1 }],
    groups: [{ group: 1, nodes: ['queen-1-0'], leader: 'queen-1-0' }],
    namespaces: { total: 1, shown: [{ tenant: '', name: 'billing', group: 1 }] },
    pairs: [{ tenant: '', a: 'billing', b: 'ledger', sameGroup: true, stepsPerSecond: 3 }],
    totals: { groups: 1 },
  })
  assert.equal(c.nodes[0].subCluster, 1)
  assert.deepEqual(c.subClusters.map((s) => s.id), [1])
  assert.equal(c.namespaces.shown[0].subCluster, 1)
  assert.equal(c.pairs[0].sameSubCluster, true)
  assert.equal(c.totals.subClusters, 1)
})

test('no catalog: a 404 of any kind hides the views; any other failure is a failure', () => {
  assert.equal(isNoCatalog(new ApiError('no catalog', { status: 404, code: 'no_catalog' })), true)
  assert.equal(isNoCatalog(new ApiError('Not Found', { status: 404 })), true, 'a broker without the route')
  assert.equal(isNoCatalog(new ApiError('blocked', { status: 404, code: 'route_blocked' })), true)
  assert.equal(isNoCatalog(new ApiError('html', { status: 200, code: 'not_an_api_response' })), true)
  assert.equal(isNoCatalog(new ApiError('boom', { status: 500 })), false)
  assert.equal(isNoCatalog(new ApiError('down', { status: 0 })), false)
  assert.equal(isNoCatalog(null), false)
})

test('names in words: a sub-cluster by its number, the default namespace as the queues with none', () => {
  assert.equal(scName(2), 'sub-cluster 2')
  assert.equal(scName(0, true), 'Sub-cluster 0')
  assert.equal(scName(null), '–')
  assert.equal(nsLabel(''), 'no namespace')
  assert.equal(nsLabel('billing'), 'billing')
  assert.equal(namesText(['billing']), 'billing')
  assert.equal(namesText(['billing', 'ledger']), 'billing and ledger')
  assert.equal(namesText(['a', 'b', 'c']), 'a, b and c')
  assert.equal(namesText(['a', 'b', 'c', 'd']), 'a, b and 2 more')
  assert.equal(namesText(['']), 'no namespace')
})

test('a calm cluster needs nobody', () => {
  const c = readCluster(payload())
  assert.deepEqual(clusterNeeds(c, { now: NOW }), [])
  assert.deepEqual(catalogTabs(c), { subclusters: {}, namespaces: {}, moves: {} })
})

test('a sub-cluster without a leader needs a person, and says whether its nodes report', () => {
  const nodes = payload().nodes.map((n) => (n.name === 'queen-2-1' || n.name === 'queen-2-2' ? { ...n, state: 'notReporting', reportedAt: iso(180_000) } : n))
  const c = readCluster(payload({ nodes, subClusters: [sub(0), sub(1), sub(2, { leader: null })] }))
  const needs = clusterNeeds(c, { now: NOW })
  assert.deepEqual(needs.map((x) => x.key), ['sc:2:leader', 'node:queen-2-1:silent', 'node:queen-2-2:silent'])
  assert.equal(needs[0].title, 'Sub-cluster 2 has no leader')
  assert.match(needs[0].why, /^2 of its 3 nodes are not reporting\./)
  assert.deepEqual([needs[0].tab, needs[0].open], ['subclusters', { sc: '2' }])
  assert.equal(needs[1].title, 'queen-2-1 is not reporting')
  assert.equal(needs[1].why, 'Its last report was 3 min ago. It is in sub-cluster 2.')
  assert.deepEqual([needs[1].tab, needs[1].open], ['nodes', { node: 'queen-2-1' }])
  assert.ok(needs.every((x) => x.sev === 'bad'))
  // its nodes all report, and none leads
  const quiet = clusterNeeds(readCluster(payload({ subClusters: [sub(0), sub(1, { leader: null })] })), { now: NOW })
  assert.equal(quiet[0].why, 'Its 3 nodes report, but none leads. Its namespaces take no writes until one does.')
  // a sub-cluster of one node
  const one = clusterNeeds(readCluster(payload({ subClusters: [sub(0), sub(3, { nodes: ['queen-3-0'], leader: null })], nodes: [node('queen-3-0', 3, { state: 'notReporting' })] })), { now: NOW })
  assert.match(one[0].why, /^Its one node is not reporting\./)
})

test('joining and retired sub-clusters are said in words: no leader there is not an alarm', () => {
  const c = readCluster(payload({ subClusters: [sub(0), sub(3, { state: 'joining', leader: null }), sub(4, { state: 'retired', leader: null })] }))
  assert.deepEqual(clusterNeeds(c, { now: NOW }), [])
  assert.equal(scNeeds(c.subClusters[1], c.nodes), false)
  assert.equal(scNeeds(c.subClusters[2], c.nodes), false)
})

test('a failed move needs a person until a later move of its namespaces settles it', () => {
  const failed = move('m-1', { step: 'failed', startedAt: iso(3_600_000), endedAt: iso(3_000_000), error: { code: 'pause_too_long', message: 'the pause would be about 14 s, over the 10 s limit' }, canCancel: false })
  let c = readCluster(payload({ moves: [failed] }))
  const needs = clusterNeeds(c, { now: NOW })
  assert.deepEqual(needs.map((x) => [x.key, x.title, x.why, x.tab]), [['move:m-1:failed', 'The move of billing failed', 'The pause would be about 14 s, over the 10 s limit.', 'moves']])
  assert.deepEqual(catalogTabs(c).moves, { n: 1, ring: true, title: 'A move failed' })
  // tried again: the later move settles it, done or not
  c = readCluster(payload({ moves: [move('m-2', { namespaces: ['billing', 'ledger'], startedAt: iso(60_000) }), failed] }))
  assert.deepEqual(failedMoves(c.moves), [])
  assert.deepEqual(clusterNeeds(c, { now: NOW }), [])
  // a move of another namespace does not
  c = readCluster(payload({ moves: [move('m-2', { namespaces: ['mail'], startedAt: iso(60_000) }), failed] }))
  assert.equal(failedMoves(c.moves).length, 1)
})

test('a catalog without a majority needs a person', () => {
  const c = readCluster(payload({ catalog: { members: ['queen-0-0', 'queen-0-1', 'queen-0-2'], leader: null, hasMajority: false } }))
  const needs = clusterNeeds(c, { now: NOW })
  assert.deepEqual(needs.map((x) => x.key), ['catalog:majority'])
  assert.match(needs[0].why, /Traffic goes on\./)
})

test('the tabs count what waits for a person: a ring for what needs one, advice counted quietly', () => {
  const advice = [{ id: 'a-1', kind: 'move', state: 'waiting' }, { id: 'a-2', kind: 'resize', state: 'waiting' }, { id: 'a-3', kind: 'move', state: 'dismissed' }]
  let c = readCluster(payload({ advice }))
  assert.deepEqual(catalogTabs(c).moves, { n: 2, ring: false, title: '2 pieces of advice wait' })
  c = readCluster(payload({ advice, moves: [move('m-1', { step: 'failed' })], subClusters: [sub(0), sub(1, { leader: null })] }))
  const tabs = catalogTabs(c)
  assert.deepEqual(tabs.moves, { n: 3, ring: true, title: 'A move failed, and 2 pieces of advice wait' })
  assert.deepEqual(tabs.subclusters, { n: 1, ring: true, title: 'A sub-cluster needs you' })
  assert.deepEqual(tabs.namespaces, {})
})

test('what is over and what runs', () => {
  for (const step of ['registered', 'copyingMessages', 'copyingRows', 'following', 'frozen', 'givenAway', 'taken']) assert.equal(isRunning({ step }), true, step)
  for (const step of ['keeping', 'cleaning', 'done', 'calledOff', 'failed']) assert.equal(isRunning({ step }), false, step)
})

test('where each namespace lives, for the pages that show namespaces', () => {
  const c = readCluster(payload({
    namespaces: { total: 4, shown: [{ tenant: '', name: 'billing', subCluster: 0 }, { tenant: 'lab', name: 'billing', subCluster: 2 }, { tenant: '', name: 'orders', subCluster: 1 }, { tenant: 'lab', name: 'trials', subCluster: 2 }] },
  }))
  const any = placesOf(c)
  assert.equal(any.get('orders'), 1)
  assert.equal(any.has('billing'), false, 'two tenants share the name: no guess')
  assert.equal(placesOf(c, 'lab').get('billing'), 2)
  assert.equal(placesOf(c, '').get('billing'), 0)
  assert.equal(placesOf(c, 'nobody').has('billing'), false, 'a tenant the answer does not name: as if none were said')
  assert.equal(placesOf(null).size, 0)
})
