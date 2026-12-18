// What the cluster's routes refuse, as plain sentences
// (src/console/cluster/refusals.js): a move's start, a cancel, an undo, a
// piece of advice, a retire. The broker's envelope carries the code in
// `error`, the proxy's in `code`; both are read.
import { test } from 'node:test'
import assert from 'node:assert/strict'

import { ApiError } from '../src/api/errors.js'
import { refusalText } from '../src/console/cluster/refusals.js'

const refused = (status, body) => new ApiError(body.error || body.code, { status, code: body.code || null, body })
const ctx = { names: ['billing'], from: 0, to: 2 }

test('a move that cannot start says why, with what the broker named', () => {
  assert.equal(refusalText(refused(409, { code: 'move_running', error: 'busy', move: 'm-01JFAB3K9Q', subCluster: 2 }), ctx), 'Sub-cluster 2 already runs a move (m-01JFAB3K9Q): one at a time in a sub-cluster. Wait for it to end, or call it off.')
  assert.equal(refusalText(refused(409, { code: 'move_running', move: 'm-1' }), ctx), 'One of the two sub-clusters already runs a move (m-1): one at a time in a sub-cluster. Wait for it to end, or call it off.')
  assert.equal(refusalText(refused(422, { code: 'splits_a_route', needs: ['orders.paid', 'fulfil.picks'] }), ctx), 'A route would be split: orders.paid and fulfil.picks must move with billing. Move them together.')
  assert.equal(refusalText(refused(422, { code: 'splits_a_route', needs: ['orders.paid'] }), ctx), 'A route would be split: orders.paid must move with billing. Move it together.')
  assert.equal(refusalText(refused(409, { code: 'no_room' }), ctx), 'Sub-cluster 2 has no room for billing.')
  assert.equal(refusalText(refused(409, { code: 'pause_too_long', estimatedPauseMs: 14200, limitMs: 10000 }), ctx), 'The pause would be about 14 s, over the 10 s a move may pause a namespace. Nothing was paused.')
  assert.equal(refusalText(refused(409, { code: 'clock_skew', skewMs: 820 }), ctx), 'The clocks of the two leaders differ by 820 ms, more than the cluster allows. Try again once they agree.')
  assert.equal(refusalText(refused(409, { code: 'version_too_old', subCluster: 1 }), ctx), 'Sub-cluster 1 must be upgraded first: it does not read the version a move needs.')
  assert.equal(refusalText(refused(409, { code: 'version_too_old', group: 1 }), ctx), 'Sub-cluster 1 must be upgraded first: it does not read the version a move needs.', 'the `group` fallback')
  assert.equal(refusalText(refused(409, { code: 'same_sub_cluster' }), ctx), 'billing already lives in sub-cluster 2.')
  assert.equal(refusalText(refused(409, { code: 'sub_cluster_not_active' }), ctx), 'Sub-cluster 2 is not active: it is joining, or retired.')
  assert.equal(refusalText(refused(404, { code: 'unknown_namespace' }), ctx), 'There is no namespace called billing.')
  assert.equal(refusalText(refused(404, { code: 'unknown_sub_cluster' }), { to: 7 }), 'There is no sub-cluster 7.')
})

test('a cancel, an undo and a piece of advice that come too late', () => {
  assert.equal(refusalText(refused(409, { code: 'move_given_away' }), ctx), 'It is past the point of return: sub-cluster 2 owns billing now. Once it is done, it can be undone while the old copy is kept.')
  assert.equal(refusalText(refused(409, { code: 'move_not_kept' }), ctx), 'The old copy is no longer kept, so it cannot be undone. A new move can take it back.')
  assert.equal(refusalText(refused(409, { code: 'advice_not_waiting' })), 'This advice no longer waits: it was started or dismissed, or its reason went away.')
})

test('a sub-cluster that cannot be retired says what keeps it', () => {
  assert.equal(refusalText(refused(409, { code: 'not_empty', namespaces: ['billing', ''], holdsHistoryFor: [{ tenant: '', namespace: 'ledger', bytes: 1 }] }), { sc: 1 }),
    'It still owns billing and the default namespace, and it still holds old messages of ledger. Move them out first.')
  assert.equal(refusalText(refused(409, { code: 'not_empty', namespaces: [], holdsHistoryFor: [{ namespace: 'ledger' }] }), { sc: 1 }), 'It still holds old messages of ledger. Move those out first.')
  assert.equal(refusalText(refused(409, { code: 'holds_catalog' })), 'One of its nodes holds the catalog. Make another node a catalog member first.')
  assert.equal(refusalText(refused(409, { code: 'is_home' })), 'A tenant’s home is there: its default namespace lives in it, and a home does not move.')
})

test('the broker\'s own envelope (the code in `error`) is read too, and an unknown code says what the broker said', () => {
  const broker = new ApiError('pause_too_long', { status: 409, code: null, body: { error: 'pause_too_long', estimatedPauseMs: 3000, limitMs: 2000 } })
  assert.equal(refusalText(broker, ctx), 'The pause would be about 3 s, over the 2 s a move may pause a namespace. Nothing was paused.')
  assert.equal(refusalText(new ApiError('the target is on fire', { status: 409, code: 'something_new', body: { code: 'something_new', error: 'the target is on fire' } }), ctx), 'the target is on fire')
  assert.equal(refusalText(new ApiError('boom', { status: 500 }), ctx), 'Server error (HTTP 500)')
  assert.equal(refusalText(new ApiError('x', { status: 403, code: 'forbidden' }), ctx), 'Not permitted for your role on this cluster')
  assert.equal(refusalText(refused(409, { code: 'pause_too_long' }), ctx), 'The pause would be longer than a move may pause a namespace. Nothing was paused.', 'a refusal without its numbers')
})
