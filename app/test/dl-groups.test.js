// The Dead letters tab lists a cause once, whichever queues it is in
// (src/console/deadletters/dlGroups.js), and what a replay or a discard takes.
import { test } from 'node:test'
import assert from 'node:assert/strict'

import { groupCauses, groupKey, lastHour, listedCauses, MINUTES, plan, replayChoices } from '../src/console/deadletters/dlGroups.js'
import { errorSignature } from '../src/console/deadletters/dlCauses.js'

const NOW = Date.parse('2026-11-30T12:00:00Z')
const ago = (min) => NOW - min * 60_000
const cause = (queue, text, o = {}) => ({ queue, text, key: `${queue}\u0000${text}`, count: 1, n: 1, exact: true, newest: ago(1), oldest: ago(100), full: text, groups: ['worker'], retries: [3], ...o })

test('the same error in two queues is one cause, with the most first', () => {
  const [g, ...rest] = groupCauses([
    cause('mail', 'timeout', { count: 2, newest: ago(5), oldest: ago(50), full: 'timeout after 30 s', groups: ['sender'] }),
    cause('orders', 'timeout', { count: 9, newest: ago(30), oldest: ago(90), full: 'timeout after 10 s', retries: [5, 3] }),
  ])
  assert.equal(rest.length, 0)
  assert.deepEqual(g.members.map((m) => m.queue), ['orders', 'mail'])
  assert.deepEqual([g.key, g.count, g.exact, g.newest, g.oldest], ['timeout', 11, true, ago(5), ago(90)])
  assert.equal(g.full, 'timeout after 30 s', 'the whole error of the newest one')
  assert.deepEqual([g.groups, g.retries], [['worker', 'sender'], [3, 5]])
})

test('what is not known to be the same stays apart', () => {
  const list = [
    cause('mail', '', { rest: true }), cause('orders', '', { rest: true }),
    cause('mail', '', { unknown: true, error: 'no answer' }), cause('orders', '', { unknown: true }),
    cause('mail', 'timeout'), cause('mail', 'Timeout'),
  ]
  const groups = groupCauses(list)
  assert.equal(groups.length, 6)
  assert.equal(new Set(groups.map((g) => g.key)).size, 6)
  assert.equal(groups.find((g) => g.unknown && g.members[0].queue === 'mail').error, 'no answer')
  assert.notEqual(groupKey(list[0]), groupKey(list[2]))
  // The keys of these begin with a space, which no error's fold does.
  assert.ok(errorSignature('  rest mail')[0] !== ' ' && groupKey(list[0])[0] === ' ')
})

test('a count is exact, and the oldest is known, only when every row of it was read', () => {
  const part = groupCauses([cause('mail', 'x'), cause('orders', 'x', { exact: false, oldest: ago(5) })])[0]
  assert.deepEqual([part.exact, part.oldest, part.count], [false, null, 2])
  const unsure = groupCauses([cause('mail', 'x'), cause('orders', 'x', { count: null })])[0]
  assert.deepEqual([unsure.exact, unsure.count], [false, 1])
  assert.equal(groupCauses([cause('mail', 'x', { count: null })])[0].count, null)
  assert.deepEqual(groupCauses(), [])
})

test('a queue whose dead letters of it are gone no longer counts for when it last happened', () => {
  const g = groupCauses([cause('mail', 'x', { gone: true, count: 0, newest: ago(1) }), cause('orders', 'x', { newest: ago(40) })])[0]
  assert.deepEqual([g.gone, g.newest], [false, ago(40)])
  assert.equal(groupCauses([cause('mail', 'x', { gone: true, count: 0 })])[0].gone, true)
})

test('the list: by its error or a queue, still arriving or stopped', () => {
  const groups = groupCauses([
    cause('mail', 'timeout', { full: 'timeout after 30 s' }),
    cause('orders', 'card declined', { newest: ago(600) }),
    cause('lost', '', { unknown: true, newest: null }),
  ])
  const names = (o) => listedCauses(groups, { now: NOW, ...o }).map((g) => g.members[0].queue)
  assert.deepEqual(names({}), ['mail', 'orders', 'lost'])
  assert.deepEqual(names({ show: 'now' }), ['mail'])
  assert.deepEqual(names({ show: 'stopped' }), ['orders'], 'one that was not read is not said to have stopped')
  assert.deepEqual(names({ find: ' AFTER 30 ' }), ['mail'])
  assert.deepEqual(names({ find: 'order' }), ['orders'])
  assert.deepEqual(names({ find: 'declined', show: 'now' }), [])
})

// ---- the hour ----
const dead = (min, errorMessage = 'timeout') => ({ failedAt: new Date(ago(min)).toISOString(), errorMessage })

test('the last hour a minute each, from the rows that were read', () => {
  const reads = new Map([
    ['mail', { messages: [dead(0.5), dead(1.5), dead(59.5), dead(61)], total: 4 }],
    ['orders', { messages: [dead(1.5, 'card declined'), { failedAt: 'never' }], total: 2 }],
  ])
  const h = lastHour(['mail', 'orders'], reads, { now: NOW })
  assert.equal(h.counts.length, MINUTES)
  assert.deepEqual([h.counts[59], h.counts[58], h.counts[0]], [1, 2, 1])
  assert.deepEqual([h.n, h.more, h.known], [4, false, true])
  // Only those of one cause.
  const one = lastHour(['mail', 'orders'], reads, { now: NOW, members: [cause('orders', errorSignature('card declined'))] })
  assert.deepEqual([one.n, one.counts[58]], [1, 1])
})

test('a queue read only in part makes it a lowest bound, and one not read yet makes it unknown', () => {
  const part = lastHour(['mail'], new Map([['mail', { messages: [dead(1), dead(2)], total: 900 }]]), { now: NOW })
  assert.deepEqual([part.n, part.more, part.known], [2, true, true])
  const old = lastHour(['mail'], new Map([['mail', { messages: [dead(1), dead(70)], total: 900 }]]), { now: NOW })
  assert.equal(old.more, false, 'what was not read is older than the hour')
  assert.equal(lastHour(['mail', 'orders'], new Map([['mail', { messages: [], total: 0 }]]), { now: NOW }).known, false)
  assert.equal(lastHour([], new Map(), { now: NOW }).n, 0)
})

// ---- which ones to replay, from the Actions menu ----
test('a replay is offered for what it can take: what stopped first, the newest first, then what still arrives', () => {
  const of = (text, o) => groupCauses([cause('mail', text, o)])[0]
  const list = [
    of('still', { newest: ago(0) }), of('stopped long ago', { newest: ago(600) }), of('stopped', { newest: ago(120) }),
    of('none left', { gone: true }), of('not counted', { dropped: true }), of('', { unknown: true }), of('nothing to take', { count: 0, n: 0 }),
  ]
  assert.deepEqual(replayChoices(list, { now: NOW }).map((g) => g.text), ['stopped', 'stopped long ago', 'still'])
  assert.deepEqual(list.map((g) => g.text)[0], 'still', 'the list it was given keeps its order')
  assert.deepEqual(replayChoices([], { now: NOW }), [])
})

// ---- what an action takes ----
test('a replay takes the newest of each queue, and never of one that could not be read', () => {
  const group = {
    members: [
      cause('mail', 'x', { single: true, count: 900, n: 200 }),
      cause('orders', 'x', { count: 40, n: 12 }),
      cause('rest', '', { single: true, rest: true, count: 40, n: 7 }),
      cause('gone', 'x', { gone: true }), cause('dropped', 'x', { dropped: true }), cause('unread', '', { unknown: true, count: 9 }),
      cause('none', 'x', { count: 0, n: 0 }),
    ],
  }
  assert.deepEqual(plan(group).map((p) => [p.queue, p.count, p.n, p.whole]), [
    ['mail', 900, 200, true], ['orders', 40, 12, false], ['rest', 40, 7, false],
  ])
  assert.equal(plan(group, { max: 10 })[0].n, 10)
  assert.deepEqual(plan(null), [])
})
