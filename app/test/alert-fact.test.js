// What needs you, in one fact each (src/console/alertFact.js). A count is only
// ever said with its own time.
import { test } from 'node:test'
import assert from 'node:assert/strict'

import { acksFact, cellFact, everyAckFact, failingRun, feedFact, lagFact, readerFact, spreadOver } from '../src/console/alertFact.js'

const MIN = 60_000
const T = Date.parse('2026-12-01T18:00:00Z')
/** An hour of minutes, none failed but these: { minute: failed }. The last minute is not over. */
function hour(failed = {}) {
  const minutes = Array.from({ length: 60 }, (_, i) => failed[i] ?? 0)
  return [minutes, minutes.map((_, i) => T + i * MIN)]
}
const at = (i) => T + i * MIN

test('failures that came and went are counted for the hour, never since the last of them', () => {
  // Retries every 15 minutes: 24 in the hour, 6 of them in the run that goes on now.
  const run = failingRun(...hour({ 11: 6, 26: 6, 41: 4, 42: 2, 56: 6 }))
  assert.deepEqual(run, { ms: at(56), failed: 6, older: false })
  assert.equal(acksFact({ ackFailed: 24, ackSuccess: 0 }, run, '19:52'), 'All 24 acks failed in the last hour')
  assert.equal(acksFact({ ackFailed: 24, ackSuccess: 216 }, run, '19:52'), '24 of 240 acks failed in the last hour')
})

test('when every failure of the hour came since it began, it says since when, and how many since then', () => {
  const run = failingRun(...hour({ 45: 100, 46: 150, 48: 150, 58: 90, 59: 10 }))
  assert.deepEqual(failingRun(...hour({ 45: 100, 46: 150 })), null, 'it is over')
  assert.deepEqual(run, { ms: at(58), failed: 100, older: false }, 'ten quiet minutes part two runs')
  const one = failingRun(...hour(Object.fromEntries(Array.from({ length: 15 }, (_, i) => [45 + i, i % 3 ? 0 : 100]))))
  assert.deepEqual(one, { ms: at(45), failed: 500, older: false }, 'up to two quiet minutes do not')
  assert.equal(acksFact({ ackFailed: 500, ackSuccess: 5000 }, one, '19:45'), '500 acks failed since 19:45')
  assert.equal(acksFact({ ackFailed: 501, ackSuccess: 5000 }, one, '19:45'), '501 of 5,501 acks failed in the last hour', 'one came before it')
})

test('a run that began before the hour has no start to say', () => {
  const run = failingRun(...hour(Object.fromEntries(Array.from({ length: 60 }, (_, i) => [i, 2]))))
  assert.deepEqual(run, { ms: at(0), failed: 120, older: true })
  assert.equal(acksFact({ ackFailed: 120, ackSuccess: 120 }, run, '19:00'), '120 of 240 acks failed in the last hour')
  // The hour's first minutes were not measured: it reaches the first that was.
  const [minutes, buckets] = hour({ 20: 1, 21: 1, 22: 1 })
  const late = minutes.map((v, i) => (i < 20 ? null : i > 22 ? 1 : v))
  assert.equal(failingRun(late, buckets).older, true)
})

test('a run still goes on up to three whole quiet minutes after its last failure, and the minute not over yet is added to it', () => {
  assert.equal(failingRun(...hour({ 54: 3 })), null)
  assert.equal(failingRun(...hour({ 55: 3 }))?.ms, at(55))
  assert.equal(failingRun(...hour({ 57: 3, 59: 4 }))?.failed, 7)
  assert.equal(failingRun(...hour({ 59: 4 })), null, 'a minute that is not over says nothing alone')
  for (const none of [[], null, undefined, [null, null]]) assert.equal(failingRun(none, []), null)
})

test('acks with no count still say so, and one is one', () => {
  assert.equal(acksFact(null), 'Its acks are failing')
  assert.equal(acksFact({ ackFailed: 1, ackSuccess: 0 }), 'Its only ack failed in the last hour')
  assert.equal(acksFact({ ackFailed: 1, ackSuccess: 9 }, { ms: 0, failed: 1, older: false }, '19:45'), '1 ack failed since 19:45')
  assert.equal(acksFact({ ackFailed: 1204, ackSuccess: 23106 }), '1,204 of 24,310 acks failed in the last hour')
  assert.equal(everyAckFact({ failed: 412, succeeded: 8898, queues: 7 }), '412 of 9,310 failed in the last hour, over 7 queues')
})

test('what waits says how long, and which way it goes when that is known', () => {
  assert.equal(lagFact({ pending: 12840, lag: 2520, inS: 7.5, outS: 0 }), '12,840 waiting, the oldest for 42 min, and growing')
  assert.equal(lagFact({ pending: 1850, lag: 640, inS: 1, outS: 2.2 }), '1,850 waiting, the oldest for 11 min, and shrinking')
  assert.equal(lagFact({ pending: 412, lag: 1500, inS: 0.28, outS: 0.28 }), '412 waiting, the oldest for 25 min')
  for (const unknown of [{}, { inS: 1 }, { outS: 1 }, { inS: null, outS: 2 }]) {
    assert.equal(lagFact({ pending: 412, lag: 1500, ...unknown }), '412 waiting, the oldest for 25 min')
  }
})

test('what nothing reads says so', () => {
  assert.equal(readerFact({ pending: 1204 }), '1,204 waiting, and nothing reads them')
  assert.equal(readerFact({ pending: 1 }), '1 waiting, and nothing reads it')
  assert.equal(readerFact({ pending: 30, unread: 30 }), '30 waiting on partitions that nothing reads')
  assert.equal(feedFact(3, 1), '3 waiting, and its feed stream is not running')
  assert.equal(feedFact(3, 2), '3 waiting, and its 2 feed streams are not running')
})

test('a cluster’s reason does not say its name again', () => {
  assert.equal(cellFact({ words: 'queen-1 is short of memory', why: 'Memory 92% of its limit' }), 'Memory 92% of its limit')
  assert.equal(cellFact({ words: 'No quorum', why: 'No quorum: 1 of 3 voters answer' }), '1 of 3 voters answer')
  assert.equal(cellFact({ words: 'No leader', why: 'No leader: an election is running' }), 'An election is running')
})

test('what waits is spread over the partitions that hold some of it, not over every one that was read', () => {
  const read = (holding, of) => Array.from({ length: of }, (_, i) => ({ pending: i < holding ? 2 : 0 }))
  assert.equal(spreadOver(read(14, 50), 50), '14 partitions', 'the other 36 are empty')
  assert.equal(spreadOver(read(6, 6), 50), '6 partitions', 'the queue has only six')
  assert.equal(spreadOver(read(50, 50), 50), '50 partitions or more', 'the read stopped at 50')
})
