// The Moves tab (src/console/cluster/moves.js): the words for each step, the
// rows in their order, a move's steps as a timeline, its detail, and the
// advice with its cost. Made-up names only.
import { test } from 'node:test'
import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'

import { readCluster } from '../src/console/cluster/catalog.js'
import { adviceRows, copiedOf, costWords, hhmm, moveDetail, moveRows, moveTimeline, movesAnswer, sentence, sizeOf, stepWords } from '../src/console/cluster/moves.js'
import { NOW, iso, move, payload } from './fixtures/catalog.js'

const GB = 1024 ** 3
const clock = (ms) => `@${new Date(ms).toISOString().slice(11, 16)}`
const one = (over) => readCluster(payload({ moves: [move('m-1', over)] })).moves[0]

test('where a move is, in the words the owner reads', () => {
  const at = (step, over = {}) => stepWords(one({ step, ...over }), { clock })
  assert.equal(at('registered'), 'starting')
  assert.equal(at('copyingMessages'), 'copying messages')
  assert.equal(at('copyingRows'), 'copying its state')
  assert.equal(at('copyingRows', { namespaces: ['billing', 'ledger'] }), 'copying their state')
  assert.equal(at('following'), 'following changes')
  assert.equal(at('frozen'), 'paused, last changes going over')
  assert.equal(at('givenAway'), 'switching')
  assert.equal(at('taken'), 'switching')
  assert.equal(at('keeping', { keepUntil: '2026-12-18T10:41:00.000Z' }), 'done, the old copy is kept until @10:41')
  assert.equal(at('keeping'), 'done, the old copy is kept')
  assert.equal(at('cleaning'), 'done, cleaning up')
  assert.equal(at('done'), 'done')
  assert.equal(at('calledOff'), 'called off, nothing changed')
  assert.equal(at('failed', { error: { code: 'pause_too_long', message: 'the pause would be about 14 s, over the 10 s limit.' } }), 'failed: the pause would be about 14 s, over the 10 s limit')
  assert.equal(at('failed'), 'failed')
  // the browser's own time by default
  const d = new Date(NOW)
  assert.equal(hhmm(NOW), `${String(d.getHours()).padStart(2, '0')}:${String(d.getMinutes()).padStart(2, '0')}`)
})

test('sizes in the unit of the total, and what a move copied', () => {
  assert.equal(sizeOf(1932735283, 2415919104), '1.8 of 2.3 GB')
  assert.equal(sizeOf(0, 12 * GB), '0 of 12 GB')
  assert.equal(sizeOf(512, 900), '512 of 900 B')
  assert.equal(sizeOf(null, null), '–')
  assert.equal(sizeOf(null, GB), '– of 1 GB')
  const got = copiedOf(one({ messages: { bytesCopied: GB, bytesTotal: 4 * GB }, rows: { copied: 31022, total: 31022, passes: 2, lastPassRows: 120 } }))
  assert.deepEqual(got, { messages: '1 of 4 GB', share: 0.25, rows: '31,022 of 31,022', passes: '2 passes, the last of 120 rows' })
  assert.deepEqual(copiedOf(one({})), { messages: '–', share: null, rows: '–', passes: '' }, 'unknown is a dash, never 0')
  assert.equal(copiedOf(one({ rows: { copied: 0, total: 9, passes: 0 } })).passes, '', 'no pass yet: nothing to say')
  assert.equal(copiedOf(one({ rows: { copied: 163, total: 109, passes: 2 } })).rows, '163 copied', 'copies past the first count')
})

test('the moves in rows: what runs first, then what ended, the newest first; a failure that needs a person', () => {
  const c = readCluster(payload({
    moves: [
      move('m-old', { step: 'done', startedAt: iso(9e6), endedAt: iso(8e6), pausedMs: 1200 }),
      // it runs, and started before another move ended: what runs still comes first
      move('m-run', { step: 'copyingMessages', startedAt: iso(5e6), messages: { bytesCopied: 1932735283, bytesTotal: 2415919104 } }),
      move('m-new', { step: 'keeping', startedAt: iso(3e6), endedAt: iso(1e6), pausedMs: 900, namespaces: ['mail'] }),
      move('m-bad', { step: 'failed', startedAt: iso(7e6), endedAt: iso(6e6), namespaces: ['audit'], error: { code: 'clock_skew', message: 'the clocks differ' } }),
    ],
  }))
  const rows = moveRows(c, { clock })
  assert.deepEqual(rows.map((r) => r.id), ['m-run', 'm-new', 'm-bad', 'm-old'])
  assert.deepEqual([rows[0].running, rows[0].copied, rows[0].route, rows[0].paused, rows[0].by], [true, '1.8 of 2.3 GB', '0 to 1', '–', 'by a person'])
  assert.equal(rows[0].progress, '', 'no row known, no pass: nothing under its messages')
  const progress = (rows) => moveRows(readCluster(payload({ moves: [move('m-f', { step: 'following', rows })] })))[0].progress
  assert.equal(progress({ copied: 18000, total: 18000, passes: 3, lastPassRows: 210 }), '18,000 rows, 3 passes')
  assert.equal(progress({ copied: 120, total: 18000, passes: 0 }), '120 of 18,000 rows')
  assert.equal(progress({ copied: 1, total: 1, passes: 1 }), '1 row, 1 pass')
  // Rows written during the copy are copied again: never "163 of 109".
  assert.equal(progress({ copied: 163, total: 109, passes: 2 }), '163 rows, 2 passes')
  assert.deepEqual([rows[2].needs, rows[2].failed, rows[2].words], [true, true, 'failed: the clocks differ'])
  assert.equal(rows[3].paused, '1.2 s')
  assert.equal(rows.filter((r) => r.needs).length, 1)
})

test('what the Moves tab says first', () => {
  const at = (moves = [], advice = []) => movesAnswer(readCluster(payload({ moves, advice })))
  assert.deepEqual(at(), { text: 'No move running' })
  assert.deepEqual(at([move('m-1')]), { text: 'One move running' })
  assert.deepEqual(at([move('m-1'), move('m-2', { from: 2, to: 3 })], [{ id: 'a-1', state: 'waiting' }]), { text: '2 moves running, and one piece of advice waits' })
  assert.deepEqual(at([], [{ id: 'a-1', state: 'waiting' }, { id: 'a-2', state: 'waiting' }]), { text: 'No move running, and 2 pieces of advice wait' })
  assert.deepEqual(at([move('m-1', { step: 'failed' })]), { needs: true, text: 'The move of billing failed' })
  // tried again since: the try says what it is, the failure no longer needs anyone
  assert.deepEqual(at([move('m-2', { startedAt: iso(60_000) }), move('m-1', { step: 'failed', startedAt: iso(3_600_000) })]), { text: 'One move running' })
  assert.equal(movesAnswer(null), null)
})

test('a move\'s steps as a timeline: where it is, with part 4b and without', () => {
  const t = moveTimeline(one({ step: 'following', rows: { copied: 10, total: 20, passes: 1 }, startedAt: iso(60_000) }))
  assert.deepEqual(t.map((x) => [x.key, x.state]), [
    ['registered', 'past'], ['copyingMessages', 'past'], ['copyingRows', 'past'], ['following', 'now'], ['frozen', 'next'],
    ['switch', 'next'], ['keeping', 'next'], ['cleaning', 'next'], ['done', 'next'],
  ])
  assert.equal(t[0].at, NOW - 60_000)
  assert.deepEqual(t.map((x) => x.words).slice(3, 6), ['following changes', 'paused, last changes going over', 'switching'])
  // before part 4b: no following, and the rows are copied while it is paused
  const early = moveTimeline(one({ step: 'copyingRows', frozenAt: iso(1000), rows: { copied: 5, total: 20 } }))
  assert.deepEqual(early.map((x) => [x.key, x.state]), [
    ['registered', 'past'], ['copyingMessages', 'past'], ['frozen', 'past'], ['copyingRows', 'now'], ['switch', 'next'], ['keeping', 'next'], ['cleaning', 'next'], ['done', 'next'],
  ])
  assert.equal(early[2].at, NOW - 1000)
  // both names of the switch are one step
  assert.equal(moveTimeline(one({ step: 'taken' })).find((x) => x.state === 'now').key, 'switch')
  // kept, then done
  const kept = moveTimeline(one({ step: 'keeping', keepUntil: '2026-12-18T10:41:00.000Z' }))
  assert.equal(kept.find((x) => x.state === 'now').until, Date.parse('2026-12-18T10:41:00.000Z'))
  const done = moveTimeline(one({ step: 'done', endedAt: iso(0) }))
  assert.ok(done.every((x) => x.state === 'past'), 'done is the last step, and it is behind it')
  assert.deepEqual(done.filter((x) => x.at != null).map((x) => [x.key, x.at]), [['registered', NOW - 600_000], ['switch', NOW]], 'it ended at its switch')
  assert.equal(moveTimeline(one({ step: 'keeping', endedAt: iso(0) })).find((x) => x.key === 'done').at, null, 'what is to come has no time')
})

test('a move that stopped shows the steps its numbers prove, then how it ended', () => {
  const failed = moveTimeline(one({ step: 'failed', messages: { bytesCopied: GB, bytesTotal: GB }, endedAt: iso(0), error: { code: 'pause_too_long', message: 'too long' } }))
  assert.deepEqual(failed.map((x) => [x.key, x.state, x.needs]), [['registered', 'past', false], ['copyingMessages', 'past', false], ['failed', 'end', true]])
  assert.equal(failed[2].words, 'failed: too long')
  assert.equal(failed[2].at, NOW)
  const off = moveTimeline(one({ step: 'calledOff', frozenAt: iso(5000), rows: {} }))
  assert.deepEqual(off.map((x) => [x.key, x.state]), [['registered', 'past'], ['copyingMessages', 'past'], ['frozen', 'past'], ['calledOff', 'end']])
  assert.equal(off[3].words, 'called off, nothing changed')
  assert.equal(off[3].needs, false)
})

test('a move in full: what it says at each step, its facts, and what can be done to it', () => {
  const say = (over) => moveDetail(one(over), { clock, when: clock }).says
  assert.deepEqual(say({ step: 'copyingMessages', messages: { bytesCopied: GB, bytesTotal: 2 * GB } }), { text: 'It is copying the messages of billing to sub-cluster 1 while clients keep working: 1 of 2 GB so far.' })
  assert.deepEqual(say({ step: 'frozen', freezeDeadlineAt: '2026-12-18T09:01:00.000Z' }), { text: 'It is paused while the last changes to billing go over, until @09:01 at the latest. Reads still work.' })
  assert.deepEqual(say({ step: 'keeping', pausedMs: 1400, keepUntil: '2026-12-18T10:41:00.000Z' }), { text: 'Done: billing lives in sub-cluster 1, after a pause of 1.4 s. The old copy is kept until @10:41: until then it can be undone.' })
  assert.deepEqual(say({ step: 'failed', error: { code: 'x', message: 'it broke.' } }), { needs: true, text: 'It failed: it broke. Nothing changed for clients.' })
  assert.deepEqual(say({ step: 'calledOff' }), { text: 'It was called off: nothing changed for clients, and billing stayed in sub-cluster 0.' })
  const d = moveDetail(one({ step: 'keeping', canUndo: true, canCancel: false, keepUntil: '2026-12-18T10:41:00.000Z', estimatedPauseMs: 1800, pausedMs: 1400, endedAt: iso(0), startedBy: 'advice', tenant: 'lab' }), { clock, when: clock })
  assert.deepEqual(d.facts.map(([k]) => k), ['Namespaces', 'Tenant', 'From', 'To', 'Started', 'Ended', 'Pause, estimated', 'Paused', 'Old copy kept'])
  assert.match(d.facts.find(([k]) => k === 'Started')[1], /, on advice$/)
  assert.deepEqual([d.canCancel, d.canUndo, d.until], [false, true, Date.parse('2026-12-18T10:41:00.000Z')])
  assert.equal(moveDetail(null), null)
})

test('a piece of advice: its cost in words, the waiting ones first, the others quietly', () => {
  assert.deepEqual(costWords({ bytesToCopy: 12 * GB, pauseMs: 2000, estimatedSeconds: 210, crossStepsPerSecondDelta: 0 }), ['12 GB to copy', 'a pause of about 2 s', 'no step would start or stop crossing', 'about 4 min'])
  assert.deepEqual(costWords({ crossStepsPerSecondDelta: 3.5 }), ['3.50 steps a second would start crossing'])
  assert.deepEqual(costWords({ crossStepsPerSecondDelta: -14 }), ['14.0 steps a second would stop crossing'])
  assert.deepEqual(costWords(null), [])
  assert.equal(sentence('queen-1-2 has used 7.4 of its 8 cores for 10 minutes'), 'queen-1-2 has used 7.4 of its 8 cores for 10 minutes.')
  assert.equal(sentence('Done.'), 'Done.')
  assert.equal(sentence(''), '')
  const c = readCluster(payload({
    advice: [
      { id: 'a-1', kind: 'move', what: 'Move analytics from sub-cluster 1 to sub-cluster 2', why: 'queen-1-2 has used 7.4 of its 8 cores for 10 minutes', move: { tenant: '', namespaces: ['analytics'], from: 1, to: 2 }, cost: { bytesToCopy: 12 * GB, pauseMs: 2000, estimatedSeconds: 210, crossStepsPerSecondDelta: 0 }, after: 'queen-1-2 at about 5.2 cores', state: 'waiting', createdAt: iso(30_000) },
      { id: 'a-2', kind: 'resize', what: 'Give sub-cluster 0 bigger machines', why: 'what it holds must stay together', move: null, cost: null, after: '', state: 'waiting', createdAt: iso(10_000) },
      { id: 'a-3', kind: 'move', what: 'Move mail', why: 'x', state: 'dismissed', createdAt: iso(9e6), endedAt: '2026-12-18T08:12:00.000Z' },
      { id: 'a-4', kind: 'move', what: 'Move audit', why: 'y', state: 'expired', createdAt: iso(8e6), endedAt: iso(7e6) },
    ],
  }))
  const a = adviceRows(c, { clock })
  assert.deepEqual(a.waiting.map((x) => [x.id, x.resize]), [['a-2', true], ['a-1', false]], 'the newest first')
  assert.deepEqual(a.waiting[1].cost, ['12 GB to copy', 'a pause of about 2 s', 'no step would start or stop crossing', 'about 4 min'])
  assert.deepEqual(a.earlier.map((x) => [x.id, x.ended]), [['a-3', 'dismissed at @08:12'], ['a-4', 'no longer needed']])
})

test('no word of Raft\'s own where a plain one does, and no coined name for the unit', () => {
  const files = ['catalog.js', 'catalogRows.js', 'moves.js', 'refusals.js'].map((f) => readFileSync(new URL(`../src/console/cluster/${f}`, import.meta.url), 'utf8'))
  const said = files.map((s) => [...s.matchAll(/(['`])((?:(?!\1).)*)\1/g)].map((m) => m[2]).join('\n')).join('\n')
  for (const word of [/quorum/i, /learner/i, /\bepoch/i, /fencing/i, /\bcell\b/i, /\bgroup \d/i]) assert.doesNotMatch(said, word)
})
