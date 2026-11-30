// The settings document: what is read out of a stored value, which line wins,
// what a form may save, and that a save leaves alone what it does not know.

import { test } from 'node:test'
import assert from 'node:assert/strict'

import { LINES, QUEUE_FLAGS, QUEUE_LINES, LINE_META, readSettings, resolveLines, withDefaults, withQueue } from '../src/composables/settingsDoc.js'
import { THRESHOLDS } from '../src/composables/useSeverity.js'

test('every line that may be moved is a built-in line, and its pair exists', () => {
  for (const meta of LINES) {
    assert.equal(typeof THRESHOLDS[meta.key], 'number', meta.key)
    if (meta.below) assert.ok(LINE_META[meta.below], `${meta.key} → ${meta.below}`)
    if (meta.below) assert.ok(THRESHOLDS[meta.key] < THRESHOLDS[meta.below], meta.key)
  }
  // Per queue: what is judged with a queue in hand. The broker's lines are not.
  assert.deepEqual(QUEUE_LINES.map((m) => m.key), [
    'lagWarnSeconds', 'lagBadSeconds', 'inactiveAfterSeconds',
    'backlogWarnSeconds', 'backlogBadSeconds', 'ackWarnRate', 'ackBadRate',
  ])
  // The Kafka grace is a consumer-group line, listed with the two lag lines,
  // and no one's pair: a grace shorter or longer than either is a choice.
  assert.equal(LINE_META.inactiveAfterSeconds.group, 'Consumer lag')
  assert.equal(LINE_META.inactiveAfterSeconds.below, undefined)
  assert.ok(!LINES.some((m) => m.below === 'inactiveAfterSeconds'))
  assert.deepEqual(QUEUE_FLAGS.map((f) => f.key), ['noReaderOk'])
})

test('a queue line wins over the tenant line, which wins over the built-in one', () => {
  const s = readSettings({
    defaults: { lagWarnSeconds: 120, ackWarnRate: 0.02 },
    queues: { batch: { lagWarnSeconds: 900, lagBadSeconds: 3600 } },
  })
  const batch = resolveLines(THRESHOLDS, s, 'batch')
  assert.equal(batch.lagWarnSeconds, 900)
  assert.equal(batch.lagBadSeconds, 3600)
  assert.equal(batch.ackWarnRate, 0.02)
  const other = resolveLines(THRESHOLDS, s, 'orders')
  assert.equal(other.lagWarnSeconds, 120)
  assert.equal(other.lagBadSeconds, THRESHOLDS.lagBadSeconds)
  assert.equal(resolveLines(THRESHOLDS, s).lagWarnSeconds, 120)
  assert.equal(other.backlogWarnSeconds, THRESHOLDS.backlogWarnSeconds)
})

test('no document, or one that says nothing, changes nothing', () => {
  for (const raw of [undefined, null, {}, 'x', [], { defaults: null, queues: [] }]) {
    assert.deepEqual(resolveLines(THRESHOLDS, readSettings(raw), 'orders'), { ...THRESHOLDS })
  }
})

test('what the file cannot use is skipped, never guessed at', () => {
  const s = readSettings({
    defaults: { lagWarnSeconds: '120', lagBadSeconds: -5, ackWarnRate: 3, raftLagWarnEntries: 1, memWarnShare: 0.5 },
    queues: {
      a: { lagWarnSeconds: 1.5 },
      b: { lagBadSeconds: 900, memWarnShare: 0.5, noReaderOk: 'yes' },
      c: { noReaderOk: true },
      d: { noReaderOk: false },
      __proto__: { lagWarnSeconds: 7 },
    },
  })
  assert.deepEqual(s.defaults, { memWarnShare: 0.5 })
  // A broker line on a queue, a flag that is not `true`, a queue left with nothing: all skipped.
  assert.deepEqual([...s.queues], [['b', { lagBadSeconds: 900 }], ['c', { noReaderOk: true }]])
  assert.equal(resolveLines(THRESHOLDS, s, 'c').noReaderOk, true)
  assert.equal(resolveLines(THRESHOLDS, s, 'b').noReaderOk, undefined)
  assert.equal(resolveLines(THRESHOLDS, s).noReaderOk, undefined)
  assert.equal(resolveLines(THRESHOLDS, s, 'toString').lagWarnSeconds, THRESHOLDS.lagWarnSeconds)
})

test('a queue may be named like a property of Object', () => {
  const raw = withQueue(JSON.parse('{"queues":{"__proto__":{"lagWarnSeconds":7}}}'), 'constructor', { lagWarnSeconds: 9 })
  const s = readSettings(raw)
  assert.equal(resolveLines(THRESHOLDS, s, '__proto__').lagWarnSeconds, 7)
  assert.equal(resolveLines(THRESHOLDS, s, 'constructor').lagWarnSeconds, 9)
  assert.equal(resolveLines(THRESHOLDS, s, 'hasOwnProperty').lagWarnSeconds, THRESHOLDS.lagWarnSeconds)
})

test("a queue's flag is stored as true, and gone when it is not", () => {
  const on = withQueue({ queues: { a: { lagWarnSeconds: 900, noReaderOk: true } } }, 'a', { lagWarnSeconds: 900 })
  assert.deepEqual(on.queues.a, { lagWarnSeconds: 900 })
  const only = withQueue(undefined, 'archive', { noReaderOk: true })
  assert.deepEqual(only, { queues: { archive: { noReaderOk: true } } })
  assert.deepEqual(withQueue(only, 'archive', { noReaderOk: false }), { queues: {} })
})

test('the Kafka grace is read, merged and checked like any line, for the tenant or one queue', () => {
  const s = readSettings({
    defaults: { inactiveAfterSeconds: 1800 },
    queues: { nightly: { inactiveAfterSeconds: 7200 }, bad: { inactiveAfterSeconds: 90.5 } },
  })
  assert.equal(resolveLines(THRESHOLDS, s, 'nightly').inactiveAfterSeconds, 7200)
  assert.equal(resolveLines(THRESHOLDS, s, 'orders').inactiveAfterSeconds, 1800)
  assert.equal(resolveLines(THRESHOLDS, s, 'bad').inactiveAfterSeconds, 1800)
  assert.equal(resolveLines(THRESHOLDS, readSettings(null)).inactiveAfterSeconds, 900)
  assert.deepEqual(withQueue(undefined, 'nightly', { inactiveAfterSeconds: 7200 }), { queues: { nightly: { inactiveAfterSeconds: 7200 } } })
})

test('a save replaces the lines it knows and keeps everything else', () => {
  const stored = {
    note: 'kept',
    defaults: { lagWarnSeconds: 120, ackWarnRate: 0.02, somethingNewer: true },
    queues: { a: { lagWarnSeconds: 900, owner: 'ops' }, b: { lagBadSeconds: 600 } },
  }
  const d = withDefaults(stored, { lagWarnSeconds: 90 })
  assert.deepEqual(d.defaults, { somethingNewer: true, lagWarnSeconds: 90 })
  assert.equal(d.note, 'kept')
  assert.deepEqual(d.queues, stored.queues)

  const a = withQueue(stored, 'a', { lagBadSeconds: 3600 })
  assert.deepEqual(a.queues.a, { owner: 'ops', lagBadSeconds: 3600 })
  assert.deepEqual(a.queues.b, { lagBadSeconds: 600 })

  // No line left: the queue goes, unless it carries something of another writer's.
  assert.deepEqual(Object.keys(withQueue(stored, 'b', {}).queues), ['a'])
  assert.deepEqual(withQueue(stored, 'a', null).queues.a, { owner: 'ops' })
  // The first save, on a tenant with no document.
  assert.deepEqual(withQueue(undefined, 'q', { lagWarnSeconds: 5 }), { queues: { q: { lagWarnSeconds: 5 } } })
  assert.deepEqual(stored.queues.a, { lagWarnSeconds: 900, owner: 'ops' })
})
