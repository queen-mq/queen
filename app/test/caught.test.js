// What the alert lines catch now (src/console/settings/caught.js): the same
// queues the Overview shows, each with the line it passed.
import { test } from 'node:test'
import assert from 'node:assert/strict'

import { caughtNow, SAYS, sayOf } from '../src/console/settings/caught.js'
import { LINE_META, QUEUE_FLAGS } from '../src/composables/settingsDoc.js'
import { THRESHOLDS } from '../src/composables/useSeverity.js'

const queue = (name, pending = 0) => ({ name, messages: { pending } })
const group = (queueName, lag, name = 'worker') => ({ name, queueName, maxTimeLag: lag, totalLag: lag ? 5 : 0 })
const now = (o) => caughtNow({ queues: [], groups: [], ops: null, raw: null, ...o })

test('while the queues or the groups are read, nothing is said', () => {
  assert.equal(now({ queues: null }), null)
  assert.equal(now({ groups: undefined }), null)
  assert.deepEqual(now({}), [])
})

test('a group past a line: which line, and how far behind', () => {
  const caught = now({
    queues: [queue('orders', 5), queue('mail', 5), queue('calm')],
    groups: [group('orders', THRESHOLDS.lagWarnSeconds + 1), group('mail', THRESHOLDS.lagBadSeconds + 60), group('calm', 1)],
  })
  assert.deepEqual(caught.map((c) => c.name), ['mail', 'orders'], 'the worst first')
  assert.deepEqual(caught.map((c) => c.line), ['A group is failing', 'A group needs you'])
  assert.match(caught[1].value, / behind$/)
  assert.deepEqual([caught[0].key, caught[0].mono], ['q:mail', true])
})

test('a queue with its own line says so, and the line', () => {
  const raw = { queues: { orders: { lagWarnSeconds: 10, lagBadSeconds: 7200 } } }
  const args = { queues: [queue('orders', 5), queue('mail', 5)], groups: [group('orders', 30), group('mail', 30)] }
  assert.deepEqual(now(args), [], 'under the lines of the cluster')
  const caught = now({ ...args, raw })
  assert.deepEqual(caught.map((c) => [c.name, c.line, c.value]), [['orders', 'Its own line, 10 s', '30 s behind']])
})

test('failed acks say their share; with no reader, how many wait', () => {
  const ops = new Map([['pay', { ackFailed: 14, ackSuccess: 986 }], ['ship', { ackFailed: THRESHOLDS.ackBadMinFailed, ackSuccess: THRESHOLDS.ackBadMinFailed }]])
  const caught = now({ queues: [queue('pay'), queue('ship'), queue('lost', 1200)], groups: [group('pay', 0), group('ship', 0)], ops })
  assert.deepEqual(caught.map((c) => [c.name, c.line, c.value]).sort(), [
    ['lost', 'Nothing reads it', '1,200 waiting'],
    ['pay', 'Failed acks need you', '1.4% of acks fail'],
    ['ship', 'Acks are failing', '50% of acks fail'],
  ])
})

test('a name with a slash still opens its own queue', () => {
  const [c] = now({ queues: [queue('a/b c', 3)] })
  assert.equal(c.to, '/queues/a%2Fb%20c')
})

test('a node short of memory or CPU is caught by its line; its other problems have none', () => {
  const caught = now({
    cell: [
      { key: 'cell:node-1:memory', name: 'node-1', sev: 'bad', why: 'Memory 96% of its limit' },
      { key: 'cell:node-2:memory', name: 'node-2', sev: 'warn', why: 'Memory 84% of its limit' },
      { key: 'cell:node-3:cpu', words: 'node-3 is busy', sev: 'warn' },
      { key: 'cell:node-1:disk', name: 'node-1', sev: 'bad' },
      { key: 'cell:quorum', name: 'Raft', sev: 'bad' },
    ],
  })
  assert.deepEqual(caught.map((c) => [c.name, c.line, c.value, c.to]), [
    ['node-1', 'A node’s memory is failing', 'Memory 96% of its limit', '/cluster'],
    ['node-2', 'A node’s memory needs you', 'Memory 84% of its limit', '/cluster'],
    ['node-3 is busy', 'A node’s CPU needs you', '', '/cluster'],
  ])
})

test('every line there is has its words, and no words are for a line there is not', () => {
  const all = [...Object.keys(LINE_META), ...QUEUE_FLAGS.map((f) => f.key)]
  for (const key of all) assert.equal(SAYS[key]?.length, 2, key)
  for (const key of Object.keys(SAYS)) assert.ok(all.includes(key), key)
  assert.equal(sayOf('a new line'), 'a new line')
})
