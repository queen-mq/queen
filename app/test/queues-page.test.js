// The Queues list (console/queues/queuesView.js): each queue's row from the
// shared stores' answers, what is listed and in which order, what namespaces
// store, the queues that keep every message, and the New queue draft.
// Shapes cut from stage on 2026-10-31: 123 queues in 9 namespaces, with
// channel.opsync_fetch failing every ack and tf.traces 100 s behind.

import { test } from 'node:test'
import assert from 'node:assert/strict'

import {
  HOUR_S, inOrder, inShow, keepsEverything, listed, namespaceTotals, newQueueDraft, nextSort, perSecond, queueRows, queuesVerdict,
  readerOf, snapshotOrder, sparkValues, stateOf, storedBy, sumSparks, usualOrder,
} from '../src/console/queues/queuesView.js'
import { opsByQueue, seriesByQueue } from '../src/composables/queueOps.js'

const q = (name, namespace, { pending = 0, deadLetter = 0, partitions = 1, task = '' } = {}) =>
  ({ name, namespace, task, partitions, messages: { pending, deadLetter } })
const g = (queueName, name, maxTimeLag = 0, state = 'Stable') => ({ queueName, name, maxTimeLag, state, kind: 'queen' })
const minutes = (n, v) => Array.from({ length: n }, () => v)

const QUEUES = [
  q('channel.opsync_fetch', 'channel', { pending: 1, deadLetter: 8639, partitions: 3 }),
  q('channel.metric_sample', 'channel', { partitions: 3610 }),
  q('tf.traces', 'traceflow', { partitions: 2 }),
  q('tf.events', 'traceflow', { pending: 600, partitions: 2163 }),
  q('queen-alerts.probe', '', { partitions: 0 }),
  q('smartpms.iot', 'smartpms', { deadLetter: 54, partitions: 64, task: 'iot' }),
  q('orphan', 'smartpms', { pending: 12, partitions: 4 }),
]
const GROUPS = [
  g('channel.opsync_fetch', 'channel.opsync_fetch.worker', 2),
  g('channel.metric_sample', '__QUEUE_MODE__'),
  g('tf.traces', 'tf-archiver', 400),
  g('tf.events', 'tf-indexer', 20),
  g('smartpms.iot', 'iot-a'), g('smartpms.iot', 'iot-b'),
]
const WORKLOAD = {
  rows: [
    { key: 'channel.opsync_fetch', now: { deadLetter: 8639 }, window: { ackFailed: 2154, ackSuccess: 0, popMessages: 2154, pushMessages: 361 }, series: { push: [null, ...minutes(60, 6)], pop: [null, ...minutes(60, 36)], ackFailed: [null, ...minutes(60, 36)] } },
    { key: 'tf.events', now: { deadLetter: 0 }, window: { ackFailed: 0, ackSuccess: 8651, popMessages: 8650, pushMessages: 8663 }, series: { push: [null, ...minutes(60, 100)], pop: [null, ...minutes(60, 160)], ackFailed: [null, ...minutes(60, 0)] } },
    { key: 'tf.traces', now: { deadLetter: 0 }, window: { ackFailed: 0, ackSuccess: 2100, popMessages: 2100, pushMessages: 2160 }, series: { push: [null, ...minutes(60, 40)], pop: [null, ...minutes(60, 30)], ackFailed: [null, ...minutes(60, 0)] } },
    { key: 'channel.metric_sample', now: {}, window: { pushMessages: 0, popMessages: 0, ackSuccess: 0, ackFailed: 0 }, series: { push: [null, ...minutes(60, 0)], pop: [null, ...minutes(60, 0)], ackFailed: [] } },
  ],
}
const ops = opsByQueue(WORKLOAD)
const series = seriesByQueue(WORKLOAD)
const rows = queueRows({ queues: QUEUES, groups: GROUPS, ops, series })
const row = (name) => rows.find((r) => r.name === name)

test('a row carries what the list shows, from the stores alone', () => {
  const r = row('channel.opsync_fetch')
  assert.equal(r.ns, 'channel')
  assert.equal(r.pending, 1)
  assert.equal(r.dead, 8639)
  assert.equal(r.partitions, 3)
  assert.equal(r.named, 1)
  assert.equal(r.inHour, 361)
  // Acked is the hour's acks that succeeded, not its pops: this queue pops 2,154 and acks none.
  assert.equal(r.ackHour, 0)
  assert.equal(r.lag, 2)
  assert.deepEqual(r.reader, { label: 'channel.opsync_fetch.worker', mono: true })
  assert.equal(row('channel.metric_sample').named, 0)
  assert.equal(row('channel.metric_sample').queueMode, true)
  assert.equal(row('queen-alerts.probe').inHour, null, 'no workload row: not measured, not zero')
  assert.equal(row('queen-alerts.probe').ns, '')
})

test('the one rule marks the queues that need you, and the state says why', () => {
  assert.equal(row('channel.opsync_fetch').sev, 'bad')
  assert.deepEqual(row('channel.opsync_fetch').state, { kind: 'acks', word: 'Failing', tone: 'red' })
  // 400 s behind (past the 5 min line), and 40 a minute arrive while 30 leave: not draining.
  assert.equal(row('tf.traces').sev, 'bad')
  assert.equal(row('tf.traces').state.word, 'Not draining')
  // Nothing set up to read it, with messages waiting.
  assert.equal(row('orphan').state.word, 'No reader')
  assert.equal(row('orphan').state.tone, 'amber')
  // Behind by 20 s and draining faster than it fills: catching up, not flagged.
  const ev = row('tf.events')
  assert.equal(ev.sev, null)
  assert.equal(ev.state.kind, 'catching')
  assert.equal(Math.round(ev.state.eta), 600) // 600 waiting, (160 - 100) a minute = 1 a second
  assert.equal(row('channel.metric_sample').state, null)
})

test('stateOf: behind while draining is "Behind"; no traffic to judge is no claim', () => {
  assert.equal(stateOf({ issue: { reason: 'lag', sev: 'warn' }, inS: 1, outS: 2 }).word, 'Behind')
  assert.equal(stateOf({ issue: { reason: 'lag', sev: 'warn' } }).word, 'Behind')
  assert.equal(stateOf({ pending: 5 }), null)
  assert.equal(stateOf({ pending: 5, inS: 2, outS: 1 }), null)
})

test('perSecond and sparkValues leave out the minute still filling', () => {
  assert.equal(perSecond([null, 60, 60, 60, 60, 60, 6000]), 1)
  assert.equal(perSecond([null]), null)
  // A quiet minute counts as 0 once the series has begun: a burst fades out in
  // five minutes, and a queue quiet for an hour reads 0, not its last busy rate.
  assert.equal(perSecond([60, 6000, null, null, null, null, 5]), 20)
  assert.equal(perSecond([600, ...Array(50).fill(null), 1]), 0)
  // A broker two minutes old averages its two minutes, not five.
  assert.equal(perSecond([null, null, null, null, 34_100 * 60 / 60, 80_700, null]), (34_100 + 80_700) / 2 / 60)
  assert.deepEqual(sparkValues([null, null, 3, null, 5, 99]), [3, 0, 5])
  assert.deepEqual(sparkValues([]), [])
})

test('a queue only feed streams read says who reads it, and has nothing waiting', () => {
  const queues = [
    { name: 'feed-0', messages: { pending: 115_000 }, feedReaders: [{ name: 'copy', status: 'running', needs: '' }] },
    { name: 'spool', messages: { pending: 9 } },
  ]
  const rows = queueRows({ queues, groups: [], ops: new Map(), series: new Map() })
  const feed = rows.find((r) => r.name === 'feed-0')
  assert.deepEqual([feed.state.kind, feed.state.word, feed.state.tone, feed.feedOnly], ['feed', 'Feed stream', '', true])
  assert.match(feed.state.title, /^Read by the feed stream copy\. It reads without a consumer group, so nothing here is acked: the queue holds 115,000 messages/)
  assert.equal(feed.sev, null, 'not a queue that needs you')
  const spool = rows.find((r) => r.name === 'spool')
  assert.deepEqual([spool.state.kind, spool.feedOnly], ['noReader', false])
  // With a consumer group too, the group's rules decide.
  const both = queueRows({ queues: [queues[0]], groups: [g('feed-0', 'billing')], ops: new Map(), series: new Map() })[0]
  assert.equal(both.feedOnly, false)
})

test('readerOf names the group that stands for a queue', () => {
  const qm = g('x', '__QUEUE_MODE__')
  assert.deepEqual(readerOf([qm], [qm]), { label: 'queue mode', mono: false })
  assert.deepEqual(readerOf([g('x', 'a'), g('x', 'b')], []), { label: '2 groups', mono: false })
  assert.deepEqual(readerOf([g('x', 'a', 5), g('x', 'b', 50)], [g('x', 'a', 5), g('x', 'b', 50)]), { label: 'b', mono: true })
})

test('what is listed: a search, the switch and a namespace, together', () => {
  assert.equal(inShow(row('tf.events'), 'waiting'), true)
  assert.equal(inShow(row('smartpms.iot'), 'waiting'), false)
  assert.equal(inShow(row('smartpms.iot'), 'all'), true)
  const names = (o) => listed(rows, o).map((r) => r.name)
  assert.equal(names({}).length, 7)
  assert.deepEqual(names({ show: 'needs' }), ['channel.opsync_fetch', 'tf.traces', 'orphan'])
  // A term matches a name, a namespace or a task (navigation.queueMatches).
  assert.deepEqual(names({ find: 'iot' }), ['smartpms.iot'])
  assert.deepEqual(names({ ns: 'traceflow', show: 'waiting' }), ['tf.events'])
  // '' is the queues with no namespace; null is every namespace.
  assert.deepEqual(names({ ns: '' }), ['queen-alerts.probe'])
  assert.equal(names({ ns: null }).length, 7)
})

test('the usual order: what needs you, what is catching up, then the busiest', () => {
  const r = (name, o) => ({ name, sev: null, state: null, pending: 0, inHour: 0, ...o })
  const list = [
    r('quiet'), r('busy', { inHour: 500 }), r('busier', { inHour: 900 }),
    r('catching', { state: { kind: 'catching' }, pending: 3 }),
    r('warn', { sev: 'warn', pending: 9000 }), r('bad', { sev: 'bad', pending: 1 }), r('bad-more', { sev: 'bad', pending: 50 }),
  ]
  const rank = usualOrder(list)
  assert.deepEqual(inOrder(list, rank).map((x) => x.name), ['bad-more', 'bad', 'warn', 'catching', 'busier', 'busy', 'quiet'])
  // It was taken once: a queue that now needs you stays where it is.
  const later = list.map((x) => (x.name === 'quiet' ? { ...x, sev: 'bad' } : x))
  assert.equal(inOrder(later, rank).at(-1).name, 'quiet')
})

test('what each namespace stores, the most first', () => {
  const r = (ns, stored) => ({ ns, stored })
  assert.deepEqual(storedBy([r('a', 5), r('b', 10), r('a', 6), r('', null), r('c', null)]), [
    { ns: 'a', queues: 2, bytes: 11 },
    { ns: 'b', queues: 1, bytes: 10 },
    { ns: 'c', queues: 1, bytes: null },
    { ns: '', queues: 1, bytes: null },
  ])
})

test('a queue keeps every message when no rule ever deletes one', () => {
  const keeps = (options, more = {}) => keepsEverything({ name: 'x', options, ...more })
  assert.equal(keeps({ retentionEnabled: false, retentionSeconds: 3600 }), true, 'the switch is off')
  assert.equal(keeps({ retentionEnabled: true, retentionSeconds: 0, completedRetentionSeconds: 0 }), true, 'on, with no time set')
  assert.equal(keeps({ retentionEnabled: true, completedRetentionSeconds: 60 }), false)
  assert.equal(keeps({ retentionEnabled: true, retentionSeconds: 60 }), false)
  assert.equal(keeps({ retentionEnabled: false, maxWaitTimeSeconds: 60 }), false, 'age eviction needs no switch')
  assert.equal(keepsEverything({ name: 'x' }), false, 'its options are not known')
  assert.equal(keeps({ retentionEnabled: false }, { route: { from: [{ queue: 'orders' }] } }), false, 'a reading queue keeps what its sources keep')
})

test('the queues listed, added up: sums, the oldest, each group once', () => {
  const r = (o) => ({ pending: 0, dead: 0, partitions: 1, lag: null, inHour: 0, ackHour: 0, groupsKnown: true, groupNames: [], spark: null, ...o })
  const t = namespaceTotals([
    r({ pending: 5, dead: 2, partitions: 8, lag: 30, inHour: 3600, ackHour: 1800, groupNames: ['billing', 'audit'], spark: [1, 2, 3] }),
    r({ pending: 7, partitions: 4, lag: 300, inHour: 7200, ackHour: 7200, groupNames: ['billing'], spark: [4, 5] }),
    // only feed streams read it: nothing waits there, whatever its count says
    r({ pending: 99, feedOnly: true, partitions: 1, inHour: 0 }),
  ])
  assert.deepEqual(t, { pending: 12, lag: 300, inHour: 10800, ackHour: 9000, dead: 2, partitions: 13, groups: 2, spark: [1, 6, 8] })
  // Nothing known adds up to nothing, not to 0.
  const none = namespaceTotals([r({ pending: null, inHour: null, ackHour: null, dead: null, partitions: null, groupsKnown: false })])
  assert.deepEqual([none.pending, none.inHour, none.dead, none.partitions, none.groups, none.lag, none.spark], [null, null, null, null, null, null, null])
  assert.deepEqual(sumSparks([[1], null, [2, 3, 4]]), [2, 3, 5])
  assert.equal(sumSparks([null, []]), null)
})

test('a click on a column freezes the order: the numbers move, the rows do not', () => {
  assert.deepEqual(nextSort(null, 'waiting'), { key: 'waiting', dir: 'desc' })
  assert.deepEqual(nextSort({ key: 'waiting', dir: 'desc' }, 'waiting'), { key: 'waiting', dir: 'asc' })
  assert.equal(nextSort({ key: 'waiting', dir: 'asc' }, 'waiting'), null)
  assert.deepEqual(nextSort({ key: 'waiting', dir: 'asc' }, 'dead'), { key: 'dead', dir: 'desc' })
  // Names start from A.
  assert.deepEqual(nextSort(null, 'name'), { key: 'name', dir: 'asc' })
  assert.deepEqual(nextSort({ key: 'name', dir: 'asc' }, 'name'), { key: 'name', dir: 'desc' })
  assert.equal(nextSort({ key: 'name', dir: 'desc' }, 'name'), null)

  const of = (list, rank) => inOrder(list.filter((x) => x.ns === 'traceflow'), rank).map((r) => r.name)
  const rank = snapshotOrder(rows, { key: 'waiting', dir: 'desc' })
  assert.deepEqual(of(rows, rank), ['tf.events', 'tf.traces'])
  // A refresh: tf.traces now holds far more. Same rank, same order.
  const later = rows.map((r) => (r.name === 'tf.traces' ? { ...r, pending: 99_999 } : r))
  assert.deepEqual(of(later, rank), ['tf.events', 'tf.traces'])
  // A queue the snapshot never saw goes after the ones it did.
  const added = [...later, { ...row('tf.events'), name: 'tf.aaa' }]
  assert.deepEqual(of(added, rank), ['tf.events', 'tf.traces', 'tf.aaa'])
  // Unknown values go last, whichever the direction.
  const byIn = snapshotOrder(rows, { key: 'in', dir: 'asc' })
  assert.equal(byIn.get('queen-alerts.probe') > byIn.get('channel.metric_sample'), true)
  assert.deepEqual([...snapshotOrder(rows, { key: 'name', dir: 'desc' }).keys()].slice(0, 2), ['tf.traces', 'tf.events'])
  assert.equal(snapshotOrder(rows, { key: 'nope', dir: 'asc' }), null)
})

test('the line on top: worst first, then the tenant acks, then all fine', () => {
  assert.deepEqual(queuesVerdict({ rows, loaded: false }), { kind: 'loading' })
  assert.deepEqual(queuesVerdict({ rows, loaded: true, groupsKnown: false }), { kind: 'unknown' })
  const v = queuesVerdict({ rows, loaded: true, groupsKnown: true, ops })
  assert.equal(v.kind, 'issues')
  assert.equal(v.tone, 'red')
  assert.equal(v.count, 3)
  assert.deepEqual(v.names, ['channel.opsync_fetch', 'tf.traces'])
  assert.equal(v.more, 1)
  const calm = rows.map((r) => ({ ...r, sev: null }))
  assert.deepEqual(queuesVerdict({ rows: calm, loaded: true, groupsKnown: true, ops: null }), { kind: 'fine' })
  // Acks failing across queues with no single one past its line: the Overview's tenant issue.
  const spread = new Map([['a', { ackFailed: 30, ackSuccess: 70 }], ['b', { ackFailed: 30, ackSuccess: 70 }]])
  const t = queuesVerdict({ rows: calm, loaded: true, groupsKnown: true, ops: spread })
  assert.equal(t.kind, 'tenant')
  assert.equal(t.failed, 60)
  assert.equal(t.total, 200)
})

test('the New queue draft: the call it makes, and what it refuses', () => {
  const known = new Map(QUEUES.map((x) => [x.name, x]))
  const empty = newQueueDraft({ name: '', leaseTime: '300', retryLimit: '3' }, known)
  assert.equal(empty.ok, false)
  assert.equal(empty.nameError, 'A queue needs a name.')

  const d = newQueueDraft({ name: 'orders.refunded', namespace: ' orders ', task: '', leaseTime: '60', retryLimit: '5' }, known)
  assert.equal(d.ok, true)
  assert.deepEqual(d.body, { queue: 'orders.refunded', options: { namespace: 'orders', leaseTime: 60, retryLimit: 5 }, mode: 'merge' })

  // A cleared field takes the broker's default, said on the wire.
  const blank = newQueueDraft({ name: 'x', leaseTime: '', retryLimit: '' }, known)
  assert.deepEqual(blank.body.options, { leaseTime: 300, retryLimit: 3 })

  // A name the cluster has: /configure would merge into it, so it is refused here.
  const taken = newQueueDraft({ name: 'smartpms.iot', leaseTime: '300', retryLimit: '3' }, known)
  assert.equal(taken.ok, false)
  assert.equal(taken.exists, 'smartpms.iot')
  assert.equal(taken.existsIn, 'smartpms')

  const bad = newQueueDraft({ name: 'y', leaseTime: 'soon', retryLimit: '-1' }, known)
  assert.equal(bad.ok, false)
  assert.match(bad.errors.leaseTime, /whole number/)
  assert.match(bad.errors.retryLimit, /negative/)
})

test('rates come from the hour', () => {
  assert.equal(HOUR_S, 3600)
  assert.equal(Math.round((row('tf.events').inHour / HOUR_S) * 100) / 100, 2.41)
})

test('newQueueDraft sends every other option only when it differs from the default', () => {
  const known = new Map()
  const d = newQueueDraft({
    name: 'orders.refunded', leaseTime: '300', retryLimit: '3',
    dedupWindowSeconds: '60', encryptionEnabled: true, priority: '0', retryDelay: '',
  }, known)
  assert.equal(d.ok, true)
  assert.deepEqual(d.extra, { dedupWindowSeconds: 60, encryptionEnabled: true })
  assert.equal(d.body.options.dedupWindowSeconds, 60)
  assert.equal(d.body.options.encryptionEnabled, true)
  assert.equal('priority' in d.body.options, false, 'at its default: not sent')
  assert.equal('retryDelay' in d.body.options, false, 'cleared: the default, not sent')
  const bad = newQueueDraft({ name: 'x', leaseTime: '300', retryLimit: '3', dedupWindowSeconds: '1.5' }, known)
  assert.equal(bad.ok, false)
  assert.ok(bad.errors.dedupWindowSeconds)
})

test('windowMean: a chart window\'s mean counts the buckets with nothing as 0', async () => {
  const { windowMean } = await import('../src/console/words.js')
  const from = Date.parse('2026-11-07T13:00:00Z')
  const to = from + 3600_000
  // Two one-minute buckets of a burst in an hour: the hour's mean, not the burst's.
  const pts = [[from + 30_000, 568], [from + 90_000, 1345]]
  assert.equal(windowMean(pts, { from, to, bucketMs: 60_000, now: to }), (568 + 1345) / 60)
  // Ten minutes into the window, ten complete buckets.
  assert.equal(windowMean(pts, { from, to, bucketMs: 60_000, now: from + 600_000 }), (568 + 1345) / 10)
  assert.equal(windowMean([], { from, to, bucketMs: 60_000, now: to }), 0)
  assert.equal(windowMean([], {}), null)
})

test('liveMean: a live chart\'s "In a second" is the rate of its last five complete minutes', async () => {
  const { liveMean } = await import('../src/console/words.js')
  const M = 60_000
  const now = Date.parse('2026-11-07T14:10:30Z') // 30 s into the minute still filling
  const mid = (minutesAgo) => Math.floor(now / M) * M - minutesAgo * M + M / 2
  // Pushing 1,500 a second for the last twelve minutes of an hour: 1,500, not the hour's mean.
  const steady = Array.from({ length: 12 }, (_, i) => [mid(12 - i), 1500])
  assert.equal(liveMean(steady, { bucketMs: M, now }), 1500)
  // A burst twenty minutes ago, quiet since: 0.
  assert.equal(liveMean([[mid(20), 9000], [mid(19), 9000]], { bucketMs: M, now }), 0)
  // A queue two minutes old averages its two complete minutes, not five.
  assert.equal(liveMean([[mid(2), 600], [mid(1), 1200]], { bucketMs: M, now }), 900)
  // A minute with nothing inside the span counts as 0.
  assert.equal(liveMean([[mid(6), 10], [mid(5), 1000], [mid(3), 1000]], { bucketMs: M, now }), 400)
  assert.equal(liveMean([], { bucketMs: M, now }), null)
})
