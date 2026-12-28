// What the console says, and does not say, while a sub-cluster does not answer.
import { test } from 'node:test'
import assert from 'node:assert/strict'

import { createApiClient } from '../src/api/httpClient.js'
import { groupAttention, queueAttention } from '../src/composables/useAttention.js'
import {
  lackingText, lackingWords, lacksPart, lacksPartOf, partNotice, withLastKind, withReadersUnknown,
} from '../src/composables/usePartial.js'
import { enrichRows } from '../src/composables/useWorkload.js'
import { groupRows, stateCell } from '../src/console/queues/groupsView.js'
import { queueRows } from '../src/console/queues/queuesView.js'
import { queueNow } from '../src/console/settings/alertLines.js'
import { findingsOf, groupsModel, tableRows } from '../src/console/workload/workloadViews.js'

const OPERATOR = new Headers({ 'x-queen-incomplete': 'true', 'x-queen-sub-clusters-missing': '1,7' })
const TENANT = new Headers({ 'x-queen-incomplete': 'true' })

test('an operator reads which sub-cluster is missing, a tenant that a part is', () => {
  assert.equal(lacksPart(new Headers()), null)
  assert.equal(lacksPart(undefined), null)
  assert.equal(partNotice(null), null)
  assert.deepEqual(lacksPart(OPERATOR), [1, 7])
  assert.deepEqual(partNotice([1, 7]), { title: 'Sub-clusters 1 and 7 are missing here, or a part of them.', text: 'They did not answer, or a namespace is moving to one of them.' })
  assert.deepEqual(partNotice([1]), { title: 'Sub-cluster 1 is missing here, or a part of it.', text: 'It did not answer, or a namespace is moving to it.' })
  assert.deepEqual(lacksPart(TENANT), [])
  const { title, text } = partNotice([])
  assert.equal(title, 'Part of what is here is missing.')
  assert.doesNotMatch(`${title} ${text}`, /\d|sub-cluster/i)
})

test('the numbers of a chart say what they lack: a node, a sub-cluster, or both', () => {
  assert.equal(lacksPartOf({ incomplete: false, subClustersMissing: [] }, null, {}), null)
  assert.deepEqual(lacksPartOf({ incomplete: true, subClustersMissing: [7] }, { incomplete: true, subClustersMissing: [1, 7] }), [1, 7])
  assert.deepEqual(lacksPartOf({ incomplete: true }), [], 'a tenant is not told which')
  assert.equal(lackingWords([], null), '')
  assert.equal(lackingWords([2], null), 'without node 2')
  assert.equal(lackingWords([], [1]), 'without sub-cluster 1')
  assert.equal(lackingWords([2], [1]), 'without node 2 and sub-cluster 1')
  assert.equal(lackingWords([], []), 'a part is missing')
  assert.equal(lackingText([], null), '')
  assert.equal(lackingText([2], [1]), 'Node 2 did not answer: its traffic is missing. These numbers are without sub-cluster 1.')
  assert.equal(lackingText([], []), 'A part of these numbers is missing.')
})

test('every read says what it lacked, by its path and the names of its parameters', async () => {
  const said = []
  const client = createApiClient({
    apiBaseUrl: 'http://queen.test',
    fetch: async () => new Response('[]', { headers: { 'content-type': 'application/json', 'x-queen-incomplete': 'true' } }),
    reportApiSuccess: (read, headers) => said.push([read, lacksPart(headers)]),
  })
  await client.get('/api/v1/consumer-groups')
  await client.get('/api/v1/analytics/queue-ops', { params: { to: 2, from: 1, queue: undefined } })
  assert.deepEqual(said, [['/api/v1/consumer-groups', []], ['/api/v1/analytics/queue-ops from to', []]])
})

// `orders` has a group in the list; `invoices` has none in it.
const listed = [
  { name: 'orders', namespace: '', messages: { pending: 5 } },
  { name: 'invoices', namespace: 'billing', messages: { pending: 9 } },
]
const groups = [{ name: 'audit', queueName: 'orders', kind: 'queen', state: 'Stable', maxTimeLag: 0 }]

test('no "No reader" for a queue whose groups may be missing', () => {
  const names = (queues) => queueAttention(queues, groups).map((i) => `${i.name} ${i.reason}`)
  assert.deepEqual(names(withReadersUnknown(listed, groups, null)), ['invoices noReader'], 'a whole list')
  for (const lacks of [[1], []]) {
    const queues = withReadersUnknown(listed, groups, lacks)
    assert.deepEqual(names(queues), [])
    assert.equal(queues[0], listed[0], 'the groups of this one are known')
    const row = queueRows({ queues, groups }).find((r) => r.name === 'invoices')
    assert.deepEqual([row.state, row.groupsKnown], [null, false])
    assert.deepEqual(queueNow(queues[1], groups), { text: 'its groups are not known now', tone: '' })
  }
  // What only a filtered group's sources hold is no alarm either.
  const source = [{ name: 'source', messages: { pending: 4, unread: 4 }, route: { readers: [{}] } }]
  assert.deepEqual(names(source), ['source noReader'])
  assert.deepEqual(names(withReadersUnknown(source, groups, [1])), [])
})

test('an alarm that is not drawn from absence stays', () => {
  const late = [{ ...groups[0], maxTimeLag: 4000 }]
  const queues = withReadersUnknown(listed, late, [1])
  assert.deepEqual(queueAttention(queues, late).map((i) => `${i.name} ${i.reason}`), ['orders lag'])
})

const window = { pushMessages: 0, popMessages: 0, popEmpty: 0, fetchMessages: 0, ackSuccess: 0, ackFailed: 0, parkedAvg: 0, maxLagMs: null, avgLagMs: null }
const now = { pending: 9, pendingWithoutGroup: 9, queuesWithoutGroup: 1, processing: 0, deadLetter: 0, partitions: 1, retainedBytes: 0, queuesTouched: 0 }

test('Workload: no "No reader", and no candidate for cleanup, from a list that is not whole', () => {
  const read = new Map([['orders', groups]])
  for (const [level, key] of [['queue', 'invoices'], ['namespace', 'billing']]) {
    const payload = { rows: [{ key, queues: 1, window, now }], tenant: { window, now } }
    const rows = (lacks) => {
      const meta = new Map(withReadersUnknown(listed, groups, lacks).map((q) => [q.name, q]))
      return enrichRows(payload, read, meta, level)
    }
    const kinds = (r) => { const f = findingsOf(r, [key], { listBy: level }); return [...f.needs, ...f.notes].map((x) => x.kind) }
    assert.deepEqual(kinds(rows(null)), ['noReader', 'idle'], level)
    assert.equal(rows(null)[0].sev, 'bad')
    assert.equal(tableRows(rows(null), [key], { listBy: level })[0].oldest.text, 'no group')
    assert.deepEqual(kinds(rows([1])), [], level)
    assert.equal(rows([1])[0].sev, 'mute')
    assert.equal(tableRows(rows([1]), [key], { listBy: level })[0].oldest.text, '–')
  }
})

// A Kafka group that nobody has run for a day, on a list that could not say so.
const untold = { name: 'old', queueName: 'orders', kind: null, state: 'Lagging', maxTimeLag: 90_000, totalLag: 5, partitionsWithLag: 1 }

test('a group of an unknown kind is not judged by its lag, and is said to be unknown', () => {
  assert.equal(groupAttention({ ...untold, kind: 'queen' }), 'bad')
  assert.equal(groupAttention(untold), 'mute')
  assert.deepEqual(queueAttention([listed[0]], [untold]), [], 'neither behind nor without a reader')
  const [row] = groupRows({ groups: [untold], queues: listed })
  assert.equal(stateCell(row).words, 'Not known')
  assert.equal(stateCell(row).needs, false)
  assert.equal(groupsModel([untold]).summary, '1 group: 1 not known.')
  const payload = { rows: [{ key: 'orders', window, now: { ...now, pendingWithoutGroup: 0 } }] }
  const rows = enrichRows(payload, new Map([['orders', [untold]]]), new Map(), 'queue')
  assert.deepEqual([rows[0].sev, rows[0].laggingGroups], ['mute', []])
  assert.equal(tableRows(rows, ['orders'])[0].oldest.text, 'not known')
})

test('the kind a group had in the last list stands while nobody can tell', () => {
  const kafka = { ...untold, kind: 'kafka', state: 'Empty', liveMembers: 0, inactiveSeconds: 86_400, lastSeenAt: '2026-12-27T10:00:00Z' }
  const [g] = withLastKind([untold], [kafka])
  assert.deepEqual([g.kind, g.inactiveSeconds, g.maxTimeLag], ['kafka', 86_400, 90_000])
  const queen = { ...untold, kind: 'queen', state: 'Stable', maxTimeLag: 0 }
  const [q] = withLastKind([untold], [queen])
  assert.deepEqual([q.kind, q.state, groupAttention(q)], ['queen', 'Lagging', 'bad'], 'its lag is the new one')
  const [other] = withLastKind([untold], [{ ...kafka, queueName: 'invoices' }])
  assert.equal(other.kind, null, 'on another queue')
  assert.deepEqual(withLastKind([untold], null), [untold])
})
