// A trace's events as the timeline shows them. An event's own words are what
// the app put in its data; nothing is made up. Pure: test/entity-events.test.js.

const first = (...vs) => { for (const v of vs) if (typeof v === 'string' && v) return v; return '' }
const SAYS = ['message', 'msg', 'text', 'description', 'step', 'action', 'event', 'title', 'status', 'name', 'reason', 'error']

/** What an event says in a few words, from its data: the text it is, or its best field. */
export function wordsOf(data) {
  if (typeof data === 'string') return data.trim()
  if (!data || typeof data !== 'object' || Array.isArray(data)) return ''
  for (const key of SAYS) {
    const v = data[key]
    if (typeof v === 'string' && v.trim()) return v.trim()
    if (typeof v?.message === 'string' && v.message.trim()) return v.message.trim()
  }
  return ''
}

const FAILED = /error|fail|exception|dead/i

/**
 * The events, the newest first: { key, at, type, says, needs, queue, partition,
 * partitionId, txn, group, worker, others, data }. `needs` is one whose type
 * says it failed; `others` are the other names it was traced under.
 */
export function eventRows(list, name = '') {
  return (Array.isArray(list) ? list : []).filter((e) => e && typeof e === 'object').map((e, i) => {
    const type = first(e.eventType, e.event_type) || 'event'
    return {
      key: first(e.traceId, e.trace_id) || `event-${i}`,
      at: Date.parse(first(e.createdAt, e.created_at)) || null,
      type,
      says: wordsOf(e.data),
      needs: FAILED.test(type),
      queue: first(e.queue_name, e.queueName),
      partition: first(e.partition_name, e.partitionName),
      partitionId: first(e.partitionId, e.partition_id),
      txn: first(e.transactionId, e.transaction_id),
      group: first(e.consumerGroup, e.consumer_group),
      worker: first(e.worker, e.worker_id),
      others: (Array.isArray(e.trace_names) ? e.trace_names : Array.isArray(e.names) ? e.names : []).filter((n) => typeof n === 'string' && n && n !== name),
      data: e.data,
    }
  }).sort((a, b) => (b.at || 0) - (a.at || 0))
}

/** The queues and partitions its events were in, the last one first: [{ queue, partition }]. */
export function placesOf(events = []) {
  const out = new Map()
  for (const e of events) {
    if (!e.queue || !e.partition) continue
    const key = `${e.queue}\u0000${e.partition}`
    if (!out.has(key)) out.set(key, { key, queue: e.queue, partition: e.partition })
  }
  return [...out.values()]
}

/** How many events each queue has, the most first: [[queue, n]]. */
export function queuesOf(events = []) {
  const m = new Map()
  for (const e of events) if (e.queue) m.set(e.queue, (m.get(e.queue) || 0) + 1)
  return [...m].sort((a, b) => b[1] - a[1] || (a[0] < b[0] ? -1 : 1))
}

/** The other names it is traced under, the most used first: [name]. */
export function othersOf(events = []) {
  const m = new Map()
  for (const e of events) for (const n of e.others) m.set(n, (m.get(n) || 0) + 1)
  return [...m].sort((a, b) => b[1] - a[1] || (a[0] < b[0] ? -1 : 1)).map(([n]) => n)
}
