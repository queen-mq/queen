// One ephemeral queue's partitions, and the refusal that says it is gone.
// Pure: no Vue (test/ephemeral-side.test.js).

const num = (v) => {
  if (v === null || v === undefined || v === '') return null
  const n = Number(v)
  return Number.isFinite(n) ? n : null
}

/**
 * One queue's partitions from its depth route
 * (`partitions: [{partition, pending, bytes}]`, `pending` being that
 * partition's share of the ring), by name; null when the payload carries no
 * list. A figure the broker did not report stays null.
 */
export function partitionRows(payload) {
  const raw = payload && typeof payload === 'object' ? payload.partitions : null
  if (!Array.isArray(raw)) return null
  return raw
    .filter((p) => p && typeof p === 'object')
    .map((p) => ({ name: String(p.partition ?? p.name ?? ''), depth: num(p.pending ?? p.depth), bytes: num(p.bytes) }))
    .sort((a, b) => a.name.localeCompare(b.name))
}

/**
 * The depth route's refusal for a queue that is not there (deleted, collected
 * once empty and idle, or held by another node): the queue is gone, the
 * family is not — never a reason to call the whole class unavailable.
 */
export function isQueueGone(err) {
  return Boolean(err) && err.status === 404 && err.code === 'ephemeral_queue_not_found'
}
