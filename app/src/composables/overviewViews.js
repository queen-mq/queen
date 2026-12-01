// The traffic of several queues as one, by time bucket: what the Traffic
// charts draw (console/trafficCharts.js). Pure: no Vue, no '@/' imports
// (test/overview-views.test.js).

const num = (v) => {
  if (v === null || v === undefined || v === '') return null
  const x = Number(v)
  return Number.isFinite(x) ? x : null
}

/**
 * queue-ops `series` (one row per queue and bucket) → one row per bucket,
 * oldest first, over the queues in `names` (a Set; null: every row, the
 * tenant's whole traffic). Rates and counts are summed; the lag is the
 * pop-weighted mean, from the queues that popped in the bucket only: a queue
 * with no pops has no measurement, and its 0 would report a stalled backlog
 * as no lag.
 */
export function rollupQueueOps(series, names = null) {
  const byBucket = new Map()
  for (const row of series || []) {
    if (!row?.bucket) continue
    if (names && !names.has(row.queueName)) continue
    let b = byBucket.get(row.bucket)
    if (!b) {
      b = {
        bucket: row.bucket,
        pushPerSecond: 0, popPerSecond: 0, ackPerSecond: 0,
        // A Kafka fetch, kept apart only to chart the Kafka share.
        fetchPerSecond: 0, fetchMessages: 0,
        pushMessages: 0, popMessages: 0, ackSuccess: 0, ackFailed: 0, popEmpty: 0,
        partitionsCreated: 0, partitionsDeleted: 0,
        // A long-poll lives on one (queue, partition, worker): summing the
        // queues' gauges is a fair total.
        parkedTotal: 0,
        lagWeighted: 0, lagPops: 0, maxLagMs: null,
      }
      byBucket.set(row.bucket, b)
    }
    b.pushPerSecond += num(row.pushPerSecond) || 0
    b.popPerSecond += num(row.popPerSecond) || 0
    b.ackPerSecond += num(row.ackPerSecond) || 0
    b.fetchPerSecond += num(row.fetchPerSecond) || 0
    b.fetchMessages += num(row.fetchMessages) || 0
    b.pushMessages += num(row.pushMessages) || 0
    b.popMessages += num(row.popMessages) || 0
    b.ackSuccess += num(row.ackSuccess) || 0
    b.ackFailed += num(row.ackFailed) || 0
    b.popEmpty += num(row.popEmpty) || 0
    b.partitionsCreated += num(row.partitionsCreated) || 0
    b.partitionsDeleted += num(row.partitionsDeleted) || 0
    b.parkedTotal += num(row.parkedCount) || 0
    const pops = num(row.popMessages) || 0
    if (pops > 0) {
      b.lagWeighted += (num(row.avgLagMs) || 0) * pops
      b.lagPops += pops
      const mx = num(row.maxLagMs)
      if (mx !== null) b.maxLagMs = b.maxLagMs === null ? mx : Math.max(b.maxLagMs, mx)
    }
  }
  const rows = [...byBucket.values()].sort((a, b) => a.bucket.localeCompare(b.bucket))
  for (const b of rows) b.avgLagMs = b.lagPops > 0 ? b.lagWeighted / b.lagPops : null
  return rows
}
