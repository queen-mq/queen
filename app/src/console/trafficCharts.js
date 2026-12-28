// The three charts of the Overview and of a queue's page, from one traffic
// answer. Pure: no Vue, no '@/' imports (test/traffic-charts.test.js).
import { trimIncompleteBuckets } from '../composables/buckets.js'
import { rollupQueueOps } from '../composables/overviewViews.js'
import { lacksPartOf, missingNodes } from '../composables/usePartial.js'
import { plural, waitUnit, whole } from '../ui/numbers.js'
import { liveMean, windowMean } from './words.js'

/**
 * A traffic answer (GET /api/v1/analytics/queue-ops) as the charts' lines:
 * what arrived and was acked a second, what waited, and the wait from push to
 * read, with the figure each chart says. Only the buckets wholly inside the
 * window count: one that is cut, or still filling, reads low.
 *
 * `pendingNow` is what waits now, from the queue list: a live Waiting line
 * ends on the number the page says.
 */
export function trafficCharts(data, win, { pendingNow = null } = {}) {
  const bm = data?.bucketMinutes || 1
  const bucketMs = bm * 60_000
  const inside = (bucket) => {
    const t = Date.parse(bucket)
    return t >= win.from - 1000 && t + bucketMs <= win.to + 1000
  }
  const rows = data ? trimIncompleteBuckets(rollupQueueOps(data.series), { bucketMinutes: bm }).filter((r) => inside(r.bucket)) : []
  const mid = (r) => Date.parse(r.bucket) + bucketMs / 2
  // What waits is counted in every minute that is recorded. One without that
  // count, in which nothing was pushed, read, acked or polled, was not: a new
  // partition alone can still leave a row in it. Drawn, it would look like an
  // outage.
  const counted = new Set((data?.backlog || []).map((b) => Date.parse(b.bucket)))
  const did = (r) => r.pushMessages + r.popMessages + r.popEmpty + r.fetchMessages + r.ackSuccess + r.ackFailed > 0
  const lines = counted.size ? rows.filter((r) => did(r) || counted.has(Date.parse(r.bucket))) : rows
  const pushed = lines.map((r) => [mid(r), r.pushPerSecond])
  const acked = lines.map((r) => [mid(r), r.ackSuccess / (bm * 60)])
  const failed = lines.map((r) => [mid(r), r.ackFailed / (bm * 60)])
  // A minute in which nothing happened has no row, but what waited in it was
  // counted: it is a 0. Without it a line would run straight from one burst to
  // the next, as if the traffic had climbed. A minute with neither was not
  // recorded, and stays out. The figures come from the rows alone.
  const known = new Set(rows.map((r) => Date.parse(r.bucket)))
  const still = [...new Set((data ? trimIncompleteBuckets(data.backlog || [], { bucketMinutes: bm }) : [])
    .filter((b) => inside(b.bucket)).map((b) => Date.parse(b.bucket)))].filter((t) => !known.has(t))
  const whole = (points) => (rows.length && still.length ? [...points, ...still.map((t) => [t + bucketMs / 2, 0])].sort((a, b) => a[0] - b[0]) : points)
  // On a live window the rate now (the last five minutes); on a past one its
  // mean. Both count a bucket with nothing in it as 0.
  const mean = (pts) => (win.live ? liveMean(pts, { bucketMs }) : windowMean(pts, { from: win.from, to: win.to, bucketMs }))

  const waiting = (data?.backlog || []).filter((b) => b.pending != null && inside(b.bucket)).map((b) => [Date.parse(b.bucket) + bucketMs / 2, Number(b.pending)])
  if (win.live && pendingNow != null && data) waiting.push([win.to, pendingNow])

  const reads = rows.filter((r) => r.avgLagMs != null)
  const recent = win.live ? reads.filter((r) => mid(r) >= win.to - Math.max(300_000, 2 * bucketMs) - bucketMs) : reads
  const pops = recent.reduce((s, r) => s + r.lagPops, 0)
  // The slowest read of each minute (12-03, her pick): how long the oldest
  // message read in it had waited, over every queue (`maxLagMs`, what the
  // broker exports as `queen_queue_pop_lag_milliseconds` max), drawn over the
  // average. A message read again counts from its first push. One unit for both.
  const unit = waitUnit(Math.max(0, ...reads.map((r) => Math.max(r.avgLagMs, r.maxLagMs ?? 0))))
  // With nothing read there is no delay to draw: after more than five such
  // buckets a line ends, and starts again at the next read.
  const line = (pick) => {
    const out = []
    for (const r of reads) {
      const v = pick(r)
      if (v == null) continue
      const last = out[out.length - 1]
      if (last && mid(r) - last[0] > 6 * bucketMs) out.push([last[0] + bucketMs, null])
      out.push([mid(r), v / unit.ms])
    }
    return out
  }
  const delay = line((r) => r.avgLagMs)
  const slowest = line((r) => r.maxLagMs)
  const slowestRecent = recent.filter((r) => r.maxLagMs != null).map((r) => r.maxLagMs)
  return {
    rows,
    // The nodes that did not answer: what they counted is in none of these.
    missing: missingNodes(data),
    lacks: lacksPartOf(data),
    pushed: whole(pushed),
    acked: whole(acked),
    // Acks that failed: null when none did, and then the chart does not say it.
    failed: failed.some((p) => p[1] > 0) ? whole(failed) : null,
    pushedNow: data ? mean(pushed) ?? 0 : null,
    ackedNow: data ? mean(acked) ?? 0 : null,
    failedNow: data ? mean(failed) ?? 0 : null,
    waiting,
    waitingMost: waiting.length ? Math.max(...waiting.map((p) => p[1])) : null,
    delay,
    delayUnit: unit,
    delayNow: pops > 0 ? recent.reduce((s, r) => s + r.lagWeighted, 0) / pops : null,
    // The slowest read: empty, and null, where no read said how long it waited
    slowest,
    slowestNow: slowestRecent.length ? Math.max(...slowestRecent) : null,
    quiet: !!data && !rows.some((r) => r.pushMessages > 0 || r.ackSuccess > 0),
  }
}

/**
 * What waits, as one figure of Delay's legend, on a page that has no Waiting
 * chart (the Overview, 12-07: her sketch took Waiting off and put it in
 * Delay). Live: how many wait now, and in how many queues; over a window of
 * the past: the most that waited. A figure, not a line: messages and seconds
 * on one chart would need two axes.
 */
export function waitingFigure({ live, waiting = null, queues = null, most = null }) {
  if (!live) return most == null ? null : { value: whole(most), words: 'waiting at most' }
  if (waiting == null) return null
  return { value: whole(waiting), words: waiting && queues ? `waiting in ${plural(queues, 'queue')}` : 'waiting' }
}
