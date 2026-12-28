// Workload page rules — PURE functions, no Vue, no DOM, no colours.
//
// Everything the Workload view decides about a row (its share of the tenant,
// whether an ack ratio is trustworthy, how old the oldest waiting message is,
// how bad it is, what to say about it) lives here, so `npm test` can assert
// the rules against recorded payloads instead of a rendered page.
//
// Two sources are joined here that the endpoint deliberately does NOT join:
//   * GET /api/v1/consumer-groups — per-queue group state and time lag
//   * the queue list (queueMeta)  — queue -> { namespace, task }
// The workload procedure counts groups but never reports their lag, so the
// "oldest waiting" number and the lagging-group findings only exist once the
// consumer-groups panel has loaded. When it has NOT, `oldest` must stay null
// and the caller must say so rather than render a zero.
//
// An inactive Kafka group (useSeverity groupActivity: no live member past the
// grace) is a group of its row and none of its lag: nobody runs it, so its
// oldest message ages for ever and would be every row's "oldest waiting" and
// a finding nobody can act on — the verdict useAttention gives it everywhere
// else on the console. A Kafka topic is never read in queue mode either, so its
// messages are not "pending with no consumer group".
//
// A Kafka consumer reads by FETCH, not by pop: `window.fetchMessages` and
// `series.fetch` are the records the broker's Kafka facade handed to fetches
// (a raft broker from 2.5.x; absent on an older one, read as 0). A fetch is a
// read, not a delivery — no lease, no ack, and two Kafka groups reading one
// topic count its records twice — so it never folds into `popMessages`, the
// lag at pop or the fill. What it does change is whether a row was READ: a
// topic only Kafka clients consume has no pops and must not look unread. That
// is `reads` (deliveries + fetches), which the share, the ordering and the
// fan-out use.

/** Severity ladder. Higher wins; `mute` is "nothing to say". */
import { THRESHOLDS, groupActivity } from './useSeverity.js'

export const SEV_RANK = { bad: 3, warn: 2, ok: 1, ice: 0.5, mute: 0 }

/** Records a Kafka client fetched in a window; 0 on a broker that does not count them. */
export const fetchedOf = (w) => (Number.isFinite(w?.fetchMessages) ? w.fetchMessages : 0)

/**
 * Everything read off a row in a window: pop deliveries plus Kafka fetches.
 * Both count once per consumer group that reads a message, so the sum is a
 * like-for-like "how much was read", never "how many messages there were".
 */
export const readsOf = (w) => (w?.popMessages || 0) + fetchedOf(w)

// A group's age against the two lag lines of its queue. `linesFor` is the
// settings store's lookup (queue → the lines in force); without one, as in
// the tests, the lines are the built-in ones.
const lagLines = (linesFor, queue) => (typeof linesFor === 'function' && linesFor(queue)) || THRESHOLDS
const lagVerdict = (seconds, t) => (seconds >= t.lagBadSeconds ? 'bad' : seconds >= t.lagWarnSeconds ? 'warn' : null)

const pad = (n) => String(n).padStart(2, '0')

/**
 * Group lag for one row, read off the consumer-groups list.
 *
 * @param {Map<string, Array<object>>} groupsByQueue queue name -> group rows
 * @param {(queue: string) => (string|null)} keyOfQueue maps a queue to the row key
 * @param {string} key the row's key
 * @param {(queue: string) => object} [linesFor] the lines in force for a queue
 * @returns {{lagging: number, maxLag: number|null, groups: number, inactive: number, unknown: number, bad: Array<{group: object, queue: string}>, sev: 'bad'|'warn'|null}}
 *          `maxLag` is seconds (the list's `maxTimeLag`), null when no group
 *          matched or every one that did is an inactive Kafka group.
 *          `groups` counts every group, `inactive` those; an inactive group
 *          is in none of the other figures (see the header). Nor is one of
 *          `unknown`: nobody could say whether it is such a group.
 *          `sev` is the worst group, each judged by the lag lines of ITS queue:
 *          a row may hold several queues, and the oldest message of the row
 *          may sit on the one that is expected to run behind.
 */
export function groupLag(groupsByQueue, keyOfQueue, key, linesFor) {
  let lagging = 0
  let maxLag = null
  let groups = 0
  let inactive = 0
  let unknown = 0
  let sev = null
  const bad = []
  for (const [q, gs] of groupsByQueue) {
    if (keyOfQueue(q) !== key) continue
    const lines = lagLines(linesFor, q)
    for (const g of gs) {
      groups++
      if (g.kind === null) { unknown++; continue }
      if (groupActivity(g, lines) === 'inactive') { inactive++; continue }
      const isLag = g.state === 'Lagging' || (g.partitionsWithLag || 0) > 0
      if (isLag) { lagging++; bad.push({ group: g, queue: q }) }
      const t = g.maxTimeLag || 0
      if (maxLag === null || t > maxLag) maxLag = t
      const v = lagVerdict(t, lines)
      if (v && (SEV_RANK[v] > (SEV_RANK[sev] || 0))) sev = v
    }
  }
  return { lagging, maxLag, groups, inactive, unknown, bad, sev }
}

/**
 * Severity of one enriched row. The rules are additive and the worst one wins.
 *
 * Every rule here is already proportional — an age in seconds, an ack SUCCESS
 * RATE with a floor of 20 acks under it, a lag in ms — which is why they all
 * survived the colour policy. The one that did not was `deadLetter >= 1000`:
 * a dead-letter queue is never emptied, so its depth is a permanent property
 * of the row's history and an amber tied to it can never go out again. What
 * would deserve attention is dead letters ARRIVING in the window, and the
 * workload payload carries no such counter — so the row says nothing about it
 * rather than saying something untrue. (The DLQ page itself, and the Errors
 * row on the Dashboard, are where a reader goes for that.)
 *
 * @param {object} row an object from {@link enrichRows}
 * @returns {'bad'|'warn'|'ok'|'ice'|'mute'}
 */
export function severity(row) {
  const w = row.window
  const n = row.now
  let sev = 'mute'
  const up = (s) => { if (SEV_RANK[s] > SEV_RANK[sev]) sev = s }
  if (n.pendingWithoutGroup > 0 && !row.noGroupExpected) up('bad')
  // enrichRows judged each group by its queue's lines; a row built by hand
  // carries only the age, and is judged by the built-in two.
  const lag = row.lagSev !== undefined ? row.lagSev : (row.oldest === null ? null : lagVerdict(row.oldest, THRESHOLDS))
  if (lag) up(lag)
  if (row.acks >= 20 && row.ackOk < 0.5) up('bad')
  else if (row.acks >= 20 && row.ackOk < 0.9) up('warn')
  if (w.maxLagMs !== null && w.maxLagMs >= 60000) up('warn')
  if (sev === 'mute') {
    if (w.pushMessages + readsOf(w) > 0) sev = 'ok'
    else if (w.popEmpty > 0 || w.parkedAvg > 0) sev = 'ice'
  }
  return sev
}

/**
 * Enrich the endpoint's rows with everything the page derives.
 *
 * Derived fields, and what each is honest about:
 *   share   — reads (deliveries + Kafka fetches, {@link readsOf}) against the
 *             tenant's, so the number means "of the tenant" even when the rows
 *             are filtered, and a topic only Kafka clients read is not 0%.
 *   fetched — Kafka-fetched records (0 where the broker does not count them)
 *   kafkaOnly — read only by Kafka fetches: no pop and no empty poll, so a
 *             fill cannot exist, which is not the same as "nobody reads it"
 *   ackOk   — null under 5 acks (a 1-of-1 failure is not a 0% success rate)
 *   fill    — null under 5 polls, else pops / (pops + empty polls)
 *   oldest  — seconds, the MAX `maxTimeLag` over the groups of this row's
 *             queues; null when the row has no group at all (nothing to know),
 *             or none but inactive Kafka groups (`groupsInactive` says so)
 *
 * @param {object} payload GET /api/v1/analytics/workload response
 * @param {Map<string, Array<object>>} groupsByQueue queue -> consumer-group rows ('' / empty map when unknown)
 * @param {Map<string, {namespace: string, task: string, kafkaTopic?: boolean, feedRead?: boolean, readersUnknown?: boolean}>} queueMeta queue -> its namespace/task, whether the Kafka facade created it, whether a feed stream reads it, and whether its groups may be missing from their list
 * @param {'namespace'|'task'|'queue'} level how the rows are keyed
 * @param {(queue: string) => object} [linesFor] the lines in force for a queue
 * @returns {Array<object>} the payload rows plus name/level/acks/fetched/reads/kafkaOnly/share/ackOk/fill/oldest/lagSev/noGroupExpected/readersUnknown/groupsLagging/groupsN/groupsInactive/groupsUnknown/laggingGroups/touched/sev
 */
export function enrichRows(payload, groupsByQueue, queueMeta, level, linesFor) {
  if (!payload || !Array.isArray(payload.rows)) return []
  const groups = groupsByQueue || new Map()
  const meta = queueMeta || new Map()
  const keyOfQueue = level === 'queue'
    ? (q) => q
    : (q) => {
      const m = meta.get(q)
      return m ? (level === 'task' ? m.task : m.namespace) : null
    }
  // Messages on a queue with no consumer group are an alarm, unless Settings
  // says no reader is expected there or the Kafka facade created the queue
  // (see the header). A row may hold several queues and the payload does not
  // say which ones are without a group, so the row is let off only when EVERY
  // group-less queue of it is one of those.
  // A feed stream reads without a consumer group (queuesStore `feedReaders`).
  // One whose groups may be missing from their list is no alarm either.
  const unknown = (q) => meta.get(q)?.readersUnknown === true
  const expected = (q) => lagLines(linesFor, q).noReaderOk === true || meta.get(q)?.kafkaTopic === true || meta.get(q)?.feedRead === true || unknown(q)
  const groupless = new Map()
  if (level !== 'queue') {
    for (const q of meta.keys()) {
      if ((groups.get(q) || []).length) continue
      const key = keyOfQueue(q)
      if (!groupless.has(key)) groupless.set(key, [])
      groupless.get(key).push(q)
    }
  }
  const noGroupExpected = (key) => {
    if (level === 'queue') return expected(key)
    const queues = groupless.get(key) || []
    return queues.length > 0 && queues.every(expected)
  }
  const readersUnknown = (key) => (level === 'queue' ? unknown(key) : (groupless.get(key) || []).some(unknown))
  const tenantReads = readsOf(payload.tenant?.window)
  const fallbackName = level === 'task' ? '(no task)' : '(no namespace)'
  return payload.rows.map((r) => {
    const w = r.window
    const n = r.now
    const acks = w.ackSuccess + w.ackFailed
    const gl = groupLag(groups, keyOfQueue, r.key, linesFor)
    const fetched = fetchedOf(w)
    const reads = readsOf(w)
    const e = {
      ...r,
      name: level === 'queue' ? r.key : (r.key || fallbackName),
      level,
      acks,
      fetched,
      reads,
      kafkaOnly: fetched > 0 && w.popMessages + w.popEmpty === 0,
      share: tenantReads ? reads / tenantReads : 0,
      ackOk: acks >= 5 ? w.ackSuccess / acks : null,
      fill: (w.popMessages + w.popEmpty) >= 5 ? w.popMessages / (w.popMessages + w.popEmpty) : null,
      oldest: gl.groups ? gl.maxLag : null,
      lagSev: gl.groups ? gl.sev : null,
      noGroupExpected: noGroupExpected(r.key),
      readersUnknown: readersUnknown(r.key),
      groupsLagging: gl.lagging,
      groupsN: gl.groups,
      groupsInactive: gl.inactive,
      groupsUnknown: gl.unknown,
      laggingGroups: gl.bad,
      touched: n.queuesTouched > 0,
    }
    e.sev = severity(e)
    return e
  })
}

/**
 * Activity map cells: one row per group, one cell per bucket, sorted by
 * deliveries. `percent` is sqrt-scaled against the busiest cell on screen —
 * linear scaling makes every row but the top one black.
 *
 * @param {Array<object>} rows output of {@link enrichRows}
 * @returns {{max: number, rows: Array<{key: string, name: string, total: number,
 *           values: Array<{value: number|null, percent: number|null}>}>}}
 */
/**
 * Drop the last bucket while it is still open. Metrics land on minute
 * boundaries, so the bucket that contains `now` is always partial: drawn, it
 * is a phantom drop to zero on the right edge of every series, and it steals
 * the edge labels. Returns the payload itself when nothing needs trimming.
 */
export function trimOpenBucket(payload, now = Date.now()) {
  const b = payload?.buckets
  if (!Array.isArray(b) || !b.length) return payload
  const width = (payload.bucketMinutes || 1) * 60_000
  const last = new Date(b[b.length - 1]).getTime()
  if (!Number.isFinite(last) || last + width <= now) return payload
  const cut = (arr) => (Array.isArray(arr) ? arr.slice(0, b.length - 1) : arr)
  const cutSeries = (series) => Object.fromEntries(Object.entries(series || {}).map(([k, v]) => [k, cut(v)]))
  return {
    ...payload,
    buckets: cut(b),
    rows: (payload.rows || []).map((r) => ({ ...r, series: cutSeries(r.series) })),
    tenant: payload.tenant ? { ...payload.tenant, series: cutSeries(payload.tenant.series) } : payload.tenant,
  }
}

/**
 * The payload's tenant totals, with the parts an empty tenant leaves out.
 *
 * A tenant without queues is `tenant: {}` on the wire (the procedure's empty
 * object), and the counts strip reads `tenant.now.*` and `tenant.window.*`:
 * that answer is a tenant of zeros, not one still loading
 * (queen-mq/queen#140). A tenant that has its parts is returned as is.
 *
 * @param {object|null} payload a workload payload
 * @returns {object|null} `{queues, window, series, now}`, null without a tenant
 */
export function tenantTotals(payload) {
  const t = payload?.tenant
  if (!t) return null
  if (t.window && t.series && t.now) return t
  return {
    queues: t.queues ?? 0,
    window: t.window || blankWindow(),
    series: t.series || blankSeries((payload.buckets || []).length),
    now: t.now || blankNow(),
  }
}

/**
 * How the row spent its active buckets, by worst lag at pop. Only buckets
 * with a delivery count (a non-null maxLagMs) count as active.
 *
 * @param {object} row an enriched row
 * @returns {{buckets: number, under10s: number, from10to60: number, over60s: number}}
 */
// ---------------------------------------------------------------------------
// Comparing two windows
// ---------------------------------------------------------------------------

/**
 * The window to compare against. `previous` is the same length immediately
 * before; `yesterday` and `lastWeek` are the same clock window one day and
 * seven days earlier, which is what a daily or a weekly cycle wants.
 */
export function comparisonRange({ from, to }, mode) {
  const f = new Date(from).getTime()
  const t = new Date(to).getTime()
  const back = mode === 'yesterday' ? 86_400_000 : mode === 'lastWeek' ? 7 * 86_400_000 : (t - f)
  return { from: new Date(f - back), to: new Date(t - back) }
}

const WINDOW_KEYS = ['pushMessages', 'popMessages', 'fetchMessages', 'ackSuccess', 'ackFailed', 'popEmpty']

/**
 * Per-counter change of a window against its comparison window. `pct` is
 * null when the base is zero: "+∞%" is not a number anyone can act on, and
 * the absolute change is right there.
 */
export function windowDeltas(current, previous, keys = WINDOW_KEYS) {
  if (!current || !previous) return null
  const out = {}
  for (const k of keys) {
    const a = current[k]
    const b = previous[k]
    const ok = Number.isFinite(a) && Number.isFinite(b)
    out[k] = { abs: ok ? a - b : null, pct: ok && b > 0 ? (a - b) / b : null, prev: ok ? b : null }
  }
  return out
}

/** One series per bucket: the sum over rows, null where every row is null. */
export function totalSeries(rows, buckets, metric) {
  return (buckets || []).map((_, i) => rows.reduce((s, r) => {
    const v = (r.series[metric] || [])[i]
    return v === null || v === undefined ? s : (s === null ? v : s + v)
  }, null))
}

export function lagBudget(row) {
  const out = { buckets: 0, under10s: 0, from10to60: 0, over60s: 0 }
  for (const v of (row.series?.maxLagMs || [])) {
    if (v === null || v === undefined) continue
    out.buckets++
    if (v >= 60000) out.over60s++
    else if (v >= 10000) out.from10to60++
    else out.under10s++
  }
  return out
}

// ===========================================================================
// THE DEEPER LAYER
//
// Everything below answers a question the panels above cannot: not "who is
// busy" but "is this normal", "what does one push cost", "why are these rows
// in the DLQ", "where are the bytes". Same discipline as the rest of this
// file: pure, no Vue, and an unknown is null — never a zero.
//
// The inputs are the SAME workload payload (WORKLOAD_CONTRACT.md), fetched
// over two extra windows: 7d at hourly buckets for the weekly profile and the
// same-hour baseline, 24h at queue level for the efficiency ratios. Nothing
// here reads a raw metrics row.
// ===========================================================================

const DOW = ['Sun', 'Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat']
const round = (v, d) => (v === null || v === undefined || !Number.isFinite(v)
  ? null : Math.round(v * 10 ** d) / 10 ** d)

/** Empty 7x24 matrix of nulls — a cell stays null until a bucket lands in it. */
const emptyWeek = () => Array.from({ length: 7 }, () => new Array(24).fill(null))

/**
 * Day-of-week x hour-of-day profile of deliveries, in UTC.
 *
 * Every bucket of a 7d payload is dropped into its (weekday, hour) cell and
 * summed; a cell no bucket reached stays null, so an hour the window never
 * covered is drawn as "no bucket", not as a quiet hour. UTC on purpose: the
 * buckets are UTC and a local-time grid would smear a spike across two cells
 * for half the year.
 *
 * @param {object} payload7d a workload response over ~7 days, hourly buckets
 * @returns {{days: Array<string>, tenant: Array<Array<number|null>>,
 *            byKey: Map<string, Array<Array<number|null>>>, totals: Map<string, number>}}
 */
export function weeklyProfile(payload7d) {
  const out = { days: [], tenant: emptyWeek(), byKey: new Map(), totals: new Map() }
  if (!payload7d || !Array.isArray(payload7d.buckets)) return out
  const buckets = payload7d.buckets
  const days = new Set()
  const add = (m, dow, h, v) => { m[dow][h] = (m[dow][h] === null ? 0 : m[dow][h]) + v }

  const stamps = buckets.map((b) => {
    const d = new Date(b)
    days.add(b.slice(0, 10))
    return { dow: d.getUTCDay(), h: d.getUTCHours() }
  })
  out.days = [...days].sort()

  const tenantPop = payload7d.tenant?.series?.pop || []
  for (let i = 0; i < stamps.length; i++) {
    const v = tenantPop[i]
    if (v === null || v === undefined) continue
    add(out.tenant, stamps[i].dow, stamps[i].h, v)
  }
  for (const r of (payload7d.rows || [])) {
    const m = emptyWeek()
    let total = 0
    const pop = r.series?.pop || []
    for (let i = 0; i < stamps.length; i++) {
      const v = pop[i]
      if (v === null || v === undefined) continue
      add(m, stamps[i].dow, stamps[i].h, v)
      total += v
    }
    out.byKey.set(r.key, m)
    out.totals.set(r.key, total)
  }
  return out
}

/**
 * "Is this hour normal": the last COMPLETE bucket against the same hour on
 * every earlier day of the window.
 *
 * The final bucket of a live window is partial — it is still filling — so
 * comparing it to whole hours always reads as a collapse. The bucket before
 * it is the newest one that can be trusted, and the comparison set is every
 * bucket at the same UTC hour on an earlier calendar day (matched on the
 * timestamp, not by index arithmetic, so a payload with sub-hourly buckets
 * still lines up).
 *
 * `ratio`, `mean`, `min`, `max` and `z` are null when there is no earlier day
 * to compare with — one day of history is not a baseline.
 *
 * @param {object} payload7d a workload response over ~7 days, hourly buckets
 * @returns {{hour: string|null, index: number, label: string,
 *            rows: Array<{key: string, current: number|null, mean: number|null,
 *                         min: number|null, max: number|null, ratio: number|null,
 *                         z: number|null, days: number}>}}
 *          `rows[0].key` is `'*'` — the tenant.
 */
export function sameHourBaseline(payload7d) {
  const empty = { hour: null, index: -1, label: '', rows: [] }
  if (!payload7d || !Array.isArray(payload7d.buckets) || payload7d.buckets.length < 2) return empty
  const buckets = payload7d.buckets
  // The last bucket is still filling; the one before it is the newest whole one.
  const index = buckets.length - 2
  const hour = buckets[index]
  const at = new Date(hour)
  const peers = []
  for (let i = 0; i < index; i++) {
    const d = new Date(buckets[i])
    if (d.getUTCHours() === at.getUTCHours() && d.getUTCDate() !== at.getUTCDate()) peers.push(i)
  }

  const stat = (key, series) => {
    const current = series[index] ?? null
    const vals = peers.map((i) => series[i]).filter((v) => v !== null && v !== undefined)
    if (!vals.length) {
      return { key, current, mean: null, min: null, max: null, ratio: null, z: null, days: 0 }
    }
    const mean = vals.reduce((a, b) => a + b, 0) / vals.length
    const sd = Math.sqrt(vals.reduce((a, b) => a + (b - mean) ** 2, 0) / vals.length)
    return {
      key,
      current,
      mean: Math.round(mean),
      min: Math.min(...vals),
      max: Math.max(...vals),
      ratio: current === null ? null : (mean ? round(current / mean, 2) : null),
      z: current === null || vals.length < 2 || !sd ? null : round((current - mean) / sd, 1),
      days: vals.length,
    }
  }

  const rows = [stat('*', payload7d.tenant?.series?.pop || [])]
  for (const r of (payload7d.rows || [])) rows.push(stat(r.key, r.series?.pop || []))
  return {
    hour,
    index,
    label: `${DOW[at.getUTCDay()]} ${pad(at.getUTCHours())}:00 UTC`,
    rows,
  }
}

/**
 * What one queue's traffic costs, from the 24h queue-level payload.
 *
 * Every ratio has a denominator that can be zero and a meaning that dies with
 * it, so each is null rather than 0:
 *   fanout         reads (deliveries + Kafka fetches) per pushed message — null
 *                  with 0 pushes, which is the /transaction case (the
 *                  collector bumps transaction_count and attributes no push).
 *                  A topic only Kafka clients read fans out by its fetches: by
 *                  deliveries alone it would read as pushed and never read
 *   ackPerDelivery acks the counters attribute, per delivery — an ack made
 *                  inside /transaction is NOT counted here, so a low value
 *                  can mean "acked elsewhere", not "not acked"
 *   pushBatch      messages per push request; ackBatch, per ack request
 *   emptyPerDelivery empty polls paid per delivery
 *
 * @param {object} payload24h workload response, groupBy=queue, ~24h
 * @param {Map<string, Array<object>>} [groupsByQueue] queue -> consumer-group rows
 * @returns {Array<object>} one row per queue, reads desc
 */
export function efficiency(payload24h, groupsByQueue) {
  if (!payload24h || !Array.isArray(payload24h.rows)) return []
  const gs = groupsByQueue || new Map()
  return payload24h.rows.map((r) => {
    const w = r.window
    const pop = w.popMessages
    const fetch = fetchedOf(w)
    const ack = w.ackSuccess
    const acks = w.ackSuccess + w.ackFailed
    const known = gs.size ? (gs.get(r.key) || []).length : (r.now?.groups ?? 0)
    return {
      queue: r.key,
      namespace: r.namespace ?? null,
      push: w.pushMessages,
      pushReq: w.pushRequests,
      pop,
      fetch,
      popEmpty: w.popEmpty,
      ack,
      ackf: w.ackFailed,
      ackReq: w.ackRequests,
      trx: w.transactions,
      // The window's own partition churn — the liveness route reports
      // creations but deliberately no deletions, so this is where a delete
      // count can come from at all.
      partitionsCreated: w.partitionsCreated,
      partitionsDeleted: w.partitionsDeleted,
      groups: known,
      pending: r.now?.pending ?? null,
      deadLetter: r.now?.deadLetter ?? null,
      retainedBytes: r.now?.retainedBytes ?? null,
      partitions: r.now?.partitions ?? null,
      fanout: w.pushMessages > 0 ? round((pop + fetch) / w.pushMessages, 2) : null,
      ackPerDelivery: pop > 0 ? round(ack / pop, 3) : null,
      pushBatch: w.pushRequests > 0 ? round(w.pushMessages / w.pushRequests, 1) : null,
      ackBatch: w.ackRequests > 0 ? round(acks / w.ackRequests, 1) : null,
      emptyPerDelivery: pop > 0 ? round(w.popEmpty / pop, 2) : null,
      lagBudget: lagBudget(r),
    }
  }).sort((a, b) => (b.pop + b.fetch) - (a.pop + a.fetch))
}

// ===========================================================================
// FALLBACK: the same payload, rolled up in the browser.
//
// /api/v1/analytics/workload does not exist on any deployed broker yet, and a
// page that renders "not available" on every cluster is a page nobody sees.
// So: when the endpoint 404s, the view fetches the reads that DO exist
// (queue-ops for the window, status/queues + resources/queues for `now`, the
// consumer-group list for the group counts) and this function folds them into
// EXACTLY the contract-1 shape, so nothing downstream — enrichRows, findings,
// flowSeries, heatCells, the whole deeper layer — knows the difference.
//
// Two honest differences from the server-side procedure, both narrower rather
// than wider:
//   * `buckets` are the distinct buckets the ROWS carry, not a generate_series
//     over the window: a bucket in which nothing at all happened anywhere does
//     not appear (server-side it would appear, null in every series).
//   * `queues` / `queuesWithoutGroup` count the queues the queue list knows
//     about, so a queue created after the list was cached is missing from the
//     count until the next fetch.
// ===========================================================================

const num = (v) => (typeof v === 'number' && Number.isFinite(v) ? v : 0)

// The empty `window` / `series` / `now` of a group: what a group of no
// queues, or no rows in the window, adds up to.
const blankWindow = () => ({
  pushMessages: 0, pushRequests: 0, popMessages: 0, fetchMessages: 0, popEmpty: 0, ackRequests: 0,
  ackSuccess: 0, ackFailed: 0, transactions: 0, conflated: 0,
  partitionsCreated: 0, partitionsDeleted: 0, parkedAvg: 0, avgLagMs: null, maxLagMs: null,
})
const blankSeries = (n) => ({
  push: new Array(n).fill(null),
  pop: new Array(n).fill(null),
  fetch: new Array(n).fill(null),
  popEmpty: new Array(n).fill(null),
  ackFailed: new Array(n).fill(null),
  parked: new Array(n).fill(null),
  avgLagMs: new Array(n).fill(null),
  maxLagMs: new Array(n).fill(null),
})
const blankNow = () => ({
  pending: 0, processing: 0, deadLetter: 0, retainedBytes: 0, partitions: 0,
  groups: 0, queuesWithoutGroup: 0, pendingWithoutGroup: 0, queuesTouched: 0, queuesActive: 0,
})

/**
 * Fold the pre-workload endpoints into a contract-1 workload payload.
 *
 * @param {object} input
 * @param {object|Array} input.ops GET /api/v1/analytics/queue-ops (payload or its `series`)
 * @param {Array<object>} [input.statusQueues] GET /api/v1/status/queues rows (pending/processing/deadLetter/partitions)
 * @param {Array<object>} [input.resourceQueues] GET /api/v1/resources/queues rows (namespace/task/retainedBytes)
 * @param {Array<object>} [input.consumerGroups] GET /api/v1/consumer-groups rows
 * @param {'namespace'|'task'|'queue'} [input.groupBy]
 * @param {string} [input.namespace] / [input.task] / [input.queue] exact-match filters, as the endpoint takes them
 * @param {Date|string} [input.capturedAt]
 * @returns {object} the WORKLOAD_CONTRACT.md payload
 */
export function rollupFromQueueOps(input = {}) {
  const groupBy = input.groupBy || 'namespace'
  const series = Array.isArray(input.ops) ? input.ops : (input.ops?.series || [])
  const status = input.statusQueues || []
  const resource = input.resourceQueues || []
  const cgs = input.consumerGroups || []

  // queue -> namespace/task, and the full queue set: a queue with no metrics
  // row in the window is still a queue of the group (`queues`, and the
  // no-consumer-group rules depend on it).
  const meta = new Map()
  for (const q of resource) {
    if (!q?.name) continue
    meta.set(q.name, { namespace: q.namespace || '', task: q.task || '' })
  }
  const statusByQueue = new Map()
  for (const q of status) {
    const name = q?.name || q?.queueName || q?.queue
    if (!name) continue
    statusByQueue.set(name, q)
    if (!meta.has(name)) meta.set(name, { namespace: q.namespace || '', task: q.task || '' })
  }
  const bytesByQueue = new Map()
  for (const q of resource) if (q?.name) bytesByQueue.set(q.name, num(q.retainedBytes))

  const groupsPerQueue = new Map()
  for (const g of cgs) {
    const q = g?.queueName
    if (!q) continue
    groupsPerQueue.set(q, (groupsPerQueue.get(q) || 0) + 1)
  }

  const keyOf = (queue) => {
    if (groupBy === 'queue') return queue
    const m = meta.get(queue)
    if (!m) return null
    return groupBy === 'task' ? m.task : m.namespace
  }
  const passes = (queue) => {
    const m = meta.get(queue) || { namespace: '', task: '' }
    if (input.queue !== undefined && input.queue !== null && queue !== input.queue) return false
    if (input.namespace !== undefined && input.namespace !== null && m.namespace !== input.namespace) return false
    if (input.task !== undefined && input.task !== null && m.task !== input.task) return false
    return true
  }

  const buckets = [...new Set(series.map((s) => s.bucket))].sort()
  const bucketIndex = new Map(buckets.map((b, i) => [b, i]))

  // Accumulators the payload does not carry: the pop-weighted lag numerator,
  // the per-queue parked averages, and per (group, bucket) lag weights.
  const mk = () => ({
    window: blankWindow(), series: blankSeries(buckets.length), now: blankNow(),
    queues: new Set(), touched: new Set(), active: new Map(),
    lagNum: 0, lagDen: 0, parked: new Map(),
    bucketLag: new Map(), bucketParked: new Map(),
  })

  const groups = new Map()
  const tenant = mk()
  const groupOf = (key) => {
    if (!groups.has(key)) groups.set(key, mk())
    return groups.get(key)
  }

  // Every queue of the tenant belongs to the tenant totals; only the ones that
  // pass the filters belong to a row (exactly as the endpoint scopes them).
  for (const [queue] of meta) {
    tenant.queues.add(queue)
    if (!passes(queue)) continue
    const key = keyOf(queue)
    if (key === null) continue
    groupOf(key).queues.add(queue)
  }

  const addRow = (acc, row) => {
    const w = acc.window
    const i = bucketIndex.get(row.bucket)
    w.pushMessages += num(row.pushMessages)
    w.pushRequests += num(row.pushRequests)
    w.popMessages += num(row.popMessages)
    w.fetchMessages += num(row.fetchMessages)
    w.popEmpty += num(row.popEmpty)
    w.ackRequests += num(row.ackRequests)
    w.ackSuccess += num(row.ackSuccess)
    w.ackFailed += num(row.ackFailed)
    w.transactions += num(row.transactions)
    w.partitionsCreated += num(row.partitionsCreated)
    w.partitionsDeleted += num(row.partitionsDeleted)
    acc.touched.add(row.queueName)
    acc.active.set(row.queueName,
      (acc.active.get(row.queueName) || 0) + num(row.pushMessages) + num(row.popMessages) + num(row.fetchMessages))
    const parked = acc.parked.get(row.queueName) || { sum: 0, n: 0 }
    parked.sum += num(row.parkedCount)
    parked.n += 1
    acc.parked.set(row.queueName, parked)
    if (i === undefined) return
    const s = acc.series
    s.push[i] = num(s.push[i]) + num(row.pushMessages)
    s.pop[i] = num(s.pop[i]) + num(row.popMessages)
    s.fetch[i] = num(s.fetch[i]) + num(row.fetchMessages)
    s.popEmpty[i] = num(s.popEmpty[i]) + num(row.popEmpty)
    s.ackFailed[i] = num(s.ackFailed[i]) + num(row.ackFailed)
    // parked is a gauge: per-queue average within the bucket, summed across
    // queues — one row per (queue, bucket) here, so the average is the value.
    s.parked[i] = num(s.parked[i]) + num(row.parkedCount)
    const pops = num(row.popMessages)
    if (pops > 0 && row.avgLagMs !== null && row.avgLagMs !== undefined) {
      acc.lagNum += Number(row.avgLagMs) * pops
      acc.lagDen += pops
      const b = acc.bucketLag.get(i) || { num: 0, den: 0, max: null }
      b.num += Number(row.avgLagMs) * pops
      b.den += pops
      const mx = row.maxLagMs === null || row.maxLagMs === undefined ? null : Number(row.maxLagMs)
      if (mx !== null && (b.max === null || mx > b.max)) b.max = mx
      acc.bucketLag.set(i, b)
      if (mx !== null && (w.maxLagMs === null || mx > w.maxLagMs)) w.maxLagMs = mx
    }
  }

  for (const row of series) {
    if (!row?.queueName) continue
    addRow(tenant, row)
    if (!passes(row.queueName)) continue
    const key = keyOf(row.queueName)
    if (key === null) continue
    addRow(groupOf(key), row)
  }

  const finish = (acc) => {
    const w = acc.window
    w.avgLagMs = acc.lagDen ? Math.round(acc.lagNum / acc.lagDen) : null
    // parkedAvg: per-queue AVG over ITS rows, then SUM across queues.
    let parkedAvg = 0
    for (const p of acc.parked.values()) parkedAvg += p.n ? p.sum / p.n : 0
    w.parkedAvg = Math.round(parkedAvg * 100) / 100
    for (const [i, b] of acc.bucketLag) {
      acc.series.avgLagMs[i] = b.den ? Math.round(b.num / b.den) : null
      acc.series.maxLagMs[i] = b.max
    }
    const now = acc.now
    for (const queue of acc.queues) {
      const st = statusByQueue.get(queue) || {}
      const m = st.messages || {}
      now.pending += num(m.pending ?? st.pending)
      now.processing += num(m.processing ?? st.processing)
      now.deadLetter += num(m.deadLetter ?? m.dead_letter ?? st.deadLetter)
      now.partitions += num(st.partitions ?? st.partitionCount)
      now.retainedBytes += num(bytesByQueue.get(queue))
      const g = groupsPerQueue.get(queue) || 0
      now.groups += g
      if (g === 0) {
        now.queuesWithoutGroup += 1
        now.pendingWithoutGroup += num(m.pending ?? st.pending)
      }
    }
    now.queuesTouched = [...acc.touched].filter((q) => acc.queues.has(q)).length
    now.queuesActive = [...acc.active].filter(([q, v]) => v > 0 && acc.queues.has(q)).length
    return { queues: acc.queues.size, window: w, series: acc.series, now }
  }

  const rows = [...groups.entries()].map(([key, acc]) => {
    const done = finish(acc)
    const row = { key, ...done }
    if (groupBy === 'queue') {
      const m = meta.get(key) || { namespace: '', task: '' }
      return { key, namespace: m.namespace, task: m.task, ...done }
    }
    return row
  }).sort((a, b) => readsOf(b.window) - readsOf(a.window))

  const capturedAt = input.capturedAt ? new Date(input.capturedAt) : new Date()
  const from = input.ops?.timeRange?.from || (buckets.length ? buckets[0] : capturedAt.toISOString())
  const to = input.ops?.timeRange?.to || capturedAt.toISOString()
  return {
    timeRange: { from, to },
    bucketMinutes: input.ops?.bucketMinutes ?? 0,
    groupBy,
    buckets,
    rows,
    tenant: finish(tenant),
    // queue-ops says which nodes its gather lacked, and the rollup lacks them
    // too. Passed on only when said: a broker that does not say is not one
    // that answered completely.
    ...(Array.isArray(input.ops?.nodesMissing) ? { nodesMissing: input.ops.nodesMissing } : {}),
    computedClientSide: true,
  }
}
