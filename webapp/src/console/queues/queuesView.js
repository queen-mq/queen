// The Queues list, as data: each queue's row, what a search, a switch or a
// namespace leaves of them, the order they stay in, what each namespace
// stores, the queues that keep every message, and the New queue form's draft. The rule of what
// needs you is the app's one rule (useAttention.queueAttention over the last
// hour), so this page, the Overview and a queue's own page never disagree.
//
// Pure: no Vue, no '@/' imports, so test/queues-page.test.js holds it against
// stage-shaped answers. Numbers stay numbers here; the page words them with
// the console's helpers (fmt, rate, span).
import { queueAttention, groupAttention } from '../../composables/useAttention.js'
import { perSecond } from '../words.js'
import { feedQueueState } from '../streams/feedStreams.js'
import { ackFailureSeverity, SEV_BAD, SEV_WARN } from '../../composables/useSeverity.js'
import { queueMatches } from '../../composables/navigation.js'
import {
  OPTION_DEFAULTS, OPTION_META, buildBody, existingQueueName, queueNameError, readFormValue, validate, EDITABLE_OPTIONS, configDiff, readFormValues,
} from '../../composables/useQueueConfig.js'
import { READER_KEEPS, fromLabel, readingOptions, routeOf } from './routeView.js'

export const QUEUE_MODE = '__QUEUE_MODE__'
/** The workload read the shared store makes is one hour, in one-minute buckets. */
export const HOUR_S = 3600

const num = (v) => {
  if (v === null || v === undefined || v === '') return null
  const x = Number(v)
  return Number.isFinite(x) ? x : null
}
const RANK = { [SEV_BAD]: 2, [SEV_WARN]: 1 }
export const toneOf = (sev) => (sev === SEV_BAD ? 'red' : sev === SEV_WARN ? 'amber' : '')
const byLag = (a, b) => (num(b.maxTimeLag) || 0) - (num(a.maxTimeLag) || 0)

/** The last `n` complete minutes' mean a second, quiet minutes as 0 (words.js, every page's rule). */
export { perSecond }

/** A minute series for a small line: complete minutes only, leading gaps dropped, other gaps as 0. */
export function sparkValues(minutes) {
  const done = (minutes || []).slice(0, -1)
  const first = done.findIndex((v) => v != null)
  return first < 0 ? [] : done.slice(first).map((v) => (v == null ? 0 : v))
}

/**
 * The group that stands for a queue (the Overview's readerOf): its worst live
 * one by lag, else its one named group, else how many, else queue mode.
 */
export function readerOf(all = [], live = []) {
  const named = all.filter((g) => g.name !== QUEUE_MODE)
  const worst = [...live].sort(byLag)[0]
  if (worst && worst.name !== QUEUE_MODE) return { label: worst.name, mono: true }
  if (named.length === 1) return { label: named[0].name, mono: true }
  if (named.length > 1) return { label: `${named.length} groups`, mono: false }
  return { label: 'queue mode', mono: false }
}

/**
 * What a row's State cell says, or null when there is nothing to say.
 *   { kind: 'acks'|'lag'|'noReader'|'feed'|'catching', word, tone, eta?, title? }
 * A queue behind whose readers take less than arrives is "Not draining";
 * one draining faster than it fills, with nothing flagged, is "Catching up"
 * (eta: seconds to empty at that pace). `feed` is what a queue that only feed
 * streams read says instead (feedStreams.feedQueueState).
 */
export function stateOf({ issue = null, pending = 0, inS = null, outS = null, feed = null } = {}) {
  if (issue?.reason === 'acks') return { kind: 'acks', word: 'Failing', tone: toneOf(issue.sev) }
  if (issue?.reason === 'lag') {
    const growing = inS != null && outS != null && outS < inS
    return { kind: 'lag', word: growing ? 'Not draining' : 'Behind', tone: toneOf(issue.sev) }
  }
  if (issue?.reason === 'noReader') return { kind: 'noReader', word: 'No reader', tone: 'amber' }
  if (feed) return feed
  if ((pending || 0) > 0 && inS != null && outS != null && outS > inS) {
    return { kind: 'catching', word: 'Catching up', tone: '', eta: pending / (outS - inS) }
  }
  return null
}

/**
 * Every queue as a row, from the shared stores' answers:
 *   queues   GET /api/v1/resources/queues          (queuesStore.queues)
 *   groups   GET /api/v1/consumer-groups           (groupsStore.groups; null = not read)
 *   ops      the hour's totals by queue            (queueOpsStore.ops; Map or null)
 *   series   the hour's minutes by queue           (queueOpsStore.series; Map or null)
 * `inHour` / `ackHour` are the hour's counts (arrived, acked with success);
 * the page divides them by HOUR_S. `lag` is the worst live group's age of
 * its oldest unread message, in seconds.
 */
export function queueRows({ queues = [], groups = null, ops = null, series = null, linesFor } = {}) {
  const byQueue = new Map()
  for (const g of groups || []) {
    if (!g?.queueName) continue
    if (!byQueue.has(g.queueName)) byQueue.set(g.queueName, [])
    byQueue.get(g.queueName).push(g)
  }
  const issues = groups == null ? new Map() : new Map(queueAttention(queues, groups, linesFor, ops).map((i) => [i.name, i]))
  const out = []
  for (const q of queues || []) {
    if (!q?.name) continue
    const route = routeOf(q)
    const all = byQueue.get(q.name) || []
    const live = all.filter((g) => groupAttention(g, linesFor) !== 'mute')
    const worst = [...live].sort(byLag)[0] || null
    const hour = typeof ops?.get === 'function' ? ops.get(q.name) || null : null
    const minutes = typeof series?.get === 'function' ? series.get(q.name) || null : null
    const issue = issues.get(q.name) || null
    const pending = num(q.messages?.pending)
    const inS = minutes ? perSecond(minutes.push) : null
    const outS = minutes ? perSecond(minutes.pop) : null
    const lag = worst ? num(worst.maxTimeLag) : null
    // Read by feed streams and by no consumer group: nothing here is acked,
    // so nothing waits either; the State cell says who reads it.
    const feed = all.length === 0 ? feedQueueState(q.feedReaders, pending) : null
    out.push({
      name: q.name,
      ns: typeof q.namespace === 'string' ? q.namespace : '',
      task: typeof q.task === 'string' ? q.task : '',
      pending,
      dead: num(q.messages?.deadLetter),
      partitions: num(q.partitions),
      stored: num(q.retainedBytes),
      keeps: keepsEverything(q),
      named: all.filter((g) => g.name !== QUEUE_MODE).length,
      groupNames: all.filter((g) => g.name !== QUEUE_MODE).map((g) => g.name),
      queueMode: all.some((g) => g.name === QUEUE_MODE),
      groupsKnown: groups != null,
      lag: lag && lag > 0 ? lag : null,
      inHour: hour ? num(hour.pushMessages) ?? 0 : null,
      ackHour: hour ? num(hour.ackSuccess) ?? 0 : null,
      failedHour: hour ? num(hour.ackFailed) ?? 0 : null,
      spark: minutes ? sparkValues(minutes.push) : null,
      sev: issue?.sev || null,
      issue,
      state: stateOf({ issue, pending, inS, outS, feed }),
      feedOnly: feed !== null,
      feedReaders: Array.isArray(q.feedReaders) ? q.feedReaders : [],
      // A reading queue's quiet label, "from orders" (routeView.fromLabel), and every source it reads.
      from: fromLabel(route),
      sources: route?.reading ? route.from.map((s) => s.queue) : [],
      reader: all.length ? readerOf(all, live) : null,
      inS,
      outS,
    })
  }
  return out
}

// ---- what is listed -------------------------------------------------------------

export const SHOWS = ['all', 'needs', 'waiting']

export function inShow(row, show) {
  if (show === 'needs') return !!row.sev
  if (show === 'waiting') return (row.pending || 0) > 0
  return true
}

/** The rows a search (name, namespace or task), the switch and a namespace leave. `ns` null: every one; '': those with none. */
export function listed(rows = [], { find = '', show = 'all', ns = null } = {}) {
  return rows.filter((r) => inShow(r, show) && (ns === null || r.ns === ns)
    && queueMatches({ name: r.name, namespace: r.ns, task: r.task }, find))
}

// ---- order -------------------------------------------------------------------

/** What the list can be sorted by, and how each reads its row. */
export const SORTS = {
  waiting: { label: 'Waiting', get: (r) => r.pending },
  oldest: { label: 'Oldest', get: (r) => r.lag },
  in: { label: 'In a second', get: (r) => r.inHour },
  acked: { label: 'Acked a second', get: (r) => r.ackHour },
  dead: { label: 'Dead letters', get: (r) => r.dead },
  partitions: { label: 'Partitions', get: (r) => r.partitions },
  groups: { label: 'Groups', get: (r) => (r.groupsKnown ? r.named : null) },
  stored: { label: 'Stored', get: (r) => r.stored },
  name: { label: 'Name', get: (r) => r.name, text: true },
}

/**
 * The usual order: what needs you (the worst first, then the most waiting),
 * what is catching up on its own, then the busiest in the last hour. As for a
 * sort, it is taken once, name -> rank, and kept.
 */
export function usualOrder(rows = []) {
  const level = (r) => (r.sev ? 0 : r.state?.kind === 'catching' ? 1 : 2)
  const list = [...rows].sort((a, b) => level(a) - level(b)
    || (level(a) === 0 ? (RANK[b.sev] || 0) - (RANK[a.sev] || 0) : 0)
    || (level(a) < 2 ? (b.pending || 0) - (a.pending || 0) : (b.inHour || 0) - (a.inHour || 0))
    || a.name.localeCompare(b.name))
  return new Map(list.map((r, i) => [r.name, i]))
}

/** A click on a column: largest first (names from A), then the other way, then the usual order. */
export function nextSort(current, key) {
  const first = SORTS[key]?.text ? 'asc' : 'desc'
  if (!current || current.key !== key) return { key, dir: first }
  if (current.dir === first) return { key, dir: first === 'asc' ? 'desc' : 'asc' }
  return null
}

/**
 * The order of a sort as it stood when the header was clicked: name -> rank.
 * The page keeps it until the next click, so a refresh updates the numbers
 * in place and never moves a row. Unknown values go last either way.
 */
export function snapshotOrder(rows = [], { key, dir } = {}) {
  const { get, text } = SORTS[key] || {}
  if (!get) return null
  const sign = dir === 'asc' ? 1 : -1
  const list = [...rows].sort((a, b) => {
    if (text) return sign * String(get(a)).localeCompare(String(get(b)))
    const va = num(get(a)); const vb = num(get(b))
    if (va == null && vb == null) return a.name.localeCompare(b.name)
    if (va == null) return 1
    if (vb == null) return -1
    return sign * (va - vb) || a.name.localeCompare(b.name)
  })
  return new Map(list.map((r, i) => [r.name, i]))
}

/** The rows in a kept order; one it does not know (a new queue) goes last, by name. */
export function inOrder(rows = [], rank = null) {
  const at = (r) => (rank?.has(r.name) ? rank.get(r.name) : Infinity)
  return [...rows].sort((a, b) => {
    const x = at(a); const y = at(b)
    return x === y ? a.name.localeCompare(b.name) : x - y
  })
}

/**
 * What each namespace stores, the most first, as [{ ns, queues, bytes }].
 * '' is the queues with none. `bytes` is null when no queue of it says.
 */
export function storedBy(rows = []) {
  const by = new Map()
  for (const r of rows) {
    const g = by.get(r.ns) || { ns: r.ns, queues: 0, bytes: null }
    g.queues += 1
    if (r.stored != null) g.bytes = (g.bytes ?? 0) + r.stored
    by.set(r.ns, g)
  }
  return [...by.values()].sort((a, b) => (b.bytes ?? -1) - (a.bytes ?? -1) || (a.ns === '') - (b.ns === '') || a.ns.localeCompare(b.ns))
}

/**
 * Whether nothing ever deletes what a queue stores: no retention in force (its
 * switch off, or on with no time set) and no age eviction, which needs no
 * switch. A reading queue keeps what its sources keep, so it is never one.
 */
export function keepsEverything(q) {
  const o = q?.options
  if (!o || routeOf(q)?.reading) return false
  const on = o.retentionEnabled === true && ((num(o.retentionSeconds) || 0) > 0 || (num(o.completedRetentionSeconds) || 0) > 0)
  return !on && !((num(o.maxWaitTimeSeconds) || 0) > 0)
}

/**
 * The sum of the queues listed: what waits, arrivals and acks over the hour, dead letters
 * and partitions added up; Oldest the oldest of any of them; Groups the
 * consumer groups that read at least one of them, each once; the hour's line
 * the minutes added up, the newest aligned. A sum of nothing known is null.
 */
export function namespaceTotals(rows = []) {
  const sum = (pick) => {
    let s = null
    for (const r of rows) {
      const v = pick(r)
      if (v != null && Number.isFinite(v)) s = (s ?? 0) + v
    }
    return s
  }
  const lags = rows.map((r) => r.lag).filter((v) => v != null && v > 0)
  const known = rows.some((r) => r.groupsKnown)
  const names = new Set()
  for (const r of rows) for (const n of r.groupNames || []) names.add(n)
  return {
    // A queue only feed streams read holds nothing that waits (its row says –).
    pending: sum((r) => (r.feedOnly ? null : r.pending)),
    lag: lags.length ? Math.max(...lags) : null,
    inHour: sum((r) => r.inHour),
    ackHour: sum((r) => r.ackHour),
    dead: sum((r) => r.dead),
    partitions: sum((r) => r.partitions),
    groups: known ? names.size : null,
    spark: sumSparks(rows.map((r) => r.spark)),
  }
}

/** Minute lines added up, aligned on their newest minute; null when none has one. */
export function sumSparks(sparks = []) {
  const lines = sparks.filter((s) => Array.isArray(s) && s.length)
  if (!lines.length) return null
  const len = Math.max(...lines.map((s) => s.length))
  const out = new Array(len).fill(0)
  for (const s of lines) for (let i = 0; i < s.length; i++) out[len - s.length + i] += s[i] || 0
  return out
}

// ---- the line on top -----------------------------------------------------------

/**
 * The state of every queue, for one sentence:
 *   { kind: 'loading' }                       nothing read yet
 *   { kind: 'unknown' }                       the consumer groups did not answer
 *   { kind: 'issues', tone, names, more }     queues that need you, worst first
 *   { kind: 'tenant', tone, failed, total }   acks fail across queues, no single one past its line
 *   { kind: 'fine' }                          every queue drains on its own
 * `tenant` is the Overview's own issue (useOverview tenantAcks), so both say it.
 */
export function queuesVerdict({ rows = [], loaded = false, groupsKnown = false, ops = null, lines } = {}) {
  if (!loaded) return { kind: 'loading' }
  if (!groupsKnown) return { kind: 'unknown' }
  const flagged = rows.filter((r) => r.sev)
    .sort((a, b) => (RANK[b.sev] || 0) - (RANK[a.sev] || 0) || (b.pending || 0) - (a.pending || 0) || a.name.localeCompare(b.name))
  if (flagged.length) {
    return {
      kind: 'issues',
      tone: toneOf(flagged[0].sev),
      names: flagged.slice(0, 2).map((r) => r.name),
      more: Math.max(0, flagged.length - 2),
      count: flagged.length,
      only: rows.length === flagged.length,
    }
  }
  if (ops && typeof ops.values === 'function') {
    let failed = 0; let ok = 0
    for (const o of ops.values()) { failed += num(o.ackFailed) || 0; ok += num(o.ackSuccess) || 0 }
    const sev = ackFailureSeverity({ failed, succeeded: ok }, lines)
    if (sev === SEV_BAD || sev === SEV_WARN) return { kind: 'tenant', tone: toneOf(sev), failed, total: failed + ok }
  }
  return { kind: 'fine' }
}

// ---- New queue -------------------------------------------------------------------

/**
 * The New queue form as the call it makes. `/configure` creates and merges in
 * one route: `mode: 'merge'` (the old QueueConfigModal's create) keeps a race
 * with someone creating the same name from resetting that queue, and a name
 * the listing already has is refused here rather than turned into an edit.
 * The form's own fields go on the wire explicitly; every other option takes
 * the broker's default.
 *   form   { name, namespace, task, leaseTime, retryLimit } (strings, as typed)
 *          and, for a queue that reads other queues, `reads: true` with
 *          { from, where, partitionMode, partitionField, start } (routeView.readingOptions)
 *   known  anything with .has / .get by name (queuesStore.queueMeta)
 * A reading queue keeps what its sources keep: the options it refuses
 * (READER_KEEPS) are never sent for it, whatever the form still holds.
 */
export function newQueueDraft(form = {}, known = null) {
  const raw = typeof form.name === 'string' ? form.name : ''
  const name = raw.trim()
  const nameError = queueNameError(raw)
  const exists = existingQueueName(raw, known)
  const reading = form.reads === true ? readingOptions(form, { name, known }) : null
  const lease = readFormValue(OPTION_META.leaseTime, form.leaseTime)
  const retries = readFormValue(OPTION_META.retryLimit, form.retryLimit)
  // Every other option the form carries: only those that differ from the
  // broker's defaults are sent, so the queue gets the defaults for the rest.
  // A cleared field means "the default", which a new queue already has.
  const others = EDITABLE_OPTIONS.map((o) => o.key)
    .filter((k) => k !== 'leaseTime' && k !== 'retryLimit' && k in form && !(reading && READER_KEEPS.includes(k)))
  const extra = configDiff(OPTION_DEFAULTS, readFormValues(Object.fromEntries(others.map((k) => [k, form[k]]))))
  for (const k of Object.keys(extra)) if (extra[k] === null) delete extra[k]
  const errors = { ...validate({ leaseTime: lease, retryLimit: retries, ...extra }), ...(reading?.errors || {}) }
  const namespace = String(form.namespace ?? '').trim()
  const task = String(form.task ?? '').trim()
  const options = {}
  if (namespace) options.namespace = namespace
  if (task) options.task = task
  if (reading) Object.assign(options, reading.options)
  options.leaseTime = lease ?? OPTION_DEFAULTS.leaseTime
  options.retryLimit = retries ?? OPTION_DEFAULTS.retryLimit
  Object.assign(options, extra)
  const ok = !nameError && !exists && !Object.keys(errors).length
  return {
    name,
    namespace,
    task,
    nameError,
    exists,
    existsIn: exists && typeof known?.get === 'function' ? (known.get(exists)?.namespace ?? '') : null,
    errors,
    ok,
    leaseTime: options.leaseTime,
    retryLimit: options.retryLimit,
    extra,
    reading,
    body: buildBody({ queue: name, options, mode: 'merge' }),
  }
}
