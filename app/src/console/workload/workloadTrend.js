// How the work changes: a window against the window compared with, row by
// row, and the three charts under the rows. Pure: test/workload-trend.test.js.
//
// A broker keeps a day of queue history unless QUEEN_DASH_QUEUE_RETENTION_H
// says more. So a long window, or the one compared with, may be recorded only
// in part: a rate is over the part that was (recordedSpan), and two windows
// are compared only when both were recorded (comparable).
import { totalSeries } from '../../composables/useWorkload.js'
import { span } from '../words.js'
import { compareWords, measureOf, measureTotal, pct } from './workloadViews.js'

const widthOf = (minutes) => Math.max(1, Number(minutes) || 1) * 60_000

/**
 * The part of a window its read has rows for: from its first recorded bucket
 * to its end. null when nothing was recorded.
 * @returns {{ from: number, whole: number, to: number, seconds: number, share: number }|null}
 *   `share` is how much of the window that is, 0..1; `whole` is where its
 *   first whole bucket begins: the one the history begins inside is cut, and
 *   drawn it would be a ramp
 */
export function recordedSpan(payload, { from, to } = {}) {
  const buckets = payload?.buckets || []
  const series = Object.values(payload?.tenant?.series || {}).filter(Array.isArray)
  const first = buckets.findIndex((_, i) => series.some((s) => s[i] !== null && s[i] !== undefined))
  if (first < 0 || !(to > from)) return null
  const at = Date.parse(buckets[first])
  // The window begins inside a bucket, so its first whole one comes a little later.
  const width = widthOf(payload.bucketMinutes)
  const start = !Number.isFinite(at) || at <= from + 2 * width ? from : at
  return { from: start, whole: start === from ? from : Math.min(at + width, to), to, seconds: Math.max(60, (to - start) / 1000), share: (to - start) / (to - from) }
}

/** Enough of the window compared with was recorded to compare with it. */
export const comparable = (recorded) => !!recorded && recorded.share >= 0.9

/** What a row did of a measure: a second, or as it is for what is no rate (parked polls). */
export const rateOver = (row, measure, seconds) => (measureOf(measure).rate ? measureTotal(row, measure) / Math.max(1, seconds || 1) : measureTotal(row, measure))

/**
 * A change in words: "+85%", "−3%", "0%", "×12" from ten times up, "new" from
 * none, "–" for none then and none now. null when there is nothing to compare
 * with. `by` is the ratio less one, to order and judge it by.
 */
export function change(now, then) {
  if (now === null || now === undefined || then === null || then === undefined) return null
  if (!then) return now ? { text: 'new', by: Infinity } : { text: '–', by: 0 }
  const r = now / then
  if (r >= 10) return { text: `×${Math.round(r).toLocaleString('en-US')}`, by: r - 1 }
  const p = Math.round((r - 1) * 100)
  return { text: p === 0 ? '0%' : `${p > 0 ? '+' : '−'}${Math.abs(p)}%`, by: r - 1 }
}

/**
 * The rows, with their groups counted from the groups list (enrichRows'
 * groupsN), as every other page counts them. The workload read leaves out a
 * filtered group: it reads its queue through a hidden one.
 */
export const countGroups = (rows) => rows.map((r) => ({ ...r, now: { ...r.now, groups: r.groupsN } }))

/** The rows added up: what a scope did over the window, and what it holds now. */
export function sumRows(rows) {
  const out = { queues: 0, window: {}, now: {} }
  for (const r of rows || []) {
    out.queues += r.level === 'queue' ? 1 : Number(r.queues) || 0
    for (const part of ['window', 'now']) {
      for (const [k, v] of Object.entries(r[part] || {})) {
        if (typeof v === 'number' && !/LagMs$/.test(k)) out[part][k] = (out[part][k] || 0) + v
      }
    }
  }
  return out
}

/**
 * A measure over time, as [ms, value]: a rate is a second. A bucket with no
 * row is 0, since a queue writes one only for a minute in which something
 * happened; before the history begins (`from`) nothing is known. `shift`
 * moves the window compared with over this one.
 */
export function linePoints(values, { buckets = [], bucketMinutes = 1, measure = 'push', from = -Infinity, shift = 0 } = {}) {
  const width = widthOf(bucketMinutes)
  const div = measureOf(measure).rate ? width / 1000 : 1
  return buckets.map((b, i) => {
    const t = Date.parse(b)
    return [t + width / 2 + shift, t + width <= from ? null : (values?.[i] ?? 0) / div]
  })
}

/**
 * The rows that changed the most, either way, the biggest change first; with
 * nothing to compare with, the busiest. A row that did nothing is none of them.
 * @param {Map<string, object>|null} prev the compared window's rows by key
 */
export function moverKeys(rows, prev, { measure = 'push', count = 2 } = {}) {
  return (rows || [])
    .map((r) => {
      const now = measureTotal(r, measure)
      const then = prev ? measureTotal(prev.get(r.key), measure) : 0
      return { key: r.key, now, most: Math.max(now, then), by: prev ? Math.abs(now - then) : now }
    })
    .filter((x) => x.most > 0)
    .sort((a, b) => b.by - a.by || b.now - a.now || String(a.key).localeCompare(String(b.key)))
    .slice(0, count)
    .map((x) => x.key)
}

/**
 * The three charts: the whole scope, then the rows that changed the most
 * (`movers`). With fewer than two of those (one namespace, one queue), the
 * whole scope again by its next measures, so each chart says something.
 * @returns {Array<{ id: string, key: string|null, measure: string }>} `key` null: the whole scope
 */
export function chartsOf(rows, movers, measure) {
  const out = [{ id: 'all', key: null, measure }]
  if ((rows || []).length > 1) for (const key of movers) out.push({ id: `row:${key}`, key, measure })
  for (const m of ['push', 'pop', 'popEmpty', 'ackFailed']) if (out.length < 3 && m !== measure) out.push({ id: m, key: null, measure: m })
  return out.slice(0, 3)
}

/** One row's values of a measure, or the whole scope's. */
export const valuesOf = (rows, key, buckets, measure) => (key === null ? totalSeries(rows || [], buckets, measure) : (rows || []).find((r) => r.key === key)?.series?.[measure] || [])

// ---- words ------------------------------------------------------------------

const PERIOD = { 15: ['in 15 minutes', '15 minutes ago'], 60: ['in an hour', 'an hour ago'], 360: ['in 6 hours', '6 hours ago'], 1440: ['in a day', 'a day ago'], 10080: ['in a week', 'a week ago'] }

/**
 * The window compared with, in the words of a change: { in: "in an hour",
 * ago: "an hour ago", short: "the hour before", then: "before" }. `then` is
 * the least that says it, beside a number.
 */
export function comparedWords(mode, win) {
  const of = (minutes) => PERIOD[minutes] || [`in ${span(minutes * 60)}`, `${span(minutes * 60)} ago`]
  const [within, ago] = of(mode === 'yesterday' ? 1440 : mode === 'lastWeek' ? 10080 : win?.minutes || 60)
  return {
    in: within, ago,
    short: mode === 'off' ? '' : mode === 'previous' ? compareWords(mode, win) : ago,
    then: mode === 'yesterday' ? 'yesterday' : mode === 'lastWeek' ? 'last week' : 'before',
  }
}

// A measure's noun, the words after its number, and the sentence for none of it.
export const MEASURE_WORDS = {
  push: { noun: 'Pushes', after: 'pushed a second', none: 'Nothing was pushed' },
  pop: { noun: 'Deliveries', after: 'delivered a second', none: 'Nothing was delivered' },
  fetch: { noun: 'Kafka fetches', after: 'fetched by Kafka a second', none: 'Kafka fetched nothing' },
  popEmpty: { noun: 'Empty polls', after: 'empty polls a second', none: 'No poll was empty' },
  ackFailed: { noun: 'Ack failures', after: 'acks failed a second', none: 'No ack failed' },
  parked: { noun: 'Parked polls', after: 'polls parked', none: 'No poll was parked' },
}

/**
 * What the header says: how the measure changed, or, with nothing to compare
 * with, who does the most work.
 *
 * @param {object} o
 * @param {number} o.now, o.then  the scope's totals of the measure; `then` null: not compared
 * @param {{ in: string, ago: string }} o.words  comparedWords()
 * @param {{ name: string, share: number }|null} o.top  who reads the most
 */
export function workAnswer({ measure = 'push', now = 0, then = null, words, inThe = 'in the last hour', top = null } = {}) {
  const m = MEASURE_WORDS[measure] || MEASURE_WORDS.push
  const said = then === null ? '' : changeWords({ measure, now, then, words, inThe })
  if (said) return said
  if (top?.share > 0) return `${top.name} has ${pct(top.share)} of the reads`
  return now ? `${m.noun}, and no reads, ${inThe}` : `Nothing was pushed or read ${inThe}`
}

/** How a measure changed, as a sentence; '' when there was none of it, then and now. */
export function changeWords({ measure = 'push', now = 0, then = 0, words, inThe = 'in the last hour' }) {
  const m = MEASURE_WORDS[measure] || MEASURE_WORDS.push
  if (!now && !then) return ''
  if (!then) return `${m.none} ${words.ago}`
  if (!now) return `${m.none} ${inThe}`
  const { by } = change(now, then)
  if (by >= 9) return `${m.noun} grew ${Math.round(by + 1).toLocaleString('en-US')} times over ${words.in}`
  if (Math.abs(by) < 0.045) return `${m.noun} are as they were ${words.ago}`
  return `${m.noun} ${by > 0 ? 'grew' : 'fell'} ${Math.abs(Math.round(by * 100))}% ${words.in}`
}
