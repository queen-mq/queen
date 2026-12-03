// The Workload's charts on the whole screen (ui/QChartsPanel.vue): a section
// for each namespace (or task), the busiest first, with its total and a chart
// for each of its queues that did any of the measure; the rest are named, not
// drawn. One read by queue holds it all: a namespace is the sum of its queues.
// Pure: test/chart-sections.test.js.
import { totalSeries } from '../../composables/useWorkload.js'
import { measureOf, measureTotal, stableKeys } from './workloadViews.js'
import { linePoints } from './workloadTrend.js'

/**
 * @param {object[]} rows  the by-queue read's rows: { key, window, series }
 * @param {object} o
 * @param {(queue: string) => string} o.groupOf  a queue's namespace (or task); '' for none
 * @param {string} o.measure        what is drawn (workloadViews MEASURES)
 * @param {string[]} o.buckets      the read's bucket starts
 * @param {number} o.bucketMinutes
 * @param {number} o.from           where the recorded part begins (recordedSpan().whole)
 * @param {number} o.seconds        the recorded part, for a rate (recordedSpan().seconds)
 * @param {object|null} o.kept      the order shown before: the last answer's `order`
 * @param {string} o.sig            what that order is for: the scope, the window and the measure
 * @returns {{ sections: object[], idle: string[], order: object }}
 *   sections: [{ key, now, queues, points, charts: [{ key, now, points }], quiet: [queue] }],
 *   `now` a second over the window (or as it is, for what is no rate); `idle`:
 *   the namespaces that did none of it
 */
export function chartSections(rows, { groupOf = () => '', measure = 'push', buckets = [], bucketMinutes = 1, from = -Infinity, seconds = 60, kept = null, sig = '' } = {}) {
  const line = (values) => linePoints(values, { buckets, bucketMinutes, measure, from })
  const per = (done) => (measureOf(measure).rate ? done / Math.max(1, seconds) : done)
  const done = (r) => measureTotal(r, measure)

  const byGroup = new Map()
  for (const r of rows || []) {
    const g = groupOf(r.key) ?? ''
    if (!byGroup.has(g)) byGroup.set(g, [])
    byGroup.get(g).push(r)
  }
  const groups = [...byGroup].map(([key, list]) => ({ key, list, done: list.reduce((s, r) => s + done(r), 0) }))

  // Busiest first, once: a refresh moves no section and no chart (stableKeys).
  const order = {
    sections: stableKeys(kept?.sections, groups, sig, (g) => g.done),
    queues: stableKeys(kept?.queues, rows, sig, done),
  }
  const rank = new Map(order.queues.keys.map((k, i) => [k, i]))
  const byKey = new Map(groups.map((g) => [g.key, g]))

  const sections = []
  const idle = []
  for (const key of order.sections.keys) {
    const g = byKey.get(key)
    if (!(g.done > 0)) { idle.push(key); continue }
    const list = [...g.list].sort((a, b) => rank.get(a.key) - rank.get(b.key))
    sections.push({
      key,
      now: per(g.done),
      queues: list.length,
      points: line(totalSeries(list, buckets, measure)),
      charts: list.filter((r) => done(r) > 0).map((r) => ({ key: r.key, now: per(done(r)), points: line(r.series?.[measure] || []) })),
      quiet: list.filter((r) => !(done(r) > 0)).map((r) => r.key),
    })
  }
  return { sections, idle, order }
}
