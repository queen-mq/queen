// The Overview's Traffic and Delay on the whole screen (ui/QChartsPanel.vue):
// a section for each namespace, with its total, and a chart for each of its
// queues. They come from the charts' own read (GET /api/v1/analytics/
// queue-ops), which has a row for each queue and minute, and follow the
// cards' rules (trafficCharts.js). What waits that read counts for the whole
// tenant only, so Waiting has none. Pure: test/overview-sections.test.js.
import { trafficCharts } from './trafficCharts.js'
import { windowMean } from './words.js'
import { stableKeys } from './workload/workloadViews.js'

/** The charts that open on the whole screen. */
export const WHOLE_CHARTS = ['traffic', 'delay']

/**
 * @param {object|null} data  the window's queue-ops answer
 * @param {{ from: number, to: number, live: boolean }} win
 * @param {object} o
 * @param {string[]} o.queues  every queue, so that a quiet one is named too
 * @param {(queue: string) => string} o.groupOf  a queue's namespace; '' for none
 * @param {'traffic'|'delay'} o.chart
 * @param {object|null} o.kept  the order shown before: the last answer's `order`
 * @param {string} o.sig        what that order is for: the window and the chart
 * @returns {{ sections: object[], idle: string[], order: object }|null}  null: nothing read yet.
 *   A section and each of its `charts`: { key, series, in, acked } for Traffic
 *   (a second, on average over the window), { key, series, delay } for Delay
 *   (ms, the reads' mean); a section also has `queues` and `quiet`, the queues
 *   with none of it. Traffic ranks the busiest first, Delay the slowest.
 */
export function overviewSections(data, win, { queues = [], groupOf = () => '', chart = 'traffic', kept = null, sig = '' } = {}) {
  if (!data) return null
  const rowsOf = new Map()
  for (const r of data.series || []) {
    if (!r?.queueName) continue
    if (!rowsOf.has(r.queueName)) rowsOf.set(r.queueName, [])
    rowsOf.get(r.queueName).push(r)
  }
  const bucketMs = (data.bucketMinutes || 1) * 60_000
  const mean = (points) => windowMean(points, { from: win.from, to: win.to, bucketMs }) ?? 0
  const traffic = chart !== 'delay'

  // One part of the rows, as the cards draw it. The tenant's backlog stays: it
  // says which minutes were recorded, so a quiet one is a 0, not a gap.
  function part(key, rows) {
    const c = trafficCharts({ ...data, series: rows }, win)
    if (traffic) {
      const did = c.rows.reduce((s, r) => s + r.pushMessages + r.ackSuccess, 0)
      return {
        key, did, value: did, in: mean(c.pushed), acked: mean(c.acked),
        series: [{ id: 'in', label: 'a second in', points: c.pushed }, { id: 'acked', label: 'acked', points: c.acked, second: true }],
      }
    }
    const pops = c.rows.reduce((s, r) => s + r.lagPops, 0)
    const delay = pops > 0 ? c.rows.reduce((s, r) => s + r.lagWeighted, 0) / pops : null
    return {
      key, did: pops, value: delay ?? 0, delay,
      series: [{ id: 'delay', label: 'from push to read', points: c.delay.map(([t, v]) => [t, v === null ? null : v * c.delayUnit.ms]) }],
    }
  }

  const byGroup = new Map()
  for (const q of new Set([...queues, ...rowsOf.keys()])) {
    const g = groupOf(q) ?? ''
    if (!byGroup.has(g)) byGroup.set(g, [])
    byGroup.get(g).push(part(q, rowsOf.get(q) || []))
  }
  const groups = [...byGroup].map(([key, list]) => ({ ...part(key, list.flatMap((x) => rowsOf.get(x.key) || [])), list }))

  // Ranked once: a refresh moves no section and no chart (stableKeys).
  const order = {
    sections: stableKeys(kept?.sections, groups, sig, (g) => g.value),
    queues: stableKeys(kept?.queues, groups.flatMap((g) => g.list), sig, (x) => x.value),
  }
  const rank = new Map(order.queues.keys.map((k, i) => [k, i]))
  const byKey = new Map(groups.map((g) => [g.key, g]))
  const sections = []
  const idle = []
  for (const key of order.sections.keys) {
    const { list, did, value, ...g } = byKey.get(key)
    if (!(did > 0)) { idle.push(key); continue }
    const members = [...list].sort((a, b) => rank.get(a.key) - rank.get(b.key))
    sections.push({
      ...g,
      queues: members.length,
      charts: members.filter((x) => x.did > 0).map(({ did: _d, value: _v, ...x }) => x),
      quiet: members.filter((x) => !(x.did > 0)).map((x) => x.key),
    })
  }
  return { sections, idle, order }
}
