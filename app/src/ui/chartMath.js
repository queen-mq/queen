// What a chart works out before it draws: round values for its lines, round
// times under it, the runs of points with no gap, the point nearest a moment.
// Pure: test/chart-math.test.js.

const MIN = 60_000
const HOUR = 60 * MIN
const DAY = 24 * HOUR
const two = (n) => String(n).padStart(2, '0')

/** The step between value lines and the top one: about `n` lines from 0 to at least `max`. */
export function niceScale(max, n = 4) {
  if (!(max > 0)) return { step: 1, top: n }
  const raw = max / n
  const p = 10 ** Math.floor(Math.log10(raw))
  const f = raw / p
  const step = (f <= 1 ? 1 : f <= 2 ? 2 : f <= 2.5 ? 2.5 : f <= 5 ? 5 : 10) * p
  return { step, top: Math.ceil(max / step - 1e-9) * step }
}

/** The values of the lines: 0, step, … top (no 0.30000000000000004). */
export function valueLines({ step, top }) {
  const n = Math.round(top / step)
  return Array.from({ length: n + 1 }, (_, i) => Number((i * step).toPrecision(12)))
}

/** A value on the axis or in the readout: whole from 10 up, else two decimals at most. */
export function plainValue(v) {
  if (v == null || !Number.isFinite(v)) return '–'
  return Math.abs(v) >= 10 ? Math.round(v).toLocaleString('en-US') : String(Number(v.toFixed(2)))
}

/** The unit a chart reads best in: the largest its highest value fills. `units` is [[label, size]], the smallest first. */
export const niceUnit = (units, top) => units.reduce((best, u) => (top >= u[1] ? u : best), units[0])

const STEPS = [1, 2, 5, 10, 15, 20, 30].map((m) => m * MIN).concat([1, 2, 3, 4, 6, 12].map((h) => h * HOUR), [1, 2, 7].map((d) => d * DAY))

/**
 * Round local times between `from` and `to`, as many as fit with `room` px
 * between them on `width` px: `[{ t, label }]`. Days say their name, times
 * within a day the clock; a midnight among times says its day.
 */
export function timeTicks(from, to, width, room = 70) {
  const span = to - from
  if (!(span > 0) || !(width > 0)) return []
  const step = STEPS.find((s) => (s / span) * width >= room) || STEPS[STEPS.length - 1]
  const out = []
  // Local midnight of the first day: whole days and whole hours count from it.
  const d = new Date(from)
  d.setHours(0, 0, 0, 0)
  if (step >= DAY) {
    const days = step / DAY
    for (let i = 0; d.getTime() <= to && i < 400; i++) {
      if (d.getTime() >= from) out.push({ t: d.getTime(), label: dayLabel(d) })
      d.setDate(d.getDate() + days)
    }
    return out
  }
  // Counted on the clock, not in elapsed time, so a change of hour keeps them round.
  const each = step / MIN
  const start = new Date(d)
  for (let m = 0, guard = 0; guard < 20_000; m += each, guard++) {
    const at = new Date(start)
    at.setMinutes(m)
    const t = at.getTime()
    if (t > to) break
    if (t < from || (out.length && t <= out[out.length - 1].t)) continue
    const midnight = at.getHours() === 0 && at.getMinutes() === 0
    out.push({ t, label: midnight && span > 6 * HOUR ? dayLabel(at) : `${two(at.getHours())}:${two(at.getMinutes())}` })
  }
  return out
}
const WEEKDAY = new Intl.DateTimeFormat('en-GB', { weekday: 'short' })
const dayLabel = (d) => `${WEEKDAY.format(d)} ${d.getDate()}`

/** Points in runs with no gap between them: a missing value ends a run. Points outside the span (and 2% of it) are left out. */
export function runs(points, from, to) {
  const slack = (to - from) * 0.02
  const out = []
  let cur = []
  for (const p of points || []) {
    const [t, v] = p
    if (t < from - slack || t > to + slack) continue
    if (v == null || !Number.isFinite(v)) { if (cur.length) out.push(cur); cur = []; continue }
    cur.push(p)
  }
  if (cur.length) out.push(cur)
  return out
}

/** The point nearest to `t`, if it is within `within` of it and has a value. */
export function nearest(points, t, within = Infinity) {
  if (!points?.length) return null
  let lo = 0
  let hi = points.length - 1
  while (hi - lo > 1) {
    const mid = (lo + hi) >> 1
    if (points[mid][0] < t) lo = mid
    else hi = mid
  }
  const p = Math.abs(points[lo][0] - t) <= Math.abs(points[hi][0] - t) ? points[lo] : points[hi]
  return Math.abs(p[0] - t) <= within && p[1] != null && Number.isFinite(p[1]) ? p : null
}

/** Every moment any of the series has a value, in order: where the arrow keys stop. */
export function stops(series, from, to) {
  const seen = new Set()
  for (const s of series || []) for (const [t, v] of s.points || []) if (t >= from && t <= to && v != null && Number.isFinite(v)) seen.add(t)
  return [...seen].sort((a, b) => a - b)
}

/**
 * A small line with no axes, as svg path data on a `w` x `h` box: from 0 to
 * the highest value plus `room` (or a fixed `top`). Missing values leave gaps;
 * a value alone between two gaps is a 1 px dash, or it would not be seen.
 */
export function sparkPath(values, w, h, { top = 0, room = 1.08 } = {}) {
  const n = values?.length || 0
  if (n < 2) return ''
  const max = top || Math.max(0, ...values.filter((v) => Number.isFinite(v))) * room || 1
  const x = (i) => (i / (n - 1)) * w
  const y = (v) => h - (Math.max(0, Math.min(v, max)) / max) * h
  let d = ''
  let pen = false
  values.forEach((v, i) => {
    if (v == null || !Number.isFinite(v)) { pen = false; return }
    const lonely = !pen && !Number.isFinite(values[i + 1] ?? NaN)
    d += `${pen ? 'L' : 'M'}${x(i).toFixed(1)},${y(v).toFixed(1)}${lonely ? `h${(w / n / 2).toFixed(1)}` : ''}`
    pen = true
  })
  return d
}

/**
 * A band of bars under a chart's lines (QChart.vue `band`; the Overview's
 * Delay card draws what waits this way, 12-07): one bar a point inside the
 * window, centred on its time, 62% of a slot wide and cut at the plot's
 * edges; as tall as its share of `top`, at most the band's height, standing
 * on `base`. A value above 0 is at least a pixel tall; 0 draws nothing.
 */
export function barRects(points, from, to, { x0, x1, base, height, top }) {
  const pts = (points || []).filter(([t, v]) => t >= from && t <= to && v != null && Number.isFinite(v))
  const X = (t) => x0 + ((t - from) / Math.max(1, to - from)) * (x1 - x0)
  const w = Math.max(1, ((x1 - x0) / Math.max(1, pts.length)) * 0.62)
  return pts.map(([t, v]) => {
    const left = Math.max(x0, X(t) - w / 2)
    const right = Math.min(x1, X(t) + w / 2)
    const h = v > 0 ? Math.max(1, (Math.min(v, top) / Math.max(1e-9, top)) * height) : 0
    return { t, x: left, w: right - left, y: base - h, h }
  })
}

