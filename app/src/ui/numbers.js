// Numbers as the console writes them. `rate` and `span` are in
// console/words.js, with the pages' shared words. Pure: test/numbers.test.js.

const known = (v) => v !== null && v !== undefined && v !== '' && Number.isFinite(Number(v))

/** A whole number: "8,898,832"; "–" when it is not known. */
export const whole = (v) => (known(v) ? Math.round(Number(v)).toLocaleString('en-US') : '–')

/** The same, short enough for a narrow column: "99,999", "126 K", "1.3 M". */
export function short(v) {
  if (!known(v)) return '–'
  const n = Number(v)
  const a = Math.abs(n)
  if (a < 99_999.5) return whole(n)
  const [div, unit] = a < 999_500 ? [1e3, 'K'] : a < 999_500_000 ? [1e6, 'M'] : [1e9, 'B']
  const x = n / div
  return `${Math.abs(x) >= 99.95 ? Math.round(x) : Number(x.toFixed(1))} ${unit}`
}

/** Bytes: "4.2 MB", "37 GB"; "–" when not known. */
export function bytes(v) {
  if (!known(v)) return '–'
  const u = ['B', 'KB', 'MB', 'GB', 'TB', 'PB']
  let x = Math.abs(Number(v))
  let i = 0
  while (x >= 1024 && i < u.length - 1) { x /= 1024; i++ }
  if (Math.round(x) >= 1024 && i < u.length - 1) { x /= 1024; i++ }
  return `${x < 10 && i > 0 ? Number(x.toFixed(1)) : Math.round(x)} ${u[i]}`
}

/** "1 queue", "178 queues". */
export const plural = (n, one, many = `${one}s`) => `${whole(n)} ${Number(n) === 1 ? one : many}`

/** A share as a percent: "36%", "<1%"; "–" when not known. */
export const percent = (share) => (!known(share) ? '–' : share > 0 && share < 0.01 ? '<1%' : `${Math.round(Number(share) * 100)}%`)

const UNITS = [
  { name: 'ms', long: 'milliseconds', ms: 1 },
  { name: 's', long: 'seconds', ms: 1000 },
  { name: 'min', long: 'minutes', ms: 60_000 },
  { name: 'h', long: 'hours', ms: 3_600_000 },
]
/** The unit a chart of waits reads best in, from its highest value in ms. */
export function waitUnit(maxMs) {
  const m = Number(maxMs) || 0
  return m < 1000 ? UNITS[0] : m < 120_000 ? UNITS[1] : m < 7_200_000 ? UNITS[2] : UNITS[3]
}
/** A wait in its own unit: "12 ms", "1.7 s", "45 s", "3 min 20 s", "2 h 5 min". */
export function wait(ms) {
  if (!known(ms)) return '–'
  const m = Math.max(0, Number(ms))
  if (m < 999.5) return `${m > 0 && m < 1 ? '<1' : Math.round(m)} ms`
  if (m < 9950) return `${Number((m / 1000).toFixed(1))} s`
  const s = Math.round(m / 1000)
  if (s < 60) return `${s} s`
  if (s < 3600) { const r = s % 60; return `${Math.floor(s / 60)} min${r ? ` ${r} s` : ''}` }
  const min = Math.round(s / 60)
  return `${Math.floor(min / 60).toLocaleString('en-US')} h${min % 60 ? ` ${min % 60} min` : ''}`
}
