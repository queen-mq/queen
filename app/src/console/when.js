// When something was, or will be, in this browser's time. Each says its day
// only when it is not today.
import { clock, nowMs } from './useWindow'
import { span } from './words.js'

const DAY = new Intl.DateTimeFormat(undefined, { weekday: 'short', day: 'numeric' })
const DATE = new Intl.DateTimeFormat(undefined, { day: 'numeric', month: 'short' })
const FULL = new Intl.DateTimeFormat(undefined, { day: 'numeric', month: 'short', year: 'numeric' })
const DAY_MS = 86_400_000
const sameDay = (a, b) => new Date(a).toDateString() === new Date(b).toDateString()
export const isToday = (ms) => sameDay(ms, nowMs.value)
const wasYesterday = (ms) => sameDay(ms, nowMs.value - DAY_MS)
const far = (ms) => Math.abs(nowMs.value - ms) > 6 * DAY_MS

/** "09:12", "yesterday at 18:00", "Thu 26 at 18:00", "3 Nov at 18:00". */
export function dayTime(ms) {
  if (isToday(ms)) return clock(ms)
  if (wasYesterday(ms)) return `yesterday at ${clock(ms)}`
  return `${(far(ms) ? DATE : DAY).format(new Date(ms))} at ${clock(ms)}`
}
/** The same inside a sentence: "at 09:12", "yesterday at 18:00", "on Thu 26 at 18:00". */
export const atTime = (ms) => (isToday(ms) ? `at ${clock(ms)}` : wasYesterday(ms) ? dayTime(ms) : `on ${dayTime(ms)}`)
/** For a narrow column: "15:27", "yesterday", "26 Nov". */
export const shortTime = (ms) => (ms == null ? '–' : isToday(ms) ? clock(ms) : wasYesterday(ms) ? 'yesterday' : DATE.format(new Date(ms)))
/** The same, with its seconds today: "15:27:04", "yesterday", "26 Nov". */
export const secondTime = (ms) => (ms != null && isToday(ms) ? clock(ms, true) : shortTime(ms))
/** For a wider one: "15:27:04", "3 Dec, 10:00". */
export const shortWhen = (ms) => (ms == null ? '–' : isToday(ms) ? clock(ms, true) : `${DATE.format(new Date(ms))}, ${clock(ms)}`)
/** In full: "30 Nov 2026, 15:27:04". */
export const fullTime = (ms) => (ms == null ? '–' : `${FULL.format(new Date(ms))}, ${clock(ms, true)}`)
/** "just now", "4 min ago". */
export const ago = (ms) => { const s = (nowMs.value - ms) / 1000; return s < 5 ? 'just now' : `${span(s)} ago` }
