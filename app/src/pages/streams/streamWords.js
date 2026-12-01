// A stream's state in the words of the page, and the hour of all of them.
// Pure: test/stream-words.test.js.
import { feedNeedsText, matchQueues } from '../../console/streams/feedStreams.js'

/**
 * The State cell: { word, needs } or null when there is nothing to say (it
 * runs and keeps up), as in the lists of queues and groups. `needs` is the
 * page's own verdict on the row.
 */
export function streamState(r) {
  const needs = !!r.needs
  if (r.kind === 'feed') {
    const word = { failed: 'Stopped', gone: 'No runner', never: 'No runner', quiet: 'No writes', stopped: 'Stopped', partial: 'Part stopped', starting: 'Starting' }[r.status]
    return word ? { word, needs } : null
  }
  if (r.overdue) return { word: 'Not closing', needs: true }
  return needs ? { word: 'Behind', needs } : null
}

/** How far behind it is, in seconds; null when it is not running, or nothing says. */
export function behindOf(r) {
  if (r.kind !== 'feed') return r.group ? r.lag || 0 : null
  return r.status === 'running' && r.behindMs != null ? r.behindMs / 1000 : null
}

/**
 * What the header says, from the rows: { text, needs? }, null when there are
 * none. `part`: some streams could not be read, so it does not speak for all.
 */
export function streamsAnswer(rows, part = false) {
  if (!rows.length) return null
  const bad = rows.filter((r) => r.needs)
  if (!bad.length) return { text: part ? 'What was read keeps up' : rows.length === 1 ? 'It keeps up' : 'All of them keep up' }
  const n = bad.length
  if (bad.every((r) => streamState(r)?.word === 'Behind')) return { text: `${n} ${n === 1 ? 'is' : 'are'} behind`, needs: true }
  if (n === 1) return { text: bad[0].kind === 'feed' ? `One ${feedNeedsText(bad[0]).replace(/\.$/, '')}` : 'One has windows that never closed', needs: true }
  return { text: `${n} need you`, needs: true }
}

const names = (patterns, all) => (patterns == null ? all : matchQueues(patterns, all))

/**
 * The hour of every stream, a minute each: what arrived in the queues they
 * read, and in the ones they write to, a second. A queue that two streams
 * read counts twice, as it is read twice.
 *   rows     the page's rows
 *   series   queueOpsStore.series: queue → { push: [count a minute] }
 *   buckets  the minutes' start times
 * → { in: [[ms, v]], out: [[ms, v]] }; a line is empty when nothing says it
 */
export function streamsHour(rows, series, buckets = []) {
  const out = { in: [], out: [] }
  if (!series || !buckets.length) return out
  const all = [...series.keys()]
  const reads = []
  const writes = []
  for (const r of rows) {
    if (r.kind === 'feed') {
      if (r.reads) reads.push(...names(r.reads.queues, all))
      if (r.sink?.kind === 'queues') writes.push(...names(r.sink.queues, all))
    } else {
      if (r.source) reads.push(r.source)
      if (r.sink) writes.push(r.sink)
    }
  }
  // A minute in which a queue did nothing is empty: a 0, from the first minute
  // any queue has. Before it nothing was recorded.
  const every = [...series.values()]
  const begun = buckets.findIndex((_, i) => every.some((s) => s.push?.[i] != null || s.pop?.[i] != null))
  const line = (queues) => {
    const found = queues.map((q) => series.get(q)?.push).filter(Array.isArray)
    if (!found.length || begun < 0) return []
    // The last minute is still filling.
    return buckets.slice(0, -1).map((b, i) => {
      const at = (typeof b === 'number' ? (b < 1e12 ? b * 1000 : b) : Date.parse(b)) + 30_000
      return [at, i < begun ? null : found.reduce((n, s) => n + (s[i] || 0), 0) / 60]
    })
  }
  return { in: line(reads), out: line(writes) }
}
