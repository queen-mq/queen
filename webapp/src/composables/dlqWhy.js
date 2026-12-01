// The Dead letter tab's "Why they failed": one row per kind of error, worst
// first, each with its share and its text in full.
//
// With a queue picked, the kinds are the broker's (GET /api/v1/analytics/
// dlq-signatures?queue=): the newest 200 rows of the queue's dead letter,
// each error folded into a signature — ids and uuids as <id>, numbers as <n>,
// dates as <date>, at most 120 characters. A signature is matched back to a
// row of the page for its full text and for the table's filter. Without a
// queue, the kinds are the page's own error texts.
//
// Pure: no Vue, no '@/' imports (test/dlq-why.test.js).

/** "poll-28cade7a-0726-5…bc2a-ae36cf0f8e92": the head and the tail of a long id, which tell rows apart. */
export function midCut(s, max = 28) {
  const t = String(s ?? '')
  if (t.length <= max) return t
  const keep = max - 1
  const head = Math.ceil(keep / 2)
  return `${t.slice(0, head)}…${t.slice(t.length - (keep - head))}`
}
