// Where a group started to read, in words (a row of groupsView.groupRows).
export const day = (ms) => new Date(ms).toLocaleString(undefined, { day: 'numeric', month: 'short', hour: '2-digit', minute: '2-digit' })

/** "the start", "new messages", "messages from 3 Nov, 10:00"; `full` also says since when. */
export function readsFrom(row, full = false) {
  if (row.queueMode) return full ? 'every message, from the oldest kept' : 'every message'
  const s = row.sub || {}
  const at = Date.parse(s.at)
  const since = Date.parse(s.since)
  if (s.mode === 'all') return 'the start'
  if (s.mode === 'timestamp' && at) return `messages from ${day(at)}`
  if (s.mode === 'new') return `new messages${full && since ? `, since ${day(since)}` : ''}`
  return '–'
}
