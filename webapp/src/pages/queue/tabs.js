// The tabs of a queue's page (?tab=), and the way to one of them.
export const TABS = [
  { id: 'summary', label: 'Summary' },
  { id: 'groups', label: 'Consumer groups' },
  { id: 'partitions', label: 'Partitions' },
  { id: 'messages', label: 'Messages' },
  { id: 'dead', label: 'Dead letters' },
  { id: 'scheduled', label: 'Scheduled' },
  { id: 'settings', label: 'Settings' },
]

/** ?tab=, the Summary when it says none or one that is not there. */
export const tabOf = (query) => (TABS.some((t) => t.id === query.tab) ? query.tab : 'summary')

/** One of its tabs, in the same time window; `more` is what that tab shows. */
export function tabTo(name, id, from = {}, more = {}) {
  const query = { ...(id === 'summary' ? {} : { tab: id }), ...more }
  for (const k of ['range', 'from', 'to']) if (typeof from[k] === 'string') query[k] = from[k]
  return { path: `/queues/${encodeURIComponent(name)}`, query }
}
