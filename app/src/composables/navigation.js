// Route contracts shared by links and their destination pages.
export const textParam = value => typeof value === 'string' ? value : ''

// One rule for the queue list and the Queues table: a term matches a queue's
// name, its namespace or its task.
export function queueMatches(queue, term) {
  const t = textParam(term).trim().toLowerCase()
  if (!t) return true
  return [queue?.name, queue?.namespace, queue?.task].some((v) => typeof v === 'string' && v.toLowerCase().includes(t))
}

export function readRouteValue(raw, fallback) {
  if (Array.isArray(fallback)) return (Array.isArray(raw) ? raw : typeof raw === 'string' ? [raw] : fallback).filter(value => typeof value === 'string')
  if (typeof raw !== 'string') return fallback
  if (typeof fallback === 'number') {
    const number = Number(raw)
    return Number.isSafeInteger(number) && number >= (fallback > 0 ? 1 : 0) ? number : fallback
  }
  if (typeof fallback === 'boolean') return raw === 'true'
  return raw
}
