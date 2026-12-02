// The namespace the console is narrowed to, shared by every page whose rows
// belong to queues (Queues' tabs, Streams, Connectors, Workload). The address
// spells it in `ns`: nothing for every namespace, "-" for the queues with
// none (the address cannot hold an empty value), else its name.
// Pure: test/namespaces.test.js.

/** The namespace a spelling means: null every one, '' the queues with none, else its name. */
export const nsOf = (spelled) => (spelled == null || spelled === '' ? null : spelled === '-' ? '' : String(spelled))

/** The address's spelling of a namespace (null, '' or a name). */
export const spellNs = (ns) => (ns == null ? '' : ns === '' ? '-' : ns)

/** Whether a queue's namespace is in the scope (null: every one). */
export const inNs = (queueNs, ns) => ns == null || (queueNs || '') === ns

/** Each queue's namespace by its name, from the queues list's rows. */
export function nsByQueue(queues = []) {
  const m = new Map()
  for (const q of queues || []) if (q && typeof q.name === 'string') m.set(q.name, typeof q.namespace === 'string' ? q.namespace : '')
  return m
}

/**
 * Whether a row that names queues belongs to the scope: one of its queues is
 * in the namespace. A row whose queues are not known (null: every queue, as a
 * stream reading them all) is in every scope.
 */
export function touchesNs(queues, byQueue, ns) {
  if (ns == null || queues == null) return true
  return queues.some((q) => inNs(byQueue.get(q), ns))
}

/**
 * The picker's options: every namespace, then each one by name, then the
 * queues with none when there are some. `value` is the address's spelling.
 */
export function nsOptions(queues = []) {
  const names = new Set()
  let none = false
  for (const q of queues || []) {
    const n = typeof q?.namespace === 'string' ? q.namespace : ''
    if (n) names.add(n)
    else none = true
  }
  return [
    { value: '', label: 'All', words: true },
    ...[...names].sort((a, b) => a.localeCompare(b)).map((n) => ({ value: n, label: n })),
    ...(none ? [{ value: '-', label: 'None', words: true }] : []),
  ]
}
