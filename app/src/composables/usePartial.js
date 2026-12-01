// Partial analytics answers — PURE functions, no Vue, so `node --test` reaches them.
//
// The broker's per-queue and per-node metrics are NOT replicated: each node
// keeps the rows of the traffic it served itself, and an analytics read
// gathers every peer's rows when it is asked. A peer that does not answer in
// time (restarting, partitioned, slow) is simply left out, and the numbers
// that come back are smaller — not wrong-looking, just smaller. The worst case
// is the common one: a Kafka produce is counted on the raft leader's process,
// so while the node that led during the window restarts, the Overview reads
// about one push a second for fifteen hundred (stage, a rolling restart).
//
// From 2.5.x every gathered answer (queue-ops, workload, status,
// system-metrics, worker-metrics, queue-parked-replicas) carries
// `nodesMissing`: the ids of the nodes that did not answer, `[]` when every
// node did. An older broker does not send it at all, which is "not said", not
// "complete" — and is rendered as nothing, because there is nothing to say.

/**
 * The node ids missing from any of the answers, ascending and once each.
 *
 * @param {...(object|null|undefined)} payloads analytics answers
 * @returns {Array<number|string>}
 */
export function missingNodes(...payloads) {
  const out = new Set()
  for (const p of payloads) {
    const m = p?.nodesMissing
    if (!Array.isArray(m)) continue
    for (const id of m) if (id !== null && id !== undefined) out.add(id)
  }
  return [...out].sort((a, b) => (Number(a) - Number(b)) || String(a).localeCompare(String(b)))
}

const listOf = (ids) => (ids.length < 2 ? ids.join('') : `${ids.slice(0, -1).join(', ')} and ${ids[ids.length - 1]}`)

/** What that does to the numbers, as a sentence; '' when every node answered. */
export function partialText(ids) {
  if (!ids?.length) return ''
  return ids.length === 1
    ? `Node ${ids[0]} did not answer: its traffic is missing.`
    : `Nodes ${listOf(ids)} did not answer: their traffic is missing.`
}

/** The same beside a title: "without node 2". */
export const withoutText = (ids) => (!ids?.length ? '' : `without ${ids.length === 1 ? 'node' : 'nodes'} ${listOf(ids)}`)
