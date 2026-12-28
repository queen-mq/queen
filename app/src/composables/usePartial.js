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

// In a cluster of several sub-clusters a list is made of each one's part, and
// comes back when one did not answer too, or when a namespace is on its way from
// one to another and nobody has it. Every such answer says so in a header
// (a list of groups is a bare array), and one that is an object in its body.
// Which sub-cluster it is, only an operator is told.

/**
 * The part an answer lacks: `null` when it is whole, else the numbers of the
 * sub-clusters it is without, `[]` when this reader is not told them.
 *
 * @param {Headers|undefined} headers
 * @returns {number[]|null}
 */
export function lacksPart(headers) {
  if (headers?.get?.('x-queen-incomplete') !== 'true') return null
  const ids = headers.get('x-queen-sub-clusters-missing') || ''
  return ids.split(',').map((x) => x.trim()).filter(Boolean).map(Number)
}

/** The same from the bodies of answers that are objects, and of several of them. */
export function lacksPartOf(...payloads) {
  const lacking = payloads.filter((p) => p?.incomplete === true)
  if (!lacking.length) return null
  const ids = lacking.flatMap((p) => (Array.isArray(p.subClustersMissing) ? p.subClustersMissing : []))
  return [...new Set(ids)].sort((a, b) => a - b)
}

/** What is missing, as `{ title, text }`; null when nothing is. */
export function partNotice(lacks) {
  if (!lacks) return null
  if (!lacks.length) return { title: 'Part of what is here is missing.', text: 'Some of the servers that hold it did not answer, or it is moving to others.' }
  return lacks.length === 1
    ? { title: `Sub-cluster ${lacks[0]} is missing here, or a part of it.`, text: 'It did not answer, or a namespace is moving to it.' }
    : { title: `Sub-clusters ${listOf(lacks)} are missing here, or a part of them.`, text: 'They did not answer, or a namespace is moving to one of them.' }
}

/** What numbers lack, of nodes and of sub-clusters, in whole sentences. */
export function lackingText(nodes, lacks) {
  const part = lacks && (lacks.length ? `These numbers are ${lackingWords(null, lacks)}.` : 'A part of these numbers is missing.')
  return [partialText(nodes), part].filter(Boolean).join(' ')
}

/** Beside a title: "without node 2", "without sub-cluster 1", "a part is missing". */
export function lackingWords(nodes, lacks) {
  if (!lacks) return withoutText(nodes)
  if (!lacks.length) return 'a part is missing'
  const part = `${lacks.length === 1 ? 'sub-cluster' : 'sub-clusters'} ${listOf(lacks)}`
  return nodes?.length ? `${withoutText(nodes)} and ${part}` : `without ${part}`
}

/**
 * The rows of the queue list while the list of groups is not whole: one no
 * group is known of may be read by a group that is missing, so it carries
 * `readersUnknown`, which the "nobody reads it" rules check (useAttention,
 * useWorkload), as they check `kafkaTopic`.
 */
export function withReadersUnknown(queues, groups, lacks) {
  if (!lacks || !Array.isArray(queues)) return queues
  const read = new Set((groups || []).map((g) => g?.queueName))
  return queues.map((q) => (q && !read.has(q.name) ? { ...q, readersUnknown: true } : q))
}

/**
 * The rows of the group list, where `kind: null` says that nobody could tell
 * whether Kafka clients or Queen's read as this group: what the last list said
 * of it stands.
 */
export function withLastKind(rows, before) {
  if (!rows.some((g) => g?.kind === null)) return rows
  const key = (g) => JSON.stringify([g.name, g.queueName])
  const last = new Map((before || []).filter((g) => g?.kind).map((g) => [key(g), g]))
  return rows.map((g) => {
    const was = g?.kind === null ? last.get(key(g)) : null
    if (!was) return g
    const { kind, state, liveMembers, lastSeenAt, inactiveSeconds } = was
    // A Queen group's state is its cursors', which this list has.
    return kind === 'kafka' ? { ...g, kind, state, liveMembers, lastSeenAt, inactiveSeconds } : { ...g, kind }
  })
}
