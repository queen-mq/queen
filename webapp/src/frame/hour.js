// The last hour of the cluster's network and commits, a value a minute, for
// the two small lines in the sidebar.
//
// The history (GET /api/v1/analytics/system-metrics) is a large answer, some
// 700 KB for three nodes, so it is read once; after that each reading of the
// nodes, which the frame makes anyway, adds its minute. Pure: test/frame.test.js.

const MIN = 60_000
export const MINUTES = 60

const num = (v) => (v === null || v === undefined || !Number.isFinite(Number(v)) ? null : Number(v))
const leaf = (m, ...path) => num(path.reduce((o, k) => o?.[k], m)?.avg)

/**
 * The history as minutes: `{ net, commits }`, each a Map minute → value. The
 * network is every node's, in and out, added: a minute some node did not
 * report is left out, or it would read as a dip. Every node sees the same
 * commits, so they are the node that saw the most.
 */
export function hourOf(payload) {
  const net = new Map()
  const commits = new Map()
  const replicas = (payload?.replicas || []).filter((r) => r?.timeSeries?.length)
  const seen = new Map() // minute -> { n, sum }
  for (const r of replicas) {
    const mine = new Map()
    for (const p of r.timeSeries) {
      const t = Date.parse(p?.timestamp)
      if (!Number.isFinite(t)) continue
      const minute = Math.floor(t / MIN)
      const m = p.metrics
      const rx = leaf(m, 'network', 'received_bytes_per_sec')
      const tx = leaf(m, 'network', 'sent_bytes_per_sec')
      if (rx !== null || tx !== null) mine.set(minute, (rx || 0) + (tx || 0))
      const c = leaf(m, 'work', 'commits_per_sec')
      if (c !== null) commits.set(minute, Math.max(commits.get(minute) ?? 0, c))
    }
    for (const [minute, v] of mine) {
      const s = seen.get(minute) || { n: 0, sum: 0 }
      seen.set(minute, { n: s.n + 1, sum: s.sum + v })
    }
  }
  const all = Math.max(0, ...[...seen.values()].map((s) => s.n))
  for (const [minute, s] of seen) if (s.n === all) net.set(minute, s.sum)
  return { net, commits }
}

/** The same hour with one more reading; minutes older than the hour go. */
export function addReading(hour, at, { net = null, commits = null } = {}) {
  const minute = Math.floor(at / MIN)
  const out = { net: new Map(hour?.net), commits: new Map(hour?.commits) }
  if (num(net) !== null) out.net.set(minute, net)
  if (num(commits) !== null) out.commits.set(minute, commits)
  for (const m of [out.net, out.commits]) for (const k of m.keys()) if (k <= minute - MINUTES || k > minute) m.delete(k)
  return out
}

/**
 * The hour up to `at` as values, oldest first; null where there is none.
 * Empty until there are `LEAST`: less is a scratch in the tile's corner.
 */
const LEAST = 15
export function lineOf(minutes, at) {
  const end = Math.floor(at / MIN)
  const out = Array.from({ length: MINUTES }, (_, i) => minutes?.get(end - MINUTES + 1 + i) ?? null)
  while (out.length && out[out.length - 1] === null) out.pop()
  return out.filter((v) => v !== null).length >= LEAST ? out : []
}

/** The newest minute there is, or null: how long nothing was added. */
export function newest(hour) {
  const all = [...(hour?.net?.keys() || []), ...(hour?.commits?.keys() || [])]
  return all.length ? Math.max(...all) * MIN : null
}
