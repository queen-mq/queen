// The Dead letters tab lists a cause once, whichever queues it is in: the
// causes of each queue (dlCauses.buildCauses) that fold to the same error are
// one row here, and its queues are its members. What could not be read, and
// the kinds past a queue's eight named ones, stay one row a queue: nothing
// says they are the same.
//
// Pure: no Vue, no '@/' imports (test/dl-groups.test.js).
import { isLive, rowsOf } from './dlCauses.js'

const uniq = (xs) => [...new Set(xs)]
const most = (xs) => { const v = xs.filter((x) => x != null); return v.length ? Math.max(...v) : null }
const least = (xs) => { const v = xs.filter((x) => x != null); return v.length ? Math.min(...v) : null }

/** The key of the row a queue's cause is in, as the address has it: the error's fold (one never starts with a space). */
export const groupKey = (c) => (c.unknown ? ` unread ${c.queue}` : c.rest ? ` rest ${c.queue}` : c.text)

/**
 * The rows: { key, text, cut, rest, unknown, error, gone, dropped, count,
 * exact, newest, oldest, full, groups, retries, members }. Members with dead
 * letters first, the most of them first. `oldest` is known only when every
 * member's dead letters were all read. In no order: the page ranks them.
 */
export function groupCauses(causes = []) {
  const by = new Map()
  for (const c of causes || []) {
    const key = groupKey(c)
    if (!by.has(key)) by.set(key, [])
    by.get(key).push(c)
  }
  return [...by.entries()].map(([key, list]) => {
    const members = [...list].sort((a, b) => (b.count || 0) - (a.count || 0) || a.queue.localeCompare(b.queue))
    const here = members.filter((c) => !c.gone && !c.dropped)
    const said = here.length ? here : members
    const newest = [...said].sort((a, b) => (b.newest ?? -1) - (a.newest ?? -1))[0]
    const counts = members.filter((c) => c.count != null)
    return {
      key,
      text: members[0].text || '',
      cut: !!members[0].cut,
      rest: !!members[0].rest,
      unknown: !!members[0].unknown,
      error: members[0].error || '',
      gone: members.every((c) => c.gone),
      dropped: !here.length && members.some((c) => c.dropped),
      count: counts.length ? counts.reduce((s, c) => s + c.count, 0) : null,
      exact: said.every((c) => c.exact || c.gone) && counts.length === members.length,
      newest: most(said.map((c) => c.newest)),
      oldest: said.length && said.every((c) => c.exact) ? least(said.map((c) => c.oldest)) : null,
      full: newest?.full || '',
      groups: uniq(said.flatMap((c) => c.groups || [])),
      retries: uniq(said.flatMap((c) => c.retries || [])).sort((a, b) => a - b),
      members,
    }
  })
}

/** Only what is listed: a search (its error or a queue), and still arriving or stopped. */
export function listedCauses(groups = [], { find = '', show = 'all', now = Date.now() } = {}) {
  const t = find.trim().toLowerCase()
  return groups.filter((g) => {
    if (show === 'now' && !isLive(g, now)) return false
    if (show === 'stopped' && (isLive(g, now) || g.unknown)) return false
    if (!t) return true
    return g.text.toLowerCase().includes(t) || g.full.toLowerCase().includes(t) || g.members.some((c) => c.queue.toLowerCase().includes(t))
  })
}

/**
 * The causes a replay can take something of, to pick one. One that stopped
 * goes first, the newest of them first: what broke may be fixed by now. One
 * that is still arriving would only fail again.
 */
export function replayChoices(groups = [], { now = Date.now() } = {}) {
  const arriving = (g) => (isLive(g, now) ? 1 : 0)
  return groups.filter((g) => !g.gone && !g.dropped && !g.unknown && plan(g).length)
    .sort((a, b) => arriving(a) - arriving(b) || (b.newest ?? 0) - (a.newest ?? 0) || a.key.localeCompare(b.key))
}

export const MINUTES = 60

/**
 * The dead letters of the last hour, a minute each, from the rows read of the
 * queues that had one in it. A queue read only in part (its oldest read row is
 * inside the hour) makes the count a lowest bound: `more`.
 *   reads  name → { messages (newest first), total }
 *   cause  only the rows of these causes (a group's members); null: every row
 * → { counts: [60] oldest first, n, more, known }; `known` false: a queue of
 *   the hour is not read yet
 */
export function lastHour(names = [], reads = new Map(), { members = null, now = Date.now() } = {}) {
  const counts = Array.from({ length: MINUTES }, () => 0)
  const from = now - MINUTES * 60_000
  let n = 0
  let more = false
  let known = true
  for (const name of names) {
    const r = reads.get(name)
    if (!r) { known = false; continue }
    const rows = r.messages || []
    const mine = members ? members.filter((c) => c.queue === name).flatMap((c) => rowsOf(c, rows)) : rows
    let oldest = Infinity
    for (const m of rows) { const t = Date.parse(m.failedAt); if (Number.isFinite(t)) oldest = Math.min(oldest, t) }
    if (r.total != null && rows.length < r.total && oldest > from) more = true
    for (const m of mine) {
      const t = Date.parse(m.failedAt)
      if (!Number.isFinite(t) || t < from || t > now + 5000) continue
      counts[Math.min(MINUTES - 1, Math.floor((t - from) / 60_000))] += 1
      n += 1
    }
  }
  return { counts, n, more, known }
}

/**
 * What a replay or a discard takes from each member, before its rows are read
 * again: the newest 200 of a queue at most, so `n` of its `count`; `whole` is
 * a queue whose every dead letter has this cause (one call discards them all).
 */
export function plan(group, { max = 200 } = {}) {
  return (group?.members || []).filter((c) => !c.gone && !c.dropped && !c.unknown).map((c) => {
    const whole = !!c.single && !c.rest
    return { cause: c, queue: c.queue, count: c.count || 0, n: Math.min(max, (whole ? c.count : c.n) || 0), whole }
  }).filter((p) => p.n > 0)
}
