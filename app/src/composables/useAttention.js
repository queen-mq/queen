// What needs you — ONE rule, used by the Overview's issue list, the sidebar's
// marks, the Queues list and the Consumer groups list, so no two places on
// screen can disagree about the same queue.
//
//   a consumer group     judged by consumerGroupSeverity (useSeverity): its
//                        oldest unconsumed message past the queue's second
//                        lag line is bad, past the first is warn (5 min and
//                        1 min unless Settings moved them); a Dead group (the
//                        broker's word for one that has never consumed) is
//                        mute, not an alert.
//   a Kafka group        (kind 'kafka', read through the Kafka facade) the
//                        same, while it is there and for a grace after its
//                        last member left (groupActivity; 15 min unless
//                        Settings moved it). Past the grace, or with no
//                        presence to date it by, it is inactive: mute. Its
//                        cursors cannot say whether it reads — Kafka clients
//                        commit offsets and take no lease — so the broker's
//                        Dead says nothing about it.
//   a queue              the worst of its live groups and of its acks over the
//                        last hour (ackFailureSeverity with the queue's lines:
//                        a share of the acks failing, past a floor of failures);
//                        and warn when it holds messages that nothing is set up
//                        to read: no live group, no named group at all, not a
//                        topic the Kafka facade created, and Settings does not
//                        say no reader is expected there. A source that reading
//                        queues or filtered groups read warns for its
//                        `messages.unread` alone: what is on partitions that no
//                        group of it and no reader can take.
//
// Why a named group, in any state, takes the "no reader" alarm away: it is a
// subscription somebody made, and its own row tells its story — behind, never
// consumed, inactive. The queue's pending count (unconsumed by its slowest
// cursor) is then some group's backlog, not unread messages, and calling it
// unread is how a queue read by Kafka clients came to say "No reader" at two
// seconds of lag. A topic the Kafka facade created is never read in queue
// mode, and keeps its messages for whoever subscribes next, as Kafka topics
// do: nobody on it yet is not news. What is left is a queue only queue mode
// reads, where a queue-mode cursor that has never consumed is no reader
// (`deadOnly`).
//
// While a part of the cluster does not answer, the list of groups lacks its
// groups. A queue that no known group reads then is marked `readersUnknown`
// (usePartial withReadersUnknown) and raises no "no reader"; and a group whose
// `kind` is null, since nobody could say whether Kafka clients read as it, is
// not judged by its lag: it may be one that nobody runs.
//
// `linesFor` is the settings store's lookup, queue name → the lines in force
// for that queue (and its flags). Without one every queue is judged by the
// tenant's lines.
//
// `ops` is queueOpsStore's Map, queue name → the hour's totals (composables/
// queueOps). Without it (not read yet, or a broker without the route) a queue
// is judged without its acks. The Overview keeps the tenant's ack failures as
// an issue of their own only when no queue's own acks explain them.
//
// Pure: no Vue, no '@/' imports, so test/attention.test.js pins it directly.
import { span } from '../console/words.js'
import { ackFailureSeverity, consumerGroupSeverity, groupActivity } from './useSeverity.js'

const RANK = { bad: 2, warn: 1 }

/** The synthetic group of the groupless pop. Every other name is a subscription. */
const QUEUE_MODE = '__QUEUE_MODE__'

const num = (v) => {
  if (v === null || v === undefined || v === '') return null
  const x = Number(v)
  return Number.isFinite(x) ? x : null
}

// Not a function when a caller hands groupAttention straight to Array.map,
// which passes the index here.
const linesOf = (linesFor, queue) => (typeof linesFor === 'function' ? linesFor(queue) : undefined)

/** A consumer group's verdict: 'bad' | 'warn' | 'ok' | 'mute' (Dead, an inactive Kafka group, or one of an unknown kind). */
export function groupAttention(g, linesFor) {
  if (g?.kind === null) return 'mute'
  const lines = linesOf(linesFor, g?.queueName)
  if (groupActivity(g, lines) === 'inactive') return 'mute'
  return consumerGroupSeverity({ state: g?.state, maxTimeLag: g?.maxTimeLag }, lines)
}

/**
 * What a group's row says, one step finer than its verdict: groupAttention's,
 * except a Kafka group with no live member — 'inactive' past the grace, and
 * 'empty' inside it while its lag is fine (its consumers stopped five minutes
 * ago: that is not "Stable"). Behind is behind, members or not. 'unknown' when
 * nobody could say what kind of group it is.
 *
 * @returns {'bad'|'warn'|'ok'|'mute'|'inactive'|'empty'|'unknown'}
 */
export function groupState(g, linesFor) {
  if (g?.kind === null) return 'unknown'
  const activity = groupActivity(g, linesOf(linesFor, g?.queueName))
  if (activity === 'inactive') return 'inactive'
  const sev = groupAttention(g, linesFor)
  return activity === 'idle' && sev === 'ok' ? 'empty' : sev
}

/**
 * A Kafka group with no live member in a few words, for its row and its
 * detail: when it was last seen — on the broker's clock, so `inactiveSeconds`
 * and never this browser's — or why it cannot be dated. '' for a live group
 * and for a native one.
 */
export function groupPresence(g, linesFor) {
  const activity = groupActivity(g, linesOf(linesFor, g?.queueName))
  if (activity === null || activity === 'live') return ''
  const away = num(g.inactiveSeconds)
  if (away !== null) return `last seen ${span(away)} ago`
  // Alive, with members that no longer subscribe to this queue; else a facade
  // that reports no presence at all (an older broker, or presence turned off).
  return g.state === 'Empty' && num(g.liveMembers) === 0 && !g.lastSeenAt
    ? 'not subscribed by its members'
    : 'no member data'
}

/**
 * A queue's acks over the last hour: `{ sev: ''|'warn'|'bad', hour }`, `hour`
 * being its totals in `ops` (queueOpsStore's Map), or null when `ops` has none.
 */
export function ackAttention(name, linesFor, ops = null) {
  const hour = typeof ops?.get === 'function' ? ops.get(name) || null : null
  const sev = hour
    ? ackFailureSeverity({ failed: hour.ackFailed, succeeded: hour.ackSuccess }, linesOf(linesFor, name))
    : ''
  return { sev, hour }
}

/**
 * The queues that need you, in the order they were given, each as
 *   { name, sev: 'bad'|'warn', reason: 'lag'|'acks'|'noReader'|'feedDown', lag, pending, deadOnly, ops, readers?, unread? }
 * `lag` is the worst live group's age in seconds; `deadOnly` says the queue has
 * a queue-mode cursor, but it has never consumed; `unread` (a routed source's
 * noReader only) says `pending` is the part on partitions nothing reads, not
 * the whole queue; `ops` is the queue's hour
 * (queueOps) when `ops` has it. A queue behind AND failing acks takes the
 * worse of the two, and 'lag' on a tie.
 */
// A feed stream's states in which it reads nothing (console/streams/feedStreams.js shardState).
const FEED_DOWN = new Set(['gone', 'failed', 'quiet', 'never'])

// A source that reading queues or filtered groups read (`route.readers`,
// PLAN_ROUTING.md §3.5): they consume what they take, and the source keeps
// the rest until its retention ends, so nobody popping it is not "no reader".
// What has no reader there the broker counts: `messages.unread`, the messages
// on partitions that no group of the queue reads and no reader's where can
// take (a filtered group on `partition in (...)` that leaves p4 out). A where
// on the payload or the headers may take a message anywhere: never unread.
const routeRead = (q) => Array.isArray(q?.route?.readers) && q.route.readers.length > 0

export function queueAttention(queues = [], groups = [], linesFor, ops = null) {
  const byQueue = new Map()
  for (const g of groups || []) {
    const q = g?.queueName
    if (!q) continue
    if (!byQueue.has(q)) byQueue.set(q, [])
    byQueue.get(q).push(g)
  }
  const out = []
  for (const q of queues || []) {
    if (!q?.name) continue
    const pending = num(q.messages?.pending) || 0
    const all = byQueue.get(q.name) || []
    const live = all.filter((g) => groupAttention(g, linesFor) !== 'mute')
    let sev = null
    let lag = 0
    for (const g of live) {
      const s = groupAttention(g, linesFor)
      lag = Math.max(lag, num(g.maxTimeLag) || 0)
      if ((RANK[s] || 0) > (RANK[sev] || 0)) sev = s
    }
    const named = all.some((g) => g.name !== QUEUE_MODE)
    const { sev: ackSev, hour } = ackAttention(q.name, linesFor, ops)
    let reason = sev === 'bad' || sev === 'warn' ? 'lag' : null
    if ((RANK[ackSev] || 0) > (RANK[sev] || 0)) { sev = ackSev; reason = 'acks' }
    if (reason) {
      out.push({ name: q.name, sev, reason, lag, pending, deadOnly: false, ops: hour })
    } else if (routeRead(q)) {
      // A feed stream that runs may read those partitions: the broker cannot tell.
      const unread = num(q.messages?.unread) || 0
      const feedRuns = (Array.isArray(q.feedReaders) ? q.feedReaders : []).some((r) => !FEED_DOWN.has(r?.status))
      if (unread > 0 && !feedRuns && q.kafkaTopic !== true && !q.readersUnknown && !linesOf(linesFor, q.name)?.noReaderOk) {
        out.push({ name: q.name, sev: 'warn', reason: 'noReader', lag, pending: unread, unread, deadOnly: false, ops: hour })
      }
    } else if (pending > 0 && live.length === 0 && !named && q.kafkaTopic !== true && !q.readersUnknown
      && !linesOf(linesFor, q.name)?.noReaderOk) {
      // A feed stream reads without a consumer group (queuesStore `feedReaders`):
      // the queue has a reader while one of its streams runs, or was stopped on
      // purpose; when every one is down, nothing reads it.
      const readers = Array.isArray(q.feedReaders) ? q.feedReaders : []
      if (!readers.length) {
        out.push({ name: q.name, sev: 'warn', reason: 'noReader', lag, pending, deadOnly: all.length > 0, ops: hour })
      } else if (readers.every((r) => FEED_DOWN.has(r?.status))) {
        out.push({ name: q.name, sev: 'warn', reason: 'feedDown', lag, pending, deadOnly: false, ops: hour, readers })
      }
    }
  }
  return out
}

/**
 * Groups worst lag first, with the inactive Kafka groups (groupActivity) after
 * all the others. Their lag grows for as long as nobody runs them, so at the
 * top of a list sorted by lag they would push the groups that are behind now
 * out of sight. Each part keeps its lag order, and equal lags their given
 * order. `groups` is not modified.
 */
export function byLagInactiveLast(groups = [], linesFor) {
  return (groups || [])
    .map((g, i) => ({
      g,
      i,
      gone: groupActivity(g, linesOf(linesFor, g?.queueName)) === 'inactive',
      lag: num(g?.maxTimeLag) || 0,
    }))
    .sort((a, b) => (a.gone - b.gone) || (b.lag - a.lag) || (a.i - b.i))
    .map((x) => x.g)
}
