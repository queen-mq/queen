// What needs you, in one fact each, for the Overview's rows: how much, and since
// when or which way it goes. Why, and what to do, is on the page a row opens
// (a queue's own: useQueuePage.js `why`). Pure: test/alert-fact.test.js.
import { plural, whole } from '../ui/numbers.js'
import { span } from './words.js'

const num = (v) => Number(v) || 0

/**
 * The failures that are still going on: a run of minutes with failed acks, up
 * to two quiet ones between them, and up to three since the last. `minutes` is
 * the hour's failed acks, a number a minute, the last one not over yet;
 * `buckets` is when each begins, in ms.
 *
 * `{ ms, failed, older }`: when the run began, the acks that failed since
 * then, and whether it reaches the hour's first measured minute, so it began
 * before it. null: nothing fails now.
 */
export function failingRun(minutes, buckets) {
  const all = minutes || []
  const done = all.slice(0, -1)
  let quiet = 0
  let start = null
  for (let i = done.length - 1; i >= 0; i--) {
    if (num(done[i]) > 0) { start = i; quiet = 0 } else if (start === null ? done.length - 1 - i > 2 : ++quiet > 2) break
  }
  if (start === null) return null
  const first = done.findIndex((v) => v != null)
  return { ms: buckets?.[start], failed: all.slice(start).reduce((s, v) => s + num(v), 0), older: start <= Math.max(0, first) + 1 }
}

/**
 * Failed acks. `hour` is the hour's totals, and a count is only ever said with
 * its own time: "since 19:45" counts from 19:45, and only when every failure
 * of the hour came after it. `since` is that clock time, from `run`.
 */
export function acksFact(hour, run = null, since = '') {
  const failed = num(hour?.ackFailed)
  const total = failed + num(hour?.ackSuccess)
  if (!failed) return 'Its acks are failing'
  if (failed === total) return failed === 1 ? 'Its only ack failed in the last hour' : `All ${whole(failed)} acks failed in the last hour`
  if (run && !run.older && since && run.failed >= failed) return `${plural(run.failed, 'ack')} failed since ${since}`
  return `${whole(failed)} of ${whole(total)} acks failed in the last hour`
}

/** A group that is behind: how many wait, how long the oldest has, and where it goes, from what arrives and leaves a second. */
export function lagFact({ pending, lag, inS = null, outS = null }) {
  const goes = inS == null || outS == null || inS === outS ? '' : outS < inS ? ', and growing' : ', and shrinking'
  return `${whole(pending)} waiting, the oldest for ${span(lag)}${goes}`
}

/** Messages that only feed streams read, and none of those runs. */
export const feedFact = (pending, streams) => `${whole(pending)} waiting, and ${streams === 1 ? 'its feed stream is' : `its ${whole(streams)} feed streams are`} not running`

/** Messages that nothing is set up to read; `unread` are those on partitions nothing takes, in a queue that has readers. */
export function readerFact({ pending, unread = 0 }) {
  if (unread) return `${whole(unread)} waiting on partitions that nothing reads`
  return `${whole(pending)} waiting, and nothing reads ${Number(pending) === 1 ? 'it' : 'them'}`
}

/**
 * How many partitions hold some of what waits. `list` is a read of those that
 * hold the most, at most `limit`: it has empty ones too, when there is room.
 */
export function spreadOver(list, limit) {
  const holding = list.filter((p) => num(p.pending) > 0).length
  return `${plural(holding, 'partition')}${holding < limit ? '' : ' or more'}`
}

/** Failed acks that no single queue explains. */
export const everyAckFact = ({ failed, succeeded, queues }) => `${whole(failed)} of ${whole(num(failed) + num(succeeded))} failed in the last hour, over ${plural(queues, 'queue')}`

/** What is wrong in the cluster. Its reason may begin with its name, which the row already says. */
export function cellFact({ words, why }) {
  const rest = why.startsWith(`${words}: `) ? why.slice(words.length + 2) : why
  return rest.charAt(0).toUpperCase() + rest.slice(1)
}
