// The alert lines in words, and what they catch now: the queues and the nodes
// past one, each with the line it passed. Pure: test/caught.test.js.
import { queueAttention } from '../../composables/useAttention.js'
import { LINE_META, readSettings } from '../../composables/settingsDoc.js'
import { lineText, linesForDoc } from './alertLines.js'
import { span } from '../words.js'

/**
 * Each line: what happens past it, and what it measures. There are two lines
 * for most things: the first says it needs you, the second says it is
 * failing, so it comes first on the Overview.
 */
export const SAYS = Object.freeze({
  lagWarnSeconds: ['A group needs you', 'Its oldest message has waited this long'],
  lagBadSeconds: ['A group is failing', 'The same, where it comes first on the Overview'],
  inactiveAfterSeconds: ['A Kafka group is not running', 'With no member for this long, how far behind it is does not count'],
  backlogWarnSeconds: ['A backlog needs you', 'What waits, as the time the acks take to clear it'],
  backlogBadSeconds: ['A backlog is failing', 'The same, where it is worse'],
  ackWarnRate: ['Failed acks need you', 'Of the acks of the last hour'],
  ackBadRate: ['Acks are failing', 'The same, where it comes first on the Overview'],
  memWarnShare: ['A node’s memory needs you', 'Of the memory it may use'],
  memBadShare: ['A node’s memory is failing', 'Past its limit the node is killed'],
  cpuWarnShare: ['A node’s CPU needs you', 'Of the cores it may use'],
  noReaderOk: ['No reader is expected', 'Messages may wait with no group to read them'],
})
export const sayOf = (key) => SAYS[key]?.[0] || key

const LAG = { warn: 'lagWarnSeconds', bad: 'lagBadSeconds' }
const ACKS = { warn: 'ackWarnRate', bad: 'ackBadRate' }
/** "1.4% of acks fail". */
function failing(ops) {
  const failed = Number(ops?.ackFailed) || 0
  const all = failed + (Number(ops?.ackSuccess) || 0)
  return all ? `${Math.round((failed / all) * 1000) / 10}% of acks fail` : 'acks fail'
}
const whole = (n) => Math.round(Number(n) || 0).toLocaleString('en-US')

/**
 * What the saved lines catch now, as the Overview has it: the queues, the
 * worst first, then the nodes short of memory or CPU.
 *   { key, name, mono, to, line, value }
 * `line` says which line it passed ("Its own line, 30 s" for a queue's own).
 *
 * @param {Array<object>} cell the frame's cell issues ({ key: 'cell:<node>:memory', words, why })
 * @returns {Array<object>|null} null while the queues or the groups are read
 */
export function caughtNow({ queues, groups, ops, raw, cell = [] }) {
  if (!Array.isArray(queues) || !Array.isArray(groups)) return null
  const own = readSettings(raw).queues
  const worstFirst = queueAttention(queues, groups, linesForDoc(raw), ops).sort((a, b) => (b.sev === 'bad') - (a.sev === 'bad'))
  const out = worstFirst.map((i) => {
    const key = i.reason === 'lag' ? LAG[i.sev] : i.reason === 'acks' ? ACKS[i.sev] : null
    const mine = key ? own.get(i.name)?.[key] : undefined
    return {
      key: `q:${i.name}`, name: i.name, mono: true, to: `/queues/${encodeURIComponent(i.name)}`,
      line: i.reason === 'feedDown' ? 'Its streams are down' : !key ? 'Nothing reads it' : mine !== undefined ? `Its own line, ${lineText(LINE_META[key], mine)}` : sayOf(key),
      value: i.reason === 'lag' ? `${span(i.lag)} behind` : i.reason === 'acks' ? failing(i.ops) : `${whole(i.pending)} waiting`,
    }
  })
  for (const c of cell) {
    const kind = /:(memory|cpu)(?:$|:)/.exec(c.key || '')?.[1]
    if (kind) out.push({ key: c.key, name: c.name || c.words, mono: false, to: '/cluster', line: sayOf(kind === 'cpu' ? 'cpuWarnShare' : c.sev === 'bad' ? 'memBadShare' : 'memWarnShare'), value: c.why || '' })
  }
  return out
}
