// The Moves tab: the moves of namespaces between sub-clusters, each in plain
// words, its steps as a timeline, and the catalog's advice with its cost.
// From catalog.js readCluster. Pure: test/moves.test.js.
//
// A move's steps, in order (PLAN_GROUPS_AND_MOVES_API.md): registered,
// copyingMessages, copyingRows, following, frozen, givenAway, taken, keeping,
// cleaning, done; or it ends as calledOff or failed. Until part 4b a move goes
// from copyingMessages to frozen and copies the rows while frozen, and has no
// `following` and no `rows.passes`.

import { bytes, whole, wait } from '../../ui/numbers.js'
import { rate, span } from '../words.js'
import { failedMoves, isRunning, namesText, num, scName } from './catalog.js'

const two = (n) => String(n).padStart(2, '0')
/** "09:41", in this browser's time. */
export const hhmm = (ms) => { const d = new Date(ms); return `${two(d.getHours())}:${two(d.getMinutes())}` }

/** Where a move is, in plain words. */
export function stepWords(m, { clock = hhmm } = {}) {
  if (!m) return '–'
  const keep = num(Date.parse(m.keepUntil))
  switch (m.step) {
    case 'registered': return 'starting'
    case 'copyingMessages': return 'copying messages'
    case 'copyingRows': return m.namespaces?.length > 1 ? 'copying their state' : 'copying its state'
    case 'following': return 'following changes'
    case 'frozen': return 'paused, last changes going over'
    case 'givenAway': case 'taken': return 'switching'
    case 'keeping': return keep != null ? `done, the old copy is kept until ${clock(keep)}` : 'done, the old copy is kept'
    case 'cleaning': return 'done, cleaning up'
    case 'done': return 'done'
    case 'calledOff': return 'called off, nothing changed'
    case 'failed': return m.error?.message ? `failed: ${m.error.message.replace(/\.$/, '')}` : 'failed'
    default: return m.step || '–'
  }
}

/** Two sizes in the unit of the second: "1.8 of 2.3 GB"; "–" when neither is known. */
export function sizeOf(part, total) {
  const p = num(part); const t = num(total)
  if (p === null && t === null) return '–'
  if (t === null) return bytes(p)
  const u = ['B', 'KB', 'MB', 'GB', 'TB', 'PB']
  let i = 0
  while (t / 1024 ** i >= 1024 && i < u.length - 1) i++
  const said = (v) => { const x = v / 1024 ** i; return x < 10 && i > 0 ? String(Number(x.toFixed(1))) : String(Math.round(x)) }
  return `${p === null ? '–' : said(p)} of ${said(t)} ${u[i]}`
}

/** What a move copied: its messages, its rows, and its passes once it follows changes. */
export function copiedOf(m) {
  const msg = m?.messages || {}
  const rows = m?.rows || {}
  const passes = num(rows.passes)
  // `total` is what the copy found when it began; `copied` counts every pass,
  // so a row written during the copy is copied again and `copied` can pass
  // `total`: then only the copies are said, never "163 of 109".
  const over = num(rows.copied) != null && num(rows.total) != null && num(rows.copied) > num(rows.total)
  return {
    messages: sizeOf(msg.bytesCopied, msg.bytesTotal),
    share: num(msg.bytesTotal) ? Math.min(1, (num(msg.bytesCopied) || 0) / num(msg.bytesTotal)) : null,
    rows: num(rows.total) == null && num(rows.copied) == null ? '–' : over ? `${whole(rows.copied)} copied` : `${whole(rows.copied)} of ${whole(rows.total)}`,
    // passes only once it follows changes (part 4b), and has made one
    passes: !passes ? '' : `${whole(passes)} ${passes === 1 ? 'pass' : 'passes'}${num(rows.lastPassRows) != null ? `, the last of ${whole(rows.lastPassRows)} rows` : ''}`,
  }
}

const WHO = { person: 'by a person', advice: 'on advice', placement: 'by a placement' }

/**
 * One row a move, running first, then the ended ones, the newest first:
 * { key, id, label, names, tenant, from, to, route, words, running, needs,
 *   failed, copied, share, rows, paused, started, ended }.
 * `needs`: it failed, and no later move of its namespaces settled it.
 */
export function moveRows(c, { clock = hhmm } = {}) {
  if (!c) return []
  const failing = new Set(failedMoves(c.moves).map((m) => m.id))
  return c.moves.map((m) => {
    const got = copiedOf(m)
    return {
      key: m.id, id: m.id, label: namesText(m.namespaces), names: m.namespaces, tenant: m.tenant,
      from: m.from, to: m.to, route: `${m.from ?? '–'} to ${m.to ?? '–'}`,
      words: stepWords(m, { clock }), running: isRunning(m), needs: failing.has(m.id), failed: m.step === 'failed',
      copied: got.messages, share: got.share, rows: got.rows, passes: got.passes,
      // its rows in one short line under its messages: "120 of 18,000 rows", "18,000 rows, 3 passes"
      progress: [
        got.rows === '–' ? '' : num(m.rows?.copied) != null && num(m.rows.copied) >= num(m.rows.total) ? `${whole(m.rows.copied)} ${num(m.rows.copied) === 1 ? 'row' : 'rows'}` : `${got.rows} rows`,
        num(m.rows?.passes) ? `${whole(m.rows.passes)} ${num(m.rows.passes) === 1 ? 'pass' : 'passes'}` : '',
      ].filter(Boolean).join(', '),
      paused: num(m.pausedMs) != null ? wait(m.pausedMs) : '–',
      started: m.started, ended: m.ended, by: WHO[m.startedBy] || '',
    }
  }).sort((a, b) => Number(b.running) - Number(a.running) || (b.running ? (b.started ?? 0) - (a.started ?? 0) : (b.ended ?? b.started ?? 0) - (a.ended ?? a.started ?? 0)))
}

/** What the Moves tab says first: a failed move, else what runs, else what is advised. */
export function movesAnswer(c) {
  if (!c) return null
  const failed = failedMoves(c.moves)
  if (failed.length) return { needs: true, text: failed.length === 1 ? `The move of ${namesText(failed[0].namespaces)} failed` : `${failed.length} moves failed` }
  const running = c.moves.filter(isRunning).length
  const waiting = c.advice.filter((a) => a.state === 'waiting').length
  const advice = waiting ? `${waiting === 1 ? 'one piece' : `${whole(waiting)} pieces`} of advice ${waiting === 1 ? 'waits' : 'wait'}` : ''
  if (running) return { text: `${running === 1 ? 'One move' : `${whole(running)} moves`} running${advice ? `, and ${advice}` : ''}` }
  if (advice) return { text: `No move running, and ${advice}` }
  return { text: 'No move running' }
}

// ---- a move's steps, as a timeline -------------------------------------------------

const LINE = {
  registered: () => 'starting',
  copyingMessages: () => 'copying messages',
  copyingRows: (m) => (m.namespaces?.length > 1 ? 'copying their state' : 'copying its state'),
  following: () => 'following changes',
  frozen: () => 'paused, last changes going over',
  switch: () => 'switching',
  keeping: () => 'the old copy is kept',
  cleaning: () => 'cleaning up',
  done: () => 'done',
}
const step = (s) => (s === 'givenAway' || s === 'taken' ? 'switch' : s)

/**
 * Its steps, the first one first: [{ key, words, at, until, state, needs }].
 * `state` is 'past', 'now', 'next' or 'end' (how it ended, when it was called
 * off or failed). The steps it went through after a stop are the ones its
 * numbers show: messages copied, rows copied, a freeze.
 */
export function moveTimeline(m) {
  if (!m) return []
  const has4b = num(m.rows?.passes) != null
  const order = has4b
    ? ['registered', 'copyingMessages', 'copyingRows', 'following', 'frozen', 'switch', 'keeping', 'cleaning', 'done']
    : ['registered', 'copyingMessages', 'frozen', 'copyingRows', 'switch', 'keeping', 'cleaning', 'done']
  // a move over (kept, cleaning, done) ended at its switch
  const at = { registered: m.started, frozen: num(Date.parse(m.frozenAt)), switch: ['keeping', 'cleaning', 'done'].includes(m.step) ? m.ended : null }
  const line = (k, state) => ({ key: k, words: LINE[k](m), at: at[k] ?? null, until: k === 'keeping' ? num(Date.parse(m.keepUntil)) : null, state, needs: false })
  if (m.step === 'failed' || m.step === 'calledOff') {
    let reached = 0
    if ((num(m.messages?.bytesCopied) || 0) > 0) reached = Math.max(reached, order.indexOf('copyingMessages'))
    if ((num(m.rows?.copied) || 0) > 0) reached = Math.max(reached, order.indexOf('copyingRows'))
    if (num(Date.parse(m.frozenAt)) != null) reached = Math.max(reached, order.indexOf('frozen'))
    const failed = m.step === 'failed'
    return [
      ...order.slice(0, reached + 1).map((k) => line(k, 'past')),
      { key: m.step, words: failed ? stepWords(m) : 'called off, nothing changed', at: m.ended, until: null, state: 'end', needs: failed },
    ]
  }
  const now = order.indexOf(step(m.step))
  return order.map((k, i) => line(k, now < 0 ? 'next' : i < now ? 'past' : i === now ? (k === 'done' ? 'past' : 'now') : 'next'))
}

/**
 * One move in full: what it says first, its facts, what it copied, its error,
 * and what can be done to it: called off until the switch, undone while the
 * old copy is kept (`until`).
 */
export function moveDetail(m, { clock = hhmm, when = hhmm } = {}) {
  if (!m) return null
  const names = namesText(m.namespaces)
  const got = copiedOf(m)
  const paused = num(m.pausedMs)
  const keep = num(Date.parse(m.keepUntil))
  const deadline = num(Date.parse(m.freezeDeadlineAt))
  let says
  if (m.step === 'failed') says = { needs: true, text: `It failed${m.error?.message ? `: ${m.error.message.replace(/\.$/, '')}` : ''}.${num(Date.parse(m.frozenAt)) == null ? ' Nothing changed for clients.' : ''}` }
  else if (m.step === 'calledOff') says = { text: `It was called off: nothing changed for clients, and ${names} stayed in ${scName(m.from)}.` }
  else if (m.step === 'registered') says = { text: `It is starting: ${scName(m.to)} gets ready to take ${names}.` }
  else if (m.step === 'copyingMessages') says = { text: `It is copying the messages of ${names} to ${scName(m.to)} while clients keep working: ${got.messages} so far.` }
  else if (m.step === 'copyingRows') says = { text: `It is copying the state of ${names}: ${got.rows} rows so far.` }
  else if (m.step === 'following') says = { text: `It follows the changes to ${names} while clients keep working${got.passes ? `: ${got.passes}` : ''}.` }
  else if (m.step === 'frozen') says = { text: `It is paused while the last changes to ${names} go over${deadline != null ? `, until ${clock(deadline)} at the latest` : ''}. Reads still work.` }
  else if (m.step === 'givenAway' || m.step === 'taken') says = { text: `It is switching: ${scName(m.to)} takes ${names} over.` }
  else {
    const done = `Done: ${names} ${m.namespaces.length > 1 ? 'live' : 'lives'} in ${scName(m.to)}${paused != null ? `, after a pause of ${wait(paused)}` : ''}.`
    says = { text: m.step === 'keeping' ? `${done} The old copy is kept${keep != null ? ` until ${clock(keep)}` : ''}: until then it can be undone.` : m.step === 'cleaning' ? `${done} The old copy is being deleted.` : done }
  }
  const facts = [['Namespaces', names]]
  if (m.tenant) facts.push(['Tenant', m.tenant])
  facts.push(['From', scName(m.from)], ['To', scName(m.to)])
  facts.push(['Started', m.started != null ? `${when(m.started)}${WHO[m.startedBy] ? `, ${WHO[m.startedBy]}` : ''}` : '–'])
  if (m.ended != null) facts.push(['Ended', when(m.ended)])
  if (num(m.estimatedPauseMs) != null) facts.push(['Pause, estimated', wait(m.estimatedPauseMs)])
  if (paused != null) facts.push(['Paused', wait(paused)])
  if (m.step === 'frozen' && deadline != null) facts.push(['Paused until', `${clock(deadline)} at the latest`])
  if (keep != null && (m.step === 'keeping' || m.canUndo)) facts.push(['Old copy kept', `until ${clock(keep)}`])
  const copied = [['Messages', got.messages], ['Rows', got.rows]]
  if (got.passes) copied.push(['Passes', got.passes])
  return {
    id: m.id, title: names, says, facts, copied, error: m.error, steps: moveTimeline(m),
    canCancel: m.canCancel, canUndo: m.canUndo, until: keep,
  }
}

// ---- advice --------------------------------------------------------------------

/** A sentence the broker wrote, with its full stop: "…for 10 minutes." */
export const sentence = (s) => { const t = String(s || '').trim(); return !t ? '' : /[.!?]$/.test(t) ? t : `${t}.` }

/** A piece of advice's cost, in words: what it copies, the pause, the steps that would start or stop crossing, how long. */
export function costWords(cost) {
  if (!cost || typeof cost !== 'object') return []
  const out = []
  if (num(cost.bytesToCopy) != null) out.push(`${bytes(cost.bytesToCopy)} to copy`)
  if (num(cost.pauseMs) != null) out.push(`a pause of about ${wait(cost.pauseMs)}`)
  const d = num(cost.crossStepsPerSecondDelta)
  if (d != null) out.push(d === 0 ? 'no step would start or stop crossing' : d > 0 ? `${rate(d)} steps a second would start crossing` : `${rate(-d)} steps a second would stop crossing`)
  if (num(cost.estimatedSeconds) != null) out.push(`about ${span(cost.estimatedSeconds)}`)
  return out
}

const ENDED = { started: 'started', dismissed: 'dismissed', expired: 'no longer needed' }

/**
 * The advice: the pieces waiting, each with its sentences and its cost; then
 * those started, dismissed or no longer needed in the last 24 hours, said
 * quietly. A `resize` piece has no move to start: only bigger machines help.
 */
export function adviceRows(c, { clock = hhmm } = {}) {
  if (!c) return { waiting: [], earlier: [] }
  const row = (a) => ({
    key: a.id, id: a.id, kind: a.kind, resize: a.kind === 'resize', what: a.what, why: a.why, after: a.after,
    cost: costWords(a.cost), move: a.move, state: a.state,
    ended: ENDED[a.state] ? `${ENDED[a.state]}${a.ended != null && a.state !== 'expired' ? ` at ${clock(a.ended)}` : ''}` : '',
    startedMove: typeof a.startedMove === 'string' ? a.startedMove : null,
  })
  const waiting = c.advice.filter((a) => a.state === 'waiting').sort((a, b) => (b.created ?? 0) - (a.created ?? 0)).map(row)
  const earlier = c.advice.filter((a) => a.state !== 'waiting').sort((a, b) => (b.ended ?? b.created ?? 0) - (a.ended ?? a.created ?? 0)).map(row)
  return { waiting, earlier }
}
