// One queue: is it all right, and if not, why. The same rule as the Overview
// (useAttention.queueAttention over the last hour), then the facts behind it.
//
// Reads, every 30 s (the app's ticker):
//   stores: resources/queues (with each queue's `route`), consumer-groups, workload?groupBy=queue, alert lines
//   GET /api/v1/analytics/queue-ops?queue=&from&to    its traffic and waiting, the window
//   GET /api/v1/resources/partitions?queue=&limit=500 the partitions holding the most
//   GET /api/v1/timers/:queue?limit=50                its timers, the first 50 by key
//   GET /api/v1/analytics/dlq-signatures?queue=       why its dead letters failed (when it has some)
//   GET /api/v1/resources/queues/:queue               its route's ages and catch-up (when it takes part in one)
// The tabs read their own lists (messages, dead letters, options).
import { computed, ref, shallowRef, watch } from 'vue'
import { queues as queuesApi, system, timers as timersApi } from '@/api'
import { describeApiError } from '@/api/errors'
import { groupAttention, queueAttention } from '@/composables/useAttention'
import { gatedVerdict } from '@/composables/useGatedVerdict'
import { acksText } from '@/composables/queueOps'
import { readSinceRefresh, useAutoRefresh } from '@/composables/useRefresh'
import { SEV_BAD, SEV_WARN } from '@/composables/useSeverity'
import { currentEpoch } from '@/stores/identity'
import { useGroupsStore } from '@/stores/groupsStore'
import { useJudged } from '@/stores/judged'
import { useQueueOpsStore } from '@/stores/queueOpsStore'
import { useQueuesStore } from '@/stores/queuesStore'
import { useSettingsStore } from '@/stores/settingsStore'
import { plural, whole } from '@/ui/numbers'
import { spreadOver } from './alertFact.js'
import { holdLines, readByLine, readsLine, routeOf } from './queues/routeView'
import { timerRows } from './state/stateViews'
import { feedQueueState } from './streams/feedStreams'
import { trafficCharts } from './trafficCharts.js'
import { clock, nowMs } from './useWindow'
import { perSecond, rate, span } from './words.js'

export const QUEUE_MODE = '__QUEUE_MODE__'
export const TIMERS = 50
const PARTITIONS = 500
export const tone = (sev) => (sev === SEV_BAD ? 'red' : sev === SEV_WARN ? 'amber' : '')
const capital = (s) => (s ? s[0].toUpperCase() + s.slice(1) : s)

export function useQueuePage(name, win) {
  const qs = useQueuesStore()
  const gs = useGroupsStore()
  const os = useQueueOpsStore()
  const ss = useSettingsStore()
  const linesFor = (q) => ss.linesFor(q)

  const ops = shallowRef(null)
  const opsKey = ref('')
  const opsError = ref('')
  const parts = shallowRef(null)
  const partsError = ref('')
  const timers = shallowRef(null)       // { rows, more }
  const timersOff = ref(null)           // 'absent' | 'gated' | 'paused': none here, or not for now
  const timersError = ref('')
  const sig = shallowRef(null)
  const sigAt = ref(0)
  // Its own read, for a queue in a route: the list's `route` without the ages
  // of its readers and holders and a catch-up's progress, which only one
  // queue's read pays for.
  const detail = shallowRef(null)
  const missing = ref(false)
  // Not in the list, and why it could not be asked for by name either.
  const unread = ref('')

  const row = computed(() => (qs.queues.value || []).find((q) => q.name === name.value) || null)
  const groups = computed(() => (gs.groups.value || []).filter((g) => g.queueName === name.value))
  const groupsKnown = computed(() => gs.groups.value != null)
  // None is known, and the list of groups is not whole.
  const readersUnknown = computed(() => !groups.value.length && gs.lacks.value != null)
  const hour = computed(() => os.ops.value?.get(name.value) || null)
  const minutes = computed(() => os.series.value?.get(name.value) || null)
  // Read by feed streams and by no consumer group: what it holds waits for nobody.
  const feedOnly = computed(() => groups.value.length === 0 && Array.isArray(row.value?.feedReaders) && row.value.feedReaders.length > 0)
  const known = useJudged().judged
  const judged = computed(() => !!row.value && known.value)
  const issue = computed(() => (judged.value ? queueAttention([row.value], gs.groups.value, linesFor, os.ops.value)[0] || null : null))
  const winKey = () => `${name.value}|${win.value.custom ? `${win.value.from}-${win.value.to}` : win.value.id}`

  async function readTimers(q, epoch) {
    if (timersOff.value && timersOff.value !== 'paused') return
    try {
      const r = await timersApi.list(q, { limit: TIMERS }, { quiet: true, probe: true })
      if (epoch !== currentEpoch() || q !== name.value) return
      const read = timerRows([{ queue: q, rows: r.data?.rows || [], truncated: r.data?.truncated === true }])
      timers.value = { rows: read.rows, more: read.more }
      timersError.value = ''
      timersOff.value = null
    } catch (e) {
      if (epoch !== currentEpoch() || q !== name.value) return
      const v = gatedVerdict(e)
      timersOff.value = v === 'transient' ? null : v
      if (v === 'transient' || v === 'paused') timersError.value = describeApiError(e)
    }
  }

  async function refresh(force = false) {
    const epoch = currentEpoch()
    const q = name.value
    const w = win.value
    const key = winKey()
    const mine = () => epoch === currentEpoch() && q === name.value
    const fresh = force === true ? { force: true } : { ttlMs: 25_000 }
    await Promise.allSettled([
      qs.fetchQueues(fresh),
      gs.fetchGroups(fresh),
      os.fetchOps(),
      ss.fetchSettings(),
      !ops.value || opsKey.value !== key || !w.custom
        ? system.getQueueOps({ queue: q, from: w.iso.from, to: w.iso.to }, { quiet: true }).then((r) => {
          if (!mine() || key !== winKey()) return
          ops.value = r.data
          opsKey.value = key
          opsError.value = ''
        }, (e) => { if (mine() && key === winKey()) opsError.value = describeApiError(e) })
        : null,
      queuesApi.partitions({ queue: q, limit: PARTITIONS }, { quiet: true, probe: true }).then(
        (r) => { if (mine()) { parts.value = r.data; partsError.value = '' } },
        (e) => { if (mine()) partsError.value = describeApiError(e) },
      ),
      readTimers(q, epoch),
    ])
    if (!mine()) return
    if (row.value?.route) {
      queuesApi.get(q, { quiet: true, probe: true }).then((r) => { if (mine()) detail.value = r.data }).catch(() => {})
    } else detail.value = null
    // Not in the listing: ask for it by name, so a deleted or mistyped queue says so.
    if (!row.value && qs.lastFetched.value) {
      try {
        await queuesApi.get(q, { quiet: true, probe: true })
        if (mine()) { missing.value = false; unread.value = '' }
      } catch (e) {
        if (mine()) { missing.value = e?.status === 404; unread.value = missing.value ? '' : describeApiError(e) }
      }
    } else { missing.value = false; unread.value = '' }
    // The causes of its dead letters, at most once a minute.
    if ((row.value?.messages?.deadLetter || 0) > 0 && (Date.now() - sigAt.value > 60_000 || !readSinceRefresh(sigAt.value))) {
      sigAt.value = Date.now()
      system.getDlqSignatures({ queue: q }, { quiet: true, probe: true }).then((r) => { if (mine()) sig.value = r.data }).catch(() => {})
    }
  }
  useAutoRefresh(() => refresh())
  refresh()
  watch(() => winKey(), () => refresh())

  // ---- its charts ----
  const pendingNow = computed(() => row.value?.messages?.pending ?? null)
  const charts = computed(() => trafficCharts(opsKey.value === winKey() ? ops.value : null, win.value, { pendingNow: pendingNow.value }))
  const chartsLoading = computed(() => opsKey.value !== winKey() && !opsError.value)
  const chartsError = computed(() => (opsKey.value !== winKey() ? opsError.value : ''))

  // ---- is it all right ----
  const inS = computed(() => perSecond(minutes.value?.push))
  const outS = computed(() => perSecond(minutes.value?.pop))
  const worstGroup = computed(() => {
    const live = groups.value.filter((g) => groupAttention(g, linesFor) !== 'mute')
    return [...live].sort((a, b) => (b.maxTimeLag || 0) - (a.maxTimeLag || 0))[0] || null
  })
  /** { word, needs, text, feed? }: the header's word, and the sentence under the tabs. */
  const verdict = computed(() => {
    const r = row.value
    if (!r || !judged.value) return null
    const pending = r.messages?.pending || 0
    const i = issue.value
    if (i?.reason === 'acks') return { needs: true, word: 'Failing', text: `${capital(acksText(i.ops))} in the last hour.` }
    if (i?.reason === 'lag') {
      const g = worstGroup.value
      const growing = inS.value != null && outS.value != null && outS.value < inS.value
      return { needs: true, word: growing ? 'Not draining' : 'Behind', text: `${!g ? 'A group' : g.name === QUEUE_MODE ? 'Queue mode' : g.name} is ${span(i.lag)} behind, with ${whole(pending)} waiting.` }
    }
    if (i?.reason === 'noReader') {
      return { needs: true, word: 'No reader', text: i.unread ? `${whole(i.unread)} waiting on partitions that no group or reader takes.` : `${whole(pending)} waiting, and no consumer group reads it.` }
    }
    // Read by feed streams and no consumer group: nothing is acked, nothing waits.
    const feed = groups.value.length === 0 ? feedQueueState(r.feedReaders, pending) : null
    if (feed) return { needs: !!feed.tone, word: feed.word, text: feed.title, feed: r.feedReaders }
    if (pending > 0 && inS.value != null && outS.value != null && outS.value > inS.value) {
      const eta = pending / (outS.value - inS.value)
      if (eta >= 10) return { word: 'Catching up', text: `${whole(pending)} waiting. At this pace it clears in ${eta < 60 ? 'under a minute' : `about ${span(eta)}`}.` }
    }
    const h = hour.value
    if (!h || (!h.pushMessages && !h.popMessages)) return { word: 'Quiet', text: 'Nothing arrived or left in the last hour.' }
    return { word: 'Flowing', text: 'Every group keeps up.' }
  })

  // ---- why it needs you: its sentence, and what stands under it ----
  const pace = computed(() => {
    const i = inS.value
    const o = outS.value
    if (i == null || o == null) return ''
    if (o < i) return `${rate(i)} a second arrive and it takes ${rate(o)}, so the pile grows. `
    if (o > i) return `It takes ${rate(o - i)} a second more than arrive. `
    return ''
  })
  const why = computed(() => {
    const i = issue.value
    if (!i) return null
    const r = row.value || {}
    if (i.reason === 'acks') {
      const s = sig.value
      const newest = Date.parse(s?.newest) || null
      const dead = r.messages?.deadLetter ?? s?.rowsNow ?? 0
      const still = newest && nowMs.value - newest < 600_000
      const last = !newest ? '' : still ? ` The last one failed ${nowMs.value - newest < 5000 ? 'just now' : `${span((nowMs.value - newest) / 1000)} ago`}, so a replay now would fail the same way.` : ` The last one failed at ${clock(newest)}.`
      return {
        kind: 'acks',
        causes: (s?.signatures || []).map((c) => ({ text: String(c.text ?? ''), n: Number(c.n) || 0, share: Number(c.share) || 0 })),
        line: dead ? `It has ${plural(dead, 'dead letter')}.${last}` : 'A failed ack is tried again until the retry limit, then it is a dead letter.',
      }
    }
    if (i.reason === 'lag') {
      const list = parts.value?.partitions || []
      const pending = r.messages?.pending || list.reduce((s, p) => s + (p.pending || 0), 0)
      const total = r.partitions || parts.value?.walked || list.length
      const top = list.slice(0, 3).reduce((s, p) => s + (p.pending || 0), 0)
      const share = pending ? Math.min(1, top / pending) : 0
      const line = !parts.value && !partsError.value ? null : !list.length ? ''
        : share >= 0.6 && total >= 5
          ? `${Math.min(3, list.length)} of ${whole(total)} partitions hold ${top < pending ? Math.min(99, Math.round(share * 100)) : 100}% of what waits. Those are stuck on their oldest message: more workers will not help.`
          : `What waits is spread over ${spreadOver(list, PARTITIONS)}: more workers, or faster ones, would help.`
      return { kind: 'lag', group: worstGroup.value?.name || '', line: line === null ? null : `${pace.value}${line}`.trim() }
    }
    if (i.reason === 'feedDown') {
      const names = (i.readers || []).map((x) => x.name)
      const one = names.length === 1
      return { kind: 'feedDown', streams: names, line: `${one ? 'A feed stream reads' : `${names.length} feed streams read`} it without a consumer group, and nothing runs ${one ? 'it' : 'them'} now. Start ${one ? 'it' : 'them'} again: its page says why it stopped.` }
    }
    return {
      kind: 'noReader',
      line: i.unread
        ? 'Its readers and filtered groups leave some partitions out, and no group of its own reads them. Add a reader for them, or say in its alert lines that nobody reads it.'
        : i.deadOnly
          ? 'It has been read without a group before, but nothing was ever consumed. Start its workers, or say in its alert lines that nobody reads it.'
          : 'Start its workers, or say in its alert lines that nobody reads it.',
    }
  })

  // ---- its part in a route (PLAN_ROUTING.md §10): what it reads, who reads it ----
  // Its own read when there is one (the ages and the catch-up), else the list's.
  const route = computed(() => routeOf(detail.value?.route && row.value?.route ? detail.value : row.value))
  const routeLines = computed(() => {
    const r = route.value
    if (!r) return []
    return [
      readsLine(r, { options: row.value?.options }),
      readByLine(r, { queue: name.value, queues: qs.queues.value || [], groups: gs.groups.value || [], unread: row.value?.messages?.unread }),
    ].filter(Boolean)
  })
  // The holders that hold back its retention, each with the age of its oldest unconsumed message.
  const holds = computed(() => holdLines(route.value, { queue: name.value, options: row.value?.options, now: nowMs.value }))

  return {
    row, groups, groupsKnown, readersUnknown, hour, minutes, judged, issue, verdict, why, feedOnly,
    charts, chartsLoading, chartsError, pendingNow,
    parts, partsError, sig, timers, timersOff, timersError,
    readTimers: () => readTimers(name.value, currentEpoch()),
    retryTimers: () => { timersOff.value = null; return readTimers(name.value, currentEpoch()) },
    route, routeLines, holds, missing, refresh, linesFor,
    error: computed(() => (qs.error.value && !qs.queues.value?.length ? describeApiError(qs.error.value) : row.value ? '' : unread.value)),
    groupsError: computed(() => (gs.error.value && !groupsKnown.value ? describeApiError(gs.error.value) : '')),
  }
}
