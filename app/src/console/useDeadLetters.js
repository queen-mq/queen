// The Dead letters tab: why the cluster's dead letters failed, cause by cause
// across its queues (or one queue's, with ?queue=), the last hour of them by
// minute, how many each queue has, and the newest ones.
//
// Reads, on the app's 30 s ticker:
//   store: GET /api/v1/resources/queues            which queues hold dead letters
//   GET /api/v1/analytics/dlq-signatures?queue=    each of them, at most once a minute
//   GET /api/v1/dlq?queue=&limit=                  a queue with several causes, to tell
//                                                  them apart, one that had any in the last
//                                                  hour (both at most once a minute), and
//                                                  the open cause's newest
//   GET /api/v1/dlq?limit=                         the newest of every queue
// Replay, discard and download read the rows they act on again, just before.
import { computed, onScopeDispose, ref, shallowRef, watch } from 'vue'
import { dlq as dlqApi, system } from '@/api'
import { describeApiError } from '@/api/errors'
import { dlqRowKey } from '@/composables/useDlqReplay'
import { readSinceRefresh, useAutoRefresh } from '@/composables/useRefresh'
import { currentEpoch, onClusterChange } from '@/stores/identity'
import { useQueuesStore } from '@/stores/queuesStore'
import { inNs } from './namespaces'
import { buildCauses, mergeSeen, rankNew, rowsOf, SAMPLE } from './deadletters/dlCauses'
import { groupCauses, lastHour } from './deadletters/dlGroups'
import { mergeRefresh } from './queues/messagesView'
import { nowMs } from './useWindow'

const SIG_MS = 60_000     // causes, and the rows that tell them apart: at most once a minute
const ROWS_MS = 30_000    // the open cause's newest
const HOUR_MS = 3_600_000
export const SAMPLES = 8  // shown for a cause
const NEWEST = 20         // listed at first, and each time more are asked for

/** Run `fn` over `items`, `n` at a time. */
async function each(items, fn, n = 4) {
  const queue = [...items]
  const run = async () => { while (queue.length) await fn(queue.shift()) }
  await Promise.all(Array.from({ length: Math.min(n, queue.length) }, run))
}

/**
 * @param focus  a ref: the queue it is about, '' for every queue
 * @param opened a ref: the key of the open cause (dlGroups groupKey), or null
 */
// `ns` (optional, a ref): the namespace the page is narrowed to (null every
// one, '' the queues with none, a name), when no queue is in focus.
export function useDeadLetters(focus, opened, ns = null) {
  const qs = useQueuesStore()

  const sigs = shallowRef(new Map())   // queue → { data, error, at }
  const read = shallowRef(new Map())   // queue → { messages, total, limit, at, error }
  const seen = shallowRef(new Map())   // key → a queue's cause, every one seen this visit
  const ranks = shallowRef(new Map())  // a row's key → its place, given once
  const ready = ref(false)
  const failed = ref('')
  const inflight = new Map()
  let epochAt = currentEpoch()

  function reset() {
    sigs.value = new Map(); read.value = new Map(); seen.value = new Map(); ranks.value = new Map()
    ready.value = false; failed.value = ''
    newest.value = []; newestTotal.value = null; newestRead.value = false; newestError.value = ''; newer.value = 0
    inflight.clear()
    epochAt = currentEpoch()
  }
  onScopeDispose(onClusterChange(() => reset()))

  const put = (store, k, v) => { const m = new Map(store.value); m.set(k, v); store.value = m }

  // ---- which queues ----
  const listing = computed(() => (qs.queues.value || []).map((q) => ({
    name: q.name,
    ns: typeof q.namespace === 'string' ? q.namespace : '',
    dead: Number(q.messages?.deadLetter) || 0,
    pending: Number(q.messages?.pending) || 0,
  })))
  const deadQueues = computed(() => listing.value.filter((q) => q.dead > 0).sort((a, b) => a.name.localeCompare(b.name)))
  const scoped = () => (ns ? ns.value ?? null : null)
  const nsOfQueue = computed(() => new Map(listing.value.map((q) => [q.name, q.ns])))
  const inScope = (name) => focus.value || inNs(nsOfQueue.value.get(name), scoped())
  const shownQueues = computed(() => (focus.value ? deadQueues.value.filter((q) => q.name === focus.value) : deadQueues.value.filter((q) => inScope(q.name))))
  const queueRow = (name) => listing.value.find((q) => q.name === name) || null
  const total = computed(() => shownQueues.value.reduce((a, q) => a + q.dead, 0))

  // ---- the causes: every one seen, in the place it was first given ----
  const causes = computed(() => {
    const r = ranks.value
    return groupCauses([...seen.value.values()].filter((c) => (!focus.value || c.queue === focus.value) && inScope(c.queue)))
      .sort((a, b) => (r.get(a.key) ?? 1e9) - (r.get(b.key) ?? 1e9))
  })
  const picked = computed(() => causes.value.find((c) => c.key === opened.value) || null)
  // The queue whose newest rows the open cause shows: the one it last failed in.
  const pickedIn = computed(() => {
    const here = (picked.value?.members || []).filter((c) => !c.gone && !c.dropped && !c.unknown)
    return [...here].sort((a, b) => (b.newest ?? -1) - (a.newest ?? -1))[0] || null
  })

  // How many kinds of error a queue has: told apart by its rows, not its causes.
  function kindsOf(name) {
    const d = sigs.value.get(name)?.data
    if (!d) return 0
    const sum = (d.signatures || []).reduce((a, s) => a + (Number(s.n) || 0), 0)
    return (d.signatures || []).length + ((Number(d.sample) || 0) > sum ? 1 : 0)
  }
  // Had one in the last hour: its newest rows say when.
  const inHour = (name) => Date.now() - (Date.parse(sigs.value.get(name)?.data?.newest) || 0) < HOUR_MS
  function rowsNeeded(name, forSamples) {
    const d = sigs.value.get(name)?.data
    if (kindsOf(name) > 1 || (d && inHour(name))) return Math.min(SAMPLE, Math.max(SAMPLES, Number(d?.sample) || SAMPLES))
    return forSamples ? SAMPLES : 0
  }

  async function readSig(name, force, epoch) {
    const cur = sigs.value.get(name)
    if (!force && cur?.at && readSinceRefresh(cur.at) && Date.now() - cur.at < SIG_MS) return
    try {
      const r = await system.getDlqSignatures({ queue: name }, { quiet: true, probe: true })
      if (epoch === currentEpoch()) put(sigs, name, { data: r.data, error: null, at: Date.now() })
    } catch (e) {
      if (epoch === currentEpoch()) put(sigs, name, { data: cur?.data || null, error: describeApiError(e), at: Date.now() })
    }
  }
  function readRows(name, limit, maxAge, force, epoch) {
    if (!limit) return Promise.resolve()
    const cur = read.value.get(name)
    if (!force && cur && cur.limit >= limit && readSinceRefresh(cur.at) && Date.now() - cur.at < maxAge) return Promise.resolve()
    const key = `${name}|${limit}`
    if (inflight.has(key)) return inflight.get(key)
    const p = (async () => {
      try {
        const r = await dlqApi.list({ queue: name, limit }, { quiet: true })
        if (epoch !== currentEpoch()) return
        put(read, name, { messages: r.data?.messages || [], total: r.data?.total ?? null, limit, at: Date.now(), error: null })
      } catch (e) {
        if (epoch === currentEpoch()) put(read, name, { ...(cur || { messages: [], total: null, limit: 0 }), at: Date.now(), error: describeApiError(e) })
      }
    })().finally(() => inflight.delete(key))
    inflight.set(key, p)
    return p
  }

  function rebuild() {
    const fresh = buildCauses(shownQueues.value, sigs.value, read.value)
    const dead = new Set(deadQueues.value.map((q) => q.name))
    // One queue's read says nothing about the others; every queue's read does.
    const scope = focus.value ? new Set([focus.value]) : null
    seen.value = mergeSeen(seen.value, fresh, sigs.value, dead, scope)
    ranks.value = rankNew(ranks.value, groupCauses([...seen.value.values()]), Date.now())
  }
  const haveAll = () => shownQueues.value.every((q) => sigs.value.has(q.name))

  // One read at a time. A call during one runs again after it (forced if any
  // caller forced), so a new ?queue= or an action is never answered by a read
  // that started before it.
  let running = null
  let again = null   // null | 'soft' | 'force'
  function refresh(force = false) {
    if (epochAt !== currentEpoch()) reset()
    if (running) {
      again = force || again === 'force' ? 'force' : 'soft'
      return running
    }
    const epoch = currentEpoch()
    const p = (async () => {
      const list = readNewest(epoch)
      await qs.fetchQueues(force ? { force: true } : { ttlMs: 25_000 })
      if (epoch !== currentEpoch()) return
      failed.value = qs.error.value && !qs.queues.value?.length ? describeApiError(qs.error.value) : ''
      const queues = shownQueues.value
      await each(queues, (q) => readSig(q.name, force, epoch))
      if (epoch !== currentEpoch()) return
      // A queue with several causes needs its rows to say when each last failed:
      // the order is taken from that, once.
      const rowsOfQueue = (q) => readRows(q.name, rowsNeeded(q.name, false), SIG_MS, force, epoch)
      await each(queues.filter((q) => kindsOf(q.name) > 1), rowsOfQueue)
      if (epoch !== currentEpoch()) return
      rebuild()
      if (haveAll()) ready.value = true
      // Then the rest of the last hour.
      await each(queues.filter((q) => kindsOf(q.name) === 1), rowsOfQueue)
      if (epoch !== currentEpoch()) return
      rebuild()
      const c = pickedIn.value
      if (c) {
        await readRows(c.queue, rowsNeeded(c.queue, true), ROWS_MS, force, epoch)
        if (epoch === currentEpoch()) rebuild()
      }
      await list
    })().finally(() => {
      running = null
      if (again) { const f = again === 'force'; again = null; refresh(f) }
    })
    running = p
    return p
  }

  // ---- the newest, of every queue or of one: held still, what comes is counted ----
  const newest = shallowRef([])         // [{ key, at, raw }]
  const newestTotal = ref(null)
  const newestRead = ref(false)
  const newestError = ref('')
  const newer = ref(0)
  const loadingMore = ref(false)
  let newestSeq = 0
  const asRow = (m) => ({ key: dlqRowKey(m), at: Date.parse(m.failedAt) || null, raw: m })
  // a namespace without a queue in focus: the broker keeps that namespace's letters (2.12)
  const params = (offset = 0) => ({ ...(focus.value ? { queue: focus.value } : scoped() !== null ? { namespace: scoped() } : {}), limit: NEWEST, ...(offset ? { offset } : {}) })
  async function readNewest(epoch = currentEpoch(), hold = true) {
    const my = ++newestSeq
    try {
      const r = await dlqApi.list(params(), { quiet: true })
      if (my !== newestSeq || epoch !== currentEpoch()) return
      const fresh = (r.data?.messages || []).map(asRow)
      const held = hold ? mergeRefresh(newest.value, fresh) : { rows: fresh, newer: 0 }
      newest.value = held.rows
      newer.value = held.newer
      newestTotal.value = r.data?.total ?? null
      newestError.value = ''
    } catch (e) {
      if (my !== newestSeq || epoch !== currentEpoch()) return
      newestError.value = describeApiError(e)
    } finally {
      if (my === newestSeq) newestRead.value = true
    }
  }
  async function moreNewest() {
    if (loadingMore.value) return
    loadingMore.value = true
    const epoch = currentEpoch()
    const q = focus.value
    try {
      const r = await dlqApi.list(params(newest.value.length + newer.value), { quiet: true })
      if (epoch !== currentEpoch() || q !== focus.value) return
      const have = new Set(newest.value.map((x) => x.key))
      newest.value = [...newest.value, ...(r.data?.messages || []).map(asRow).filter((x) => !have.has(x.key))]
      newestTotal.value = r.data?.total ?? newestTotal.value
    } catch (e) {
      newestError.value = describeApiError(e)
    } finally { loadingMore.value = false }
  }

  useAutoRefresh(() => refresh())
  refresh()

  // Another queue, or all of them: ranked afresh, with no blank when its
  // causes were read already.
  watch([focus, () => scoped()], () => {
    ranks.value = new Map()
    newest.value = []
    newer.value = 0
    newestRead.value = false
    if (haveAll()) rebuild()
    else ready.value = false
    refresh()
  })
  // An open cause reads its newest rows now, not on the next tick.
  watch(() => pickedIn.value?.queue, (q) => {
    if (!q || !ready.value) return
    const epoch = currentEpoch()
    readRows(q, rowsNeeded(q, true), ROWS_MS, false, epoch).then(() => { if (epoch === currentEpoch()) rebuild() })
  }, { immediate: true })

  const samples = computed(() => {
    const c = pickedIn.value
    return c ? rowsOf(c, read.value.get(c.queue)?.messages || []).slice(0, SAMPLES) : []
  })
  const samplesRead = computed(() => {
    const r = pickedIn.value ? read.value.get(pickedIn.value.queue) : null
    return r ? { queue: pickedIn.value.queue, limit: r.limit, error: r.error } : null
  })

  // ---- the last hour ----
  const now = computed(() => Math.floor(nowMs.value / 30_000) * 30_000)
  const recent = computed(() => shownQueues.value.map((q) => q.name).filter((n) => now.value - (Date.parse(sigs.value.get(n)?.data?.newest) || 0) < HOUR_MS))
  const hour = computed(() => lastHour(recent.value, read.value, { now: now.value }))
  const hourOf = (group) => {
    const mine = new Set(group.members.map((c) => c.queue))
    return lastHour(recent.value.filter((n) => mine.has(n)), read.value, { members: group.members, now: now.value })
  }
  const byQueue = computed(() => shownQueues.value.map((q) => {
    const s = sigs.value.get(q.name)
    const h = recent.value.includes(q.name) ? lastHour([q.name], read.value, { now: now.value }) : null
    return {
      name: q.name,
      dead: q.dead,
      newest: Date.parse(s?.data?.newest) || null,
      hour: !s?.data ? null : !h ? 0 : h.known ? h.n : null,
      more: !!h?.more,
    }
  }))

  /** A dead letter by its row's id, wherever it was read. */
  function letter(id) {
    const hit = newest.value.find((x) => x.key === id)
    if (hit) return hit.raw
    for (const r of read.value.values()) {
      const m = (r.messages || []).find((x) => dlqRowKey(x) === id)
      if (m) return m
    }
    return null
  }

  /** The rows of one queue's cause among its newest 200, read now: what an action takes. */
  async function freshRows(cause) {
    const r = await dlqApi.list({ queue: cause.queue, limit: SAMPLE }, { quiet: true })
    return rowsOf(cause, r.data?.messages || [])
  }

  return {
    ready, failed, causes, picked, samples, samplesRead,
    deadQueues, shownQueues, queueRow, total, hour, hourOf, byQueue,
    newest, newestTotal, newestRead, newestError, newer, loadingMore, moreNewest,
    showNewer: () => readNewest(currentEpoch(), false),
    letter, freshRows, refresh,
  }
}
