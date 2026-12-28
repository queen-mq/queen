// The Workload page: who does the work, how much, and what is stuck, for the
// tenant, by namespace, task or queue. Its rules are in workload/.
//
// Reads, on the app's 30 s ticker:
//   GET /api/v1/analytics/workload   the window at the scope's level (a pick is
//                                    groupBy=queue with it as a filter), and the
//                                    window compared with, at most every 5 min;
//                                    with a group's detail open, its queues;
//                                    with the charts on the whole screen open,
//                                    every queue (groupBy=queue)
//   stores: resources/queues, consumer-groups and the alert lines
// When someone asks (the deeper layer), never on the ticker:
//   the same read over 7 days by namespace (or task) and 24 hours by queue,
//   GET /api/v1/analytics/retention, partition-liveness and dlq-signatures
// A broker without /analytics/workload answers through the same payload,
// rolled up in this browser from queue-ops, status/queues, the queue list and
// the groups (useWorkload rollupFromQueueOps); the page says so.
import { computed, onUnmounted, ref, shallowRef, watch } from 'vue'
import { analytics, system } from '@/api'
import { describeApiError } from '@/api/errors'
import { readSinceRefresh, useAutoRefresh } from '@/composables/useRefresh'
import { enrichRows, fetchedOf, readsOf, rollupFromQueueOps, tenantTotals, trimOpenBucket } from '@/composables/useWorkload'
import { lackingText, lacksPartOf, missingNodes } from '@/composables/usePartial'
import { currentEpoch, onClusterChange } from '@/stores/identity'
import { isMissingRoute, routeSupport } from '@/stores/routeSupport'
import { useQueuesStore } from '@/stores/queuesStore'
import { useGroupsStore } from '@/stores/groupsStore'
import { useJudged } from '@/stores/judged'
import { useSettingsStore } from '@/stores/settingsStore'
import {
  compareWindow, compareWords, countsModel, findingsOf, groupsModel, mapModel, marksOf, measureOf, measureTotal,
  rankRows, readParams, rowName, scopeOf, stableKeys, tableRows, trimHeadBucket, windowWords,
} from './workload/workloadViews'
import { change, chartsOf, comparable, comparedWords, countGroups, linePoints, moverKeys, rateOver, recordedSpan, sumRows, valuesOf, workAnswer } from './workload/workloadTrend'
import {
  baselineModel, bytesModel, costModel, deadModel, deeperNotes, livenessModel, livenessSum, retentionModel, weekModel,
} from './workload/workloadDeeper'
import { chartSections } from './workload/chartSections'

// The first call is also the probe: nothing negotiates a version, and a
// missing route is a fact about the broker, remembered per cluster.
const getWorkload = routeSupport.guard('workload', (params, config) => system.getWorkload(params, { ...config, probe: true }))
const getSignatures = routeSupport.guard('dlq-signatures', (params, config) => system.getDlqSignatures(params, { ...config, probe: true }))
const getLiveness = routeSupport.guard('partition-liveness', (params, config) => system.getPartitionLiveness(params, { ...config, probe: true }))

const QUIET = { quiet: true }
const DAY = 86_400_000
const listOf = (d) => (Array.isArray(d) ? d : (d?.queues || d?.rows || d?.data || []))

export const FALLBACK_TITLE = 'This broker has no /api/v1/analytics/workload: the page rolled these numbers up from '
  + 'queue-ops, status/queues, resources/queues and the consumer-group list.'

/**
 * @param {object} o
 * @param {import('vue').ComputedRef} o.win      useWindow().win
 * @param {import('vue').ComputedRef} o.scope    scopeOf(by, key)
 * @param {import('vue').ComputedRef} o.measure  what the charts draw
 * @param {import('vue').ComputedRef} o.compare  previous | yesterday | lastWeek | off
 * @param {import('vue').ComputedRef} o.deep     the deeper layer was asked for
 * @param {import('vue').ComputedRef} o.picked   the queue whose consumer groups are open ('': none)
 * @param {import('vue').ComputedRef} o.group    the namespace (or task) whose queues are open (null: none)
 * @param {import('vue').ComputedRef} [o.every] the charts on the whole screen are open
 */
export function useWorkloadPage({ win, scope, measure, compare, deep, picked, group, every = null }) {
  const qs = useQueuesStore()
  const gs = useGroupsStore()
  const ss = useSettingsStore()
  const linesFor = (q) => (typeof ss.linesFor === 'function' ? ss.linesFor(q) : undefined)
  const winKey = () => (win.value.custom ? `${win.value.from}-${win.value.to}` : win.value.id)

  // ---- the window, at the scope ----------------------------------------------------
  const fallback = ref(routeSupport.missing('workload') !== null)
  const payload = shallowRef(null)
  const shownAt = shallowRef({ sig: '', win: '', scope: null, at: 0, from: 0, to: 0 }) // what the payload on screen was read for
  const error = ref(null)
  let seq = 0

  async function rollup(params) {
    const [ops, status] = await Promise.all([
      system.getQueueOps({ from: params.from, to: params.to }, QUIET),
      analytics.getQueues({ limit: 500 }, QUIET).catch(() => ({ data: [] })),
      qs.fetchQueues({ ttlMs: 25_000 }).catch(() => null),
      gs.fetchGroups().catch(() => null),
    ])
    return rollupFromQueueOps({
      ops: ops.data,
      statusQueues: listOf(status.data),
      resourceQueues: qs.queues.value || [],
      consumerGroups: gs.groups.value || [],
      groupBy: params.groupBy,
      namespace: params.namespace,
      task: params.task,
      queue: params.queue,
      capturedAt: new Date(),
    })
  }
  // Until the route has answered once, the reads that start together (the
  // window, the one compared with, the deeper layer) wait for the first: on
  // an older broker that is one 404, not four.
  let decided = fallback.value
  let probe = null
  async function read(params) {
    if (!decided && probe) await probe.catch(() => {})
    if (fallback.value) return rollup(params)
    const ask = getWorkload(params, QUIET)
    if (!decided) probe = ask
    try {
      const data = (await ask).data
      decided = true
      return data
    } catch (e) {
      if (!isMissingRoute(e)) throw e
      // An older broker: switch over and ask once more. dlq-signatures and
      // partition-liveness shipped with /workload, so it lacks them too.
      decided = true
      fallback.value = true
      routeSupport.remember('dlq-signatures', e)
      routeSupport.remember('partition-liveness', e)
      return rollup(params)
    } finally {
      if (probe === ask) probe = null
    }
  }

  async function readNow() {
    const s = scope.value
    const w = win.value
    const key = winKey()
    const my = ++seq
    const epoch = currentEpoch()
    try {
      const data = await read(readParams(s, w.iso))
      if (my !== seq || epoch !== currentEpoch()) return
      payload.value = data
      shownAt.value = { sig: s.sig, win: key, scope: s, at: Date.now(), from: w.from, to: w.to }
      error.value = null
    } catch (e) {
      if (my !== seq || epoch !== currentEpoch()) return
      error.value = e
    }
  }

  // ---- the window compared with ------------------------------------------------------
  // The same read, shifted (useWorkload comparisonRange): its totals are the
  // changes, its series the second line of each chart. A day or a week back is
  // not a cheap read, so it is asked again only when the scope or the window
  // changes, or every 5 minutes.
  const prev = shallowRef(null) // { data, sig, shift, from, to } | { data: null, sig, error }
  let prevSig = ''
  let prevAt = 0
  let prevSeq = 0
  async function readPrev(force = false) {
    const mode = compare.value
    if (mode === 'off') { prevSeq++; prev.value = null; prevSig = ''; return }
    const s = scope.value
    const cw = compareWindow(win.value, mode)
    if (!cw) return
    const sig = `${mode}|${s.sig}|${winKey()}`
    if (!force && sig === prevSig && readSinceRefresh(prevAt) && Date.now() - prevAt < 300_000) return
    prevSig = sig
    prevAt = Date.now()
    const my = ++prevSeq
    const epoch = currentEpoch()
    try {
      const data = await read(readParams(s, cw.iso))
      if (my !== prevSeq || epoch !== currentEpoch()) return
      prev.value = { data, sig, shift: cw.shift, from: cw.from, to: cw.to }
    } catch (e) {
      if (my !== prevSeq || epoch !== currentEpoch()) return
      prev.value = { data: null, sig, error: e }
      prevSig = ''
    }
  }

  // ---- the queues of the group whose detail is open -----------------------------------
  const inside = shallowRef(null) // { sig, data } | { sig, error }
  let insideSeq = 0
  const insideSig = () => (group.value === null ? '' : `${scope.value.listBy}|${group.value}|${winKey()}`)
  async function readInside() {
    const sig = insideSig()
    const my = ++insideSeq
    if (!sig) { inside.value = null; return }
    const epoch = currentEpoch()
    try {
      const data = await read(readParams(scopeOf(scope.value.listBy, group.value), win.value.iso))
      if (my === insideSeq && epoch === currentEpoch()) inside.value = { sig, data }
    } catch (e) {
      if (my === insideSeq && epoch === currentEpoch() && inside.value?.sig !== sig) inside.value = { sig, error: e }
    }
  }

  // ---- every queue's minutes, for the charts on the whole screen ------------------------
  // At a namespace or a task the page's own read has only their sums, so this
  // one is by queue; narrowed to one, or by queue, the page's read is already it.
  const everyRead = shallowRef(null) // { sig, data, from, to } | { sig, error }
  let everySeq = 0
  const everySig = () => `${scope.value.sig}|${winKey()}`
  async function readEvery() {
    if (!every?.value || scope.value.level === 'queue') return
    const sig = everySig()
    const w = win.value
    const my = ++everySeq
    const epoch = currentEpoch()
    try {
      const data = await read({ ...readParams(scope.value, w.iso), groupBy: 'queue' })
      if (my === everySeq && epoch === currentEpoch()) everyRead.value = { sig, data, from: w.from, to: w.to }
    } catch (e) {
      if (my === everySeq && epoch === currentEpoch() && everyRead.value?.sig !== sig) everyRead.value = { sig, error: e }
    }
  }

  function refreshStores() {
    qs.fetchQueues({ ttlMs: 25_000 }).catch(() => {})
    gs.fetchGroups().catch(() => {})
    Promise.resolve(ss.fetchSettings?.()).catch(() => {})
  }
  function refresh() {
    refreshStores()
    readNow()
    readPrev()
    if (group.value !== null) readInside()
    readEvery()
  }
  useAutoRefresh(refresh)
  refresh()
  watch(() => scope.value.sig, () => { readNow(); readPrev(true) })
  watch(winKey, () => { readNow(); readPrev(true); if (deep.value) readRetention() })
  watch(compare, () => readPrev(true))
  watch(insideSig, (sig, old) => { if (sig !== old) readInside() })
  watch(() => (every?.value ? everySig() : ''), (sig) => { if (sig) readEvery() })

  // ---- what the rows are -----------------------------------------------------------------
  const hasGroups = computed(() => Array.isArray(gs.groups.value) && !gs.error.value)
  const groupsError = computed(() => (gs.error.value ? describeApiError(gs.error.value) : ''))
  const groupsByQueue = computed(() => {
    const m = new Map()
    for (const g of gs.groups.value || []) {
      if (!g?.queueName) continue
      if (!m.has(g.queueName)) m.set(g.queueName, [])
      m.get(g.queueName).push(g)
    }
    return m
  })
  const queueMeta = computed(() => {
    const m = new Map()
    for (const [name, q] of qs.queueMeta.value) m.set(name, { namespace: q.namespace, task: q.task, kafkaTopic: q.kafkaTopic === true, feedRead: Array.isArray(q.feedReaders) && q.feedReaders.some((r) => !['gone', 'failed', 'quiet', 'never'].includes(r.status)), readersUnknown: q.readersUnknown === true })
    return m
  })

  const shownScope = computed(() => shownAt.value.scope || scope.value)
  const listBy = computed(() => shownScope.value.listBy)
  // A pick or a window the rows on screen were not read for: they stay, dimmed,
  // until the answer lands, and say nothing about the new one meanwhile.
  const stale = computed(() => !!payload.value && (shownAt.value.sig !== scope.value.sig || shownAt.value.win !== winKey()))
  // Both cut buckets dropped: the open one on the right, and the one the
  // window began inside of on the left.
  const shown = computed(() => trimHeadBucket(trimOpenBucket(payload.value)))
  const tenant = computed(() => tenantTotals(shown.value))
  const buckets = computed(() => shown.value?.buckets || [])
  const bucketMinutes = computed(() => shown.value?.bucketMinutes || 1)
  const counted = (list) => (hasGroups.value ? countGroups(list) : list)
  const rows = computed(() => counted(enrichRows(shown.value, groupsByQueue.value, queueMeta.value, shownScope.value.level, linesFor)))

  let rowOrder = null
  const order = computed(() => {
    rowOrder = stableKeys(rowOrder, rows.value, `${shownAt.value.sig}|${shownAt.value.win}`)
    return rowOrder.keys
  })

  // How much of each window was recorded. One that was recorded only in part
  // is not compared with: its totals would be too small.
  const prevRead = computed(() => (prev.value && prev.value.sig === `${compare.value}|${shownAt.value.sig}|${shownAt.value.win}` ? prev.value : null))
  const prevAll = computed(() => {
    const p = prevRead.value
    if (!p?.data) return null
    const trimmed = trimHeadBucket(trimOpenBucket(p.data))
    return { payload: trimmed, shift: p.shift, recorded: recordedSpan(p.data, p) }
  })
  const prevShown = computed(() => (comparable(prevAll.value?.recorded) ? prevAll.value : null))
  /** The window compared with is known: read, failed, or not asked for. */
  const settled = computed(() => compare.value === 'off' || !!prevRead.value)
  const recorded = computed(() => (payload.value ? recordedSpan(payload.value, shownAt.value) : null))
  const seconds = computed(() => recorded.value?.seconds || Math.max(1, (shownAt.value.to - shownAt.value.from) / 1000))
  const prevRows = computed(() => (prevShown.value
    ? enrichRows(prevShown.value.payload, groupsByQueue.value, queueMeta.value, shownScope.value.level, linesFor)
    : []))
  const prevByKey = computed(() => new Map(prevRows.value.map((r) => [r.key, r])))
  const prevTenant = computed(() => (prevShown.value ? tenantTotals(prevShown.value.payload) : null))
  const prevError = computed(() => (prevRead.value?.error ? describeApiError(prevRead.value.error) : ''))

  // ---- words ------------------------------------------------------------------------------
  const words = computed(() => windowWords(win.value))
  const compareLabel = computed(() => compareWords(compare.value, win.value))
  const against = computed(() => comparedWords(compare.value, win.value))
  const fetchSeen = computed(() => fetchedOf(tenant.value?.window) > 0 || fetchedOf(prevTenant.value?.window) > 0)
  const measureNow = computed(() => (measure.value === 'fetch' && !fetchSeen.value ? 'pop' : measure.value))

  // ---- the charts on the whole screen ----------------------------------------------------
  // A section for each namespace (or task), from the read by queue; the order
  // is kept while the scope, the window and the measure stay.
  let everyOrder = null
  const everyCharts = computed(() => {
    if (!every?.value) return null
    let d
    if (scope.value.level === 'queue') {
      if (!payload.value || stale.value) return error.value ? { error: error.value } : null
      d = { payload: shown.value, recorded: recorded.value, sig: `${shownAt.value.sig}|${shownAt.value.win}` }
    } else {
      const r = everyRead.value
      if (!r || r.sig !== everySig()) return null
      if (r.error) return { error: r.error }
      d = { payload: trimHeadBucket(trimOpenBucket(r.data)), recorded: recordedSpan(r.data, r), sig: r.sig }
    }
    const m = measureNow.value
    const by = scope.value.listBy
    const one = scope.value.key
    const meta = queueMeta.value
    const out = chartSections(d.payload?.rows || [], {
      // Narrowed to one, every queue is in it; else the queue list says where each is.
      groupOf: one !== null ? () => one : (q) => (by === 'task' ? meta.get(q)?.task : meta.get(q)?.namespace) || '',
      measure: m,
      buckets: d.payload?.buckets || [],
      bucketMinutes: d.payload?.bucketMinutes || 1,
      from: d.recorded?.whole ?? -Infinity,
      seconds: d.recorded?.seconds || 60,
      kept: everyOrder,
      sig: `${d.sig}|${m}`,
    })
    everyOrder = out.order
    return out
  })

  // ---- what needs you -----------------------------------------------------------------------
  const { settled: known } = useJudged()
  const found = computed(() => (known.value ? findingsOf(rows.value, order.value, {
    listBy: listBy.value, hasGroups: hasGroups.value, linesFor, inThe: words.value.inThe,
  }) : { needs: [], notes: [] }))
  const marks = computed(() => marksOf(found.value.needs))
  const errorText = computed(() => (error.value ? describeApiError(error.value) : ''))

  // ---- the parts -----------------------------------------------------------------------------
  // What the rows add up to: the tenant, or the group the page is narrowed to.
  const sum = computed(() => (payload.value ? sumRows(rows.value) : null))
  const prevSum = computed(() => (prevShown.value ? sumRows(prevRows.value) : null))
  const counts = computed(() => countsModel(sum.value, prevSum.value?.window || null, { seconds: seconds.value, fetched: fetchSeen.value }))

  /** How one row (null: all of them) changed by a measure: { now, then, change } as rates and words. */
  function trendOf(key, m = measureNow.value) {
    const one = (list, total) => (key === null ? total : list.get(key))
    const row = key === null ? sum.value : rows.value.find((r) => r.key === key)
    const was = prevShown.value ? one(prevByKey.value, prevSum.value) : null
    return {
      now: rateOver(row, m, seconds.value),
      then: was || prevShown.value ? rateOver(was, m, prevShown.value.recorded.seconds) : null,
      change: prevShown.value ? change(measureTotal(row, m), measureTotal(was, m)) : null,
    }
  }
  /** Its lines: this window, and the one compared with moved over it. */
  function linesOf(key, m = measureNow.value) {
    const label = measureOf(m).rate ? 'a second' : 'parked'
    const out = [{ id: 'now', label, points: linePoints(valuesOf(rows.value, key, buckets.value, m), { buckets: buckets.value, bucketMinutes: bucketMinutes.value, measure: m, from: recorded.value?.whole }) }]
    const p = prevShown.value
    if (p) {
      const bs = p.payload?.buckets || []
      out.push({ id: 'then', label: against.value.short, second: true, points: linePoints(valuesOf(prevRows.value, key, bs, m), { buckets: bs, bucketMinutes: p.payload?.bucketMinutes, measure: m, from: p.recorded.whole, shift: p.shift }) })
    }
    return out
  }
  // Which rows have a chart: taken once the window compared with is known, and
  // kept, so no chart changes its place or its name while you look.
  let movers = { sig: '', keys: [] }
  const charts = computed(() => {
    if (!payload.value || !settled.value) return null
    const m = measureNow.value
    const sig = `${shownAt.value.sig}|${shownAt.value.win}|${compare.value}|${m}|${!!prevShown.value}`
    if (movers.sig !== sig || movers.keys.some((k) => !rows.value.some((r) => r.key === k))) {
      movers = { sig, keys: moverKeys(rows.value, prevShown.value ? prevByKey.value : null, { measure: m }) }
    }
    return chartsOf(rows.value, movers.keys, m).map((c) => {
      const r = c.key === null ? null : rows.value.find((x) => x.key === c.key)
      return { ...c, name: r ? rowName(r, listBy.value) : null, ...trendOf(c.key, c.measure), series: linesOf(c.key, c.measure) }
    })
  })
  const answer = computed(() => {
    if (!payload.value || stale.value || !settled.value) return null
    const m = measureNow.value
    const first = rankRows(rows.value)[0]
    return {
      text: workAnswer({
        measure: m, now: measureTotal(sum.value, m), then: prevSum.value ? measureTotal(prevSum.value, m) : null,
        words: against.value, inThe: words.value.inThe,
        top: first && rows.value.length > 1 ? { name: rowName(first, listBy.value).text, share: first.reads / Math.max(1, readsOf(sum.value.window)) } : null,
      }),
    }
  })

  const table = computed(() => tableRows(rows.value, order.value, {
    listBy: listBy.value,
    hasGroups: hasGroups.value,
    linesFor,
    prev: prevShown.value ? prevByKey.value : null,
    prevTenantReads: readsOf(prevTenant.value?.window),
    tenantNow: tenant.value?.now || null,
    marks: marks.value,
  }))

  const map = computed(() => mapModel(rows.value, order.value, {
    buckets: buckets.value, bucketMinutes: bucketMinutes.value, listBy: listBy.value,
  }))

  const lacking = (...answers) => lackingText(missingNodes(...answers), lacksPartOf(...answers))
  const partial = computed(() => lacking(shown.value, prevShown.value?.payload))

  // ---- every namespace and every task, by name ---------------------------------------------------
  const listed = computed(() => qs.lastFetched.value > 0 || (qs.queues.value || []).length > 0)
  const listFailed = computed(() => !listed.value && !!qs.error.value)
  const names = computed(() => {
    const of = (key) => {
      const all = new Set((qs.queues.value || []).map((q) => q?.[key] || ''))
      // The queues without one go last.
      return [...all].sort((a, b) => (a === '') - (b === '') || a.localeCompare(b))
    }
    return { namespace: of('namespace'), task: of('task') }
  })
  // In how many queues something waits, or is a dead letter.
  const queuesWith = computed(() => {
    const s = shownScope.value
    const mine = (qs.queues.value || []).filter((q) => s.key === null || (q[s.listBy] || '') === s.key)
    return listed.value ? {
      waiting: mine.filter((q) => q.messages?.pending > 0).length,
      dead: mine.filter((q) => q.messages?.deadLetter > 0).length,
    } : null
  })

  // ---- the open group's queues, the busiest first ---------------------------------------------------
  const insideQueues = computed(() => {
    const got = inside.value && inside.value.sig === insideSig() ? inside.value : null
    if (!got) return null
    if (got.error) return { error: describeApiError(got.error), rows: [] }
    const m = measureNow.value
    const list = enrichRows(trimHeadBucket(trimOpenBucket(got.data)), groupsByQueue.value, queueMeta.value, 'queue', linesFor)
    return {
      error: '',
      rows: rankRows(list, (r) => measureTotal(r, m)).filter((r) => measureTotal(r, m) > 0)
        .map((r) => ({ key: r.key, rate: rateOver(r, m, seconds.value) })),
    }
  })

  // ---- the consumer groups of the queue picked -------------------------------------------------
  let groupKeys = { queue: '', keys: [] }
  const pickedRow = computed(() => (picked.value ? rows.value.find((r) => r.key === picked.value) || null : null))
  const groups = computed(() => {
    const q = picked.value
    if (!q) return null
    const m = groupsModel(groupsByQueue.value.get(q) || [], linesFor, groupKeys.queue === q ? groupKeys.keys : null)
    groupKeys = { queue: q, keys: m.keys }
    return m
  })

  // ---- the deeper layer, when asked --------------------------------------------------------------
  const slot = () => ({ data: shallowRef(null), error: ref(null), loading: ref(false) })
  const dWeek = slot()
  const dDay = slot()
  const dRet = slot()
  const dLive = slot()
  const sigs = shallowRef(new Map())
  const deepAt = ref(0)
  let deepSeq = 0

  async function load(s, fn) {
    const epoch = currentEpoch()
    const my = deepSeq
    s.loading.value = true
    try {
      const d = await fn()
      if (epoch !== currentEpoch() || my !== deepSeq) return
      s.data.value = d
      s.error.value = null
    } catch (e) {
      if (epoch !== currentEpoch() || my !== deepSeq) return
      s.error.value = e
    } finally {
      if (my === deepSeq) s.loading.value = false
    }
  }
  const isoAt = (ms) => new Date(ms).toISOString()
  function readWeek() {
    const by = scope.value.listBy
    const now = Date.now()
    return load(dWeek, async () => ({ by, payload: await read({ from: isoAt(now - 7 * DAY), to: isoAt(now), groupBy: by }) }))
  }
  function readDay() {
    const now = Date.now()
    return load(dDay, () => read({ from: isoAt(now - DAY), to: isoAt(now), groupBy: 'queue' }))
  }
  // The deeper routes shipped with /workload: until it has answered once,
  // they wait for it, so an older broker is asked about none of them.
  const probed = () => (!decided && probe ? probe.catch(() => {}) : null)
  function readRetention() {
    const w = win.value
    return load(dRet, async () => { await probed(); return (await system.getRetention({ from: w.iso.from, to: w.iso.to, groupBy: 'queue' }, QUIET)).data })
  }
  function readLive() {
    return load(dLive, async () => { await probed(); return (await getLiveness({ limit: 500 }, QUIET)).data })
  }

  const keep = computed(() => {
    const s = scope.value
    if (s.key === null) return () => true
    const meta = queueMeta.value
    return (q) => (meta.get(q)?.[s.listBy] ?? '') === s.key
  })
  const cost = computed(() => costModel(dDay.data.value, groupsByQueue.value, keep.value))
  const dead = computed(() => deadModel(cost.value.eff, sigs.value, keep.value))
  const deadQueues = computed(() => dead.value.map((r) => r.key).join('\n'))

  async function readSigs() {
    const want = dead.value.map((r) => r.key).filter((q) => !sigs.value.has(q))
    if (!want.length) return
    const epoch = currentEpoch()
    const my = deepSeq
    const got = await Promise.allSettled(want.map((queue) => getSignatures({ queue, limit: 150 }, QUIET)))
    if (epoch !== currentEpoch() || my !== deepSeq) return
    const next = new Map(sigs.value)
    got.forEach((r, i) => next.set(want[i], r.status === 'fulfilled' ? { data: r.value.data } : { error: r.reason }))
    sigs.value = next
  }

  function readDeeper() {
    deepSeq++
    sigs.value = new Map()
    deepAt.value = Date.now()
    readWeek()
    readDay().then(readSigs)
    readRetention()
    readLive()
  }
  watch(deep, (on) => { if (on && !deepAt.value) readDeeper() }, { immediate: true })
  watch(() => scope.value.listBy, () => { if (deep.value && deepAt.value) readWeek() })
  watch(deadQueues, () => { if (deep.value && deepAt.value) readSigs() })

  function resetDeeper() {
    deepSeq++
    for (const s of [dWeek, dDay, dRet, dLive]) { s.data.value = null; s.error.value = null; s.loading.value = false }
    sigs.value = new Map()
    deepAt.value = 0
  }

  const weekRead = computed(() => (dWeek.data.value && dWeek.data.value.by === scope.value.listBy ? dWeek.data.value.payload : null))
  const deeper = computed(() => {
    const weekP = weekRead.value
    const s = scope.value
    const baseline = baselineModel(weekP, { listBy: s.listBy })
    const retention = retentionModel(dRet.data.value, keep.value)
    const liveness = livenessModel(dLive.data.value, cost.value.eff, keep.value)
    const recorded = (weekP?.tenant?.series?.pop || []).filter((v) => v !== null && v !== undefined).length
    const sigList = dead.value.map((r) => sigs.value.get(r.key)?.data).filter(Boolean)
    return {
      at: deepAt.value,
      loading: dWeek.loading.value || dDay.loading.value || dRet.loading.value || dLive.loading.value,
      week: weekModel(weekP, s.key),
      weekState: state(dWeek, weekP),
      recorded,
      baseline,
      cost: cost.value,
      costState: state(dDay, dDay.data.value),
      retention,
      retentionState: state(dRet, dRet.data.value),
      liveness,
      livenessState: state(dLive, dLive.data.value),
      dead: dead.value,
      bytes: bytesModel(cost.value.eff, qs.queues.value || [], keep.value),
      notes: deeperNotes({
        eff: cost.value.eff, bucketMinutes: cost.value.bucketMinutes, baseline, sigs: sigList,
        retention: retention.rows, liveness: livenessSum(dLive.data.value, keep.value, cost.value.eff), listBy: s.listBy,
      }),
      partial: lacking(weekP, dDay.data.value),
    }
  })
  /** How a part's read is: null once it is there, else { failed } or { busy }. */
  function state(s, data) {
    if (data) return null
    if (s.error.value) return { failed: isMissingRoute(s.error.value) ? 'This broker does not have it.' : describeApiError(s.error.value) }
    return { busy: true }
  }

  const off = onClusterChange(() => {
    seq++
    prevSeq++
    insideSeq++
    payload.value = null
    shownAt.value = { sig: '', win: '', scope: null, at: 0, from: 0, to: 0 }
    error.value = null
    prev.value = null
    prevSig = ''
    inside.value = null
    rowOrder = null
    movers = { sig: '', keys: [] }
    fallback.value = routeSupport.missing('workload') !== null
    decided = fallback.value
    probe = null
    resetDeeper()
  })
  onUnmounted(off)

  return {
    // reads
    fallback, payload, error, errorText, stale, shownScope, shownAt, readAt: computed(() => shownAt.value.at),
    hasGroups, groupsError, prevError, partial,
    // what was recorded, and what it is compared with
    recorded, seconds, settled, against, prevDrawn: computed(() => !!prevShown.value), prevKnown: computed(() => !!prevAll.value),
    // the parts
    rows, order, found, known, sum, prevSum, counts, charts, table, map, fetchSeen, measureNow, answer, trendOf, linesOf,
    // the charts on the whole screen
    everyCharts, readEvery,
    words, compareLabel, listed, listFailed, names, queuesWith, insideQueues, groups, pickedRow, bucketMinutes,
    // the deeper layer
    deeper, readDeeper,
    linesFor, refresh,
    lines: computed(() => ss.lines?.value || null),
  }
}
