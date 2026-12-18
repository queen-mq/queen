// The Overview's reads and words. One rule of what needs you, the app's own
// (useAttention.queueAttention over the last hour, and the cluster's own
// issues), so no two pages disagree. Each thing that needs you is a row with
// one fact (alertFact.js) and its last hour. Why is on the page it opens, and
// in the row's tooltip.
//
// Reads, every 30 s (the app's ticker, paused while the tab is hidden):
//   the frame's: resources/queues, consumer-groups, analytics/workload
//                by queue, the alert lines, the nodes (frame/useFrame.js)
//   GET /api/v1/resources/overview
//   GET /api/v1/analytics/queue-ops?from&to      (the three charts)
//   GET /api/v1/ephemeral/queues                 (ephemeralStore)
// and at most once a minute for each queue:
//   GET /api/v1/analytics/queue-ops?queue=&from&to (behind: its line)
//   when you point at its row, for the tooltip:
//   GET /api/v1/analytics/dlq-signatures?queue=    (failing acks: their causes)
//   GET /api/v1/resources/partitions?queue=        (behind: where it waits)
import { computed, ref, shallowRef, watch } from 'vue'
import { resources, system, queues as queuesApi, kv } from '@/api'
import { describeApiError } from '@/api/errors'
import { acksFact, cellFact, everyAckFact, failingRun, feedFact, lagFact, readerFact, spreadOver } from './alertFact.js'
import { trafficCharts } from './trafficCharts.js'
import { overviewSections } from './overviewSections.js'
import { partitionsRow } from './overviewRows.js'
import { perSecond, rate, span } from './words.js'
import { useAutoRefresh } from '@/composables/useRefresh'
import { queueAttention, groupAttention } from '@/composables/useAttention'
import { ackFailureSeverity, SEV_BAD, SEV_WARN } from '@/composables/useSeverity'
import { acksText } from '@/composables/queueOps'
import { bytes, plural, wait, whole } from '@/ui/numbers'
import { makeSteady } from '@/ui/steady'
import { currentEpoch, useIdentity } from '@/stores/identity'
import { useQueuesStore } from '@/stores/queuesStore'
import { useGroupsStore } from '@/stores/groupsStore'
import { useJudged } from '@/stores/judged'
import { useQueueOpsStore } from '@/stores/queueOpsStore'
import { useSettingsStore } from '@/stores/settingsStore'
import { useEphemeralStore } from '@/stores/ephemeralStore'
import { nowMs, clock } from './useWindow'
import { sparkValues } from './queues/queuesView'

const QUEUE_MODE = '__QUEUE_MODE__'
const MAX_NEEDS = 5
const PARTITIONS = 50   // the most read for one tooltip

const RANK = { [SEV_BAD]: 2, [SEV_WARN]: 1 }
const clip = (s, n = 120) => (s && s.length > n ? `${s.slice(0, n - 1).trimEnd()}…` : s || '')
const enc = encodeURIComponent
const toMs = (b) => (typeof b === 'number' ? (b < 1e12 ? b * 1000 : b) : Date.parse(b))
const capital = (s) => (s ? s[0].toUpperCase() + s.slice(1) : s)
const queuePage = (name, query) => (query ? { path: `/queues/${enc(name)}`, query } : `/queues/${enc(name)}`)
const deadPage = (name) => ({ path: '/queues', query: { view: 'dlq', ...(name ? { queue: name } : {}) } })

/**
 * @param {import('vue').ComputedRef} win  useWindow().win
 * @param {object} frame                   useFrame()
 * @param {object} [o]
 * @param {import('vue').ComputedRef<string|null>} [o.full]  the chart open on the whole screen: traffic | delay
 */
export function useOverview(win, frame, { full = null } = {}) {
  const qs = useQueuesStore()
  const gs = useGroupsStore()
  const os = useQueueOpsStore()
  const ss = useSettingsStore()
  const es = useEphemeralStore()
  const { epoch } = useIdentity()

  const overview = shallowRef(null)
  const ops = shallowRef(null)           // the window's queue-ops answer
  const opsKey = ref('')
  const opsError = ref(null)
  const failed = ref(null)               // a read that failed, in words
  const loading = ref(true)
  const asked = ref(false)               // the first reads have all answered, or failed
  const kvNamespaces = ref(null)
  const extras = shallowRef(new Map())   // 'wait:q' | 'sig:q' | 'parts:q' -> { at, data }

  const winKey = () => (win.value.custom ? `${win.value.from}-${win.value.to}` : win.value.id)
  async function refresh() {
    const at = currentEpoch()
    loading.value = true
    const w = win.value
    const key = winKey()
    const jobs = [
      qs.fetchQueues({ ttlMs: 25_000 }),
      gs.fetchGroups(),
      os.fetchOps(),
      ss.fetchSettings(),
      es.fetchQueues(),
      resources.getOverview({ quiet: true }).then((r) => { if (at === currentEpoch()) overview.value = r.data }),
      !ops.value || opsKey.value !== key || !w.custom
        ? system.getQueueOps({ from: w.iso.from, to: w.iso.to }, { quiet: true }).then((r) => {
          if (at !== currentEpoch() || key !== winKey()) return
          ops.value = r.data
          opsKey.value = key
          opsError.value = null
        }, (e) => {
          if (at === currentEpoch() && key === winKey()) opsError.value = e
          throw e
        })
        : null,
    ]
    if (kvNamespaces.value === null) {
      jobs.push(kv.namespaces({ quiet: true, probe: true }).then((r) => { kvNamespaces.value = (r.data?.namespaces || []).length }).catch(() => {}))
    }
    const done = await Promise.allSettled(jobs)
    if (at !== currentEpoch()) return
    const bad = done.find((d) => d.status === 'rejected')
    failed.value = bad ? describeApiError(bad.reason) : qs.error.value ? describeApiError(qs.error.value) : gs.error.value ? describeApiError(gs.error.value) : null
    loading.value = false
    asked.value = true
    await readLines(at)
  }
  useAutoRefresh(refresh)
  refresh()
  watch(winKey, () => refresh())
  watch(epoch, () => {
    overview.value = null; ops.value = null; opsKey.value = ''; opsError.value = null; failed.value = null
    kvNamespaces.value = null; extras.value = new Map(); loading.value = true; asked.value = false
    steadyNeeds = makeSteady(); steadyCatching = makeSteady(); steadyBusy = makeSteady()
  })

  // ---- what needs you ----
  const linesFor = (name) => ss.linesFor(name)
  const groupsOf = computed(() => {
    const m = new Map()
    for (const g of gs.groups.value || []) {
      if (!g?.queueName) continue
      if (!m.has(g.queueName)) m.set(g.queueName, [])
      m.get(g.queueName).push(g)
    }
    return m
  })
  const queueRows = computed(() => qs.queues.value || [])
  const queueByName = computed(() => new Map(queueRows.value.map((q) => [q.name, q])))
  const { judged, settled } = useJudged()
  // The first reads are over: what is not here could not be read.
  const over = computed(() => asked.value && settled.value)
  // Read, and there may be none: a new cluster has no queue yet.
  const ready = computed(() => (queueRows.value.length > 0 || qs.lastFetched.value > 0) && judged.value)

  const queueIssues = computed(() => {
    if (!ready.value) return []
    const byDepth = [...queueRows.value].sort((a, b) => (b.messages?.pending || 0) - (a.messages?.pending || 0))
    return queueAttention(byDepth, gs.groups.value, linesFor, os.ops.value)
  })
  const tenantAcks = computed(() => {
    if (queueIssues.value.some((i) => i.reason === 'acks') || !os.ops.value) return null
    let f = 0; let s = 0; let k = 0
    for (const o of os.ops.value.values()) { f += o.ackFailed || 0; s += o.ackSuccess || 0; if (o.ackFailed) k++ }
    const sev = ackFailureSeverity({ failed: f, succeeded: s }, ss.lines.value)
    return sev ? { sev, failed: f, succeeded: s, queues: k } : null
  })
  const cellIssues = computed(() => frame.cell.value.issues || [])
  // the sub-clusters' (useFrame.js catalogNeeds): a sub-cluster without a leader, a node not reporting, a failed move
  const catalogIssues = computed(() => (frame.catalogNeeds?.value || []).map((x) => ({ key: `cluster:${x.key}`, sev: x.sev, words: x.title, why: x.why })))

  // The worst first; among equals, the order they were first seen in.
  let steadyNeeds = makeSteady()
  const allIssues = computed(() => {
    const out = []
    for (const c of cellIssues.value) out.push({ kind: 'cell', sev: c.sev, key: c.key, issue: c })
    for (const c of catalogIssues.value) out.push({ kind: 'cell', sev: c.sev, key: c.key, issue: c })
    for (const q of queueIssues.value) out.push({ kind: 'queue', sev: q.sev, key: `q:${q.name}`, issue: q })
    if (tenantAcks.value) out.push({ kind: 'tenant', sev: tenantAcks.value.sev, key: 'acks', issue: tenantAcks.value })
    const order = { cell: 0, queue: 1, tenant: 2 }
    const ranked = out.sort((a, b) => (RANK[b.sev] || 0) - (RANK[a.sev] || 0) || order[a.kind] - order[b.kind])
    return (ready.value ? steadyNeeds(ranked, (x) => x.key) : ranked)
      .sort((a, b) => (RANK[b.sev] || 0) - (RANK[a.sev] || 0) || order[a.kind] - order[b.kind])
  })

  // What only one queue's row says, read at most once a minute.
  const READS = {
    wait: (queue) => {
      const to = new Date()
      const from = new Date(to.getTime() - 3600_000)
      return system.getQueueOps({ queue, from: from.toISOString(), to: to.toISOString() }, { quiet: true }).then((r) => r.data?.backlog || [])
    },
    sig: (queue) => system.getDlqSignatures({ queue }, { quiet: true, probe: true }).then((r) => r.data),
    parts: (queue) => queuesApi.partitions({ queue, limit: PARTITIONS }, { quiet: true, probe: true }).then((r) => r.data),
  }
  const reading = new Set()
  const extra = (kind, name) => extras.value.get(`${kind}:${name}`)?.data ?? null
  async function readExtras(kind, names, at = currentEpoch()) {
    const due = names.map((name) => [`${kind}:${name}`, name]).filter(([k]) => !reading.has(`${at}:${k}`) && !(Date.now() - extras.value.get(k)?.at < 60_000))
    await Promise.all(due.map(async ([k, name]) => {
      reading.add(`${at}:${k}`)
      const data = await READS[kind](name).catch(() => null)
      reading.delete(`${at}:${k}`)
      if (at === currentEpoch()) extras.value = new Map(extras.value).set(k, { at: Date.now(), data })
    }))
  }
  // 12-03, her design: the nodes are the top of the Overview's card (overviewRows.js
  // overviewTop, from the health score), so its rows are what the queues need.
  // The answer and the dot still count the nodes.
  const listIssues = computed(() => allIssues.value.filter((i) => i.kind !== 'cell'))
  const shownIssues = computed(() => listIssues.value.slice(0, MAX_NEEDS))
  const readLines = (at) => readExtras('wait', shownIssues.value.filter((i) => i.kind === 'queue' && i.issue.reason === 'lag').map((i) => i.issue.name), at)
  // The first rows are known before the page's own reads are back.
  watch(() => shownIssues.value.map((i) => i.key).join(), () => { if (ready.value) readLines(currentEpoch()) })
  // Why, for the tooltip of the row you point at.
  function explain(need) {
    if (need.ask) readExtras(need.ask, [need.queue])
  }

  // The group that stands for a queue: its worst live one by lag, else the
  // first named one, else queue mode.
  function readerOf(name) {
    const all = groupsOf.value.get(name) || []
    const named = all.filter((g) => g.name !== QUEUE_MODE)
    const live = all.filter((g) => groupAttention(g, linesFor) !== 'mute')
    const worst = [...live].sort((a, b) => (b.maxTimeLag || 0) - (a.maxTimeLag || 0))[0]
    if (worst && worst.name !== QUEUE_MODE) return { label: worst.name, mono: true, group: worst }
    if (named.length === 1) return { label: named[0].name, mono: true, group: named[0] }
    if (named.length > 1) return { label: `${named.length} groups`, mono: false, group: null }
    return { label: 'queue mode', mono: false, group: worst || null }
  }

  // One row: its name, one fact, its last hour, and where it opens. `state` is
  // its word in the Queues list; `more` is the rest of what is known, for the
  // tooltip, and `ask` what is read for it when you point at the row.
  // `actions`: its buttons, the first the main one (as in 2.11's console).
  function need(entry) {
    const { key, issue: a } = entry
    if (entry.kind === 'cell') return { key, state: 'Cluster', name: a.words, fact: cellFact(a), more: ['It is under every queue.'], to: '/cluster', actions: [{ label: 'Open Cluster', to: '/cluster' }] }
    if (entry.kind === 'tenant') {
      return { key, state: 'Failing', name: 'Acks across your queues', fact: everyAckFact(a), more: ['No single queue explains it: it opens the dead letters, by cause.'], to: deadPage(), actions: [{ label: 'Open dead letters', to: deadPage() }] }
    }
    const name = a.name
    const q = queueByName.value.get(name) || {}
    const minutes = os.series.value?.get(name) || null
    const base = { key, queue: name, name, to: queuePage(name) }
    const arriving = minutes ? { values: sparkValues(minutes.push), caption: 'in, last hour' } : null

    if (a.reason === 'acks') {
      const run = minutes ? failingRun(minutes.ackFailed, (os.buckets.value || []).map(toMs)) : null
      const since = run ? clock(run.ms) : ''
      const sig = extra('sig', name)
      const top = sig?.signatures?.[0]
      const dead = q.messages?.deadLetter
      const newest = sig?.newest ? Date.parse(sig.newest) : null
      return {
        ...base, state: 'Failing', fact: acksFact(a.ops, run, since), ask: dead ? 'sig' : null,
        more: [
          a.ops ? `${capital(acksText(a.ops))} in the last hour.${run && !run.older ? ` The latest failures began at ${since}.` : ''}` : '',
          dead ? `${plural(dead, 'dead letter')}${!top ? '' : sig.signatures.length === 1 ? `, all one cause: “${clip(top.text)}”` : `, ${sig.signatures.length} causes; most of them: “${clip(top.text, 90)}”`}.` : '',
          newest && nowMs.value - newest < 600_000 ? 'A replay now would fail the same way.' : '',
        ],
        spark: minutes ? { values: sparkValues(minutes.ackFailed), caption: 'failed acks, last hour' } : null,
        actions: [{ label: 'Open its dead letters', to: deadPage(name) }, { label: 'Open the queue', to: queuePage(name) }],
      }
    }
    if (a.reason === 'lag') {
      const reader = readerOf(name)
      const inS = minutes ? perSecond(minutes.push) : null
      const outS = minutes ? perSecond(minutes.pop) : null
      const pending = a.pending || q.messages?.pending || 0
      const parts = extra('parts', name)
      const list = parts?.partitions || []
      const total = q.partitions || parts?.walked || list.length
      let where = ''
      if (list.length && pending > 0 && total >= 5) {
        const top = list.slice(0, 3).reduce((s, p) => s + (p.pending || 0), 0)
        const share = top / Math.max(pending, list.reduce((s, p) => s + (p.pending || 0), 0))
        where = share >= 0.6
          ? `${Math.min(3, list.length)} of ${whole(total)} partitions hold ${share < 1 ? Math.min(99, Math.round(share * 100)) : 100}% of them. Those are stuck: more workers will not help.`
          : `They are spread over ${spreadOver(list, PARTITIONS)}: more workers would help.`
      }
      const takes = `${reader.label} ${reader.mono || reader.label === 'queue mode' ? 'takes' : 'take'}`
      const values = (extra('wait', name) || []).map((r) => (r.pending == null ? null : Number(r.pending)))
      return {
        ...base, state: inS != null && outS != null && outS < inS ? 'Not draining' : 'Behind', fact: lagFact({ pending, lag: a.lag, inS, outS }), ask: total >= 5 ? 'parts' : null,
        more: [
          inS == null || outS == null ? '' : inS || outS ? `${rate(inS)} a second arrive, and ${takes} ${rate(outS)}.` : `Nothing arrives, and ${takes} nothing.`,
          where,
        ],
        coming: !extras.value.has(`wait:${name}`),
        spark: values.length > 1 ? { values: [...values.slice(0, -1), pending], caption: 'waiting, last hour' } : null,
        actions: [{ label: 'Open the queue', to: queuePage(name) }, { label: 'Its partitions', to: queuePage(name, { tab: 'partitions' }) }],
      }
    }
    if (a.reason === 'feedDown') {
      const feeds = (a.readers || []).map((r) => r?.name).filter(Boolean)
      return {
        ...base, state: 'Feed down', fact: feedFact(a.pending, (a.readers || []).length), more: ['It is read without a consumer group. Its page says why its feed stream stopped.'], spark: arriving,
        actions: [{ label: 'Open Streams', to: feeds.length === 1 ? { path: '/streams', query: { name: `feed:${feeds[0]}` } } : '/streams' }, { label: 'Open the queue', to: queuePage(name) }],
      }
    }
    return {
      ...base, state: 'No reader', fact: readerFact(a), spark: arriving,
      more: [a.deadOnly ? 'It has been read without a group before, but nothing was ever consumed.' : 'Start its workers, or say in its alert lines that nobody reads it.'],
      actions: [{ label: 'Open the queue', to: queuePage(name) }, { label: 'Alert lines', to: { path: '/settings', query: { queue: name } } }],
    }
  }
  const needs = computed(() => shownIssues.value.map(need))
  // trial 12-02: each row's explanation shows under it, so what it needs is read
  // when the row shows, not only when you point at it (still at most once a
  // minute for each queue)
  watch(() => needs.value.map((n) => (n.ask ? `${n.ask}:${n.queue}` : '')).join(), () => {
    if (!ready.value) return
    for (const n of needs.value) if (n.ask) readExtras(n.ask, [n.queue])
  })
  const moreNeeds = computed(() => Math.max(0, listIssues.value.length - MAX_NEEDS))

  // ---- each queue's hour: what arrives and leaves a second, and the line ----
  const flow = computed(() => {
    const out = new Map()
    for (const q of queueRows.value) {
      const m = os.series.value?.get(q.name)
      if (!m) continue
      const hour = os.ops.value?.get(q.name)
      out.set(q.name, { inS: perSecond(m.push), outS: perSecond(m.pop), hour: hour?.pushMessages || 0, line: m.push })
    }
    return out
  })

  // Behind, and draining faster than they fill: nothing to do.
  let steadyCatching = makeSteady()
  const catching = computed(() => {
    const flagged = new Set(queueIssues.value.map((i) => i.name))
    const out = []
    for (const q of queueRows.value) {
      const pending = q.messages?.pending || 0
      const f = flow.value.get(q.name)
      if (pending <= 0 || flagged.has(q.name) || !f || f.inS == null || f.outS == null || f.outS <= f.inS) continue
      const eta = pending / (f.outS - f.inS)
      // A few messages on their way through are not a pile.
      if (eta < 10) continue
      out.push({
        key: q.name, queue: q.name, to: queuePage(q.name), pending,
        waiting: `${whole(pending)} waiting`,
        eta: eta < 60 ? 'clears in under a minute' : `clears in about ${span(eta)}`,
      })
    }
    const ranked = out.sort((a, b) => b.pending - a.pending)
    return ready.value && os.series.value ? steadyCatching(ranked, (x) => x.key) : ranked
  })

  // The busiest by the last hour, so the list does not shuffle with each minute.
  let steadyBusy = makeSteady()
  const busy = computed(() => {
    const above = new Set([...needs.value.map((n) => n.queue), ...catching.value.map((c) => c.queue)])
    const ranked = queueRows.value
      .map((q) => ({ key: q.name, queue: q.name, to: queuePage(q.name), pending: q.messages?.pending || 0, ...flow.value.get(q.name) }))
      .sort((a, b) => (b.hour || 0) - (a.hour || 0) || b.pending - a.pending || a.queue.localeCompare(b.queue))
      .map((b) => ({ ...b, line: sparkValues(b.line) }))
    return (ready.value && os.series.value ? steadyBusy(ranked, (x) => x.key) : ranked).filter((b) => !above.has(b.queue))
  })

  // ---- the three charts ----
  const pendingNow = computed(() => (qs.lastFetched.value ? queueRows.value.reduce((s, q) => s + (q.messages?.pending || 0), 0) : null))
  const waitingQueues = computed(() => queueRows.value.filter((q) => (q.messages?.pending || 0) > 0).length)
  const charts = computed(() => trafficCharts(opsKey.value === winKey() ? ops.value : null, win.value, { pendingNow: pendingNow.value }))
  const chartsLoading = computed(() => opsKey.value !== winKey() && !opsError.value)
  const chartsError = computed(() => (opsKey.value !== winKey() && opsError.value ? describeApiError(opsError.value) : ''))
  // Traffic or Delay on the whole screen: a section for each namespace, with
  // its queues, from the same read; the order is kept while the window and
  // the chart stay.
  let fullOrder = null
  const fullCharts = computed(() => {
    const chart = full?.value
    if (!chart) return null
    if (opsKey.value !== winKey()) return chartsError.value ? { error: chartsError.value } : null
    const ns = new Map(queueRows.value.map((q) => [q.name, q.namespace || '']))
    const out = overviewSections(ops.value, win.value, {
      queues: [...ns.keys()], groupOf: (q) => ns.get(q) ?? '', chart, kept: fullOrder, sig: `${opsKey.value}|${chart}`,
    })
    if (out) fullOrder = out.order
    return out
  })

  // ---- what the cluster holds: a label, a value, a note ----
  // A value that is null is still being read. A row that is not for this
  // broker, or this role, is left out once that is known.
  const holds = computed(() => {
    const o = overview.value
    const qrows = queueRows.value
    const groups = gs.groups.value
    const st = frame.cell.value.status
    const got = qs.lastFetched.value > 0
    const behind = (groups || []).filter((g) => ['warn', 'bad'].includes(groupAttention(g, linesFor))).length
    const spaces = new Set(qrows.map((q) => q.namespace).filter((n) => typeof n === 'string' && n)).size
    const stored = qrows.reduce((s, q) => s + (Number(q.retainedBytes) || 0), 0)
    const deadIn = qrows.filter((q) => (q.messages?.deadLetter || 0) > 0).length
    const dead = o?.messages?.deadLetter ?? (got ? qrows.reduce((s, q) => s + (q.messages?.deadLetter || 0), 0) : null)
    const opsNow = opsKey.value === winKey() ? charts.value.rows : null
    const made = opsNow?.reduce((s, r) => s + r.partitionsCreated, 0)
    const gone = opsNow?.reduce((s, r) => s + r.partitionsDeleted, 0)
    const work = st?.work
    const viaProxy = work?.byListener?.proxy
    const unread = over.value ? '–' : null
    const num = (v, f = whole) => (v == null ? unread : f(v))
    // Each block opens with the number a reader looks for first: the partitions,
    // the messages stored, the KV keys.
    const first = [
      partitionsRow({ total: o?.partitions ?? null, made, gone, settled: over.value, windowLong: win.value.long }),
      { label: 'Queues', value: got ? whole(qrows.length) : unread, note: '', to: '/queues' },
    ]
    if (frame.canOperate.value && (!st || work?.connections != null)) {
      first.push({
        label: 'Connections', value: work ? whole(work.connections) : frame.cell.value.error ? '–' : null,
        note: viaProxy ? `${whole(viaProxy)} via the proxy` : work ? `on ${plural(work.nodes, 'node')}` : '', to: '/cluster',
        title: 'Open now, on every node: the apps’, the other nodes’, and the proxy’s',
      })
    }
    first.push({ label: 'Namespaces', value: got ? whole(spaces) : unread, note: '', to: '/workload' })
    return [
      first,
      [
        { label: 'Messages stored', value: num(o?.messages?.total), note: stored ? bytes(stored) : '', to: { path: '/queues', query: { view: 'messages' } } },
        { label: 'Consumer groups', value: num(groups?.length), note: groups ? `${whole(behind)} behind` : '', to: { path: '/queues', query: { view: 'groups' } } },
        { label: 'Dead letters', value: num(dead), note: deadIn ? `in ${plural(deadIn, 'queue')}` : '', to: deadPage(), chevron: !!dead, title: 'Their causes, in Queues' },
      ],
      [
        { label: 'KV keys', value: got ? whole(qs.kvRows.value) : unread, note: qs.kvBytes.value != null ? bytes(qs.kvBytes.value) : '', title: kvNamespaces.value ? `In ${plural(kvNamespaces.value, 'KV namespace')}` : '', to: '/state' },
        ...(['absent', 'gated'].includes(es.support.value) ? [] : [{
          label: 'Ephemeral queues', value: es.available.value ? whole(es.count.value) : es.error.value ? '–' : null,
          note: es.available.value && es.totals.value.depth != null ? `${whole(es.totals.value.depth)} waiting` : '',
          to: { path: '/queues', query: { view: 'ephemeral' } },
        }]),
      ],
    ]
  })

  // ---- the answer ----
  const answer = computed(() => {
    if (!ready.value) return over.value ? false : null
    const n = allIssues.value.length
    if (!n) return { text: 'Nothing needs you' }
    const onlyCell = allIssues.value.every((i) => i.kind === 'cell')
    return { text: n === 1 ? '1 thing needs you' : `${n} things need you`, needs: true, to: onlyCell ? '/cluster' : { path: '/queues', query: { show: 'needs' } } }
  })
  // With the queues but not their groups, nothing says what needs you.
  const error = computed(() => {
    if (ready.value || !over.value) return null
    const groups = gs.groups.value == null && (queueRows.value.length > 0 || qs.lastFetched.value > 0)
    const e = groups ? gs.error.value : qs.error.value
    const text = e ? describeApiError(e) : failed.value
    return text ? { title: `The ${groups ? 'consumer groups' : 'queues'} could not be read`, text } : null
  })

  return {
    loading, settled: over, ready, error, answer, refresh,
    needs, moreNeeds, needTotal: computed(() => listIssues.value.length), explain, catching, busy,
    total: computed(() => queueRows.value.length),
    partitions: computed(() => overview.value?.partitions ?? null),
    charts, chartsLoading, chartsError, pendingNow, waitingQueues, fullCharts,
    holds,
    wait,
  }
}
