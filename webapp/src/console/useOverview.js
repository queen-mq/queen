// The Overview's reads and words. One rule of what needs you, the app's own
// (useAttention.queueAttention over the last hour, and the cluster's own
// issues), so no two pages disagree. Then, for each thing that needs you, the
// few facts that say why: the cause of its dead letters, how its waiting
// messages are spread over its partitions, its last hour.
//
// Reads, every 30 s (the app's ticker, paused while the tab is hidden):
//   the frame's: resources/queues, consumer-groups, analytics/workload
//                by queue, the alert lines, the nodes (frame/useFrame.js)
//   GET /api/v1/resources/overview
//   GET /api/v1/analytics/queue-ops?from&to      (the three charts)
//   GET /api/v1/ephemeral/queues                 (ephemeralStore)
// and at most once a minute for each thing that needs you:
//   GET /api/v1/analytics/dlq-signatures?queue=  (failing acks)
//   GET /api/v1/resources/partitions?queue=      (behind)
//   GET /api/v1/analytics/queue-ops?queue=&from&to (behind: waiting, last hour)
import { computed, ref, shallowRef, watch } from 'vue'
import { resources, system, queues as queuesApi, kv } from '@/api'
import { describeApiError } from '@/api/errors'
import { trafficCharts } from './trafficCharts.js'
import { perSecond, rate, span } from './words.js'
import { useAutoRefresh } from '@/composables/useRefresh'
import { queueAttention, groupAttention } from '@/composables/useAttention'
import { ackFailureSeverity, SEV_BAD, SEV_WARN } from '@/composables/useSeverity'
import { acksText } from '@/composables/queueOps'
import { bytes, plural, short, wait, whole } from '@/ui/numbers'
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
const MAX_CARDS = 3

const RANK = { [SEV_BAD]: 2, [SEV_WARN]: 1 }
const clip = (s, n = 120) => (s && s.length > n ? `${s.slice(0, n - 1).trimEnd()}…` : s || '')
const enc = encodeURIComponent
const toMs = (b) => (typeof b === 'number' ? (b < 1e12 ? b * 1000 : b) : Date.parse(b))
const capital = (s) => (s ? s[0].toUpperCase() + s.slice(1) : s)
const queuePage = (name, query) => (query ? { path: `/queues/${enc(name)}`, query } : `/queues/${enc(name)}`)
const deadPage = (name) => ({ path: '/queues', query: { view: 'dlq', ...(name ? { queue: name } : {}) } })

// The first minute of the run of non-zero minutes that ends now (a gap of
// up to two quiet minutes keeps the run going). null: nothing now.
function runStart(minutes, buckets) {
  const done = (minutes || []).slice(0, -1)
  let i = done.length - 1
  let quiet = 0
  let start = null
  while (i >= 0) {
    if ((done[i] || 0) > 0) { start = i; quiet = 0 } else if (start !== null && ++quiet > 2) break
    else if (start === null && done.length - 1 - i > 2) return null
    i--
  }
  if (start === null) return null
  // The run reaches back to the hour's first measured minute: it is older.
  const first = done.findIndex((v) => v != null)
  return { ms: toMs(buckets[start]), sinceStart: start <= Math.max(0, first) + 1 }
}

export function useOverview(win, frame) {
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
  const extras = shallowRef(new Map())   // 'sig:q' | 'parts:q' | 'wait:q' -> { at, data }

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
    await fetchExtras(at)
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

  // The worst first; among equals, the order they were first seen in.
  let steadyNeeds = makeSteady()
  const allIssues = computed(() => {
    const out = []
    for (const c of cellIssues.value) out.push({ kind: 'cell', sev: c.sev, key: c.key, issue: c })
    for (const q of queueIssues.value) out.push({ kind: 'queue', sev: q.sev, key: `q:${q.name}`, issue: q })
    if (tenantAcks.value) out.push({ kind: 'tenant', sev: tenantAcks.value.sev, key: 'acks', issue: tenantAcks.value })
    const order = { cell: 0, queue: 1, tenant: 2 }
    const ranked = out.sort((a, b) => (RANK[b.sev] || 0) - (RANK[a.sev] || 0) || order[a.kind] - order[b.kind])
    return (ready.value ? steadyNeeds(ranked, (x) => x.key) : ranked)
      .sort((a, b) => (RANK[b.sev] || 0) - (RANK[a.sev] || 0) || order[a.kind] - order[b.kind])
  })

  const extra = (kind, name) => extras.value.get(`${kind}:${name}`)?.data ?? null
  // Still to be read: its words have a bar in their place (`reading`, `coming`).
  const waits = (kind, name) => !extras.value.has(`${kind}:${name}`)
  async function fetchExtras(at) {
    const wanted = allIssues.value.slice(0, MAX_CARDS).filter((i) => i.kind === 'queue')
    const now = Date.now()
    const next = new Map(extras.value)
    const jobs = []
    const want = (k, fn) => {
      const e = next.get(k)
      if (e && now - e.at < 60_000) return
      jobs.push(fn().then((data) => { next.set(k, { at: Date.now(), data }) }).catch(() => { next.set(k, { at: Date.now(), data: null }) }))
    }
    for (const { issue } of wanted) {
      const name = issue.name
      if (issue.reason === 'acks') {
        want(`sig:${name}`, () => system.getDlqSignatures({ queue: name }, { quiet: true, probe: true }).then((r) => r.data))
      } else if (issue.reason === 'lag') {
        want(`parts:${name}`, () => queuesApi.partitions({ queue: name, limit: 50 }, { quiet: true, probe: true }).then((r) => r.data))
        const to = new Date(); const from = new Date(to.getTime() - 3600_000)
        want(`wait:${name}`, () => system.getQueueOps({ queue: name, from: from.toISOString(), to: to.toISOString() }, { quiet: true }).then((r) => r.data?.backlog || []))
      }
    }
    if (!jobs.length) return
    await Promise.allSettled(jobs)
    if (at !== currentEpoch()) return
    extras.value = next
  }
  // The first alerts are known before the page's own reads are back.
  watch(() => allIssues.value.slice(0, MAX_CARDS).map((i) => i.key).join(), () => { if (ready.value) fetchExtras(currentEpoch()) })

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

  // One alert: its state, what it is about, what is so, why (`why` is words
  // and links, in order), its last hour, and where it opens.
  function card(entry) {
    const now = nowMs.value
    if (entry.kind === 'cell') {
      const c = entry.issue
      return { key: entry.key, badge: 'Cluster', heading: c.words, sentence: `${c.why}.`, why: [{ t: 'It is under every queue: ' }, { t: 'see its nodes', to: '/cluster' }, { t: '.' }], to: '/cluster' }
    }
    if (entry.kind === 'tenant') {
      const t = entry.issue
      const total = t.failed + t.succeeded
      return {
        key: entry.key, badge: 'Failing', heading: 'acks across your queues',
        sentence: `${whole(t.failed)} of ${whole(total)} acks failed in the last hour${total ? ` (${Math.round((t.failed / total) * 1000) / 10}%)` : ''}, over ${plural(t.queues, 'queue')}.`,
        why: [{ t: 'No single queue explains it: see the ' }, { t: 'dead letters by cause', to: deadPage() }, { t: '.' }],
        to: deadPage(),
      }
    }
    const a = entry.issue
    const name = a.name
    const q = queueByName.value.get(name) || {}
    const reader = readerOf(name)
    const minutes = os.series.value?.get(name) || null
    const base = { key: entry.key, queue: name, group: reader.label, groupMono: reader.mono, to: queuePage(name) }
    const arriving = minutes ? { values: sparkValues(minutes.push), caption: 'in, last hour' } : null

    if (a.reason === 'acks') {
      const sig = extra('sig', name)
      const dead = q.messages?.deadLetter
      const run = minutes ? runStart(minutes.ackFailed, os.buckets.value || []) : null
      const since = run ? (run.sinceStart ? ' all of the last hour' : ` since ${clock(run.ms)}`) : ' in the last hour'
      const why = []
      const reading = !!dead && waits('sig', name)
      if (dead && !reading) {
        why.push({ t: plural(dead, 'dead letter'), to: deadPage(name) })
        const top = sig?.signatures?.[0]
        if (top) why.push({ t: sig.signatures.length === 1 ? `, all one cause: “${clip(top.text)}”.` : `, ${sig.signatures.length} causes; most of them: “${clip(top.text, 90)}”.` })
        else why.push({ t: ' in it.' })
        const newest = sig?.newest ? Date.parse(sig.newest) : null
        if (newest && now - newest < 600_000) why.push({ t: ' A replay now would fail the same way.' })
      }
      return {
        ...base, badge: 'Failing',
        sentence: a.ops ? `${capital(acksText(a.ops))}${since}.` : 'Its acks are failing.',
        why, reading,
        spark: minutes ? { values: sparkValues(minutes.ackFailed), caption: 'failed acks, last hour' } : null,
      }
    }
    if (a.reason === 'lag') {
      const inS = minutes ? perSecond(minutes.push) : null
      const outS = minutes ? perSecond(minutes.pop) : null
      const pending = a.pending || q.messages?.pending || 0
      const growing = inS != null && outS != null && outS < inS
      let sentence = `${plural(pending, 'message')} waiting; the oldest has waited ${span(a.lag)}.`
      if (growing) sentence += ` ${rate(inS)} a second arrive and ${reader.mono ? reader.label : 'its readers'} ${reader.mono ? 'takes' : 'take'} ${rate(outS)}, so the pile grows.`
      else if (inS != null && outS != null) sentence += outS > inS ? ` It drains ${rate(outS - inS)} a second faster than it fills.` : ' It drains no faster than it fills.'
      const why = []
      const parts = extra('parts', name)
      const list = parts?.partitions || []
      const total = q.partitions || parts?.walked || list.length
      const partitions = queuePage(name, { tab: 'partitions' })
      if (list.length && pending > 0 && total >= 5) {
        const top = list.slice(0, 3).reduce((s, p) => s + (p.pending || 0), 0)
        const share = top / Math.max(pending, list.reduce((s, p) => s + (p.pending || 0), 0))
        if (share >= 0.6) why.push({ t: `${Math.min(3, list.length)} of ${whole(total)} partitions`, to: partitions }, { t: ` hold ${share < 1 ? Math.min(99, Math.round(share * 100)) : 100}% of them. Those are stuck: more workers will not help.` })
        else why.push({ t: 'They are spread over ' }, { t: plural(list.length >= 50 ? total : list.length, 'partition'), to: partitions }, { t: ': more workers would help.' })
      }
      const values = (extra('wait', name) || []).map((r) => (r.pending == null ? null : Number(r.pending)))
      return {
        ...base, badge: growing ? 'Not draining' : 'Behind', sentence, why, reading: total >= 5 && waits('parts', name),
        coming: waits('wait', name) ? 'waiting, last hour' : '',
        spark: values.length > 1 ? { values: [...values.slice(0, -1), pending], caption: 'waiting, last hour' } : null,
      }
    }
    if (a.reason === 'feedDown') {
      const names = (a.readers || []).map((r) => r.name)
      const one = names.length === 1
      return {
        ...base, group: '', badge: 'Feed down',
        sentence: `${plural(a.pending, 'message')} held, and ${one ? `its feed stream ${names[0]} has` : `its ${names.length} feed streams have`} no runner.`,
        why: [{ t: 'It reads without a consumer group, so start it again: ' }, { t: one ? 'why it stopped' : 'why they stopped', to: one ? { path: '/streams', query: { name: `feed:${names[0]}` } } : '/streams' }, { t: '.' }],
        spark: arriving,
      }
    }
    // noReader
    return {
      ...base, group: '', badge: 'No reader',
      sentence: `${plural(a.pending, 'message')} waiting, and no consumer group reads ${a.unread ? 'their partitions' : 'it'}.`,
      why: a.deadOnly
        ? [{ t: 'It has been read without a group before, but nothing was ever consumed.' }]
        : [{ t: 'Start its workers, or say in its ' }, { t: 'alert lines', to: { path: '/settings', query: { queue: name } } }, { t: ' that nobody reads it.' }],
      spark: arriving,
    }
  }
  const needs = computed(() => allIssues.value.slice(0, MAX_CARDS).map(card))
  const moreNeeds = computed(() => Math.max(0, allIssues.value.length - MAX_CARDS))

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
      const r = readerOf(q.name)
      out.push({
        key: q.name, queue: q.name, to: queuePage(q.name), group: r.label, groupMono: r.mono, pending,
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
    const first = []
    if (frame.canOperate.value && (!st || work?.connections != null)) {
      first.push({
        label: 'Connections', value: work ? whole(work.connections) : frame.cell.value.error ? '–' : null,
        note: viaProxy ? `${whole(viaProxy)} via the proxy` : work ? `on ${plural(work.nodes, 'node')}` : '', to: '/cluster',
        title: 'Open now, on every node: the apps’, the other nodes’, and the proxy’s',
      })
    }
    first.push(
      { label: 'Namespaces', value: got ? whole(spaces) : unread, note: '', to: '/workload' },
      { label: 'New partitions', value: opsNow ? short(made) : opsError.value ? '–' : null, note: gone ? `${short(gone)} removed` : '', title: `Made and removed, ${win.value.long}`, to: '/queues' },
    )
    return [
      first,
      [
        { label: 'Consumer groups', value: num(groups?.length), note: groups ? `${whole(behind)} behind` : '', to: { path: '/queues', query: { view: 'groups' } } },
        { label: 'Messages stored', value: num(o?.messages?.total), note: stored ? bytes(stored) : '', to: { path: '/queues', query: { view: 'messages' } } },
        { label: 'Dead letters', value: num(dead), note: deadIn ? `in ${plural(deadIn, 'queue')}` : '', to: deadPage(), chevron: !!dead, title: 'Their causes, in Queues' },
      ],
      [
        ...(['absent', 'gated'].includes(es.support.value) ? [] : [{
          label: 'Ephemeral queues', value: es.available.value ? whole(es.count.value) : es.error.value ? '–' : null,
          note: es.available.value && es.totals.value.depth != null ? `${whole(es.totals.value.depth)} waiting` : '',
          to: { path: '/queues', query: { view: 'ephemeral' } },
        }]),
        { label: 'KV keys', value: got ? whole(qs.kvRows.value) : unread, note: qs.kvBytes.value != null ? bytes(qs.kvBytes.value) : '', title: kvNamespaces.value ? `In ${plural(kvNamespaces.value, 'KV namespace')}` : '', to: '/state' },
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
    needs, moreNeeds, catching, busy,
    total: computed(() => queueRows.value.length),
    partitions: computed(() => overview.value?.partitions ?? null),
    charts, chartsLoading, chartsError, pendingNow, waitingQueues,
    holds,
    wait,
  }
}
