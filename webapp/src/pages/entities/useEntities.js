// Entities: what the apps trace by name (an order, an account, a chat). The
// names there are, one's timeline across its queues, and where it is now: the
// partitions its events were in, and what waits in each.
//
// Reads, every 30 s (the app's ticker):
//   GET /api/v1/traces/names?limit=1000           at most once a minute
//   GET /api/v1/traces/by-name/:name?limit=200    the open one's newest events
//   GET /api/v1/resources/partitions?queue=       each queue of its partitions
//                                                 (6 of them at most), once a minute
//   stores: the queues, the groups, the last hour, the alert lines
import { computed, ref, shallowRef, watch } from 'vue'
import { queues as queuesApi, traces as tracesApi } from '@/api'
import { describeApiError } from '@/api/errors'
import { readSinceRefresh, useAutoRefresh } from '@/composables/useRefresh'
import { queueRows } from '@/console/queues/queuesView'
import { currentEpoch, onClusterChange } from '@/stores/identity'
import { useGroupsStore } from '@/stores/groupsStore'
import { useQueueOpsStore } from '@/stores/queueOpsStore'
import { useQueuesStore } from '@/stores/queuesStore'
import { useSettingsStore } from '@/stores/settingsStore'
import { eventRows, placesOf } from './events'

const NAMES = 1000
const EVENTS = 200
const PLACES = 6
const MINUTE = 60_000

// The names stay from one entity to the next.
const names = shallowRef(null)      // { rows: [{ name, events, last }], total }
const namesError = ref('')
let namesAt = 0
onClusterChange(() => { names.value = null; namesError.value = ''; namesAt = 0 })

/** @param name a ref: the open entity, '' for none */
export function useEntities(name) {
  const qs = useQueuesStore()
  const gs = useGroupsStore()
  const os = useQueueOpsStore()
  const ss = useSettingsStore()

  async function loadNames(force = false) {
    if (!force && namesAt && Date.now() - namesAt < MINUTE && readSinceRefresh(namesAt)) return
    const at = currentEpoch()
    namesAt = Date.now()
    try {
      const r = await tracesApi.getAvailableNames({ limit: NAMES }, { quiet: true })
      if (at !== currentEpoch()) return
      const rows = (r.data?.trace_names || []).filter((n) => typeof n?.trace_name === 'string').map((n) => ({
        name: n.trace_name, events: Number(n.trace_count ?? n.message_count) || 0, last: Date.parse(n.last_seen) || null,
      }))
      names.value = { rows: rows.sort((a, b) => (b.last || 0) - (a.last || 0) || (a.name < b.name ? -1 : 1)), total: Math.max(Number(r.data?.total) || 0, rows.length) }
      namesError.value = ''
    } catch (e) {
      if (at === currentEpoch()) { namesError.value = describeApiError(e); namesAt = 0 }
    }
  }

  // ---- one entity's events ----
  const data = shallowRef(null)     // { name, events, total }
  const error = ref('')
  async function loadEvents() {
    const n = name.value
    if (!n) return
    const at = currentEpoch()
    try {
      const r = await tracesApi.getByName(n, { limit: EVENTS }, { quiet: true })
      if (n !== name.value || at !== currentEpoch()) return
      const events = eventRows(r.data?.events || r.data?.traces || [], n)
      data.value = { name: n, events, total: Math.max(Number(r.data?.total) || 0, events.length) }
      error.value = ''
    } catch (e) {
      if (n === name.value && at === currentEpoch()) error.value = describeApiError(e)
    }
  }
  const timeline = computed(() => (data.value?.name === name.value ? data.value : null))

  // ---- where it is now ----
  const places = computed(() => placesOf(timeline.value?.events || []))
  const read = shallowRef(new Map())   // queue → { at, partitions: Map(name → row), all, failed? }
  async function loadPlaces() {
    const at = currentEpoch()
    const todo = [...new Set(places.value.slice(0, PLACES).map((p) => p.queue))].filter((q) => {
      const r = read.value.get(q)
      return !r || Date.now() - r.at > MINUTE || !readSinceRefresh(r.at)
    })
    await Promise.all(todo.map(async (queue) => {
      let got
      try {
        const r = await queuesApi.partitions({ queue, limit: 500 }, { quiet: true, probe: true })
        const list = r.data?.partitions || []
        got = { at: Date.now(), all: r.data?.truncated !== true && list.length < 500, partitions: new Map(list.map((p) => [String(p.partition), p])) }
      } catch {
        // Asked again at the next refresh; what was read before stays.
        got = { ...(read.value.get(queue) || { failed: true, all: false, partitions: new Map() }), at: 0 }
      }
      if (at === currentEpoch()) read.value = new Map(read.value).set(queue, got)
    }))
  }
  // Its queues' own states, by the one rule of what needs you.
  const states = computed(() => {
    const mine = new Set(places.value.map((p) => p.queue))
    const rows = queueRows({
      queues: (qs.queues.value || []).filter((q) => mine.has(q.name)), groups: gs.groups.value, ops: os.ops.value, series: os.series.value, linesFor: (q) => ss.linesFor(q),
    })
    return new Map(rows.map((r) => [r.name, r]))
  })
  const now = computed(() => places.value.slice(0, PLACES).map((p) => {
    const r = read.value.get(p.queue)
    const hit = r?.partitions.get(p.partition)
    const known = !!hit || !!r?.all
    const lag = Number(hit?.lagSeconds) || 0
    const line = ss.linesFor(p.queue)?.lagWarnSeconds
    return {
      ...p,
      reading: !r,
      failed: !!r?.failed,
      known,
      waiting: known ? Number(hit?.pending) || 0 : null,
      leased: known ? Number(hit?.processing) || 0 : null,
      lag,
      late: !!line && lag > line,
      state: states.value.get(p.queue)?.state || null,
      gone: qs.lastFetched.value > 0 && !states.value.has(p.queue),
    }
  }))

  async function refresh() {
    loadNames()
    qs.fetchQueues({ ttlMs: 25_000 }).catch(() => {})
    gs.fetchGroups().catch(() => {})
    os.fetchOps().catch(() => {})
    ss.fetchSettings().catch(() => {})
    await loadEvents()
    loadPlaces()
  }
  useAutoRefresh(refresh)
  watch(name, () => { error.value = ''; refresh() }, { immediate: true })

  return {
    names, namesError, loadNames: () => loadNames(true),
    timeline, error, loadEvents, now, more: computed(() => Math.max(0, places.value.length - PLACES)),
    EVENTS, NAMES,
  }
}
