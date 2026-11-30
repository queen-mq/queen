// The Queues list: every queue, the search, the switch and the namespace that
// narrow it (in the address: ?find= ?show= ?ns=), and the order, which is
// taken once and kept. No read per row: it all comes from the shared stores,
// every 30 s (the app's ticker):
//   GET /api/v1/resources/queues                  queuesStore
//   GET /api/v1/consumer-groups                   groupsStore (25 s here: this page shows the verdicts)
//   GET /api/v1/analytics/workload?groupBy=queue  queueOpsStore: the hour by queue, by minute
//   GET /api/v1/ephemeral/queues                  ephemeralStore (the tab's count)
//   the alert lines                               settingsStore
import { computed, onBeforeUnmount, ref, shallowRef, watch } from 'vue'
import { describeApiError } from '@/api/errors'
import { useAutoRefresh } from '@/composables/useRefresh'
import { useRouteState } from '@/composables/useRouteState'
import { onClusterChange } from '@/stores/identity'
import { useQueuesStore } from '@/stores/queuesStore'
import { useGroupsStore } from '@/stores/groupsStore'
import { useQueueOpsStore } from '@/stores/queueOpsStore'
import { useSettingsStore } from '@/stores/settingsStore'
import { useEphemeralStore } from '@/stores/ephemeralStore'
import {
  SHOWS, inOrder, inShow, listed, namespaceTotals, nextSort, queueRows, queuesVerdict, snapshotOrder, storedBy, usualOrder,
} from './queues/queuesView'

// Kept while you look at a queue and come back: the order, and the queue you
// opened. After five minutes away the order is taken again, or what needs you
// now could be at the bottom.
const AWAY_MS = 5 * 60_000
const sort = ref(null)             // { key, dir } | null: the usual order
const rank = shallowRef(null)      // name -> place
const rankAt = ref(0)
const visited = ref('')
let leftAt = 0
onClusterChange(() => { sort.value = null; rank.value = null; rankAt.value = 0; visited.value = '' })

export function useQueuesPage() {
  const qs = useQueuesStore()
  const gs = useGroupsStore()
  const os = useQueueOpsStore()
  const ss = useSettingsStore()
  const es = useEphemeralStore()
  const linesFor = (q) => ss.linesFor(q)

  const find = ref('')
  const show = ref('all')
  // null: every namespace. The address cannot hold "no namespace" as an
  // empty value, so that one is "-".
  const space = ref('')
  useRouteState({ find, show, ns: space })
  watch(show, (v) => { if (!SHOWS.includes(v)) show.value = 'all' }, { immediate: true })
  const ns = computed(() => (space.value === '' ? null : space.value === '-' ? '' : space.value))
  function pickNs(v) { space.value = ns.value === v ? '' : v === '' ? '-' : v }
  const narrowed = computed(() => !!find.value.trim() || show.value !== 'all' || ns.value !== null)
  function showAll() { find.value = ''; show.value = 'all'; space.value = '' }

  function refresh() {
    return Promise.allSettled([
      qs.fetchQueues({ ttlMs: 25_000 }),
      gs.fetchGroups({ ttlMs: 25_000 }),
      os.fetchOps(),
      ss.fetchSettings(),
      es.fetchQueues(),
    ])
  }
  useAutoRefresh(refresh)
  refresh()

  const loaded = computed(() => qs.lastFetched.value > 0 || qs.queues.value.length > 0)
  // What needs you is known once the groups are read and the hour was asked for.
  const judged = computed(() => loaded.value && gs.groups.value != null && os.lastFetched.value > 0)
  const rows = computed(() => queueRows({
    queues: qs.queues.value, groups: gs.groups.value, ops: os.ops.value, series: os.series.value, linesFor,
  }))

  // ---- the order ----
  function takeOrder() {
    rank.value = sort.value ? snapshotOrder(rows.value, sort.value) : usualOrder(rows.value)
    rankAt.value = Date.now()
  }
  if (rank.value && Date.now() - leftAt > AWAY_MS) rank.value = null
  watch(judged, (ok) => { if (ok && !rank.value) takeOrder() }, { immediate: true })
  watch(rows, () => { if (judged.value && !rank.value) takeOrder() })
  onBeforeUnmount(() => { leftAt = Date.now() })
  function sortBy(key) { sort.value = nextSort(sort.value, key); takeOrder() }
  function sortTo(key) { sort.value = key === 'usual' ? null : nextSort(null, key); takeOrder() }
  /** A queue that needs you is no longer among the first: the order has aged. */
  const aged = computed(() => {
    if (sort.value || !rank.value || !judged.value) return false
    const needs = rows.value.filter((r) => r.sev)
    return needs.some((r) => (rank.value.get(r.name) ?? Infinity) >= needs.length + 3)
  })
  const ordered = computed(() => inOrder(rows.value, rank.value))
  const list = computed(() => listed(ordered.value, { find: find.value, show: show.value, ns: ns.value }))
  const totals = computed(() => (narrowed.value && list.value.length > 1 ? namespaceTotals(list.value) : null))

  // ---- beside the list ----
  const spaces = computed(() => storedBy(rows.value))
  const keepers = computed(() => rows.value.filter((r) => r.keeps).sort((a, b) => (b.stored || 0) - (a.stored || 0) || a.name.localeCompare(b.name)))
  const counts = computed(() => ({
    needs: judged.value ? rows.value.filter((r) => inShow(r, 'needs')).length : null,
    waiting: loaded.value ? rows.value.filter((r) => inShow(r, 'waiting')).length : null,
  }))
  const verdict = computed(() => queuesVerdict({
    rows: rows.value, loaded: loaded.value, groupsKnown: judged.value, ops: os.ops.value, lines: ss.lines.value,
  }))

  // ---- what could not be read ----
  const listError = computed(() => (qs.error.value && !loaded.value ? describeApiError(qs.error.value) : null))
  const stale = computed(() => (qs.isStale.value ? { error: describeApiError(qs.error.value), at: qs.lastFetched.value } : null))
  const groupsError = computed(() => (gs.groups.value == null && gs.error.value ? describeApiError(gs.error.value) : null))
  const noTraffic = computed(() => (os.ops.value == null && os.error.value ? describeApiError(os.error.value) : null))

  // What the New queue form suggests: what the cluster already uses.
  const labels = (key) => computed(() => {
    const m = new Map()
    for (const q of qs.queues.value || []) {
      const v = typeof q[key] === 'string' ? q[key] : ''
      if (v) m.set(v, (m.get(v) || 0) + 1)
    }
    return [...m.entries()].map(([value, count]) => ({ value, count })).sort((a, b) => a.value.localeCompare(b.value))
  })

  /** After a queue is made: show it, lit. */
  function reveal(name) {
    showAll()
    visited.value = name
    qs.invalidate()
    return qs.fetchQueues({ force: true })
  }

  return {
    find, show, ns, pickNs, narrowed, showAll,
    rows, list, totals, spaces, keepers, counts, verdict, judged, loaded,
    sort, sortBy, sortTo, takeOrder, rankAt, aged, visited, reveal,
    listError, stale, groupsError, noTraffic,
    namespaces: labels('namespace'), tasks: labels('task'), refresh,
  }
}
