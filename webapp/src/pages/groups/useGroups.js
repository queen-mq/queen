// What the Consumer groups tab and a queue's page read about groups: their
// rows (groupsView.groupRows), and the partitions behind.
//
// Reads, every 30 s (the app's ticker):
//   stores: GET /api/v1/consumer-groups, /resources/queues,
//           /analytics/workload?groupBy=queue, the alert lines
//   GET /api/v1/consumer-groups/lagging?minLagSeconds=0  the partitions
//           behind, at most the 1,000 furthest
import { computed, onScopeDispose, ref, shallowRef, watch } from 'vue'
import { consumers as consumersApi } from '@/api'
import { describeApiError } from '@/api/errors'
import { useAutoRefresh } from '@/composables/useRefresh'
import { addSamples, groupRows } from '@/console/queues/groupsView'
import { currentEpoch, onClusterChange } from '@/stores/identity'
import { useGroupsStore } from '@/stores/groupsStore'
import { useQueueOpsStore } from '@/stores/queueOpsStore'
import { useQueuesStore } from '@/stores/queuesStore'
import { useSettingsStore } from '@/stores/settingsStore'

// Each read of the listing is a sample of every group's waiting count: how a
// group on a shared queue drains is measured from them. Kept for the session.
const samples = new Map()
onClusterChange(() => samples.clear())

export function useGroups() {
  const qs = useQueuesStore()
  const gs = useGroupsStore()
  const os = useQueueOpsStore()
  const ss = useSettingsStore()

  const lagging = shallowRef(null)   // the partitions behind; null: not read
  const lagError = ref('')
  onScopeDispose(onClusterChange(() => { lagging.value = null; lagError.value = '' }))
  async function readLagging() {
    const epoch = currentEpoch()
    try {
      const r = await consumersApi.getLagging(0, { quiet: true })
      if (epoch !== currentEpoch()) return
      lagging.value = Array.isArray(r.data) ? r.data : []
      lagError.value = ''
    } catch (e) {
      if (epoch === currentEpoch()) lagError.value = describeApiError(e)
    }
  }
  function refresh(force = false) {
    const fresh = force === true ? { force: true } : { ttlMs: 25_000 }
    return Promise.allSettled([qs.fetchQueues(fresh), gs.fetchGroups(fresh), os.fetchOps(), ss.fetchSettings(), readLagging()])
  }
  useAutoRefresh(() => refresh())
  refresh()

  const sampled = ref(0)
  watch(() => gs.lastFetched.value, (t) => {
    if (!t || !gs.groups.value) return
    addSamples(samples, gs.groups.value, t)
    sampled.value = t
  }, { immediate: true })

  const rows = computed(() => groupRows({
    groups: gs.groups.value, queues: qs.queues.value, ops: os.ops.value, series: os.series.value,
    samples, linesFor: (q) => ss.linesFor(q), now: sampled.value || Date.now(),
  }))
  const loaded = computed(() => gs.groups.value != null)
  return {
    rows,
    loaded,
    // What needs you is known once the hour's acks were asked for too.
    judged: computed(() => loaded.value && os.lastFetched.value > 0),
    error: computed(() => (gs.error.value && !loaded.value ? describeApiError(gs.error.value) : '')),
    stale: computed(() => (gs.error.value && loaded.value ? { error: describeApiError(gs.error.value), at: gs.lastFetched.value } : null)),
    lagging,
    lagError,
    refresh,
  }
}
