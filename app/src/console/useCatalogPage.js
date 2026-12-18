// The Cluster page's Sub-clusters, Namespaces and Moves tabs: the cluster of
// sub-clusters (PLAN_GROUPS_AND_MOVES_API.md 2.1), from the frame's one read
// of GET /api/v1/cluster (frame/useFrame.js), and what only these tabs read:
//   GET /api/v1/cluster/history   the last hour of each sub-cluster, while one is open
// After a change, the overview is read again at once.
import { computed, onUnmounted, ref, shallowRef } from 'vue'
import { cluster as clusterApi } from '@/api'
import { describeApiError } from '@/api/errors'
import { readSinceRefresh } from '@/composables/useRefresh'
import { currentEpoch, onClusterChange } from '@/stores/identity'
import { routeSupport } from '@/stores/routeSupport'
import { nowMs } from './useWindow'

const getHistory = routeSupport.guard('cluster-history', (params, config) => clusterApi.history(params, { ...config, quiet: true, probe: true }))

export function useCatalogPage(frame) {
  const state = computed(() => frame.catalog.value)
  const c = computed(() => state.value.data)
  const loaded = computed(() => !!c.value)
  // a read that failed (not a 404: that hides the tabs) before any answer came
  const failed = computed(() => (state.value.failed ? describeApiError(state.value.error) : ''))
  // the last read failed, and what is on screen is from before it
  const stale = computed(() => !!c.value && !!state.value.error)
  const canAct = computed(() => frame.canOperate.value)
  const reread = () => frame.refreshCatalog()

  // ---- the last hour of every sub-cluster, read once a minute while one is open ----
  const history = shallowRef(null)
  const historyError = ref('')
  let historyAt = 0
  let historySeq = 0
  async function readHistory(force = false) {
    if (!force && history.value && readSinceRefresh(historyAt) && Date.now() - historyAt < 55_000) return
    const seq = ++historySeq
    const epoch = currentEpoch()
    try {
      const r = await getHistory({})
      if (seq !== historySeq || epoch !== currentEpoch()) return
      history.value = r.data && typeof r.data === 'object' ? r.data : null
      historyAt = Date.now()
      historyError.value = ''
    } catch (e) {
      if (seq !== historySeq || epoch !== currentEpoch()) return
      historyError.value = describeApiError(e)
    }
  }
  const off = onClusterChange(() => { history.value = null; historyError.value = ''; historyAt = 0 })
  onUnmounted(off)

  return { state, c, loaded, failed, stale, canAct, reread, history, historyError, readHistory, now: nowMs }
}
