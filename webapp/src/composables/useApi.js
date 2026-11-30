import { computed, ref, onUnmounted } from 'vue'

import { currentEpoch, onClusterChange } from '@/stores/identity'

/**
 * One panel's worth of data, with the three states a panel must be able to
 * show: loading, error, and "as of when".
 *
 * `error` holds the ApiError itself (status / code / retryAfter preserved), so
 * a view can distinguish 403 from 404 route_blocked from 429 — render
 * `describeApiError(error)` for the human sentence. The failure is ALSO
 * already on the global surface; what this gives you is the inline state, so
 * an unreachable panel never renders as an empty or zeroed one.
 *
 * `fetchFn` receives `{ signal }` as its last argument — pass it through to
 * the API wrapper (every wrapper accepts a request config) and the request is
 * aborted on unmount and on a cluster switch, so a late response can never
 * overwrite the new tenant's state.
 */
export function useApi(fetchFn, options = {}) {
  const {
    immediate = true,
    onSuccess = null,
    onError = null,
  } = options

  const data = ref(null)
  const loading = ref(false)
  const error = ref(null)
  const lastUpdated = ref(null)

  let controller = null

  const abort = () => {
    if (controller) {
      controller.abort()
      controller = null
    }
  }

  const execute = async (...args) => {
    abort()
    controller = new AbortController()
    const signal = controller.signal
    const epochAtStart = currentEpoch()
    loading.value = true
    error.value = null

    try {
      const response = await fetchFn(...args, { signal })
      // Discard anything that belongs to a cluster we are no longer on.
      if (signal.aborted || epochAtStart !== currentEpoch()) return data.value
      data.value = response.data
      lastUpdated.value = new Date()
      if (onSuccess) onSuccess(response.data)
      return response.data
    } catch (err) {
      if (signal.aborted) return data.value
      error.value = err
      if (onError) onError(err)
      throw err
    } finally {
      if (!signal.aborted) loading.value = false
    }
  }

  /** Fire-and-forget variant: never produces an unhandled rejection. */
  const refresh = () => execute().catch(() => {})

  const stopClusterWatch = onClusterChange(() => {
    abort()
    data.value = null
    lastUpdated.value = null
    error.value = null
  })

  if (immediate) refresh()

  onUnmounted(() => {
    abort()
    stopClusterWatch()
  })

  return {
    data,
    loading,
    error,
    lastUpdated,
    /** True once a load failed and nothing newer succeeded. */
    failed: computed(() => error.value !== null),
    execute,
    refresh,
    abort,
  }
}

/**
 * Convert a value to a finite number, or `null` when missing or non-numeric.
 *
 * Use this when building chart series so a missing bucket value renders as
 * a gap in the line rather than collapsing to a misleading zero.
 *
 *   toNum(0)         === 0
 *   toNum(1.5)       === 1.5
 *   toNum('2.3')     === 2.3
 *   toNum(null)      === null
 *   toNum(undefined) === null
 *   toNum('abc')     === null
 *
 * Note: `Number(null) === 0` and `null || 0 === 0`, which is exactly the
 * trap this helper avoids.
 */
export function toNum(v) {
  if (v === null || v === undefined) return null
  const n = Number(v)
  return Number.isFinite(n) ? n : null
}
