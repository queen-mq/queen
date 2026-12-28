// Global error/notification surface — module singleton.
//
// The rule this store exists to enforce: NO failed call is invisible. The
// shared HTTP client reports every API failure here (see api/client.js), so a
// view that swallows an error still cannot make the product look healthy. A
// dead broker paints a banner, not a dashboard of zeros.
//
// Views should not re-announce API failures they catch — those are already on
// screen. Use notifyError for what the HTTP client cannot see: the
// outcome of a local action, a validation refusal, a copy-to-clipboard.
import { ref } from 'vue'

import { ApiError, describeApiError, failureNotices } from '@/api/errors'
import { lacksPart } from '@/composables/usePartial'

const TTL_MS = { success: 4000, info: 5000, warn: 9000, error: 12000 }
// Pollers retry on a fixed cadence; the same failure must not stack up into a
// wall of identical toasts. Repeats inside this window bump a counter instead.
const DEDUPE_MS = 8000
// What fails this close together, for the same reason, is one notice.
const TOGETHER_MS = 400
// A page-load storm can fail a dozen distinct endpoints at once. Show the most
// recent few — enough to make the failure undeniable without burying the app.
const MAX_VISIBLE = 5

const toasts = ref([])
let seq = 0

// Transport health, derived from what actually happens on the wire rather
// than from a health endpoint that is itself unreachable when it matters.
const offline = ref(false)
const offlineSince = ref(null)
// The reads whose last answer lacked a part of the cluster: what was read → what
// it lacked, and when. The next answer of the same read says it again or not.
const lacking = ref(new Map())

function remove(id) {
  const i = toasts.value.findIndex(t => t.id === id)
  if (i !== -1) toasts.value.splice(i, 1)
}

function push({ level = 'info', title, detail = null, key = null, sticky = false }) {
  const dedupeKey = key || `${level}|${title}|${detail || ''}`
  const now = Date.now()
  const existing = toasts.value.find(t => t.key === dedupeKey && now - t.at < DEDUPE_MS)
  if (existing) {
    existing.count += 1
    existing.at = now
    return existing.id
  }
  const id = ++seq
  toasts.value.push({ id, level, title, detail, key: dedupeKey, count: 1, at: now, sticky })
  while (toasts.value.length > MAX_VISIBLE) toasts.value.shift()
  if (!sticky) setTimeout(() => remove(id), TTL_MS[level] || TTL_MS.info)
  return id
}

export function notifyInfo(title, detail = null) {
  return push({ level: 'info', title, detail })
}

export function notifyWarn(title, detail = null) {
  return push({ level: 'warn', title, detail })
}

/**
 * Surface a failure. Accepts an ApiError, any Error, or a plain string.
 * `context` names what the user was doing ("Delete queue", "Load consumers").
 */
export function notifyError(err, context = null) {
  const detail = typeof err === 'string' ? err : describeApiError(err)
  const status = err instanceof ApiError ? err.status : null
  return push({
    level: 'error',
    title: context || 'Request failed',
    detail,
    key: `error|${context || ''}|${status}|${detail}`,
  })
}

export function dismiss(id) { remove(id) }

// ---------------------------------------------------------------------------
// Called by api/client.js only — the guarantee that a failed call
// is never silent, whatever the caller does with the rejection.
// ---------------------------------------------------------------------------
let failures = []
let telling = null
function tellFailures() {
  const list = failures
  failures = []
  telling = null
  for (const notice of failureNotices(list)) push({ level: 'error', ...notice })
}

export function reportApiFailure(err) {
  if (err.isOffline) {
    if (!offline.value) {
      offline.value = true
      offlineSince.value = Date.now()
    }
    // The banner already says it, permanently and in one place.
    return
  }
  failures.push(err)
  telling ??= setTimeout(tellFailures, TOGETHER_MS)
}

export function reportApiSuccess(read, headers) {
  const lacks = lacksPart(headers)
  if (lacks || lacking.value.has(read)) {
    const next = new Map(lacking.value)
    if (lacks) next.set(read, { lacks, at: Date.now() })
    else next.delete(read)
    lacking.value = next
  }
  if (offline.value) {
    offline.value = false
    offlineSince.value = null
    notifyInfo('Connection restored')
  }
}

export function useUiStore() {
  return {
    toasts,
    offline,
    offlineSince,
    lacking,
    notifyWarn,
    notifyError,
    dismiss,
  }
}
