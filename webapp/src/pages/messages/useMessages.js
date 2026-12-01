// The newest messages pushed in the header's window, 20 at a time: every
// queue's, or one queue's, a namespace's or a task's (messagesView.js). The
// list holds still while you read it: a refresh updates each row's state in
// its place and counts what arrived since, until you ask for it.
//
// In the address: ?mstatus= ?mq= ?mns= ?mtask= ?mpart=, and the open message
// ?mpid= ?mtx=. On a queue's own page `queue` is that queue, whatever the
// address says.
import { computed, ref, shallowRef, watch } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { messages as messagesApi } from '@/api'
import { describeApiError } from '@/api/errors'
import { useAutoRefresh } from '@/composables/useRefresh'
import { filtersForPushedMessage } from '@/composables/usePushVerdict'
import {
  PAGE, listCall, listParams, mergeRefresh, messageRows, older, readFilters, readPick, windowWords, withFilters,
} from '@/console/queues/messagesView'
import { useWindow } from '@/console/useWindow'
import { currentEpoch } from '@/stores/identity'
import { useOpen } from '@/ui/useOpen'

export const keyOf = (pid, txn) => `${pid}\u0000${txn}`

export function useMessages(queue = '') {
  const route = useRoute()
  const router = useRouter()
  const { win } = useWindow()

  // ---- the filters ----
  // On the way to another page the address is already that page's.
  const path = route.path
  const query = shallowRef(route.query)
  watch(() => route.query, (q) => { if (route.path === path) query.value = q })
  const filters = computed(() => {
    const f = readFilters(query.value)
    return queue ? { ...f, queue, namespace: '', task: '' } : f
  })
  function setFilters(patch, { keepOpen = false } = {}) {
    const pick = readPick(query.value)
    const next = withFilters(route.query, patch)
    if (keepOpen && pick) Object.assign(next, { mpid: pick.pid, mtx: pick.txn })
    router.replace({ query: next })
  }

  // ---- one page of GET /api/v1/messages ----
  const offset = ref(0)
  const trail = []                    // where the newer pages started
  const rows = shallowRef([])
  const pagination = shallowRef(null)
  const loaded = ref(false)
  const pending = ref(false)          // a page you asked for is on its way
  const error = ref('')
  const stale = ref(null)             // a refresh failed over what is on screen: { error, at }
  const newer = ref(0)
  const readAt = ref(0)
  const params = computed(() => listParams(filters.value, win.value.iso, offset.value))
  const call = computed(() => listCall(params.value))
  // A moving window's from and to step along: only another window reads again.
  const winKey = computed(() => (win.value.custom ? `${win.value.from}-${win.value.to}` : win.value.id))
  let seq = 0
  let epoch = currentEpoch()

  async function load(merge = false) {
    const my = ++seq
    const at = currentEpoch()
    if (!merge) pending.value = true
    try {
      const r = await messagesApi.list(params.value, { quiet: true })
      if (my !== seq || at !== currentEpoch()) return
      const fresh = messageRows(r.data?.messages)
      if (merge) {
        const m = mergeRefresh(rows.value, fresh)
        rows.value = m.rows
        newer.value = m.newer
      } else {
        rows.value = fresh
        newer.value = 0
      }
      pagination.value = r.data?.pagination || null
      error.value = ''
      stale.value = null
      readAt.value = Date.now()
    } catch (e) {
      if (my !== seq || at !== currentEpoch()) return
      if (merge && rows.value.length) stale.value = { error: describeApiError(e), at: readAt.value }
      else { error.value = describeApiError(e); rows.value = [] }
    } finally {
      if (my === seq) { loaded.value = true; pending.value = false }
    }
  }
  function first() { offset.value = 0; trail.length = 0; return load() }

  // ---- newer and older ----
  const olderNext = computed(() => older({ offset: offset.value, count: rows.value.length, pagination: pagination.value }))
  function goOlder() {
    if (!olderNext.value.can) return
    trail.push(offset.value)
    offset.value = olderNext.value.next
    load()
  }
  function goNewer() {
    offset.value = trail.length ? trail.pop() : Math.max(0, offset.value - PAGE)
    load()
  }

  // ---- the open message ----
  const open = useOpen({
    fields: ['mpid', 'mtx'],
    read: (q) => { const p = readPick(q); return p ? keyOf(p.pid, p.txn) : null },
    write: (key) => { const [mpid, mtx] = key.split('\u0000'); return { mpid, mtx } },
  }, () => rows.value.filter((r) => r.addressable).map((r) => keyOf(r.pid, r.txn)))
  const pick = computed(() => {
    if (!open.key.value) return null
    const [pid, txn] = open.key.value.split('\u0000')
    return { pid, txn }
  })
  // On a busy queue it leaves the newest 20 within seconds: what its row said is kept.
  const kept = shallowRef(null)
  watch([open.key, rows], ([key]) => {
    const row = key ? rows.value.find((r) => keyOf(r.pid, r.txn) === key) : null
    if (row) kept.value = { key, raw: row.raw }
    else if (kept.value?.key !== key) kept.value = null
  }, { immediate: true })

  watch([() => JSON.stringify(filters.value), winKey], first)
  load()
  useAutoRefresh(() => {
    // A page you asked for is on its way: this read would merge into the rows it replaces.
    if (epoch === currentEpoch()) return pending.value ? undefined : load(true)
    // Another cluster: nothing on screen is its.
    epoch = currentEpoch()
    rows.value = []
    loaded.value = false
    open.close()
    return first()
  })

  /** A message was pushed: it is the first of the first page, unless a filter hides it. */
  function pushed({ queue: to, partition }) {
    const f = filters.value
    const next = filtersForPushedMessage({ to: '', status: f.status, queue: f.queue, partition: f.partition }, { queue: to, partition }, '')
    const patch = {}
    for (const k of ['status', 'queue', 'partition']) if (next[k] !== f[k]) patch[k] = next[k]
    if (Object.keys(patch).length) setFilters(patch, { keepOpen: true })
    else first()
  }

  return {
    filters, setFilters, rows, loaded, pending, error, stale, newer, offset, call,
    when: computed(() => windowWords(win.value)),
    olderNext, goOlder, goNewer, first, pushed,
    /** The page again, whole, after a change of yours: a refresh only merges into it. */
    again: () => load(),
    open, pick, row: computed(() => kept.value?.raw || null),
  }
}
