// What runs inside the broker, for the Overview's numbers: timers, streams
// and connectors. Streams and connectors come from their own pages' reads, so
// the numbers, and what needs you, are the pages' own:
//   GET /streams/v1/queries   the queue streams (and feedStore: the feed ones)
//   GET /api/v1/connectors    the connectors (404 without them; admins only)
// every 30 s, and once every 5 minutes, because it walks them all:
//   GET /api/v1/timers?perQueue=1   how many timers are waiting (broker 2.11;
//                                   the queue list's own count is always 0)
// A row that this broker, or this role, does not have is left out.
import { computed, ref, watch } from 'vue'
import { timers as timersApi } from '@/api'
import { useAutoRefresh } from '@/composables/useRefresh'
import { plural, whole } from '@/ui/numbers'
import { currentEpoch, useIdentity } from '@/stores/identity'
import { routeSupport } from '@/stores/routeSupport'
import { insideBroker } from './overviewPanels'
import { useConnectorsPage } from './useConnectorsPage'
import { useStreamsPage } from './useStreamsPage'

// The same key as the State page's one read: an answer there is one here.
const readTimers = routeSupport.guard('timers-all', (config) => timersApi.listAll({ perQueue: 1 }, { ...config, probe: true, quiet: true }))
const TIMERS_EVERY_MS = 300_000

export function useInside() {
  const { epoch, can } = useIdentity()
  const streams = useStreamsPage()
  const allowed = computed(() => can('queueAdmin'))
  const connectors = useConnectorsPage({ allowed })

  const timers = ref(null)      // { count, queues, complete }
  const timersOff = ref(false)
  let readAt = 0
  async function refresh() {
    if (Date.now() - readAt < TIMERS_EVERY_MS) return
    readAt = Date.now()
    const at = currentEpoch()
    try {
      const { data } = await readTimers()
      if (at !== currentEpoch()) return
      const queues = Array.isArray(data?.queues) ? data.queues : []
      timers.value = { count: Number(data?.timers) || queues.reduce((s, q) => s + (Number(q.count) || 0), 0), queues: queues.length, complete: data?.complete !== false }
    } catch {
      if (at === currentEpoch() && !timers.value) timersOff.value = true
    }
  }
  useAutoRefresh(refresh)
  refresh()
  watch(epoch, () => { timers.value = null; timersOff.value = false; readAt = 0 })

  const parts = computed(() => {
    const rows = streams.rows.value || []
    const read = connectors.absent.value || connectors.refused.value || !connectors.readAt.value ? null : connectors.rows.value
    return insideBroker({
      feedRows: rows.filter((r) => r.kind === 'feed'),
      queueStreams: rows.filter((r) => r.kind === 'queue'),
      connectorRows: read,
    })
  })
  const needs = (list) => (list?.length ? { needs: true, note: `${whole(list.length)} need${list.length === 1 ? 's' : ''} you` } : null)

  return computed(() => {
    const out = []
    const t = timers.value
    if (!timersOff.value) {
      out.push({
        label: 'Timers', value: t ? `${whole(t.count)}${t.complete ? '' : '+'}` : null, note: t?.count ? `in ${plural(t.queues, 'queue')}` : '',
        to: { path: '/state', query: { view: 'timers' } },
      })
    }
    const s = parts.value.streams
    if (!streams.off.value || s?.total) {
      const known = !streams.loading.value || s?.total
      out.push({
        label: 'Streams', value: known && s ? whole(s.total) : null, to: '/streams',
        ...(needs(s?.needs) || { note: s?.feed && s?.queue ? `${s.feed} feed, ${s.queue} queue` : s?.feed ? 'feed' : s?.queue ? 'queue' : '' }),
      })
    }
    const c = parts.value.connectors
    if (allowed.value && !connectors.absent.value && !connectors.refused.value) {
      out.push({
        label: 'Connectors', value: c ? whole(c.total) : connectors.error.value ? '–' : null, to: '/connectors',
        ...(needs(c?.needs) || { note: c?.off ? `${c.off} off` : c?.total ? 'all running' : '' }),
      })
    }
    return out
  })
}
