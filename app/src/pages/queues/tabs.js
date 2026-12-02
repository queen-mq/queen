// The tabs of Queues, the same on each of them. The counts come from what is
// already read; two are only known once their tab was open (the workers'
// pools, and whether a cause of dead letters is still arriving), and are
// remembered for the session.
import { computed, reactive } from 'vue'
import { useRoute } from 'vue-router'
import { whole } from '@/ui/numbers'
import { useAutoRefresh } from '@/composables/useRefresh'
import { onClusterChange } from '@/stores/identity'
import { useQueuesStore } from '@/stores/queuesStore'
import { useGroupsStore } from '@/stores/groupsStore'
import { useEphemeralStore } from '@/stores/ephemeralStore'

export const seen = reactive({ workers: null, arriving: null })
onClusterChange(() => { seen.workers = null; seen.arriving = null })

export const VIEWS = ['queues', 'groups', 'workers', 'messages', 'dlq', 'ephemeral']

/** ?view=, and the older ?show=eph. */
export function viewOf(query) {
  if (VIEWS.includes(query.view)) return query.view
  return query.show === 'eph' ? 'ephemeral' : 'queues'
}

export function useQueuesTabs() {
  const route = useRoute()
  const qs = useQueuesStore()
  const gs = useGroupsStore()
  const es = useEphemeralStore()
  const read = () => es.fetchQueues().catch(() => {})
  read()
  useAutoRefresh(read)
  const count = (v) => (v == null ? null : whole(v))

  // A tab starts afresh, in the same time window and the same namespace.
  const to = (view) => {
    const query = view === 'queues' ? {} : { view }
    for (const k of ['range', 'from', 'to', 'ns']) if (typeof route.query[k] === 'string') query[k] = route.query[k]
    return { path: '/queues', query }
  }
  return computed(() => {
    const known = qs.lastFetched.value > 0
    const dead = known ? qs.queues.value.reduce((s, q) => s + (q.messages?.deadLetter || 0), 0) : null
    const out = [
      { id: 'queues', label: 'All', n: known ? count(qs.queues.value.length) : null },   // trial 12-02: beside the page's name "Queues", the word was said twice
      { id: 'groups', label: 'Consumer groups', n: count(gs.groups.value?.length) },
      { id: 'workers', label: 'Workers', n: count(seen.workers) },
      { id: 'messages', label: 'Messages' },
      {
        id: 'dlq', label: 'Dead letters', n: count(dead), ring: !!seen.arriving,
        title: seen.arriving ? `${seen.arriving} ${seen.arriving === 1 ? 'cause is' : 'causes are'} still arriving` : '',
      },
      { id: 'ephemeral', label: 'Ephemeral', n: es.available.value ? count(es.count.value) : null },
    ]
    return out.map((t) => ({ ...t, to: to(t.id) }))
  })
}
