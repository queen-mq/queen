<script setup>
// What the cluster keeps besides its queues, as tabs (?view=): the KV keys of
// a namespace (?ns=), the locks and semaphores held, and the timers of every
// queue. A key, a lock's or a timer's name, and what a key starts with, are
// never in the address: they can say whose they are.
import { computed, ref, watch } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import PageHead from '@/frame/PageHead.vue'
import { useFrame } from '@/frame/useFrame'
import { flagLine, keyRows } from '@/console/state/stateViews'
import { useStatePage } from '@/console/useStatePage'
import { nowMs } from '@/console/useWindow'
import { span } from '@/console/words'
import { useQueuesStore } from '@/stores/queuesStore'
import QIcon from '@/ui/QIcon.vue'
import { bytes, whole } from '@/ui/numbers'
import KeysTab from './KeysTab.vue'
import LocksTab from './LocksTab.vue'
import PutKey from './PutKey.vue'
import TimersTab from './TimersTab.vue'

const route = useRoute()
const router = useRouter()
const frame = useFrame()
const qs = useQueuesStore()
const where = computed(() => frame.cluster.value.name)

// On the way to another page the address is already that page's.
const VIEWS = { keys: KeysTab, locks: LocksTab, timers: TimersTab }
const query = ref(route.query)
watch(() => route.query, (q) => { if (route.path === '/state') query.value = q })
const view = computed(() => (VIEWS[query.value.view] ? query.value.view : 'keys'))
const nsAsked = computed(() => (view.value === 'keys' && typeof query.value.ns === 'string' ? query.value.ns : ''))
const s = useStatePage({ view, nsAsked })
const to = (v, ns = '') => ({ path: '/state', query: v === 'keys' ? (ns ? { ns } : {}) : { view: v } })

const tabs = computed(() => {
  const l = s.lockSum.value
  const t = s.timerSum.value
  const keys = s.kvTotals.value?.keys
  return [
    { id: 'keys', label: 'Keys', n: keys == null ? null : whole(keys), to: to('keys') },
    { id: 'locks', label: 'Locks and semaphores', n: l && !l.unavailable ? whole(l.locks + l.semaphores) : null, to: to('locks') },
    { id: 'timers', label: 'Timers', n: t && !t.unavailable && !t.reading ? `${whole(t.count)}${t.more ? '+' : ''}` : null, to: to('timers') },
  ]
})

// ---- the header ----
// What a value near its limit, or a timer whose delivery fails, means is said
// where it is; the header only says that there is one.
const answer = computed(() => {
  if (view.value === 'timers') {
    if (s.timersOff.value === 'paused') return { text: 'Timers are paused', keep: true }
    const rows = s.timerList.value?.rows
    if (!rows) return s.timersOff.value || s.sweepError.value ? false : null
    const bad = rows.filter((t) => t.lastError).length
    return bad ? { text: bad === 1 ? 'One timer fails to fire' : `${whole(bad)} timers fail to fire`, needs: true, keep: true } : { text: rows.length ? 'They fire on time' : 'None waiting' }
  }
  if (s.kvOff.value) return s.kvOff.value === 'paused' ? { text: 'KV is paused', keep: true } : false
  if (view.value === 'locks') {
    const l = s.lockSum.value
    if (!l) return s.locksError.value ? false : null
    const rows = s.lockList.value?.rows || []
    if (!rows.length) return { text: 'None held' }
    const oldest = Math.min(...rows.map((r) => r.sinceMs ?? Infinity))
    return { text: Number.isFinite(oldest) ? `Held for up to ${span((nowMs.value - oldest) / 1000)}` : 'Held now' }
  }
  if ((s.keysError.value || (s.nsError.value && !s.ns.value)) && !s.keysPage.value) return false
  if (!s.keysPage.value) return s.nsData.value && !s.nsData.value.length ? { text: 'Nothing kept yet' } : null
  const f = flagLine(keyRows(s.keysPage.value))
  return f?.tone ? { text: f.badge, needs: true, title: f.text } : { text: 'Nothing needs you' }
})
const facts = computed(() => {
  const t = s.kvTotals.value
  // Their size comes with the queues, after the namespaces.
  if (!t || (!t.unavailable && t.bytes == null && !qs.lastFetched.value)) return qs.error.value ? [] : [{ value: null, label: 'in keys' }]
  return t.bytes ? [{ value: bytes(t.bytes), label: 'in keys' }] : []
})

// ---- put a key (also ?do=put, from the Actions menu) ----
const canPut = computed(() => s.canWrite.value && !s.kvOff.value)
const putting = ref(false)
watch(() => route.query.do, (what) => {
  if (what !== 'put') return
  if (canPut.value) putting.value = true
  const q = { ...route.query }
  delete q.do
  router.replace({ query: q })
}, { immediate: true })
// The key that was just written opens, in its namespace.
const wrote = ref(null)   // { ns, key }
async function put(what) {
  putting.value = false
  await router.push(to('keys', what.ns))
  wrote.value = what
}
</script>

<template>
  <PageHead icon="state" title="State" :answer="answer" :facts="facts">
    <button v-if="canPut" class="btn second" type="button" aria-haspopup="dialog" aria-label="Put a key" @click="putting = true"><span class="bi always"><QIcon name="plus" sm /></span><span class="bt">Put a key</span></button>
  </PageHead>

  <KeysTab v-if="view === 'keys'" :s="s" :tabs="tabs" :where="where" :wrote="wrote" :to="to" @shown="wrote = null" />
  <component :is="VIEWS[view]" v-else :s="s" :tabs="tabs" :where="where" />

  <PutKey :open="putting" :s="s" :where="where" @close="putting = false" @put="put" />
</template>
