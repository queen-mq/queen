<script setup>
// The newest messages of every queue, or of the ones you pick; a message
// opens beside the list. With none open, that column has the queues most of
// the last hour's messages went to: a press lists only that queue's. Push a
// message is here too (?do=push, from the Actions menu).
import { computed, ref, watch } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import PageHead from '@/frame/PageHead.vue'
import { useFrame } from '@/frame/useFrame'
import { isStacked } from '@/frame/useLayout'
import QBoard from '@/ui/QBoard.vue'
import QIcon from '@/ui/QIcon.vue'
import QMid from '@/ui/QMid.vue'
import QSkelRows from '@/ui/QSkelRows.vue'
import QTabs from '@/ui/QTabs.vue'
import { vFit } from '@/ui/fit'
import { percent, short, whole } from '@/ui/numbers'
import { makeSteady } from '@/ui/steady'
import { useAutoRefresh } from '@/composables/useRefresh'
import { rate } from '@/console/words'
import MessageDetail from '@/pages/messages/MessageDetail.vue'
import MessageList from '@/pages/messages/MessageList.vue'
import { useNamespaceScope } from '@/composables/useNamespaceScope'
import PushMessage from '@/pages/messages/PushMessage.vue'
import { useMessages } from '@/pages/messages/useMessages'
import { useQueueOpsStore } from '@/stores/queueOpsStore'
import { useQueuesStore } from '@/stores/queuesStore'
import { useQueuesTabs } from './tabs'

const route = useRoute()
const router = useRouter()
const frame = useFrame()
const tabs = useQueuesTabs()
const m = useMessages()
// One namespace for the console and this list (useNamespaceScope): a list
// opened without a place of its own takes the console's, and a namespace
// picked here holds on the other pages. The broker filters messages by a
// named namespace only, so "the queues with none" leaves this list whole.
const scope = useNamespaceScope()
{
  const f = m.filters.value
  if (scope.ns.value && !f.queue && !f.namespace && !f.task) m.setFilters({ namespace: scope.ns.value })
}
watch(() => scope.ns.value, (n) => {
  const f = m.filters.value
  if (n && f.namespace !== n) m.setFilters({ namespace: n, queue: '', task: '' })
  else if (n === null && f.namespace) m.setFilters({ namespace: '' })
})
watch(() => m.filters.value.namespace, (n) => {
  if (n && n !== scope.ns.value) scope.pick(n)
  else if (!n && scope.ns.value) scope.pick('')
})
const qs = useQueuesStore()
const os = useQueueOpsStore()
const where = computed(() => frame.cluster.value.name)

// ---- push: to the queue that is picked, a copy of a message, or the form asks ----
const canPush = computed(() => frame.can('produce'))
const pushing = ref(false)
const copy = ref(null)
function push(c = null) { copy.value = c; pushing.value = true }
watch(() => route.query.do, (what) => {
  if (what !== 'push') return
  if (canPush.value) push()
  const query = { ...route.query }
  delete query.do
  router.replace({ query })
}, { immediate: true })

// ---- the last hour by queue ----
const readHour = () => Promise.allSettled([qs.fetchQueues({ ttlMs: 25_000 }), os.fetchOps()])
useAutoRefresh(readHour)
readHour()
const known = computed(() => os.lastFetched.value > 0)
const steady = makeSteady()
const busiest = computed(() => {
  const rows = [...(os.ops.value?.entries() || [])].map(([name, o]) => ({ name, n: Number(o.pushMessages) || 0 })).filter((r) => r.n > 0)
  return steady(rows.sort((a, b) => b.n - a.n || a.name.localeCompare(b.name)), (r) => r.name)
})
const total = computed(() => busiest.value.reduce((s, r) => s + r.n, 0))
const top = computed(() => busiest.value.reduce((max, r) => Math.max(max, r.n), 1))
const all = ref(false)
const out = ref({})
const shown = computed(() => (all.value ? busiest.value : busiest.value.slice(0, isStacked.value ? 6 : 40)))
const left = computed(() => (all.value ? 0 : busiest.value.length - shown.value.length + (out.value.q || 0)))
const only = (name) => m.setFilters({ queue: m.filters.value.queue === name ? '' : name, namespace: '', task: '' })
const facts = computed(() => [
  { value: known.value ? rate(total.value / 3600) : null, label: 'pushed a second' },
])
</script>

<template>
  <PageHead icon="queues" title="Queues" :answer="false" :facts="facts">
    <button v-if="canPush" class="btn second" type="button" aria-haspopup="dialog" aria-label="Push a message" @click="push()">
      <span class="bi always"><QIcon name="plus" sm /></span><span class="bt">Push a message</span>
    </button>
  </PageHead>

  <QBoard shape="list">
    <section class="card b-main ml-card" aria-label="Messages">
      <QTabs :tabs="tabs" current="messages" label="Lists of this page" />
      <MessageList :m="m" />
    </section>

    <div class="b-side">
      <section class="card under" aria-labelledby="mt-busy">
        <div class="card-h"><QIcon name="workload" /><h2 id="mt-busy" class="t-title">Pushed in the last hour</h2><span class="grow" /><span v-if="known && total" class="meta">{{ short(total) }}</span></div>
        <div v-if="!known" class="list-b" aria-busy="true"><QSkelRows :rows="isStacked ? 5 : 12" line="bar-row" bare :cols="['70%', { r: 36 }, { w: '100%', cls: 'level' }]" call="GET /api/v1/analytics/workload" /></div>
        <p v-else-if="!os.ops.value" class="none">The last hour of each queue could not be read.</p>
        <p v-else-if="!busiest.length" class="none">Nothing was pushed in the last hour.</p>
        <div v-else :key="String(all)" v-fit="(o) => { out = o }" :class="all && !isStacked ? 'list-s scroll' : 'list-b'">
          <button
            v-for="r in shown" :key="r.name" class="line bare bar-row" type="button" data-kind="q" :aria-pressed="m.filters.value.queue === r.name"
            :aria-label="`${r.name}, ${whole(r.n)}, ${percent(r.n / total)}`" :title="m.filters.value.queue === r.name ? 'Show every queue' : 'Show only its messages'" @click="only(r.name)"
          >
            <QMid class="name" :class="{ soft: m.filters.value.queue && m.filters.value.queue !== r.name }" :text="r.name" />
            <span class="r ink2">{{ short(r.n) }}</span>
            <span class="level"><i :style="{ width: `${(r.n / top) * 100}%` }" /></span>
          </button>
        </div>
        <div v-if="busiest.length" class="card-f">
          <span>A click filters the list</span><span class="grow" />
          <button v-if="left > 0" class="link" type="button" @click="all = true">{{ whole(left) }} more <QIcon name="right" sm /></button>
        </div>
      </section>
    </div>

    <MessageDetail v-if="m.pick.value" :pick="m.pick.value" :row="m.row.value" @close="m.open.close()" @copy="push" @changed="m.again()" />
  </QBoard>

  <PushMessage :open="pushing" :where="where" :queue="m.filters.value.queue" :copy="copy" @close="pushing = false" @pushed="m.pushed($event)" />
</template>
