<script setup>
// The page of one queue (QueuePage.vue gives it its name).
import { computed, ref, watch } from 'vue'
import { useRoute } from 'vue-router'
import PageHead from '@/frame/PageHead.vue'
import { useFrame } from '@/frame/useFrame'
import { isPhone } from '@/frame/useLayout'
import { useQueuePage } from '@/console/useQueuePage'
import { useWindow } from '@/console/useWindow'
import PushMessage from '@/pages/messages/PushMessage.vue'
import QIcon from '@/ui/QIcon.vue'
import QMenu from '@/ui/QMenu.vue'
import QState from '@/ui/QState.vue'
import DeadTab from './DeadTab.vue'
import DeleteQueue from './DeleteQueue.vue'
import GroupsTab from './GroupsTab.vue'
import MessagesTab from './MessagesTab.vue'
import PartitionsTab from './PartitionsTab.vue'
import ScheduledTab from './ScheduledTab.vue'
import SettingsTab from './SettingsTab.vue'
import SummaryTab from './SummaryTab.vue'
import { TABS, tabOf, tabTo } from './tabs'

const props = defineProps({ name: { type: String, required: true } })
const VIEWS = { summary: SummaryTab, groups: GroupsTab, partitions: PartitionsTab, messages: MessagesTab, dead: DeadTab, scheduled: ScheduledTab, settings: SettingsTab }
const route = useRoute()
const frame = useFrame()
const { win } = useWindow()
const where = computed(() => frame.cluster.value.name)
const q = useQueuePage(computed(() => props.name), win)

// On the way to another page the address is already that page's.
const path = route.path
const tab = ref(tabOf(route.query))
watch(() => route.query, (query) => { if (route.path === path) tab.value = tabOf(query) })
const tabs = computed(() => TABS.map((t) => ({ ...t, to: tabTo(props.name, t.id, route.query) })))

// ---- the header ----
const answer = computed(() => {
  if (q.missing.value || q.error.value || q.groupsError.value) return false
  const v = q.verdict.value
  // on a computer the bar keeps it while it needs you, but on the summary, whose card says it (12-03)
  return v ? { text: v.word, needs: v.needs, title: v.text, keep: !!v.needs && tab.value !== 'summary' } : null
})
const facts = computed(() => {
  const r = q.row.value
  const out = []
  if (!r) return q.missing.value || q.error.value ? out : [{ value: null, label: 'task', after: true }]
  if (r.task) out.push({ value: r.task, label: 'task', after: true })
  if (r.kafkaTopic) out.push({ value: 'Kafka', label: 'topic' })
  const feeds = Array.isArray(r.feedReaders) ? r.feedReaders : []
  if (feeds.length) out.push({ value: feeds.length, label: feeds.length === 1 ? 'feed stream' : 'feed streams', to: feeds.length === 1 ? { path: '/streams', query: { name: `feed:${feeds[0].name}` } } : '/streams' })
  // On a phone they are a line of their own, which stays.
  if (!out.length && isPhone.value) out.push({ value: 'no', label: 'task' })
  return out
})

// ---- what you can do ----
// A reading queue takes no push: what it holds comes from its sources.
const canPush = computed(() => frame.can('produce') && !q.missing.value && !q.error.value && !q.route.value?.reading)
const pushing = ref(false)
const copy = ref(null)
function push(c = null) { copy.value = c; pushing.value = true }
const view = ref(null)
function pushed(what) { q.refresh(true); view.value?.pushed?.(what) }
const menu = ref(false)
const deleting = ref(false)
</script>

<template>
  <PageHead icon="queues" :title="name" name wide :up="{ label: 'Queues', to: '/queues' }" :answer="answer" :facts="facts">
    <button v-if="canPush" class="btn second" type="button" aria-haspopup="dialog" aria-label="Push a message" :disabled="!q.row.value" @click="push()"><span class="bi"><QIcon name="plus" sm /></span><span class="bt">Push a message</span></button>
    <QMenu v-if="!q.missing.value" v-model:open="menu" side="bottom-end" :width="232" label="More for this queue">
      <template #trigger="{ toggle, attrs }"><button class="iconbtn" type="button" v-bind="attrs" aria-label="More for this queue" title="More" @click="toggle"><QIcon name="more" /></button></template>
      <RouterLink class="mi" role="menuitem" :to="{ path: '/queues', query: { view: 'workers', queue: name } }">The workers that read it</RouterLink>
      <RouterLink class="mi" role="menuitem" :to="{ path: '/settings', query: { queue: name } }">Its alert lines</RouterLink>
      <RouterLink class="mi" role="menuitem" :to="tabTo(name, 'settings', route.query)">Change its settings</RouterLink>
      <template v-if="frame.can('queueAdmin') && q.row.value">
        <span class="sep" aria-hidden="true" />
        <button class="mi" type="button" role="menuitem" aria-haspopup="dialog" @click="menu = false; deleting = true">Delete the queue…</button>
      </template>
    </QMenu>
  </PageHead>

  <section v-if="q.missing.value" class="card" aria-label="No such queue">
    <QState :title="`There is no queue called ${name}`">
      It may have been deleted, or it is in another cluster: this one is {{ where }}. A queue is made by its first push, or by the first timer that fires for it.
      <template #act><RouterLink class="btn second" :to="{ path: '/queues', query: { find: name } }">Look for it in Queues</RouterLink></template>
    </QState>
  </section>
  <component :is="VIEWS[tab]" v-else ref="view" :key="tab" :q="q" :name="name" :tabs="tabs" v-on="tab === 'summary' || tab === 'messages' ? { copy: push } : {}" />

  <PushMessage :open="pushing" :where="where" :queue="name" :copy="copy" @close="pushing = false" @pushed="pushed" />
  <DeleteQueue :open="deleting" :name="name" :where="where" :q="q" @close="deleting = false" />
</template>
