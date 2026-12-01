<script setup>
// One group on one queue: why it needs you when it does, what waits and where
// it reads from, its partitions furthest behind (each with the worker that
// holds it, and Seek…), the other queues it reads, and what you can do to it:
// skip what waits, read again from a time, move one partition, change a
// filtered group's where, delete it here or everywhere. The list says how far
// behind it is, so this does not say it again.
import { computed, ref, shallowRef, watch } from 'vue'
import { acksText } from '@/composables/queueOps'
import { midCut } from '@/composables/dlqWhy'
import { clock } from '@/console/useWindow'
import { span } from '@/console/words'
import { behindRows, clearsIn, keepPlaces, LAGGING_LIMIT, statusOf } from '@/console/queues/groupsView'
import { filterWords } from '@/console/queues/routeView'
import { isStacked } from '@/frame/useLayout'
import QDetail from '@/ui/QDetail.vue'
import QIcon from '@/ui/QIcon.vue'
import QMenu from '@/ui/QMenu.vue'
import QRing from '@/ui/QRing.vue'
import QSkelRows from '@/ui/QSkelRows.vue'
import { vFit } from '@/ui/fit'
import { plural, short, whole } from '@/ui/numbers'
import { day, readsFrom } from './readsFrom'

const props = defineProps({
  row: { type: Object, required: true },
  also: { type: Array, default: () => [] },     // the same group's rows on its other queues
  lagging: { type: Array, default: null },
  lagError: { type: String, default: '' },
  canAct: { type: Boolean, default: false },
  here: { type: Boolean, default: false },      // on that queue's own page
})
const emit = defineEmits(['act', 'close', 'go'])
const r = computed(() => props.row)
const capital = (s) => (s ? s.charAt(0).toUpperCase() + s.slice(1) : s)

// ---- what it says ----
const story = computed(() => {
  const x = r.value
  const p = x.presence
  if (x.need?.reason === 'acks') {
    return {
      needs: true,
      text: `${capital(acksText(x.need.hour))} in the last hour.${x.need.shared ? ` Acks are counted by queue, and ${x.readers} groups read this one: any of them may be the one that fails.` : ''}`,
      link: 'Its dead letters', to: { path: '/queues', query: { view: 'dlq', queue: x.queue } },
    }
  }
  if (x.need?.reason === 'lag') {
    const line = x.need.sev === 'bad' ? x.lines?.bad : x.lines?.warn
    const soon = clearsIn(statusOf(x))
    return {
      needs: true,
      text: `${line ? `Behind more than ${span(line)}, the ${x.need.sev === 'bad' ? 'second' : 'first'} line of this queue.` : 'Behind past its queue’s line.'}${soon ? ` At this pace it ${soon}.` : ''}`,
      link: 'Its alert lines', to: { path: '/settings', query: { queue: x.queue } },
    }
  }
  if (x.state === 'mute') return { text: 'It has a place in this queue, but it has never consumed.' }
  if (p?.activity === 'inactive') return { text: `Not running: ${p.away != null ? `last seen ${span(p.away)} ago` : 'nothing says when it was last seen'}. A group that has been away this long is not judged by how far behind it is.` }
  if (p?.activity === 'idle') return { text: `No member is connected${p.away != null ? `, the last one ${span(p.away)} ago` : ''}. It is still judged by how far behind it is until it has been away ${x.lines?.grace ? span(x.lines.grace) : 'its grace time'}.` }
  if (p?.activity === 'live' && p.members === 0) return { text: 'Its client picks its own partitions.' }
  const clears = clearsIn(statusOf(x))
  if (clears) return { text: `Catching up on its own: it ${clears}.` }
  return { text: x.waiting > 0 ? 'It keeps up: what waits is on its way through.' : 'It keeps up: nothing waits.' }
})
const tags = computed(() => [
  ...(r.value.kafka ? [{ text: 'Kafka', title: 'It reads through the Kafka facade' }] : []),
  ...(r.value.conflates ? [{ text: 'last value', title: 'It gets only the newest message of each partition' }] : []),
  ...(r.value.filter ? [{ text: 'filtered', title: 'It gets only what its where takes' }] : []),
])
const facts = computed(() => {
  const x = r.value
  const out = [
    ['Waiting', x.waiting == null ? '–' : x.waiting <= 0 ? 'nothing' : x.conflates ? `${plural(x.waiting, 'older update')}, which it skips for the newest` : plural(x.waiting, 'message')],
    ['Reads from', readsFrom(x, true)],
  ]
  if (x.filter) out.push(['Where', x.filter.where || filterWords(x.filter), !!x.filter.where])
  if (x.presence) {
    const seen = Date.parse(x.presence.lastSeenAt)
    out.push(['Members', x.presence.members == null ? '–' : `${whole(x.presence.members)} connected`])
    if (x.presence.activity !== 'live') out.push(['Last seen', seen ? day(seen) : '–'])
  }
  return out
})

// ---- its partitions furthest behind: in the place first read, numbers updated ----
const placed = shallowRef(null)
watch(() => r.value.key, () => { placed.value = null })
watch([() => props.lagging, () => r.value.key], () => {
  if (props.lagging) placed.value = keepPlaces(placed.value, behindRows(props.lagging, { group: r.value.name, queue: r.value.queue }))
}, { immediate: true })
const parts = computed(() => placed.value?.list || [])
const behind = computed(() => parts.value.filter((p) => !p.gone).length)
// The broker lists the 1,000 partitions furthest behind across every group:
// a group whose own are past that cut is not "none behind".
const cut = computed(() => (props.lagging?.length || 0) >= LAGGING_LIMIT && (r.value.behind || 0) > behind.value)

// The list says how many rows there was no room for; a press scrolls through all of them.
const all = ref(false)
const out = ref({})
watch(() => r.value.key, () => { all.value = false })
const FEW = 8
const shown = computed(() => (isStacked.value && !all.value ? parts.value.slice(0, FEW) : parts.value))
const left = computed(() => (all.value ? 0 : parts.value.length - shown.value.length + (out.value.part || 0) + (out.value.queue || 0)))

const menu = ref(false)
function act(kind, extra = {}) { menu.value = false; emit('act', { kind, row: r.value, ...extra }) }
</script>

<template>
  <QDetail icon="group" :title="r.label" :words="r.queueMode" @close="emit('close')">
    <div class="d-b">
      <p class="d-on apart">
        <span v-if="!here">on <RouterLink class="in mono" :to="`/queues/${encodeURIComponent(r.queue)}`">{{ r.queue }}</RouterLink></span>
        <RouterLink class="in" :to="{ path: '/queues', query: { view: 'workers', queue: r.queue } }">its workers</RouterLink>
        <span v-for="t in tags" :key="t.text" :title="t.title">{{ t.text }}</span>
      </p>
      <p class="d-say"><QRing :grey="!story.needs" /><span>{{ story.text }} <RouterLink v-if="story.link" class="in" :to="story.to">{{ story.link }}</RouterLink></span></p>
      <dl class="dl">
        <template v-for="[k, v, code] in facts" :key="k"><dt>{{ k }}</dt><dd :class="{ mono: code }">{{ v }}</dd></template>
      </dl>
    </div>

    <p class="lab apart gd"><span>Partitions behind<span v-if="behind" class="n">{{ whole(cut ? r.behind : behind) }}</span></span><span class="r">Waiting</span><span class="r">Oldest</span><span v-if="canAct" class="gd-seek" /></p>
    <div v-if="!lagging && !lagError" class="list-b" aria-busy="true"><QSkelRows :rows="5" line="gd" :cols="['70%', { r: 26 }, { r: 56 }, null]" call="GET /api/v1/consumer-groups/lagging" /></div>
    <p v-else-if="lagError && !lagging" class="none" role="alert">Its partitions could not be read: {{ lagError }}</p>
    <div v-else :key="`${r.key}${all}`" v-fit="(o) => { out = o }" :class="all && !isStacked ? 'list-s scroll' : 'list-b'">
      <p v-if="!parts.length" class="none">{{ cut ? `${plural(r.behind, 'partition')} behind, but the broker lists only the ${whole(LAGGING_LIMIT)} furthest behind of every group, and none of these is there.` : 'None: it is up to date on every partition.' }}</p>
      <div v-for="p in shown" :key="p.key" class="line gd" :class="{ first: p === shown[0], 'two-rows': p.worker && !p.gone }" data-kind="part">
        <span class="two-l" :title="p.partition">
          <span class="name" :class="{ soft: p.gone }">{{ midCut(p.partition, 44) }}</span>
          <span v-if="p.worker && !p.gone" class="sub" :title="`The worker that holds it: ${p.worker}`"><span class="ell">held by {{ midCut(p.worker, 30) }}</span></span>
        </span>
        <span class="r" :class="p.gone ? 'ink3' : 'ink2'">{{ p.gone ? '–' : short(p.waiting) }}</span>
        <span class="r gd-old" :class="p.gone ? 'ink3' : 'ink2'" :title="p.oldestAt && !p.gone ? `Its oldest was pushed at ${clock(Date.parse(p.oldestAt), true)}` : undefined">{{ p.gone ? 'caught up' : span(p.lag) }}</span>
        <span v-if="canAct" class="gd-seek"><button v-if="!p.gone" class="link soft" type="button" :aria-label="`Seek partition ${p.partition}`" @click="act('partition', { partition: p.partition, waiting: p.waiting, worker: p.worker })">Seek…</button></span>
      </div>
      <template v-if="also.length">
        <p class="lab apart gd-q"><span>It also reads<span class="n">{{ whole(also.length) }}</span></span><span class="r">Waiting</span></p>
        <button v-for="q in also" :key="q.key" class="line gd-q" type="button" data-kind="queue" @click="emit('go', q.key)">
          <span class="name soft" :title="q.queue">{{ q.queue }}</span>
          <span class="r" :class="q.waiting ? 'ink2' : 'ink3'"><QRing v-if="q.need" class="mark" />{{ short(q.waiting) }}</span>
        </button>
      </template>
    </div>
    <p v-if="left > 0" class="gd-more"><button class="link" type="button" @click="all = true">{{ whole(left) }} more <QIcon name="right" sm /></button></p>

    <template v-if="canAct" #foot>
      <button class="btn second gd-b" type="button" :disabled="!(r.waiting > 0)" @click="act('skip')">Skip what waits…</button>
      <button class="btn second gd-b" type="button" @click="act('seek')">Seek to a time…</button>
      <span class="grow" />
      <QMenu v-model:open="menu" side="top-end" :width="240" label="More for this group">
        <template #trigger="{ toggle, attrs }"><button class="iconbtn" type="button" v-bind="attrs" aria-label="More for this group" title="More" @click="toggle"><QIcon name="more" /></button></template>
        <button class="mi" type="button" role="menuitem" @click="act('partition', { partition: '', to: 'time' })">Seek one partition…</button>
        <button v-if="r.filter" class="mi" type="button" role="menuitem" @click="act('where')">Change its where…</button>
        <span class="sep" aria-hidden="true" />
        <button class="mi" type="button" role="menuitem" @click="act('delete')">{{ also.length && !r.queueMode ? 'Delete it on this queue…' : 'Delete…' }}</button>
        <button v-if="also.length && !r.queueMode" class="mi" type="button" role="menuitem" @click="act('deleteAll')">Delete it on all {{ also.length + 1 }} queues…</button>
      </QMenu>
    </template>
    <template v-else #foot><span>Moving or deleting a group needs the admin role.</span></template>
  </QDetail>
</template>

<style>
.gd { grid-template-columns: minmax(0, 1fr) 50px 76px 44px; column-gap: 12px; }
.detail .gd:not(:has(> .gd-seek)) { grid-template-columns: minmax(0, 1fr) 50px 76px; }
.gd-seek { text-align: right; }
.gd-seek .link { font-size: var(--t-sec); }
.gd-q { grid-template-columns: minmax(0, 1fr) 64px; column-gap: 12px; }
.gd-more { flex: none; display: flex; justify-content: flex-end; margin: 0 var(--pad); padding: 9px 0 10px; border-top: 1px solid var(--line); }
/* a narrow column: Seek shows on its row (pointer or keyboard), over its age; it is under More too */
@media (min-width: 1180px) and (max-width: 1435px) {
  .gd, .detail .gd:has(> .gd-seek) { grid-template-columns: minmax(0, 1fr) 46px 72px; column-gap: 10px; }
  .lab.gd > .gd-seek { display: none; }
  .line.gd > .gd-seek { position: absolute; right: 0; top: 0; bottom: 0; display: flex; align-items: center; padding-left: 14px; opacity: 0; background: var(--card); }
  .line.gd:is(:hover, :focus-within) > .gd-seek { opacity: 1; }
  .line.gd:is(:hover, :focus-within):has(.gd-seek .link) > .gd-old { visibility: hidden; }
  .detail .gd-b { padding: 0 9px; }
}
</style>
