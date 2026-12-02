<script setup>
// A queue at a glance. When it needs you: what is so, why, what to open, and
// where it waits (or why its messages fail). When it does not: who reads it,
// and its newest messages. Its place in a route is said first. Beside it,
// what it holds; under them, its three charts. A group or a message opens
// beside the list.
import { computed, ref, shallowRef, watch } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { messages as messagesApi } from '@/api'
import { describeApiError } from '@/api/errors'
import { useAutoRefresh } from '@/composables/useRefresh'
import { breakable } from '@/console/deadletters/dlCauses'
import { stateCell, usualOrder } from '@/console/queues/groupsView'
import { listCall, listParams, messageRows, readPick, windowWords } from '@/console/queues/messagesView'
import { clock, useWindow } from '@/console/useWindow'
import { span } from '@/console/words'
import { useFrame } from '@/frame/useFrame'
import { isPhone, isStacked } from '@/frame/useLayout'
import GroupAct from '@/pages/groups/GroupAct.vue'
import GroupDetail from '@/pages/groups/GroupDetail.vue'
import { readsFrom } from '@/pages/groups/readsFrom'
import { useGroups } from '@/pages/groups/useGroups'
import MessageDetail from '@/pages/messages/MessageDetail.vue'
import { keyOf } from '@/pages/messages/useMessages'
import TrafficCharts from '@/pages/TrafficCharts.vue'
import { currentEpoch } from '@/stores/identity'
import QApi from '@/ui/QApi.vue'
import QBoard from '@/ui/QBoard.vue'
import QIcon from '@/ui/QIcon.vue'
import QMid from '@/ui/QMid.vue'
import QRing from '@/ui/QRing.vue'
import QSkel from '@/ui/QSkel.vue'
import QSkelRows from '@/ui/QSkelRows.vue'
import QState from '@/ui/QState.vue'
import QTabs from '@/ui/QTabs.vue'
import QWords from '@/ui/QWords.vue'
import { vFit } from '@/ui/fit'
import { useHold } from '@/ui/hold'
import { short, whole } from '@/ui/numbers'
import { useOpen } from '@/ui/useOpen'
import QueueFacts from './QueueFacts.vue'
import { tabTo } from './tabs'

const props = defineProps({
  q: { type: Object, required: true },
  name: { type: String, required: true },
  tabs: { type: Array, required: true },
})
const emit = defineEmits(['copy'])
const route = useRoute()
const router = useRouter()
const frame = useFrame()
const q = props.q
const { win, range } = useWindow()
const where = computed(() => frame.cluster.value.name)
const to = (id, more) => tabTo(props.name, id, route.query, more)

// ---- its groups ----
const g = useGroups()
const groups = computed(() => {
  const rows = g.rows.value.filter((r) => r.queue === props.name)
  const rank = usualOrder(rows)
  return rows.sort((a, b) => (rank.get(a.key) ?? 0) - (rank.get(b.key) ?? 0))
})
const worst = computed(() => (q.why.value?.kind === 'lag' ? groups.value.find((r) => r.name === q.why.value.group) || null : null))

// ---- its newest messages, when the list shows them ----
const showsMessages = computed(() => q.judged.value && q.why.value?.kind !== 'lag')
const newest = shallowRef(null)
const newestError = ref('')
const params = computed(() => listParams({ queue: props.name }, win.value.iso, 0, 10))
let seq = 0
async function readNewest() {
  if (!showsMessages.value) return
  const my = ++seq
  const at = currentEpoch()
  try {
    const r = await messagesApi.list(params.value, { quiet: true })
    if (my !== seq || at !== currentEpoch()) return
    newest.value = messageRows(r.data?.messages)
    newestError.value = ''
  } catch (e) {
    if (my === seq && at === currentEpoch()) newestError.value = describeApiError(e)
  }
}
useAutoRefresh(readNewest)
watch([showsMessages, () => (win.value.custom ? win.value.from : win.value.id)], readNewest, { immediate: true })
const { shown: still, on: hold, sync } = useHold(newest)
async function changed() { q.refresh(true); await readNewest(); sync() }
const messages = computed(() => (still.value || []).slice(0, isStacked.value ? 6 : 10).map((m) => ({
  key: `m${keyOf(m.pid, m.txn)}`, row: m, at: m.at == null ? '–' : clock(m.at, true),
  says: m.word.charAt(0).toUpperCase() + m.word.slice(1), dim: m.status === 'completed',
})))

// ---- what waits where, or why its messages fail ----
const top = computed(() => (q.parts.value?.partitions || []).filter((p) => p.pending > 0))
const most = computed(() => Math.max(1, ...top.value.map((p) => p.pending)))
const shownParts = computed(() => top.value.slice(0, isStacked.value ? 6 : 12))
const total = computed(() => q.row.value?.partitions ?? q.parts.value?.walked ?? null)

// ---- what is open: g<group> or m<partition id, transactionId> ----
const text = (v) => (typeof v === 'string' ? v : '')
const open = useOpen({
  fields: ['group', 'mpid', 'mtx'],
  read: (x) => { const p = readPick(x); return p ? `m${keyOf(p.pid, p.txn)}` : text(x.group) ? `g${text(x.group)}` : null },
  write: (k) => { if (k[0] === 'g') return { group: k.slice(1) }; const [mpid, mtx] = k.slice(1).split('\u0000'); return { mpid, mtx } },
}, () => (open.key.value?.[0] === 'm' ? messages.value.map((m) => m.key) : groups.value.map((r) => `g${r.name}`)))
const group = computed(() => (open.key.value?.[0] === 'g' ? groups.value.find((r) => r.name === open.key.value.slice(1)) || null : null))
const also = computed(() => (group.value && !group.value.queueMode ? g.rows.value.filter((r) => r.name === group.value.name && r.key !== group.value.key) : []))
const pick = computed(() => { if (open.key.value?.[0] !== 'm') return null; const [pid, txn] = open.key.value.slice(1).split('\u0000'); return { pid, txn } })
const kept = shallowRef(null)
watch([() => open.key.value, newest], ([k]) => {
  const hit = messages.value.find((m) => m.key === k)
  if (hit) kept.value = { k, raw: hit.row.raw }
  else if (kept.value?.k !== k) kept.value = null
}, { immediate: true })
// A group it also reads is on another queue's page.
function go(key) { const [queue, name] = key.split('\u0000'); router.push(tabTo(queue, 'groups', route.query, { group: name })) }

const acting = ref(null)
function act(a) { acting.value = a.kind === 'deleteAll' ? { ...a, rows: g.rows.value.filter((r) => r.name === a.row.name) } : a }
async function acted({ call }) {
  if (call.method === 'DELETE') open.close()
  await Promise.allSettled([g.refresh(true), q.refresh(true)])
}
const GROUPS = 4
const call = computed(() => {
  if (q.why.value?.kind === 'lag') return { call: `GET /api/v1/resources/partitions?queue=${encodeURIComponent(props.name)}` }
  return { call: `GET /api/v1/messages?queue=${encodeURIComponent(props.name)}`, full: listCall(params.value) }
})
</script>

<template>
  <QBoard shape="charts">
    <section class="card b-main qm-card" :aria-label="`${name}, a summary`" v-bind="hold">
      <QTabs :tabs="tabs" current="summary" label="Parts of this queue" />

      <QState v-if="q.error.value" title="The queue could not be read" failed :retry="() => q.refresh(true)">{{ q.error.value }}</QState>
      <QState v-else-if="q.groupsError.value" title="Its consumer groups could not be read" failed :retry="() => q.refresh(true)">Without them nothing says whether it is all right. {{ q.groupsError.value }}</QState>
      <template v-else>
        <div v-if="q.why.value" class="qm-why">
          <div class="qm-says">
            <p class="t-body">{{ q.verdict.value.text }}</p>
            <p v-if="q.why.value.line === null" class="t-sec"><QSkel w="72%" /></p>
            <p v-else-if="q.why.value.line" class="t-sec ink2">{{ q.why.value.line }}</p>
          </div>
          <div class="qm-acts">
            <RouterLink v-if="q.why.value.kind !== 'feedDown'" class="btn second" :to="{ path: '/queues', query: { view: 'workers', queue: name } }">Its workers</RouterLink>
            <button v-if="worst" class="btn second" type="button" @click="open.show(`g${worst.name}`)"><span class="ell">Open {{ worst.label }}</span></button>
            <RouterLink v-else-if="q.why.value.kind === 'acks'" class="btn second" :to="to('dead')">Its dead letters</RouterLink>
            <RouterLink v-else-if="q.why.value.kind === 'noReader'" class="btn second" :to="{ path: '/settings', query: { queue: name } }">Its alert lines</RouterLink>
            <RouterLink v-for="s in (q.why.value.streams || []).slice(0, 2)" v-else :key="s" class="btn second" :to="{ path: '/streams', query: { name: `feed:${s}` } }">Open {{ s }}</RouterLink>
          </div>
        </div>
        <div v-if="q.judged.value && (q.routeLines.value.length || q.holds.value.length)" class="qm-route">
          <p v-for="(line, i) in q.routeLines.value" :key="i" class="t-sec ink2" :title="line.map((p) => p.t).join('')"><QWords :parts="line" /></p>
          <p v-for="(h, i) in q.holds.value" :key="`h${i}`" class="t-sec qm-hold"><QRing /><span><QWords :parts="h.parts" /></span></p>
        </div>

        <!-- not known yet -->
        <div v-if="!q.judged.value" class="list-b" aria-busy="true">
          <p class="lab qm-g"><span><QSkel :w="90" :h="8" /></span></p>
          <QSkelRows :rows="1" line="qm-g" :cols="['44%', 70, { r: 30 }, { r: 40, cls: 'c-old' }, { w: 90, cls: 'c-from' }]" />
          <p class="lab apart qm-m"><span><QSkel :w="90" :h="8" /></span></p>
          <QSkelRows :rows="6" line="qm-m" :cols="[58, '60%', { w: '70%', cls: 'c-id' }, 50]" />
        </div>

        <!-- behind: where it waits -->
        <template v-else-if="q.why.value?.kind === 'lag'">
          <p class="lab qm-p" :class="{ apart: true }"><span>{{ isPhone ? 'Where it waits' : 'Where it waits: partition, the entity' }}</span><span class="c-level" /><span class="r">Waiting</span><span class="r">Oldest</span></p>
          <p v-if="q.partsError.value && !q.parts.value" class="none" role="alert">Its partitions could not be read: {{ q.partsError.value }}</p>
          <div v-else-if="!q.parts.value" class="list-b" aria-busy="true"><QSkelRows :rows="5" line="qm-p" :cols="['50%', { w: '100%', cls: 'c-level' }, { r: 30 }, { r: 56 }]" /></div>
          <p v-else-if="!top.length" class="none">No partition has anything waiting now.</p>
          <div v-else v-fit class="list-b">
            <RouterLink v-for="(p, i) in shownParts" :key="p.id || p.partition" class="line qm-p" :class="{ first: !i }" data-kind="part" :to="to('messages', { mpart: p.partition })" title="Its messages">
              <QMid class="name" :text="String(p.partition)" />
              <span class="level c-level"><i :style="{ width: `${(p.pending / most) * 100}%` }" /></span>
              <span class="r ink2">{{ short(p.pending) }}</span><span class="r ink2">{{ p.lagSeconds ? span(p.lagSeconds) : '–' }}</span>
            </RouterLink>
          </div>
        </template>

        <!-- everything else: why its messages fail, who reads it, the newest messages -->
        <div v-else v-fit class="list-b">
          <template v-if="q.why.value?.kind === 'acks'">
            <p class="lab qm-c" :class="{ apart: true }"><span>Why they fail</span><span class="r">{{ q.sig.value ? `of the newest ${whole(q.sig.value.sample)}` : '' }}</span></p>
            <template v-if="!q.why.value.causes.length && q.row.value?.messages?.deadLetter"><QSkelRows :rows="2" line="qm-c" :cols="['76%', { r: 34 }]" /></template>
            <RouterLink v-for="c in q.why.value.causes.slice(0, 4)" :key="c.text" class="line qm-c" data-kind="cause" :to="to('dead', { cause: c.text })" :title="c.text">
              <span class="name qm-err"><template v-for="(p, k) in breakable(c.text)" :key="k">{{ p }}</template></span><span class="r ink2">{{ Math.round(c.share * 100) }}%</span>
            </RouterLink>
          </template>

          <template v-if="groups.length">
            <p class="lab qm-g" :class="{ apart: q.why.value || q.routeLines.value.length }">
              <span>Consumer group<span v-if="groups.length > GROUPS" class="n">{{ whole(groups.length) }}</span></span><span>State</span><span class="r">Waiting</span><span class="r c-old">Oldest</span><span class="c-from">Reads from</span>
            </p>
            <button v-for="r in groups.slice(0, GROUPS)" :key="r.key" class="line qm-g" type="button" data-kind="group" :data-key="`g${r.name}`" :aria-current="open.is(`g${r.name}`)" @click="open.toggle(`g${r.name}`)">
              <QMid class="name" :class="{ words: r.queueMode }" :text="r.label" />
              <span><span class="state" :class="{ calm: !stateCell(r).needs }" :title="stateCell(r).title"><QRing :grey="!stateCell(r).needs" />{{ stateCell(r).words || 'Keeps up' }}</span></span>
              <span class="r" :class="r.waiting ? (stateCell(r).needs ? 'ink' : 'ink2') : 'ink3'">{{ short(r.waiting) }}</span><span class="r c-old" :class="r.lag ? 'ink2' : 'ink3'">{{ r.lag > 0 ? span(r.lag) : '–' }}</span>
              <span class="c-from ink2 ell">{{ readsFrom(r) }}</span>
            </button>
          </template>

          <p class="lab qm-m" :class="{ apart: q.why.value || q.routeLines.value.length || groups.length }"><span>Newest</span><span>Partition, the entity</span><span class="c-id">Message</span><span>State</span></p>
          <template v-if="newest === null && !newestError"><QSkelRows :rows="5" line="qm-m" :cols="[58, '60%', { w: '70%', cls: 'c-id' }, 50]" /></template>
          <button v-for="m in messages" :key="m.key" class="line qm-m" type="button" data-kind="msg" :data-key="m.key" :aria-current="open.is(m.key)" :disabled="!m.row.addressable" :title="m.row.txn" @click="open.toggle(m.key)">
            <span class="ink2 num">{{ m.at }}</span><QMid class="name" :text="m.row.partition" /><span class="c-id"><QMid class="name soft" :text="m.row.txn" /></span><span :class="m.dim ? 'ink3' : 'ink2'">{{ m.says }}</span>
          </button>
          <p v-if="newestError" class="none">Its messages could not be read: {{ newestError }}</p>
          <p v-else-if="newest && !newest.length" class="none">No message was {{ windowWords(win) }}.</p>
        </div>

        <div v-if="q.judged.value" class="card-f">
          <RouterLink v-if="q.why.value?.kind === 'lag'" class="link" :to="to('partitions')">{{ total == null ? 'Its partitions' : total === 1 ? 'Its partition' : `All ${whole(total)} partitions` }} <QIcon name="right" sm /></RouterLink>
          <RouterLink v-else class="link" :to="to('messages')">All messages <QIcon name="right" sm /></RouterLink>
          <RouterLink v-if="groups.length > GROUPS && q.why.value?.kind !== 'lag' && !isPhone" class="link" :to="to('groups')">All {{ whole(groups.length) }} groups <QIcon name="right" sm /></RouterLink>
          <span class="grow" /><QApi class="qm-api" :call="call.call" :full="call.full" />
        </div>
      </template>
    </section>

    <div class="b-side qm-side"><QueueFacts :q="q" :name="name" /></div>

    <TrafficCharts
      fails :charts="q.charts.value" :win="win" :loading="q.chartsLoading.value" :error="q.chartsError.value" :waiting="q.pendingNow.value" @zoom="range" @retry="q.refresh"
    />

    <GroupDetail
      v-if="group" here :row="group" :also="also" :lagging="g.lagging.value" :lag-error="g.lagError.value" :can-act="frame.can('queueAdmin')"
      @close="open.close()" @act="act" @go="go"
    />
    <MessageDetail v-else-if="pick" here :pick="pick" :row="kept?.raw || null" @close="open.close()" @copy="emit('copy', $event)" @changed="changed" />
  </QBoard>

  <GroupAct :act="acting" :where="where" @close="acting = null" @done="acted" />
</template>

<style>
.qm-card { container: summary / inline-size; }
.qm-side > .card { min-height: 0; }
.qm-why { flex: none; display: flex; align-items: center; gap: 12px 24px; padding: 12px var(--pad) 14px; }
.qm-says { flex: 1 1 0; min-width: 0; }
.qm-says .t-sec { margin-top: 4px; }
.qm-acts { flex: none; display: flex; flex-wrap: wrap; gap: 8px; max-width: 100%; }
.qm-acts .btn { min-width: 0; max-width: 220px; }
.qm-route { flex: none; padding: 10px var(--pad) 12px; line-height: 1.5; }
.qm-why + .qm-route { position: relative; border-top: 1px solid transparent; }
.qm-why + .qm-route::after { content: ''; position: absolute; left: var(--pad); right: var(--pad); height: 1px; background: var(--line); pointer-events: none; top: -1px; }   /* stops at the card's padding (12-02) */
.qm-route .t-sec { overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.qm-hold { display: flex; gap: 8px; color: var(--ink); }
.qm-hold .ring { margin-top: 5px; }
.qm-p { grid-template-columns: minmax(0, 1fr) 180px 64px 92px; }
.qm-c { grid-template-columns: minmax(0, 1fr) auto; }
.qm-g { grid-template-columns: minmax(0, 1fr) 124px 60px 84px 150px; }
.qm-m { grid-template-columns: 66px minmax(0, 1fr) minmax(0, 1.1fr) 80px; }
.qm-card .list-b > .lab { flex: none; }
.qm-card .list-b > .lab:first-child { height: 36px; border-top-color: transparent; }
.qm-card .none { flex: none; }
@container summary (max-width: 760px) {
  .qm-p { grid-template-columns: minmax(0, 1fr) 110px 60px 88px; }
  .qm-g { grid-template-columns: minmax(0, 1fr) 124px 60px 84px; }
  .qm-g > .c-from, .qm-api { display: none; }
}
@container summary (max-width: 640px) {
  .qm-why { flex-wrap: wrap; }
  .qm-says { flex: 1 0 100%; }
  .qm-route .t-sec { white-space: normal; overflow-wrap: anywhere; }
}
@container summary (max-width: 480px) {
  .qm-p { grid-template-columns: minmax(0, 1fr) 56px 84px; }
  .qm-g { grid-template-columns: minmax(0, 1fr) auto 52px; }
  .qm-m { grid-template-columns: 62px minmax(0, 1fr) auto; }
  .qm-p > .c-level, .qm-g > .c-old, .qm-m > .c-id { display: none; }
}
</style>
