<script setup>
// The groups that read this queue: their state, what waits, how old the
// oldest is, on how many partitions they are behind and where they read from.
// The order is the one they were first read in, what needs you first. A group
// opens beside the list (?group=), as on Queues.
import { computed, ref, shallowRef, watch } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { inOrder, stateCell, usualOrder } from '@/console/queues/groupsView'
import { filterWords } from '@/console/queues/routeView'
import { span } from '@/console/words'
import { useFrame } from '@/frame/useFrame'
import { isPhone, isStacked } from '@/frame/useLayout'
import GroupAct from '@/pages/groups/GroupAct.vue'
import GroupDetail from '@/pages/groups/GroupDetail.vue'
import { readsFrom } from '@/pages/groups/readsFrom'
import { useGroups } from '@/pages/groups/useGroups'
import QApi from '@/ui/QApi.vue'
import QBoard from '@/ui/QBoard.vue'
import QIcon from '@/ui/QIcon.vue'
import QMid from '@/ui/QMid.vue'
import QRing from '@/ui/QRing.vue'
import QSkelRows from '@/ui/QSkelRows.vue'
import QState from '@/ui/QState.vue'
import QTabs from '@/ui/QTabs.vue'
import { short } from '@/ui/numbers'
import { useOpen } from '@/ui/useOpen'
import QueueSide from './QueueSide.vue'
import { tabTo } from './tabs'

const props = defineProps({
  q: { type: Object, required: true },
  name: { type: String, required: true },
  tabs: { type: Array, required: true },
})
const route = useRoute()
const router = useRouter()
const frame = useFrame()
const where = computed(() => frame.cluster.value.name)
const g = useGroups()

const mine = computed(() => g.rows.value.filter((r) => r.queue === props.name))
const rank = shallowRef(null)
watch([g.judged, mine], () => { if (g.judged.value && !rank.value && mine.value.length) rank.value = usualOrder(mine.value) }, { immediate: true })
const rows = computed(() => inOrder(mine.value, rank.value).map((r) => ({
  key: r.name, r, ...stateCell(r),
  tags: [r.kafka && 'Kafka', r.conflates && 'last value', r.filter && 'filtered'].filter(Boolean).join(', '),
  under: r.filter ? `where ${r.filter.where || filterWords(r.filter)}` : '',
  from: readsFrom(r),
})))

// ---- the open one ----
const open = useOpen('group', () => rows.value.map((r) => r.key))
const picked = computed(() => mine.value.find((r) => r.name === open.key.value) || null)
const missing = computed(() => (g.loaded.value && open.key.value && !picked.value ? open.key.value : ''))
const also = computed(() => (picked.value && !picked.value.queueMode ? g.rows.value.filter((r) => r.name === picked.value.name && r.key !== picked.value.key).sort((a, b) => (b.waiting || 0) - (a.waiting || 0)) : []))
// Another queue it reads opens on that queue's page.
function go(key) {
  const other = g.rows.value.find((r) => r.key === key)
  if (other) router.push(tabTo(other.queue, 'groups', route.query, { group: other.name }))
}

const acting = ref(null)
function act(a) { acting.value = a.kind === 'deleteAll' ? { ...a, rows: g.rows.value.filter((r) => r.name === a.row.name) } : a }
async function acted({ call }) {
  // Closed before its row goes: without the row there is no key to close.
  if (call.method === 'DELETE') open.close()
  await Promise.allSettled([g.refresh(true), props.q.refresh(true)])
}
</script>

<template>
  <QBoard shape="list">
    <section class="card b-main qg-card" :aria-label="`Consumer groups of ${name}`">
      <QTabs :tabs="tabs" current="groups" label="Parts of this queue" />

      <QState v-if="g.error.value" title="The consumer groups could not be read" failed :retry="() => g.refresh(true)">{{ g.error.value }}</QState>
      <div v-else-if="!g.judged.value" class="list-s" aria-busy="true">
        <QSkelRows v-if="isPhone" :rows="2" line="small-row" :cols="['60%', { r: 40 }, '50%', { r: 60 }]" call="GET /api/v1/consumer-groups" />
        <template v-else>
          <p class="lab top qg"><span>Group</span><span>State</span><span class="r">Waiting</span><span class="r">Oldest</span><span class="r c-more">Behind on</span><span class="c-more">Reads from</span></p>
          <QSkelRows :rows="isStacked ? 2 : 5" line="qg" :cols="['56%', 70, { r: 30 }, { r: 50 }, { r: 50, cls: 'c-more' }, { w: 90, cls: 'c-more' }]" call="GET /api/v1/consumer-groups" />
        </template>
      </div>
      <QState v-else-if="!rows.length && q.readersUnknown.value" title="No group of this queue is known">Its groups may be in the part of the cluster that is missing here.</QState>
      <QState v-else-if="!rows.length" :title="q.feedOnly.value ? 'No consumer group reads this queue' : 'No consumer group has read this queue yet'">
        <template v-if="q.feedOnly.value">Feed streams read it, without a group. They are under Streams.</template>
        <template v-else>A group appears with the first read that names it. A read that names none shows as queue mode.</template>
        <template v-if="q.feedOnly.value" #act><RouterLink class="btn second" to="/streams">Streams</RouterLink></template>
      </QState>

      <div v-else class="list-s scroll" :role="isPhone ? undefined : 'table'" aria-label="Consumer groups" tabindex="-1">
        <template v-if="isPhone">
          <button v-for="c in rows" :key="c.key" class="line small-row" type="button" :data-key="c.key" :aria-current="open.is(c.key)" aria-haspopup="dialog" @click="open.toggle(c.key)">
            <QMid class="name" :class="{ words: c.r.queueMode }" :text="c.r.label" /><span class="r" :class="c.r.waiting ? (c.needs ? 'ink' : 'ink2') : 'ink3'">{{ c.r.waiting ? `${short(c.r.waiting)} waiting` : '' }}</span>
            <span class="small-sub"><span class="state" :class="{ calm: !c.needs }"><QRing :grey="!c.needs" />{{ c.words || 'Keeps up' }}</span><span v-if="c.tags" class="ink3">{{ c.tags }}</span></span>
            <span class="r ink2">{{ c.r.lag > 0 ? span(c.r.lag) : '' }}</span>
          </button>
        </template>
        <template v-else>
          <div class="lab top qg" role="row">
            <span role="columnheader">Group</span><span role="columnheader">State</span><span role="columnheader" class="r">Waiting</span><span role="columnheader" class="r">Oldest</span>
            <span role="columnheader" class="r c-more" title="The partitions with something it has not read, of those it has a place on">Behind on</span><span role="columnheader" class="c-more">Reads from</span>
          </div>
          <div v-for="c in rows" :key="c.key" class="line click qg" :class="{ tall: c.under }" role="row" :data-key="c.key" :aria-current="open.is(c.key)" @click="open.toggle(c.key)">
            <span class="two-l" role="rowheader">
              <span class="qg-n"><button class="open" :class="{ words: c.r.queueMode }" type="button" :aria-expanded="open.is(c.key)"><QMid :text="c.r.label" /></button><span v-if="c.tags" class="tag">{{ c.tags }}</span></span>
              <span v-if="c.under" class="sub" :title="c.under"><span class="ell">{{ c.under }}</span></span>
            </span>
            <span role="cell"><span class="state" :class="{ calm: !c.needs }" :title="c.title || undefined"><QRing :grey="!c.needs" />{{ c.words || 'Keeps up' }}</span></span>
            <span class="r" role="cell" :class="c.r.waiting ? (c.needs ? 'ink' : 'ink2') : 'ink3'">{{ short(c.r.waiting) }}</span>
            <span class="r" role="cell" :class="c.r.lag > 0 ? 'ink2' : 'ink3'">{{ c.r.lag > 0 ? span(c.r.lag) : '–' }}</span>
            <span class="r c-more" role="cell" :class="c.r.behind ? 'ink2' : 'ink3'">{{ c.r.behind ? `${short(c.r.behind)} of ${short(c.r.members)}` : '0' }}</span>
            <span class="c-more ink2 ell" role="cell">{{ c.from }}</span>
          </div>
        </template>
      </div>

      <div v-if="g.judged.value && rows.length" class="card-f">
        <span v-if="missing" class="ink2" role="status">No group called <span class="mono">{{ missing }}</span> reads this queue.</span>
        <RouterLink v-else class="link" :to="{ path: '/queues', query: { view: 'groups' } }">Every consumer group <QIcon name="right" sm /></RouterLink>
        <span class="grow" /><QApi class="qg-api" call="GET /api/v1/consumer-groups" />
      </div>
    </section>

    <QueueSide :q="q" :name="name" />

    <GroupDetail
      v-if="picked" here :row="picked" :also="also" :lagging="g.lagging.value" :lag-error="g.lagError.value" :can-act="frame.can('queueAdmin')"
      @close="open.close()" @act="act" @go="go"
    />
  </QBoard>

  <GroupAct :act="acting" :where="where" @close="acting = null" @done="acted" />
</template>

<style>
.qg-card { container: qgroups / inline-size; }
.qg { grid-template-columns: minmax(0, 1fr) 124px 58px 80px 100px 150px; }
.qg > * { overflow: hidden; }
.line.qg.tall { min-height: 50px; }
.qg-n { display: flex; align-items: baseline; gap: 10px; min-width: 0; }
.line.qg .qg-n > .open { width: auto; }
@container qgroups (max-width: 800px) {
  .qg { grid-template-columns: minmax(0, 1fr) 124px 58px 80px; }
  .qg > .c-more, .qg-api { display: none; }
}
</style>
