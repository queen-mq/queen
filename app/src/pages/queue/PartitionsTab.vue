<script setup>
// Its partitions, the ones holding the most first: a partition is an entity,
// its order holds, and one stuck message stops it. The order is the one they
// were first read in. One opens its messages.
import { computed, ref } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { useRouteState } from '@/composables/useRouteState'
import { span } from '@/console/words'
import { isPhone } from '@/frame/useLayout'
import QApi from '@/ui/QApi.vue'
import QBoard from '@/ui/QBoard.vue'
import QFind from '@/ui/QFind.vue'
import QMid from '@/ui/QMid.vue'
import QMore from '@/ui/QMore.vue'
import QSkelRows from '@/ui/QSkelRows.vue'
import QState from '@/ui/QState.vue'
import QTabs from '@/ui/QTabs.vue'
import { plural, short, whole } from '@/ui/numbers'
import { makeRowClick, useMore } from '@/ui/rows'
import { makeSteady } from '@/ui/steady'
import QueueSide from './QueueSide.vue'
import { tabTo } from './tabs'

const props = defineProps({
  q: { type: Object, required: true },
  name: { type: String, required: true },
  tabs: { type: Array, required: true },
})
const route = useRoute()
const find = ref('')
useRouteState({ pfind: find })
const steady = makeSteady()
const all = computed(() => steady(props.q.parts.value?.partitions || [], (p) => String(p.partition)))
const most = computed(() => Math.max(1, ...all.value.map((p) => p.pending || 0)))
const list = computed(() => {
  const t = find.value.trim().toLowerCase()
  return t ? all.value.filter((p) => String(p.partition).toLowerCase().includes(t)) : all.value
})
const more = useMore(list, () => find.value)
const total = computed(() => props.q.row.value?.partitions ?? props.q.parts.value?.walked ?? null)
const cut = computed(() => total.value != null && all.value.length < total.value)
const to = (p) => tabTo(props.name, 'messages', route.query, { mpart: String(p.partition) })
const rowClick = makeRowClick(useRouter())
const said = computed(() => {
  if (find.value.trim()) return `${whole(list.value.length)} of ${cut.value ? `the ${whole(all.value.length)} holding the most` : plural(all.value.length, 'partition')}`
  return cut.value ? `The ${whole(all.value.length)} holding the most, of ${whole(total.value)}` : 'The fullest first, as the slowest group sees them'
})
</script>

<template>
  <QBoard shape="list">
    <section class="card b-main qp-card" :aria-label="`Partitions of ${name}`">
      <QTabs :tabs="tabs" current="partitions" label="Parts of this queue" />
      <QState v-if="q.partsError.value && !q.parts.value" title="Its partitions could not be read" failed :retry="q.refresh">{{ q.partsError.value }}</QState>
      <QState v-else-if="q.parts.value && !all.length" title="It has no partitions yet">The first push to a partition makes it. Name one for each thing that has to stay in order, like a customer or an order.</QState>
      <template v-else>
        <div class="fbar"><QFind v-model="find" label="Find a partition" mono slash /></div>
        <div v-if="!q.parts.value" class="list-s" aria-busy="true">
          <p class="lab qp"><span>Partition, the entity</span><span class="c-level" /><span class="r">Waiting</span><span class="r c-lease">Leased</span><span class="r">Oldest</span></p>
          <QSkelRows :rows="isPhone ? 11 : 14" line="qp" :cols="['56%', { w: '100%', cls: 'c-level' }, { r: 30 }, { r: 20, cls: 'c-lease' }, { r: 56 }]" :call="`GET /api/v1/resources/partitions?queue=${name}`" />
        </div>
        <div v-else class="list-s scroll" role="table" aria-label="Partitions" tabindex="-1">
          <div class="lab qp" role="row">
            <span role="columnheader">Partition, the entity</span><span class="c-level" role="columnheader"><span class="vh">Share of the most</span></span>
            <span role="columnheader" class="r" title="Not read yet by the slowest group">Waiting</span><span role="columnheader" class="r c-lease" title="Held by a worker now">Leased</span>
            <span role="columnheader" class="r" title="How old the oldest message not read is">Oldest</span>
          </div>
          <div v-for="p in more.shown.value" :key="p.id || p.partition" class="line click qp" role="row" @click="rowClick($event, to(p))">
            <span role="rowheader"><RouterLink class="open" :to="to(p)" title="Its messages"><QMid :text="String(p.partition)" /></RouterLink></span>
            <span class="c-level" role="cell"><span v-if="p.pending" class="level"><i :style="{ width: `${((p.pending || 0) / most) * 100}%` }" /></span></span>
            <span class="r" role="cell" :class="p.pending ? 'ink2' : 'ink3'">{{ short(p.pending) }}</span>
            <span class="r c-lease" role="cell" :class="p.processing ? 'ink2' : 'ink3'">{{ short(p.processing) }}</span>
            <span class="r" role="cell" :class="p.lagSeconds ? 'ink2' : 'ink3'">{{ p.lagSeconds ? span(p.lagSeconds) : '–' }}</span>
          </div>
          <p v-if="!list.length" class="none">{{ cut ? `None of the ${whole(all.length)} holding the most matches “${find.trim()}”.` : `No partition matches “${find.trim()}”.` }}</p>
          <QMore :more="more" noun="partitions" />
        </div>
        <div v-if="q.parts.value" class="card-f">
          <span>{{ said }}</span><button v-if="find.trim()" class="link" type="button" @click="find = ''">Show them all</button>
          <span class="grow" /><QApi class="qp-api" call="GET /api/v1/resources/partitions" :full="`GET /api/v1/resources/partitions?queue=${encodeURIComponent(name)}&limit=500`" />
        </div>
      </template>
    </section>
    <QueueSide :q="q" :name="name" />
  </QBoard>
</template>

<style>
.qp-card { container: parts / inline-size; }
.qp { grid-template-columns: minmax(0, 1fr) 160px 64px 60px 92px; }
@container parts (max-width: 760px) { .qp { grid-template-columns: minmax(0, 1fr) 96px 60px 88px; } .qp > .c-lease, .qp-api { display: none; } }
@container parts (max-width: 480px) { .qp { grid-template-columns: minmax(0, 1fr) 56px 84px; } .qp > .c-level { display: none; } }
</style>
