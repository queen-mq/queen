<script setup>
// This queue's timers, the next to fire first: each fires as a message of it.
// One opens beside the list, with the message it carries.
import { computed, ref } from 'vue'
import { fires, offWords } from '@/console/state/stateViews'
import { TIMERS } from '@/console/useQueuePage'
import { nowMs } from '@/console/useWindow'
import { useFrame } from '@/frame/useFrame'
import { isPhone } from '@/frame/useLayout'
import CancelTimer from '@/pages/timers/CancelTimer.vue'
import TimerDetail from '@/pages/timers/TimerDetail.vue'
import { shortWhen } from '@/console/when'
import QApi from '@/ui/QApi.vue'
import QBoard from '@/ui/QBoard.vue'
import QMid from '@/ui/QMid.vue'
import QRing from '@/ui/QRing.vue'
import QSkelRows from '@/ui/QSkelRows.vue'
import QState from '@/ui/QState.vue'
import QTabs from '@/ui/QTabs.vue'
import { plural, whole } from '@/ui/numbers'
import { useOpen } from '@/ui/useOpen'
import QueueSide from './QueueSide.vue'

const props = defineProps({
  q: { type: Object, required: true },
  name: { type: String, required: true },
  tabs: { type: Array, required: true },
})
const frame = useFrame()
const where = computed(() => frame.cluster.value.name)
const rows = computed(() => props.q.timers.value?.rows || [])
const more = computed(() => !!props.q.timers.value?.more)
// Paused is for now: what was read before stays.
const paused = computed(() => props.q.timersOff.value === 'paused')
const off = computed(() => (props.q.timersOff.value && !(paused.value && props.q.timers.value) ? offWords('timers', props.q.timersOff.value) : null))

// Its key is not in the address: a key can say whose it is.
const open = useOpen({ local: 'timer' }, () => rows.value.map((t) => t.key))
const picked = computed(() => rows.value.find((t) => t.key === open.key.value) || null)
const cancelling = ref(null)
function done({ timer, cancelled }) {
  props.q.readTimers()
  if (cancelled && open.key.value === timer.key) open.close()
}
</script>

<template>
  <QBoard shape="list">
    <section class="card b-main qt-card" :aria-label="`Timers of ${name}`">
      <QTabs :tabs="tabs" current="scheduled" label="Parts of this queue" />
      <QState v-if="off" :title="off.title" :retry="q.timersOff.value === 'gated' ? null : q.retryTimers">{{ off.text }}</QState>
      <QState v-else-if="q.timersError.value && !q.timers.value" title="Its timers could not be read" failed :retry="q.readTimers">{{ q.timersError.value }}</QState>
      <div v-else-if="!q.timers.value" class="list-s" aria-busy="true">
        <p v-if="!isPhone" class="lab top qt"><span>Fires</span><span>Timer</span><span class="c-part">Partition</span><span class="r">Tries</span></p>
        <QSkelRows v-if="isPhone" :rows="6" line="small-row" :cols="['70%', { r: 50 }, '40%', { r: 60 }]" :call="`GET /api/v1/timers/${name}`" />
        <QSkelRows v-else :rows="10" line="qt" :cols="['64%', '70%', { w: '60%', cls: 'c-part' }, { r: 12 }]" :call="`GET /api/v1/timers/${name}`" />
      </div>
      <QState v-else-if="!rows.length" title="Nothing is scheduled in this queue">A timer is a message for later: at its time it becomes a message of this queue, in order with the rest of its partition. An app schedules it, often in the same transaction as its other work.</QState>

      <div v-else class="list-s scroll" :role="isPhone ? undefined : 'table'" aria-label="Timers, the next to fire first" tabindex="-1">
        <template v-if="isPhone">
          <button v-for="t in rows" :key="t.id" class="line small-row" type="button" :data-key="t.key" :aria-current="open.is(t.key)" aria-haspopup="dialog" @click="open.toggle(t.key)">
            <QMid class="name" :text="t.key" /><span class="r ink2">{{ t.claimed ? 'firing' : fires(t.atMs, nowMs) }}</span>
            <span class="small-sub"><QRing v-if="t.lastError" /><span class="mono ink3 ell">{{ t.partition || 'Default' }}</span></span><span class="r ink3">{{ shortWhen(t.atMs) }}</span>
          </button>
        </template>
        <template v-else>
          <div class="lab top qt" role="row"><span role="columnheader">Fires</span><span role="columnheader">Timer</span><span role="columnheader" class="c-part">Partition</span><span role="columnheader" class="r" title="Deliveries that failed">Tries</span></div>
          <div v-for="t in rows" :key="t.id" class="line click qt" role="row" :data-key="t.key" :aria-current="open.is(t.key)" @click="open.toggle(t.key)">
            <span class="qt-at" role="cell"><span class="ink2 num">{{ t.claimed ? 'firing now' : fires(t.atMs, nowMs) }}</span><span class="ink3 num">{{ shortWhen(t.atMs) }}</span></span>
            <span role="rowheader"><button class="open" type="button" :aria-expanded="open.is(t.key)"><QMid :text="t.key" /></button></span>
            <span class="c-part" role="cell"><QMid class="name soft" :text="t.partition || 'Default'" /></span>
            <span class="r" role="cell" :class="t.lastError ? 'ink' : t.attempts ? 'ink2' : 'ink3'" :title="t.lastError || undefined"><QRing v-if="t.lastError" class="mark" />{{ whole(t.attempts) }}</span>
          </div>
        </template>
      </div>
      <div v-if="rows.length" class="card-f">
        <span v-if="more" :title="'The broker lists them by key, so a timer that fires sooner can be further down'">The first {{ whole(TIMERS) }} by key</span><span v-else>{{ plural(rows.length, 'timer') }}, the next to fire first</span>
        <span class="grow" /><QApi class="qt-api" call="GET /api/v1/timers/…" :full="`GET /api/v1/timers/${encodeURIComponent(name)}?limit=${TIMERS}`" />
      </div>
    </section>

    <QueueSide :q="q" :name="name" />
    <TimerDetail v-if="open.key.value && q.timers.value" here :timer="picked" @close="open.close()" @cancel="cancelling = $event" />
  </QBoard>

  <CancelTimer :timer="cancelling" :where="where" @close="cancelling = null" @done="done" />
</template>

<style>
.qt-card { container: timers / inline-size; }
.qt { grid-template-columns: 190px minmax(0, 1.3fr) minmax(0, 1fr) 48px; }
.qt-at { display: flex; flex-wrap: wrap; gap: 0 12px; height: 20px; line-height: 20px; overflow: hidden; }
@container timers (max-width: 720px) {
  .qt { grid-template-columns: 110px minmax(0, 1fr) 48px; }
  .qt > .c-part, .qt-api { display: none; }
}
</style>
