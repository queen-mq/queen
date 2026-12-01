<script setup>
// The timers of every queue, the next to fire first; a timer fires as a
// message of its queue. One opens beside the list. With none open, that
// column has how many each queue holds: a press lists only that queue's. The
// list stands still while you are on it.
import { computed, ref, watch } from 'vue'
import { useRouteState } from '@/composables/useRouteState'
import { fires, offWords } from '@/console/state/stateViews'
import { nowMs } from '@/console/useWindow'
import { ago, shortWhen } from '@/console/when'
import { isPhone, isStacked } from '@/frame/useLayout'
import CancelTimer from '@/pages/timers/CancelTimer.vue'
import TimerDetail from '@/pages/timers/TimerDetail.vue'
import QApi from '@/ui/QApi.vue'
import QBoard from '@/ui/QBoard.vue'
import QFind from '@/ui/QFind.vue'
import QIcon from '@/ui/QIcon.vue'
import QMid from '@/ui/QMid.vue'
import QMore from '@/ui/QMore.vue'
import QRing from '@/ui/QRing.vue'
import QSkelRows from '@/ui/QSkelRows.vue'
import QState from '@/ui/QState.vue'
import QTabs from '@/ui/QTabs.vue'
import { vFit } from '@/ui/fit'
import { useHold } from '@/ui/hold'
import { plural, short, whole } from '@/ui/numbers'
import { useMore } from '@/ui/rows'
import { makeSteady } from '@/ui/steady'
import { useOpen } from '@/ui/useOpen'

const props = defineProps({
  s: { type: Object, required: true },
  tabs: { type: Array, required: true },
  where: { type: String, default: '' },
})
const s = props.s
const timersOff = s.timersOff
const off = computed(() => (timersOff.value ? offWords('timers', timersOff.value) : null))
const queue = ref('')
const find = ref('')
useRouteState({ tq: queue })

// ---- the list ----
const all = computed(() => s.timerList.value?.rows || [])
const { shown: still, on: hold, sync } = useHold(all)
const list = computed(() => {
  const t = find.value.trim().toLowerCase()
  return still.value.filter((x) => (!queue.value || x.queue === queue.value) && (!t || x.key.toLowerCase().includes(t) || x.queue.toLowerCase().includes(t) || x.partition.toLowerCase().includes(t)))
})
const more = useMore(list, () => `${find.value}|${queue.value}`, { wide: 100 })
const rows = computed(() => more.shown.value.map((t) => ({ ...t, id: `t${t.id}` })))
const box = ref(null)
watch([find, queue], () => { if (box.value) box.value.scrollTop = 0 })

// ---- by queue ----
const steady = makeSteady()
const perQueue = computed(() => steady([...(s.timerList.value?.perQueue || new Map())].map(([name, n]) => ({ name, n })).sort((a, b) => b.n - a.n || (a.name < b.name ? -1 : 1)), (q) => q.name))
const most = computed(() => Math.max(1, ...perQueue.value.map((q) => q.n)))
const allQueues = ref(false)
const out = ref({})
const shownQueues = computed(() => (isStacked.value && !allQueues.value ? perQueue.value.slice(0, 6) : perQueue.value))
const left = computed(() => (allQueues.value ? 0 : perQueue.value.length - shownQueues.value.length + (out.value.q || 0)))

// ---- what was not read ----
const cut = computed(() => (s.sweep.value?.results || []).filter((r) => r.truncated).map((r) => r.queue))
const failed = computed(() => s.timerList.value?.failed || [])
const notes = computed(() => {
  const x = s.sweep.value
  const o = []
  if (cut.value.length) o.push(cut.value.length === 1 ? `${cut.value[0]} has more than 100: only its first 100 by key are here.` : `${plural(cut.value.length, 'queue')} have more than 100 each: only their first 100 by key are here.`)
  if (x?.one && x.complete === false) o.push('The broker stopped counting at 200,000 timers.')
  if (x && !x.one && x.read < x.total) o.push(`Only the first ${plural(x.read, 'queue')} by name, of ${whole(x.total)}, were read.`)
  if (failed.value.length) o.push(`${failed.value[0].queue}${failed.value.length > 1 ? ` and ${whole(failed.value.length - 1)} more` : ''} could not be read: ${failed.value[0].error}`)
  return o
})
const call = computed(() => (s.sweep.value && !s.sweep.value.one ? 'GET /api/v1/timers/{queue}' : 'GET /api/v1/timers'))
const said = computed(() => {
  const n = s.timerList.value?.count ?? 0
  return queue.value || find.value.trim() ? `${whole(list.value.length)} of ${plural(n, 'timer')}` : 'The next to fire first'
})

// ---- the open one ----
const open = useOpen({ local: 'state' }, () => rows.value.map((t) => t.id))
const picked = computed(() => all.value.find((t) => `t${t.id}` === open.key.value) || null)
const cancelling = ref(null)
async function done({ timer, cancelled }) {
  if (cancelled && open.key.value === `t${timer.id}`) open.close()
  await s.rereadQueue(timer.queue)
  if (cancelled) sync()
}
</script>

<template>
  <QBoard shape="list">
    <section class="card b-main st-card" aria-label="Timers">
      <QTabs :tabs="tabs" current="timers" label="What is kept" />
      <QState v-if="off" :title="off.title" :retry="timersOff === 'gated' ? null : s.retryTimers">{{ off.text }}</QState>
      <QState v-else-if="!s.timerList.value && s.sweepError.value && !s.sweeping.value" title="The timers could not be read" failed :retry="s.retryTimers">{{ s.sweepError.value }}</QState>
      <template v-else-if="!s.timerList.value">
        <div class="list-s" aria-busy="true">
          <p v-if="!isPhone" class="lab top st"><span>Fires</span><span>Timer, and its queue</span><span class="c-part">Partition</span><span class="r">Tries</span></p>
          <QSkelRows v-if="isPhone" :rows="5" line="small-row" :cols="['70%', { r: 50 }, '50%', { r: 60 }]" call="GET /api/v1/timers" />
          <QSkelRows v-else :rows="isStacked ? 6 : 12" line="st" :cols="['64%', '70%', { w: '60%', cls: 'c-part' }, { r: 12 }]" call="GET /api/v1/timers" />
        </div>
        <!-- an older broker is read queue by queue -->
        <div v-if="s.sweeping.value && s.sweepTotal.value" class="card-f"><span role="status">Read {{ whole(s.sweepDone.value) }} of {{ plural(s.sweepTotal.value, 'queue') }}</span></div>
      </template>
      <QState v-else-if="!all.length && !failed.length" title="No timer is waiting">A timer is a message for later. At its time it becomes a message of its queue, in order with the rest of its partition. Apps schedule and cancel them, often in a transaction with their other work.</QState>

      <template v-else>
        <div class="fbar">
          <QFind v-model="find" label="Find a timer, a queue or a partition" :placeholder="isPhone ? 'Find a timer' : 'Find a timer, a queue or a partition'" slash />
          <button v-if="queue" class="pick within" type="button" title="Show every queue" :aria-label="`Only ${queue}. Show every queue`" @click="queue = ''"><QMid class="mono" :text="queue" /><QIcon name="close" sm /></button>
        </div>
        <div ref="box" class="list-s scroll" :role="isPhone ? undefined : 'table'" aria-label="Timers, the next to fire first" tabindex="-1" v-bind="hold">
          <template v-if="isPhone">
            <button v-for="t in rows" :key="t.id" class="line small-row" type="button" :data-key="t.id" :aria-current="open.is(t.id)" aria-haspopup="dialog" @click="open.toggle(t.id)">
              <QMid class="name" :text="t.key" /><span class="r ink2">{{ t.claimed ? 'firing' : fires(t.atMs, nowMs) }}</span>
              <span class="small-sub"><QRing v-if="t.lastError" /><span class="mono ink3 ell">{{ t.queue }}</span></span><span class="r ink3">{{ shortWhen(t.atMs) }}</span>
            </button>
          </template>
          <template v-else>
            <div class="lab st" role="row"><span role="columnheader">Fires</span><span role="columnheader">Timer, and its queue</span><span role="columnheader" class="c-part">Partition</span><span role="columnheader" class="r" title="Deliveries that failed">Tries</span></div>
            <div v-for="t in rows" :key="t.id" class="line click st" role="row" :data-key="t.id" :aria-current="open.is(t.id)" @click="open.toggle(t.id)">
              <span class="two-l" role="cell"><span class="ink2 num">{{ t.claimed ? 'firing now' : fires(t.atMs, nowMs) }}</span><span class="sub num">{{ shortWhen(t.atMs) }}</span></span>
              <span class="two-l" role="rowheader"><button class="open" type="button" :aria-expanded="open.is(t.id)"><QMid :text="t.key" /></button><span class="sub"><QMid class="mono st-q" :text="t.queue" /></span></span>
              <span class="c-part" role="cell"><QMid class="name soft" :text="t.partition || 'Default'" /></span>
              <span class="r" role="cell" :class="t.lastError ? 'ink' : t.attempts ? 'ink2' : 'ink3'" :title="t.lastError || undefined"><QRing v-if="t.lastError" class="mark" />{{ whole(t.attempts) }}</span>
            </div>
          </template>
          <p v-if="!list.length" class="none">{{ find.trim() ? `No timer that was read matches “${find.trim()}”.` : 'No timer of this queue was read.' }}</p>
          <QMore :more="more" noun="timers" />
          <p v-for="n in notes" :key="n" class="none st-note">{{ n }}</p>
        </div>
        <div class="card-f">
          <template v-if="s.sweepError.value"><QRing /><span class="ink2">The last read failed. These are from {{ ago(s.sweep.value.at) }}.</span></template>
          <template v-else><span>{{ said }}</span><button v-if="queue || find.trim()" class="link" type="button" @click="queue = ''; find = ''">Show every timer</button></template>
          <span class="grow" /><QApi class="st-api" :call="call" />
        </div>
      </template>
    </section>

    <div class="b-side">
      <section class="card under" aria-labelledby="st-by">
        <div class="card-h"><QIcon name="queues" /><h2 id="st-by" class="t-title">By queue</h2><span v-if="s.timerList.value" class="count">{{ whole(perQueue.length) }}</span><span class="grow" /><span class="meta">timers</span></div>
        <p v-if="off" class="none">{{ timersOff === 'paused' ? 'They can’t be read now.' : 'There are none here.' }}</p>
        <p v-else-if="!s.timerList.value && s.sweepError.value && !s.sweeping.value" class="none">They could not be read.</p>
        <div v-else-if="!s.timerList.value" class="list-b" aria-busy="true"><QSkelRows :rows="isStacked ? 4 : 8" line="bar-row" bare :cols="['70%', { r: 30 }, { w: '100%', cls: 'level' }]" /></div>
        <p v-else-if="!perQueue.length" class="none">No queue has any now.</p>
        <div v-else :key="String(allQueues)" v-fit="(o) => { out = o }" :class="allQueues && !isStacked ? 'list-s scroll' : 'list-b'">
          <button v-for="q in shownQueues" :key="q.name" class="line bare bar-row" type="button" data-kind="q" :aria-pressed="queue === q.name" :title="queue === q.name ? 'Show every queue' : 'Show only its timers'" @click="queue = queue === q.name ? '' : q.name">
            <QMid class="name" :class="{ soft: queue && queue !== q.name }" :text="q.name" /><span class="r ink2">{{ short(q.n) }}</span><span class="level"><i :style="{ width: `${(q.n / most) * 100}%` }" /></span>
          </button>
        </div>
        <div v-if="perQueue.length" class="card-f"><span>A click filters the list</span><span class="grow" /><button v-if="left > 0" class="link" type="button" @click="allQueues = true">{{ whole(left) }} more <QIcon name="right" sm /></button></div>
      </section>
    </div>

    <TimerDetail v-if="open.key.value && s.timerList.value" :timer="picked" @close="open.close()" @cancel="cancelling = $event" />
  </QBoard>

  <CancelTimer :timer="cancelling" :where="where" @close="cancelling = null" @done="done" />
</template>

<style>
.st-card { container: alltimers / inline-size; }
.st { grid-template-columns: 124px minmax(0, 1.5fr) minmax(0, 1fr) 48px; }
.line.st { min-height: 50px; }
.st-q { font-size: inherit; }
.none.st-note { padding-top: 10px; padding-bottom: 6px; color: var(--ink3); }
@container alltimers (max-width: 700px) { .st { grid-template-columns: 112px minmax(0, 1fr) 48px; } .st > .c-part, .st-api { display: none; } }
</style>
