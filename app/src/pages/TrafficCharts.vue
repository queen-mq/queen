<script setup>
// The three charts of the Overview and of a queue's page, the same for both:
// what comes in and is acked, what waits, and how long a message waits from
// its push to its read. Each says the number it ends on. A queue's page also
// draws the acks that failed, when some did. The lines come from
// console/trafficCharts.js.
import { computed } from 'vue'
import QChart from '@/ui/QChart.vue'
import QIcon from '@/ui/QIcon.vue'
import QRing from '@/ui/QRing.vue'
import QSkel from '@/ui/QSkel.vue'
import QState from '@/ui/QState.vue'
import { partialText, withoutText } from '@/composables/usePartial'
import { plainValue } from '@/ui/chartMath'
import { plural, wait, whole } from '@/ui/numbers'
import { rate } from '@/console/words'

const props = defineProps({
  charts: { type: Object, required: true },
  win: { type: Object, required: true },
  loading: { type: Boolean, default: false },
  error: { type: String, default: '' },
  waiting: { type: Number, default: null },     // what waits now
  queues: { type: Number, default: null },      // in how many queues; null on a queue's own page
  trafficTo: { type: [String, Object], default: null },
  fails: { type: Boolean, default: false },     // also the acks that failed, when some did
  full: { type: Boolean, default: false },      // Traffic and Delay open on the whole screen: emits `full`
})
const emit = defineEmits(['zoom', 'retry', 'full'])

const during = computed(() => (props.win.custom ? 'in that time' : `in the ${props.win.long.replace(', live', '')}`))
const failing = computed(() => props.fails && !!props.charts.failed)
const traffic = computed(() => [
  { id: 'in', label: 'a second in', points: props.charts.pushed },
  { id: 'acked', label: 'acked', points: props.charts.acked, second: true },
  ...(failing.value ? [{ id: 'failed', label: 'acks failed', points: props.charts.failed, second: true, dashed: true }] : []),
])
const waits = computed(() => [{ id: 'waiting', label: 'waiting', points: props.charts.waiting }])
// 12-03, her pick: the slowest read of each minute, the average under it as
// the second line (console/trafficCharts.js); with no slowest read, the average alone
const slow = computed(() => !!props.charts.slowest?.length)
const delay = computed(() => (slow.value
  ? [{ id: 'slowest', label: 'the slowest read', points: props.charts.slowest }, { id: 'delay', label: 'on average', points: props.charts.delay, second: true }]
  : [{ id: 'delay', label: 'from push to read', points: props.charts.delay }]))
const unit = computed(() => props.charts.delayUnit)
const inUnit = (v) => wait(v * unit.value.ms)
// The least its scale reaches: a few messages on their way through are no
// peak. Every queue together has more of them than one.
const leastWaiting = computed(() => (props.queues == null ? 4 : 100))
const zoom = (a, b) => emit('zoom', a, b)
</script>

<template>
  <section class="card chart" aria-labelledby="c-traffic">
    <div class="card-h">
      <QIcon name="workload" />
      <h2 id="c-traffic" class="t-title">
        <RouterLink v-if="trafficTo" class="tlink" :to="trafficTo" title="Traffic by namespace, in Workload">Traffic<QIcon name="right" sm /></RouterLink>
        <template v-else>Traffic</template>
      </h2>
      <span v-if="charts.missing.length || full" class="grow" />
      <span v-if="charts.missing.length" class="meta ell" :title="partialText(charts.missing)"><QRing class="mark" />{{ withoutText(charts.missing) }}</span>
      <button v-if="full" class="iconbtn tc-whole" type="button" title="Every namespace’s traffic, and every queue’s, on the whole screen" aria-label="Every namespace’s traffic, and every queue’s, on the whole screen" @click="emit('full', 'traffic')"><QIcon name="wide" /></button>
    </div>
    <QState v-if="error" title="The history could not be read" failed :retry="() => emit('retry')">{{ error }}</QState>
    <div v-else class="card-b">
      <div class="figs">
        <template v-if="loading"><QSkel :w="150" /></template>
        <template v-else>
          <span class="fig"><i /><b>{{ rate(charts.pushedNow) }}</b> a second in</span>
          <span class="fig s2"><i /><b>{{ rate(charts.ackedNow) }}</b> acked<template v-if="!win.live && !failing">, on average</template></span>
          <span v-if="failing" class="fig dashed" title="Acks that said the work failed, a second"><i /><b>{{ rate(charts.failedNow) }}</b> failed</span>
        </template>
      </div>
      <QChart
        :series="traffic" :from="win.from" :to="win.to" :live="win.live" :loading="loading" :format="rate" :axis="plainValue" :label="`Messages in${failing ? ', acked, and acks that failed,' : ' and acked'} a second, ${win.long}`"
        :empty="`Nothing came in or was acked ${during}`" @zoom="zoom"
      />
    </div>
  </section>

  <section class="card chart" aria-labelledby="c-waiting">
    <div class="card-h"><QIcon name="queues" /><h2 id="c-waiting" class="t-title">Waiting</h2></div>
    <QState v-if="error" title="The history could not be read" failed />
    <div v-else class="card-b">
      <div class="figs">
        <template v-if="loading"><QSkel :w="120" /></template>
        <span v-else-if="win.live" class="fig"><i /><b>{{ whole(waiting) }}</b> {{ queues == null ? 'waiting now' : waiting ? `in ${plural(queues, 'queue')}` : 'in every queue' }}</span>
        <span v-else class="fig"><i /><b>{{ whole(charts.waitingMost) }}</b> at most</span>
      </div>
      <QChart
        :series="waits" :from="win.from" :to="win.to" :live="win.live" :loading="loading" :min="leastWaiting" :format="whole" :axis="plainValue" :label="`Messages waiting, ${win.long}`"
        :empty="`No count was kept ${during}`" @zoom="zoom"
      />
    </div>
  </section>

  <section class="card chart under low" aria-labelledby="c-delay">
    <div class="card-h">
      <QIcon name="clock" /><h2 id="c-delay" class="t-title">Delay</h2>
      <span v-if="!loading && charts.delay.length" class="meta">{{ unit.long }}</span>
      <template v-if="full">
        <span class="grow" />
        <button class="iconbtn tc-whole" type="button" title="Every namespace’s delay, and every queue’s, on the whole screen" aria-label="Every namespace’s delay, and every queue’s, on the whole screen" @click="emit('full', 'delay')"><QIcon name="wide" /></button>
      </template>
    </div>
    <QState v-if="error" title="The history could not be read" failed />
    <div v-else class="card-b">
      <div class="figs">
        <template v-if="loading"><QSkel :w="170" /></template>
        <template v-else-if="charts.delayNow != null && slow && charts.slowestNow != null">
          <span class="fig" title="How long the oldest message read had waited since its push; a message read again counts from its first push"><i /><b>{{ wait(charts.slowestNow) }}</b> the slowest read</span>
          <span class="fig s2"><i /><b>{{ wait(charts.delayNow) }}</b> on average</span>
        </template>
        <span v-else-if="charts.delayNow != null" class="fig"><i /><b>{{ wait(charts.delayNow) }}</b> from push to read, on average</span>
        <span v-else>from push to read</span>
      </div>
      <QChart
        :series="delay" :from="win.from" :to="win.to" :live="win.live" :loading="loading" :format="inUnit" :axis="plainValue" :label="`${slow ? 'The slowest read, and the average' : 'Average'} time from push to read, ${win.long}`"
        :empty="`Nothing was read ${during}`" @zoom="zoom"
      />
    </div>
  </section>
</template>

<style>
.tc-whole { margin: -6px -6px -6px 0; }
</style>
