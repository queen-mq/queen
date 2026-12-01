<script setup>
// Beside the lists of a queue's page: what it holds, and its traffic.
import { computed } from 'vue'
import { useWindow } from '@/console/useWindow'
import { rate } from '@/console/words'
import QChart from '@/ui/QChart.vue'
import QIcon from '@/ui/QIcon.vue'
import QRing from '@/ui/QRing.vue'
import QSkel from '@/ui/QSkel.vue'
import QState from '@/ui/QState.vue'
import { partialText, withoutText } from '@/composables/usePartial'
import { plainValue } from '@/ui/chartMath'
import QueueFacts from './QueueFacts.vue'

const props = defineProps({
  q: { type: Object, required: true },
  name: { type: String, required: true },
})
const { win, range } = useWindow()
const c = computed(() => props.q.charts.value)
const loading = computed(() => props.q.chartsLoading.value)
const series = computed(() => [
  { id: 'in', label: 'a second in', points: c.value.pushed },
  { id: 'acked', label: 'acked', points: c.value.acked },
])
</script>

<template>
  <div class="b-side top">
    <QueueFacts :q="q" :name="name" tight />
    <section class="card chart under qs-chart" aria-labelledby="qs-traffic">
      <div class="card-h"><QIcon name="workload" /><h2 id="qs-traffic" class="t-title">Traffic</h2><template v-if="c.missing.length"><span class="grow" /><span class="meta ell" :title="partialText(c.missing)"><QRing class="mark" />{{ withoutText(c.missing) }}</span></template></div>
      <QState v-if="q.chartsError.value" title="The history could not be read" failed :retry="q.refresh">{{ q.chartsError.value }}</QState>
      <div v-else class="card-b">
        <div class="figs">
          <QSkel v-if="loading" :w="150" />
          <template v-else>
            <span class="fig"><i /><b>{{ rate(c.pushedNow) }}</b> a second in</span>
            <span class="fig s2"><i /><b>{{ rate(c.ackedNow) }}</b> acked</span>
          </template>
        </div>
        <QChart
          :series="series" :from="win.from" :to="win.to" :live="win.live" :loading="loading" :format="rate" :axis="plainValue"
          :label="`Messages in and acked a second, ${win.long}`" empty="Nothing came in or was acked" @zoom="range"
        />
      </div>
    </section>
  </div>
</template>

<style>
@media (min-width: 1180px) {
  .qs-chart .chart-box { min-height: 90px; }
  .qs-chart > .card-b { padding-bottom: 14px; }
}
@media (max-width: 1179.98px) { .qs-chart .chart-box { flex: none; height: 190px; } }
</style>
