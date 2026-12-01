<script setup>
// One row of Workload: what needs you in it, how it changed, its line over
// the window against the one compared with, and what is inside it: a
// namespace's (or a task's) busiest queues, a queue's consumer groups.
import { computed } from 'vue'
import { measureOf, parts, rowName } from '@/console/workload/workloadViews'
import { MEASURE_WORDS, changeWords } from '@/console/workload/workloadTrend'
import { rate } from '@/console/words'
import QChart from '@/ui/QChart.vue'
import QDetail from '@/ui/QDetail.vue'
import QMid from '@/ui/QMid.vue'
import QRing from '@/ui/QRing.vue'
import QSkelRows from '@/ui/QSkelRows.vue'
import { plainValue } from '@/ui/chartMath'
import { percent, plural } from '@/ui/numbers'

const props = defineProps({
  w: { type: Object, required: true },       // useWorkloadPage()
  row: { type: Object, required: true },     // its row
  win: { type: Object, required: true },
  narrow: { type: Function, required: true },
})
const emit = defineEmits(['close', 'zoom'])
const w = props.w
const isQueue = computed(() => props.row.level === 'queue')
const listBy = computed(() => w.shownScope.value.listBy)
const name = computed(() => rowName(props.row, listBy.value))
const measure = computed(() => w.measureNow.value)
const words = computed(() => MEASURE_WORDS[measure.value])
const trend = computed(() => w.trendOf(props.row.key))
const queue = (q) => `/queues/${encodeURIComponent(q)}`

const says = computed(() => {
  const needs = w.found.value.needs.filter((f) => f.key === props.row.key)
  // Its name is the title already.
  const own = (text) => (text.startsWith(`\`${props.row.key}\`: `) ? text.slice(props.row.key.length + 4) : text)
  if (needs.length) return needs.slice(0, 3).map((f) => ({ needs: true, words: parts(`${own(f.text)} ${f.evidence || ''}`.trim()) }))
  const t = trend.value
  const said = t.then === null ? '' : changeWords({ measure: measure.value, now: t.now, then: t.then, words: w.against.value, inThe: w.words.value.inThe })
  return [{ words: parts(`${said || (t.now ? `${measureOf(measure.value).label} ${w.words.value.inThe}` : `${words.value.none} ${w.words.value.inThe}`)}.`) }]
})
const more = computed(() => w.found.value.needs.filter((f) => f.key === props.row.key).length - 3)
const facts = computed(() => {
  const r = props.row
  const perS = (n) => `${rate(n / Math.max(1, w.seconds.value))} a second`
  const out = [['Its share', r.reads ? `${percent(r.share)} of the reads` : 'no reads']]
  if (measure.value !== 'pop') out.push(['Delivered', perS(r.window.popMessages)])
  if (measure.value !== 'push') out.push(['Pushed', perS(r.window.pushMessages)])
  if (!isQueue.value) out.push(['Queues', plural(r.queues || 0, 'queue')])
  return out
})
const series = computed(() => w.linesOf(props.row.key))
const drawn = computed(() => trend.value.now > 0 || trend.value.then > 0)
const inside = computed(() => w.insideQueues.value)
const groups = computed(() => w.groups.value)
const dead = computed(() => props.row.now?.deadLetter || 0)
</script>

<template>
  <QDetail icon="workload" :title="name.text" :words="!name.mono" tall @close="emit('close')">
    <div class="d-scroll">
      <div class="d-b">
        <p v-for="(s, i) in says" :key="i" class="d-say"><QRing :grey="!s.needs" /><span><span v-for="(p, k) in s.words" :key="k" :class="{ 'mono code-in': p.mono }">{{ p.t }}</span></span></p>
        <p v-if="more > 0" class="d-why">And {{ more }} more, in Worth a look.</p>
        <dl class="dl"><template v-for="[k, v] in facts" :key="k"><dt>{{ k }}</dt><dd>{{ v }}</dd></template></dl>
      </div>

      <div v-if="drawn" class="d-blk chart-in">
        <p class="lab"><span>{{ measureOf(measure).label }}{{ measureOf(measure).rate ? ' a second' : '' }}</span></p>
        <div class="figs">
          <span class="fig"><i /><b>{{ rate(trend.now) }}</b> in this time</span>
          <span v-if="trend.then !== null" class="fig s2"><i /><b>{{ rate(trend.then) }}</b> {{ w.against.value.then }}</span>
        </div>
        <QChart :series="series" :from="win.from" :to="win.to" :live="win.live" :format="rate" :axis="plainValue" :label="`${name.text}: ${measureOf(measure).label.toLowerCase()}, ${win.long}`" @zoom="(a, b) => emit('zoom', a, b)" />
      </div>

      <div v-if="!isQueue" class="d-blk">
        <p class="lab we-q"><span>Its busiest queues</span><span class="r">{{ measureOf(measure).rate ? 'A second' : 'Now' }}</span></p>
        <QSkelRows v-if="!inside" :rows="4" line="we-q" :cols="['70%', { r: 34 }]" />
        <p v-else-if="inside.error" class="none" role="alert">They could not be read: {{ inside.error }}</p>
        <p v-else-if="!inside.rows.length" class="none">{{ words.none }} in any of them.</p>
        <RouterLink v-for="q in inside?.rows.slice(0, 6) || []" v-else :key="q.key" class="line we-q" :to="queue(q.key)"><QMid class="name" :text="q.key" /><span class="r ink2">{{ rate(q.rate) }}</span></RouterLink>
      </div>

      <div v-else class="d-blk">
        <p class="lab we-g"><span>Its consumer groups</span><span class="r">Waiting</span><span class="r">Oldest</span></p>
        <p v-if="!w.hasGroups.value && w.groupsError.value" class="none" role="alert">They could not be read: {{ w.groupsError.value }}</p>
        <QSkelRows v-else-if="!w.hasGroups.value || !groups" :rows="2" line="we-g" :cols="['60%', { r: 28 }, { r: 40 }]" />
        <p v-else-if="!groups.rows.length" class="none">No consumer group has read it.</p>
        <RouterLink v-for="g in groups?.rows || []" v-else :key="g.key" class="line we-g two" :to="{ path: queue(row.key), query: { tab: 'groups', group: g.key } }">
          <span class="two-l"><span class="name" :class="{ words: !g.mono }">{{ g.name }}</span><span class="sub"><QRing v-if="g.mark" />{{ [g.state, g.presence, g.kafka && 'Kafka'].filter(Boolean).join(', ') }}</span></span>
          <span class="r" :class="g.waiting === '0' ? 'ink3' : 'ink2'">{{ g.waiting }}</span>
          <span class="r" :class="g.oldest === '0 s' ? 'ink3' : g.mark ? 'ink' : 'ink2'">{{ g.oldest === '0 s' ? '–' : g.oldest }}</span>
        </RouterLink>
      </div>
    </div>
    <template #foot>
      <RouterLink v-if="!isQueue" class="btn second" :to="narrow(row.key)">Its queues</RouterLink>
      <template v-else>
        <RouterLink class="btn second" :to="queue(row.key)">Open the queue</RouterLink>
        <RouterLink v-if="dead" class="btn second" :to="{ path: '/queues', query: { view: 'dlq', queue: row.key } }">Its dead letters</RouterLink>
      </template>
    </template>
  </QDetail>
</template>

<style>
.we-q { grid-template-columns: minmax(0, 1fr) 72px; column-gap: 12px; }
.we-g { grid-template-columns: minmax(0, 1fr) 60px 76px; column-gap: 12px; }
.detail .line.we-g.two { min-height: 46px; }
</style>
