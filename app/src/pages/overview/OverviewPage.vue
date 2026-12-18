<script setup>
// The Overview: does anything need you? One screen that never moves. Its first
// card opens with the nodes (12-03, her design): "Cluster is up" while the
// health score's cluster, capacity and data at risk are, with three checks,
// and since 12-07 (her sketch) the cluster's traffic beside them, all in one
// filled card; then its list, always full, down to the window's bottom: the
// queues that need you, a name and one fact each; then what is behind and
// catching up on its own, then the busiest queues, as many rows as fit.
// Beside it, what the cluster holds, and under that how long a message waits
// to be read, whose legend also says what waits.
import { computed, ref } from 'vue'
import { RouterLink, useRoute, useRouter } from 'vue-router'
import PageHead from '@/frame/PageHead.vue'
import { useFrame } from '@/frame/useFrame'
import { isStacked } from '@/frame/useLayout'
import QBoard from '@/ui/QBoard.vue'
import QChartsPanel from '@/ui/QChartsPanel.vue'
import QIcon from '@/ui/QIcon.vue'
import QMid from '@/ui/QMid.vue'
import QNumbers from '@/ui/QNumbers.vue'
import QRing from '@/ui/QRing.vue'
import QSeg from '@/ui/QSeg.vue'
import QSkel from '@/ui/QSkel.vue'
import QSkelRows from '@/ui/QSkelRows.vue'
import QSpark from '@/ui/QSpark.vue'
import QState from '@/ui/QState.vue'
import TrafficCharts from '@/pages/TrafficCharts.vue'
import { vFit } from '@/ui/fit'
import { plural, wait, whole } from '@/ui/numbers'
import { plainValue } from '@/ui/chartMath'
import { closeField, useOpen } from '@/ui/useOpen'
import { rate } from '@/console/words'
import { overviewTop } from '@/console/overviewRows'
import { WHOLE_CHARTS } from '@/console/overviewSections'
import { useWindow } from '@/console/useWindow'
import { useOverview } from '@/console/useOverview'
import { useInside } from '@/console/useInside'

const { win, range } = useWindow()
const frame = useFrame()
// Traffic or Delay on the whole screen (?charts=traffic|delay): opening it is
// a step Back undoes; closing it keeps what was picked inside (useOpen).
const route = useRoute()
const router = useRouter()
const fullOpen = useOpen('charts', () => [])
const fullChart = computed(() => (WHOLE_CHARTS.includes(fullOpen.key.value) ? fullOpen.key.value : null))
const closeFull = () => closeField(route, router, 'charts')
const ov = useOverview(win, frame, { full: fullChart })
const inside = useInside()

const holds = computed(() => {
  const [a, b, c] = ov.holds.value
  return [a, b, [...c, ...inside.value]]
})

// ---- the list ----
const out = ref({})          // rows that did not fit, by kind (ui/fit.js)
const MANY = 6               // rows of each kind when the page scrolls
const catching = computed(() => (isStacked.value ? ov.catching.value.slice(0, MANY) : ov.catching.value.slice(0, 20)))
const busy = computed(() => (isStacked.value ? ov.busy.value.slice(0, MANY) : ov.busy.value.slice(0, 20)))
// ---- Traffic or Delay, on the whole screen: a section for each namespace ----
const FULL_CHOICES = [{ value: 'traffic', label: 'Traffic' }, { value: 'delay', label: 'Delay' }]
const full = computed(() => {
  const chart = fullChart.value
  const e = ov.fullCharts.value
  if (!chart || !e) return { sections: null }
  if (e.error) return { sections: [], error: e.error }
  const traffic = chart === 'traffic'
  const nsName = (k) => (k ? { text: k, mono: true } : { text: 'No namespace', mono: false })
  const during = win.value.custom ? 'in that time' : `in the ${win.value.long.replace(', live', '')}`
  const none = traffic ? 'Nothing came in or was acked' : 'Nothing was read'
  const nothingIn = (names, one, many) => (names.length <= 4 ? `${none} in ${names.join(', ')}.` : `${none} in ${whole(names.length)} more ${names.length === 1 ? one : many}.`)
  const what = traffic ? 'messages in and acked a second' : 'average time from push to read'
  return {
    sections: e.sections.map((s) => {
      const n = nsName(s.key)
      return {
        key: s.key, name: n.text, mono: n.mono, to: { path: '/workload', query: { wkey: s.key } }, note: plural(s.queues, 'queue'),
        figures: traffic
          ? [{ value: rate(s.in), words: 'a second in, on average' }, { value: rate(s.acked), words: 'acked', s2: true }]
          : [{ value: wait(s.delay), words: 'from push to read, on average' }],
        series: s.series, label: `${n.text}: ${what}, ${win.value.long}`,
        charts: s.charts.map((c) => ({
          key: c.key, name: c.key, mono: true, to: `/queues/${encodeURIComponent(c.key)}`, series: c.series, label: `${c.key}: ${what}, ${win.value.long}`,
          // the number alone: its section says what it counts
          figure: traffic
            ? { value: rate(c.in), title: `${rate(c.in)} a second in, ${rate(c.acked)} acked, on average` }
            : { value: wait(c.delay), title: `${wait(c.delay)} from push to read, on average` },
        })),
        after: s.quiet.length ? nothingIn(s.quiet, 'queue', 'queues') : '',
      }
    }),
    after: e.idle.length && e.sections.length ? nothingIn(e.idle.map((k) => nsName(k).text), 'namespace', 'namespaces') : '',
    none: `${none} ${during}.`,
    format: traffic ? rate : wait,
    axis: traffic ? plainValue : (v) => (v ? wait(v) : '0'),
  }
})

const facts = computed(() => [
  { value: ov.ready.value ? whole(ov.total.value) : null, label: ov.total.value === 1 ? 'queue' : 'queues', to: '/queues' },
  { value: ov.partitions.value != null ? whole(ov.partitions.value) : null, label: ov.partitions.value === 1 ? 'partition' : 'partitions', to: '/queues' },
].filter((f) => f.value !== null || !ov.settled.value))
// The nodes, at the top (12-03, her design; console/overviewRows.js overviewTop):
// from the health score; without one, once the first reads are over, from the
// console's own reading of the nodes. With neither, the card's plain title.
const top = computed(() => {
  if (!ov.ready.value || ov.error.value) return null
  const health = frame.health?.value || null
  const cell = frame.cell.value
  return overviewTop(health, { system: frame.system.value, cell: !health && ov.settled.value && cell.status ? cell.issues : null, canOperate: frame.canOperate.value, cluster: frame.catalogNeeds.value })
})
const plain = computed(() => !!ov.error.value || (ov.ready.value && ov.settled.value && !top.value))
// 12-03, her pick A: each check is a cell that opens where it is explained, an
// operator's: its own place when it needs you, else Cluster's health
const checks = computed(() => (top.value?.checks || []).map((c) => ({
  ...c,
  go: c.to || (frame.canOperate.value ? (frame.health?.value ? { path: '/cluster', query: { tab: 'health' } } : '/cluster') : null),
})))
// The queues that need you have their own label under the nodes: "2 queues need you"
const needsLabel = computed(() => {
  const n = ov.needTotal.value
  if (!ov.needs.value.every((x) => x.queue)) return 'What needs you'
  return n === 1 ? 'A queue needs you' : `${whole(n)} queues need you`
})
const moreNeeds = computed(() => ov.moreNeeds.value + (out.value.need || 0))
const moreCatching = computed(() => ov.catching.value.length - catching.value.length + (out.value.catch || 0))
const perS = (v) => (v == null ? '–' : v > 0 && v < 0.01 ? '<0.01' : rate(v))
// trial 12-02: what explains a row, under its fact, as before the quieter pass.
// A queue's failing acks: its first sentence says the fact again, so it is left out.
const whyOf = (n) => (n.state === 'Failing' && n.queue ? n.more.slice(1) : n.more).filter(Boolean).join(' ')
</script>

<template>
  <PageHead icon="overview" title="Overview" :answer="ov.answer.value" :facts="facts" />

  <QBoard shape="charts" class="one-chart">
    <section class="card b-main" aria-labelledby="ov-list">
      <!-- 12-07, her sketch: the verdict, its checks and the traffic in one filled card -->
      <div class="ov-hero">
        <div class="ov-hero-l">
          <div class="card-h" :class="{ big: !plain }">
            <QIcon v-if="plain" name="needs" />
            <h2 id="ov-list" class="t-title"><template v-if="plain">What needs you</template><template v-else-if="top">{{ top.title }}</template><QSkel v-else :w="220" :h="18" /></h2>
          </div>
          <div v-if="!plain" class="ok-checks" :aria-busy="top ? null : 'true'">
            <template v-if="top">
              <component :is="c.go ? RouterLink : 'div'" v-for="c in checks" :key="c.id" class="ok-check" :class="c.tone" :to="c.go || undefined" :draggable="c.go ? 'false' : undefined">
                <QRing :grey="c.tone !== 'needs'" />
                <span class="ok-w">
                  <b>{{ c.name }}</b>
                  <i v-if="c.fact">{{ c.fact }}</i>
                  <span v-if="c.act" class="ok-a"><span class="btn primary">{{ c.act }}</span></span>
                </span>
              </component>
            </template>
            <template v-else>
              <div v-for="k in 3" :key="k" class="ok-check"><QSkel class="ok-sk" :w="11" :h="11" /><span class="ok-w"><b><QSkel :w="130" :h="9" /></b><i><QSkel :w="180" :h="9" /></i></span></div>
            </template>
          </div>
        </div>
        <div class="ov-hero-r">
          <TrafficCharts bare :charts="ov.charts.value" :win="win" :loading="ov.chartsLoading.value" :error="ov.chartsError.value" @zoom="range" @retry="ov.refresh" />
        </div>
      </div>

      <QState v-if="ov.error.value" :title="ov.error.value.title" failed :retry="ov.refresh" :busy="ov.loading.value">{{ ov.error.value.text }}</QState>

      <div v-else-if="!ov.ready.value" class="list-b ov-list" aria-busy="true">
        <p class="lab ov-busy"><span><QSkel :w="60" :h="8" /></span></p>
        <QSkelRows :rows="isStacked ? 10 : 7" line="ov-busy" :cols="['64%', { r: 30 }, { r: 30 }, { r: 34 }, '100%']" />
      </div>

      <QState v-else-if="!ov.total.value" title="There are no queues yet">
        The first push makes its queue, with the default options. To choose them, make the queue first.
        <template #act>
          <RouterLink v-if="frame.can('queueAdmin')" class="btn second" :to="{ path: '/queues', query: { do: 'new' } }">New queue</RouterLink>
          <RouterLink v-if="frame.can('produce')" class="btn second" :to="{ path: '/queues', query: { view: 'messages', do: 'push' } }">Push a message</RouterLink>
        </template>
      </QState>

      <div v-else v-fit="(o) => { out = o }" class="list-b ov-list">
        <p v-if="ov.needs.value.length" class="lab"><span>{{ needsLabel }}</span></p>
        <div
          v-for="n in ov.needs.value" :key="n.key" class="need" data-kind="need" :title="[n.state, ...n.more].filter(Boolean).join('\n')"
          @pointerenter="ov.explain(n)" @focusin="ov.explain(n)"
        >
          <QRing />
          <span class="need-w">
            <span class="need-n" :class="{ words: !n.queue }"><span class="need-s">{{ n.state }}</span><QMid v-if="n.queue" :text="n.name" no-tip /><template v-else>{{ n.name }}</template></span>
            <span class="need-f">{{ n.fact }}</span>
            <span v-if="whyOf(n)" class="need-y">{{ whyOf(n) }}</span>
            <!-- 12-02, her ask: the buttons of 2.11's alerts, the first the main one -->
            <span v-if="n.actions?.length" class="need-a">
              <RouterLink v-for="(a, k) in n.actions" :key="k" class="btn" :class="k === 0 ? 'primary' : 'second'" :to="a.to">{{ a.label }}</RouterLink>
            </span>
          </span>
          <QSpark v-if="n.spark && n.spark.values.length > 1" class="opt" :values="n.spark.values" :height="28" :label="`${n.spark.caption}: now ${whole(n.spark.values[n.spark.values.length - 1])}`" />
          <span v-else-if="n.coming" class="need-wait opt" aria-busy="true"><QSkel w="100%" :h="2" /></span>
        </div>

        <p v-if="catching.length" class="lab apart"><span>Catching up on their own</span></p>
        <RouterLink v-for="c in catching" :key="c.key" class="line ov-catch" data-kind="catch" :to="c.to">
          <QMid class="name" :text="c.queue" />
          <span class="r ink2">{{ c.waiting }}</span>
          <span class="r ink3">{{ c.eta }}</span>
        </RouterLink>

        <template v-if="busy.length">
          <p class="lab ov-busy apart">
            <span>Busiest queues</span><span class="r">In /s</span><span class="r opt">Out /s</span><span class="r">Waiting</span><span class="opt">In, last hour</span>
          </p>
          <RouterLink v-for="b in busy" :key="b.key" class="line ov-busy" data-kind="busy" :to="b.to">
            <QMid class="name" :text="b.queue" />
            <span class="r ink2">{{ perS(b.inS) }}</span>
            <span class="r ink2 opt">{{ perS(b.outS) }}</span>
            <span class="r" :class="b.pending ? 'ink2' : 'ink3'">{{ whole(b.pending) }}</span>
            <QSpark class="opt" :values="b.line" :height="20" />
          </RouterLink>
        </template>
      </div>

      <div v-if="ov.ready.value && ov.total.value" class="card-f">
        <RouterLink v-if="moreNeeds" class="link" :to="{ path: '/queues', query: { show: 'needs' } }">{{ whole(moreNeeds) }} more {{ moreNeeds === 1 ? 'needs' : 'need' }} you <QIcon name="right" sm /></RouterLink>
        <span v-if="moreNeeds" class="grow" />
        <RouterLink v-if="moreCatching" class="link" :to="{ path: '/queues', query: { show: 'waiting' } }">{{ whole(moreCatching) }} behind, catching up on {{ moreCatching === 1 ? 'its' : 'their' }} own <QIcon name="right" sm /></RouterLink>
        <RouterLink v-else class="link" to="/queues">All {{ ov.total.value > 1 ? `${whole(ov.total.value)} ` : '' }}queues <QIcon name="right" sm /></RouterLink>
      </div>
    </section>

    <section class="card b-side ov-holds" aria-labelledby="ov-holds">
      <div class="card-h"><QIcon name="entities" /><h2 id="ov-holds" class="t-title">In this cluster</h2></div>
      <QNumbers :groups="holds" halves />
    </section>

    <TrafficCharts
      :charts="ov.charts.value" :win="win" :loading="ov.chartsLoading.value" :error="ov.chartsError.value" :show="['delay']"
      :waiting="ov.pendingNow.value" :queues="ov.waitingQueues.value" full @zoom="range" @retry="ov.refresh"
      @full="(c) => fullOpen.show(c)"
    />
  </QBoard>

  <QChartsPanel
    :open="!!fullChart" title="Every namespace, and its queues" :sub="win.long" :sections="full.sections" :after="full.after" :none="full.none"
    :error="full.error || ''" :retry="ov.refresh" :from="win.from" :to="win.to" :live="win.live" :format="full.format || rate" :axis="full.axis || plainValue"
    @close="closeFull"
  >
    <template #head><QSeg :model-value="fullChart" :options="FULL_CHOICES" label="Which chart" @update:model-value="(c) => fullOpen.show(c)" /></template>
  </QChartsPanel>
</template>

<style scoped>
/* The nodes (12-03, her design): the card's title says them, then three
   checks, each a ring, its name in ink and its fact in the second ink; one
   that needs you says where it is mended; a check lights under the pointer and
   opens where it is explained. 12-07, her sketch and her pick ("Rows"): the
   title, the checks and the cluster's traffic in one card filled a step above
   the page (--square, as the column's squares), with no line in it; each check
   one row, its fact beside its name (under it where the row is too short). */
.ov-hero {
  flex: none; display: grid; grid-template-columns: minmax(0, 1fr) 236px; column-gap: 28px;
  margin: var(--pad) var(--pad) 10px; padding: 0 22px 18px; border-radius: var(--radius); background: var(--square);
}
.ov-hero-l, .ov-hero-r { min-width: 0; }
.ov-hero-r { align-self: end; padding-top: 20px; }
.ov-hero .card-h { min-height: 0; padding: 20px 0 0; }
.card-h.big > .t-title { font-size: 24px; line-height: 30px; }   /* TRIAL 12-04, her ask: one step smaller (was 30px / 36px); in next-release 12-07 */
.ok-checks { display: grid; grid-template-columns: minmax(0, 1fr); margin: 10px 0 0 -15px; }
.ok-check { display: grid; grid-template-columns: 20px minmax(0, 1fr); column-gap: 10px; min-width: 0; padding: 4px 15px; border-radius: var(--inner); font-size: var(--t-sec); line-height: 20px; color: inherit; }
a.ok-check:hover { background: var(--hover); }
a.ok-check:focus-visible { outline: none; box-shadow: inset 0 0 0 2px var(--ink3); }
.ok-check > :is(.ring, .ok-sk) { justify-self: center; margin-top: 4.5px; }
.ok-w { display: flex; flex-wrap: wrap; align-items: baseline; column-gap: 12px; min-width: 0; }
.ok-w > b { font-weight: 400; color: var(--ink); overflow-wrap: anywhere; }
.ok-w > i { min-width: 0; font-style: normal; color: var(--ink2); overflow-wrap: anywhere; }
.ok-a { display: flex; margin-left: auto; }
.ok-a .btn { height: 28px; padding: 0 11px; }
/* narrow: the traffic under the checks */
@media (max-width: 899.98px) {
  .ov-hero { grid-template-columns: minmax(0, 1fr); }
  .ov-hero-r { padding-top: 14px; }
}
/* What needs you: its ring under the title's icon, its name and one fact under
   the title, its last hour in the list's last column. The whole row opens it. */
.need {
  position: relative; isolation: isolate; flex: none; min-height: 64px; padding: 0 var(--pad);
  display: grid; grid-template-columns: 20px minmax(0, 1fr) 144px; align-items: center; column-gap: 12px;
  font-size: var(--t-sec); line-height: 20px;
}
/* trial 12-02: the state's word before the name, and what explains it under the
   fact, at most two lines; the ring stays level with the first line */
.need:has(.need-y, .need-a) { align-items: start; padding-top: 12px; padding-bottom: 14px; }
.need:has(.need-y, .need-a) > .ring { transform: translateY(4.5px); }
.need:has(.need-y, .need-a) > .opt { align-self: center; }
.need-w > .need-n { display: flex; align-items: baseline; }
.need-n > :not(.need-s) { min-width: 0; }
.need-s { flex: none; margin-right: 10px; font-family: var(--text); font-feature-settings: 'cv11' 1; color: var(--ink); }
.need-w > .need-y { display: -webkit-box; -webkit-line-clamp: 2; -webkit-box-orient: vertical; margin-top: 2px; white-space: normal; color: var(--ink2); }
/* the alert's buttons (12-02): compact, under its words */
.need-w > .need-a { display: flex; flex-wrap: wrap; gap: 8px; margin-top: 10px; overflow: visible; white-space: normal; }
.need-a .btn { height: 28px; padding: 0 11px; }
.need::before { content: ''; position: absolute; inset: 2px 10px; z-index: -1; border-radius: var(--inner); }
.need > .ring { justify-self: center; transform: translateY(-11px); }   /* level with the name */
.need-w { min-width: 0; }
.need-w > * { display: block; min-width: 0; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.need-n { margin-bottom: 2px; font: 500 var(--t-sec)/20px var(--mono); font-feature-settings: var(--code); color: var(--ink); }
.need-n.words { font-family: var(--text); font-feature-settings: 'cv11' 1; }
.need-f { color: var(--ink); }
.need :deep(.plot path) { stroke: var(--ink2); }
.need-wait { display: flex; align-items: flex-end; height: 28px; }
/* with no room for a row below them, they take the rest */
.list-b > .need { flex: 1 0 auto; }
.list-b > .need:has(+ .lab) { margin-bottom: 8px; }

@media (min-width: 1180px) and (max-width: 1319px) {
  .need { grid-template-columns: 20px minmax(0, 1fr) 116px; }
}
/* 12-03, her ask: two alerts fit under the nodes on one screen. What explains
   one is a line (the row's tooltip has it whole), with less room round it. */
@media (min-width: 1180px) {
  .need:has(.need-y, .need-a) { padding-top: 10px; padding-bottom: 12px; }
  .need-w > .need-y { -webkit-line-clamp: 1; }
  .need-w > .need-a { margin-top: 8px; }
}
/* 1180 to 1319 px: what explains an alert goes to its tooltip: two alerts still fit */
@media (min-width: 1180px) and (max-width: 1319px) {
  .need-w > .need-y { display: none; }
}
/* and wherever the list is too short for two alerts with that line (2 x 122 px
   and the label: 272), as at 1470 x 836: their lines go to their tooltips */
@media (min-width: 1180px) {
  .ov-list { container: ov-list / size; }
}
@container ov-list (max-height: 271.98px) {
  .ov-list:has(> .need ~ .need) .need-w > .need-y { display: none; }
}
@media (max-width: 719.98px) {
  .card-h.big > .t-title { font-size: 26px; line-height: 32px; }
  /* a phone has no room for the line, and the fact takes a second line when it must */
  .need { grid-template-columns: 20px minmax(0, 1fr); align-items: start; padding-top: 12px; padding-bottom: 12px; }
  .need > .opt { display: none; }
  .need > .ring { transform: translateY(4.5px); }
  .need-f { white-space: normal; }
}
</style>

<!-- A list's columns, and how tall its rows are, are its skeleton's too (QSkelRows.vue draws those rows), so they are not scoped. -->
<style>
/* room between the rows, and fewer of them */
@media (min-width: 1180px) { .ov-list > .line, .ov-list > .sk-rows > .line { flex-basis: 44px; min-height: 44px; } }
.ov-catch { grid-template-columns: minmax(0, 1fr) auto 170px; column-gap: 20px; }
.ov-busy { grid-template-columns: minmax(0, 1fr) 56px 56px 64px 144px; column-gap: 20px; }
@media (min-width: 1180px) and (max-width: 1319px) {
  .ov-busy { grid-template-columns: minmax(0, 1fr) 56px 56px 64px 116px; }
}
@media (max-width: 719.98px) {
  .ov-busy { grid-template-columns: minmax(0, 1fr) 52px 64px; column-gap: 12px; }
  .ov-busy > .opt, .sk-rows > .ov-busy > :is(:nth-child(3), :nth-child(5)) { display: none; }
  .ov-catch { grid-template-columns: minmax(0, 1fr) auto; row-gap: 0; padding: 9px 0; line-height: 20px; }
  .ov-catch > .name { grid-column: 1 / -1; }
  .ov-catch > .r { justify-self: start; }
  .ov-catch > .r:last-child { justify-self: end; }
}
</style>
