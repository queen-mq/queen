<script setup>
// The Overview: does anything need you? One screen that never moves. Its list
// is always full: what needs you, a name and one fact each, then what is
// behind and catching up on its own, then the busiest queues, as many rows as
// fit. The first of the three that has something names the card. Beside it,
// what the cluster holds; under them, its traffic, what waits and how long a
// message waits to be read.
import { computed, ref } from 'vue'
import PageHead from '@/frame/PageHead.vue'
import { useFrame } from '@/frame/useFrame'
import { isStacked } from '@/frame/useLayout'
import QBoard from '@/ui/QBoard.vue'
import QIcon from '@/ui/QIcon.vue'
import QMid from '@/ui/QMid.vue'
import QNumbers from '@/ui/QNumbers.vue'
import QRing from '@/ui/QRing.vue'
import QSkel from '@/ui/QSkel.vue'
import QSkelRows from '@/ui/QSkelRows.vue'
import QSpark from '@/ui/QSpark.vue'
import QState from '@/ui/QState.vue'
import TrafficCharts from '@/pages/TrafficCharts.vue'
import { vFit } from '@/ui/fit'
import { whole } from '@/ui/numbers'
import { rate } from '@/console/words'
import { useWindow } from '@/console/useWindow'
import { useOverview } from '@/console/useOverview'
import { useInside } from '@/console/useInside'

const { win, range } = useWindow()
const frame = useFrame()
const ov = useOverview(win, frame)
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
const facts = computed(() => [
  { value: ov.ready.value ? whole(ov.total.value) : null, label: ov.total.value === 1 ? 'queue' : 'queues', to: '/queues' },
  { value: ov.partitions.value != null ? whole(ov.partitions.value) : null, label: ov.partitions.value === 1 ? 'partition' : 'partitions', to: '/queues' },
].filter((f) => f.value !== null || !ov.settled.value))
const head = computed(() => {
  if (!ov.ready.value) return ov.error.value ? { title: 'What needs you', icon: 'needs' } : null
  if (ov.needs.value.length) return { title: 'What needs you', icon: 'needs' }
  if (catching.value.length) return { title: 'Catching up on their own', icon: 'clock' }
  return { title: ov.total.value ? 'Busiest queues' : 'Queues', icon: 'queues' }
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

  <QBoard shape="charts">
    <section class="card b-main" aria-labelledby="ov-list">
      <div class="card-h">
        <QIcon :name="head?.icon || 'queues'" />
        <h2 id="ov-list" class="t-title"><template v-if="head">{{ head.title }}</template><QSkel v-else :w="132" :h="12" /></h2>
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

        <p v-if="catching.length && ov.needs.value.length" class="lab apart"><span>Catching up on their own</span></p>
        <RouterLink v-for="c in catching" :key="c.key" class="line ov-catch" data-kind="catch" :to="c.to">
          <QMid class="name" :text="c.queue" />
          <span class="r ink2">{{ c.waiting }}</span>
          <span class="r ink3">{{ c.eta }}</span>
        </RouterLink>

        <template v-if="busy.length">
          <p class="lab ov-busy" :class="{ apart: ov.needs.value.length || catching.length }">
            <span>{{ ov.needs.value.length || catching.length ? 'Busiest queues' : 'Queue' }}</span><span class="r">In /s</span><span class="r opt">Out /s</span><span class="r">Waiting</span><span class="opt">In, last hour</span>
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
      :charts="ov.charts.value" :win="win" :loading="ov.chartsLoading.value" :error="ov.chartsError.value"
      :waiting="ov.pendingNow.value" :queues="ov.waitingQueues.value" traffic-to="/workload" @zoom="range" @retry="ov.refresh"
    />
  </QBoard>
</template>

<style scoped>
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
@media (max-width: 719.98px) {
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
