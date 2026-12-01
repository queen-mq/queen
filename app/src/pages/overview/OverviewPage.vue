<script setup>
// The Overview: does anything need you? One screen that never moves. Its list
// is always full: what needs you, then what is behind and catching up on its
// own, then the busiest queues, as many rows as fit. The first of the three
// that has something names the card. Beside it, what the cluster holds; under
// them, its traffic, what waits and how long a message waits to be read.
import { computed, ref } from 'vue'
import { useRouter } from 'vue-router'
import PageHead from '@/frame/PageHead.vue'
import { useFrame } from '@/frame/useFrame'
import { isPhone, isStacked } from '@/frame/useLayout'
import QBoard from '@/ui/QBoard.vue'
import QIcon from '@/ui/QIcon.vue'
import QMid from '@/ui/QMid.vue'
import QNumbers from '@/ui/QNumbers.vue'
import QRing from '@/ui/QRing.vue'
import QSkel from '@/ui/QSkel.vue'
import QSkelRows from '@/ui/QSkelRows.vue'
import QSpark from '@/ui/QSpark.vue'
import QState from '@/ui/QState.vue'
import QWords from '@/ui/QWords.vue'
import TrafficCharts from '@/pages/TrafficCharts.vue'
import { vFit } from '@/ui/fit'
import { whole } from '@/ui/numbers'
import { rate } from '@/console/words'
import { useWindow } from '@/console/useWindow'
import { useOverview } from '@/console/useOverview'
import { useInside } from '@/console/useInside'

const { win, range } = useWindow()
const frame = useFrame()
const router = useRouter()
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
// A press anywhere on an alert opens it, except on one of its links or while selecting its words.
function open(e, to) {
  if (e.target.closest('a, button') || String(window.getSelection() || '')) return
  router.push(to)
}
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

      <div v-else-if="!ov.ready.value" class="list-b" aria-busy="true">
        <p class="lab ov-busy"><span><QSkel :w="60" :h="8" /></span></p>
        <QSkelRows :rows="isStacked ? 14 : 8" line="ov-busy" :cols="['64%', { r: 30 }, { r: 30 }, { r: 34 }, '100%']" />
      </div>

      <QState v-else-if="!ov.total.value" title="There are no queues yet">
        The first push makes its queue, with the default options. To choose them, make the queue first.
        <template #act>
          <RouterLink v-if="frame.can('queueAdmin')" class="btn second" :to="{ path: '/queues', query: { do: 'new' } }">New queue</RouterLink>
          <RouterLink v-if="frame.can('produce')" class="btn second" :to="{ path: '/queues', query: { view: 'messages', do: 'push' } }">Push a message</RouterLink>
        </template>
      </QState>

      <div v-else v-fit="(o) => { out = o }" class="list-b" :class="{ roomy: ov.needs.value.length < 3 }">
        <article v-for="(n, i) in ov.needs.value" :key="n.key" class="need" :class="{ first: !i }" data-kind="need" @click="open($event, n.to)">
          <div class="need-words">
            <h3 class="need-top">
              <span class="state"><QRing />{{ n.badge }}</span>
              <span class="flow">
                <RouterLink v-if="n.queue" class="q" :to="n.to">{{ n.queue }}</RouterLink>
                <span v-else class="g words ink">{{ n.heading }}</span>
                <span v-if="n.group" class="to-g"><QIcon name="to" sm class="to" /><span class="g" :class="{ words: !n.groupMono }">{{ n.group }}</span></span>
              </span>
            </h3>
            <p class="t-body say" :title="n.sentence">{{ n.sentence }}</p>
            <p v-if="n.why.length" class="t-sec why" :title="n.why.map((w) => w.t).join('')"><QWords :parts="n.why" /></p>
            <p v-else-if="n.reading" class="t-sec why" aria-busy="true"><QSkel w="86%" :h="9" /><template v-if="isPhone"><br><QSkel w="48%" :h="9" /></template></p>
          </div>
          <div v-if="n.spark && n.spark.values.length > 1" class="need-line">
            <QSpark :values="n.spark.values" :height="40" dot :label="`${n.spark.caption}: now ${whole(n.spark.values[n.spark.values.length - 1])}`" />
            <p class="t-label">{{ n.spark.caption }}</p>
          </div>
          <div v-else-if="n.coming" class="need-line" aria-busy="true"><span class="need-wait"><QSkel w="100%" :h="2" /></span><p class="t-label">{{ n.coming }}</p></div>
          <span v-else class="need-line" />
          <RouterLink class="iconbtn need-go" :to="n.to" :aria-label="n.queue ? `Open ${n.queue}` : 'Open'" :title="n.queue ? 'Open the queue' : 'Open'"><QIcon name="to" /></RouterLink>
        </article>

        <p v-if="catching.length && ov.needs.value.length" class="lab apart"><span>Catching up on their own</span></p>
        <RouterLink v-for="c in catching" :key="c.key" class="line ov-catch" data-kind="catch" :to="c.to">
          <span class="flow ov-flow"><span class="name">{{ c.queue }}</span><span class="to-g"><QIcon name="to" sm class="to" /><span class="g ell" :class="{ words: !c.groupMono }">{{ c.group }}</span></span></span>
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
/* an alert: what is so, its last hour, and the way to it */
.need { position: relative; isolation: isolate; flex: none; display: grid; grid-template-columns: minmax(0, 1fr) 128px 36px; gap: 0 24px; align-items: center; padding: 15px var(--pad) 16px; border-top: 1px solid var(--line); cursor: pointer; }
.need.first { border-top-color: transparent; }
.need::before { content: ''; position: absolute; inset: 5px 8px; z-index: -1; border-radius: var(--inner); }
.need:hover::before { background: var(--hover); }
/* with no room for a row below them, the alerts take the rest */
.list-b > .need { flex: 1 0 auto; }
.need-words { min-width: 0; }
.need-top { display: flex; align-items: center; flex-wrap: wrap; gap: 2px 12px; }
.need-top .q:hover { text-decoration: underline; text-underline-offset: 3px; }
.need .say { margin-top: 6px; }
.need .why { margin-top: 2px; }
.need-line { min-width: 0; padding-right: 4px; }
.need-line .t-label { margin-top: 6px; white-space: nowrap; }
.need-wait { display: flex; align-items: flex-end; height: 40px; }
.need-go { width: 36px; height: 36px; }

/* its rows keep one height for each window size, so the words of an alert keep to it too */
@media (min-width: 1180px) {
  .need .say { display: -webkit-box; -webkit-line-clamp: 2; line-clamp: 2; -webkit-box-orient: vertical; overflow: hidden; }
  .need .why { overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
  .roomy .need .why { display: -webkit-box; -webkit-line-clamp: 2; line-clamp: 2; -webkit-box-orient: vertical; white-space: normal; }
  .need-top, .need .flow { flex-wrap: nowrap; }
  .need .flow, .need .flow > *, .need .flow .g { min-width: 0; }
  .need .flow .q { flex-shrink: 0; max-width: 100%; }      /* the group gives way before the queue */
  .need .flow :is(.q, .g) { overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
}
@media (min-width: 1180px) and (max-height: 863px) {
  .need { padding-top: calc(10px - var(--tight, 0px)); padding-bottom: calc(11px - var(--tight, 0px)); }
}
@media (min-width: 1180px) and (max-height: 863px) and (max-width: 1375px) { .need { --tight: 1px; } }
@media (min-width: 1180px) and (max-width: 1319px) {
  .need { grid-template-columns: minmax(0, 1fr) 104px 36px; }
}

@media (max-width: 719.98px) {
  /* a phone: an alert is one column, its hour under its words; a press anywhere opens it */
  .need { grid-template-columns: minmax(0, 1fr); gap: 12px 0; padding-top: 16px; padding-bottom: 18px; }
  .need-go, span.need-line { display: none; }
  .need-line { display: grid; grid-template-columns: minmax(0, 1fr) auto; align-items: end; gap: 14px; padding-right: 0; }
  .need-line .t-label { margin: 0; }
  .need-line :deep(.plot) { height: 28px !important; }
  .need-wait { height: 28px; }
}
</style>

<!-- A list's columns are its skeleton's too (QSkelRows.vue draws those rows), so they are not scoped. -->
<style>
.ov-flow { flex-wrap: nowrap; }
.ov-flow .name { flex: 0 1 auto; }
.ov-catch { grid-template-columns: minmax(0, 1fr) auto 170px; column-gap: 20px; }
.ov-busy { grid-template-columns: minmax(0, 1fr) 56px 56px 64px 144px; column-gap: 20px; }
@media (min-width: 1180px) and (max-width: 1319px) {
  .ov-busy { grid-template-columns: minmax(0, 1fr) 56px 56px 64px 116px; }
}
@media (max-width: 719.98px) {
  .ov-busy { grid-template-columns: minmax(0, 1fr) 52px 64px; column-gap: 12px; }
  .ov-busy > .opt, .sk-rows > .ov-busy > :is(:nth-child(3), :nth-child(5)) { display: none; }
  .ov-catch { grid-template-columns: minmax(0, 1fr) auto; row-gap: 0; padding: 9px 0; line-height: 20px; }
  .ov-catch > .ov-flow { grid-column: 1 / -1; }
  .ov-catch > .r { justify-self: start; }
  .ov-catch > .r:last-child { justify-self: end; }
}
</style>
