<script setup>
// Why they failed, as the body of a card: each cause with its state, where it
// happens, its error and how many; one that is still arriving has its hour,
// one that stopped has Replay. Under them, how many each queue has. A cause
// opens beside the list; its place is taken once and kept.
//
// The card around it has the class `dl-card`.
import { computed } from 'vue'
import { useFrame } from '@/frame/useFrame'
import { isPhone } from '@/frame/useLayout'
import { SAMPLE, breakable } from '@/console/deadletters/dlCauses'
import QApi from '@/ui/QApi.vue'
import QFind from '@/ui/QFind.vue'
import QIcon from '@/ui/QIcon.vue'
import QMid from '@/ui/QMid.vue'
import QRing from '@/ui/QRing.vue'
import QSeg from '@/ui/QSeg.vue'
import QSkel from '@/ui/QSkel.vue'
import QSpark from '@/ui/QSpark.vue'
import QState from '@/ui/QState.vue'
import { plural, short, whole } from '@/ui/numbers'
import { makeSteady } from '@/ui/steady'
import { shortTime } from '@/console/when'
import { causeFlow, causeState, causeText, live, reach, told } from './useDead'
import QNsPick from '@/ui/QNsPick.vue'

const props = defineProps({ x: { type: Object, required: true } })   // useDead()
const x = props.x
const d = x.d
const frame = useFrame()
const canAct = computed(() => frame.can('queueAdmin'))

const cells = computed(() => x.shown.value.map((c) => {
  const hour = live(c) ? d.hourOf(c) : null
  return {
    key: `c${c.key}`, c, state: causeState(c), flow: causeFlow(c), text: causeText(c), told: told(c, hour), off: c.gone || c.dropped || c.unknown,
    line: hour?.known && hour.n ? hour.counts : null,
    take: !live(c) && canAct.value ? reach(c) : null,
  }
}))
const steady = makeSteady()
const queues = computed(() => {
  if (x.here || x.focus.value) return []
  const t = x.find.value.trim().toLowerCase()
  return steady([...d.byQueue.value].sort((a, b) => b.dead - a.dead || a.name.localeCompare(b.name)), (q) => q.name).filter((q) => !t || q.name.toLowerCase().includes(t))
})
const page = (name) => ({ path: `/queues/${encodeURIComponent(name)}`, query: { tab: 'dead' } })
const takeTitle = (t, c) => (t.all ? undefined : `The newest ${SAMPLE} of ${t.steps.length === 1 ? 'the queue' : 'each queue'}: ${whole(t.n)} of ${whole(c.count)}`)
const call = computed(() => `GET /api/v1/analytics/dlq-signatures?queue=${x.focus.value ? encodeURIComponent(x.focus.value) : '…'}`)
const sampled = computed(() => d.causes.value.some((c) => !c.exact && !c.gone && c.count != null))
</script>

<template>
  <div class="fbar">
    <QFind v-model="x.find.value" :label="x.here || x.focus.value ? 'Find an error' : 'Find an error, or a queue'" slash />
    <button v-if="x.focus.value && !x.here" class="pick within" type="button" title="Show every queue" :aria-label="`Only ${x.focus.value}. Show every queue`" @click="x.narrow('')">
      <QMid class="mono" :text="x.focus.value" /><QIcon name="close" sm />
    </button>
    <QNsPick v-else-if="x.scope" :scope="x.scope" />
    <QSeg v-model="x.show.value" :options="x.shows.value" label="Show" />
  </div>

  <QState v-if="d.failed.value" title="The dead letters could not be read" failed :retry="() => d.refresh(true)">{{ d.failed.value }}</QState>
  <div v-else-if="!d.ready.value" class="list-s" aria-busy="true">
    <div v-for="i in isPhone ? 4 : 7" :key="i" class="dl-c" :class="{ first: i === 1 }" aria-hidden="true">
      <div class="dl-w">
        <p class="dl-top"><QSkel :w="[120, 148, 96, 132][i % 4]" /><QSkel :w="[160, 124, 190, 142][i % 4]" /></p>
        <p class="dl-err"><QSkel :w="['76%', '58%', '84%', '66%'][i % 4]" /></p>
        <p class="dl-told"><QSkel :w="['40%', '46%', '34%', '52%'][i % 4]" :h="9" /></p>
      </div>
    </div>
    <p class="sk-slow" role="status"><span class="vh">Loading.</span><span class="late">Still reading <span class="mono">GET /api/v1/analytics/dlq-signatures</span></span></p>
  </div>
  <QState v-else-if="!d.causes.value.length" :title="x.focus.value ? `No dead letters in ${x.focus.value}` : 'No dead letters'">
    A message becomes one when its group has failed it more times than the queue’s retry limit, or sends it here itself.
    <template v-if="x.focus.value && !x.here && d.deadQueues.value.length" #act><button class="btn second" type="button" @click="x.narrow('')">Show every queue</button></template>
  </QState>

  <div v-else class="list-s scroll" tabindex="-1" aria-label="Causes">
    <article
      v-for="(c, i) in cells" :key="c.key" class="dl-c" :class="{ first: !i, off: c.off, stopped: !c.line }" :data-key="c.key" :aria-current="x.open.is(c.key)"
      @click="x.open.toggle(c.key)"
    >
      <div class="dl-w">
        <p class="dl-top">
          <span v-if="c.state.word" class="state" :class="{ calm: !c.state.needs }"><QRing :grey="!c.state.needs" />{{ c.state.word }}</span>
          <span class="flow">
            <span v-if="!x.here" class="q"><QMid :text="c.flow.queue" /></span>
            <span v-if="c.flow.group" class="to-g" :class="{ only: x.here }"><QIcon v-if="!x.here" name="to" sm class="to" /><span class="g" :class="{ words: c.flow.words }"><template v-if="c.flow.words">{{ c.flow.group }}</template><QMid v-else :text="c.flow.group" /></span></span>
            <span v-else-if="x.here && c.c.groups.length > 1" class="t-sec ink3">{{ plural(c.c.groups.length, 'group') }}</span>
            <span v-else-if="c.flow.more > 0" class="t-sec ink3">and {{ plural(c.flow.more, 'more queue') }}</span>
          </span>
        </p>
        <button class="open dl-err" :class="{ words: c.c.rest || c.c.unknown }" type="button" :aria-expanded="x.open.is(c.key)" :title="c.text"><template v-for="(p, k) in breakable(c.text)" :key="k">{{ p }}<wbr></template></button>
        <p class="t-sec dl-told">{{ c.told }}</p>
      </div>
      <div v-if="c.line" class="dl-line"><QSpark :values="c.line" :height="34" :top="Math.max(3, Math.max(...c.line) * 1.08)" /><p class="t-label">a minute, last hour</p></div>
      <button v-else-if="c.take?.n && !isPhone" class="btn second" type="button" aria-haspopup="dialog" :title="takeTitle(c.take, c.c)" @click.stop="x.acting.value = { kind: 'replay', cause: c.c }">Replay {{ whole(c.take.n) }}</button>
    </article>
    <p v-if="!cells.length" class="none">{{ x.find.value.trim() ? `No cause matches “${x.find.value.trim()}”.` : x.show.value === 'now' ? 'No cause is still arriving.' : 'No cause has stopped.' }}</p>

    <template v-if="queues.length">
      <p class="lab apart dl-q"><span>By queue<span class="n">{{ whole(queues.length) }}</span></span><span class="r">Dead</span><span class="r c-h">Last hour</span><span class="r">Newest</span></p>
      <RouterLink v-for="q in queues" :key="q.name" class="line dl-q" :to="page(q.name)" title="Its dead letters, on its own page">
        <QMid class="name" :text="q.name" />
        <span class="r ink2">{{ short(q.dead) }}</span>
        <span class="r c-h" :class="q.hour ? 'ink2' : 'ink3'">{{ q.hour == null ? '–' : `${whole(q.hour)}${q.more ? '+' : ''}` }}</span>
        <span class="r ink2">{{ shortTime(q.newest) }}</span>
      </RouterLink>
    </template>
  </div>

  <div v-if="d.ready.value && d.causes.value.length" class="card-f">
    <template v-if="x.narrowed.value"><span>{{ whole(cells.length) }} of {{ plural(d.causes.value.length, 'cause') }}</span><button class="link" type="button" @click="x.showAll()">Show every cause</button></template>
    <span v-else-if="!canAct">Replaying and discarding need the admin role.</span>
    <span v-else-if="sampled" :title="`The causes come from the newest ${SAMPLE} dead letters of each queue. A count with ≈ is scaled from those.`">≈ is scaled from each queue’s newest {{ SAMPLE }}</span>
    <span v-else>Replay a cause once what broke is fixed.</span>
    <span class="grow" /><QApi class="dl-api" call="GET /api/v1/analytics/dlq-signatures" :full="call" />
  </div>
</template>

<style>
.dl-card { container: dead / inline-size; }

/* a cause: its state and where, its error, how many; then its hour or Replay */
.dl-c { position: relative; isolation: isolate; flex: none; display: grid; grid-template-columns: minmax(0, 1fr) auto; gap: 0 24px; align-items: center; padding: 13px var(--pad) 14px; border-top: 1px solid transparent; cursor: pointer; scroll-margin: 4px 0; }
.dl-c::after { content: ''; position: absolute; left: var(--pad); right: var(--pad); height: 1px; background: var(--line); pointer-events: none; top: -1px; }   /* stops at the card's padding (12-02) */
.dl-c.first { border-top-color: transparent; }
.dl-c::before { content: ''; position: absolute; inset: 4px 10px; z-index: -1; border-radius: var(--inner); }
.dl-c:hover::before { background: var(--hover); }
.dl-c[aria-current='true'] { --ink3: var(--ink2); }
.dl-c[aria-current='true']::before { background: var(--row-on); }
.dl-c:has(.open:focus-visible)::before { box-shadow: inset 0 0 0 2px var(--ink3); }
.dl-c[aria-hidden] { cursor: default; pointer-events: none; }
.dl-w { min-width: 0; }
.dl-top { display: flex; align-items: center; gap: 2px 12px; min-width: 0; min-height: 20px; }
.dl-top .state { flex: none; }
.dl-top .flow { flex-wrap: nowrap; }
.dl-top .flow > *, .dl-top .flow .g { min-width: 0; }
.dl-top .flow > .q { flex: 0 1 auto; }
.dl-top .flow > .t-sec { flex: none; white-space: nowrap; }
.dl-top .flow :is(.q, .g) { overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.dl-err { display: block; width: 100%; min-height: 20px; margin-top: 6px; outline: none; text-align: left; font: 500 var(--t-sec)/20px var(--mono); font-feature-settings: var(--code); color: var(--ink); overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.dl-err wbr { display: none; }
.dl-err.words { font-family: var(--text); font-feature-settings: 'cv11' 1; }
/* a cause that still arrives needs you; one that has stopped is bright only when it is open, or pointed at */
.dl-c:not(:has(.ring:not(.grey)), :hover, [aria-current='true']) :is(.dl-err, .q) { color: var(--ink2); }
.dl-told { min-height: 18px; margin-top: 2px; color: var(--ink2); }
.dl-c.off :is(.dl-err, .dl-told, .q) { color: var(--ink3); }
.dl-line { width: 128px; }
.dl-line .t-label { margin-top: 4px; white-space: nowrap; }

.dl-q { grid-template-columns: minmax(0, 1fr) 64px 80px 84px; }
.list-s > .lab.dl-q { position: static; }
@container dead (max-width: 800px) { .dl-api { display: none; } }
@container dead (max-width: 600px) {
  /* the error in full, on as many as three lines */
  .dl-top { flex-wrap: wrap; }
  .dl-err wbr { display: inline; }
  .dl-top .to-g:not(.only) { display: none; }
  .dl-err { display: -webkit-box; -webkit-line-clamp: 3; line-clamp: 3; -webkit-box-orient: vertical; white-space: normal; overflow-wrap: anywhere; }
  .dl-c { grid-template-columns: minmax(0, 1fr); gap: 12px; }
  .dl-line { display: grid; grid-template-columns: minmax(0, 1fr) auto; align-items: end; gap: 14px; width: auto; }
  .dl-line .t-label { margin: 0; }
  .dl-q { grid-template-columns: minmax(0, 1fr) 56px 76px; }
  .dl-q > .c-h { display: none; }
}
</style>
