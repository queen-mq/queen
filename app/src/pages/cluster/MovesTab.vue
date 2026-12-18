<script setup>
// Cluster › Moves: the moves of namespaces between sub-clusters, the running
// ones first, then those of the last 24 hours, the newest first; each says
// where it is in plain words, what it copied, and, once over, how long its
// namespaces were paused. One opens beside the list (?move=): its steps, its
// estimate, its error, and, for an operator, Cancel and Undo. Beside the list,
// the catalog's advice: each piece with what, why, its cost and after, Start
// and Dismiss for an operator; the ones started or dismissed today, quietly.
// The cluster never moves a namespace by itself.
import { computed, shallowRef } from 'vue'
import { useFrame } from '@/frame/useFrame'
import { isPhone } from '@/frame/useLayout'
import { clusterNeeds } from '@/console/cluster/catalog'
import { adviceRows, moveRows, movesAnswer, sentence } from '@/console/cluster/moves'
import { useCatalogPage } from '@/console/useCatalogPage'
import { shortTime } from '@/console/when'
import QApi from '@/ui/QApi.vue'
import QBoard from '@/ui/QBoard.vue'
import QIcon from '@/ui/QIcon.vue'
import QMid from '@/ui/QMid.vue'
import QRing from '@/ui/QRing.vue'
import QSkel from '@/ui/QSkel.vue'
import QSkelRows from '@/ui/QSkelRows.vue'
import QState from '@/ui/QState.vue'
import QTabs from '@/ui/QTabs.vue'
import { whole } from '@/ui/numbers'
import { makeSteady } from '@/ui/steady'
import { useOpen } from '@/ui/useOpen'
import MoveAct from './MoveAct.vue'
import MoveDetail from './MoveDetail.vue'

defineProps({
  tabs: { type: Array, required: true },
  tabTo: { type: Function, required: true },
})
const frame = useFrame()
const k = useCatalogPage(frame)
const where = computed(() => frame.cluster.value.name)

// ---- the moves, in the order first read: the running first ----
const steady = makeSteady()
const rows = computed(() => steady(moveRows(k.c.value), (r) => r.key))
const open = useOpen('move', () => rows.value.map((r) => r.key))
const picked = computed(() => (open.key.value && k.c.value ? k.c.value.moves.find((m) => m.id === open.key.value) || null : null))
const missing = computed(() => (k.loaded.value && open.key.value && !picked.value ? open.key.value : ''))

// ---- what it says first ----
const answer = computed(() => movesAnswer(k.c.value))
// the failed moves that still need a person, as the Overview says them
const failed = computed(() => clusterNeeds(k.c.value).filter((x) => x.kind === 'move'))
const firstWords = 'The cluster never moves a namespace by itself: a person starts each move, here or with one call.'

// ---- the advice ----
const advice = computed(() => adviceRows(k.c.value))

// ---- what you can do: cancel, undo, start or dismiss a piece of advice ----
const acting = shallowRef(null)
const act = (kind, it) => { acting.value = { kind, ...it } }

const HEADS = [
  { label: 'Namespaces', cls: '' },
  { label: 'Sub-clusters', cls: '', title: 'From one sub-cluster, to another' },
  { label: 'Where it is', cls: '' },
  { label: 'Copied', cls: 'r', title: 'Its messages copied, of its messages; under them, its rows of state, and its passes' },
  { label: 'Paused', cls: 'r', title: 'How long its namespaces were paused, once it was over' },
  { label: 'Started', cls: 'r' },
]
</script>

<template>
  <QBoard shape="list">
    <section class="card b-main mv-card" aria-label="Moves">
      <QTabs :tabs="tabs" current="moves" label="What to look at" />
      <QState v-if="k.failed.value" title="The moves could not be read" failed :retry="k.reread">{{ k.failed.value }}</QState>
      <template v-else>
        <ul class="cn-needs mv-say" aria-label="What it says">
          <li v-if="!k.loaded.value" aria-busy="true"><QRing grey /><p><b class="ink3">Reading the moves…</b></p></li>
          <template v-else-if="failed.length">
            <li v-for="x in failed" :key="x.key"><QRing /><p><b>{{ x.title }}</b><span class="ell" :title="x.why">{{ x.why }}</span></p></li>
          </template>
          <li v-else><QRing grey /><p><b>{{ answer.text }}</b><span class="ell">{{ firstWords }}</span></p></li>
        </ul>

        <div v-if="!k.loaded.value" class="list-s" aria-busy="true">
          <p v-if="!isPhone" class="lab top mv"><span v-for="h in HEADS" :key="h.label" :class="h.cls">{{ h.label }}</span></p>
          <QSkelRows v-if="isPhone" :rows="4" line="small-row" :cols="['50%', { r: 40 }, '60%', { r: 30 }]" call="GET /api/v1/cluster" />
          <QSkelRows v-else :rows="5" line="mv" call="GET /api/v1/cluster" :cols="['50%', '50%', '70%', { r: 60 }, { r: 28 }, { r: 34 }]" />
        </div>
        <QState v-else-if="!rows.length" title="No move in the last 24 hours">A move starts when a person starts one: from a namespace on the Namespaces tab, from a piece of advice, or with one call.</QState>
        <div v-else class="list-s scroll" :role="isPhone ? 'list' : 'table'" aria-label="Moves" tabindex="-1">
          <div v-if="!isPhone" class="lab top mv" role="row"><span v-for="h in HEADS" :key="h.label" role="columnheader" :class="h.cls" :title="h.title || undefined">{{ h.label }}</span></div>
          <template v-if="isPhone">
            <button v-for="r in rows" :key="r.key" class="line small-row" type="button" role="listitem" :data-key="r.key" :aria-current="open.is(r.key)" aria-haspopup="dialog" @click="open.toggle(r.key)">
              <span class="mv-n"><QRing :grey="!r.needs" /><span class="name">{{ r.label }}</span></span><span class="r ink2">{{ r.route }}</span>
              <span class="small-sub ink3"><span class="ell">{{ r.words }}</span></span><span class="r ink2">{{ r.started ? shortTime(r.started) : '–' }}</span>
            </button>
          </template>
          <template v-else>
            <div v-for="r in rows" :key="r.key" class="line click mv" :class="{ over: !r.running }" role="row" :data-key="r.key" :aria-current="open.is(r.key)" @click="open.toggle(r.key)">
              <span class="mv-n" role="rowheader"><QRing :grey="!r.needs" /><button class="open" type="button" :aria-expanded="open.is(r.key)"><QMid :text="r.label" /></button></span>
              <span class="ink2" role="cell">{{ r.route }}</span>
              <span class="mv-w" role="cell" :class="r.needs ? 'ink' : r.running ? 'ink2' : 'ink3'" :title="r.words">{{ r.words }}</span>
              <span class="mv-c" role="cell" :title="[r.copied !== '–' && `${r.copied} of messages`, r.progress, r.passes && `the last pass: ${r.passes}`].filter(Boolean).join('; ') || undefined">
                <span class="share mv-m">
                  <span v-if="r.running && r.share != null" class="level" aria-hidden="true"><i :style="{ width: `${r.share * 100}%` }" /></span>
                  <span class="pc" :class="r.copied === '–' ? 'ink3' : 'ink2'">{{ r.copied }}</span>
                </span>
                <span v-if="r.progress" class="mv-r">{{ r.progress }}</span>
              </span>
              <span class="r" role="cell" :class="r.paused === '–' ? 'ink3' : 'ink2'">{{ r.paused }}</span>
              <span class="r ink2" role="cell">{{ r.started ? shortTime(r.started) : '–' }}</span>
            </div>
          </template>
        </div>

        <div v-if="k.loaded.value" class="card-f">
          <template v-if="k.stale.value"><QRing /><span class="ink2">The last read failed. These are the moves as they were.</span></template>
          <span v-else-if="missing" class="ink2" role="status">No move <span class="mono">{{ missing }}</span> in the last 24 hours.</span>
          <span v-else class="ell" title="What runs first, then the last 24 hours, the newest first">What runs first, then the last 24 hours, the newest first</span>
          <span class="grow" />
          <QApi v-if="!isPhone" class="mv-api" call="GET /api/v1/cluster" />
        </div>
      </template>
    </section>

    <div class="b-side">
      <section class="card under av-card" aria-labelledby="av-title">
        <div class="card-h"><QIcon name="needs" /><h2 id="av-title" class="t-title">Advice</h2><span v-if="k.loaded.value && advice.waiting.length" class="count">{{ whole(advice.waiting.length) }}</span></div>
        <div v-if="!k.loaded.value" class="av-list" aria-busy="true">
          <div v-for="i in 2" :key="i" class="av-p"><p><QSkel w="80%" :h="11" /></p><p><QSkel w="60%" /></p><p><QSkel w="70%" /></p></div>
        </div>
        <div v-else class="av-list scroll">
          <p v-if="!advice.waiting.length" class="none av-none">Nothing to advise. The cluster never moves a namespace by itself.</p>
          <div v-for="a in advice.waiting" :key="a.key" class="av-p">
            <p class="av-what">{{ a.what }}</p>
            <p class="av-why">{{ sentence(a.why) }}<template v-if="a.resize"> Only bigger machines help: no move would.</template></p>
            <p v-if="a.cost.length" class="av-cost">{{ a.cost.join(', ') }}</p>
            <p v-if="a.after" class="av-cost">After it: {{ a.after }}</p>
            <div v-if="k.canAct.value" class="av-acts">
              <button v-if="!a.resize" class="btn second" type="button" aria-haspopup="dialog" @click="act('startAdvice', { advice: a })">Start…</button>
              <button class="btn quiet" type="button" aria-haspopup="dialog" @click="act('dismissAdvice', { advice: a })">Dismiss…</button>
            </div>
          </div>
          <template v-if="advice.earlier.length">
            <p class="lab av-lab"><span>The last 24 hours</span></p>
            <div v-for="a in advice.earlier" :key="a.key" class="av-e"><span class="ell" :title="`${a.what}. ${a.why}`">{{ a.what }}</span><span class="av-s">{{ a.ended }}</span></div>
          </template>
        </div>
        <div class="card-f"><span>A person starts every move</span></div>
      </section>
    </div>

    <MoveDetail
      v-if="picked" :move="picked" :can-act="k.canAct.value" :tab-to="tabTo"
      @close="open.close()" @cancel="act('cancel', { move: picked })" @undo="act('undo', { move: picked })"
    />
  </QBoard>

  <MoveAct :act="acting" :where="where" @close="acting = null" @done="(id) => { k.reread(); if (id) open.show(id) }" />
</template>

<style>
.mv-card { container: moves / inline-size; }
.mv { grid-template-columns: minmax(0, 1fr) 84px minmax(0, 1.25fr) 150px 60px 56px; }
.line.mv { min-height: 46px; }
.mv-n { display: flex; align-items: center; gap: 10px; min-width: 0; }
.mv-n > .open { flex: 0 1 auto; display: flex; min-width: 0; }
/* where it is: two lines at most, so its words stay whole */
.mv-w { min-width: 0; display: -webkit-box; -webkit-line-clamp: 2; -webkit-box-orient: vertical; overflow: hidden; line-height: 18px; }
.line.mv.over .mv-n > .open { color: var(--ink2); }
/* what it copied: its messages, with their level while it runs; its rows and passes under them */
.mv-c { display: grid; justify-items: end; min-width: 0; line-height: 18px; }
.mv-m { justify-content: flex-end; width: 100%; }
.mv-m .pc { width: auto; min-width: 0; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
.mv-r { max-width: 100%; font-size: var(--t-label); color: var(--ink3); white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
.mv-say { flex: none; }
.mv-say b.ink3 { color: var(--ink3); font-weight: 400; }
@container moves (min-width: 860px) {
  .mv { grid-template-columns: minmax(0, 1fr) 84px minmax(0, 1.25fr) 190px 60px 56px; }
}
@container moves (max-width: 801px) { .mv-api { display: none; } }
/* the advice: a piece a block, apart by space; the earlier ones one line each */
.av-card { display: flex; flex-direction: column; }
.av-list { position: relative; flex: 1 1 auto; min-height: 0; overflow: hidden auto; padding: 0 var(--pad) 8px; }
.av-p { padding: 12px 0 14px; font-size: var(--t-sec); line-height: 1.45; }
.av-p + .av-p { border-top: 1px solid var(--line); }
.av-what { color: var(--ink); font-weight: 500; }
.av-why { margin-top: 2px; color: var(--ink2); }
.av-cost { margin-top: 4px; font-size: var(--t-label); color: var(--ink3); }
.av-acts { display: flex; gap: 8px; margin-top: 10px; }
.av-acts > .btn.quiet:first-child { margin-left: -12px; }
.av-none { padding-left: 0; padding-right: 0; }
.av-lab.lab { height: 38px; padding: 0 0 6px; border-top: 1px solid var(--line); }
.av-e { display: grid; grid-template-columns: minmax(0, 1fr) auto; column-gap: 12px; padding: 5px 0; font-size: var(--t-sec); color: var(--ink3); }
.av-s { font-size: var(--t-label); white-space: nowrap; }
</style>
