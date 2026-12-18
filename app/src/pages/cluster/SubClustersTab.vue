<script setup>
// Cluster › Sub-clusters: every sub-cluster of the cluster (PLAN_GROUPS_AND_MOVES.md),
// what needs a person first (one without a leader, a node not reporting), each with
// its nodes, its leader, its traffic, what it stores and owns, and its busiest node.
// One opens beside the list (?sc=): its nodes, its last hour, its namespaces, and,
// for an operator, Retire when it owns nothing. Beside the list, the catalog and
// the cluster's totals.
import { computed, ref, shallowRef, watch } from 'vue'
import { useFrame } from '@/frame/useFrame'
import { isPhone, isStacked } from '@/frame/useLayout'
import { clusterNeeds, scName } from '@/console/cluster/catalog'
import { subClusterOrder, subClusterRows, subClustersAnswer } from '@/console/cluster/catalogRows'
import { useCatalogPage } from '@/console/useCatalogPage'
import { rate } from '@/console/words'
import QApi from '@/ui/QApi.vue'
import QBoard from '@/ui/QBoard.vue'
import QIcon from '@/ui/QIcon.vue'
import QMid from '@/ui/QMid.vue'
import QNumbers from '@/ui/QNumbers.vue'
import QRing from '@/ui/QRing.vue'
import QSkelRows from '@/ui/QSkelRows.vue'
import QState from '@/ui/QState.vue'
import QTabs from '@/ui/QTabs.vue'
import { bytes, short, whole } from '@/ui/numbers'
import { makeSteady } from '@/ui/steady'
import { useOpen } from '@/ui/useOpen'
import RetireSubCluster from './RetireSubCluster.vue'
import SubClusterDetail from './SubClusterDetail.vue'

const props = defineProps({
  tabs: { type: Array, required: true },
  tabTo: { type: Function, required: true },   // (tab, query) -> the address of the page's tab
})
const frame = useFrame()
const k = useCatalogPage(frame)
const where = computed(() => frame.cluster.value.name)

// ---- the rows, in the order first read: what needs a person first ----
const steady = makeSteady()
const rows = computed(() => {
  const all = subClusterRows(k.c.value)
  return steady(subClusterOrder(all), (r) => r.key)
})
const open = useOpen('sc', () => rows.value.map((r) => r.key))
const picked = computed(() => (open.key.value != null && k.c.value ? k.c.value.subClusters.find((s) => String(s.id) === open.key.value) || null : null))
const missing = computed(() => (k.loaded.value && open.key.value != null && !picked.value ? open.key.value : ''))

// ---- what it says first ----
const answer = computed(() => subClustersAnswer(k.c.value))
const needs = computed(() => clusterNeeds(k.c.value, { now: k.now.value }).filter((x) => x.kind === 'leader' || x.kind === 'node' || x.kind === 'catalog'))
const firstWords = computed(() => {
  const c = k.c.value
  if (!c) return ''
  const t = c.totals
  const up = t.nodesUp ?? c.nodes.filter((n) => n.state !== 'notReporting').length
  const all = t.nodes ?? c.nodes.length
  return `${up === all ? `All ${whole(all)} nodes report` : `${whole(up)} of ${whole(all)} nodes report`}; the catalog is held by ${whole(c.catalog.members.length)} of them${c.catalog.leader ? `, led by ${c.catalog.leader}` : ''}.`
})

// ---- beside the list: the catalog and the totals ----
const numbers = computed(() => {
  const c = k.c.value
  if (!c) return [[{ label: 'Catalog', value: null }, { label: 'Majority', value: null }], [{ label: 'Nodes', value: null }, { label: 'Sub-clusters', value: null }, { label: 'Namespaces', value: null }], [{ label: 'Moves', value: null }, { label: 'Advice', value: null }]]
  const t = c.totals
  const up = t.nodesUp ?? c.nodes.filter((n) => n.state !== 'notReporting').length
  const all = t.nodes ?? c.nodes.length
  const joining = c.subClusters.filter((s) => s.state === 'joining').length
  const running = t.movesRunning ?? 0
  const waiting = t.adviceWaiting ?? c.advice.filter((a) => a.state === 'waiting').length
  return [
    [
      { label: 'Catalog', value: c.catalog.leader || 'no leader', mono: !!c.catalog.leader, note: `${whole(c.catalog.members.length)} members`, title: 'The catalog lists the sub-clusters and says where each namespace lives' },
      { label: 'Majority', value: c.catalog.hasMajority ? 'yes' : 'no', needs: !c.catalog.hasMajority, quiet: false, title: c.catalog.hasMajority ? 'Most of its members answer' : 'Without most of its members, nothing new can join, be placed or move' },
    ],
    [
      { label: 'Nodes', value: `${whole(up)} of ${whole(all)}`, note: 'reporting', needs: up < all },
      { label: 'Sub-clusters', value: whole(t.subClusters ?? c.subClusters.filter((s) => s.state !== 'retired').length), note: joining ? `${whole(joining)} joining` : '' },
      { label: 'Namespaces', value: whole(t.namespaces ?? c.namespaces.total), to: props.tabTo('namespaces') },
    ],
    [
      { label: 'Moves', value: whole(running), note: 'running', to: props.tabTo('moves') },
      { label: 'Advice', value: whole(waiting), note: 'waiting', to: props.tabTo('moves') },
    ],
  ]
})

// ---- retire, from the detail ----
const retiring = shallowRef(null)
const retiringState = computed(() => k.c.value?.subClusters.find((s) => s.id === retiring.value)?.state || 'active')
const done = () => { k.reread() }

// ---- the columns ----
const HEADS = [
  { label: 'Sub-cluster', cls: '' },
  { label: 'Nodes', cls: 'r', title: 'Nodes reporting, of its nodes' },
  { label: 'Leader', cls: '' },
  { label: 'In /s', cls: 'r', title: 'Messages pushed a second' },
  { label: 'Read /s', cls: 'r c-in', title: 'Messages read a second' },
  { label: 'Acked /s', cls: 'r c-in', title: 'Messages acked a second' },
  { label: 'Stored', cls: 'r' },
  { label: 'Namespaces', cls: 'r' },
  { label: 'Queues', cls: 'r c-more' },
  { label: 'Partitions', cls: 'r c-more' },
  { label: 'Busiest node', cls: '', title: 'Its busiest node, and the cores it uses of the cores it may use' },
  { label: 'Steps across', cls: 'c-more', title: 'Whether it takes part in steps across namespaces' },
]
const said = computed(() => 'What needs a person first, then by number. Rows never move while you look.')
const box = ref(null)
watch(() => k.loaded.value, () => { if (box.value) box.value.scrollTop = 0 })
const perS = (v) => (v == null ? '–' : rate(v))
</script>

<template>
  <QBoard shape="list">
    <section class="card b-main sb-card" aria-label="Sub-clusters">
      <QTabs :tabs="tabs" current="subclusters" label="What to look at" />
      <QState v-if="k.failed.value" title="The sub-clusters could not be read" failed :retry="k.reread">{{ k.failed.value }}</QState>
      <template v-else>
        <ul class="cn-needs sb-say" aria-label="What it says">
          <template v-if="!k.loaded.value"><li aria-busy="true"><QRing grey /><p><b class="ink3">Reading the sub-clusters…</b></p></li></template>
          <template v-else-if="needs.length">
            <li v-for="x in needs" :key="x.key"><QRing /><p><b>{{ x.title }}</b><span class="ell" :title="x.why">{{ x.why }}</span></p></li>
          </template>
          <li v-else><QRing grey /><p><b>{{ answer.text }}</b><span class="ell" :title="firstWords">{{ firstWords }}</span></p></li>
        </ul>

        <div v-if="!k.loaded.value" class="list-s" aria-busy="true">
          <p v-if="!isPhone" class="lab top sb"><span v-for="h in HEADS" :key="h.label" :class="h.cls">{{ h.label }}</span></p>
          <QSkelRows v-if="isPhone" :rows="3" line="small-row" :cols="['50%', { r: 40 }, '40%', { r: 50 }]" call="GET /api/v1/cluster" />
          <QSkelRows
            v-else :rows="4" line="sb" call="GET /api/v1/cluster"
            :cols="['40%', { r: 20 }, '70%', { r: 36 }, { r: 36, cls: 'c-in' }, { r: 36, cls: 'c-in' }, { r: 40 }, { r: 20 }, { r: 26, cls: 'c-more' }, { r: 40, cls: 'c-more' }, '80%', { w: '60%', cls: 'c-more' }]"
          />
        </div>
        <QState v-else-if="!rows.length" title="No sub-cluster yet">Nodes started with a number the catalog has never seen report to it, and join as a new sub-cluster.</QState>
        <div v-else ref="box" class="list-s scroll sb-list" :role="isPhone ? 'list' : 'table'" aria-label="Sub-clusters" tabindex="-1">
          <div v-if="!isPhone" class="lab top sb" role="row"><span v-for="h in HEADS" :key="h.label" role="columnheader" :class="h.cls" :title="h.title || undefined">{{ h.label }}</span></div>
          <template v-if="isPhone">
            <button v-for="r in rows" :key="r.key" class="line small-row" type="button" role="listitem" :data-key="r.key" :aria-current="open.is(r.key)" aria-haspopup="dialog" @click="open.toggle(r.key)">
              <span class="sb-n"><QRing :grey="!r.needs" /><span class="name">{{ scName(r.id) }}</span><span v-if="r.tag" class="tag">{{ r.tag }}</span></span><span class="r ink2">{{ perS(r.push) }} in /s</span>
              <span class="small-sub ink3"><span class="ell">{{ r.leader ? `${r.leader} leads` : r.leaderless ? 'no leader' : '' }}, {{ r.nodesText }} {{ r.nodes === 1 ? 'node' : 'nodes' }}</span></span><span class="r ink2">{{ bytes(r.stored) }}</span>
            </button>
          </template>
          <template v-else>
            <div
              v-for="r in rows" :key="r.key" class="line click sb" :class="{ quiet: r.retired }" role="row" :data-key="r.key" :aria-current="open.is(r.key)"
              @click="open.toggle(r.key)"
            >
              <span class="sb-n" role="rowheader">
                <QRing :grey="!r.needs" />
                <button class="open" type="button" :aria-expanded="open.is(r.key)" :aria-label="scName(r.id, true)">{{ r.id }}</button>
                <span v-if="r.tag" class="tag" :title="r.single ? `One node keeps one copy of its data${r.crossSteps === false ? '; it takes no part in steps across namespaces' : ''}` : undefined">{{ r.tag }}</span>
              </span>
              <span class="r" role="cell" :class="r.silent ? 'ink' : 'ink2'">{{ r.nodesText }}</span>
              <span class="sb-l" role="cell">
                <QMid v-if="r.leader" class="name soft" :text="r.leader" />
                <span v-else-if="r.leaderless" class="ink">none</span>
                <span v-else class="ink3">–</span>
              </span>
              <span class="r" role="cell" :class="r.push ? 'ink2' : 'ink3'">{{ perS(r.push) }}</span>
              <span class="r c-in" role="cell" :class="r.pop ? 'ink2' : 'ink3'">{{ perS(r.pop) }}</span>
              <span class="r c-in" role="cell" :class="r.ack ? 'ink2' : 'ink3'">{{ perS(r.ack) }}</span>
              <span class="r" role="cell" :class="r.stored ? 'ink2' : 'ink3'">{{ bytes(r.stored) }}</span>
              <span class="r" role="cell" :class="r.namespaces ? 'ink2' : 'ink3'">{{ whole(r.namespaces) }}</span>
              <span class="r c-more" role="cell" :class="r.queues ? 'ink2' : 'ink3'">{{ short(r.queues) }}</span>
              <span class="r c-more" role="cell" :class="r.partitions ? 'ink2' : 'ink3'">{{ short(r.partitions) }}</span>
              <span class="two-l sb-b" role="cell" :title="r.busiest?.hot ? 'Over its line long enough to be advised on' : undefined">
                <template v-if="r.busiest"><QMid class="name soft" :text="r.busiest.name" no-tip /><span class="sub" :class="{ ink: r.busiest.hot }">{{ r.busiest.text }} cores</span></template>
                <span v-else class="ink3">–</span>
              </span>
              <span class="c-more" role="cell" :class="r.crossSteps === false ? 'ink2' : 'ink3'">{{ r.crossSteps == null ? '–' : r.crossSteps ? 'takes part' : 'none' }}</span>
            </div>
          </template>
        </div>

        <div v-if="k.loaded.value" class="card-f">
          <template v-if="k.stale.value"><QRing /><span class="ink2">The last read failed. These are the sub-clusters as they were.</span></template>
          <span v-else-if="missing" class="ink2" role="status">There is no sub-cluster {{ missing }}.</span>
          <span v-else class="ell" :title="said">{{ said }}</span>
          <span class="grow" />
          <QApi v-if="!isPhone" call="GET /api/v1/cluster" />
        </div>
      </template>
    </section>

    <section class="card b-side under" aria-labelledby="sb-cat">
      <div class="card-h"><QIcon name="cluster" /><h2 id="sb-cat" class="t-title">In this cluster</h2><span class="grow" /><span class="meta">every tenant</span></div>
      <QState v-if="k.failed.value" title="Nothing says how it is" />
      <QNumbers v-else :groups="numbers" halves tight />
    </section>

    <SubClusterDetail
      v-if="picked" :c="k.c.value" :id="picked.id" :can-act="k.canAct.value" :history="k.history.value" :history-error="k.historyError.value" :now="k.now.value"
      :tab-to="tabTo" @read-history="k.readHistory" @close="open.close()" @retire="retiring = picked.id"
    />
  </QBoard>

  <RetireSubCluster :id="retiring" :state="retiringState" :where="where" @close="retiring = null" @done="done" />
</template>

<style>
.sb-card { container: subclusters / inline-size; }
.sb { grid-template-columns: minmax(0, 1fr) 52px 112px 60px 64px 80px 128px; }
.sb > :is(.c-in, .c-more) { display: none; }
.line.sb { min-height: 46px; }
.sb-n { display: flex; align-items: center; gap: 10px; min-width: 0; }
.sb-n > .open { flex: none; font: 500 var(--t-sec)/1.45 var(--mono); font-feature-settings: var(--code); color: var(--ink2); }
.sb-n > .tag { min-width: 0; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.sb-l { min-width: 0; display: flex; }
.sb-b { min-width: 0; }
.sb-b > .name { font-size: var(--t-sec); }
.line.sb.quiet .sb-n > .open { color: var(--ink3); }
.sb-say { flex: none; }
.sb-say b.ink3 { color: var(--ink3); font-weight: 400; }
@container subclusters (min-width: 860px) {
  .sb { grid-template-columns: minmax(0, 1fr) 52px 112px 60px 60px 64px 64px 80px 128px; }
  .sb > .c-in { display: block; }
}
@container subclusters (min-width: 1100px) {
  .sb { grid-template-columns: minmax(0, 1fr) 52px 112px 60px 60px 64px 64px 80px 56px 70px 128px 80px; column-gap: 14px; }
  .sb > .c-more { display: block; }
}
@media (max-width: 719.98px) { .sb-say .ell { white-space: normal; } }
</style>
