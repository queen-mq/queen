<script setup>
// Cluster: the nodes under every tenant, for operators. Each node now, or its
// log and its store; the whole cell beside them; and every node's last hour
// (or any window), the leader's line bright. What needs you in the cell comes
// first. A node opens beside the list (?node=), and so does what the standby
// link says (?standby=1). The one thing to do to a cell from here is to
// promote it, when it is a standby.
import { computed, ref, watch } from 'vue'
import { useRoute } from 'vue-router'
import { describeApiError } from '@/api/errors'
import { formatRate } from '@/composables/useTraffic'
import { cellAnswer, cellNumbers, chartToDraw, nodeCells, standbyWords, storeCells, versionFact } from '@/console/cluster/clusterRows'
import { issueWhy, ms, segments } from '@/console/cluster/clusterViews'
import { useClusterPage } from '@/console/useClusterPage'
import { useWindow } from '@/console/useWindow'
import PageHead from '@/frame/PageHead.vue'
import { useFrame } from '@/frame/useFrame'
import { isPhone, isStacked } from '@/frame/useLayout'
import QApi from '@/ui/QApi.vue'
import QBoard from '@/ui/QBoard.vue'
import QCell from '@/ui/QCell.vue'
import QChart from '@/ui/QChart.vue'
import QIcon from '@/ui/QIcon.vue'
import QMid from '@/ui/QMid.vue'
import QNumbers from '@/ui/QNumbers.vue'
import QRing from '@/ui/QRing.vue'
import QSkel from '@/ui/QSkel.vue'
import QSkelRows from '@/ui/QSkelRows.vue'
import QState from '@/ui/QState.vue'
import QTabs from '@/ui/QTabs.vue'
import { col, colClass, gridOf, nameCol, skelOf } from '@/ui/grid'
import { whole } from '@/ui/numbers'
import { useOpen } from '@/ui/useOpen'
import NodeDetail from './NodeDetail.vue'
import PromoteCluster from './PromoteCluster.vue'
import StandbyDetail from './StandbyDetail.vue'

const route = useRoute()
const { win, range } = useWindow()
const frame = useFrame()
const c = useClusterPage(frame, win)
const where = computed(() => frame.cluster.value.name)

// ---- the tabs; on the way to another page the address is already that page's ----
const query = ref(route.query)
watch(() => route.query, (q) => { if (route.path === '/cluster') query.value = q })
const tab = computed(() => (query.value.tab === 'log' ? 'log' : 'nodes'))
const tabTo = (id) => {
  const { tab: _tab, node: _node, standby: _standby, ...rest } = query.value
  return { path: '/cluster', query: id === 'log' ? { ...rest, tab: 'log' } : rest }
}
const tabs = computed(() => [{ id: 'nodes', label: 'Nodes', to: tabTo('nodes') }, { id: 'log', label: 'Log and store', to: tabTo('log') }])

// ---- the rows ----
const status = computed(() => c.status.value)
const loaded = computed(() => !!status.value)
const failed = computed(() => !loaded.value && !c.absent.value && !!c.membersError.value)
const NODES = computed(() => [
  nameCol('Node'),
  col('role', 'Role', 66, 64, { left: true }),
  c.versions.value.mixed ? col('version', 'Version', 72, 64, { left: true }) : col('up', 'Up for', 84, null),
  col('cpu', 'CPU', 108, 96, { level: true, title: 'Of the cores it may use' }),
  col('memory', 'Memory', 62, 60, { title: 'What the broker holds' }),
  col('disk', 'Disk', 108, 96, { level: true, title: 'Of its data disk; the tick is where it stops taking writes' }),
  col('behind', 'Behind', 48, null, { title: 'Log entries behind the leader' }),
  col('heard', 'Heard', 52, 52, { title: 'How long ago the leader heard from it' }),
])
const LOG = [
  nameCol('Node'),
  col('applied', 'Applied', 104, 100, { title: 'The last entry of the log it applied' }),
  col('log', 'Log', 64, 60, { title: 'Its log on its disk' }),
  col('files', 'Files', 52, null, { title: 'The files of its log' }),
  col('map', 'Store map', 72, null, { title: 'How large its store may grow' }),
  col('used', 'Store used', 76, 74),
  col('readers', 'Readers', 56, 54, { title: 'Who reads its store now' }),
]
const columns = computed(() => (tab.value === 'log' ? LOG : NODES.value))
const rows = computed(() => (tab.value === 'log' ? storeCells(status.value, c.view.value) : nodeCells(status.value, c.view.value)))
function small(r) {
  if (r.error) return { main: 'unreachable', sub: r.error, side: '' }
  const x = r.cells
  return tab.value === 'log'
    ? { main: x.applied.text, sub: `${x.log.text} of log`, side: `${x.used.text} of store` }
    : { main: `${x.cpu.text} CPU`, sub: [x.role.text, x.up.text !== '–' && `up for ${x.up.text}`].filter(Boolean).join(', '), side: x.memory.text }
}

// ---- the open one ----
const open = useOpen({
  fields: ['node', 'standby'],
  read: (q) => (q.standby === '1' ? 'standby' : typeof q.node === 'string' && q.node ? `node:${q.node}` : null),
  write: (k) => (k === 'standby' ? { standby: '1' } : { node: k.slice(5) }),
}, () => rows.value.map((r) => `node:${r.key}`))
const picked = computed(() => (open.key.value?.startsWith('node:') ? open.key.value.slice(5) : ''))
const detail = computed(() => (picked.value ? c.detail(picked.value) : null))
const promoting = ref(false)

// ---- the header ----
const answer = computed(() => cellAnswer(c.verdict.value, { issues: c.issues.value, status: status.value, view: c.view.value, link: c.linkRow.value }))
const facts = computed(() => {
  const v = versionFact(c.versions.value)
  return [
    { value: loaded.value ? (c.view.value?.term == null ? '–' : whole(c.view.value.term)) : null, label: 'term', after: true },
    ...(loaded.value && !v ? [] : [v || { value: null, label: 'on every node' }]),
  ]
})

// ---- the whole cell ----
const cell = computed(() => cellNumbers(status.value, c.view.value))
const standby = computed(() => standbyWords(c.linkRow.value))
const numbers = computed(() => {
  const x = cell.value
  const alone = status.value?.raft.single
  const v = (value, text) => (!x ? null : value == null ? '–' : text(value))
  return [
    [
      { label: 'Leader', value: x ? x.leader || 'none' : null, mono: !!x?.leader, needs: !!x && !x.leader, quiet: false },
      { label: 'Followers behind', value: alone ? '–' : v(x?.behind, whole), note: alone ? '' : 'entries', needs: x?.behindNeeds, title: 'The one furthest behind the leader' },
      { label: 'Slowest answer', value: alone ? '–' : v(x?.slowest, ms), needs: x?.slowNeeds, title: 'The follower the leader heard from the longest ago' },
    ],
    [
      { label: 'Network', value: v(x?.network, formatRate), note: 'all nodes', title: 'In and out, all nodes together' },
      { label: 'Connections', value: v(x?.connections, whole), note: 'all nodes' },
      { label: 'Standby', value: standby.value ? standby.value.value : null, title: standby.value?.title, needs: !!c.linkRow.value.tone, act: () => open.toggle('standby') },
    ],
  ]
})

// ---- the charts ----
const IDS = { nodes: ['cpu', 'memory', 'disk', 'network', 'raft', 'connections'], log: ['commits', 'transactions', 'log', 'store'] }
const waiting = computed(() => !c.metrics.value && !c.metricsError.value)
const chartError = computed(() => (!c.metrics.value && c.metricsError.value ? describeApiError(c.metricsError.value) : ''))
const charts = computed(() => IDS[tab.value].map((id) => chartToDraw(c.charts.value.charts.find((x) => x.id === id), cell.value?.leader || null, win.value.live)))
const says = computed(() => {
  if (c.membersError.value && loaded.value) return { needs: true, text: `The last read of the nodes failed: ${describeApiError(c.membersError.value)}` }
  const gone = c.charts.value.missing
  if (gone.length && c.metrics.value) return { needs: true, text: `${gone.join(', ')} did not send ${gone.length === 1 ? 'its' : 'their'} samples, so ${gone.length === 1 ? 'its lines are' : 'their lines are'} missing.` }
  return { text: status.value?.raft.single ? '' : 'The bright line is the leader’s.', title: 'A broker keeps 7 days of samples unless QUEEN_DASH_NODE_RETENTION_H says more' }
})
// What needs you takes its own lines over the rows.
const issues = computed(() => c.issues.value.map((i) => ({ ...i, why: issueWhy(i, status.value) })))
const height = computed(() => (issues.value.length && !isStacked.value ? { '--list': `${276 + 50 * Math.min(3, issues.value.length)}px` } : null))
</script>

<template>
  <PageHead icon="cluster" title="Cluster" :answer="c.canOperate.value ? answer : false" :facts="c.canOperate.value && !failed && !c.absent.value ? facts : []">
    <template v-if="c.linkRow.value.canPromote && c.canOperate.value && !isPhone" #default="{ short }">
      <button class="btn second danger" type="button" :aria-label="short ? 'Promote…' : undefined" :title="short ? 'Promote this cluster' : undefined" @click="promoting = true"><QIcon name="up" class="bi" /><span class="bt cn-pro"><QRing />Promote…</span></button>
    </template>
  </PageHead>

  <QBoard v-if="!c.canOperate.value" shape="list">
    <section class="card b-main"><QState title="Only an operator can open this page">It covers every tenant on {{ where }}, so it takes an operator who is signed in as one now.</QState></section>
  </QBoard>

  <QBoard v-else shape="cell" :style="height">
    <section class="card b-main has-cols" aria-label="Nodes">
      <QTabs :tabs="tabs" :current="tab" label="What to look at" />
      <QState v-if="c.absent.value" title="This broker does not say what its nodes are">It has no <span class="mono">GET /api/v1/raft/members</span>.</QState>
      <QState v-else-if="failed" title="The nodes could not be read" failed :retry="c.reread">{{ describeApiError(c.membersError.value) }}</QState>
      <template v-else>
        <ul v-if="issues.length" class="cn-needs" aria-label="What needs you">
          <li v-for="i in issues" :key="i.key"><QRing /><p><b>{{ i.title }}</b><span class="ell" :title="i.why">{{ i.why }}</span></p></li>
        </ul>
        <div v-if="!loaded" class="list-s cn-list" aria-busy="true" :style="gridOf(columns)">
          <p v-if="!isPhone" class="lab top cols"><span v-for="(x, i) in columns" :key="x.key" :class="colClass(x, i)">{{ x.label }}</span></p>
          <QSkelRows v-if="isPhone" :rows="3" line="small-row" :cols="['56%', { r: 54 }, '44%', { r: 44 }]" call="GET /api/v1/raft/members" />
          <QSkelRows v-else :rows="3" line="cols" :cols="skelOf(columns)" call="GET /api/v1/raft/members" />
        </div>
        <div v-else class="list-s scroll cn-list" :style="gridOf(columns)" :role="isPhone ? undefined : 'table'" aria-label="Nodes" tabindex="-1">
          <template v-if="isPhone">
            <button v-for="r in rows" :key="r.key" class="line small-row" type="button" :data-key="`node:${r.key}`" :aria-current="open.is(`node:${r.key}`)" aria-haspopup="dialog" @click="open.toggle(`node:${r.key}`)">
              <span class="cn-n"><QRing :grey="!r.needs" /><QMid class="name" :text="r.name" /></span><span class="r ink2">{{ small(r).main }}</span>
              <span class="small-sub ink3"><span class="ell">{{ small(r).sub }}</span></span><span class="r ink2">{{ small(r).side }}</span>
            </button>
          </template>
          <template v-else>
            <div class="lab top cols" role="row"><span v-for="(x, i) in columns" :key="x.key" role="columnheader" :class="colClass(x, i)" :title="x.title || undefined">{{ x.label }}</span></div>
            <div v-for="r in rows" :key="r.key" class="line click cols" role="row" :data-key="`node:${r.key}`" :aria-current="open.is(`node:${r.key}`)" @click="open.toggle(`node:${r.key}`)">
              <span class="cn-n" role="rowheader"><QRing :grey="!r.needs" /><button class="open" type="button" :aria-expanded="open.is(`node:${r.key}`)"><QMid :text="r.name" /></button></span>
              <span v-if="r.error" class="cn-gone ell" role="cell" :title="r.error"><span class="ink">{{ r.role }}</span> {{ r.error }}</span>
              <template v-else><QCell v-for="x in columns.slice(1)" :key="x.key" :col="x" :cell="r.cells[x.key]" /></template>
            </div>
          </template>
        </div>
        <div class="card-f">
          <span :class="{ ink2: says.needs, ell: !isPhone }" :title="says.title || says.text"><QRing v-if="says.needs" class="mark" />{{ says.text }}</span><span class="grow" />
          <QApi v-if="!isPhone" call="GET /api/v1/raft/members" />
        </div>
      </template>
    </section>

    <section class="card b-side under" aria-labelledby="cn-cell">
      <div class="card-h"><QIcon name="entities" /><h2 id="cn-cell" class="t-title">In this cell</h2><span class="grow" /><span class="meta">every tenant</span></div>
      <QState v-if="failed || c.absent.value" title="Nothing says how it is" />
      <QNumbers v-else :groups="numbers" halves />
    </section>

    <section
      v-for="(x, i) in charts" :key="i" class="card chart" :class="[tab === 'log' ? `cn-l cn-l${i + 1}` : '', { 'under low': tab === 'log' ? i % 2 === 1 : i % 3 === 2 }]"
      :aria-labelledby="`cn-${i}`"
    >
      <div class="card-h"><h2 :id="`cn-${i}`" class="t-title nowrap">{{ x.title }}</h2><span class="meta ell" :title="x.why || undefined">{{ x.what }}</span></div>
      <QState v-if="chartError" :title="i ? 'Not read' : 'The samples could not be read'" :failed="!i" :retry="i ? null : c.reread">{{ i ? '' : chartError }}</QState>
      <div v-else class="card-b">
        <div class="figs">
          <QSkel v-if="waiting" :w="150" />
          <template v-else-if="x.has">
            <span v-if="x.lead" class="fig"><i /><b>{{ x.lead }}</b> leader</span>
            <span v-if="x.rest.length" class="fig s2"><i /><template v-for="(v, k) in x.rest" :key="k"><span v-if="k" class="cn-by"> {{ x.between }} </span><b>{{ v }}</b></template></span>
            <span v-if="x.extra" class="fig cn-extra">{{ x.extra }}</span>
          </template>
        </div>
        <QChart
          :series="waiting ? [] : x.series" :from="win.from" :to="win.to" :live="win.live" :loading="waiting" :min="x.floor" :format="x.format" :axis="x.axis"
          :label="`${x.title}, ${x.what}, a line for each node, ${win.long}`" :empty="x.none" @zoom="range"
        />
      </div>
    </section>

    <StandbyDetail v-if="open.key.value === 'standby'" :link="c.linkRow.value" :words="segments(c.linkRow.value.text)" @close="open.close()" @promote="promoting = true" />
    <NodeDetail v-else-if="picked && loaded" :node="detail" :name="picked" :issues="issues" @close="open.close()" />
  </QBoard>

  <PromoteCluster :open="promoting" :where="where" :source="c.linkRow.value.source || ''" @close="promoting = false" @done="c.reread()" />
</template>

<style>
.cn-n { display: flex; align-items: center; gap: 10px; min-width: 0; }
.cn-n > .open, .cn-n > .name { flex: 0 1 auto; }
.cn-pro { display: inline-flex; align-items: center; gap: 9px; }
.cn-gone { grid-column: 2 / -1; color: var(--ink3); }
.cn-extra { color: var(--ink3); }
.cn-extra::before { content: none; }
.cn-by { margin: 0 -3px; }
/* what needs you, over the rows */
.cn-needs { position: relative; flex: none; max-height: 162px; margin: 0; padding: 6px var(--pad) 4px; overflow: hidden auto; list-style: none; border-bottom: 1px solid var(--line); }
.cn-needs li { display: flex; gap: 10px; min-height: 48px; padding: 4px 0; font-size: var(--t-sec); line-height: 20px; }
.cn-needs .ring { margin-top: 4px; }
.cn-needs p { min-width: 0; display: grid; }
.cn-needs b { font-weight: 500; }
.cn-needs span { color: var(--ink2); }
@media (min-width: 1180px) {
  /* a few nodes share the height; many scroll */
  .cn-list { display: flex; flex-direction: column; padding-bottom: 0; }
  .cn-list .line { flex: 1 0 38px; max-height: 52px; }
  /* the log's four: each row a wide one and a narrow one */
  .board.cell > .chart.cn-l1 { grid-area: 2 / 1 / auto / span 2; }
  .board.cell > .chart.cn-l2 { grid-area: 2 / 3; }
  .board.cell > .chart.cn-l3 { grid-area: 3 / 1 / auto / span 2; }
  .board.cell > .chart.cn-l4 { grid-area: 3 / 3; }
}
@media (min-width: 720px) and (max-width: 1179.98px) { .board > .chart.cn-l { grid-column: span 3; } }
@media (max-width: 719.98px) { .cn-needs { max-height: none; } .cn-needs .ell { white-space: normal; } }
</style>
