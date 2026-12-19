<script setup>
// Cluster: the nodes under every tenant, for operators. Each node now, or its
// log and its store; the whole cell beside them; and every node's last hour
// (or any window), the leader's line bright. What needs you in the cell comes
// first. A node opens beside the list (?node=), and so does what the standby
// link says (?standby=1). The one thing to do to a cell from here is to
// promote it, when it is a standby.
//
// A cluster with a catalog (PLAN_GROUPS_AND_MOVES.md) has three tabs more:
// Sub-clusters, Namespaces and Moves (SubClustersTab.vue, NamespacesTab.vue,
// MovesTab.vue). Its Nodes and Log and store tabs list every node from
// GET /api/v1/cluster, under one line per sub-cluster (its leader, its voters,
// the catalog): GET /api/v1/raft/members names one sub-cluster's nodes only.
// Without a catalog (404 no_catalog) the page is as it was.
import { computed, ref, watch } from 'vue'
import { useRoute } from 'vue-router'
import { describeApiError } from '@/api/errors'
import { formatBits } from '@/composables/useTraffic'
import { cellAnswer, cellNumbers, chartToDraw, nodeCells, standbyWords, storeCells, termNote, versionFact, versionRow } from '@/console/cluster/clusterRows'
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
import { catalogTabs } from '@/console/cluster/catalog'
import { namespacesAnswer, nodeReport, otherNodes, subClustersAnswer } from '@/console/cluster/catalogRows'
import { movesAnswer } from '@/console/cluster/moves'
import MovesTab from './MovesTab.vue'
import NamespacesTab from './NamespacesTab.vue'
import NodeDetail from './NodeDetail.vue'
import SubClustersTab from './SubClustersTab.vue'
import PromoteCluster from './PromoteCluster.vue'
import StandbyDetail from './StandbyDetail.vue'
import HealthPanel from './HealthPanel.vue'

const route = useRoute()
const { win, range } = useWindow()
const frame = useFrame()
const c = useClusterPage(frame, win)
const where = computed(() => frame.cluster.value.name)

// ---- the tabs; on the way to another page the address is already that page's ----
const query = ref(route.query)
watch(() => route.query, (q) => { if (route.path === '/cluster') query.value = q })
// trial 12-02: with a health score (2.12), Health is the first tab and the page
// opens on it; a broker without the score keeps Nodes first, as before.
const hasHealth = computed(() => !!frame.health.value)
// the cluster of sub-clusters: its tabs while its first read is on the way or
// failed (they say so), never once it said there is no catalog
const cat = computed(() => frame.catalog.value)
const CATALOG = { subclusters: SubClustersTab, namespaces: NamespacesTab, moves: MovesTab }
const hasCatalog = computed(() => !!cat.value.data)
const shown = computed(() => {
  const t = query.value.tab
  if (t === 'log' || t === 'nodes') return t
  if (CATALOG[t] && !cat.value.absent) return t
  return hasHealth.value ? 'health' : 'nodes'
})
const catalogTab = computed(() => (CATALOG[shown.value] ? shown.value : ''))
// what the rest of the page draws (columns, charts): the nodes' unless the log's
const tab = computed(() => (shown.value === 'log' ? 'log' : 'nodes'))
// A tab's address: what another tab keeps open or narrowed is left behind; `extra` opens something there.
const tabTo = (id, extra = {}) => {
  const { tab: _tab, node: _node, standby: _standby, sc: _sc, namespace: _ns, tenant: _tenant, move: _move, nsq: _nsq, nshow: _nshow, ...rest } = query.value
  const first = hasHealth.value ? 'health' : 'nodes'
  return { path: '/cluster', query: id === first ? { ...rest, ...extra } : { ...rest, tab: id, ...extra } }
}
const tabs = computed(() => {
  const counts = catalogTabs(cat.value.data)
  const show = hasCatalog.value || !!catalogTab.value
  return [
    ...(hasHealth.value ? [{ id: 'health', label: 'Health', n: frame.health.value.score, ring: ['act_today', 'act_now', 'down'].includes(frame.health.value.band), to: tabTo('health') }] : []),
    { id: 'nodes', label: 'Nodes', to: tabTo('nodes') },
    { id: 'log', label: 'Log and store', to: tabTo('log') },
    ...(show ? [
      { id: 'subclusters', label: 'Sub-clusters', ...counts.subclusters, to: tabTo('subclusters') },
      { id: 'namespaces', label: 'Namespaces', ...counts.namespaces, to: tabTo('namespaces') },
      { id: 'moves', label: 'Moves', ...counts.moves, to: tabTo('moves') },
    ] : []),
  ]
})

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
// What the catalog says of each node (its sub-cluster, its part there, the
// catalog, its state); a node it says is not reporting needs you.
const reports = computed(() => new Map(rows.value.map((r) => [r.key, nodeReport(cat.value.data, r.name, { now: Date.now() })])))
const reportOf = (r) => reports.value.get(r.key) || null
// the nodes of the other sub-clusters: their tab lists them
const others = computed(() => otherNodes(cat.value.data, rows.value.map((r) => r.name)))
// Where the rows come from: every sub-cluster's nodes from GET /api/v1/cluster,
// else the members of the one group the node asked runs.
const nodesCall = computed(() => (c.subs.value.length ? 'GET /api/v1/cluster' : 'GET /api/v1/raft/members'))
// A cluster made of sub-clusters: each sub-cluster's nodes under a line of its
// own, which says what its nodes share: its leader, its voters, the catalog.
function headOf(id) {
  const r = c.subs.value.find((x) => x.id === id)?.status?.raft
  const nodes = (cat.value.data?.nodes || []).filter((n) => n.subCluster === id)
  const holders = nodes.filter((n) => n.holdsCatalog).length
  const facts = [
    r ? (r.leader ? `${r.leader} leads` : 'no leader') : '',
    r?.voters ? (r.up === r.voters ? `all ${r.voters} voting` : `${r.up} of ${r.voters} voting`) : '',
    holders ? (holders === nodes.length ? 'holds the catalog' : `${holders} of its nodes hold the catalog`) : '',
  ].filter(Boolean).join(', ')
  return { title: `Sub-cluster ${id}`, facts, allCatalog: holders > 0 && holders === nodes.length, needs: !!r && (!r.leader || r.up < r.voters) }
}
const groups = computed(() => {
  const ids = c.view.value?.subClusters
  if (!ids?.length) return [{ id: 'all', head: null, rows: rows.value }]
  const of = c.view.value.rows.map((r) => r.subCluster)
  return ids.map((id) => ({ id, head: headOf(id), rows: rows.value.filter((_, i) => of[i] === id) }))
})
// The words after a node's name: under a sub-cluster's line, only what the
// line does not say (it holds the catalog when only some of its sub-cluster's
// nodes do; its state); else its sub-cluster too.
function tagOf(r) {
  const rep = reportOf(r)
  if (!rep) return ''
  const g = groups.value.find((x) => x.rows.includes(r))
  if (!g?.head) return rep.tag
  return [rep.catalog && !g.head.allCatalog ? 'catalog' : '', rep.state].filter(Boolean).join(', ')
}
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
const pickedReport = computed(() => (picked.value ? nodeReport(cat.value.data, picked.value, { now: Date.now() }) : null))
const promoting = ref(false)

// ---- the header ----
// on a computer the bar keeps it only when it needs you (12-03): the cards say the rest
const answer = computed(() => {
  if (catalogTab.value) {
    const data = cat.value.data
    if (!data) return cat.value.failed ? false : null
    // the tab's first block says it, needs included: the bar keeps its room for the six tabs
    return { subclusters: subClustersAnswer, namespaces: namespacesAnswer, moves: movesAnswer }[catalogTab.value](data)
  }
  const a = cellAnswer(c.verdict.value, { issues: c.issues.value, status: status.value, view: c.view.value, link: c.linkRow.value })
  return a?.needs ? { ...a, keep: true } : a
})
const facts = computed(() => {
  const v = versionFact(c.versions.value)
  // each sub-cluster keeps its own log, with its own term
  const subs = c.view.value?.subClusters?.length || 0
  return [
    subs > 1
      ? { value: whole(subs), label: 'sub-clusters', after: true }
      : { value: loaded.value ? (c.view.value?.term == null ? '–' : whole(c.view.value.term)) : null, label: 'term', after: true },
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
      x?.leaders
        ? { label: 'Leaders', value: x.leader, mono: true, needs: x.leaderNeeds, quiet: false, title: 'One for each sub-cluster' }
        : { label: 'Leader', value: x ? x.leader || 'none' : null, mono: !!x?.leader, needs: !!x && !x.leader, quiet: false, note: x?.leader ? termNote(c.view.value?.term ?? status.value?.raft?.term) : '' },
      { label: 'Followers behind', value: alone ? '–' : v(x?.behind, whole), note: alone ? '' : 'entries', needs: x?.behindNeeds, title: 'The one furthest behind the leader' },
      { label: 'Slowest answer', value: alone ? '–' : v(x?.slowest, ms), needs: x?.slowNeeds, title: 'The follower the leader heard from the longest ago' },
    ],
    [
      { label: 'Network', value: v(x?.network, formatBits), note: 'all nodes', title: 'In and out, all nodes together' },
      { label: 'Connections', value: v(x?.connections, whole), note: 'all nodes' },
      { label: 'Standby', value: standby.value ? standby.value.value : null, title: standby.value?.title, needs: !!c.linkRow.value.tone, act: () => open.toggle('standby') },
      versionRow(c.versions.value, loaded.value),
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
  const text = status.value?.raft.single ? '' : cell.value?.leaders ? 'A line for each node.' : 'The bright line is the leader’s.'
  return { text, title: 'A broker keeps 7 days of samples unless QUEEN_DASH_NODE_RETENTION_H says more' }
})
// What needs you takes its own lines over the rows.
const issues = computed(() => c.issues.value.map((i) => ({ ...i, why: issueWhy(i, status.value) })))
const height = computed(() => {
  if (isStacked.value) return null
  // trial 12-02: the Health tab is QBoard's list, one window tall
  if (shown.value === 'health') return null
  return issues.value.length ? { '--list': `${276 + 50 * Math.min(3, issues.value.length)}px` } : null
})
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

  <!-- the cluster of sub-clusters: each tab is a list and a column beside it -->
  <component :is="CATALOG[catalogTab]" v-else-if="catalogTab" :key="catalogTab" :tabs="tabs" :tab-to="tabTo" />

  <!-- trial 12-02: the Health tab is one card and "In this cell", one window tall (QBoard's
       list); the nodes' charts stay on Nodes and Log and store -->
  <QBoard v-else :shape="shown === 'health' ? 'list' : 'cell'" :style="height">
    <section class="card b-main has-cols" :aria-label="shown === 'health' ? 'Health' : 'Nodes'">
      <QTabs :tabs="tabs" :current="shown" label="What to look at" />
      <HealthPanel v-if="shown === 'health' && frame.health.value" :health="frame.health.value" />
      <QState v-else-if="c.absent.value" title="This broker does not say what its nodes are">It has no <span class="mono">GET /api/v1/raft/members</span>.</QState>
      <QState v-else-if="failed" title="The nodes could not be read" failed :retry="c.reread">{{ describeApiError(c.membersError.value) }}</QState>
      <template v-else>
        <ul v-if="issues.length" class="cn-needs" aria-label="What needs you">
          <li v-for="i in issues" :key="i.key"><QRing /><p><b>{{ i.title }}</b><span class="ell" :title="i.why">{{ i.why }}</span></p></li>
        </ul>
        <div v-if="!loaded" class="list-s cn-list" aria-busy="true" :style="gridOf(columns)">
          <p v-if="!isPhone" class="lab top cols"><span v-for="(x, i) in columns" :key="x.key" :class="colClass(x, i)">{{ x.label }}</span></p>
          <QSkelRows v-if="isPhone" :rows="3" line="small-row" :cols="['56%', { r: 54 }, '44%', { r: 44 }]" :call="nodesCall" />
          <QSkelRows v-else :rows="3" line="cols" :cols="skelOf(columns)" :call="nodesCall" />
        </div>
        <div v-else class="list-s scroll cn-list" :style="gridOf(columns)" :role="isPhone ? undefined : 'table'" aria-label="Nodes" tabindex="-1">
          <template v-if="isPhone">
            <template v-for="g in groups" :key="g.id">
              <p v-if="g.head" class="cn-sc"><QRing v-if="g.head.needs" /><b>{{ g.head.title }}</b><span class="ell">{{ g.head.facts }}</span></p>
              <button v-for="r in g.rows" :key="r.key" class="line small-row" type="button" :data-key="`node:${r.key}`" :aria-current="open.is(`node:${r.key}`)" aria-haspopup="dialog" @click="open.toggle(`node:${r.key}`)">
                <span class="cn-n"><QRing :grey="!r.needs && !reportOf(r)?.needs" /><QMid class="name" :text="r.name" /></span><span class="r ink2">{{ small(r).main }}</span>
                <span class="small-sub ink3"><span class="ell">{{ [tagOf(r), small(r).sub].filter(Boolean).join(', ') }}</span></span><span class="r ink2">{{ small(r).side }}</span>
              </button>
            </template>
          </template>
          <template v-else>
            <div class="lab top cols" role="row"><span v-for="(x, i) in columns" :key="x.key" role="columnheader" :class="colClass(x, i)" :title="x.title || undefined">{{ x.label }}</span></div>
            <template v-for="g in groups" :key="g.id">
              <div v-if="g.head" class="cn-sc" role="row"><span role="rowheader" class="cn-sc-t"><QRing v-if="g.head.needs" /><b>{{ g.head.title }}</b></span><span class="ell" role="cell" :title="g.head.facts">{{ g.head.facts }}</span></div>
              <div v-for="r in g.rows" :key="r.key" class="line click cols" role="row" :data-key="`node:${r.key}`" :aria-current="open.is(`node:${r.key}`)" @click="open.toggle(`node:${r.key}`)">
                <span class="cn-n" role="rowheader">
                  <QRing :grey="!r.needs && !reportOf(r)?.needs" /><button class="open" type="button" :aria-expanded="open.is(`node:${r.key}`)"><QMid :text="r.name" /></button>
                  <span v-if="tagOf(r)" class="tag cn-tag" :title="[tagOf(r), reportOf(r)?.zone && `in ${reportOf(r).zone}`].filter(Boolean).join(', ')">{{ tagOf(r) }}</span>
                </span>
                <span v-if="r.error" class="cn-gone ell" role="cell" :title="r.error"><span class="ink">{{ r.role }}</span> {{ r.error }}</span>
                <template v-else><QCell v-for="x in columns.slice(1)" :key="x.key" :col="x" :cell="r.cells[x.key]" /></template>
              </div>
            </template>
          </template>
        </div>
        <div class="card-f">
          <span :class="{ ink2: says.needs, ell: !isPhone }" :title="says.title || says.text"><QRing v-if="says.needs" class="mark" />{{ says.text }}</span><span class="grow" />
          <RouterLink v-if="others.length" class="link cn-more" :to="tabTo('subclusters')" :title="`The nodes of the other sub-clusters: ${others.map((n) => n.name).join(', ')}`">{{ whole(others.length) }} more in other sub-clusters <QIcon name="right" sm /></RouterLink>
          <QApi v-if="!isPhone" :call="nodesCall" />
        </div>
      </template>
    </section>

    <section class="card b-side under" aria-labelledby="cn-cell">
      <div class="card-h"><QIcon name="entities" /><h2 id="cn-cell" class="t-title">In this cell</h2><span class="grow" /><span class="meta">every tenant</span></div>
      <QState v-if="failed || c.absent.value" title="Nothing says how it is" />
      <QNumbers v-else :groups="numbers" halves :tight="shown === 'health'" />
    </section>

    <template v-if="shown !== 'health'">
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
    </template>

    <StandbyDetail v-if="open.key.value === 'standby'" :link="c.linkRow.value" :words="segments(c.linkRow.value.text)" @close="open.close()" @promote="promoting = true" />
    <NodeDetail v-else-if="picked && loaded" :node="detail" :name="picked" :issues="issues" :report="pickedReport" :sc-to="(n) => tabTo('subclusters', { sc: String(n) })" @close="open.close()" />
  </QBoard>

  <PromoteCluster :open="promoting" :where="where" :source="c.linkRow.value.source || ''" @close="promoting = false" @done="c.reread()" />
</template>

<style>
.cn-n { display: flex; align-items: center; gap: 10px; min-width: 0; }
.cn-n > .open, .cn-n > .name { flex: 0 1 auto; }
/* the node's sub-cluster, when the cluster has a catalog: quiet words after its name, the first to go */
.cn-n > .cn-tag { flex: 0 10 auto; min-width: 0; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.cn-n:has(> .cn-tag) > .open { width: auto; }
.card-f > .cn-more { flex: none; }
/* a cluster made of sub-clusters: one quiet line over each sub-cluster's nodes */
.cn-sc { display: flex; align-items: baseline; gap: 12px; min-width: 0; margin: 0; padding: 12px var(--pad) 2px; font-size: var(--t-sec); line-height: 20px; color: var(--ink3); }
.cn-sc-t { display: inline-flex; align-items: center; gap: 10px; flex: none; }
.cn-sc b { font-weight: 500; color: var(--ink2); }
.cn-pro { display: inline-flex; align-items: center; gap: 9px; }
.cn-gone { grid-column: 2 / -1; color: var(--ink3); }
.cn-extra { color: var(--ink3); }
.cn-extra::before { content: none; }
.cn-by { margin: 0 -3px; }
/* what needs you, over the rows */
.cn-needs { position: relative; flex: none; max-height: 162px; margin: 0; padding: 6px var(--pad) 4px; overflow: hidden auto; list-style: none; border-bottom: 1px solid transparent; }
.cn-needs::after { content: ''; position: absolute; left: var(--pad); right: var(--pad); height: 1px; background: var(--line); pointer-events: none; bottom: -1px; }   /* stops at the card's padding (12-02) */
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
