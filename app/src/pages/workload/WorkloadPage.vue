<script setup>
// Workload: who does the work, how much, how it changed, and what is worth a
// look, by namespace, task or queue. Its tabs are the same rows said in
// different numbers (the share of the work, the backlog and efficiency, the
// footprint), the activity of all of them at once, what is worth a look, and
// the deeper reads. Under them: the whole, and the two rows that changed the
// most. A row opens its detail beside the list; "Its queues" narrows the page
// to one namespace (or task), whose rows are its queues.
//
// The address keeps it all, as the first console's did: ?wby= (namespace,
// task, queue) ?wkey= (the namespace or task the page is narrowed to) ?wq=
// (the queue that is open) ?wm= (the measure) ?wt= (the tab) ?wvs= (what it is
// compared with) ?wdeep=1 (in depth). New: ?wrow= (the namespace or task that
// is open), ?wview= (what is open in depth), ?wcharts=1 (every chart, on the
// whole screen: a section for each namespace or task, with its queues).
import { computed, ref, watch } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { partialText } from '@/composables/usePartial'
import { clock, stamp, useWindow } from '@/console/useWindow'
import { FALLBACK_TITLE, useWorkloadPage } from '@/console/useWorkloadPage'
import { COMPARE, MEASURES, TABS, emptyName, measureOf, parts, readCall, rootName, rowName, scopeOf } from '@/console/workload/workloadViews'
import { describeApiError } from '@/api/errors'
import { MEASURE_WORDS, change, comparedWords } from '@/console/workload/workloadTrend'
import { rate, span as spanOf } from '@/console/words'
import PageHead from '@/frame/PageHead.vue'
import { isPhone, isStacked } from '@/frame/useLayout'
import QApi from '@/ui/QApi.vue'
import QBoard from '@/ui/QBoard.vue'
import QChart from '@/ui/QChart.vue'
import QChartsPanel from '@/ui/QChartsPanel.vue'
import QIcon from '@/ui/QIcon.vue'
import QMid from '@/ui/QMid.vue'
import QNumbers from '@/ui/QNumbers.vue'
import QPick from '@/ui/QPick.vue'
import QRing from '@/ui/QRing.vue'
import QSeg from '@/ui/QSeg.vue'
import QSkel from '@/ui/QSkel.vue'
import QState from '@/ui/QState.vue'
import QTabs from '@/ui/QTabs.vue'
import { plainValue } from '@/ui/chartMath'
import { bytes, plural, whole } from '@/ui/numbers'
import { closeField, useOpen } from '@/ui/useOpen'
import ActivityMap from './ActivityMap.vue'
import DeepTab from './DeepTab.vue'
import LookList from './LookList.vue'
import WorkDetail from './WorkDetail.vue'
import WorkTable from './WorkTable.vue'
import { useWorkSort } from './useWorkSort'
import { useNamespaceScope } from '@/composables/useNamespaceScope'
import { spellNs } from '@/console/namespaces'

const route = useRoute()
const router = useRouter()
const { win, range } = useWindow()

// ---- the address; on the way to another page it is already that page's ----
const query = ref(route.query)
watch(() => route.query, (q) => { if (route.path === '/workload') query.value = q })
const arg = (k) => { const v = query.value[k]; const s = Array.isArray(v) ? v[0] : v; return typeof s === 'string' ? s : null }
const scope = computed(() => scopeOf(arg('wby'), arg('wkey'), arg('wlist')))
const measure = computed(() => (MEASURES.some((m) => m.id === arg('wm')) ? arg('wm') : 'push'))
const compare = computed(() => (COMPARE.includes(arg('wvs')) ? arg('wvs') : 'previous'))
const ALL_TABS = [...TABS, { id: 'activity', label: 'Activity' }, { id: 'look', label: 'Worth a look' }, { id: 'deep', label: 'In depth' }]
const tab = computed(() => (ALL_TABS.some((t) => t.id === arg('wt')) ? arg('wt') : arg('wdeep') === '1' ? 'deep' : 'work'))
const isTable = computed(() => TABS.some((t) => t.id === tab.value))
const opened = computed(() => (scope.value.level === 'queue' ? (arg('wq') ? `q:${arg('wq')}` : null) : arg('wrow') === null ? null : `g:${arg('wrow')}`))
/** This page with other choices, and nothing open. */
function at(next) {
  const q = { ...query.value, wq: undefined, wrow: undefined, ...next }
  for (const k of Object.keys(q)) if (q[k] === undefined) delete q[k]
  return { path: '/workload', query: q }
}
const byOf = (listBy) => (listBy === 'task' ? 'task' : undefined)
const narrow = (key) => at({ wby: byOf(scope.value.listBy), wlist: undefined, wkey: key, wt: isTable.value ? arg('wt') ?? undefined : undefined, wdeep: undefined, wview: undefined })
const whole_ = computed(() => at({ wkey: undefined }))

// Every chart on the whole screen: opening it is a step Back undoes (useOpen).
// Closing it goes back only to this very page: a measure picked inside stays.
const everyOpen = useOpen('wcharts', () => [])
const showEvery = computed(() => everyOpen.key.value !== null)
const closeEvery = () => closeField(route, router, 'wcharts')

const w = useWorkloadPage({
  win, scope, measure, compare, every: showEvery,
  deep: computed(() => tab.value === 'deep'),
  picked: computed(() => (opened.value?.startsWith('q:') ? opened.value.slice(2) : '')),
  group: computed(() => (opened.value?.startsWith('g:') ? opened.value.slice(2) : null)),
})
const compared = computed(() => compare.value !== 'off')
const sort = useWorkSort(w, tab, compared)
const open = useOpen({
  fields: ['wq', 'wrow'],
  read: () => opened.value,
  write: (k) => (k.startsWith('q:') ? { wq: k.slice(2) } : { wrow: k.slice(2) }),
}, () => sort.keys.value.map((k) => `${w.shownScope.value.level === 'queue' ? 'q' : 'g'}:${k}`))
const row = computed(() => (opened.value && !w.stale.value ? w.rows.value.find((r) => r.key === opened.value.slice(2)) || null : null))

// ---- the header ----
const loaded = computed(() => !!w.payload.value)
const failed = computed(() => !!w.error.value && (!loaded.value || w.stale.value))
const here = computed(() => scope.value.key)
const title = computed(() => (here.value === null ? 'Workload' : here.value || emptyName(scope.value.listBy)))
const answer = computed(() => (failed.value ? false : w.answer.value))
const facts = computed(() => {
  const named = (k) => (w.listed.value ? w.names.value[k].filter(Boolean).length : null)
  const n = (v) => (v === null ? null : whole(v))
  if (here.value === null ? w.listFailed.value : failed.value) return []
  if (here.value !== null) {
    const queues = loaded.value && !w.stale.value ? w.rows.value.length : null
    return [{ value: n(queues), label: queues === 1 ? 'queue' : 'queues' }]
  }
  return [
    { value: n(named('namespace')), label: named('namespace') === 1 ? 'namespace' : 'namespaces' },
    { value: n(named('task')), label: named('task') === 1 ? 'task' : 'tasks' },
  ]
})

// ---- the tabs and the choices ----
const looks = computed(() => w.found.value.needs.length + w.found.value.notes.length)
const tabs = computed(() => ALL_TABS.map((t) => ({
  ...t, to: at({ wt: t.id === 'work' ? undefined : t.id, wdeep: undefined, wview: undefined }),
  ...(t.id === 'look' && loaded.value && w.known.value ? { n: looks.value ? whole(looks.value) : '', ring: w.found.value.needs.length > 0 } : {}),
})))
const put = (next) => router.replace(at(next))

// The console's namespace (useNamespaceScope) and this page's, while it lists
// by namespace: one choice. A namespace picked on another page opens it here;
// opening one here, or going back to all of them, holds on the other pages.
// An address that names one wins when the page opens.
const nsScope = useNamespaceScope({ address: false })   // `wkey` says it here
function fromConsole() {
  const sc = scope.value
  if (sc.by !== 'namespace') return
  const n = nsScope.ns.value
  if (n === null && sc.key !== null) put({ wkey: undefined })
  else if (n !== null && sc.key !== n) put({ wkey: n })
}
if (scope.value.by === 'namespace' && scope.value.key !== null) nsScope.pick(spellNs(scope.value.key))
else fromConsole()
watch(() => nsScope.ns.value, fromConsole)
watch(() => [scope.value.by, scope.value.key], ([by, key]) => {
  if (by === 'namespace' && key !== nsScope.ns.value) nsScope.pick(spellNs(key))
})
// How many namespaces and tasks there are, beside their choice: the page
// header said it until the one-column frame.
const bys = computed(() => ['namespace', 'task', 'queue'].map((v) => ({
  value: v,
  label: isPhone.value ? v.charAt(0).toUpperCase() + v.slice(1) : `By ${v}`,
  n: v !== 'queue' && w.listed.value ? whole(w.names.value[v].filter(Boolean).length) : null,
})))
const setBy = (v) => put({ wby: v === 'namespace' ? undefined : v, wlist: undefined })
const places = computed(() => [
  { value: '', label: rootName(scope.value.listBy), words: true },
  ...w.names.value[scope.value.listBy].map((n) => ({ value: `=${n}`, label: n || emptyName(scope.value.listBy), words: !n })),
])
const goTo = (v) => router.push(v ? narrow(v.slice(1)) : whole_.value)
const measures = computed(() => MEASURES.filter((m) => !m.kafka || w.fetchSeen.value || measure.value === 'fetch').map((m) => ({ value: m.id, label: m.label, short: m.label.charAt(0).toLowerCase() + m.label.slice(1) })))
const againsts = computed(() => COMPARE.map((m) => {
  const words = m === 'off' ? 'nothing' : m === 'previous' ? comparedWords(m, win.value).short : m === 'yesterday' ? 'the same time yesterday' : 'the same time last week'
  // On a phone, as few words as say it: "1 h before".
  const short = m === 'yesterday' ? 'yesterday' : m === 'lastWeek' ? 'last week' : m === 'previous' && isPhone.value ? (win.value.custom ? 'just before' : `${spanOf(win.value.minutes * 60)} before`) : words
  return { value: m, label: words.charAt(0).toUpperCase() + words.slice(1), short }
}))

// ---- beside the rows: what they add up to ----
const span = computed(() => (win.value.custom ? 'In that time' : win.value.id === '1h' ? 'This hour' : w.words.value.label))
const numbers = computed(() => {
  const c = w.counts.value
  const s = w.sum.value
  const at_ = c ? Object.fromEntries([...c.now, ...c.window].map((x) => [x.k, x])) : {}
  const v = (k) => (c ? at_[k]?.v ?? '–' : null)
  const since = (k) => (w.prevDrawn.value ? change(s?.window[k] || 0, w.prevSum.value?.window[k] || 0)?.text.replace(/^–$/, '') : '')
  if (tab.value === 'footprint') {
    return [
      [
        { label: 'Queues', value: s ? whole(s.queues) : null, to: { path: '/queues' } },
        { label: 'Consumer groups', value: s ? whole(s.now.groups || 0) : null, to: { path: '/queues', query: { view: 'groups' } } },
        { label: 'Partitions', value: s ? whole(s.now.partitions || 0) : null },
      ],
      [{ label: 'On disk', value: s ? bytes(s.now.retainedBytes || 0) : null }],
      [
        { label: 'Partitions created', value: s ? whole(s.window.partitionsCreated || 0) : null, note: w.words.value.inThe },
        { label: 'Partitions deleted', value: s ? whole(s.window.partitionsDeleted || 0) : null, note: w.words.value.inThe },
      ],
    ]
  }
  const inQueues = (n) => (n == null ? '' : n ? plural(n, 'queue') : '')
  return [
    [
      { label: 'Pushed', value: v('push'), note: since('pushMessages') },
      { label: 'Delivered', value: v('pop'), note: since('popMessages') },
      ...(w.fetchSeen.value ? [{ label: 'Fetched by Kafka', value: v('fetch'), note: since('fetchMessages'), title: at_.fetch?.title }] : []),
      { label: 'Acked', value: v('ack'), note: since('ackSuccess') },
    ],
    [
      { label: 'Ack failures', value: v('ackf'), note: since('ackFailed'), needs: !!at_.ackf?.tone, title: at_.ackf?.title },
      { label: 'Empty polls', value: v('empty'), note: since('popEmpty'), title: at_.empty?.title },
      { label: 'Polls with a message', value: v('fill') },
    ],
    [
      { label: 'Waiting now', value: v('pending'), note: inQueues(w.queuesWith.value?.waiting), needs: !!at_.pending?.tone, title: at_.pending?.title, to: here.value === null ? { path: '/queues', query: { show: 'waiting' } } : undefined },
      { label: 'In flight', value: v('processing'), title: at_.processing?.title },
      { label: 'Dead letters', value: v('dlq'), note: inQueues(w.queuesWith.value?.dead), to: here.value === null ? { path: '/queues', query: { view: 'dlq' } } : undefined },
    ],
  ]
})
const notes = computed(() => w.deeper.value.notes)

// ---- what is missing from the numbers, else the order of the rows ----
const says = computed(() => {
  if (w.error.value) return { needs: true, text: `The last read failed: ${w.errorText.value} These are the numbers of ${clock(w.readAt.value)}.` }
  if (w.partial.value.length) return { needs: true, text: partialText(w.partial.value) }
  if (!w.hasGroups.value && w.groupsError.value && tab.value !== 'activity') return { needs: true, text: 'The consumer groups could not be read: nothing says who is behind.' }
  if (w.prevError.value) return { text: `${cap(w.compareLabel.value)} could not be read: ${w.prevError.value}` }
  const r = w.recorded.value
  if (r && r.share < 0.9) return { text: `Recorded since ${stamp(r.from, true)}. The rates are over that time.`, title: KEPT }
  if (compared.value && w.settled.value && w.prevKnown.value && !w.prevDrawn.value) return { text: `Too little was recorded ${w.against.value.ago} to compare with.`, title: KEPT }
  if (w.fallback.value) return { text: 'Rolled up in this browser: this broker has no workload route.', title: FALLBACK_TITLE }
  if (isTable.value) return { text: sort.says.value, order: true }
  return tab.value === 'activity' ? { text: 'Deliveries, whatever the measure.', title: 'A shade follows the square root, so a quiet row still shows' } : null
})
const KEPT = 'A broker keeps 24 hours of queue history unless QUEEN_DASH_QUEUE_RETENTION_H says more'
const cap = (s) => (s ? s.charAt(0).toUpperCase() + s.slice(1) : s)
const call = computed(() => readCall(scope.value))

// ---- the three charts ----
const charts = computed(() => {
  const list = failed.value ? [] : w.charts.value
  return [0, 1, 2].map((i) => {
    const c = list?.[i]
    if (!c) return { id: `wait${i}`, title: !i ? rootOr.value : failed.value ? MEASURE_WORDS[['push', 'pop', 'popEmpty'][i]].noun : '', words: i > 0 || here.value === null, wait: true }
    return {
      ...c, title: c.name ? c.name.text : c.id === 'all' ? rootOr.value : measureOf(c.measure).label,
      words: c.name ? !c.name.mono : c.id !== 'all' || !here.value, words_: MEASURE_WORDS[c.measure],
      open: c.key === null ? null : `${w.shownScope.value.level === 'queue' ? 'q' : 'g'}:${c.key}`,
    }
  })
})
const rootOr = computed(() => (here.value === null ? rootName(scope.value.by) : title.value))
const during = computed(() => w.words.value.inThe)

// ---- every chart, on the whole screen ----
const everyTitle = computed(() => (here.value === null ? `Every ${scope.value.listBy}, and its queues` : `Every queue in ${title.value}`))
// A name in it opens its place on this page, and leaves the charts.
const leave = (r) => { const q = { ...r.query }; delete q.wcharts; return { ...r, query: q } }
const queueAt = (key, q) => { const r = leave(narrow(key)); return { ...r, query: { ...r.query, wq: q } } }
const every = computed(() => {
  const e = w.everyCharts.value
  if (!e) return { sections: null }
  if (e.error) return { sections: [], error: describeApiError(e.error) }
  const m = w.measureNow.value
  const said = MEASURE_WORDS[m]
  const listBy = scope.value.listBy
  const label = measureOf(m).rate ? 'a second' : 'parked'
  const figure = (now) => ({ value: rate(now), words: said.after })
  const line = (points) => [{ id: 'now', label, points }]
  const named = (key) => rowName({ level: listBy, key }, listBy)
  const nothingIn = (names, one, many) => (names.length <= 4 ? `${said.none} in ${names.join(', ')}.` : `${said.none} in ${whole(names.length)} more ${names.length === 1 ? one : many}.`)
  return {
    sections: e.sections.map((s) => {
      const n = named(s.key)
      return {
        key: s.key, name: n.text, mono: n.mono, to: here.value === null ? leave(narrow(s.key)) : null,
        note: plural(s.queues, 'queue'), figures: [figure(s.now)], series: line(s.points), label: `${n.text}: ${said.after}, ${win.value.long}`,
        charts: s.charts.map((c) => ({
          key: c.key, name: c.key, mono: true, to: queueAt(s.key, c.key),
          // the number alone: its section says what it counts
          figure: { value: rate(c.now), title: `${rate(c.now)} ${said.after}` }, series: line(c.points), label: `${c.key}: ${said.after}, ${win.value.long}`,
        })),
        after: s.quiet.length ? nothingIn(s.quiet, 'queue', 'queues') : '',
      }
    }),
    after: e.idle.length && e.sections.length ? nothingIn(e.idle.map((k) => named(k).text), listBy, `${listBy}s`) : '',
    none: `${said.none} ${during.value}.`,
  }
})
</script>

<template>
  <PageHead
    icon="workload" :title="title" :name="!!here" :answer="answer" :facts="facts"
    :up="here === null ? null : { label: 'Workload', to: whole_ }"
  />

  <QBoard shape="charts">
    <section class="card b-main has-cols" :aria-label="ALL_TABS.find((t) => t.id === tab).label">
      <QTabs :tabs="tabs" :current="tab" label="What to look at" />

      <DeepTab v-if="tab === 'deep'" :w="w" :scope="scope" :narrow="narrow" />
      <template v-else>
        <div class="fbar wo-bar">
          <QSeg v-if="here === null" :model-value="scope.by" :options="bys" label="A row for each" @update:model-value="setBy" />
          <QPick v-else class="wo-in" :model-value="`=${here}`" :options="places" :prefix="scope.listBy === 'task' ? 'Task' : 'In'" :label="scope.listBy === 'task' ? 'Which task' : 'Which namespace'" mono side="bottom-start" @update:model-value="goTo" />
          <span class="grow" />
          <QPick :model-value="w.measureNow.value" :options="measures" prefix="Measure" label="What the charts draw" @update:model-value="(m) => put({ wm: m === 'push' ? undefined : m })" />
          <QPick :model-value="compare" :options="againsts" prefix="Against" label="Compare with" @update:model-value="(m) => put({ wvs: m === 'previous' ? undefined : m })" />
          <QPick v-if="isStacked && isTable" v-model="sort.choice.value" :options="sort.options.value" label="Order" icon="sort" />
        </div>

        <QState v-if="failed" title="The workload could not be read" failed :retry="w.refresh">{{ w.errorText.value }}</QState>
        <ActivityMap v-else-if="tab === 'activity'" :w="w" :win="win" :open="open" :call="call" />
        <LookList v-else-if="tab === 'look'" :w="w" :open="open" :call="call" />
        <WorkTable v-else :w="w" :tab="tab" :sort="sort" :open="open" :compared="compared" :level="scope.level" :call="call" />

        <div v-if="loaded && !failed && (says || !isPhone)" class="card-f">
          <span v-if="says" :class="{ ink2: says.needs, ell: !isPhone }" :title="says.title || says.text"><QRing v-if="says.needs" class="mark" />{{ says.text }}</span>
          <button v-if="says?.order && sort.sorted.value" class="link" type="button" @click="sort.reset()">Back to the usual order</button>
          <span class="grow" />
          <QApi v-if="!isPhone" class="wo-api" call="GET /api/v1/analytics/workload" :full="call" />
        </div>
      </template>
    </section>

    <section v-if="tab === 'deep'" class="card b-side under" aria-labelledby="wo-adds">
      <div class="card-h"><QIcon name="entities" /><h2 id="wo-adds" class="t-title">What it adds up to</h2></div>
      <ul v-if="notes.length" class="rules scroll">
        <li v-for="(n, i) in notes" :key="i"><span v-for="(p, k) in parts(n.text)" :key="k" :class="{ 'mono code-in': p.mono }">{{ p.t }}</span>{{ n.evidence ? ' ' : '' }}<span class="ink3"><span v-for="(p, k) in parts(n.evidence)" :key="k" :class="{ 'mono code-in': p.mono }">{{ p.t }}</span></span></li>
      </ul>
      <p v-else-if="w.deeper.value.loading || !w.deeper.value.at" class="note"><QSkel w="92%" /><br><QSkel w="70%" /><br><QSkel w="84%" /></p>
      <p v-else class="note">Nothing stands out: no message was lost, nothing keeps waiting, and the hour is as usual.</p>
    </section>
    <section v-else class="card b-side under" aria-labelledby="wo-sum">
      <div class="card-h">
        <QIcon :name="tab === 'footprint' ? 'queues' : 'clock'" /><h2 id="wo-sum" class="t-title">{{ tab === 'footprint' ? 'Held now' : span }}</h2><span class="grow" />
        <span v-if="tab !== 'footprint' && compared && w.prevDrawn.value" class="meta">against {{ w.against.value.short }}</span>
      </div>
      <QState v-if="failed" title="The totals could not be read" failed />
      <QNumbers v-else :class="{ dim: w.stale.value }" :groups="numbers" halves />
    </section>

    <section v-for="(c, i) in charts" :key="i" class="card chart" :class="{ 'under low': i === 2 }" :aria-labelledby="`wo-c${i}`">
      <div class="card-h">
        <QIcon name="workload" />
        <h2 :id="`wo-c${i}`" class="t-title wo-ct">
          <QSkel v-if="!c.title" :w="110" :h="12" />
          <button v-else-if="c.open" class="tlink" type="button" :title="`Open ${c.title}`" @click="open.show(c.open)"><span v-if="c.words" class="ell">{{ c.title }}</span><QMid v-else class="mono wo-cm" :text="c.title" /><QIcon name="right" sm /></button>
          <span v-else-if="c.words">{{ c.title }}</span><QMid v-else class="mono wo-cm" :text="c.title" />
        </h2>
        <span v-if="c.change" class="count">{{ c.change.text === '–' ? '' : c.change.text }}</span>
        <template v-if="i === 0 && !failed">
          <span class="grow" />
          <button class="iconbtn wo-every" type="button" :title="`${everyTitle}, on the whole screen`" :aria-label="`${everyTitle}, on the whole screen`" @click="everyOpen.show('1')"><QIcon name="wide" /></button>
        </template>
      </div>
      <QState v-if="failed" title="The history could not be read" failed />
      <div v-else class="card-b" :class="{ dim: w.stale.value }">
        <div class="figs">
          <QSkel v-if="c.wait" :w="170" />
          <template v-else>
            <span class="fig"><i /><b>{{ rate(c.now) }}</b> {{ c.words_.after }}</span>
            <span v-if="c.then !== null" class="fig s2"><i /><b>{{ rate(c.then) }}</b> {{ w.against.value.then }}</span>
          </template>
        </div>
        <QChart
          :series="c.wait ? [] : c.series" :from="win.from" :to="win.to" :live="win.live" :loading="!!c.wait" :format="rate" :axis="plainValue"
          :label="`${c.title}: ${c.wait ? '' : c.words_.after}, ${win.long}`" :empty="c.wait ? '' : `${c.words_.none} ${during}`" @zoom="range"
        />
      </div>
    </section>

    <WorkDetail v-if="row" :w="w" :row="row" :win="win" :narrow="narrow" @close="open.close()" @zoom="range" />
  </QBoard>

  <QChartsPanel
    :open="showEvery" :title="everyTitle" :sub="win.long" :sections="every.sections" :after="every.after" :none="every.none"
    :error="every.error || ''" :retry="w.refresh" :from="win.from" :to="win.to" :live="win.live" :format="rate" :axis="plainValue"
    @close="closeEvery"
  >
    <template #head>
      <QPick :model-value="w.measureNow.value" :options="measures" prefix="Measure" label="What the charts draw" @update:model-value="(m) => put({ wm: m === 'push' ? undefined : m })" />
    </template>
  </QChartsPanel>
</template>

<style>
.wo-ct { display: flex; }
.wo-ct .tlink { max-width: calc(100% + 16px); min-width: 0; }
.wo-cm { font-size: var(--t-body); }
.wo-every { margin: -6px -6px -6px 0; }
@container cols (max-width: 800px) {
  /* the choices without the words before them */
  .wo-bar .pick .k { display: none; }
  .wo-bar .pick .ell > span:last-child { display: inline-block; max-width: 100%; overflow: hidden; text-overflow: ellipsis; vertical-align: top; }
  .wo-bar .pick .ell > span:last-child:not(.mono)::first-letter { text-transform: uppercase; }
  .wo-api { display: none; }
}
@media (max-width: 719.98px) {
  .wo-bar > .grow { display: none; }
  .wo-bar .pick:not(.only) { flex: 1 1 0; padding-left: 14px; }
  .wo-bar .wo-in .pick:not(.only) { flex: 1 0 100%; }
}
</style>
