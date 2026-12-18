<script setup>
// Every queue: its state (only when there is one to say), what waits, how old
// the oldest is, what arrives and its last hour; more columns where there is
// room. What needs you comes first, then the busiest; a click on a column
// sorts, and either way the order is taken once: numbers change in place and
// no row moves while you look. Beside it, what each namespace stores (a click
// narrows the list) and the queues that keep every message.
import { computed, nextTick, ref, watch } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import PageHead from '@/frame/PageHead.vue'
import { useFrame } from '@/frame/useFrame'
import { isPhone, isStacked } from '@/frame/useLayout'
import QBoard from '@/ui/QBoard.vue'
import QFind from '@/ui/QFind.vue'
import QNsPick from '@/ui/QNsPick.vue'
import QIcon from '@/ui/QIcon.vue'
import QMid from '@/ui/QMid.vue'
import QMore from '@/ui/QMore.vue'
import QPick from '@/ui/QPick.vue'
import QRing from '@/ui/QRing.vue'
import QSeg from '@/ui/QSeg.vue'
import QSkelRows from '@/ui/QSkelRows.vue'
import QSpark from '@/ui/QSpark.vue'
import QState from '@/ui/QState.vue'
import QTabs from '@/ui/QTabs.vue'
import { vFit } from '@/ui/fit'
import { bytes, plural, short, whole } from '@/ui/numbers'
import { makeRowClick, useMore } from '@/ui/rows'
import { acksText } from '@/composables/queueOps'
import { HOUR_S, SORTS } from '@/console/queues/queuesView'
import { placesOf } from '@/console/cluster/catalog'
import { useQueuesPage } from '@/console/useQueuesPage'
import { clock } from '@/console/useWindow'
import { rate, span } from '@/console/words'
import NewQueue from './NewQueue.vue'
import SetRetention from './SetRetention.vue'
import { useQueuesTabs } from './tabs'

const route = useRoute()
const router = useRouter()
const frame = useFrame()
const tabs = useQueuesTabs()
const q = useQueuesPage()
const where = computed(() => frame.cluster.value.name)
const rowClick = makeRowClick(router)
const canMake = computed(() => frame.can('queueAdmin'))

// ---- the header ----
const answer = computed(() => {
  const v = q.verdict.value
  if (v.kind === 'issues') return { text: `${whole(v.count)} need${v.count === 1 ? 's' : ''} you`, needs: true, act: () => { q.showAll(); q.show.value = 'needs' }, title: 'Show the queues that need you' }
  if (v.kind === 'tenant') return { text: 'Acks are failing', needs: true, to: { path: '/queues', query: { view: 'dlq' } }, title: `${whole(v.failed)} of ${whole(v.total)} acks failed in the last hour, across queues` }
  if (v.kind === 'fine') return { text: q.rows.value.length ? 'All of them drain' : 'None yet' }
  return q.listError.value || q.groupsError.value ? false : null
})
const facts = computed(() => {
  if (q.listError.value) return []
  const ok = q.loaded.value
  const sum = (pick) => (ok ? q.rows.value.reduce((s, r) => s + (r[pick] || 0), 0) : null)
  const parts = sum('partitions')
  const stored = sum('stored')
  return [
    { value: parts == null ? null : whole(parts), label: parts === 1 ? 'partition' : 'partitions' },
    ...(stored !== 0 ? [{ value: stored == null ? null : bytes(stored), label: 'stored' }] : []),
  ]
})

// ---- the actions: New queue (also ?do=new, from the Actions menu) ----
const creating = ref(false)
const retaining = ref(false)
watch(() => route.query.do, (what) => {
  if (what !== 'new') return
  if (canMake.value) creating.value = true
  const query = { ...route.query }
  delete query.do
  router.replace({ query })
}, { immediate: true })

// ---- the list ----
const more = useMore(q.list, () => `${q.find.value}|${q.show.value}|${q.ns.value}`)
const box = ref(null)
watch([q.find, q.show, q.ns], () => { if (box.value) box.value.scrollTop = 0 })
// Back from a queue, or just made: its row is lit and in view.
let lit = ''
watch([q.list, q.visited], () => {
  if (!q.visited.value || lit === q.visited.value) return
  const i = q.list.value.findIndex((r) => r.name === q.visited.value)
  if (i < 0) return
  lit = q.visited.value
  more.reach(i)
  nextTick(() => document.querySelector(`[data-queue="${CSS.escape(lit)}"]`)?.scrollIntoView({ block: 'nearest' }))
}, { immediate: true })

const shows = computed(() => [
  { value: 'all', label: 'All' },
  { value: 'needs', label: 'Needs you', n: q.counts.value.needs == null ? null : whole(q.counts.value.needs) },
  { value: 'waiting', label: 'Waiting', n: q.counts.value.waiting == null ? null : whole(q.counts.value.waiting) },
])
const to = (name, tab) => ({ path: `/queues/${encodeURIComponent(name)}`, ...(tab ? { query: { tab } } : {}) })
const perS = (hour) => {
  if (hour == null) return '–'
  const v = hour / HOUR_S
  return v > 0 && v < 0.01 ? '<0.01' : rate(v)
}
const dim = (v) => (v ? 'ink2' : 'ink3')
const sparkTop = (line) => Math.max(6, Math.max(...line) * 1.08)
function why(r) {
  const s = r.state
  if (!s) return ''
  if (s.kind === 'acks') return acksText(r.issue?.ops).replace(/^./, (c) => c.toUpperCase()) + ' in the last hour'
  if (s.kind === 'lag') return `${r.reader?.label || 'A group'} is ${span(r.issue?.lag || r.lag || 0)} behind, with ${whole(r.pending)} waiting`
  if (s.kind === 'noReader') return r.issue?.unread ? `${whole(r.issue.unread)} waiting on partitions that no group or reader takes` : `${whole(r.pending)} waiting, and no consumer group reads it`
  if (s.kind === 'catching') return `${whole(r.pending)} waiting; at this pace it clears in ${s.eta < 60 ? 'under a minute' : `about ${span(s.eta)}`}`
  return s.title || ''
}
const groupsWord = (r) => (!r.groupsKnown ? '–' : r.named ? whole(r.named) : r.queueMode ? 'queue mode' : '0')

// ---- the columns: a click sorts ----
const HEADS = [
  { key: 'name', label: 'Queue', cls: 'c-name' },
  { label: 'State', cls: 'c-state' },
  { key: 'waiting', label: 'Waiting', cls: 'r' },
  { key: 'oldest', label: 'Oldest', cls: 'r' },
  { key: 'in', label: 'In /s', cls: 'r c-in' },
  { key: 'acked', label: 'Acked /s', cls: 'r c-more' },
  { key: 'dead', label: 'Dead', cls: 'r c-in' },
  { key: 'partitions', label: 'Partitions', cls: 'r c-more' },
  { key: 'groups', label: 'Groups', cls: 'r c-more' },
  { label: 'In, last hour', cls: 'c-line' },
]
const dir = (key) => (q.sort.value?.key === key ? q.sort.value.dir : '')
const ariaSort = (key) => ({ asc: 'ascending', desc: 'descending' })[dir(key)] || 'none'
const sortOptions = [{ value: 'usual', label: 'Needs you first' }, ...Object.entries(SORTS).map(([value, s]) => ({ value, label: s.label }))]
const sortKey = computed({ get: () => q.sort.value?.key || 'usual', set: (k) => q.sortTo(k) })
const order = computed(() => {
  const s = q.sort.value
  if (!s) return 'What needs you, then the busiest. Rows never move while you look.'
  const way = s.key === 'name' ? (s.dir === 'asc' ? 'A to Z' : 'Z to A') : s.dir === 'desc' ? 'largest first' : 'smallest first'
  return `By ${SORTS[s.key].label.toLowerCase()}, ${way}, as of ${clock(q.rankAt.value)}.`
})
const said = computed(() => {
  if (!q.narrowed.value) return order.value
  const inNs = q.ns.value === null ? '' : q.ns.value === '' ? ' with no namespace' : ` in ${q.ns.value}`
  return `${whole(q.list.value.length)} of ${plural(q.rows.value.length, 'queue')}${inNs}`
})
const nothing = computed(() => {
  if (q.find.value.trim()) return `No queue matches “${q.find.value.trim()}”.`
  return { needs: 'No queue needs you.', waiting: 'Nothing waits in any queue.' }[q.show.value] || 'There is nothing here.'
})

// ---- beside the list ----
const out = ref({})
const allSpaces = ref(false)
const most = computed(() => q.spaces.value[0]?.bytes || 1)
const spaces = computed(() => (isStacked.value && !allSpaces.value ? q.spaces.value.slice(0, 8) : q.spaces.value))
const spacesOut = computed(() => (allSpaces.value ? 0 : q.spaces.value.length - spaces.value.length + (out.value.ns || 0)))
// in a cluster of sub-clusters, where each namespace lives: a quiet fact where the namespaces are named
const places = computed(() => placesOf(frame.catalog.value.data))
const placeOf = (ns) => places.value.get(ns || '')
const KEEP = 4
const keptBytes = computed(() => q.keepers.value.reduce((s, r) => s + (r.stored || 0), 0))
</script>

<template>
  <PageHead icon="queues" title="Queues" :answer="answer" :facts="facts">
    <button v-if="canMake" class="btn second" type="button" aria-haspopup="dialog" aria-label="New queue" @click="creating = true">
      <span class="bi always"><QIcon name="plus" sm /></span><span class="bt">New queue</span>
    </button>
  </PageHead>

  <QBoard shape="list">
    <section class="card b-main ql-card" aria-label="Queues">
      <QTabs :tabs="tabs" current="queues" label="Lists of this page" />
      <div class="fbar ql-bar">
        <QFind v-model="q.find.value" label="Find a queue" placeholder="Find a queue" slash />
        <QNsPick :scope="q.scope" :places="places.size ? places : null" />
        <QPick v-if="isStacked" v-model="sortKey" :options="sortOptions" label="Order" icon="sort" />
        <QSeg v-model="q.show.value" :options="shows" label="Show" />
      </div>

      <QState v-if="q.listError.value" title="The queues could not be read" failed :retry="q.refresh">{{ q.listError.value }}</QState>

      <div v-else-if="!q.judged.value && !q.groupsError.value" class="list-s" aria-busy="true">
        <p v-if="!isPhone" class="lab ql"><span v-for="h in HEADS" :key="h.label" :class="h.cls">{{ h.label }}</span></p>
        <QSkelRows v-if="isPhone" :rows="9" line="small-row" :cols="['70%', { r: 40 }, '40%', { r: 60 }]" call="GET /api/v1/resources/queues" />
        <QSkelRows
          v-else :rows="16" line="ql" call="GET /api/v1/resources/queues"
          :cols="[{ w: '64%', cls: 'c-name' }, null, { r: 26 }, { r: 40 }, { r: 26, cls: 'c-in' }, { r: 26, cls: 'c-more' }, { r: 18, cls: 'c-in' }, { r: 30, cls: 'c-more' }, { r: 14, cls: 'c-more' }, { w: '100%', cls: 'c-line' }]"
        />
      </div>

      <QState v-else-if="!q.rows.value.length" title="There are no queues yet">
        The first push to a name makes its queue, with the default options. To choose them, make the queue first.
        <template v-if="canMake" #act><button class="btn second" type="button" @click="creating = true">New queue</button></template>
      </QState>

      <div v-else ref="box" class="list-s scroll" :role="isPhone ? 'list' : 'table'" aria-label="Queues" tabindex="-1">
        <div v-if="!isPhone" class="lab ql" role="row">
          <span v-for="h in HEADS" :key="h.label" role="columnheader" :class="h.cls" :aria-sort="h.key ? ariaSort(h.key) : undefined">
            <button v-if="h.key" class="sort-by" :class="{ on: dir(h.key) }" type="button" :title="dir(h.key) ? undefined : `Sort by ${SORTS[h.key].label.toLowerCase()}`" @click="q.sortBy(h.key)">
              {{ h.label }}<span v-if="dir(h.key)" aria-hidden="true">{{ dir(h.key) === 'desc' ? '↓' : '↑' }}</span>
            </button>
            <template v-else>{{ h.label }}</template>
          </span>
        </div>

        <template v-if="isPhone">
          <RouterLink
            v-for="r in more.shown.value" :key="r.name" class="line small-row" :class="{ lit: r.name === q.visited.value }" role="listitem" :to="to(r.name)" :data-queue="r.name"
            @click="q.visited.value = r.name"
          >
            <QMid class="name" :text="r.name" />
            <span class="r" :class="r.pending ? (r.state ? 'ink' : 'ink2') : 'ink3'">{{ r.feedOnly ? '' : r.pending ? `${short(r.pending)} waiting` : '' }}</span>
            <span class="small-sub">
              <span v-if="r.state" class="state" :class="{ calm: !r.state.tone }"><QRing :grey="!r.state.tone" />{{ r.state.word }}</span>
              <span v-else class="ink3">{{ r.inHour ? `${perS(r.inHour)} a second in` : 'quiet' }}</span>
              <span v-if="r.dead" class="ink3">{{ short(r.dead) }} dead</span>
            </span>
            <span class="r ink2">{{ r.pending && r.lag ? span(r.lag) : '' }}</span>
          </RouterLink>
        </template>

        <template v-else>
          <div v-if="q.totals.value" class="line ql ql-sum" role="row">
            <span class="c-name" role="rowheader">All {{ whole(q.list.value.length) }} listed</span>
            <span class="c-state" role="cell" />
            <span class="r" role="cell">{{ short(q.totals.value.pending) }}</span>
            <span class="r" role="cell">{{ q.totals.value.lag ? span(q.totals.value.lag) : '–' }}</span>
            <span class="r c-in" role="cell">{{ perS(q.totals.value.inHour) }}</span>
            <span class="r c-more" role="cell">{{ perS(q.totals.value.ackHour) }}</span>
            <span class="r c-in" role="cell">{{ short(q.totals.value.dead) }}</span>
            <span class="r c-more" role="cell">{{ short(q.totals.value.partitions) }}</span>
            <span class="r c-more" role="cell">{{ q.totals.value.groups ?? '–' }}</span>
            <span class="c-line" role="cell"><QSpark v-if="q.totals.value.inHour && q.totals.value.spark?.length > 1" :values="q.totals.value.spark" :top="sparkTop(q.totals.value.spark)" /></span>
          </div>
          <div
            v-for="r in more.shown.value" :key="r.name" class="line click ql" :class="{ lit: r.name === q.visited.value }" role="row" :data-queue="r.name"
            @click="q.visited.value = r.name; rowClick($event, to(r.name))"
          >
            <span class="c-name" role="rowheader">
              <RouterLink class="name" :to="to(r.name)"><QMid :text="r.name" /></RouterLink>
              <span v-if="r.from" class="tag ell" :title="`Reads ${r.sources.join(', ')}`">{{ r.from }}</span>
            </span>
            <span class="c-state" role="cell"><span v-if="r.state" class="state" :class="{ calm: !r.state.tone }" :title="why(r)"><QRing :grey="!r.state.tone" />{{ r.state.word }}</span></span>
            <span class="r" role="cell" :class="r.pending && !r.feedOnly ? (r.state ? 'ink' : 'ink2') : 'ink3'" :title="r.pending > 99999 && !r.feedOnly ? whole(r.pending) : undefined">{{ r.feedOnly ? '–' : short(r.pending) }}</span>
            <span class="r" role="cell" :class="dim(r.lag)">{{ r.lag ? span(r.lag) : '–' }}</span>
            <span class="r c-in" role="cell" :class="dim(r.inHour)">{{ perS(r.inHour) }}</span>
            <span class="r c-more" role="cell" :class="dim(r.ackHour)">{{ perS(r.ackHour) }}</span>
            <span class="r c-in" role="cell">
              <RouterLink v-if="r.dead" class="in" :to="{ path: '/queues', query: { view: 'dlq', queue: r.name } }" title="Its dead letters">{{ short(r.dead) }}</RouterLink>
              <span v-else class="ink3">{{ r.dead === 0 ? '0' : '–' }}</span>
            </span>
            <span class="r c-more" role="cell" :class="dim(r.partitions)">{{ short(r.partitions) }}</span>
            <span class="r c-more" role="cell" :class="dim(r.named)">{{ groupsWord(r) }}</span>
            <span class="c-line" role="cell"><QSpark v-if="r.inHour > 0 && r.spark?.length > 1" :values="r.spark" :top="sparkTop(r.spark)" :label="`${whole(r.inHour)} arrived in the last hour`" /></span>
          </div>
        </template>

        <p v-if="!q.list.value.length" class="none">{{ nothing }}</p>
        <QMore :more="more" noun="queues" />
      </div>

      <div v-if="q.loaded.value && q.rows.value.length" class="card-f">
        <template v-if="q.stale.value"><QRing /><span class="ink2">The last read failed. This is the list of {{ clock(q.stale.value.at) }}.</span></template>
        <template v-else-if="q.groupsError.value"><QRing /><span class="ink2">The consumer groups did not answer, so what needs you is not known.</span></template>
        <template v-else-if="q.noTraffic.value"><QRing /><span class="ink2">The last hour did not load, so rates are missing and failing acks cannot be seen.</span></template>
        <template v-else>
          <span>{{ said }}</span>
          <button v-if="q.narrowed.value" class="link" type="button" @click="q.showAll()">Show every queue</button>
          <button v-else-if="q.sort.value" class="link" type="button" @click="q.sortTo('usual')">Back to the usual order</button>
          <button v-else-if="q.aged.value" class="link" type="button" @click="q.takeOrder()">Order them again</button>
        </template>
        <span class="grow" />
        <span class="api ql-api">GET /api/v1/resources/queues</span>
      </div>
    </section>

    <div class="b-side pair" :class="{ two: q.keepers.value.length }">
      <section class="card ql-spaces" aria-labelledby="ql-spaces">
        <div class="card-h"><QIcon name="entities" /><h2 id="ql-spaces" class="t-title">Namespaces</h2><span v-if="q.loaded.value" class="count">{{ whole(q.spaces.value.length) }}</span><span class="grow" /><span class="meta">stored</span></div>
        <div v-if="!q.loaded.value" class="list-b" aria-busy="true">
          <QSkelRows v-if="!q.listError.value" :rows="isStacked ? 5 : 9" line="ql-ns" bare :cols="['56%', { w: '100%' }, { r: 46 }]" />
        </div>
        <div v-else :key="String(allSpaces)" v-fit="(o) => { out = o }" :class="allSpaces && !isStacked ? 'list-s scroll' : 'list-b'">
          <button
            v-for="s in spaces" :key="s.ns" class="line bare ql-ns" type="button" data-kind="ns" :aria-pressed="q.ns.value === s.ns"
            :title="`${q.ns.value === s.ns ? 'Show every queue' : 'Show only its queues'}${placeOf(s.ns) != null ? `. It lives in sub-cluster ${placeOf(s.ns)}` : ''}`" @click="q.pickNs(s.ns)"
          >
            <span class="ql-nsn"><span class="name" :class="{ words: !s.ns }">{{ s.ns || 'no namespace' }}</span><span class="ink3">{{ whole(s.queues) }}</span><span v-if="placeOf(s.ns) != null" class="ql-nsc">sub-cluster {{ placeOf(s.ns) }}</span></span>
            <span class="level"><i :style="{ width: `${((s.bytes || 0) / most) * 100}%` }" /></span>
            <span class="r ink2">{{ bytes(s.bytes) }}</span>
          </button>
        </div>
        <div v-if="q.loaded.value && q.spaces.value.length" class="card-f">
          <span>A click filters the list</span><span class="grow" />
          <button v-if="spacesOut > 0" class="link" type="button" @click="allSpaces = true">{{ whole(spacesOut) }} more <QIcon name="right" sm /></button>
        </div>
      </section>

      <section v-if="q.keepers.value.length" class="card" aria-labelledby="ql-keep">
        <div class="card-h"><QIcon name="clock" /><h2 id="ql-keep" class="t-title">Keep every message</h2><span class="count">{{ whole(q.keepers.value.length) }}</span></div>
        <p class="note">No rule ever deletes a message of {{ q.keepers.value.length === 1 ? 'this queue, so it' : 'these, so they' }} never {{ q.keepers.value.length === 1 ? 'shrinks' : 'shrink' }}: {{ bytes(keptBytes) }} now.</p>
        <RouterLink v-for="r in q.keepers.value.slice(0, KEEP)" :key="r.name" class="line bare ql-keep" :to="to(r.name, 'settings')">
          <QMid class="name" :text="r.name" /><span class="r ink2">{{ bytes(r.stored) }}</span>
        </RouterLink>
        <div class="card-f">
          <button v-if="canMake" class="btn second" type="button" aria-haspopup="dialog" @click="retaining = true">Set a retention</button>
          <span class="grow" />
          <button v-if="q.keepers.value.length > KEEP && canMake" class="link" type="button" aria-haspopup="dialog" @click="retaining = true">{{ whole(q.keepers.value.length - KEEP) }} more <QIcon name="right" sm /></button>
        </div>
      </section>
    </div>
  </QBoard>

  <NewQueue :open="creating" :where="where" :namespaces="q.namespaces.value" :tasks="q.tasks.value" @close="creating = false" @created="q.reveal($event)" />
  <SetRetention :open="retaining" :where="where" :queues="q.keepers.value" @close="retaining = false" @saved="q.refresh()" />
</template>

<style>
/* how wide the card is says which columns there are, whatever the frame around it */
.ql-card { container: queues / inline-size; }
.ql { grid-template-columns: minmax(0, 1fr) 124px 58px 74px 48px 48px 96px; }
.ql > .c-more { display: none; }
.ql > .c-name { display: flex; flex-wrap: wrap; align-items: baseline; gap: 0 10px; min-width: 0; height: 20px; overflow: hidden; }
.ql > .c-name > * { max-width: 100%; line-height: 20px; }
.sk-rows > .ql > .c-name { align-items: center; }
.lab.ql > .c-name { height: auto; }
.lab.ql > .c-name > * { line-height: inherit; }
.ql > .c-state { overflow: hidden; }
.line.lit:not(:hover)::before { background: var(--hover); }
.ql-sum { color: var(--ink2); }
.ql-sum > .c-name { color: var(--ink2); }
.lab.ql > * { overflow: visible; }
.ql-ns { grid-template-columns: minmax(0, 1fr) 33% 64px; column-gap: 16px; }
.ql-nsn { display: flex; align-items: baseline; gap: 10px; min-width: 0; font-variant-numeric: tabular-nums; }
.ql-nsn .name { flex: 0 1 auto; }
/* its sub-cluster, in a cluster of them: only where the card has room for it whole */
.ql-spaces { container: qlspaces / inline-size; }
.ql-nsc { flex: none; font-size: var(--t-label); color: var(--ink3); white-space: nowrap; }
@container qlspaces (max-width: 479px) { .ql-nsc { display: none; } }
.ql-keep { grid-template-columns: minmax(0, 1fr) auto; min-height: 36px; }
@container queues (min-width: 1240px) {
  .ql { grid-template-columns: minmax(0, 1fr) 124px 60px 84px 52px 64px 52px 72px 76px 120px; column-gap: 16px; }
  .ql > .c-more { display: block; }
}
@container queues (max-width: 801px) {
  .ql { grid-template-columns: minmax(0, 1fr) 124px 58px 74px 96px; }
  .ql > .c-in, .ql-api { display: none; }
}
@container queues (max-width: 680px) {
  .ql { grid-template-columns: minmax(0, 1fr) 124px 58px 74px; }
  .ql > .c-line { display: none; }
}
@media (max-width: 719.98px) {
  .ql-keep { min-height: 44px; }
}
</style>
