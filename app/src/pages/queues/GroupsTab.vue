<script setup>
// Every consumer group: a row is a group on one queue, with its state (when
// there is one to say), what waits and how old the oldest is. What needs you
// comes first, then what waits most; like the queues, the order is taken once
// and no row moves while you look. A row opens the group beside the list;
// with none open, that column has the partitions behind for more than an age,
// of every group, furthest first.
import { computed, nextTick, ref, shallowRef, watch } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import PageHead from '@/frame/PageHead.vue'
import { useFrame } from '@/frame/useFrame'
import { isPhone, isStacked } from '@/frame/useLayout'
import QBoard from '@/ui/QBoard.vue'
import QChoose from '@/ui/QChoose.vue'
import QFind from '@/ui/QFind.vue'
import QNsPick from '@/ui/QNsPick.vue'
import QIcon from '@/ui/QIcon.vue'
import QMid from '@/ui/QMid.vue'
import QMore from '@/ui/QMore.vue'
import QPick from '@/ui/QPick.vue'
import QRing from '@/ui/QRing.vue'
import QSeg from '@/ui/QSeg.vue'
import QSkelRows from '@/ui/QSkelRows.vue'
import QState from '@/ui/QState.vue'
import QTabs from '@/ui/QTabs.vue'
import { vFit } from '@/ui/fit'
import { short, whole } from '@/ui/numbers'
import { useMore } from '@/ui/rows'
import { useOpen } from '@/ui/useOpen'
import { midCut } from '@/composables/dlqWhy'
import { useRouteState } from '@/composables/useRouteState'
import { useNamespaceScope } from '@/composables/useNamespaceScope'
import { inNs, nsByQueue } from '@/console/namespaces'
import { useQueuesStore } from '@/stores/queuesStore'
import { clock } from '@/console/useWindow'
import { factsText, span } from '@/console/words'
import {
  AGE, AGES, LAGGING_LIMIT, SHOWS, SORTS, behindRows, groupsVerdict, inOrder, inShow, keepPlaces, listed, nextSort,
  pickedRow, rowKey, snapshotOrder, stateCell, usualOrder,
} from '@/console/queues/groupsView'
import GroupAct from '@/pages/groups/GroupAct.vue'
import GroupDetail from '@/pages/groups/GroupDetail.vue'
import { useGroups } from '@/pages/groups/useGroups'
import { useQueuesTabs } from './tabs'

const route = useRoute()
const router = useRouter()
const frame = useFrame()
const tabs = useQueuesTabs()
const g = useGroups()
const canAct = computed(() => frame.can('queueAdmin'))
const where = computed(() => frame.cluster.value.name)

// ---- the address: the search, the switch and the age ----
const find = ref('')
const show = ref('all')
const age = ref(AGE)
useRouteState({ gq: find, gshow: show, gbehind: age })
watch(show, (v) => { if (!SHOWS.includes(v)) show.value = 'all' }, { immediate: true })
watch(age, (v) => { if (!AGES.includes(v)) age.value = AGE }, { immediate: true })

// ---- the list, in the order it was first read in ----
const sort = ref(null)
const rank = shallowRef(null)
const rankAt = ref(0)
function takeOrder() {
  rank.value = sort.value ? snapshotOrder(g.rows.value, sort.value) : usualOrder(g.rows.value)
  rankAt.value = Date.now()
}
watch([g.judged, g.rows], () => { if (g.judged.value && !rank.value) takeOrder() }, { immediate: true })
function sortBy(key) { sort.value = nextSort(sort.value, key); takeOrder() }
// The namespace: the console's (useNamespaceScope); a group is in it when its queue is.
const scope = useNamespaceScope()
const qs = useQueuesStore()
qs.fetchQueues({ ttlMs: 60_000 }).catch(() => {})
const byQueue = computed(() => nsByQueue(qs.queues.value))
const inScope = (r) => inNs(byQueue.value.get(r.queue), scope.ns.value)
const ordered = computed(() => inOrder(g.rows.value, rank.value))
const list = computed(() => listed(ordered.value, { find: find.value, show: show.value }).filter(inScope))
const more = useMore(list, () => `${find.value}|${show.value}|${scope.space.value}`)
const narrowed = computed(() => !!find.value.trim() || show.value !== 'all' || scope.ns.value !== null)
function showAll() { find.value = ''; show.value = 'all'; scope.pick('') }
const box = ref(null)
watch([find, show, scope.space], () => { if (box.value) box.value.scrollTop = 0 })

const count = (what) => g.rows.value.filter((r) => inScope(r) && inShow(r, what)).length
const shows = computed(() => [
  { value: 'all', label: 'All' },
  { value: 'needs', label: 'Needs you', n: g.judged.value ? whole(count('needs')) : null },
  { value: 'waiting', label: 'Waiting', n: g.loaded.value ? whole(count('waiting')) : null },
])
const cells = computed(() => more.shown.value.map((r) => {
  return {
    key: r.key, r, ...stateCell(r),
    tags: [r.kafka && 'Kafka', r.conflates && 'last value', r.filter && 'filtered'].filter(Boolean).join(', '),
    old: r.lag > 0 ? span(r.lag) : '–', dim: !(r.lag > 0) || r.sev === 'mute',
  }
}))

// ---- the header ----
const answer = computed(() => {
  const v = groupsVerdict({ rows: g.rows.value, loaded: g.judged.value, failed: !!g.error.value })
  if (v.kind === 'issues') { const n = count('needs'); return { text: `${whole(n)} need${n === 1 ? 's' : ''} you`, needs: true, title: 'Show the groups that need you', act: () => { showAll(); show.value = 'needs' } } }
  if (v.kind === 'fine') return { text: 'Every group keeps up' }
  if (v.kind === 'none') return { text: 'No group yet' }
  return g.error.value ? false : null
})
const facts = computed(() => {
  if (g.error.value) return []
  const rows = g.loaded.value ? g.rows.value.filter(inScope) : null
  const queues = rows && new Set(rows.map((r) => r.queue)).size
  return [
    { value: queues == null ? null : whole(queues), label: queues === 1 ? 'queue read' : 'queues read' },
  ]
})

// ---- the open one: ?group=, and on which of its queues ?gqueue= ----
const text = (v) => (typeof v === 'string' ? v : '')
const open = useOpen({
  fields: ['group', 'gqueue'],
  read: (q) => (text(q.group) ? pickedRow(g.rows.value, text(q.group), text(q.gqueue))?.key ?? null : null),
  write: (key) => { const [queue, group] = key.split('\u0000'); return { group, gqueue: queue } },
}, () => cells.value.map((c) => c.key))
const picked = computed(() => (open.key.value ? g.rows.value.find((r) => r.key === open.key.value) || null : null))
const also = computed(() => (picked.value && !picked.value.queueMode ? g.rows.value.filter((r) => r.name === picked.value.name && r.key !== picked.value.key).sort((a, b) => (b.waiting || 0) - (a.waiting || 0) || a.queue.localeCompare(b.queue)) : []))
const missing = computed(() => (g.loaded.value && text(route.query.group) && !picked.value ? text(route.query.group) : ''))
// Its row is there, however far down it is.
watch(open.key, (k) => { if (k) more.reach(list.value.findIndex((r) => r.key === k)) }, { immediate: true })

// ---- the partitions behind, of every group ----
const placed = shallowRef(null)
watch(age, () => { placed.value = null })
watch([g.lagging, age], () => { if (g.lagging.value) placed.value = keepPlaces(placed.value, behindRows(g.lagging.value, { min: age.value })) }, { immediate: true })
const parts = computed(() => placed.value?.list || [])
const behind = computed(() => parts.value.filter((p) => !p.gone).length)
const capped = computed(() => (g.lagging.value?.length || 0) >= LAGGING_LIMIT)
const everyPart = ref(false)
const out = ref({})
const shownParts = computed(() => (isStacked.value && !everyPart.value ? parts.value.slice(0, 8) : everyPart.value ? parts.value : parts.value.slice(0, 60)))
const partsLeft = computed(() => (everyPart.value ? 0 : parts.value.length - shownParts.value.length + (out.value.part || 0)))
const ages = AGES.map((value) => ({ value, label: span(value) }))

// ---- what you can do ----
const acting = ref(null)
function act(a) { acting.value = a.kind === 'deleteAll' ? { ...a, rows: g.rows.value.filter((r) => r.name === a.row.name) } : a }
async function acted({ call }) {
  // Closed before its row goes: without the row there is no key to close.
  if (call.method === 'DELETE') open.close()
  await g.refresh(true)
}

// ---- seek, from the Actions menu (?do=seek): first, which group ----
const choosing = ref(false)
watch(() => route.query.do, (what) => {
  if (what !== 'seek') return
  if (canAct.value) choosing.value = true
  const query = { ...route.query }
  delete query.do
  router.replace({ query })
}, { immediate: true })
const choices = computed(() => (choosing.value && g.judged.value ? ordered.value.map((r) => {
  const s = stateCell(r)
  return {
    key: r.key, name: r.label, as: r.queueMode ? 'words' : '', sub: r.queue, state: s.words, needs: s.needs,
    value: r.waiting ? `${short(r.waiting)} waiting` : '', note: r.lag > 0 ? span(r.lag) : '',
  }
}) : null))
// It opens beside the list too, so what it does is seen. Its row has the focus
// before the dialog opens: that is where it goes back.
async function chose(key) {
  choosing.value = false
  const row = g.rows.value.find((r) => r.key === key)
  if (!row) return
  open.show(key)
  await nextTick()
  act({ kind: 'seek', row })
}

const HEADS = [
  { key: 'group', label: 'Group' }, { key: 'queue', label: 'Queue it reads', cls: 'c-queue' }, { label: 'State', cls: 'c-state' },
  { key: 'waiting', label: 'Waiting', cls: 'r' }, { key: 'oldest', label: 'Oldest', cls: 'r' },
]
const dir = (key) => (sort.value?.key === key ? sort.value.dir : '')
const ariaSort = (key) => ({ asc: 'ascending', desc: 'descending' })[dir(key)] || 'none'
const sortOptions = [{ value: 'usual', label: 'Needs you first' }, ...Object.entries(SORTS).map(([value, s]) => ({ value, label: s.label }))]
const sortKey = computed({ get: () => sort.value?.key || 'usual', set: (k) => { sort.value = k === 'usual' ? null : nextSort(null, k); takeOrder() } })
const said = computed(() => {
  if (narrowed.value) return `${whole(list.value.length)} of ${whole(g.rows.value.length)} groups`
  const s = sort.value
  // How many queues they read: the page header said it until the one-column frame.
  if (!s) return [factsText(facts.value), 'What needs you, then what waits most. Rows never move while you look.'].filter(Boolean).join('. ')
  return `By ${SORTS[s.key].label.toLowerCase()}, ${SORTS[s.key].text ? (s.dir === 'asc' ? 'A to Z' : 'Z to A') : s.dir === 'desc' ? 'largest first' : 'smallest first'}, as of ${clock(rankAt.value)}.`
})
</script>

<template>
  <PageHead icon="queues" title="Queues" :answer="answer" :facts="facts" />

  <QBoard shape="list">
    <section class="card b-main gl-card" aria-label="Consumer groups">
      <QTabs :tabs="tabs" current="groups" label="Lists of this page" />
      <div class="fbar">
        <QFind v-model="find" label="Find a group, or a queue" placeholder="Find a group, or a queue" slash />
        <QNsPick :scope="scope" />
        <QPick v-if="isStacked" v-model="sortKey" :options="sortOptions" label="Order" icon="sort" />
        <QSeg v-model="show" :options="shows" label="Show" />
      </div>

      <QState v-if="g.error.value" title="The consumer groups could not be read" failed :retry="() => g.refresh(true)">{{ g.error.value }}</QState>
      <div v-else-if="!g.judged.value" class="list-s" aria-busy="true">
        <p v-if="!isPhone" class="lab gl"><span v-for="h in HEADS" :key="h.label" :class="h.cls">{{ h.label }}</span></p>
        <QSkelRows v-if="isPhone" :rows="9" line="small-row" :cols="['60%', { r: 40 }, '70%', { r: 60 }]" call="GET /api/v1/consumer-groups" />
        <QSkelRows v-else :rows="16" line="gl" :cols="['70%', { w: '74%', cls: 'c-queue' }, null, { r: 26 }, { r: 48 }]" call="GET /api/v1/consumer-groups" />
      </div>
      <QState v-else-if="!g.rows.value.length && g.lacks.value" title="No consumer group in what was read">There may be some in the part of the cluster that is missing here.</QState>
      <QState v-else-if="!g.rows.value.length" title="No consumer group has read a queue yet">A group appears with the first read that names it. A read that names none shows as queue mode.</QState>

      <div v-else ref="box" class="list-s scroll" :role="isPhone ? undefined : 'table'" aria-label="Consumer groups" tabindex="-1">
        <div v-if="!isPhone" class="lab gl" role="row">
          <span v-for="h in HEADS" :key="h.label" role="columnheader" :class="h.cls" :aria-sort="h.key ? ariaSort(h.key) : undefined">
            <button v-if="h.key" class="sort-by" :class="{ on: dir(h.key) }" type="button" @click="sortBy(h.key)">{{ h.label }}<span v-if="dir(h.key)" aria-hidden="true">{{ dir(h.key) === 'desc' ? '↓' : '↑' }}</span></button>
            <template v-else>{{ h.label }}</template>
          </span>
        </div>
        <template v-if="isPhone">
          <button v-for="c in cells" :key="c.key" class="line small-row" type="button" :data-key="c.key" :aria-current="open.is(c.key)" aria-haspopup="dialog" @click="open.toggle(c.key)">
            <span class="name" :class="{ words: c.r.queueMode }">{{ c.r.label }}</span>
            <span class="r" :class="c.r.waiting ? (c.words ? 'ink' : 'ink2') : 'ink3'">{{ c.r.waiting ? `${short(c.r.waiting)} waiting` : '' }}</span>
            <span class="small-sub"><span v-if="c.words" class="state" :class="{ calm: !c.needs }"><QRing :grey="!c.needs" />{{ c.words }}</span><QMid class="mono ink3" :text="c.r.queue" :end="10" /></span>
            <span class="r ink2">{{ c.r.lag > 0 ? c.old : '' }}</span>
          </button>
        </template>
        <div v-for="c in isPhone ? [] : cells" :key="c.key" class="line click gl" role="row" :data-key="c.key" :aria-current="open.is(c.key)" @click="open.toggle(c.key)">
          <span class="gl-g" role="rowheader">
            <button class="open" :class="{ words: c.r.queueMode }" type="button" :aria-expanded="open.is(c.key)"><QMid :text="c.r.label" /></button>
            <span v-if="c.tags" class="tag" :title="c.r.filter?.where || undefined">{{ c.tags }}</span>
          </span>
          <span class="c-queue" role="cell"><QMid class="name soft" :text="c.r.queue" :end="10" /></span>
          <span class="c-state" role="cell"><span v-if="c.words" class="state" :class="{ calm: !c.needs }" :title="c.title"><QRing :grey="!c.needs" />{{ c.words }}</span></span>
          <span class="r c-wait" role="cell" :class="c.r.waiting ? (c.words ? 'ink' : 'ink2') : 'ink3'">{{ short(c.r.waiting) }}</span>
          <span class="r c-old" role="cell" :class="c.dim ? 'ink3' : 'ink2'">{{ c.old }}</span>
        </div>
        <p v-if="!list.length" class="none">{{ find.trim() ? `No group matches “${find.trim()}”.` : show === 'needs' ? 'No group needs you.' : 'Nothing waits for any group.' }}</p>
        <QMore :more="more" noun="groups" />
      </div>

      <div v-if="g.loaded.value && g.rows.value.length" class="card-f">
        <template v-if="g.stale.value"><QRing /><span class="ink2">The last read failed. These are the groups of {{ clock(g.stale.value.at) }}.</span></template>
        <template v-else-if="missing && g.lacks.value"><span class="ink2" role="status">No consumer group called <span class="mono">{{ missing }}</span> in what was read.</span></template>
        <template v-else-if="missing"><span class="ink2" role="status">There is no consumer group called <span class="mono">{{ missing }}</span>.</span></template>
        <template v-else>
          <span>{{ said }}</span>
          <button v-if="narrowed" class="link" type="button" @click="showAll">Show every group</button>
          <button v-else-if="sort" class="link" type="button" @click="sortKey = 'usual'">Back to the usual order</button>
        </template>
        <span class="grow" /><span class="api gl-api">GET /api/v1/consumer-groups</span>
      </div>
    </section>

    <div class="b-side">
      <section class="card under" aria-labelledby="gl-behind">
        <div class="card-h"><QIcon name="clock" /><h2 id="gl-behind" class="t-title">Partitions behind</h2><span v-if="g.lagging.value" class="count">{{ whole(behind) }}{{ capped && behind >= LAGGING_LIMIT ? '+' : '' }}</span></div>
        <div class="fbar gl-ages"><span class="t-sec ink3">for more than</span><QSeg v-model="age" :options="ages" label="Behind for more than" /></div>
        <p class="lab gl-p"><span>Partition, and its group</span><span class="r">Waiting</span><span class="r">Oldest</span></p>
        <p v-if="g.lagError.value && !g.lagging.value" class="none" role="alert">They could not be read: {{ g.lagError.value }}</p>
        <div v-else-if="!g.lagging.value" class="list-b" aria-busy="true"><QSkelRows :rows="isStacked ? 5 : 10" line="gl-p" bare :cols="['62%', { r: 28 }, { r: 60 }]" call="GET /api/v1/consumer-groups/lagging" /></div>
        <div v-else :key="String(everyPart)" v-fit="(o) => { out = o }" :class="everyPart && !isStacked ? 'list-s scroll' : 'list-b'">
          <p v-if="!parts.length" class="none">None: no partition of any group is behind that long.</p>
          <button
            v-for="p in shownParts" :key="p.key" class="line bare two-rows gl-p" type="button" data-kind="part" :title="`${p.partition}: open ${p.label} on ${p.queue}`"
            @click="open.show(rowKey(p.group, p.queue))"
          >
            <span class="two-l"><span class="name" :class="{ soft: p.gone }">{{ midCut(p.partition, 40) }}</span><span class="sub"><span class="ell" :class="{ mono: !p.queueMode }" style="font-size: inherit">{{ p.label }}</span></span></span>
            <span class="r" :class="p.gone ? 'ink3' : 'ink2'">{{ p.gone ? '–' : short(p.waiting) }}</span>
            <span class="r" :class="p.gone ? 'ink3' : 'ink2'">{{ p.gone ? 'caught up' : span(p.lag) }}</span>
          </button>
        </div>
        <div class="card-f">
          <span>Of every group, the furthest first</span><span class="grow" />
          <button v-if="partsLeft > 0" class="link" type="button" @click="everyPart = true">{{ whole(partsLeft) }} more <QIcon name="right" sm /></button>
        </div>
      </section>
    </div>

    <GroupDetail
      v-if="picked" :row="picked" :also="also" :lagging="g.lagging.value" :lag-error="g.lagError.value" :can-act="canAct"
      @close="open.close()" @act="act" @go="open.show($event)"
    />
  </QBoard>

  <QChoose
    :open="choosing" title="Seek which group?" :where="where" hint="Find a group, or a queue" :rows="choices" none="No consumer group has read a queue yet."
    :failed="g.error.value ? `The consumer groups could not be read. ${g.error.value}` : ''" @pick="chose" @cancel="choosing = false"
  />
  <GroupAct :act="acting" :where="where" @close="acting = null" @done="acted" />
</template>

<style>
.gl-card { container: groups / inline-size; }
.gl { grid-template-columns: minmax(0, 221fr) minmax(0, 245fr) 132px 52px 74px; }
.gl > * { overflow: hidden; }
.lab.gl > * { overflow: visible; }
/* a tag with no room wraps to a second line, out of sight */
.gl-g { display: flex; flex-wrap: wrap; align-items: baseline; gap: 0 10px; height: 20px; min-width: 0; }
.line.gl > .gl-g > .open { width: auto; max-width: 100%; line-height: 20px; }
.gl-g .tag { line-height: 20px; white-space: nowrap; }
.gl-ages { padding-top: 2px; gap: 12px; }
.gl-p { grid-template-columns: minmax(0, 1fr) 50px 76px; column-gap: 12px; }
.list-b > .line.gl-p { flex-basis: 44px; max-height: 52px; }
.list-s > .line.gl-p { min-height: 48px; }
@container groups (min-width: 1240px) { .gl { grid-template-columns: minmax(0, 1fr) minmax(0, 1fr) 160px 80px 110px; column-gap: 20px; } }
/* two lines a row: the group, and its queue under it, so both stay whole */
@container groups (max-width: 814px) {
  .gl { grid-template-columns: minmax(0, 1fr) 132px 52px 74px; }
  .lab.gl > .c-queue, .gl-api { display: none; }
  .line.gl { min-height: 52px; grid-template-rows: 20px 18px; align-content: center; row-gap: 0; }
  .line.gl > .gl-g { grid-area: 1 / 1; }
  .line.gl > .c-queue { grid-area: 2 / 1; }
  .line.gl > .c-queue .name { font-size: var(--t-label); color: var(--ink3); line-height: 18px; }
  .line.gl > .c-state { grid-area: 1 / 2 / 3; }
  .line.gl > .c-wait { grid-area: 1 / 3 / 3; }
  .line.gl > .c-old { grid-area: 1 / 4 / 3; }
  .sk-rows > .line.gl { grid-template-rows: none; }
  .sk-rows > .line.gl > .c-queue { display: none; }
}
@media (max-width: 719.98px) { .gl-ages { flex-wrap: nowrap; } .gl-ages > .seg { flex: 1 1 auto; } }
</style>
