<script setup>
// The ephemeral queues: in memory on the node that holds each partition, never
// on disk. By name, or in the order a click on a column took, so no row moves
// on its own. A queue opens beside the list (?name=); with none open, that
// column adds them up and says what survives what.
import { computed, ref, watch } from 'vue'
import { describeApiError } from '@/api/errors'
import PageHead from '@/frame/PageHead.vue'
import { isPhone, isStacked } from '@/frame/useLayout'
import { useRouteState } from '@/composables/useRouteState'
import { EPH_SORTS, MAX_ROWS, droppedOf, listRows, nextSort, size, snapshotOrder, survival } from '@/console/queues/ephemeralView'
import { clock } from '@/console/useWindow'
import { useEphemeralStore } from '@/stores/ephemeralStore'
import QApi from '@/ui/QApi.vue'
import QBoard from '@/ui/QBoard.vue'
import QFind from '@/ui/QFind.vue'
import QIcon from '@/ui/QIcon.vue'
import QMid from '@/ui/QMid.vue'
import QNumbers from '@/ui/QNumbers.vue'
import QPick from '@/ui/QPick.vue'
import QRing from '@/ui/QRing.vue'
import QSeg from '@/ui/QSeg.vue'
import QSkelRows from '@/ui/QSkelRows.vue'
import QState from '@/ui/QState.vue'
import QTabs from '@/ui/QTabs.vue'
import { plural, short, whole } from '@/ui/numbers'
import { useOpen } from '@/ui/useOpen'
import EphemeralDetail from './EphemeralDetail.vue'
import { useQueuesTabs } from './tabs'

const tabs = useQueuesTabs()   // it also reads them, every 30 s
const es = useEphemeralStore()
const all = computed(() => es.queues.value || [])
const support = computed(() => es.support.value)

// ---- the list ----
const find = ref('')
const tier = ref('')
useRouteState({ efind: find, etier: tier })
watch(tier, (v) => { if (!['', 'declared', 'implicit'].includes(v)) tier.value = '' }, { immediate: true })
// Declared or not. It is there from the start, so nothing moves when they come.
const tiers = computed(() => {
  const n = (declared) => (known.value ? whole(all.value.filter((q) => q.declared === declared).length) : null)
  return [{ value: '', label: 'All' }, { value: 'declared', label: 'Declared', n: n(true) }, { value: 'implicit', label: 'Not declared', n: n(false) }]
})
const sort = ref(null)   // { key, dir, at, rank }: the order a click took
function take(next) { sort.value = next ? { ...next, at: Date.now(), rank: snapshotOrder(all.value, next) } : null }
const dir = (key) => (sort.value?.key === key ? sort.value.dir : '')
const ariaSort = (key) => ({ asc: 'ascending', desc: 'descending' })[dir(key)] || 'none'
const sortOptions = [{ value: 'name', label: 'By name' }, ...Object.entries(EPH_SORTS).map(([value, s]) => ({ value, label: `Most ${s.label}` }))]
const sortKey = computed({ get: () => sort.value?.key || 'name', set: (k) => take(k === 'name' ? null : { key: k, dir: 'desc' }) })

const list = computed(() => listRows(all.value, { find: find.value, tier: tier.value, rank: sort.value?.rank || null, max: MAX_ROWS }))
const rows = computed(() => list.value.rows.map((q) => ({
  name: q.name, declared: q.declared, depth: q.depth, bytes: q.bytes, parts: q.partitions, groups: q.groupCount, dropped: droppedOf(q),
  drops: `${whole(q.drops?.bounds)} over its limits, ${whole(q.drops?.ttl)} too old, ${whole(q.drops?.retry)} out of tries`,
})))
const kind = (r) => (r.declared === true ? 'Declared' : r.declared === false ? 'Not declared' : '–')
const narrowed = computed(() => !!find.value.trim() || !!tier.value)
function showAll() { find.value = ''; tier.value = '' }
const said = computed(() => {
  const s = sort.value
  const cut = list.value.matched > rows.value.length ? `The first ${whole(rows.value.length)} of ${whole(list.value.matched)}` : ''
  if (s) return `${cut || 'Ordered'} by ${EPH_SORTS[s.key].label}, ${s.dir === 'desc' ? 'largest' : 'smallest'} first, as of ${clock(s.at)}.`
  if (narrowed.value) return `${cut || `${whole(rows.value.length)} of ${plural(all.value.length, 'queue')}`}`
  return cut ? `${cut}, by name.` : 'By name. Rows never move.'
})
const HEADS = [
  { label: 'Queue' }, { label: 'Kind', cls: 'c-kind' }, { key: 'depth', label: 'Waiting', cls: 'r' }, { key: 'bytes', label: 'In memory', cls: 'r' },
  { label: 'Partitions', cls: 'r c-part' }, { label: 'Groups', cls: 'r c-part' }, { key: 'dropped', label: 'Dropped', cls: 'r' },
]

// ---- what it could not read ----
const failed = computed(() => (es.error.value && !all.value.length && support.value !== 'absent' && support.value !== 'gated' ? describeApiError(es.error.value) : ''))
const reading = computed(() => support.value === 'unknown' && !all.value.length && !failed.value)
const checkAgain = () => es.fetchQueues({ probe: true }).catch(() => {})
const stale = computed(() => es.isStale.value && all.value.length > 0)

// ---- the header, and what they add up to ----
const known = computed(() => support.value === 'live' || all.value.length > 0)
const t = computed(() => es.totals.value)
const answer = computed(() => (failed.value || !known.value ? (reading.value ? null : false) : all.value.length ? { text: 'In memory, never on disk' } : { text: 'None now' }))
const facts = computed(() => (known.value && all.value.length ? [{ value: short(t.value.depth), label: 'waiting' }, { value: size(t.value.bytes), label: 'in memory' }] : reading.value ? [{ value: null, label: 'waiting' }] : []))
const numbers = computed(() => {
  const ok = known.value
  const v = (n) => (ok ? whole(n) : null)
  const sum = (pick) => all.value.reduce((s, q) => s + (pick(q) || 0), 0)
  return [[
    { label: 'Queues', value: v(all.value.length) },
    { label: 'Partitions', value: v(sum((q) => q.partitions)) },
    { label: 'Groups', value: v(sum((q) => q.groupCount)) },
    // The page header said these two until the one-column frame.
    { label: 'Waiting', value: ok && t.value ? whole(t.value.depth) : null },
    { label: 'In memory', value: ok && t.value ? size(t.value.bytes) : null },
  ], [
    { label: 'Dropped: over a limit', value: v(sum((q) => q.drops?.bounds)) },
    { label: 'Dropped: too old', value: v(sum((q) => q.drops?.ttl)) },
    { label: 'Dropped: out of tries', value: v(sum((q) => q.drops?.retry)) },
  ]]
})
const lasts = survival(null)

// ---- the open one ----
const open = useOpen('name', () => rows.value.map((r) => r.name))
const row = computed(() => all.value.find((q) => q.name === open.key.value) || null)
function readAgain() { es.invalidate(); es.fetchQueues({ force: true }).catch(() => {}) }
function deleted() { open.close(); readAgain() }
</script>

<template>
  <PageHead icon="queues" title="Queues" :answer="answer" :facts="facts" />

  <QBoard shape="list">
    <section class="card b-main ep-card" aria-label="Ephemeral queues">
      <QTabs :tabs="tabs" current="ephemeral" label="Lists of this page" />

      <QState v-if="support === 'absent'" title="This broker has no ephemeral queues" :retry="checkAgain">It is older than the release that brought them.</QState>
      <QState v-else-if="support === 'gated'" title="This cluster’s plan has no ephemeral queues" :retry="checkAgain" />
      <QState v-else-if="failed" title="The ephemeral queues could not be read" failed :retry="checkAgain">{{ failed }}</QState>
      <QState v-else-if="!reading && !all.length && !open.key.value" title="There are no ephemeral queues now">
        One appears with its first push, or when an app declares it. They are for what is only worth something now, like the answer a request waits for.
      </QState>

      <template v-else>
        <div class="fbar">
          <QFind v-model="find" label="Find an ephemeral queue" :placeholder="isPhone ? 'Find a queue' : 'Find an ephemeral queue'" slash />
          <QPick v-if="isStacked" v-model="sortKey" :options="sortOptions" label="Order" icon="sort" />
          <QSeg v-model="tier" :options="tiers" label="Show" />
        </div>
        <div v-if="reading" class="list-s" aria-busy="true">
          <p v-if="!isPhone" class="lab ep"><span v-for="h in HEADS" :key="h.label" :class="h.cls">{{ h.label }}</span></p>
          <QSkelRows v-if="isPhone" :rows="5" line="small-row" :cols="['60%', { r: 40 }, '40%', { r: 50 }]" call="GET /api/v1/ephemeral/queues" />
          <QSkelRows v-else :rows="isStacked ? 5 : 12" line="ep" :cols="['60%', { w: 60, cls: 'c-kind' }, { r: 24 }, { r: 44 }, { r: 14, cls: 'c-part' }, { r: 14, cls: 'c-part' }, { r: 24 }]" call="GET /api/v1/ephemeral/queues" />
        </div>
        <div v-else class="list-s scroll" :role="isPhone ? undefined : 'table'" aria-label="Ephemeral queues" tabindex="-1">
          <div v-if="!isPhone" class="lab ep" role="row">
            <span v-for="h in HEADS" :key="h.label" role="columnheader" :class="h.cls" :aria-sort="h.key ? ariaSort(h.key) : undefined">
              <button v-if="h.key" class="sort-by" :class="{ on: dir(h.key) }" type="button" @click="take(nextSort(sort, h.key))">{{ h.label }}<span v-if="dir(h.key)" aria-hidden="true">{{ dir(h.key) === 'desc' ? '↓' : '↑' }}</span></button>
              <template v-else>{{ h.label }}</template>
            </span>
          </div>
          <template v-if="isPhone">
            <button v-for="r in rows" :key="r.name" class="line small-row" type="button" :data-key="r.name" :aria-current="open.is(r.name)" aria-haspopup="dialog" @click="open.toggle(r.name)">
              <QMid class="name" :text="r.name" /><span class="r" :class="r.depth ? 'ink2' : 'ink3'">{{ r.depth ? `${short(r.depth)} waiting` : '' }}</span>
              <span class="small-sub"><span class="ink3">{{ kind(r) }}</span><span v-if="r.dropped" class="ink2">{{ short(r.dropped) }} dropped</span></span><span class="r ink3">{{ size(r.bytes) }}</span>
            </button>
          </template>
          <div v-for="r in isPhone ? [] : rows" :key="r.name" class="line click ep" role="row" :data-key="r.name" :aria-current="open.is(r.name)" @click="open.toggle(r.name)">
            <span role="rowheader"><button class="open" type="button" :aria-expanded="open.is(r.name)"><QMid :text="r.name" /></button></span>
            <span class="c-kind ink3" role="cell">{{ kind(r) }}</span>
            <span class="r" role="cell" :class="r.depth ? 'ink2' : 'ink3'">{{ short(r.depth) }}</span>
            <span class="r" role="cell" :class="r.bytes ? 'ink2' : 'ink3'">{{ size(r.bytes) }}</span>
            <span class="r c-part" role="cell" :class="r.parts ? 'ink2' : 'ink3'">{{ whole(r.parts) }}</span>
            <span class="r c-part" role="cell" :class="r.groups ? 'ink2' : 'ink3'">{{ whole(r.groups) }}</span>
            <span class="r" role="cell" :class="r.dropped ? 'ink2' : 'ink3'" :title="r.drops">{{ short(r.dropped) }}</span>
          </div>
          <p v-if="!rows.length" class="none">{{ find.trim() ? `No ephemeral queue matches “${find.trim()}”.` : 'There is nothing here.' }}</p>
        </div>
        <div v-if="!reading" class="card-f">
          <template v-if="stale"><QRing /><span class="ink2">The last read failed. These are the counts of {{ clock(es.lastFetched.value) }}.</span></template>
          <template v-else>
            <span>{{ said }}</span>
            <button v-if="narrowed" class="link" type="button" @click="showAll">Show every queue</button>
            <button v-else-if="sort" class="link" type="button" @click="take(null)">Back to names</button>
          </template>
          <span class="grow" /><QApi class="ep-api" call="GET /api/v1/ephemeral/queues" />
        </div>
      </template>
    </section>

    <div class="b-side pair top">
      <section class="card under" aria-labelledby="ep-all">
        <div class="card-h"><QIcon name="queues" /><h2 id="ep-all" class="t-title">On the node that answered</h2></div>
        <QNumbers :groups="numbers" tight solo :settled="!!failed" />
        <p class="note">Each node counts only the partitions it holds.</p>
      </section>
      <section class="card under" aria-labelledby="ep-lasts">
        <div class="card-h"><QIcon name="clock" /><h2 id="ep-lasts" class="t-title">What happens to the messages</h2></div>
        <p class="note">They are never written to disk. There are no dead letters and no replay.</p>
        <div class="ep-lasts"><div v-for="(s, i) in lasts" :key="s.when" class="line ep-2 ep-words" :class="{ first: !i }"><span>{{ s.when }}<span class="sub">{{ s.why }}</span></span><span class="r" :class="s.kept ? 'strong' : 'ink3'">{{ s.kept ? 'kept' : 'lost' }}</span></div></div>
      </section>
    </div>

    <EphemeralDetail v-if="open.key.value" :name="open.key.value" :row="row" @close="open.close()" @changed="readAgain" @deleted="deleted" />
  </QBoard>
</template>

<style>
.ep-card { container: ephemeral / inline-size; }
.ep { grid-template-columns: minmax(0, 1fr) 96px 60px 76px 72px 56px 66px; }
.lab.ep > * { overflow: visible; }
.ep-lasts { padding-bottom: 10px; }
.ep-lasts .line.ep-words { align-items: start; padding: 9px 0; line-height: 20px; }
@container ephemeral (min-width: 1240px) { .ep { grid-template-columns: minmax(0, 1fr) 140px 90px 110px 100px 90px 100px; } }
@container ephemeral (max-width: 760px) {
  .ep { grid-template-columns: minmax(0, 1fr) 60px 76px 66px; }
  .ep > :is(.c-kind, .c-part), .ep-api { display: none; }
}
</style>
