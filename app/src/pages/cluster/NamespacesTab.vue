<script setup>
// Cluster › Namespaces: every namespace the overview names, with its tenant
// when there are several, the sub-cluster that owns it, its state (only when
// there is one to say: moving, paused), what it holds, its traffic and the
// steps a second that cross to another sub-cluster; the moving ones first,
// then the busiest, and the order is kept while you look. A search and a
// switch (All, Moving, Crossing) narrow it (?nsq= ?nshow=). One opens beside
// the list (?namespace= ?tenant=): its facts, the pairs it is in, its queues,
// and, for an operator, a move to another sub-cluster. Beside the list, the
// pairs of namespaces that steps touch together, those that cross first.
import { computed, ref, shallowRef, watch } from 'vue'
import { useFrame } from '@/frame/useFrame'
import { isPhone } from '@/frame/useLayout'
import { useRouteState } from '@/composables/useRouteState'
import { nsOf, spellNs } from '@/console/namespaces'
import {
  SHOWS, inNsShow, listedNamespaces, manyTenants, namespaceOrder, namespaceRows, namespacesAnswer, nsKey, pairRows, restRow,
} from '@/console/cluster/catalogRows'
import { useCatalogPage } from '@/console/useCatalogPage'
import { rate } from '@/console/words'
import QApi from '@/ui/QApi.vue'
import QBoard from '@/ui/QBoard.vue'
import QFind from '@/ui/QFind.vue'
import QIcon from '@/ui/QIcon.vue'
import QMid from '@/ui/QMid.vue'
import QMore from '@/ui/QMore.vue'
import QRing from '@/ui/QRing.vue'
import QSeg from '@/ui/QSeg.vue'
import QSkelRows from '@/ui/QSkelRows.vue'
import QState from '@/ui/QState.vue'
import QTabs from '@/ui/QTabs.vue'
import { vFit } from '@/ui/fit'
import { bytes, plural, short, whole } from '@/ui/numbers'
import { useMore } from '@/ui/rows'
import { makeSteady } from '@/ui/steady'
import { useOpen } from '@/ui/useOpen'
import MoveNamespace from './MoveNamespace.vue'
import NamespaceDetail from './NamespaceDetail.vue'

defineProps({
  tabs: { type: Array, required: true },
  tabTo: { type: Function, required: true },
})
const frame = useFrame()
const k = useCatalogPage(frame)
const where = computed(() => frame.cluster.value.name)

// ---- the search and the switch, in the address ----
const find = ref('')
const show = ref('all')
useRouteState({ nsq: find, nshow: show })
watch(show, (v) => { if (!SHOWS.includes(v)) show.value = 'all' }, { immediate: true })

// ---- the rows, in the order first read ----
const steady = makeSteady()
const all = computed(() => steady(namespaceOrder(namespaceRows(k.c.value)), (r) => r.key))
const list = computed(() => listedNamespaces(all.value, { find: find.value, show: show.value }))
const more = useMore(list, () => `${find.value}|${show.value}`)
const narrowed = computed(() => !!find.value.trim() || show.value !== 'all')
function showAll() { find.value = ''; show.value = 'all' }
const box = ref(null)
watch([find, show], () => { if (box.value) box.value.scrollTop = 0 })
const tenants = computed(() => manyTenants(k.c.value))
const rest = computed(() => (narrowed.value ? null : restRow(k.c.value)))
const shows = computed(() => [
  { value: 'all', label: 'All' },
  { value: 'moving', label: 'Moving', n: k.loaded.value ? whole(all.value.filter((r) => inNsShow(r, 'moving')).length) : null },
  { value: 'crossing', label: 'Crossing', n: k.loaded.value ? whole(all.value.filter((r) => inNsShow(r, 'crossing')).length) : null },
])

// ---- the open one: ?namespace= (its name, "-" the default one) and ?tenant= ----
const text = (v) => (typeof v === 'string' ? v : '')
const open = useOpen({
  fields: ['namespace', 'tenant'],
  read: (q) => (typeof q.namespace === 'string' && q.namespace ? nsKey({ tenant: text(q.tenant), name: nsOf(q.namespace) ?? '' }) : null),
  write: (key) => { const [tenant, name] = key.split('\u0000'); return { namespace: spellNs(name), ...(tenant ? { tenant } : {}) } },
}, () => more.shown.value.map((r) => r.key))
const picked = computed(() => (open.key.value ? all.value.find((r) => r.key === open.key.value) || null : null))
const missing = computed(() => (k.loaded.value && open.key.value && !picked.value ? open.key.value.split('\u0000')[1] || 'no namespace' : ''))
watch(open.key, (key) => { if (key) more.reach(list.value.findIndex((r) => r.key === key)) }, { immediate: true })

// ---- what it says first ----
const answer = computed(() => namespacesAnswer(k.c.value))
const pairs = computed(() => pairRows(k.c.value))
const firstWords = computed(() => {
  if (!k.c.value) return ''
  const p = pairs.value
  const crossing = p.filter((x) => !x.same)
  if (!p.length) return 'No step touches two namespaces.'
  return `${plural(p.length, 'pair')} of namespaces take steps together; ${crossing.length ? `${whole(crossing.length)} of them cross sub-clusters, ${rate(crossing.reduce((s, x) => s + (x.steps || 0), 0))} steps a second` : 'none crosses sub-clusters'}.`
})

// ---- beside the list: the pairs ----
const out = ref({})
const pairsOut = computed(() => out.value.pair || 0)
const openPair = (p) => open.show(nsKey({ tenant: p.tenant, name: p.a }))

// ---- move one ----
const moving = shallowRef(null)

const HEADS = [
  { label: 'Namespace', cls: '' },
  { label: 'Tenant', cls: 'nm-ten' },
  { label: 'Sub-cluster', cls: 'r', title: 'The sub-cluster that owns it now' },
  { label: 'State', cls: '' },
  { label: 'Queues', cls: 'r c-in' },
  { label: 'Partitions', cls: 'r c-more' },
  { label: 'Stored', cls: 'r' },
  { label: 'In /s', cls: 'r' },
  { label: 'Read /s', cls: 'r c-in' },
  { label: 'Acked /s', cls: 'r c-more' },
  { label: 'Across /s', cls: 'r', title: 'Steps a second that cross to another sub-cluster' },
]
const heads = computed(() => HEADS.filter((h) => tenants.value || h.label !== 'Tenant'))
const said = computed(() => {
  if (narrowed.value) return `${whole(list.value.length)} of ${plural(all.value.length, 'namespace')}`
  return 'What moves first, then the busiest. Rows never move while you look.'
})
const perS = (v) => (v == null ? '–' : rate(v))
const nothing = computed(() => (find.value.trim() ? `No namespace matches “${find.value.trim()}”.` : show.value === 'moving' ? 'No namespace is moving.' : 'No namespace takes steps across sub-clusters.'))
</script>

<template>
  <QBoard shape="list">
    <section class="card b-main nm-card" aria-label="Namespaces">
      <QTabs :tabs="tabs" current="namespaces" label="What to look at" />
      <QState v-if="k.failed.value" title="The namespaces could not be read" failed :retry="k.reread">{{ k.failed.value }}</QState>
      <template v-else>
        <ul class="cn-needs nm-say" aria-label="What it says">
          <li v-if="!k.loaded.value" aria-busy="true"><QRing grey /><p><b class="ink3">Reading the namespaces…</b></p></li>
          <li v-else><QRing grey /><p><b>{{ answer.text }}</b><span class="ell" :title="firstWords">{{ firstWords }}</span></p></li>
        </ul>
        <div class="fbar">
          <QFind v-model="find" label="Find a namespace" placeholder="Find a namespace" slash />
          <QSeg v-model="show" :options="shows" label="Show" />
        </div>

        <div v-if="!k.loaded.value" class="list-s" aria-busy="true">
          <p v-if="!isPhone" class="lab nm"><span v-for="h in heads" :key="h.label" :class="h.cls">{{ h.label }}</span></p>
          <QSkelRows v-if="isPhone" :rows="8" line="small-row" :cols="['60%', { r: 40 }, '40%', { r: 50 }]" call="GET /api/v1/cluster" />
          <QSkelRows
            v-else :rows="12" line="nm" call="GET /api/v1/cluster"
            :cols="['56%', { r: 14 }, null, { r: 22, cls: 'c-in' }, { r: 36, cls: 'c-more' }, { r: 40 }, { r: 32 }, { r: 32, cls: 'c-in' }, { r: 32, cls: 'c-more' }, { r: 26 }]"
          />
        </div>
        <QState v-else-if="!all.length" title="No namespace yet">A namespace is born with the first queue that names it, in its tenant’s home.</QState>
        <div v-else ref="box" class="list-s scroll" :class="{ 'nm-t': tenants }" :role="isPhone ? 'list' : 'table'" aria-label="Namespaces" tabindex="-1">
          <div v-if="!isPhone" class="lab nm" role="row"><span v-for="h in heads" :key="h.label" role="columnheader" :class="h.cls" :title="h.title || undefined">{{ h.label }}</span></div>
          <template v-if="isPhone">
            <button v-for="r in more.shown.value" :key="r.key" class="line small-row" type="button" role="listitem" :data-key="r.key" :aria-current="open.is(r.key)" aria-haspopup="dialog" @click="open.toggle(r.key)">
              <span class="name" :class="{ words: r.words }">{{ r.label }}</span><span class="r ink2">{{ perS(r.push) }} in /s</span>
              <span class="small-sub ink3"><span class="ell">sub-cluster {{ r.sc ?? '–' }}{{ r.state ? `, ${r.state}` : '' }}</span></span><span class="r ink2">{{ bytes(r.stored) }}</span>
            </button>
          </template>
          <template v-else>
            <div v-for="r in more.shown.value" :key="r.key" class="line click nm" role="row" :data-key="r.key" :aria-current="open.is(r.key)" @click="open.toggle(r.key)">
              <span class="nm-n" role="rowheader"><button class="open" :class="{ words: r.words }" type="button" :aria-expanded="open.is(r.key)"><QMid :text="r.label" /></button></span>
              <span v-if="tenants" class="nm-ten ell ink3" role="cell" :title="r.tenant || 'The default tenant'">{{ r.tenant || 'default' }}</span>
              <span class="r ink2" role="cell">{{ r.sc ?? '–' }}</span>
              <span class="nm-s" role="cell"><span v-if="r.state" class="state calm" :title="r.stateTitle || undefined"><QRing grey />{{ r.state }}</span></span>
              <span class="r c-in" role="cell" :class="r.queues ? 'ink2' : 'ink3'">{{ short(r.queues) }}</span>
              <span class="r c-more" role="cell" :class="r.partitions ? 'ink2' : 'ink3'">{{ short(r.partitions) }}</span>
              <span class="r" role="cell" :class="r.stored ? 'ink2' : 'ink3'">{{ bytes(r.stored) }}</span>
              <span class="r" role="cell" :class="r.push ? 'ink2' : 'ink3'">{{ perS(r.push) }}</span>
              <span class="r c-in" role="cell" :class="r.pop ? 'ink2' : 'ink3'">{{ perS(r.pop) }}</span>
              <span class="r c-more" role="cell" :class="r.ack ? 'ink2' : 'ink3'">{{ perS(r.ack) }}</span>
              <span class="r" role="cell" :class="r.cross ? 'ink2' : 'ink3'">{{ r.cross ? rate(r.cross) : r.cross == null ? '–' : '0' }}</span>
            </div>
            <div v-if="rest && more.left.value === 0" class="line nm nm-rest" role="row">
              <span class="nm-n ink3" role="rowheader">{{ rest.label }}</span>
              <span v-if="tenants" class="nm-ten" role="cell" />
              <span class="r" role="cell" />
              <span role="cell" />
              <span class="r c-in" role="cell" />
              <span class="r c-more" role="cell" />
              <span class="r ink3" role="cell">{{ bytes(rest.stored) }}</span>
              <span class="r ink3" role="cell">{{ perS(rest.push) }}</span>
              <span class="r c-in ink3" role="cell">{{ perS(rest.pop) }}</span>
              <span class="r c-more ink3" role="cell">{{ perS(rest.ack) }}</span>
              <span class="r" role="cell" />
            </div>
          </template>
          <p v-if="!list.length" class="none">{{ nothing }}</p>
          <QMore :more="more" noun="namespaces" />
        </div>

        <div v-if="k.loaded.value && all.length" class="card-f">
          <template v-if="k.stale.value"><QRing /><span class="ink2">The last read failed. These are the namespaces as they were.</span></template>
          <span v-else-if="missing" class="ink2" role="status">The answer names no namespace called <span class="mono">{{ missing }}</span>.</span>
          <template v-else>
            <span class="ell" :title="said">{{ said }}</span>
            <button v-if="narrowed" class="link" type="button" @click="showAll">Show every namespace</button>
          </template>
          <span class="grow" />
          <QApi v-if="!isPhone" class="nm-api" call="GET /api/v1/cluster" />
        </div>
      </template>
    </section>

    <div class="b-side">
      <section class="card under" aria-labelledby="nm-pairs">
        <div class="card-h"><QIcon name="entities" /><h2 id="nm-pairs" class="t-title">Steps across namespaces</h2><span v-if="k.loaded.value" class="count">{{ whole(pairs.length) }}</span></div>
        <p class="lab nm-p"><span>The two namespaces</span><span class="r">Steps /s</span></p>
        <div v-if="!k.loaded.value" class="list-b" aria-busy="true"><QSkelRows v-if="!k.failed.value" :rows="6" line="nm-p" bare :cols="['70%', { r: 30 }]" /></div>
        <div v-else v-fit="(o) => { out = o }" class="list-b">
          <p v-if="!pairs.length" class="none">No step touches two namespaces.</p>
          <button v-for="p in pairs" :key="p.key" class="line bare two-rows nm-p" type="button" data-kind="pair" :title="`Open ${p.aLabel}`" @click="openPair(p)">
            <span class="two-l"><span class="nm-pn" :class="{ soft: p.same }"><span class="mono">{{ p.aLabel }}</span> and <span class="mono">{{ p.bLabel }}</span></span><span class="sub">{{ p.same ? 'in the same sub-cluster' : 'they cross sub-clusters' }}{{ tenants && p.tenant ? `, ${p.tenant}` : '' }}</span></span>
            <span class="r" :class="p.same ? 'ink3' : 'ink2'">{{ perS(p.steps) }}</span>
          </button>
        </div>
        <div class="card-f">
          <span class="ell">A step that crosses commits in two phases</span><span class="grow" />
          <span v-if="pairsOut" class="ink3">{{ whole(pairsOut) }} more</span>
        </div>
      </section>
    </div>

    <NamespaceDetail
      v-if="picked" :c="k.c.value" :row-key="picked.key" :can-act="k.canAct.value" :tab-to="tabTo"
      @close="open.close()" @go="(key) => open.show(key)" @move="moving = picked"
    />
  </QBoard>

  <MoveNamespace :ns="moving" :c="k.c.value" :where="where" @close="moving = null" @done="k.reread()" />
</template>

<style>
.nm-card { container: namespaces / inline-size; }
.nm { grid-template-columns: minmax(0, 1fr) 76px 112px 64px 56px 68px; }
.nm-t .nm { grid-template-columns: minmax(0, 1fr) 88px 76px 112px 64px 56px 68px; }
.nm > :is(.c-in, .c-more), .nm > .nm-ten { display: none; }
.nm-t .nm > .nm-ten { display: block; }
.nm-n { display: flex; min-width: 0; }
.nm-n > .open { width: 100%; }
.nm-s { min-width: 0; overflow: hidden; }
.nm-rest { color: var(--ink3); }
.nm-say { flex: none; }
.nm-say b.ink3 { color: var(--ink3); font-weight: 400; }
.nm-p { grid-template-columns: minmax(0, 1fr) 64px; column-gap: 12px; }
.nm-pn { color: var(--ink3); font-size: var(--t-sec); }
.nm-pn > .mono { font-weight: 500; color: var(--ink2); }
.nm-pn.soft > .mono { font-weight: 400; color: var(--ink3); }
.line:hover .nm-pn > .mono { color: var(--ink); }
.list-b > .line.nm-p { flex-basis: 46px; max-height: 54px; }
@container namespaces (min-width: 860px) {
  .nm { grid-template-columns: minmax(0, 1fr) 76px 112px 52px 64px 56px 56px 68px; }
  .nm-t .nm { grid-template-columns: minmax(0, 1fr) 88px 76px 112px 52px 64px 56px 56px 68px; }
  .nm > .c-in { display: block; }
}
@container namespaces (min-width: 1100px) {
  .nm { grid-template-columns: minmax(0, 1fr) 76px 112px 52px 70px 64px 56px 56px 60px 68px; column-gap: 14px; }
  .nm-t .nm { grid-template-columns: minmax(0, 1fr) 96px 76px 112px 52px 70px 64px 56px 56px 60px 68px; }
  .nm > .c-more { display: block; }
}
@container namespaces (max-width: 801px) { .nm-api { display: none; } }
</style>
