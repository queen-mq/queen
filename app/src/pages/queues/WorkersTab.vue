<script setup>
// The workers that report themselves: Laravel supervisors, and SDK consumers
// with supervision on. Each application, then its pools: the queue a pool
// reads, its state, its workers against what is wanted, the instances that
// run it, and what waits in that queue. By name, so no row ever moves. A row
// opens the application, the pool or the instance beside the list. With none
// open, that column adds them up and says where the reports are read.
//   ?wq=     the search: an application, host, engine, pool, queue or group
//   ?ws=     what is shown
//   ?queue=  only the pools that read this queue
//   ?wo=     what is open: app:<name>, pool:<id>, host:<slot>
import { computed, reactive, ref, watch } from 'vue'
import PageHead from '@/frame/PageHead.vue'
import { isPhone, isStacked } from '@/frame/useLayout'
import QBoard from '@/ui/QBoard.vue'
import QDialog from '@/ui/QDialog.vue'
import QFind from '@/ui/QFind.vue'
import QFormRow from '@/ui/QFormRow.vue'
import QIcon from '@/ui/QIcon.vue'
import QMid from '@/ui/QMid.vue'
import QNumbers from '@/ui/QNumbers.vue'
import QRing from '@/ui/QRing.vue'
import QSeg from '@/ui/QSeg.vue'
import QSkelRows from '@/ui/QSkelRows.vue'
import QSpark from '@/ui/QSpark.vue'
import QState from '@/ui/QState.vue'
import QTabs from '@/ui/QTabs.vue'
import { vFit } from '@/ui/fit'
import { plural, short, whole } from '@/ui/numbers'
import { useOpen } from '@/ui/useOpen'
import { useRouteState } from '@/composables/useRouteState'
import { acksText } from '@/composables/queueOps'
import { useQueuesStore } from '@/stores/queuesStore'
import { useQueueOpsStore } from '@/stores/queueOpsStore'
import { sparkValues } from '@/console/queues/queuesView'
import { useWorkers } from '@/console/queues/useWorkers'
import {
  NAMESPACE, SEGMENTS, SEGMENT_VALUES, appDetail, appId, appRows, hms, instanceDetail, listCall, poolDetail, segmentCounts, sourceError, workersVerdict,
} from '@/console/queues/workersView'
import WorkerDetail from './WorkerDetail.vue'
import { seen, useQueuesTabs } from './tabs'
import QNsPick from '@/ui/QNsPick.vue'
import { useNamespaceScope } from '@/composables/useNamespaceScope'
import { inNs, nsByQueue } from '@/console/namespaces'

const tabs = useQueuesTabs()
const w = useWorkers()
const qs = useQueuesStore()
const os = useQueueOpsStore()

const find = ref('')
const seg = ref('all')
const queue = ref('')
useRouteState({ wq: find, ws: seg, queue })
watch(seg, (v) => { if (!SEGMENT_VALUES.includes(v)) seg.value = 'all' }, { immediate: true })

// ---- the list ----
const expanded = reactive(new Set())
// The namespace: the console's (useNamespaceScope). A pool is in it when its
// queue is, or when it is a consumer that reads that namespace whole.
const scope = useNamespaceScope()
const byQueue = computed(() => nsByQueue(qs.queues.value))
const keep = computed(() => (scope.ns.value === null ? null
  : (queueName, pool) => (queueName ? inNs(byQueue.value.get(queueName), scope.ns.value) : (pool?.namespace || '') === scope.ns.value)))
const apps = computed(() => appRows(w.groups.value, { queue: queue.value, find: find.value, seg: seg.value, expanded, keep: keep.value }))
const counts = computed(() => segmentCounts(w.groups.value, { queue: queue.value, keep: keep.value }))
// every pool, whatever the namespace: what "N of M pools" counts the shown ones against
const every = computed(() => segmentCounts(w.groups.value, { queue: queue.value }))
watch(() => (w.loaded.value && !queue.value ? counts.value.all : null), (n) => { if (n != null) seen.workers = n }, { immediate: true })
// All and Needs you are always there; the others when there is one to show.
const shows = computed(() => SEGMENTS
  .filter((s) => s.value === 'all' || s.value === 'needs' || s.value === seg.value || counts.value[s.value])
  .map((s) => ({ value: s.value, label: s.value === 'needs' ? 'Needs you' : s.label, n: w.loaded.value && s.value !== 'all' ? whole(counts.value[s.value]) : null })))
const byName = computed(() => new Map((qs.queues.value || []).map((q) => [q.name, q])))
const lineOf = (name) => {
  const v = name ? sparkValues(os.series.value?.get(name)?.push) : []
  return v.length > 1 && v.some((x) => x > 0) ? v : null
}
const table = computed(() => apps.value.map((a) => ({
  ...a,
  rows: a.pools.map((p) => ({
    ...p,
    workers: p.running == null ? '–' : `${whole(p.running)} of ${whole(p.desired)}`,
    instances: !p.ongoing ? '–' : p.reporting === p.ongoing ? whole(p.ongoing) : `${whole(p.reporting)} of ${whole(p.ongoing)}`,
    waiting: byName.value.get(p.queueName)?.messages?.pending ?? null,
    line: lineOf(p.queueName),
  })),
})))
const narrowed = computed(() => !!find.value.trim() || seg.value !== 'all' || scope.ns.value !== null)
function showAll() { find.value = ''; seg.value = 'all'; queue.value = ''; scope.pick('') }

// ---- the header ----
const verdict = computed(() => workersVerdict({
  groups: w.groups.value, loaded: w.loaded.value, failure: w.failure.value, refusal: w.loaded.value ? null : w.stable.value, queue: queue.value,
}))
// With no report read, the list says why, and there is nothing to say beside it.
const unread = computed(() => verdict.value.kind === 'failed' || verdict.value.kind === 'refused')
const answer = computed(() => {
  const v = verdict.value
  if (v.kind === 'issues') return { text: v.count === 1 ? `${v.names[0]} needs you` : `${whole(v.count)} need you`, needs: true, title: 'Show what needs you', act: () => { showAll(); seg.value = 'needs' } }
  if (v.kind === 'fine') return { text: 'Every pool is at its target' }
  if (v.kind === 'calm') return { text: 'No pool needs you', title: v.why }
  if (v.kind === 'stopped') return { text: 'Every instance has stopped' }
  if (v.kind === 'empty') return { text: 'None report here' }
  return v.kind === 'reading' ? null : false
})
const totals = computed(() => {
  const rows = apps.value.length || narrowed.value || queue.value ? appRows(w.groups.value, { expanded: new Set(w.groups.value.map((g) => g.name)) }) : []
  const pools = rows.flatMap((a) => a.pools)
  const sum = (pick) => pools.reduce((n, p) => n + (pick(p) || 0), 0)
  return {
    apps: rows.length,
    pools: pools.length,
    instances: rows.reduce((n, a) => n + a.ongoing, 0),
    silent: rows.reduce((n, a) => n + a.silent, 0),
    stopped: rows.reduce((n, a) => n + a.stopped, 0),
    running: sum((p) => p.running),
    desired: sum((p) => p.desired),
    draining: sum((p) => p.draining),
  }
})
const facts = computed(() => {
  const ok = w.loaded.value
  const t = totals.value
  return unread.value || (ok && !w.groups.value.length) ? [] : [
    { value: ok ? whole(t.running) : null, label: t.running === 1 ? 'worker' : 'workers' },
    { value: ok ? whole(t.instances) : null, label: t.instances === 1 ? 'instance' : 'instances' },
  ]
})
const numbers = computed(() => {
  const ok = w.loaded.value
  const t = totals.value
  const v = (n) => (ok ? whole(n) : null)
  return [
    [
      { label: 'Applications', value: v(t.apps) },
      { label: 'Pools', value: v(t.pools) },
      { label: 'Workers running', value: v(t.running), note: ok && t.desired ? `of ${whole(t.desired)} wanted` : '' },
    ],
    [
      { label: 'Instances', value: v(t.instances), note: t.silent ? `${whole(t.silent)} silent` : '', needs: t.silent > 0 },
      { label: 'Draining', value: v(t.draining) },
      { label: 'Stopped', value: v(t.stopped), note: t.stopped ? 'reports kept' : '' },
    ],
  ]
})

// ---- what is open ----
const groupOf = computed(() => new Map(w.groups.value.map((g) => [g.name, g])))
const slotOf = computed(() => new Map(w.rows.value.map((r) => [r.slot, r.group])))
const keys = () => table.value.flatMap((a) => [appId(a.name), ...a.rows.map((p) => p.id), ...a.orphans.map((o) => o.id)])
const open = useOpen('wo', keys)
const detail = computed(() => {
  const id = open.key.value
  if (!id) return null
  if (id.startsWith('app:')) return appDetail(groupOf.value.get(id.slice(4)))
  if (id.startsWith('host:')) return instanceDetail(groupOf.value.get(slotOf.value.get(id.slice(5))), id.slice(5))
  for (const g of w.groups.value) {
    const d = id.startsWith(`pool:${g.name}/`) ? poolDetail(g, id) : null
    if (d) return d
  }
  return null
})
// The pool's queue, over the last hour.
const queueLine = computed(() => {
  const d = detail.value
  if (d?.kind !== 'pool' || !d.queueName) return null
  const q = byName.value.get(d.queueName)
  const h = os.ops.value?.get(d.queueName)
  if (!q && !h) return null
  const line = !h ? 'Its last hour did not load.'
    : !h.pushMessages && !h.ackSuccess && !h.ackFailed ? 'Nothing arrived or was acked in the last hour.'
      : `${whole(h.pushMessages)} arrived and ${whole(h.ackSuccess)} were acked in the last hour; ${acksText(h)}.`
  return { line, waiting: q?.messages?.pending ?? null, dead: q?.messages?.deadLetter || 0 }
})

// ---- every instance, by application then host ----
const instances = computed(() => [...w.groups.value].sort((a, b) => String(a.name).localeCompare(String(b.name)))
  .flatMap((g) => (appDetail(g)?.instances || []).map((i) => ({ ...i, app: g.name }))))
const allInst = ref(false)
const out = ref({})
const shownInst = computed(() => (isStacked.value && !allInst.value ? instances.value.slice(0, 5) : instances.value))
const instLeft = computed(() => (allInst.value ? 0 : instances.value.length - shownInst.value.length + (out.value.i || 0)))

// ---- where the reports are read ----
const place = ref(false)
const nsDraft = ref('')
const groupDraft = ref('')
watch(place, (o) => { if (o) { nsDraft.value = w.namespace.value; groupDraft.value = w.group.value } })
const placeWrong = computed(() => sourceError({ namespace: nsDraft.value.trim(), group: groupDraft.value.trim() }))
const custom = computed(() => w.namespace.value !== NAMESPACE || !!w.group.value)
const callText = (c) => `${c.method} ${c.path} ${JSON.stringify(c.body)}`
const draftCall = computed(() => (placeWrong.value ? '' : callText(listCall({ namespace: nsDraft.value.trim(), group: groupDraft.value.trim() }))))
function readPlace(ns, group) {
  place.value = false
  if (open.key.value) open.close()
  w.setSource(ns, group)
}
</script>

<template>
  <PageHead icon="queues" title="Queues" :answer="answer" :facts="facts" />

  <QBoard shape="list">
    <section class="card b-main wl-card" aria-label="Workers">
      <QTabs :tabs="tabs" current="workers" label="Lists of this page" />

      <QState v-if="verdict.kind === 'failed'" title="The workers’ reports could not be read" failed :retry="() => w.refresh(true)" :busy="w.loading.value">{{ verdict.text }}</QState>
      <QState v-else-if="verdict.kind === 'refused'" title="The workers’ reports cannot be read here" :retry="w.checkAgain">
        <template v-if="verdict.refusal === 'absent'">They are kept in KV, and this broker does not list KV.</template>
        <template v-else-if="verdict.refusal === 'gated'">They are kept in KV, which this cluster’s plan does not include.</template>
        <template v-else>They are kept in KV, which is paused: an operator turned it off, or the cluster has no leader right now.</template>
      </QState>
      <QState v-else-if="verdict.kind === 'empty' && !queue" :title="custom ? `Nothing reports in ${w.namespace.value}${w.group.value ? `, group ${w.group.value}` : ''}` : 'No worker reports itself here yet'">
        Each pool would be here, with its workers against what is wanted and how old its report is. A Laravel supervisor reports with
        <span class="mono">QUEEN_SUPERVISOR_REMOTE_STATUS=true</span>, an SDK consumer with <span class="mono">supervision</span> on.
        <template v-if="custom" #act><button class="btn second" type="button" @click="readPlace(NAMESPACE, '')">Read {{ NAMESPACE }}</button></template>
      </QState>

      <template v-else>
        <div class="fbar">
          <QFind v-model="find" label="Find an application, a pool, a queue or a host" :placeholder="isPhone ? 'Find a pool' : 'Find an application, a pool, a queue, a host'" slash />
          <QNsPick :scope="scope" />
          <QSeg v-model="seg" :options="shows" label="Show" />
        </div>
        <div v-if="!w.loaded.value" class="list-s" aria-busy="true">
          <p v-if="!isPhone" class="lab wl"><span>Pool, and the queue it reads</span><span>State</span><span class="r">Workers</span><span class="r c-inst">Instances</span><span class="r c-wait">Waiting</span><span class="c-line">In, last hour</span></p>
          <QSkelRows v-if="isPhone" :rows="8" line="small-row" :cols="['60%', { r: 40 }, '70%', null]" call="POST /api/v1/resources/kv/list" />
          <QSkelRows v-else :rows="14" line="wl" :cols="['60%', '70%', { r: 40 }, { r: 14, cls: 'c-inst' }, { r: 20, cls: 'c-wait' }, { w: '100%', cls: 'c-line' }]" call="POST /api/v1/resources/kv/list" />
        </div>
        <div v-else class="list-s scroll" :role="isPhone ? undefined : 'table'" aria-label="Worker pools by application" tabindex="-1">
          <div v-if="!isPhone" class="lab wl" role="row">
            <span role="columnheader">Pool, and the queue it reads</span><span role="columnheader">State</span>
            <span role="columnheader" class="r" title="Running, of what is wanted, over the instances that report now">Workers</span>
            <span role="columnheader" class="r c-inst" title="The instances that run it and report now">Instances</span>
            <span role="columnheader" class="r c-wait" title="Waiting in its queue">Waiting</span><span role="columnheader" class="c-line">In, last hour</span>
          </div>
          <template v-for="a in table" :key="a.name">
            <div class="line click wl-app" :role="isPhone ? undefined : 'row'" :data-key="appId(a.name)" :aria-current="open.is(appId(a.name))" @click="open.toggle(appId(a.name))">
              <span class="name" :role="isPhone ? undefined : 'rowheader'" :title="a.name"><button class="open" type="button" :aria-expanded="open.is(appId(a.name))">{{ a.name }}</button></span>
              <span class="wl-facts ink3" :role="isPhone ? undefined : 'cell'">
                <span v-if="a.issues.length" class="state"><QRing />{{ a.issues.join(', ') }}</span>
                <span>{{ a.instances }}</span><span class="c-kind">{{ a.kindText }}</span><span v-if="a.heard" class="c-kind">{{ a.heard }}</span>
              </span>
            </div>
            <template v-if="isPhone">
              <button v-for="p in a.rows" :key="p.id" class="line small-row" type="button" :data-key="p.id" :aria-current="open.is(p.id)" aria-haspopup="dialog" @click="open.toggle(p.id)">
                <span class="name">{{ p.name }}</span><span class="r ink2">{{ p.workers }}</span>
                <span class="small-sub"><span class="state" :class="{ calm: !p.tone }"><QRing :grey="!p.tone" />{{ p.word }}</span><QMid class="mono ink3" :text="p.queue" :end="14" /></span><span class="r" />
              </button>
            </template>
            <div v-for="p in isPhone ? [] : a.rows" :key="p.id" class="line click wl" role="row" :data-key="p.id" :aria-current="open.is(p.id)" @click="open.toggle(p.id)">
              <span class="two-l" role="rowheader">
                <button class="open" type="button" :aria-expanded="open.is(p.id)" :title="p.consumer ? `Consumer group ${p.name}` : `Pool ${p.name}`">{{ p.name }}</button>
                <span class="sub"><QMid class="mono wl-q" :text="p.queue" :end="14" /></span>
              </span>
              <span role="cell" class="wl-state"><span class="state" :class="{ calm: !p.tone }" :title="p.next || undefined"><QRing :grey="!p.tone" /><span class="ell">{{ p.word }}</span></span><span v-if="p.note" class="ink3">{{ p.note }}</span></span>
              <span class="r" role="cell" :class="p.running == null ? 'ink3' : 'ink2'">{{ p.workers }}</span>
              <span class="r c-inst" role="cell" :class="p.ongoing ? 'ink2' : 'ink3'">{{ p.instances }}</span>
              <span class="r c-wait" role="cell" :class="p.waiting ? 'ink2' : 'ink3'">{{ short(p.waiting) }}</span>
              <span class="c-line" role="cell"><QSpark v-if="p.line" :values="p.line" :top="Math.max(6, Math.max(...p.line) * 1.08)" /></span>
            </div>
            <div v-for="o in a.orphans" :key="o.id" class="line click wl-orphan" :role="isPhone ? undefined : 'row'" :data-key="o.id" :aria-current="open.is(o.id)" @click="open.toggle(o.id)">
              <span class="name soft" :role="isPhone ? undefined : 'rowheader'"><button class="open" type="button" :aria-expanded="open.is(o.id)">{{ o.host }}</button></span><span class="state" :role="isPhone ? undefined : 'cell'" :class="{ calm: !o.tone && !o.issue }"><QRing :grey="!o.tone && !o.issue" />{{ o.word }}</span>
            </div>
            <div v-if="a.hidden" class="wl-more" :role="isPhone ? undefined : 'row'"><span :role="isPhone ? undefined : 'cell'"><button class="link" type="button" @click="expanded.add(a.name)">{{ plural(a.hidden, 'more pool') }} of {{ a.name }} <QIcon name="down" sm /></button></span></div>
          </template>
          <p v-if="!table.length" class="none">
            {{ find.trim() ? `Nothing matches “${find.trim()}”.` : queue ? `No pool that reports here reads ${queue}.` : seg === 'needs' ? 'Nothing needs you.' : 'There is nothing here.' }}
          </p>
        </div>
        <div v-if="w.loaded.value" class="card-f">
          <template v-if="w.error.value"><QRing /><span class="ink2">The last read failed. This is what they reported at {{ hms(w.readAt.value) }}.</span></template>
          <template v-else-if="queue"><span>Only the pools that read <RouterLink class="in mono" :to="`/queues/${encodeURIComponent(queue)}`">{{ queue }}</RouterLink></span><button class="link" type="button" @click="showAll">Show every pool</button></template>
          <template v-else-if="narrowed"><span>{{ whole(table.reduce((n, a) => n + a.rows.length, 0)) }} of {{ plural(every.all, 'pool') }}</span><button class="link" type="button" @click="showAll">Show every pool</button></template>
          <span v-else>By name. Rows never move.</span>
          <span class="grow" />
          <button v-if="w.partial.value" class="link" type="button" :disabled="w.loading.value" @click="w.readMore()">Read more reports</button>
          <span v-else class="api wl-api">POST /api/v1/resources/kv/list</span>
        </div>
      </template>
    </section>

    <div class="b-side pair mid">
      <section v-if="!unread" class="card under" aria-labelledby="wl-all">
        <div class="card-h"><QIcon name="entities" /><h2 id="wl-all" class="t-title">In every application</h2></div>
        <QNumbers :groups="numbers" tight />
      </section>
      <section v-if="!unread" class="card under" aria-labelledby="wl-inst">
        <div class="card-h"><QIcon name="cluster" /><h2 id="wl-inst" class="t-title">Instances</h2><span v-if="w.loaded.value" class="count">{{ whole(instances.length) }}</span><span class="grow" /><span class="meta">workers</span></div>
        <div v-if="!w.loaded.value" class="list-b" aria-busy="true"><QSkelRows :rows="4" line="wl-i" bare :cols="['70%', { r: 36 }]" /></div>
        <div v-else :key="String(allInst)" v-fit="(o) => { out = o }" :class="allInst && !isStacked ? 'list-s scroll' : 'list-b'">
          <p v-if="!instances.length" class="none">None reports here.</p>
          <button v-for="i in shownInst" :key="i.id" class="line bare two-rows wl-i" type="button" data-kind="i" @click="open.show(i.id)">
            <span class="two-l"><QMid class="name" :class="{ soft: i.terminal }" :text="i.host" /><span class="sub"><QRing v-if="i.tone" /><span class="ell">{{ i.app }}, {{ i.word.toLowerCase() }}{{ i.sub ? `, ${i.sub}` : '' }}</span></span></span>
            <span class="r ink2">{{ i.workers.replace(' / ', ' of ') }}</span>
          </button>
        </div>
        <div v-if="instLeft > 0" class="card-f"><span class="grow" /><button class="link" type="button" @click="allInst = true">{{ whole(instLeft) }} more <QIcon name="right" sm /></button></div>
      </section>
      <section class="card under" aria-labelledby="wl-place">
        <div class="card-h"><QIcon name="state" /><h2 id="wl-place" class="t-title">Where they report</h2></div>
        <p class="note">Each instance writes its report into KV, with an expiry: one that stops is seen to stop. These are the reports in <span class="mono">{{ w.namespace.value }}</span><template v-if="w.group.value">, group <span class="mono">{{ w.group.value }}</span></template>.</p>
        <div class="card-f">
          <button class="btn second" type="button" aria-haspopup="dialog" @click="place = true">Read another place</button>
          <span class="grow" />
          <button v-if="custom" class="link" type="button" @click="readPlace(NAMESPACE, '')">Back to {{ NAMESPACE }}</button>
        </div>
      </section>
    </div>

    <WorkerDetail v-if="open.key.value && w.loaded.value" :d="detail" :queue="queueLine" @go="open.show($event)" @close="open.close()" />
  </QBoard>

  <QDialog :open="place" title="Where the reports are read" :call="draftCall" confirm-label="Read them" :blocked="!!placeWrong" @confirm="readPlace(nsDraft.trim(), groupDraft.trim())" @cancel="place = false">
    <div class="form">
      <QFormRow v-slot="{ id, noteId, bad }" label="KV namespace" wide :error="placeWrong" :note="`Workers write to ${NAMESPACE} unless they were told another.`">
        <span class="field" :class="{ bad }"><input :id="id" v-model="nsDraft" class="mono" type="text" maxlength="64" autocomplete="off" autocapitalize="off" spellcheck="false" :aria-describedby="noteId" /></span>
      </QFormRow>
      <QFormRow v-slot="{ id, noteId }" label="Group" wide note="Laravel’s remote_status.key, or an SDK consumer’s supervision group. Empty reads them all; one group reads less.">
        <span class="field"><input :id="id" v-model="groupDraft" class="mono" type="text" maxlength="255" placeholder="every group" autocomplete="off" autocapitalize="off" spellcheck="false" :aria-describedby="noteId" /></span>
      </QFormRow>
    </div>
  </QDialog>
</template>

<style>
.wl-card { container: workers / inline-size; }
.wl { grid-template-columns: minmax(0, 1fr) 178px 68px 62px 52px 96px; }
.wl > * { overflow: hidden; }
.line.wl { min-height: 50px; }
.wl-q { font-size: inherit; }
.wl-i { grid-template-columns: minmax(0, 1fr) auto; }
.list-s > .line.wl-i { min-height: 48px; }
@media (max-width: 1179.98px) { .wl-i .sub .ell { white-space: normal; } }
.lab.wl > * { overflow: visible; }
.wl-state { display: flex; flex-wrap: wrap; gap: 0 10px; height: 20px; line-height: 20px; }
.wl-state > .state { max-width: 100%; }
.wl-app { grid-template-columns: auto minmax(0, 1fr); column-gap: 20px; min-height: 42px; }
.wl-app ~ .wl-app { border-top-color: var(--rule); }
.wl-app :is(.name, .open) { font-weight: 600; }
.wl-orphan .open { color: inherit; font-weight: 400; }
.wl-facts { display: flex; flex-wrap: wrap; justify-content: flex-end; gap: 0 18px; height: 20px; line-height: 20px; overflow: hidden; font-variant-numeric: tabular-nums; }
.wl:not(.lab) > :first-child, .wl-orphan > :first-child, .wl-card .small-row > :is(:first-child, .small-sub) { padding-left: 14px; }
.wl-orphan { grid-template-columns: minmax(0, 1fr) auto; }
.wl-more { margin: 0 var(--pad); padding: 10px 0 12px 14px; border-top: 1px solid var(--line); }
@container workers (min-width: 1240px) { .wl { grid-template-columns: minmax(0, 1fr) 190px 90px 90px 80px 150px; column-gap: 20px; } }
@container workers (max-width: 900px) {
  .wl { grid-template-columns: minmax(0, 1fr) 172px 64px 62px 52px; }
  .wl > .c-line, .wl-api { display: none; }
}
@container workers (max-width: 600px) {
  .wl-app { grid-template-columns: minmax(0, 1fr); padding: 9px 0; row-gap: 0; line-height: 20px; }
  .wl-app .wl-facts { justify-content: flex-start; }
}
</style>
