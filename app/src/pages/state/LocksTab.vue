<script setup>
// The locks and semaphores held now, by name. Each is a lease kept in KV
// (the namespace queen-locks): it ends by itself unless its holder renews it.
// One opens beside the list; with none open, that column says how they work.
import { computed } from 'vue'
import { LOCKS_NAMESPACE } from '@/composables/useLocks'
import { leaseLeft, offWords } from '@/console/state/stateViews'
import { nowMs } from '@/console/useWindow'
import { fullTime } from '@/console/when'
import { span } from '@/console/words'
import { isPhone } from '@/frame/useLayout'
import QApi from '@/ui/QApi.vue'
import QBoard from '@/ui/QBoard.vue'
import QIcon from '@/ui/QIcon.vue'
import QMid from '@/ui/QMid.vue'
import QNumbers from '@/ui/QNumbers.vue'
import QRing from '@/ui/QRing.vue'
import QSkelRows from '@/ui/QSkelRows.vue'
import QState from '@/ui/QState.vue'
import QTabs from '@/ui/QTabs.vue'
import { useHold } from '@/ui/hold'
import { plural, whole } from '@/ui/numbers'
import { useOpen } from '@/ui/useOpen'
import LockDetail from './LockDetail.vue'

const props = defineProps({
  s: { type: Object, required: true },
  tabs: { type: Array, required: true },
  where: { type: String, default: '' },
})
const s = props.s
const kvOff = s.kvOff
const off = computed(() => (kvOff.value ? offWords('kv', kvOff.value) : null))
const all = computed(() => s.lockList.value?.rows || [])
const { shown: rows, on: hold } = useHold(all)
const rowKey = (l) => `l${l.key || l.name}`
const open = useOpen({ local: 'state' }, () => rows.value.map(rowKey))
const lock = computed(() => all.value.find((l) => rowKey(l) === open.key.value) || null)
const otherNs = computed(() => s.lockList.value?.otherNamespaces?.[0] || LOCKS_NAMESPACE)
const who = (l) => (l.kind === 'lock' ? l.holders[0]?.owner || 'no owner given' : plural(l.holders.length, 'holder'))
const numbers = computed(() => {
  // Not read is not none: a dash, once it is known that they can't be.
  const say = (n) => (s.lockList.value ? whole(n) : kvOff.value || s.locksError.value ? '–' : null)
  const of = (kind) => all.value.filter((l) => l.kind === kind)
  return [[
    { label: 'Locks', value: say(of('lock').length) },
    { label: 'Semaphores', value: say(of('semaphore').length) },
    { label: 'Holders', value: say(all.value.reduce((n, l) => n + l.holders.length, 0)) },
  ]]
})
const call = computed(() => (s.locks.value?.absent ? 'GET /api/v1/resources/kv/namespaces' : 'POST /api/v1/resources/kv/list'))
</script>

<template>
  <QBoard shape="list">
    <section class="card b-main lo-card" aria-label="Locks and semaphores">
      <QTabs :tabs="tabs" current="locks" label="What is kept" />
      <QState v-if="off" :title="off.title" :retry="kvOff === 'gated' ? null : s.retry">Locks and semaphores are kept there.{{ kvOff === 'paused' ? ` ${off.text}` : '' }}</QState>
      <QState v-else-if="s.locksError.value && !s.locks.value" title="The locks could not be read" failed :retry="s.retry">{{ s.locksError.value }}</QState>
      <div v-else-if="!s.locks.value" class="list-s" aria-busy="true">
        <p v-if="!isPhone" class="lab top lo"><span>Name</span><span>Kind</span><span class="c-who">Held by</span><span class="r">Held for</span><span class="r">Lease left</span></p>
        <QSkelRows v-if="isPhone" :rows="4" line="small-row" :cols="['70%', { r: 50 }, '60%', { r: 40 }]" call="POST /api/v1/resources/kv/list" />
        <QSkelRows v-else :rows="5" line="lo" :cols="['64%', 70, { w: '60%', cls: 'c-who' }, { r: 50 }, { r: 40 }]" call="POST /api/v1/resources/kv/list" />
      </div>
      <QState v-else-if="!rows.length" title="Nothing is held now">A lock lets one worker at a time do a job that no message starts, like a nightly run. A semaphore lets a few.</QState>
      <div v-else class="list-s scroll" :role="isPhone ? undefined : 'table'" aria-label="Locks and semaphores held" tabindex="-1" v-bind="hold">
        <template v-if="isPhone">
          <button v-for="l in rows" :key="rowKey(l)" class="line small-row" type="button" :data-key="rowKey(l)" :aria-current="open.is(rowKey(l))" aria-haspopup="dialog" @click="open.toggle(rowKey(l))">
            <QMid class="name" :text="l.name" /><span class="r ink2">{{ l.sinceMs == null ? '–' : span((nowMs - l.sinceMs) / 1000) }}</span>
            <span class="small-sub"><span v-if="l.namespace" class="mono ink3">{{ l.namespace }}</span><span class="ink3">{{ l.kind }}</span><QMid v-if="l.kind === 'lock' && l.holders[0]?.owner" class="mono ink2" :text="who(l)" /><span v-else class="ink2 ell">{{ who(l) }}</span></span><span class="r ink3">{{ leaseLeft(l.endsMs, nowMs) }}</span>
          </button>
        </template>
        <template v-else>
          <div class="lab top lo" role="row"><span role="columnheader">Name</span><span role="columnheader">Kind</span><span role="columnheader" class="c-who">Held by</span><span role="columnheader" class="r">Held for</span><span role="columnheader" class="r">Lease left</span></div>
          <div v-for="l in rows" :key="rowKey(l)" class="line click lo" role="row" :data-key="rowKey(l)" :aria-current="open.is(rowKey(l))" @click="open.toggle(rowKey(l))">
            <span role="rowheader" class="lo-name"><button class="open" type="button" :aria-expanded="open.is(rowKey(l))"><QMid :text="l.name" /></button><span v-if="l.namespace" class="lo-ns mono ink3">{{ l.namespace }}</span></span>
            <span role="cell" class="ink2">{{ l.kind }}</span>
            <span role="cell" class="c-who"><QMid v-if="l.kind === 'lock' && l.holders[0]?.owner" class="name soft" :text="who(l)" /><span v-else class="ink3">{{ who(l) }}</span></span>
            <span role="cell" class="r ink2" :title="l.sinceMs ? `Since ${fullTime(l.sinceMs)}` : undefined">{{ l.sinceMs == null ? '–' : span((nowMs - l.sinceMs) / 1000) }}</span>
            <span role="cell" class="r ink2" :title="l.kind === 'lock' ? undefined : 'Of the holder whose lease ends first'">{{ leaseLeft(l.endsMs, nowMs) }}</span>
          </div>
        </template>
        <p v-if="s.lockList.value.other" class="none">{{ plural(s.lockList.value.other, 'row') }} in <RouterLink class="in mono" :to="{ path: '/state', query: { ns: otherNs } }">{{ otherNs }}</RouterLink> {{ s.lockList.value.other === 1 ? 'is not a lock' : 'are not locks' }}.</p>
        <p v-if="s.locks.value.truncated" class="none">These are the first 1,000 holders, by name. There are more.</p>
      </div>
      <div v-if="rows.length" class="card-f">
        <template v-if="s.locksError.value"><QRing /><span class="ink2">The last read failed. This is how it was before.</span></template>
        <span v-else>By name</span><span class="grow" /><QApi class="lo-api" :call="call" />
      </div>
    </section>

    <div class="b-side pair top">
      <section class="card under" aria-labelledby="lo-all">
        <div class="card-h"><QIcon name="lock" /><h2 id="lo-all" class="t-title">Held now</h2></div>
        <QNumbers :groups="numbers" tight solo />
      </section>
      <section class="card under" aria-labelledby="lo-how">
        <div class="card-h"><QIcon name="clock" /><h2 id="lo-how" class="t-title">How they work</h2></div>
        <ul class="rules">
          <li>Each is a lease. Its holder renews it, and if it stops renewing, it ends by itself and another worker can take it.</li>
          <li>A lock stops no write on its own. A transaction that is guarded by it commits only while its holder still has it.</li>
          <li>Nothing here frees one. To free it, stop its holder.</li>
        </ul>
      </section>
    </div>
    <LockDetail v-if="open.key.value" :lock="lock" @close="open.close()" />
  </QBoard>
</template>

<style>
.lo-card { container: locks / inline-size; }
.lo { grid-template-columns: minmax(0, 1.5fr) 82px minmax(0, 1fr) 84px 72px; }
.lo-name { display: flex; align-items: baseline; gap: 8px; min-width: 0; }
.lo-ns { font-size: var(--t-sec); flex: none; }
@container locks (max-width: 720px) { .lo { grid-template-columns: minmax(0, 1fr) 92px 92px 76px; } .lo > .c-who, .lo-api { display: none; } }
</style>
