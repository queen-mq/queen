<script setup>
// The newest messages, as the body of a card: what narrows them, 20 rows, and
// the pages. A row is when it was pushed, where it is, its transactionId and
// its state; it opens the message. Rows never move: what arrived since is
// counted at the bottom, and shown when you ask.
//
// The card around it has the class `ml-card`.
import { computed, ref, watch } from 'vue'
import QApi from '@/ui/QApi.vue'
import QIcon from '@/ui/QIcon.vue'
import QMid from '@/ui/QMid.vue'
import QPick from '@/ui/QPick.vue'
import QRing from '@/ui/QRing.vue'
import QSeg from '@/ui/QSeg.vue'
import QSkelRows from '@/ui/QSkelRows.vue'
import QState from '@/ui/QState.vue'
import { plural, whole } from '@/ui/numbers'
import { isPhone } from '@/frame/useLayout'
import { clock } from '@/console/useWindow'
import { MAX_OFFSET, PAGE, STATUSES, emptyParts, relaxOf } from '@/console/queues/messagesView'
import { useQueuesStore } from '@/stores/queuesStore'
import WherePick from './WherePick.vue'
import { keyOf } from './useMessages'

const props = defineProps({
  m: { type: Object, required: true },        // useMessages()
  here: { type: Boolean, default: false },    // on a queue's own page
})
const qs = useQueuesStore()
const m = props.m

// ---- what narrows it ----
const status = computed({ get: () => m.filters.value.status, set: (v) => m.setFilters({ status: v }) })
const part = ref(m.filters.value.partition)
watch(() => m.filters.value.partition, (v) => { part.value = v })
function setPart() { const v = part.value.trim(); if (v !== m.filters.value.partition) m.setFilters({ partition: v }) }
// Partition and queue picked by hand are let go of first when nothing matches.
const relax = computed(() => {
  const f = props.here ? { ...m.filters.value, queue: '' } : m.filters.value
  return m.offset.value ? null : relaxOf(f)
})

// ---- the rows ----
const one = computed(() => props.here || !!m.filters.value.queue)
const DAY = new Intl.DateTimeFormat(undefined, { day: 'numeric', month: 'short' })
const today = (ms) => new Date(ms).toDateString() === new Date().toDateString()
const cells = computed(() => m.rows.value.map((r) => ({
  ...r,
  open: keyOf(r.pid, r.txn),
  time: r.at == null ? '–' : clock(r.at, true),
  day: r.at == null || today(r.at) ? '' : DAY.format(new Date(r.at)),
  says: r.word.charAt(0).toUpperCase() + r.word.slice(1),
  tone: r.status === 'completed' ? 'ink3' : r.status === 'dead_letter' ? 'ink' : 'ink2',
})))
const box = ref(null)
watch([() => m.offset.value, () => JSON.stringify(m.filters.value)], () => { if (box.value) box.value.scrollTop = 0 })

const empty = computed(() => emptyParts(m.filters.value, { offset: m.offset.value, when: m.when.value }))
const range = computed(() => `${whole(m.offset.value + 1)}–${whole(m.offset.value + m.rows.value.length)}, newest first`)
const arrived = computed(() => (m.newer.value >= PAGE ? `${PAGE} or more newer` : `${whole(m.newer.value)} newer`))
</script>

<template>
  <div class="fbar ml-bar">
    <WherePick v-if="!here" :queue="m.filters.value.queue" :namespace="m.filters.value.namespace" :task="m.filters.value.task" :queues="qs.queues.value" @pick="m.setFilters" />
    <label class="field ml-part">
      <QIcon name="partition" sm />
      <input
        v-model="part" class="mono" type="text" placeholder="A partition" aria-label="Only this partition" enterkeyhint="search" autocomplete="off" autocapitalize="off" spellcheck="false"
        @keydown.enter="setPart" @blur="setPart"
      />
    </label>
    <QSeg v-model="status" class="ml-seg" :options="STATUSES" label="State" />
    <QPick v-model="status" class="ml-pick" :options="STATUSES" label="State" prefix="State" />
  </div>

  <QState v-if="m.error.value" title="The messages could not be read" failed :retry="m.first" :busy="m.pending.value">{{ m.error.value }}</QState>
  <div v-else-if="!m.loaded.value" class="list-s" aria-busy="true">
    <p v-if="!isPhone" class="lab ml" :class="{ one }"><span>Pushed at</span><span>{{ one ? 'transactionId, and its partition' : 'Queue, and the partition' }}</span><span v-if="!one" class="c-id">transactionId</span><span>State</span></p>
    <QSkelRows v-if="isPhone" :rows="9" line="small-row" :cols="['64%', { r: 58 }, '44%', null]" call="GET /api/v1/messages" />
    <QSkelRows v-else :rows="13" :line="one ? 'ml one' : 'ml'" :cols="[58, '64%', ...(one ? [] : [{ w: '78%', cls: 'c-id' }]), 48]" call="GET /api/v1/messages" />
  </div>
  <QState v-else-if="!m.rows.value.length" :title="empty.map((p) => p.t).join('')">
    <template v-if="!m.offset.value">The time at the top right says how far back this looks.</template>
    <template v-if="relax || m.offset.value" #act>
      <button v-if="m.offset.value" class="btn second" type="button" @click="m.first()">Back to the newest</button>
      <button v-else class="btn second" type="button" @click="m.setFilters(relax.patch)">{{ relax.label }}</button>
    </template>
  </QState>

  <div v-else ref="box" class="list-s scroll" :class="{ wait: m.pending.value }" :role="isPhone ? undefined : 'table'" aria-label="The newest messages" :aria-busy="m.pending.value" tabindex="-1">
    <template v-if="isPhone">
      <button
        v-for="c in cells" :key="c.key" class="line small-row" type="button" :data-key="c.open" :aria-current="m.open.is(c.open)" aria-haspopup="dialog" :disabled="!c.addressable"
        @click="m.open.toggle(c.open)"
      >
        <QMid class="name" :text="one ? c.txn || 'no transactionId' : c.queue" />
        <span class="r ink2">{{ c.time }}</span>
        <span class="small-sub"><span :class="c.tone">{{ c.says }}</span><QMid class="mono ink3" :text="c.partition" /></span>
        <span class="r ink3">{{ c.day || c.read }}</span>
      </button>
    </template>
    <template v-else>
      <div class="lab ml" :class="{ one }" role="row">
        <span role="columnheader">Pushed at</span>
        <span role="columnheader">{{ one ? 'transactionId, and its partition' : 'Queue, and the partition' }}</span>
        <span v-if="!one" role="columnheader" class="c-id">transactionId</span>
        <span role="columnheader">State</span>
      </div>
      <div
        v-for="c in cells" :key="c.key" class="line ml" :class="{ click: c.addressable, one }" role="row" :data-key="c.open" :aria-current="m.open.is(c.open)"
        @click="c.addressable && m.open.toggle(c.open)"
      >
        <span class="two-l" role="cell" :title="c.raw.createdAt"><span class="num">{{ c.time }}</span><span v-if="c.day" class="sub">{{ c.day }}</span></span>
        <span class="two-l" role="rowheader">
          <button v-if="c.addressable" class="open" type="button" :aria-expanded="m.open.is(c.open)" :aria-label="`${c.txn}, in ${c.queue}`"><QMid :text="one ? c.txn : c.queue" /></button>
          <span v-else class="name">{{ one ? 'no transactionId' : c.queue }}</span>
          <span class="sub" :title="c.partition"><span class="mono ell ml-p">{{ c.partition }}</span></span>
        </span>
        <span v-if="!one" class="c-id" role="cell"><QMid v-if="c.txn" class="name soft" :text="c.txn" /><span v-else class="ink3">none</span></span>
        <span class="two-l" role="cell"><span :class="c.tone">{{ c.says }}</span><span v-if="c.read" class="sub">{{ c.read }}</span></span>
      </div>
    </template>
  </div>

  <div v-if="m.loaded.value && !m.error.value && m.rows.value.length" class="card-f ml-f">
    <template v-if="m.stale.value"><QRing /><span class="ink2">The last read failed. These are the messages of {{ clock(m.stale.value.at) }}.</span></template>
    <template v-else>
      <span class="num" :title="m.olderNext.value.deep ? `The broker pages no deeper than the newest ${plural(MAX_OFFSET, 'message')}: narrow the time to read older ones.` : undefined">{{ m.olderNext.value.deep ? `The ${whole(MAX_OFFSET)} newest end here. Narrow the time for older ones.` : range }}</span>
      <button v-if="m.newer.value" class="link" type="button" role="status" @click="m.first()">{{ m.offset.value ? `${arrived}: back to the newest` : `${arrived}: show them` }}</button>
    </template>
    <span class="grow" />
    <QApi class="ml-api" call="GET /api/v1/messages" :full="m.call.value" />
    <span class="ml-pages">
      <button class="link" type="button" :disabled="!m.offset.value" @click="m.goNewer"><QIcon name="left" sm />Newer</button>
      <button class="link" type="button" :disabled="!m.olderNext.value.can" @click="m.goOlder">Older<QIcon name="right" sm /></button>
    </span>
  </div>
</template>

<style>
.ml-card { container: messages / inline-size; }
.ml { grid-template-columns: 66px minmax(0, 1.25fr) minmax(0, 1fr) 92px; }
.ml.one { grid-template-columns: 66px minmax(0, 1fr) 92px; }
.line.ml { min-height: 50px; }
.ml-p { font-size: inherit; }
.ml-part { flex: 1 1 0; padding-left: 12px; }
.ml-pages { flex: none; display: flex; gap: 18px; }
.list-s.wait { opacity: .6; }
.ml-pick { display: none; }
@container messages (min-width: 1240px) {
  .ml, .ml.one { column-gap: 24px; }
  .ml-part { flex: 0 1 340px; }
  .ml-bar .wp { flex: 0 1 420px; }
  .ml-seg { margin-left: auto; }
}
@container messages (max-width: 801px) {
  .ml-seg { display: none; }
  .ml-pick { display: inline-flex; flex: none; }
  .ml-api { display: none; }
}
@container messages (max-width: 700px) {
  .ml:not(.one) { grid-template-columns: 66px minmax(0, 1fr) 92px; }
  .ml > .c-id { display: none; }
}
@media (max-width: 719.98px) {
  .ml-bar .wp { flex: 1 0 100%; }
  .ml-bar > .ml-part { flex: 1 1 0; }
  .ml-f { flex-wrap: wrap; row-gap: 10px; }
  .ml-pages { flex: 1 0 100%; justify-content: space-between; }
  .ml-pages .link { min-height: 36px; }
}
</style>
