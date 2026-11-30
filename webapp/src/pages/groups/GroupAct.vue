<script setup>
// What you can do to a group, one dialog at a time: skip what waits, read
// again from a time, move one partition (to its newest message, or back to a
// time), change a filtered group's where, delete it on one queue or on all of
// them. Each says what changes, on which cluster, and the exact call before
// it runs (groupsView builds the call, and sends those same parts). What
// loses messages asks for a name. An answer that moved or deleted nothing is
// a failure, and says so: it did nothing.
import { computed, ref, shallowRef, watch } from 'vue'
import { consumers as consumersApi, queues as queuesApi } from '@/api'
import { describeApiError } from '@/api/errors'
import { toast } from '@/console/toasts'
import { clock, timeZone } from '@/console/useWindow'
import {
  deleteCall, deleteOutcome, parseWhen, partitionCall, restartOf, seekCall, seekOutcome, sendCall, whenText, whereCall, whereOutcome,
} from '@/console/queues/groupsView'
import { parseWhere } from '@/console/queues/whereText'
import QDialog from '@/ui/QDialog.vue'
import QFormRow from '@/ui/QFormRow.vue'
import QIcon from '@/ui/QIcon.vue'
import QRing from '@/ui/QRing.vue'
import QSeg from '@/ui/QSeg.vue'
import QSuggest from '@/ui/QSuggest.vue'
import { plural, whole } from '@/ui/numbers'

const props = defineProps({
  // { kind: 'skip'|'seek'|'partition'|'where'|'delete'|'deleteAll', row, partition?, waiting?, worker?, to?, rows? }
  // A 'partition' with none named asks for one; `to` ('end' | 'time') is where it starts;
  // `rows` are the group's rows on every queue, for 'deleteAll'.
  act: { type: Object, default: null },
  where: { type: String, default: '' },   // the cluster
})
const emit = defineEmits(['close', 'done'])

const busy = ref(false)
const failed = ref('')
const keep = ref(false)            // keep its subscription
const time = ref('')
const partTo = ref('end')          // 'end' | 'time'
const partName = ref('')
const partList = shallowRef([])
const whereField = ref('')
// The dialog keeps what it was about while it closes.
const a = shallowRef(null)
watch(() => props.act, (x) => {
  if (!x) return
  a.value = x
  failed.value = ''
  keep.value = false
  time.value = whenText(Date.now() - 3600_000)
  partTo.value = x.to === 'time' ? 'time' : 'end'
  partName.value = ''
  partList.value = []
  whereField.value = x.kind === 'where' ? (x.row?.filter?.where || '') : ''
  if (x.kind === 'partition' && !x.partition) loadPartitions(x.row.queue)
}, { immediate: true })
async function loadPartitions(queue) {
  try {
    const r = await queuesApi.partitions({ queue, limit: 500 }, { quiet: true, probe: true })
    if (a.value?.row?.queue === queue) partList.value = (r.data?.partitions || []).filter((p) => typeof p.partition === 'string').map((p) => ({ value: p.partition, note: p.pending ? `${whole(p.pending)} waiting` : '' }))
  } catch { /* nothing to suggest: the field still takes a name */ }
}

const kind = computed(() => a.value?.kind || '')
const row = computed(() => a.value?.row || null)
const label = computed(() => row.value?.label || '')
const queue = computed(() => row.value?.queue || '')
const reader = computed(() => (row.value?.queueMode ? 'reads without a group' : label.value))
const day = (ms) => new Date(ms).toLocaleString(undefined, { day: 'numeric', month: 'short', hour: '2-digit', minute: '2-digit' })
const tz = timeZone()
// A seek moves the group on every partition of the queue, whether it has read it or not.
const across = computed(() => {
  const n = row.value?.partitions ?? row.value?.members
  return n == null ? 'every partition' : n === 1 ? 'its one partition' : `all ${whole(n)} partitions`
})
const allRows = computed(() => a.value?.rows || [])
const sum = (pick) => allRows.value.reduce((s, r) => s + (r[pick] || 0), 0)

// ---- one partition, and the time of a seek ----
const part = computed(() => a.value?.partition || partName.value.trim())
const wantsTime = computed(() => kind.value === 'seek' || (kind.value === 'partition' && partTo.value === 'time'))
const at = computed(() => parseWhen(time.value))
const timeWrong = computed(() => {
  if (!wantsTime.value) return ''
  if (at.value == null) return 'A day and a time, like 2026-10-31 09:30, or only a time, for today.'
  if (at.value > Date.now()) return 'That is still to come. To go past everything that waits, skip it.'
  return ''
})
const atWords = computed(() => (at.value == null ? '' : new Date(at.value).toDateString() === new Date().toDateString() ? clock(at.value) : day(at.value)))
const AGO = [['15 min', 900], ['1 h', 3600], ['6 h', 21_600], ['24 h', 86_400]]
const PART_TO = [{ value: 'end', label: 'To its newest message' }, { value: 'time', label: 'Back to a time' }]

// ---- a filtered group's where, read as the broker reads it ----
const whereNow = computed(() => row.value?.filter || null)   // { where, known }
const whereWrong = computed(() => {
  if (kind.value !== 'where') return ''
  const err = parseWhere(whereField.value).error
  if (err) return err
  return whereNow.value?.known && whereField.value.trim() === whereNow.value.where ? 'That is the where it has.' : ''
})

// ---- the call shown, and sent ----
const call = computed(() => {
  const x = a.value
  const r = row.value
  if (!x || !r) return null
  if (x.kind === 'skip') return seekCall(r.name, r.queue)
  if (x.kind === 'seek') return seekCall(r.name, r.queue, at.value ?? Date.now())
  if (x.kind === 'partition') return partitionCall(r.name, r.queue, part.value || '…', partTo.value === 'time' ? (at.value ?? Date.now()) : null)
  if (x.kind === 'where') return whereCall(r.name, r.queue, whereField.value)
  return deleteCall(r.name, x.kind === 'deleteAll' ? null : r.queue, !keep.value)
})
// Until the time reads as one the call shows where it goes, not a made-up moment.
const callText = computed(() => {
  const c = call.value
  if (!c) return ''
  const text = wantsTime.value && timeWrong.value ? `POST ${c.path} {"timestamp":"…"}` : c.text
  return kind.value === 'partition' && !part.value ? text.replace(encodeURIComponent('…'), '…') : text
})

// ---- what a deleted group does if its workers come back ----
const SUBS = [{ value: false, label: 'Goes too' }, { value: true, label: 'Stays' }]
const restart = computed(() => {
  const r = row.value
  if (!r) return ''
  const everywhere = kind.value === 'deleteAll'
  const w = everywhere ? sum('waiting') : r.waiting
  const skipped = w > 0 ? `, so the ${whole(w)} waiting now ${w === 1 ? 'is' : 'are'} skipped` : ''
  const on = everywhere ? 'a queue' : 'it'
  const s = restartOf(r, keep.value)
  if (s.kind === 'queueMode') return 'Reads without a group always start from the oldest message a queue keeps: the next one gets every message it still has, again.'
  if (s.kind === 'fresh') return `If its workers read ${on} again it starts as a new group, as they ask: by default with what is pushed after that${skipped}.`
  if (everywhere) return 'If its workers read a queue again, it starts where its subscription there says, and what it read since is delivered again.'
  const from = s.kind === 'all' ? 'every message the queue still keeps' : `everything the queue still keeps since ${s.since ? day(s.since) : 'its first read'}`
  return `If its workers read it again, ${from} is delivered to it again.`
})

// ---- the words ----
const title = computed(() => ({
  skip: `Skip what waits for ${label.value}`,
  seek: `Seek ${label.value} to a time`,
  partition: a.value?.partition ? `Seek a partition of ${label.value}` : `Seek one partition of ${label.value}`,
  where: `Change the where of ${label.value}`,
  delete: `Delete ${label.value} on this queue`,
  deleteAll: `Delete ${label.value} on every queue`,
})[kind.value] || '')
const confirm = computed(() => ({ skip: 'Skip it all', seek: 'Seek', where: 'Change the where', delete: 'Delete', deleteAll: 'Delete everywhere' })[kind.value]
  || (partTo.value === 'time' ? 'Seek' : 'Skip it'))
// Reading again delivers twice; skipping and deleting lose. Only those are dangerous.
const danger = computed(() => kind.value !== 'where' && !wantsTime.value)
const typed = computed(() => (['skip', 'delete', 'deleteAll'].includes(kind.value) ? (row.value?.queueMode ? queue.value : row.value?.name || '') : ''))
const blocked = computed(() => !!timeWrong.value || !!whereWrong.value || (kind.value === 'partition' && !part.value))

async function run() {
  const c = call.value
  if (!c || busy.value || blocked.value) return
  busy.value = true
  failed.value = ''
  const who = label.value
  try {
    const data = (await sendCall(consumersApi, c))?.data
    if (c.kind === 'where') {
      const o = whereOutcome(data)
      if (!o.ok) { failed.value = o.problem; return }
      toast(`${who} has a new where`, `It applies from the next push to ${c.queue}.`)
    } else if (c.kind === 'seek' || c.kind === 'seekPartition') {
      const o = seekOutcome(data)
      if (!o.ok) { failed.value = o.problem; return }
      if (c.kind === 'seekPartition') toast(c.body.timestamp ? `${who} reads ${c.partition} again from ${atWords.value}` : `${who} skipped what waited in ${c.partition}`)
      else if (c.body.timestamp) toast(`${who} reads ${c.queue} again from ${atWords.value}`, `${plural(o.moved, 'partition')} moved.`)
      else toast(`${who} skipped what waited in ${c.queue}`, `${plural(o.moved, 'partition')} moved to their newest message.`)
    } else {
      const o = deleteOutcome(data)
      if (!o.ok) { failed.value = o.problem; return }
      toast(c.queue ? `${who} is deleted on ${c.queue}` : `${who} is deleted on every queue`, `${plural(o.deleted, 'cursor')} gone${c.deleteMetadata ? ', and its subscription' : '. Its subscription stays'}.`)
    }
    emit('done', { call: c })
    emit('close')
  } catch (e) {
    failed.value = describeApiError(e)
  } finally { busy.value = false }
}
</script>

<template>
  <QDialog
    :open="!!act" :title="title" :where="where" :call="callText" :confirm-label="confirm" :danger="danger" :typed="typed" :busy="busy" :blocked="blocked"
    @confirm="run" @cancel="emit('close')"
  >
    <template v-if="a && row">
      <!-- skip what waits -->
      <template v-if="kind === 'skip'">
        <p><b class="strong">{{ plural(row.waiting, 'message') }}</b> of <span class="mono">{{ queue }}</span> {{ row.waiting === 1 ? 'is' : 'are' }} never delivered to {{ reader }}. It goes to the newest message of {{ across }}.</p>
        <p class="t-sec">Other groups keep theirs. What its workers hold now is let go. To read the skipped ones after all, seek to a time before they came, while the queue still keeps them.</p>
      </template>

      <!-- read again from a time -->
      <div v-else-if="kind === 'seek'" class="form">
        <QFormRow v-slot="{ id, noteId, bad }" label="Read again from" wide :error="timeWrong" :note="`In ${tz}.`">
          <span class="field" :class="{ bad }"><input :id="id" v-model="time" class="mono" type="text" autocomplete="off" spellcheck="false" :aria-describedby="noteId" /></span>
          <span class="ga-ago" role="group" aria-label="Or this long ago"><button v-for="[t, s] in AGO" :key="s" class="link soft" type="button" @click="time = whenText(Date.now() - s * 1000)">{{ t }} ago</button></span>
        </QFormRow>
        <p v-if="!timeWrong" class="t-body frow wide">Everything pushed to {{ across }} of {{ queue }} from {{ atWords }} on is delivered to {{ reader }} again, read or not. What is older and still waits is skipped.</p>
        <p v-if="!timeWrong" class="t-sec frow wide">What its workers hold now is let go.</p>
      </div>

      <!-- one partition -->
      <div v-else-if="kind === 'partition'" class="form">
        <QFormRow v-if="!a.partition" v-slot="{ id }" :label="`A partition of ${queue}`" wide>
          <QSuggest :id="id" v-model="partName" :options="partList" placeholder="customer-123" />
        </QFormRow>
        <dl v-else class="dl frow wide ga-part">
          <dt>Partition</dt><dd class="mono">{{ a.partition }}</dd>
          <template v-if="a.waiting != null"><dt>Waiting</dt><dd>{{ whole(a.waiting) }}</dd></template>
          <template v-if="a.worker"><dt>Held by</dt><dd class="mono">{{ a.worker }}</dd></template>
        </dl>
        <QFormRow label="Move it" group wide><QSeg v-model="partTo" :options="PART_TO" label="Move it" /></QFormRow>
        <template v-if="partTo === 'time'">
          <QFormRow v-slot="{ id, noteId, bad }" label="Read it again from" wide :error="timeWrong" :note="`In ${tz}.`">
            <span class="field" :class="{ bad }"><input :id="id" v-model="time" class="mono" type="text" autocomplete="off" spellcheck="false" :aria-describedby="noteId" /></span>
            <span class="ga-ago" role="group" aria-label="Or this long ago"><button v-for="[t, s] in AGO" :key="s" class="link soft" type="button" @click="time = whenText(Date.now() - s * 1000)">{{ t }} ago</button></span>
          </QFormRow>
          <p v-if="!timeWrong" class="t-body frow wide">Everything pushed to this partition from {{ atWords }} on is delivered to {{ reader }} again, read or not.</p>
        </template>
        <p v-else class="t-body frow wide">What waits in this partition is never delivered to {{ reader }}.</p>
        <p class="t-sec frow wide">The other partitions of {{ queue }} stay where they are.</p>
      </div>

      <!-- a filtered group's where -->
      <div v-else-if="kind === 'where'" class="form">
        <QFormRow v-slot="{ id, noteId, bad }" :label="`What it gets of ${queue}`" wide :error="whereWrong" :note="whereField.trim() ? 'Conditions on data.<path>, headers.<name>, queue or partition, joined by and.' : 'Empty: every message.'">
          <span class="field" :class="{ bad }"><input :id="id" v-model="whereField" class="mono" type="text" autocomplete="off" autocapitalize="off" spellcheck="false" placeholder="data.kind = 'order.paid'" :aria-describedby="noteId" /></span>
        </QFormRow>
        <div class="diff frow wide ga-diff">
          <div><span class="k mono">{{ whereNow?.where || (whereNow?.known ? 'every message' : 'not in this answer') }}</span></div>
          <div><QIcon name="to" sm /><span class="is mono">{{ whereField.trim() || 'every message' }}</span></div>
        </div>
        <p class="t-sec frow wide">It applies from the next push. What already waits for it stays, and nothing pushed before is added or taken back.</p>
      </div>

      <!-- delete -->
      <template v-else>
        <p v-if="kind === 'deleteAll'">Its place in all {{ allRows.length }} queues it reads goes: {{ plural(sum('members'), 'cursor') }}.</p>
        <p v-else>Its place in <span class="mono">{{ queue }}</span> goes: {{ plural(row.members, 'cursor') }}.</p>
        <QFormRow v-if="!row.queueMode" label="Its subscription" group class="ga-sub"><QSeg v-model="keep" :options="SUBS" label="Its subscription" /></QFormRow>
        <p class="t-sec ga-then">{{ restart }} It cannot be undone.</p>
      </template>
      <p v-if="failed" class="dlg-bad" role="alert"><QRing /><span>{{ failed }}</span></p>
    </template>
  </QDialog>
</template>

<style>
.ga-ago { display: flex; flex-wrap: wrap; gap: 4px 16px; }
.ga-part { width: 100%; display: grid; }
.ga-diff { width: 100%; margin: 0; gap: 0; }
.ga-diff > div { width: 100%; }
.ga-sub { margin-top: 16px; }
.ga-then { margin-top: 14px !important; }
</style>
