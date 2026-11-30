<script setup>
// Replay or discard a cause, or one dead letter. It reads the rows it would
// take first, so it says how many there are now and what changes; a discard
// asks for the queue's name (or, across several queues, how many). What goes
// wrong stays in the dialog, with what did go through; another press takes
// what is left.
import { computed, ref, shallowRef, watch } from 'vue'
import { describeApiError } from '@/api/errors'
import { deleteRows, purgeQueue, replayRows } from '@/console/deadletters/dlActions'
import { SAMPLE, countText } from '@/console/deadletters/dlCauses'
import { toast } from '@/console/toasts'
import QDialog from '@/ui/QDialog.vue'
import QIcon from '@/ui/QIcon.vue'
import QRing from '@/ui/QRing.vue'
import { plural, whole } from '@/ui/numbers'
import { ago } from '@/console/when'
import { live, reach } from './useDead'

const props = defineProps({
  act: { type: Object, default: null },      // { kind, cause } or { kind, letter }
  where: { type: String, default: '' },
  d: { type: Object, required: true },       // useDeadLetters()
})
const emit = defineEmits(['close', 'done'])

// What it showed stays while it closes.
const a = shallowRef(null)
const steps = shallowRef([])                 // [{ queue, whole, dead, rows }]
const reading = ref(false)
const readError = ref('')
const busy = ref(false)
const progress = ref('')
const failed = ref('')
let seq = 0
const kind = computed(() => a.value?.kind)
const cause = computed(() => a.value?.cause || null)
const replay = computed(() => kind.value === 'replay')

async function prepare() {
  const my = ++seq
  readError.value = ''
  if (a.value.letter) {
    steps.value = [{ queue: a.value.letter.queue, whole: false, dead: 1, rows: [a.value.letter] }]
    return
  }
  reading.value = true
  steps.value = []
  try {
    const out = []
    for (const p of reach(cause.value).steps) {
      // Every dead letter of the queue has this cause: one call discards them, with no need to read them.
      const all = !replay.value && p.whole
      const rows = all ? [] : await props.d.freshRows(p.cause)
      if (my !== seq) return
      const dead = all ? props.d.queueRow(p.queue)?.dead ?? p.count : rows.length
      if (dead) out.push({ queue: p.queue, whole: all, dead, rows })
    }
    steps.value = out
  } catch (e) {
    if (my === seq) readError.value = describeApiError(e)
  } finally { if (my === seq) reading.value = false }
}
watch(() => props.act, (v) => {
  if (!v) { seq++; return }
  a.value = v
  failed.value = ''
  progress.value = ''
  prepare()
})

// ---- what it says ----
const n = computed(() => steps.value.reduce((s, p) => s + p.dead, 0))
const one = computed(() => (steps.value.length === 1 ? steps.value[0].queue : ''))
const title = computed(() => {
  const verb = replay.value ? 'Replay' : 'Discard'
  if (a.value?.letter) return `${verb} this dead letter?`
  return reading.value || !n.value ? `${verb} this cause` : `${verb} ${plural(n.value, 'dead letter')}?`
})
const pending = computed(() => (one.value ? props.d.queueRow(one.value)?.pending ?? null : null))
const before = computed(() => cause.value?.count ?? null)
const after = computed(() => (before.value == null ? '' : `${cause.value.exact ? '' : '≈ '}${whole(Math.max(0, before.value - n.value))}`))
const older = computed(() => !!cause.value && before.value > n.value && steps.value.some((p) => !p.whole))
const call = computed(() => {
  if (!steps.value.length) return ''
  if (replay.value) return a.value.letter ? `POST /api/v1/dlq/${a.value.letter.id}/replay {}` : `${whole(n.value)} × POST /api/v1/dlq/{id}/replay {}`
  if (a.value.letter) return `DELETE /api/v1/messages/${encodeURIComponent(a.value.letter.partitionId)}/${encodeURIComponent(a.value.letter.transactionId)}`
  const out = steps.value.filter((p) => p.whole).slice(0, 3).map((p) => `DELETE /api/v1/dlq?queue=${encodeURIComponent(p.queue)}`)
  const rest = steps.value.filter((p) => p.whole).length - out.length
  if (rest > 0) out.push(`and the same for ${plural(rest, 'more queue')}`)
  const single = steps.value.filter((p) => !p.whole).reduce((s, p) => s + p.rows.length, 0)
  if (single) out.push(`${whole(single)} × DELETE /api/v1/messages/{partitionId}/{transactionId}`)
  return out.join('\n')
})
const typed = computed(() => {
  if (replay.value || !n.value || reading.value) return ''
  if (a.value.letter) return a.value.letter.transactionId
  return one.value || String(n.value)
})
const confirm = computed(() => {
  if (failed.value) return 'Try what is left'
  if (a.value?.letter) return replay.value ? 'Replay it' : 'Discard it'
  if (replay.value) return cause.value && live(cause.value) ? `Replay ${whole(n.value)} anyway` : `Replay ${whole(n.value)}`
  return `Discard ${whole(n.value)}`
})

// ---- doing it ----
async function run() {
  if (busy.value || !n.value) return
  busy.value = true
  failed.value = ''
  const letter = a.value.letter || null
  let went = false
  try {
    if (replay.value) went = await runReplay()
    else went = await runDiscard()
  } catch (e) {
    failed.value = describeApiError(e)
  } finally {
    busy.value = false
    progress.value = ''
  }
  if (went) emit('done', { letter })
  if (!failed.value) emit('close')
  else if (!letter) await prepare()
}

async function runReplay() {
  const rows = steps.value.flatMap((p) => p.rows)
  const r = await replayRows(rows, (k, of) => { progress.value = `${whole(k)} of ${whole(of)}…` })
  if (r.failed) {
    const rest = r.notSent ? ` ${whole(r.notSent)} more ${r.notSent === 1 ? 'was' : 'were'} not sent${r.stopped ? '' : ', to keep the order of their partition'}.` : ''
    failed.value = `${r.moved ? `${whole(r.moved)} went back. ` : ''}${r.first}${rest}`
    return r.moved > 0
  }
  const also = [
    r.gone && `${whole(r.gone)} ${r.gone === 1 ? 'was' : 'were'} already gone`,
    r.duplicate && `${whole(r.duplicate)} ${r.duplicate === 1 ? 'was' : 'were'} already back in the queue, so ${r.duplicate === 1 ? 'it stays' : 'they stay'} here`,
  ].filter(Boolean)
  toast(r.moved ? `Replayed ${plural(r.moved, 'dead letter')}` : 'Nothing was replayed', `${r.moved ? `Back in ${one.value || plural(steps.value.length, 'queue')}` : 'No row was left to move'}${also.length ? `; ${also.join('; ')}` : ''}.`)
  return true
}

async function runDiscard() {
  let gone = 0
  let missed = 0
  for (const p of steps.value) {
    if (p.whole) { gone += await purgeQueue(p.queue); continue }
    const r = await deleteRows(p.rows, (k, of) => { progress.value = `${whole(k)} of ${whole(of)} in ${p.queue}…` })
    gone += r.deleted
    missed += r.missed
    if (r.failed) {
      failed.value = `${gone ? `${whole(gone)} deleted. ` : ''}${r.first}${r.stopped ? ' The rest were not sent.' : ''}`
      return gone > 0
    }
  }
  toast(gone ? `Discarded ${plural(gone, 'dead letter')}` : 'Nothing was discarded', `${missed ? `${whole(missed)} ${missed === 1 ? 'was' : 'were'} already gone. ` : ''}Nothing went back into ${one.value || 'a queue'}.`)
  return true
}
</script>

<template>
  <QDialog
    :open="!!act" :title="title" :where="where" :call="call" :confirm-label="confirm" :danger="!replay" :typed="typed" :busy="busy" :blocked="reading || !n"
    @confirm="run" @cancel="emit('close')"
  >
    <template v-if="a">
      <p v-if="reading" role="status">Reading the dead letters it would take…</p>
      <p v-else-if="readError" class="dlg-bad" role="alert"><QRing /><span>They could not be read: {{ readError }}</span></p>
      <p v-else-if="!n">None of the newest {{ SAMPLE }} dead letters has this cause now, so there is nothing to {{ kind }}.</p>
      <template v-else>
        <p v-if="replay">
          {{ a.letter ? 'It goes' : 'Each goes' }} back into {{ one ? '' : 'its queue' }}<span v-if="one" class="mono">{{ one }}</span>, at the end of its own partition, with the id <span class="mono">dlq:&lt;row id&gt;</span>, so replaying the same one twice writes nothing.
          <template v-if="!a.letter"> A partition’s go back oldest first, one at a time.</template>
        </p>
        <p v-else>
          {{ a.letter ? 'It is deleted' : 'They are deleted' }} and nothing goes back into {{ one ? '' : 'the queues' }}<span v-if="one" class="mono">{{ one }}</span>. This cannot be undone.
          <template v-if="a.letter"> If several groups dead-lettered this message, it goes for all of them.</template>
        </p>
        <div v-if="!a.letter" class="diff">
          <div v-if="before != null"><span class="k">Dead letters with this cause</span><span class="was num">{{ countText(cause) }}</span><QIcon name="to" sm /><span class="is">{{ after }}</span></div>
          <div v-if="one && pending != null && replay"><span class="k">Waiting in <span class="mono">{{ one }}</span></span><span class="was num">{{ whole(pending) }}</span><QIcon name="to" sm /><span class="is">{{ whole(pending + n) }}</span></div>
          <template v-if="!one">
            <div v-for="p in steps.slice(0, 6)" :key="p.queue"><span class="k mono">{{ p.queue }}</span><span class="is">{{ whole(p.dead) }}</span></div>
            <div v-if="steps.length > 6"><span class="k">and {{ plural(steps.length - 6, 'more queue') }}</span><span class="is">{{ whole(steps.slice(6).reduce((s, p) => s + p.dead, 0)) }}</span></div>
          </template>
        </div>
        <p v-if="older" class="t-sec ink2">These are the newest {{ SAMPLE }} of {{ one ? 'the queue' : 'each queue' }}. Older ones stay: {{ kind }} again to take more.</p>
        <p v-if="!replay && steps.some((p) => p.whole && p.dead > SAMPLE)" class="t-sec ink2">The newest {{ SAMPLE }} all have this cause. The older ones were not read, and go too.</p>
        <p v-if="replay && cause && live(cause)" class="dlg-bad"><QRing /><span>Still arriving, the last one {{ ago(cause.newest) }}: a replay now will most likely fail the same way.</span></p>
      </template>
      <p v-if="progress" class="num" role="status">{{ progress }}</p>
      <p v-if="failed" class="dlg-bad" role="alert"><QRing /><span>{{ failed }}</span></p>
    </template>
  </QDialog>
</template>
