<script setup>
// One message: its state and who read it, where it is, its headers and
// traces, and its payload as it is: JSON, a Kafka record (decoded, or as
// stored), or a plain word on why it cannot be shown (encrypted with a key
// this broker does not have, or removed by retention). What you can do: push
// a copy, copy it as curl, and delete it when it is a dead letter.
import { computed, ref, shallowRef, watch } from 'vue'
import { messages as messagesApi, traces as tracesApi } from '@/api'
import client from '@/api/client'
import { describeApiError } from '@/api/errors'
import { HEX_LIMIT, fieldLine, hexDump, kafkaRecordPlain, recordTime } from '@/composables/kafkaRecord'
import { payloadToText } from '@/composables/usePushVerdict'
import { useAutoRefresh } from '@/composables/useRefresh'
import {
  callText, copyOf, curlOf, deleteAnswer, deleteMessageRequest, groupStates, groupsDiffer, headerRows, messageState, payloadOf, traceSummary,
} from '@/console/queues/messagesView'
import { alsoIn } from '@/console/queues/routeView'
import { toast } from '@/console/toasts'
import { clock, nowMs } from '@/console/useWindow'
import { span } from '@/console/words'
import { useFrame } from '@/frame/useFrame'
import { currentEpoch, useIdentity } from '@/stores/identity'
import { useQueuesStore } from '@/stores/queuesStore'
import { copyText } from '@/ui/copy'
import QApi from '@/ui/QApi.vue'
import QDetail from '@/ui/QDetail.vue'
import QDialog from '@/ui/QDialog.vue'
import QIcon from '@/ui/QIcon.vue'
import QJson from '@/ui/QJson.vue'
import QMenu from '@/ui/QMenu.vue'
import QRing from '@/ui/QRing.vue'
import QSeg from '@/ui/QSeg.vue'
import QSkelDetail from '@/ui/QSkelDetail.vue'
import QWords from '@/ui/QWords.vue'
import { bytes, plural, whole } from '@/ui/numbers'

const props = defineProps({
  pick: { type: Object, required: true },   // { pid, txn }
  row: { type: Object, default: null },     // what the list said of it, until its own read answers
  here: { type: Boolean, default: false },  // on its queue's own page
})
const emit = defineEmits(['close', 'copy', 'changed'])
const frame = useFrame()
const { standalone } = useIdentity()
const qs = useQueuesStore()
const where = computed(() => frame.cluster.value.name)

// ---- the read, and its traces ----
const key = computed(() => `${props.pick.pid}\u0000${props.pick.txn}`)
const path = computed(() => `/api/v1/messages/${encodeURIComponent(props.pick.pid)}/${encodeURIComponent(props.pick.txn)}`)
const detail = shallowRef(null)   // { key, data }
const failed = ref(null)          // { gone } | { text }
const traces = shallowRef(null)   // { key, data }
let seq = 0
async function load(withTraces = false) {
  const { pid, txn } = props.pick
  const k = key.value
  const my = ++seq
  const at = currentEpoch()
  try {
    const r = await messagesApi.get(pid, txn, { quiet: true })
    if (my !== seq || at !== currentEpoch()) return
    detail.value = { key: k, data: r.data }
    failed.value = null
  } catch (e) {
    if (my !== seq || at !== currentEpoch()) return
    if (e?.status === 404) { detail.value = null; failed.value = { gone: true } } else failed.value = { text: describeApiError(e) }
  }
  if (!withTraces) return
  try {
    const t = await tracesApi.getForMessage(pid, txn, { limit: 100 }, { quiet: true })
    if (k === key.value && at === currentEpoch()) traces.value = { key: k, data: t.data }
  } catch { if (k === key.value) traces.value = null }
}
const deleting = ref(false)
watch(key, () => { detail.value = null; failed.value = null; traces.value = null; deleting.value = false; load(true) }, { immediate: true })
useAutoRefresh(() => load(false))

const read = computed(() => detail.value?.key === key.value)
const m = computed(() => (read.value ? detail.value.data : null) || props.row || null)
const gone = computed(() => !!failed.value?.gone)

// ---- what it says ----
const time = (ms) => clock(ms, true)
const groups = computed(() => (read.value ? groupStates(m.value, nowMs.value) : null))
const state = computed(() => messageState(m.value, groups.value, time))
const isDead = computed(() => m.value?.status === 'dead_letter')
// Every group by name when there are several; each with its own word only
// when they differ, since the sentence above says it when they agree.
const shownGroups = computed(() => (groups.value && groups.value.length > 1 ? groups.value : null))
const ownWords = computed(() => groupsDiffer(groups.value))
const groupWord = (g) => (g.state === 'done' ? 'done' : g.state === 'leased' ? `leased until ${time(g.until)}` : 'not yet')
// Its own read has no offset; the list's row does.
const offset = computed(() => m.value?.offset ?? props.row?.offset ?? null)

const DAY = new Intl.DateTimeFormat(undefined, { day: 'numeric', month: 'short', year: 'numeric' })
const pushedAt = computed(() => {
  const t = Date.parse(m.value?.createdAt)
  if (!Number.isFinite(t)) return null
  const ms = String(new Date(t).getMilliseconds()).padStart(3, '0')
  return { text: `${DAY.format(new Date(t))}, ${clock(t, true)}.${ms}`, ago: `${span(Math.max(0, nowMs.value - t) / 1000)} ago`, iso: m.value.createdAt }
})
const ns = computed(() => (typeof m.value?.namespace === 'string' ? m.value.namespace : ''))
const traced = computed(() => (traces.value?.key === key.value ? traceSummary(traces.value.data) : null))
const headers = computed(() => headerRows(m.value))
// Its queue's readers whose where takes it, judged here from its data and headers.
const also = computed(() => (m.value ? alsoIn(m.value, { queues: qs.queues.value || [] }) : null))

// ---- its payload ----
const payload = computed(() => payloadOf(m.value))
const view = ref('decoded')       // stays from one message to the next
const VIEWS = [{ value: 'decoded', label: 'Decoded' }, { value: 'stored', label: 'As stored' }]
const decoded = computed(() => payload.value.kind === 'kafka' && view.value === 'decoded')
const rec = computed(() => payload.value.record)
const shows = computed(() => payload.value.kind === 'json' || payload.value.kind === 'kafka')
const count = (n) => plural(n, 'byte')
const size = computed(() => {
  if (decoded.value) {
    const v = rec.value.value
    if (v.kind === 'json') return `JSON, ${count(v.size)}`
    if (v.kind === 'text') return `text, ${count(v.size)}`
    if (v.kind === 'binary') return v.size > HEX_LIMIT ? `binary, ${count(v.size)}, the first ${whole(HEX_LIMIT)} shown` : `binary, ${count(v.size)}`
    return 'null'
  }
  if (!shows.value) return ''
  const text = JSON.stringify(payload.value.value) ?? ''
  return text.length > 2_000_000 ? `about ${bytes(text.length)}` : bytes(new TextEncoder().encode(text).length)
})
const lineOf = (f) => (f.kind === 'text' && f.text === '' ? 'empty' : fieldLine(f))
const recTime = computed(() => {
  const iso = recordTime(rec.value?.timestamp)
  return iso ? { text: `${DAY.format(new Date(rec.value.timestamp))}, ${clock(rec.value.timestamp, true)}`, iso } : null
})
function copyPayload() {
  const p = payload.value
  if (decoded.value) copyText(JSON.stringify(kafkaRecordPlain(p.record), null, 2), 'Copied the decoded record')
  else copyText(payloadToText(p.value), 'Copied the payload')
}

// ---- what you can do ----
const menu = ref(false)
const canPush = computed(() => frame.can('produce'))
const canDelete = computed(() => frame.can('queueAdmin'))
const copy = computed(() => {
  const c = copyOf(m.value)
  return c ? { ...c, headers: headers.value } : null
})
function copyCurl() {
  menu.value = false
  if (copy.value) copyText(curlOf({ origin: location.origin, ...copy.value, key: !standalone.value }), 'Copied as curl')
}

const req = computed(() => (m.value ? deleteMessageRequest(m.value.partitionId || props.pick.pid, m.value.transactionId || props.pick.txn) : null))
const busy = ref(false)
const bad = ref('')
watch(deleting, () => { bad.value = '' })
async function remove() {
  if (!req.value) return
  busy.value = true
  bad.value = ''
  try {
    const r = await client.delete(req.value.path, { quiet: true })
    const a = deleteAnswer(r.data)
    if (!a.ok) { bad.value = a.why; return }
    toast('Dead letter deleted', `${a.n === 1 ? 'Its dead-letter row is' : `Its ${whole(a.n)} dead-letter rows are`} gone. The message itself stays in the log until its retention ends.`)
    deleting.value = false
    emit('changed')
    load(false)
  } catch (e) {
    bad.value = e?.status === 404 ? 'No dead-letter row holds this message now: it was replayed or deleted already.' : describeApiError(e)
  } finally { busy.value = false }
}
</script>

<template>
  <QDetail icon="message" :title="pick.txn" tall :expand="!!m && !gone && shows" @close="emit('close')">
    <div class="d-cols">
      <div v-if="gone" class="d-b"><p class="d-say"><span>This message is no longer stored. Retention removed it, or the address is wrong.</span></p></div>
      <div v-else-if="!m && failed" class="d-b">
        <p class="d-say" role="alert"><QRing /><span>It could not be read: {{ failed.text }}</span></p>
        <p class="d-try"><button class="btn second" type="button" @click="load(true)">Try again</button></p>
      </div>
      <QSkelDetail v-else-if="!m" value :facts="['58%', '34%', '70%', '20%']" />

      <template v-else>
        <div class="d-l">
          <div class="d-b">
            <p class="d-say"><span><template v-for="(p, i) in state.parts" :key="i"><span v-if="p.mono" class="mono">{{ p.t }}</span><template v-else>{{ p.t }}</template></template></span></p>
            <p v-if="state.error" class="d-err">{{ state.error }}</p>
            <p v-if="failed" class="d-why" role="status">The last read failed ({{ failed.text }}). This is what it said before.</p>
            <dl class="dl">
              <template v-if="!here">
                <dt>Queue</dt>
                <dd><RouterLink class="in mono" :to="`/queues/${encodeURIComponent(m.queue || '')}`">{{ m.queue }}</RouterLink><span v-if="ns" class="ink3"> in {{ ns }}</span></dd>
              </template>
              <dt>Partition</dt>
              <dd :title="`partitionId ${m.partitionId || pick.pid}`"><span class="mono">{{ m.partition }}</span><template v-if="offset != null">, offset {{ whole(offset) }}</template></dd>
              <template v-if="pushedAt"><dt>Pushed at</dt><dd :title="pushedAt.iso">{{ pushedAt.text }} <span class="ink3">{{ pushedAt.ago }}</span></dd></template>
              <template v-if="m.producerSub"><dt>Pushed by</dt><dd class="mono">{{ m.producerSub }}</dd></template>
              <template v-if="shownGroups">
                <dt>Groups</dt>
                <dd><span v-for="g in shownGroups" :key="g.name" class="d-row"><span class="mono">{{ g.label }}</span><span v-if="ownWords" :class="g.state === 'done' ? 'ink3' : 'ink2'"> {{ groupWord(g) }}</span></span></dd>
              </template>
              <template v-if="m.traceId"><dt>traceId</dt><dd class="mono">{{ m.traceId }}</dd></template>
              <template v-if="traced?.total">
                <dt>Traces</dt>
                <dd>
                  {{ plural(traced.total, 'event') }}<template v-if="traced.names.length">: <template v-for="(t, i) in traced.names.slice(0, 4)" :key="t.name"><RouterLink class="in mono" :to="{ path: '/entities', query: { name: t.name } }">{{ t.name }}</RouterLink>{{ i < Math.min(4, traced.names.length) - 1 ? ', ' : '' }}</template><template v-if="traced.names.length > 4"> and {{ whole(traced.names.length - 4) }} more</template></template>
                </dd>
              </template>
              <template v-if="headers.length">
                <dt>Headers</dt>
                <dd><span v-for="h in headers" :key="h.name" class="d-row mono"><span class="ink3">{{ h.name }}</span> {{ h.value }}</span></dd>
              </template>
            </dl>
            <p v-if="also" class="d-why md-also" title="Its queue’s readers whose where takes it, judged here from its data and headers"><QWords :parts="also.parts" /></p>
            <p class="d-api"><QApi :call="`GET ${path}`" /></p>
          </div>

          <div v-if="decoded" class="d-blk">
            <p class="lab"><span>Kafka record</span></p>
            <dl class="dl md-rec">
              <dt>Key</dt><dd class="mono" :class="{ ink3: rec.key.kind === 'null' }">{{ rec.key.kind === 'null' ? 'null' : lineOf(rec.key) }}</dd>
              <dt>Time</dt><dd v-if="recTime" :title="`${recTime.iso}, ${rec.timestamp} ms`">{{ recTime.text }}</dd><dd v-else class="ink3">not set: when it was pushed</dd>
              <dt>Headers</dt>
              <dd v-if="!rec.headers.length" class="ink3">none</dd>
              <dd v-else><span v-for="(h, i) in rec.headers" :key="i" class="d-row mono"><span class="ink3">{{ h.name }}</span> {{ lineOf(h.value) }}</span></dd>
            </dl>
          </div>
        </div>

        <div class="d-pay">
          <div class="d-pay-h">
            <p>{{ decoded ? 'Value' : 'Payload' }}<span v-if="size" class="n">{{ size }}</span></p>
            <span class="grow" />
            <QSeg v-if="payload.kind === 'kafka'" v-model="view" class="small" :options="VIEWS" label="How to show the Kafka record" />
            <button v-if="shows" class="link" type="button" @click="copyPayload">Copy</button>
          </div>
          <p v-if="payload.kind === 'gone'" class="none">Retention removed the payload. Only the message’s place is left.</p>
          <p v-else-if="payload.kind === 'sealed'" class="none">It is stored encrypted, and the broker that answered has no key for it.</p>
          <template v-else-if="decoded">
            <QJson v-if="rec.value.kind === 'json'" :value="rec.value.json" label="Value" />
            <pre v-else-if="rec.value.kind === 'binary'" class="code scroll md-hex" tabindex="0" aria-label="Value">{{ hexDump(rec.value.bytes) }}</pre>
            <pre v-else-if="rec.value.kind === 'text' && rec.value.text" class="code scroll" tabindex="0" aria-label="Value">{{ rec.value.text }}</pre>
            <p v-else-if="rec.value.kind === 'text'" class="none">It is empty.</p>
            <p v-else class="none">null: a tombstone. On a compacted topic it deletes its key.</p>
          </template>
          <template v-else>
            <p v-if="payload.encrypted" class="none md-enc">Stored encrypted. The broker decrypted it for this read.</p>
            <QJson :value="payload.value" label="Payload" />
          </template>
        </div>
      </template>
    </div>

    <template v-if="m && !gone" #foot>
      <button v-if="canPush" class="btn second" type="button" :disabled="!copy" :title="copy ? undefined : 'Its payload cannot be read'" @click="emit('copy', copy)">Push a copy…</button>
      <RouterLink v-if="isDead" class="btn second" :to="{ path: '/queues', query: { view: 'dlq', queue: m.queue } }" title="Replay it, with the rest of its cause">To its cause</RouterLink>
      <button v-else class="btn second" type="button" :disabled="!copy" @click="copyCurl">Copy as curl</button>
      <span class="grow" />
      <QMenu v-model:open="menu" side="top-end" :width="264" label="More for this message">
        <template #trigger="{ toggle, attrs }"><button class="iconbtn" type="button" v-bind="attrs" aria-label="More for this message" title="More" @click="toggle"><QIcon name="more" /></button></template>
        <button v-if="isDead" class="mi" type="button" role="menuitem" :disabled="!copy" @click="copyCurl">Copy as curl</button>
        <button class="mi" type="button" role="menuitem" @click="menu = false; copyText(pick.txn, 'Copied the transactionId')">Copy its transactionId</button>
        <span class="sep" aria-hidden="true" />
        <button v-if="isDead && canDelete" class="mi" type="button" role="menuitem" aria-haspopup="dialog" @click="menu = false; deleting = true">Delete its dead letter…</button>
        <p v-else class="say">{{ isDead ? 'Deleting a dead letter needs the admin role.' : 'Only a dead letter can be deleted. A live message stays in the log until its retention ends.' }}</p>
        <p v-if="!canPush" class="say">Pushing a copy needs a role that can push.</p>
      </QMenu>
    </template>
  </QDetail>

  <QDialog
    :open="deleting && !!req" title="Delete this dead letter?" :where="where" :call="req ? callText(req) : ''" :typed="pick.txn" confirm-label="Delete it" danger :busy="busy"
    @confirm="remove" @cancel="deleting = false"
  >
    <p>It is taken out of the dead letters of <span class="mono">{{ m?.queue }}</span>, for every group that put it there. Nothing goes back into the queue, and this cannot be undone.</p>
    <p v-if="bad" class="dlg-bad" role="alert"><QRing /><span>{{ bad }}</span></p>
  </QDialog>
</template>

<style>
.md-also { margin-top: 12px; }
.md-rec { padding: 2px var(--pad) 12px; }
.md-hex { white-space: pre; overflow-wrap: normal; }
.d-pay > .md-enc { padding: 0 var(--pad) 10px; color: var(--ink3); }
.d-try { margin-top: 12px; }
.seg.small { height: 30px; padding: 2px; }
.seg.small button { height: 26px; padding: 0 9px; font-size: var(--t-label); }
@media (max-width: 1179.98px) { .seg.small { height: 36px; } .seg.small button { height: 32px; } }
</style>
