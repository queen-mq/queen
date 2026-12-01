<script setup>
// Push one message: its queue (unless the page is one), partition,
// transactionId, payload and headers, then the call. A copy starts from
// another message: its queue, partition, payload and headers, but a new
// transactionId, or it would be a duplicate of itself. The answer is the
// broker's own word for this message (queued, duplicate or refused), not only
// that the call went through.
import { computed, ref, watch } from 'vue'
import { messages as messagesApi } from '@/api'
import { describeApiError } from '@/api/errors'
import { describePushRefusal, parsePayload, payloadToText, pushVerdict } from '@/composables/usePushVerdict'
import { routeOf } from '@/console/queues/routeView'
import { toast } from '@/console/toasts'
import { useQueuesStore } from '@/stores/queuesStore'
import QDialog from '@/ui/QDialog.vue'
import QFormRow from '@/ui/QFormRow.vue'
import QIcon from '@/ui/QIcon.vue'
import QRing from '@/ui/QRing.vue'
import QSuggest from '@/ui/QSuggest.vue'
import { plural } from '@/ui/numbers'

const props = defineProps({
  open: { type: Boolean, default: false },
  where: { type: String, default: '' },
  queue: { type: String, default: '' },      // '' asks for it
  copy: { type: Object, default: null },     // { queue, partition, payload, headers: [{ name, value }] }
})
const emit = defineEmits(['close', 'pushed'])
const qs = useQueuesStore()

const BLANK = '{\n  \n}'
const name = ref('')
const partition = ref('')
const txn = ref('')
const text = ref(BLANK)
const heads = ref('')
const more = ref(false)
const busy = ref(false)
const failed = ref('')
const touched = ref(false)
watch(() => props.open, (o) => {
  if (!o) return
  const c = props.copy
  name.value = c?.queue || props.queue
  partition.value = c?.partition && c.partition !== 'Default' ? c.partition : ''
  txn.value = ''
  text.value = c ? payloadToText(c.payload) : BLANK
  heads.value = (c?.headers || []).map((h) => `${h.name}: ${h.value}`).join('\n')
  more.value = !!heads.value
  failed.value = ''
  touched.value = !!name.value
}, { immediate: true })
watch([name, partition, txn, text, heads], () => { failed.value = '' })

const fixed = computed(() => !!(props.copy?.queue || props.queue))
const known = computed(() => (qs.queues.value || []).find((q) => q.name === name.value.trim()) || null)
const options = computed(() => (qs.queues.value || []).filter((q) => q?.name && !routeOf(q)?.reading)
  .map((q) => ({ value: q.name, note: q.namespace || '' })).sort((a, b) => a.value.localeCompare(b.value)))
const nameError = computed(() => {
  const n = name.value.trim()
  if (!n) return touched.value ? 'Which queue?' : ''
  return routeOf(known.value)?.reading ? 'It reads other queues, so a push to it is refused. Push to one of those.' : ''
})
const nameNote = computed(() => {
  const n = name.value.trim()
  if (!n) return 'Queues of this cluster show as you type.'
  if (known.value) return plural(known.value.partitions || 0, 'partition')
  return qs.lastFetched.value ? 'No queue has this name. The push makes it, with the default options.' : ''
})

const parsed = computed(() => parsePayload(text.value))
// One header a line: "type: order.paid".
const headers = computed(() => {
  const out = {}
  for (const line of heads.value.split('\n')) {
    if (!line.trim()) continue
    const at = line.indexOf(':')
    const key = at < 0 ? '' : line.slice(0, at).trim()
    if (!key) return { error: `“${line.trim()}” is not a header. Write one a line, like type: order.paid.` }
    if (!/^[a-z0-9._-]{1,64}$/.test(key)) return { error: `“${key}” cannot be a header’s name: up to 64 of a-z, 0-9, ".", "_" and "-".` }
    if (key in out) return { error: `“${key}” is there twice.` }
    out[key] = line.slice(at + 1).trim()
  }
  return { value: Object.keys(out).length ? out : null }
})
const item = computed(() => ({
  queue: name.value.trim(),
  partition: partition.value.trim() || 'Default',
  payload: parsed.value.ok ? parsed.value.value : null,
  ...(txn.value.trim() ? { transactionId: txn.value.trim() } : {}),
  ...(headers.value.value ? { headers: headers.value.value } : {}),
}))
const ok = computed(() => !!name.value.trim() && !nameError.value && parsed.value.ok && !headers.value.error)
const call = computed(() => {
  if (!ok.value) return ''
  const s = JSON.stringify({ items: [item.value] })
  return `POST /api/v1/push ${s.length > 900 ? `${s.slice(0, 900)}…` : s}`
})
// How far a long payload is from being read at a glance: its size, not its first line.
const title = computed(() => (props.copy ? 'Push a copy' : 'Push a message'))

async function push() {
  touched.value = true
  if (!ok.value || busy.value) return
  busy.value = true
  failed.value = ''
  const sent = item.value
  try {
    const r = await messagesApi.push({ items: [sent] }, { quiet: true })
    const v = pushVerdict(Array.isArray(r.data) ? r.data : r.data?.results || r.data?.items || [])
    if (v.kind === 'error') { failed.value = `${v.title}. ${v.detail}`; return }
    if (v.kind === 'warning') { failed.value = v.detail; return }
    toast(`Queued in ${sent.queue}`, `In partition ${sent.partition}.`)
    qs.fetchQueues({ force: true }).catch(() => {})
    emit('pushed', { queue: sent.queue, partition: sent.partition })
    emit('close')
  } catch (e) {
    failed.value = describePushRefusal(e) || describeApiError(e)
  } finally { busy.value = false }
}
</script>

<template>
  <QDialog :open="open" :title="title" :where="where" :call="call" confirm-label="Push it" :busy="busy" :blocked="!ok" wide @confirm="push" @cancel="emit('close')">
    <div class="form">
      <QFormRow v-if="fixed" label="Queue" group wide><span class="mono ink pm-q">{{ name }}</span></QFormRow>
      <QFormRow v-else v-slot="{ id, noteId, bad }" label="Queue" wide :error="nameError" :note="nameNote">
        <QSuggest :id="id" v-model="name" :note-id="noteId" :bad="bad" :options="options" placeholder="orders" />
      </QFormRow>
      <QFormRow v-slot="{ id, noteId }" label="Partition" note="What has to stay in order together, like one customer.">
        <span class="field"><input :id="id" v-model="partition" class="mono" type="text" autocomplete="off" autocapitalize="off" spellcheck="false" placeholder="Default" :aria-describedby="noteId" /></span>
      </QFormRow>
      <QFormRow v-slot="{ id, noteId }" label="transactionId" :note="copy ? 'A new one: the same one again would be a duplicate.' : 'The same one again, in this partition, is stored once.'">
        <span class="field"><input :id="id" v-model="txn" class="mono" type="text" autocomplete="off" autocapitalize="off" spellcheck="false" placeholder="the broker makes one" :aria-describedby="noteId" /></span>
      </QFormRow>
      <QFormRow v-slot="{ id, noteId, bad }" label="Payload" wide :error="parsed.ok ? '' : parsed.message" note="Any JSON value.">
        <textarea :id="id" v-model="text" class="area pm-pay" :class="{ bad }" autocapitalize="off" spellcheck="false" :aria-describedby="noteId" :aria-invalid="bad || undefined" />
      </QFormRow>
      <QFormRow v-if="more" v-slot="{ id, noteId, bad }" label="Headers" wide :error="headers.error || ''" note="One a line, like type: order.paid. A where can read them.">
        <textarea :id="id" v-model="heads" class="area pm-heads" :class="{ bad }" autocapitalize="off" spellcheck="false" placeholder="type: order.paid" :aria-describedby="noteId" :aria-invalid="bad || undefined" />
      </QFormRow>
    </div>
    <button v-if="!more" class="link pm-more" type="button" @click="more = true"><QIcon name="plus" sm />Headers</button>
    <p v-if="failed" class="dlg-bad" role="alert"><QRing /><span>{{ failed }}</span></p>
  </QDialog>
</template>

<style>
.pm-q { overflow-wrap: anywhere; }
.pm-pay { min-height: 190px; }
.pm-heads { min-height: 72px; }
.pm-more { margin-top: 14px; }
</style>
