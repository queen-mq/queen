<script setup>
// New queue: its name, namespace and task, whether producers push to it or it
// reads other queues, its lease and retries, and every other option behind
// "More options"; then what it will be and the call, before anything runs.
// Only options that differ from the broker's defaults are sent. A name the
// cluster already has is refused here: the call would change that queue.
//
// A queue that reads others tries its where on their last messages as it is
// typed (routeView.previewOf), reading each source once:
//   GET /api/v1/messages?queue=<source>&limit=200&from=<7 days ago>
import { computed, onBeforeUnmount, ref, shallowRef, watch } from 'vue'
import { messages as messagesApi, queues as queuesApi } from '@/api'
import { describeApiError } from '@/api/errors'
import { describeConfigureRefusal, EDITABLE_OPTIONS, OPTION_DEFAULTS, OPTION_META, formatOptionValue, toFormValue } from '@/composables/useQueueConfig'
import { currentEpoch } from '@/stores/identity'
import { useQueuesStore } from '@/stores/queuesStore'
import { toast } from '@/console/toasts'
import { newQueueDraft } from '@/console/queues/queuesView'
import { READER_KEEPS, previewOf, previewParams } from '@/console/queues/routeView'
import QDialog from '@/ui/QDialog.vue'
import QFormRow from '@/ui/QFormRow.vue'
import QIcon from '@/ui/QIcon.vue'
import QRing from '@/ui/QRing.vue'
import QSeg from '@/ui/QSeg.vue'
import QSuggest from '@/ui/QSuggest.vue'
import { plural } from '@/ui/numbers'

const props = defineProps({
  open: { type: Boolean, default: false },
  where: { type: String, default: '' },
  namespaces: { type: Array, default: () => [] },   // [{ value, count }]
  tasks: { type: Array, default: () => [] },
})
const emit = defineEmits(['close', 'created'])
const qs = useQueuesStore()

// Every option but the two the form shows first, in the broker's order.
const MORE = EDITABLE_OPTIONS.filter((o) => o.key !== 'leaseTime' && o.key !== 'retryLimit')
const short = (help) => (help || '').split(/(?<=\.)\s/)[0]
const blank = () => ({
  name: '', namespace: '', task: '',
  leaseTime: String(OPTION_DEFAULTS.leaseTime), retryLimit: String(OPTION_DEFAULTS.retryLimit),
  ...Object.fromEntries(MORE.map((o) => [o.key, toFormValue(o, OPTION_DEFAULTS[o.key])])),
  // reading other queues (routeView.readingOptions)
  reads: false, from: '', where: '', partitionMode: 'same', partitionField: '', start: 'now',
})
const form = ref(blank())
const more = ref(false)
const touched = ref(false)
const busy = ref(false)
const failed = ref('')
const samples = shallowRef(new Map())   // source -> { messages } | { error }: the preview's reads
watch(() => props.open, (o) => {
  if (!o) return
  form.value = blank(); more.value = false; touched.value = false; busy.value = false; failed.value = ''; samples.value = new Map()
})
watch(form, () => { failed.value = '' }, { deep: true })
watch(() => form.value.name, (n) => { if (n) touched.value = true })

const d = computed(() => newQueueDraft(form.value, qs.queueMeta.value))
const call = computed(() => `POST /api/v1/configure ${JSON.stringify(d.value.body)}`)
// A reading queue keeps what its sources keep: the options that say so are not its own.
const reading = computed(() => form.value.reads === true)
const shownMore = computed(() => (reading.value ? MORE.filter((o) => !READER_KEEPS.includes(o.key)) : MORE))
const changed = computed(() => Object.entries(d.value.extra || {}).map(([k, v]) => `${OPTION_META[k].label.toLowerCase()} ${formatOptionValue(OPTION_META[k], v)}`))
const note = (o) => ({ value: o.value, note: plural(o.count, 'queue') })

const ON_OFF = [{ value: true, label: 'On' }, { value: false, label: 'Off' }]
const FILLS = [{ value: false, label: 'Pushes to it' }, { value: true, label: 'Other queues' }]
const PARTITIONS = [{ value: 'same', label: 'Its sources’' }, { value: 'field', label: 'By a field' }]
const STARTS = [{ value: 'now', label: 'New messages' }, { value: 'all', label: 'The start' }]
const isNew = (list, v) => v && !list.some((o) => o.value === v)

// ---- reading other queues: what each field says ----
const fromError = computed(() => (form.value.from.trim() ? d.value.errors.from || '' : ''))
const byError = computed(() => (form.value.partitionMode === 'field' && form.value.partitionField.trim() ? d.value.errors.partitionBy || '' : ''))
const reads = new Set()   // sources being read
let timer = null
const sourcesKey = computed(() => {
  const r = d.value.reading
  return props.open && r && !r.errors.from ? r.sources.join('\u0000') : ''
})
watch(sourcesKey, (key) => {
  clearTimeout(timer)
  if (key) timer = setTimeout(() => readSamples(key.split('\u0000')), 400)
})
onBeforeUnmount(() => clearTimeout(timer))
function keep(source, v) { const m = new Map(samples.value); m.set(source, v); samples.value = m }
async function readSamples(sources) {
  const epoch = currentEpoch()
  await Promise.all(sources.filter((s) => !samples.value.has(s) && !reads.has(s)).map(async (s) => {
    reads.add(s)
    try {
      const r = await messagesApi.list(previewParams(s), { quiet: true })
      if (epoch === currentEpoch()) keep(s, { messages: Array.isArray(r.data?.messages) ? r.data.messages : [], cut: r.data?.pagination?.hasMore === true })
    } catch (e) {
      if (epoch === currentEpoch()) keep(s, { error: describeApiError(e) })
    } finally { reads.delete(s) }
  }))
}
const whereNote = computed(() => {
  const r = d.value.reading
  if (r && !r.errors.from && !r.errors.where) {
    const p = previewOf({ sources: r.sources, conds: r.conds, samples: samples.value })
    if (p) return p.text
  }
  return form.value.where.trim() ? 'Conditions on data.<path>, headers.<name>, queue or partition, joined by and.' : 'Empty: every message of its sources.'
})

// ---- what it will be ----
const becomes = computed(() => {
  const x = d.value
  const r = x.reading
  const out = []
  if (r) {
    out.push(['Reads', r.sources.join(', ') || '–'])
    if (r.partitionBy !== 'same') out.push(['Partitions by', r.partitionBy])
    out.push(['Starts with', r.start === 'all' ? 'what its sources keep' : 'their new messages'])
  }
  out.push(['Lease', `${x.leaseTime} s`], ['Retries', String(x.retryLimit)])
  if (changed.value.length) out.push(['Also', changed.value.join(', ')])
  return out
})
function doneLine(echo, x) {
  if (!x.reading) return 'It has no partitions yet: the first push makes one.'
  if (echo.catchingUp === true) return 'It is still catching up with what its sources keep.'
  return x.reading.start === 'all' ? 'It holds the matches its sources kept, and takes the new ones.' : 'It takes the matches of its sources from now on.'
}
async function create() {
  const x = d.value
  if (!x.ok || busy.value) return
  busy.value = true
  failed.value = ''
  try {
    const echo = (await queuesApi.configure(x.body, { quiet: true })).data
    // `configured: true` is the broker saying it wrote the queue; a 200 without it did not.
    if (!echo || echo.configured !== true) {
      failed.value = 'The broker answered without confirming the queue, so it may not exist. Look for it before you try again.'
      return
    }
    toast(`${echo.queue || x.name} is made`, doneLine(echo, x))
    emit('created', echo.queue || x.name)
    emit('close')
  } catch (e) {
    failed.value = describeConfigureRefusal(e) || describeApiError(e)
  } finally { busy.value = false }
}
</script>

<template>
  <QDialog :open="open" title="New queue" :where="where" :call="call" confirm-label="Make the queue" :busy="busy" :blocked="!d.ok" wide @confirm="create" @cancel="emit('close')">
    <div class="form">
      <QFormRow v-slot="{ id, noteId, bad }" label="Name" wide :error="!d.exists && touched && d.nameError ? d.nameError : ''" note="What producers and consumers call it, like orders.refunded.">
        <span class="field" :class="{ bad: bad || d.exists }"><input :id="id" v-model="form.name" class="mono" type="text" autocomplete="off" autocapitalize="off" spellcheck="false" placeholder="orders.refunded" :aria-describedby="noteId" :aria-invalid="bad || !!d.exists" /></span>
        <p v-if="d.exists" class="frow-n bad" role="alert"><QRing /><span><span class="mono ink">{{ d.exists }}</span> already exists{{ d.existsIn ? `, in ${d.existsIn}` : '' }}. <RouterLink class="in" :to="{ path: `/queues/${encodeURIComponent(d.exists)}`, query: { tab: 'settings' } }">Change its settings</RouterLink></span></p>
      </QFormRow>
      <QFormRow v-slot="{ id, noteId }" label="Namespace" :note="isNew(namespaces, d.namespace) ? `A new namespace: ${d.namespace}.` : 'A worker can read every queue of a namespace at once.'">
        <QSuggest :id="id" v-model="form.namespace" :note-id="noteId" :options="namespaces.map(note)" placeholder="none" />
      </QFormRow>
      <QFormRow v-slot="{ id, noteId }" label="Task" :note="isNew(tasks, d.task) ? `A new task: ${d.task}.` : 'A second label a worker can ask for.'">
        <QSuggest :id="id" v-model="form.task" :note-id="noteId" :options="tasks.map(note)" placeholder="none" />
      </QFormRow>

      <QFormRow
        label="Its messages come from" group wide
        :note="reading ? 'Its sources keep them; it holds a link to each one its where takes, with the same id. A push to it is refused.' : 'Producers push to it.'"
      ><QSeg v-model="form.reads" :options="FILLS" label="Its messages come from" /></QFormRow>
      <template v-if="reading">
        <QFormRow v-slot="{ id, noteId, bad }" label="Sources" wide :error="fromError" note="The queues it reads, with commas between them.">
          <span class="field" :class="{ bad }"><input :id="id" v-model="form.from" class="mono" type="text" autocomplete="off" autocapitalize="off" spellcheck="false" placeholder="orders, refunds" :aria-describedby="noteId" /></span>
        </QFormRow>
        <QFormRow v-slot="{ id, noteId, bad }" label="Where" wide :error="d.errors.where || ''" :note="whereNote">
          <span class="field" :class="{ bad }"><input :id="id" v-model="form.where" class="mono" type="text" autocomplete="off" autocapitalize="off" spellcheck="false" placeholder="data.country = 'IT'" :aria-describedby="noteId" /></span>
        </QFormRow>
        <QFormRow label="Partitions" group :error="byError" :note="form.partitionMode === 'field' ? 'A message without the field is not taken.' : 'Each message keeps its source’s partition, so its order holds.'">
          <QSeg v-model="form.partitionMode" :options="PARTITIONS" label="Partitions" />
          <span v-if="form.partitionMode === 'field'" class="field" :class="{ bad: byError }"><input v-model="form.partitionField" class="mono" type="text" autocomplete="off" autocapitalize="off" spellcheck="false" placeholder="data.customerId" aria-label="The field it partitions by" /></span>
        </QFormRow>
        <QFormRow label="Starts with" group :note="form.start === 'all' ? 'Every match its sources still keep, then what comes.' : 'What its sources get from now on.'">
          <QSeg v-model="form.start" :options="STARTS" label="Starts with" />
        </QFormRow>
      </template>

      <QFormRow v-slot="{ id, noteId, bad }" label="Lease time" :error="d.errors.leaseTime || ''" note="How long a worker holds a message before another gets it.">
        <span class="field" :class="{ bad }"><input :id="id" v-model="form.leaseTime" class="num" type="text" inputmode="numeric" autocomplete="off" :placeholder="String(OPTION_DEFAULTS.leaseTime)" :aria-describedby="noteId" /><span class="unit">s</span></span>
      </QFormRow>
      <QFormRow v-slot="{ id, noteId, bad }" label="Retries" :error="d.errors.retryLimit || ''" note="Failed tries before a message is a dead letter.">
        <span class="field" :class="{ bad }"><input :id="id" v-model="form.retryLimit" class="num" type="text" inputmode="numeric" autocomplete="off" :placeholder="String(OPTION_DEFAULTS.retryLimit)" :aria-describedby="noteId" /></span>
      </QFormRow>
    </div>

    <button class="link nq-more" type="button" :aria-expanded="more" @click="more = !more">
      <QIcon :name="more ? 'up' : 'down'" sm />{{ more ? 'Fewer options' : `${shownMore.length} more options` }}<span v-if="!more && changed.length" class="ink3">&nbsp;({{ changed.length }} changed)</span>
    </button>
    <div v-if="more" class="nq-opts">
      <p v-if="reading" class="frow-n">Retention, dedup and encryption are not here: a reading queue keeps what its sources keep.</p>
      <div v-for="o in shownMore" :key="o.key" class="opt-row">
        <div class="opt-name"><span :id="`nq-${o.key}`" class="strong">{{ o.label }}</span> <span class="mono opt-key">{{ o.key }}</span><p>{{ short(o.help) }}</p></div>
        <QSeg v-if="o.type === 'bool'" v-model="form[o.key]" :options="ON_OFF" :label="o.label" />
        <span v-else class="field" :class="{ bad: d.errors[o.key] }"><input v-model="form[o.key]" :aria-labelledby="`nq-${o.key}`" :inputmode="o.type === 'int' ? 'numeric' : 'text'" class="num" type="text" autocomplete="off" :placeholder="String(o.default ?? '')" /><span v-if="o.unit" class="unit">{{ o.unit }}</span></span>
        <p v-if="d.errors[o.key]" class="frow-n bad"><QRing /><span>{{ d.errors[o.key] }}</span></p>
      </div>
    </div>

    <dl v-if="d.name && !d.nameError && !d.exists" class="dl nq-is">
      <template v-for="[k, v] in becomes" :key="k"><dt>{{ k }}</dt><dd>{{ v }}</dd></template>
      <dt>The rest</dt><dd class="ink2">the broker’s defaults</dd>
    </dl>
    <p v-if="failed" class="dlg-bad" role="alert"><QRing /><span>{{ failed }}</span></p>
  </QDialog>
</template>

<style>
.nq-more { margin-top: 18px; }
.nq-opts { margin-top: 10px; }
.nq-is { grid-template-columns: 100px minmax(0, 1fr); margin-top: 18px; padding-top: 16px; border-top: 1px solid var(--line); }
</style>
