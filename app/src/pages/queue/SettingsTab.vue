<script setup>
// The queue's options. Save shows what changes and the call before anything
// runs, and sends only what you changed. A reading queue keeps what its
// sources keep: those options show its sources' values, and are neither
// changed nor sent here (the broker refuses them). Beside them, what they
// mean together: what a worker sees, and when messages are deleted.
import { computed, ref, shallowRef, watch } from 'vue'
import { useRoute } from 'vue-router'
import { queues as queuesApi } from '@/api'
import { describeApiError } from '@/api/errors'
import {
  OPTION_META, buildBody, configDiff, describeConfigureRefusal, formatOptionValue, readFormValues,
  summariseEffective, toFormValues, validate,
} from '@/composables/useQueueConfig'
import { OPTION_SECTIONS } from '@/console/queues/optionSections'
import { READER_KEEPS, routeOf } from '@/console/queues/routeView'
import { toast } from '@/console/toasts'
import { span } from '@/console/words'
import { useFrame } from '@/frame/useFrame'
import { currentEpoch } from '@/stores/identity'
import { useQueuesStore } from '@/stores/queuesStore'
import QApi from '@/ui/QApi.vue'
import QBoard from '@/ui/QBoard.vue'
import QDialog from '@/ui/QDialog.vue'
import QFind from '@/ui/QFind.vue'
import QIcon from '@/ui/QIcon.vue'
import QRing from '@/ui/QRing.vue'
import QSeg from '@/ui/QSeg.vue'
import QSkel from '@/ui/QSkel.vue'
import QState from '@/ui/QState.vue'
import QSuggest from '@/ui/QSuggest.vue'
import QTabs from '@/ui/QTabs.vue'
import { useUnsaved } from '@/ui/leave'
import { plural } from '@/ui/numbers'

const props = defineProps({
  q: { type: Object, required: true },
  name: { type: String, required: true },
  tabs: { type: Array, required: true },
})
const route = useRoute()
const frame = useFrame()
const qs = useQueuesStore()
const where = computed(() => frame.cluster.value.name)
const canEdit = computed(() => frame.can('queueAdmin'))

// ---- as the broker has them, and as they are here ----
const ALL = OPTION_SECTIONS.flatMap((s) => s.options)
const current = shallowRef(null)
const form = ref({})
const failed = ref('')
const reading = ref(false)   // it reads other queues: what it keeps is theirs
async function load() {
  const at = currentEpoch()
  try {
    const r = await queuesApi.get(props.name, { quiet: true })
    if (at !== currentEpoch()) return
    current.value = { ...(r.data?.options || {}), namespace: r.data?.namespace ?? '', task: r.data?.task ?? '' }
    reading.value = routeOf(r.data)?.reading === true
    form.value = toFormValues(current.value)
    failed.value = ''
  } catch (e) { if (at === currentEpoch()) failed.value = describeApiError(e) }
}
load()
const locked = (key) => reading.value && READER_KEEPS.includes(key)
const edited = computed(() => readFormValues(Object.fromEntries(ALL.filter((o) => !locked(o.key)).map((o) => [o.key, form.value[o.key]]))))
const diff = computed(() => (current.value ? configDiff(current.value, edited.value) : {}))
const changed = computed(() => Object.keys(diff.value))
const errors = computed(() => validate(diff.value))
const ok = computed(() => changed.value.length > 0 && !Object.keys(errors.value).length)
const was = (key) => formatOptionValue(OPTION_META[key], current.value[key] ?? OPTION_META[key].default)
const becomes = (key) => (diff.value[key] === null ? `${formatOptionValue(OPTION_META[key], OPTION_META[key].default)}, the default` : formatOptionValue(OPTION_META[key], diff.value[key]))
function discard() { form.value = toFormValues(current.value) }
useUnsaved(computed(() => changed.value.length > 0 && !saving.value), (to, from) => to.query.tab !== from.query.tab)

const first = (help) => (help || '').split(/(?<=\.)\s/)[0]
const find = ref('')
const sections = computed(() => {
  const t = find.value.trim().toLowerCase()
  if (!t) return OPTION_SECTIONS
  return OPTION_SECTIONS.map((s) => ({ ...s, options: s.options.filter((o) => `${o.label} ${o.key} ${o.help}`.toLowerCase().includes(t)) })).filter((s) => s.options.length)
})
const labels = (key) => {
  const n = new Map()
  for (const x of qs.queues.value || []) if (x[key]) n.set(x[key], (n.get(x[key]) || 0) + 1)
  return [...n].sort(([a], [b]) => a.localeCompare(b)).map(([value, c]) => ({ value, note: plural(c, 'queue') }))
}
const ON_OFF = [{ value: true, label: 'On' }, { value: false, label: 'Off' }]

// ---- save ----
const asking = ref(false)
const saving = ref(false)
const bad = ref('')
watch(asking, (v) => { if (v) bad.value = '' })
const body = computed(() => buildBody({ queue: props.name, options: diff.value, mode: 'merge' }))
// What deletes messages, or loses the ones that fail, says so before it does.
const deletes = computed(() => {
  const now = { ...current.value, ...Object.fromEntries(Object.entries(diff.value).map(([k, v]) => [k, v === null ? OPTION_META[k].default : v])) }
  const touched = (...keys) => keys.some((k) => k in diff.value)
  const out = []
  if (touched('retentionEnabled', 'retentionSeconds') && now.retentionEnabled && Number(now.retentionSeconds) > 0) out.push(`Messages older than ${span(now.retentionSeconds)} are deleted, also those nobody has read.`)
  if (touched('maxWaitTimeSeconds') && Number(now.maxWaitTimeSeconds) > 0) out.push(`Messages older than ${span(now.maxWaitTimeSeconds)} are deleted, also while a worker holds them.`)
  if (touched('retentionEnabled', 'completedRetentionSeconds') && now.retentionEnabled && Number(now.completedRetentionSeconds) > 0) out.push(`Messages every group has read are deleted once they are older than ${span(now.completedRetentionSeconds)}.`)
  if (touched('deadLetterQueue', 'dlqAfterMaxRetries') && !now.deadLetterQueue && !now.dlqAfterMaxRetries) out.push('A message that runs out of retries is lost: it does not become a dead letter.')
  return out
})
async function save() {
  if (!ok.value || saving.value) return
  saving.value = true
  bad.value = ''
  const keys = changed.value
  try {
    const r = await queuesApi.configure(body.value, { quiet: true })
    toast('Saved', summariseEffective(r.data, keys) || `${plural(keys.length, 'option')} of ${props.name}`)
    asking.value = false
    qs.invalidate?.()
    await load()
    props.q.refresh(true)
  } catch (e) {
    bad.value = describeConfigureRefusal(e) || describeApiError(e)
  } finally { saving.value = false }
}

// ---- what they mean together, as they are saved ----
const rules = computed(() => {
  const o = current.value
  if (!o) return null
  const n = (k) => Number(o[k]) || 0
  const out = []
  out.push(`A worker that takes messages holds them for ${span(n('leaseTime'))}. After that another worker gets them.`)
  const dead = o.deadLetterQueue || o.dlqAfterMaxRetries
  out.push(`A message that fails ${n('retryLimit') ? `more than ${plural(n('retryLimit'), 'time')}` : 'once'} ${dead ? 'becomes a dead letter' : 'is lost'}.${n('retryLimit') && n('retryDelay') ? ` Each time it waits ${n('retryDelay') < 1000 ? `${n('retryDelay')} ms` : span(n('retryDelay') / 1000)} first.` : ''}`)
  if (n('delayedProcessing')) out.push(`A message can be read only ${span(n('delayedProcessing'))} after it was pushed.`)
  const keep = []
  if (o.retentionEnabled && n('retentionSeconds')) keep.push(`${span(n('retentionSeconds'))} after they were pushed, read or not`)
  if (o.retentionEnabled && n('completedRetentionSeconds')) keep.push(`${span(n('completedRetentionSeconds'))} after they were pushed, once every group has read them`)
  if (n('maxWaitTimeSeconds')) keep.push(`${span(n('maxWaitTimeSeconds'))} after they were pushed, even while a worker holds them`)
  out.push(keep.length ? `Messages are deleted ${keep.join('; or ')}.` : 'No rule deletes its messages, so it only grows.')
  out.push(n('dedupWindowSeconds') ? `The same transactionId again in a partition within ${span(n('dedupWindowSeconds'))} is not stored twice.` : 'Nothing stops the same transactionId from being stored twice.')
  if (o.encryptionEnabled) out.push('Payloads are stored encrypted, if the broker has a key.')
  return out
})
const lines = computed(() => props.q.linesFor(props.name))
const linesSay = computed(() => {
  const { lagWarnSeconds: warn, lagBadSeconds: worse, noReaderOk } = lines.value || {}
  return `${warn || worse ? `It needs you when a group is more than ${span(warn || worse)} behind${warn && worse ? `, and more so past ${span(worse)}` : ''}. ` : ''}${noReaderOk ? 'It may have no reader.' : 'It also needs you when messages wait and nothing reads them, or when too many acks fail.'}`
})
</script>

<template>
  <QBoard shape="list">
    <section class="card b-main qo-card" :aria-label="`Options of ${name}`">
      <QTabs :tabs="tabs" current="settings" label="Parts of this queue" />
      <QState v-if="failed && !current" title="Its options could not be read" failed :retry="load">{{ failed }}</QState>
      <template v-else>
        <div class="fbar"><QFind v-model="find" label="Find an option" slash /></div>
        <div v-if="!current" class="list-s" aria-busy="true">
          <template v-for="(s, i) in OPTION_SECTIONS" :key="s.title">
            <h2 class="qo-h" :class="{ first: !i }">{{ s.title }}</h2>
            <div v-for="o in s.options" :key="o.key" class="opt-row qo-row">
              <div class="opt-name"><span class="strong">{{ o.label }}</span><span class="mono opt-key">{{ o.key }}</span><p>{{ first(o.help) }}</p></div>
              <span v-if="!canEdit" class="qo-v"><QSkel :w="56" /></span>
              <span v-else-if="o.type === 'bool'" class="seg" aria-hidden="true"><button v-for="x in ON_OFF" :key="x.label" type="button" tabindex="-1" disabled>{{ x.label }}</button></span>
              <span v-else class="field qo-wait" :class="{ wide: o.type === 'text' }"><QSkel w="46%" /></span>
            </div>
          </template>
        </div>
        <div v-else class="list-s scroll" tabindex="-1">
          <template v-for="(s, i) in sections" :key="s.title">
            <h2 class="qo-h" :class="{ first: !i }">{{ s.title }}</h2>
            <div v-for="o in s.options" :key="o.key" class="opt-row qo-row" :class="{ changed: o.key in diff }">
              <div class="opt-name">
                <component :is="o.type === 'bool' ? 'span' : 'label'" :id="`qo-l-${o.key}`" class="strong" :for="o.type === 'bool' ? undefined : `qo-${o.key}`">{{ o.label }}</component>
                <span class="mono opt-key">{{ o.key }}</span>
                <p :title="o.help">{{ locked(o.key) ? 'A reading queue keeps what its sources keep. Set it on them.' : first(o.help) }}</p>
                <p v-if="o.key in diff" class="ink2">It was {{ was(o.key) }}.</p>
              </div>
              <span v-if="!canEdit || locked(o.key)" class="qo-v">{{ was(o.key) }}</span>
              <QSeg v-else-if="o.type === 'bool'" v-model="form[o.key]" :options="ON_OFF" :label="o.label" />
              <QSuggest v-else-if="o.key === 'namespace' || o.key === 'task'" :id="`qo-${o.key}`" v-model="form[o.key]" class="qo-label" :options="labels(o.key)" placeholder="none" />
              <span v-else class="field" :class="{ bad: errors[o.key], wide: o.type === 'text' }">
                <input :id="`qo-${o.key}`" v-model="form[o.key]" :class="o.type === 'text' ? 'mono' : 'num'" type="text" :inputmode="o.type === 'int' ? 'numeric' : 'text'" autocomplete="off" autocapitalize="off" spellcheck="false" :placeholder="String(o.default ?? '') || 'none'" :aria-invalid="!!errors[o.key] || undefined" />
                <span v-if="o.unit" class="unit">{{ o.unit }}</span>
              </span>
              <p v-if="errors[o.key]" class="frow-n bad" role="alert"><QRing /><span>{{ errors[o.key] }}</span></p>
            </div>
          </template>
          <p v-if="!sections.length" class="none">No option matches “{{ find.trim() }}”.</p>
        </div>

        <div v-if="current" class="card-f qo-f">
          <template v-if="canEdit">
            <span role="status">{{ changed.length ? plural(changed.length, 'change') : 'Nothing changed' }}</span>
            <span class="grow" />
            <QApi v-if="!changed.length" class="qo-api" :call="`GET /api/v1/resources/queues/${encodeURIComponent(name)}`" />
            <template v-else>
              <button class="btn quiet" type="button" @click="discard">Discard</button>
              <button class="btn primary" type="button" :disabled="!ok" aria-haspopup="dialog" @click="asking = true">Save…</button>
            </template>
          </template>
          <span v-else>Changing them needs the admin role.</span>
        </div>
      </template>
    </section>

    <div class="b-side pair two">
      <section class="card" aria-labelledby="qo-rules">
        <div class="card-h"><QIcon name="settings" /><h2 id="qo-rules" class="t-title">What they mean</h2></div>
        <ul v-if="rules" class="rules scroll"><li v-for="r in rules" :key="r">{{ r }}</li></ul>
        <p v-else-if="failed" class="none">Its options could not be read.</p>
        <ul v-else class="rules" aria-busy="true"><li v-for="i in 4" :key="i"><QSkel w="92%" /><br><QSkel :w="['54%', '70%', '40%', '62%'][i - 1]" /></li></ul>
        <div v-if="rules && changed.length" class="card-f"><span>As it is now, before you save</span></div>
      </section>
      <section class="card" aria-labelledby="qo-lines">
        <div class="card-h"><QIcon name="needs" /><h2 id="qo-lines" class="t-title">When it needs you</h2></div>
        <p class="note">{{ linesSay }}</p>
        <div class="card-f"><RouterLink class="btn second" :to="{ path: '/settings', query: { queue: name } }">Its alert lines</RouterLink></div>
      </section>
    </div>
  </QBoard>

  <QDialog :open="asking" :title="`Save ${plural(changed.length, 'change')}?`" :where="where" :call="`POST /api/v1/configure ${JSON.stringify(body)}`" confirm-label="Save" :busy="saving" @confirm="save" @cancel="asking = false">
    <p>In <span class="mono">{{ name }}</span>. Its other options stay as they are, and messages a worker already holds keep their lease.</p>
    <div class="diff"><div v-for="k in changed" :key="k"><span class="k">{{ OPTION_META[k].label }}</span><span class="was">{{ was(k) }}</span><QIcon name="to" sm /><span class="is">{{ becomes(k) }}</span></div></div>
    <p v-for="d in deletes" :key="d" class="dlg-bad"><QRing /><span>{{ d }}</span></p>
    <p v-if="bad" class="dlg-bad" role="alert"><QRing /><span>{{ bad }}</span></p>
  </QDialog>
</template>

<style>
.qo-card { container: options / inline-size; }
.qo-h { margin: 22px var(--pad) 8px; font: 500 var(--t-title)/1.25 var(--display); }
.qo-h, .qo-row .strong { color: var(--ink2); }
.qo-h.first { margin-top: 8px; }
.opt-row.qo-row { margin: 0 var(--pad); }
.qo-row.changed .field:not(:focus-within, .bad) { box-shadow: inset 0 0 0 1.5px var(--ink3); }
.qo-row .field.wide, .qo-row .qo-label { width: 220px; }
.qo-wait { cursor: default; }
.qo-row .qo-label .field { width: 100%; }
.qo-v { font-size: var(--t-sec); color: var(--ink2); text-align: right; overflow-wrap: anywhere; font-variant-numeric: tabular-nums; }
@container options (max-width: 560px) {
  .opt-row.qo-row { grid-template-columns: minmax(0, 1fr); }
  .qo-row > .seg { justify-self: start; }
  .qo-row .field, .qo-row .field.wide, .qo-row .qo-label { width: 100%; }
  .qo-v { text-align: left; }
  .qo-api { display: none; }
}
</style>
