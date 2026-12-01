<script setup>
// Set a retention on queues that keep every message: pick them, pick which
// messages go and after how long. It deletes messages, so it says which, and
// asks for the queue's name (or how many queues) before it runs. One call a
// queue; what each answered is said at the end.
import { computed, ref, watch } from 'vue'
import { queues as queuesApi } from '@/api'
import { describeApiError } from '@/api/errors'
import { buildBody, describeConfigureRefusal, validate } from '@/composables/useQueueConfig'
import { span } from '@/console/words'
import { toast } from '@/console/toasts'
import QDialog from '@/ui/QDialog.vue'
import QFind from '@/ui/QFind.vue'
import QFormRow from '@/ui/QFormRow.vue'
import QRing from '@/ui/QRing.vue'
import QSeg from '@/ui/QSeg.vue'
import { bytes, plural, whole } from '@/ui/numbers'

const props = defineProps({
  open: { type: Boolean, default: false },
  where: { type: String, default: '' },
  queues: { type: Array, default: () => [] },   // rows of the list: { name, stored }
})
const emit = defineEmits(['close', 'saved'])

const WHICH = [{ value: 'completed', label: 'Those every group read' }, { value: 'all', label: 'All of them' }]
const UNITS = { h: 3600, d: 86400 }
const picked = ref(new Set())
const find = ref('')
const which = ref('completed')
const amount = ref('1')
const unit = ref('d')
const busy = ref(false)
const done = ref(0)
const failures = ref([])
// What was there when it opened: a save takes a queue off the list behind it.
const list = ref([])
watch(() => props.open, (o) => {
  if (!o) return
  list.value = [...props.queues]
  picked.value = new Set(list.value.length === 1 ? [list.value[0].name] : [])
  find.value = ''; which.value = 'completed'; amount.value = '1'; unit.value = 'd'; failures.value = []; done.value = 0
}, { immediate: true })

const shown = computed(() => {
  const t = find.value.trim().toLowerCase()
  return t ? list.value.filter((r) => r.name.toLowerCase().includes(t)) : list.value
})
const names = computed(() => list.value.filter((r) => picked.value.has(r.name)).map((r) => r.name))
const allShown = computed(() => shown.value.length > 0 && shown.value.every((r) => picked.value.has(r.name)))
function toggle(name) {
  const next = new Set(picked.value)
  if (!next.delete(name)) next.add(name)
  picked.value = next
}
function toggleAll() {
  const next = new Set(picked.value)
  for (const r of shown.value) { if (allShown.value) next.delete(r.name); else next.add(r.name) }
  picked.value = next
}

const seconds = computed(() => {
  const t = amount.value.trim()
  return /^\d+(\.\d+)?$/.test(t) && Number(t) > 0 ? Math.round(Number(t) * UNITS[unit.value]) : null
})
const options = computed(() => ({ retentionEnabled: true, [which.value === 'all' ? 'retentionSeconds' : 'completedRetentionSeconds']: seconds.value }))
const error = computed(() => {
  if (amount.value.trim() && seconds.value == null) return 'A number above 0, like 2 or 1.5.'
  return seconds.value == null ? '' : Object.values(validate(options.value))[0] || ''
})
const ok = computed(() => names.value.length > 0 && seconds.value != null && !error.value)
const bodyOf = (queue) => buildBody({ queue, options: options.value, mode: 'merge' })
const call = computed(() => {
  if (!ok.value) return ''
  const one = `POST /api/v1/configure ${JSON.stringify(bodyOf(names.value[0]))}`
  return names.value.length > 1 ? `${one}\nand the same for ${plural(names.value.length - 1, 'more queue')}` : one
})
const typed = computed(() => (!ok.value ? '' : names.value.length === 1 ? names.value[0] : String(names.value.length)))
const stored = computed(() => list.value.filter((r) => picked.value.has(r.name)).reduce((s, r) => s + (r.stored || 0), 0))

async function save() {
  if (!ok.value || busy.value) return
  busy.value = true
  failures.value = []
  done.value = 0
  const todo = [...names.value]
  for (const name of todo) {
    try {
      await queuesApi.configure(bodyOf(name), { quiet: true })
      picked.value.delete(name)
    } catch (e) {
      failures.value.push({ name, why: describeConfigureRefusal(e) || describeApiError(e) })
    }
    done.value += 1
  }
  picked.value = new Set(picked.value)
  busy.value = false
  const saved = todo.length - failures.value.length
  if (saved) {
    toast(`${plural(saved, 'queue')} now ${saved === 1 ? 'deletes' : 'delete'} messages after ${span(seconds.value)}`, which.value === 'all' ? 'Read or not.' : 'Once every consumer group has read them.')
    emit('saved')
  }
  if (!failures.value.length) emit('close')
}
</script>

<template>
  <QDialog
    :open="open" title="Set a retention" :where="where" :call="call" danger :typed="typed" :busy="busy" :blocked="!ok"
    :confirm-label="names.length > 1 ? `Set it on ${whole(names.length)} queues` : 'Set it'" @confirm="save" @cancel="emit('close')"
  >
    <div class="form">
      <QFormRow label="On which queues" group wide>
        <QFind v-if="list.length > 8" v-model="find" label="Find one of these queues" placeholder="Find one" />
        <div class="rt-list scroll">
          <label v-if="shown.length > 1" class="check rt-all"><input type="checkbox" :checked="allShown" @change="toggleAll" /><span>{{ find.trim() ? `The ${whole(shown.length)} found` : `All ${whole(list.length)}` }}</span></label>
          <label v-for="r in shown" :key="r.name" class="check"><input type="checkbox" :checked="picked.has(r.name)" @change="toggle(r.name)" /><span class="mono ell">{{ r.name }}</span><span class="num ink3 rt-size">{{ bytes(r.stored) }}</span></label>
          <p v-if="!shown.length" class="frow-n">None of them matches.</p>
        </div>
      </QFormRow>
      <QFormRow
        label="Which messages go" group wide
        :note="which === 'all' ? 'Read or not: a message a group has not read yet goes too.' : 'What some group has not read stays. With no consumer group, nothing goes.'"
      ><QSeg v-model="which" :options="WHICH" label="Which messages go" /></QFormRow>
      <QFormRow v-slot="{ id, noteId, bad }" label="After" wide :error="error" note="Counted from when a message was pushed. Messages go in whole segments, so some stay a little longer.">
        <span class="rt-after">
          <span class="field" :class="{ bad }"><input :id="id" v-model="amount" class="num" type="text" inputmode="decimal" autocomplete="off" :aria-describedby="noteId" /></span>
          <QSeg v-model="unit" :options="[{ value: 'h', label: 'Hours' }, { value: 'd', label: 'Days' }]" label="Unit" />
        </span>
      </QFormRow>
    </div>
    <p v-if="ok" class="t-body rt-say">
      <QRing /><span>Messages older than {{ span(seconds) }}<template v-if="which !== 'all'"> that every group has read</template> are deleted from now on, and they do not come back. {{ names.length === 1 ? 'This queue holds' : 'These queues hold' }} {{ bytes(stored) }} now.</span>
    </p>
    <div v-if="failures.length" class="dlg-bad" role="alert"><QRing /><span>{{ plural(failures.length, 'queue') }} did not change. <template v-for="f in failures.slice(0, 4)" :key="f.name"><br><span class="mono">{{ f.name }}</span>: {{ f.why }}</template><template v-if="failures.length > 4"><br>and {{ failures.length - 4 }} more.</template></span></div>
    <p v-else-if="busy && names.length > 1" class="frow-n" role="status">{{ done }} done.</p>
  </QDialog>
</template>

<style>
.rt-list { position: relative; width: 100%; max-height: 208px; padding: 4px 14px; border-radius: var(--inner); background: var(--ctl2); overflow: hidden auto; }
.rt-list .check { padding: 8px 0; align-items: center; }
.rt-list .check input { margin: 0; }
.rt-list .check + .check { border-top: 1px solid var(--line); }
.rt-list .frow-n { padding: 10px 0; }
.rt-all { color: var(--ink2); }
.rt-size { margin-left: auto; white-space: nowrap; }
.rt-after { display: flex; gap: 10px; }
.rt-after .field { width: 110px; flex: none; }
.rt-say { display: flex; gap: 10px; margin-top: 18px !important; }
.rt-say .ring { margin-top: 6px; }
</style>
