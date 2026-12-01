<script setup>
// Put a key: its namespace, its name, a JSON value, when it expires, and
// whether a key that is already there is left alone.
import { computed, ref, watch } from 'vue'
import { EXPIRIES, KEY_MAX_BYTES, putPlan, writeAnswer } from '@/console/state/stateViews'
import { toast } from '@/console/toasts'
import { refusal } from '@/console/useStatePage'
import QDialog from '@/ui/QDialog.vue'
import QFormRow from '@/ui/QFormRow.vue'
import QRing from '@/ui/QRing.vue'
import QSeg from '@/ui/QSeg.vue'
import QSuggest from '@/ui/QSuggest.vue'
import { plural } from '@/ui/numbers'

const props = defineProps({
  open: { type: Boolean, default: false },
  s: { type: Object, required: true },
  where: { type: String, default: '' },
})
const emit = defineEmits(['close', 'put'])
const ns = ref('')
const key = ref('')
const text = ref('')
const expiry = ref('never')
const absent = ref(true)
const busy = ref(false)
const bad = ref('')
watch(() => props.open, (o) => {
  if (!o) return
  ns.value = props.s.ns.value || ''
  key.value = ''; text.value = ''; expiry.value = 'never'; absent.value = true; bad.value = ''
}, { immediate: true })
watch([ns, key, text, expiry, absent], () => { bad.value = '' })

const plan = computed(() => putPlan({ ns: ns.value, key: key.value, text: text.value, expiry: expiry.value, absent: absent.value }))
const spaces = computed(() => (props.s.nsData.value || []).map((o) => ({ value: o.namespace, note: o.keys == null ? '' : plural(o.keys, 'key') })))
// Each thing that is wrong is said under its own field.
const wrong = (word) => plan.value.problems.find((p) => p.startsWith(word)) || ''
const keyWrong = computed(() => wrong('The key') || wrong('A key'))
const valueWrong = computed(() => wrong('Not valid') || wrong('The value'))

async function put() {
  if (!plan.value.ok || busy.value) return
  busy.value = true
  bad.value = ''
  const at = { ns: ns.value.trim(), key: key.value }
  try {
    const r = await props.s.putKey(at.ns, at.key, plan.value.body)
    if (r.data?.applied !== true) {
      const said = writeAnswer('put', r.data, { ...at, status: r.status || 200 })
      bad.value = r.data?.reason === 'exists' ? `${at.key} is already there, so nothing was written. Untick the box below to replace it.` : `${said.text}. ${said.sub}`
      return
    }
    toast('Saved', `${at.key} in ${at.ns}.`)
    await props.s.afterKvWrite()
    emit('put', at)
  } catch (e) {
    bad.value = refusal(e)
  } finally { busy.value = false }
}
</script>

<template>
  <QDialog :open="open" title="Put a key" :where="where" :call="plan.ok ? plan.call : ''" confirm-label="Put it" :busy="busy" :blocked="!plan.ok" wide @confirm="put" @cancel="emit('close')">
    <div class="form">
      <QFormRow v-slot="{ id, noteId, bad: no }" label="Namespace" :error="wrong('A namespace')" note="A new name makes a new namespace.">
        <QSuggest :id="id" v-model="ns" :note-id="noteId" :bad="no" :options="spaces" placeholder="orders" />
      </QFormRow>
      <QFormRow v-slot="{ id, noteId, bad: no }" label="Key" :error="keyWrong" :note="`Up to ${KEY_MAX_BYTES} bytes, like customer/4471.`">
        <span class="field" :class="{ bad: no }"><input :id="id" v-model="key" class="mono" type="text" autocomplete="off" autocapitalize="off" spellcheck="false" placeholder="customer/4471" :data-first="ns ? '' : null" :aria-describedby="noteId" :aria-invalid="no || undefined" /></span>
      </QFormRow>
      <QFormRow v-slot="{ id, noteId, bad: no }" label="Value, as JSON" wide :error="valueWrong" note="Text goes in quotes: &quot;hello&quot;.">
        <textarea :id="id" v-model="text" class="area" :class="{ bad: no }" autocapitalize="off" spellcheck="false" placeholder="{ &quot;plan&quot;: &quot;pro&quot; }" :aria-describedby="noteId" :aria-invalid="no || undefined" />
      </QFormRow>
      <QFormRow label="It expires" group wide><QSeg v-model="expiry" :options="EXPIRIES" label="It expires" /></QFormRow>
    </div>
    <label class="check ka-check"><input v-model="absent" type="checkbox" /><span>Only if it is not there yet<span class="sub">Without this, what it holds now is replaced.</span></span></label>
    <p v-if="plan.ok" class="t-sec ink2">{{ plan.effect }}</p>
    <p v-if="bad" class="dlg-bad" role="alert"><QRing /><span>{{ bad }}</span></p>
  </QDialog>
</template>
