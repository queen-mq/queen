<script setup>
// Edit or delete one key. Both are made from the version that was read, so
// nothing someone else wrote since is lost. An edit shows field by field what
// changes; a delete asks for the key. When the broker says the key changed,
// it is said here, and nothing was written.
import { computed, ref, shallowRef, watch } from 'vue'
import { deletePlan, editPlan, writeAnswer } from '@/console/state/stateViews'
import { toast } from '@/console/toasts'
import { refusal } from '@/console/useStatePage'
import QDialog from '@/ui/QDialog.vue'
import QFormRow from '@/ui/QFormRow.vue'
import QIcon from '@/ui/QIcon.vue'
import QRing from '@/ui/QRing.vue'
import { whole } from '@/ui/numbers'

const props = defineProps({
  act: { type: Object, default: null },     // { kind, row: a row of stateViews.keyRows }
  s: { type: Object, required: true },
  where: { type: String, default: '' },
  keys: { type: Number, default: null },    // how many its namespace has
})
const emit = defineEmits(['close', 'done'])

// What it showed stays while it closes, also when the list reads again.
const a = shallowRef(null)
const ns = ref('')
const text = ref('')
const unchanged = ref(true)
const busy = ref(false)
const bad = ref('')
watch(() => props.act, (v) => {
  if (!v) return
  a.value = v
  ns.value = props.s.ns.value
  text.value = v.row.text
  unchanged.value = true
  bad.value = ''
})
watch([text, unchanged], () => { bad.value = '' })
const row = computed(() => a.value?.row || null)
const editing = computed(() => a.value?.kind === 'edit')
const asText = computed(() => row.value?.kind === 'text')
const edit = computed(() => (editing.value ? editPlan({ ns: ns.value, row: row.value.raw, text: text.value, asText: asText.value, ifUnchanged: unchanged.value }) : null))
const del = computed(() => (a.value && !editing.value ? deletePlan({ ns: ns.value, row: row.value.raw }) : null))

async function run() {
  if (busy.value || !a.value) return
  const kind = a.value.kind
  if (kind === 'edit' && !edit.value.ok) return
  busy.value = true
  bad.value = ''
  try {
    const res = kind === 'edit'
      ? await props.s.putKey(ns.value, row.value.key, edit.value.body)
      : await props.s.deleteKey(ns.value, row.value.key, del.value.body)
    const said = writeAnswer(kind === 'edit' ? 'put' : 'delete', res.data, { key: row.value.key, ns: ns.value, status: res.status || 200 })
    const applied = res.data?.applied === true
    if (applied) {
      toast(kind === 'edit' ? 'Saved' : 'Deleted', kind === 'edit' ? `${row.value.key}, version ${whole(res.data.version)}.` : `${row.value.key} is gone from ${ns.value}.`)
      emit('close')
    } else bad.value = `${said.text}. ${said.sub}`
    emit('done', { kind, applied })
    await props.s.afterKvWrite()
  } catch (e) {
    bad.value = refusal(e)
  } finally { busy.value = false }
}
</script>

<template>
  <QDialog v-if="editing || !a" :open="!!act && editing" title="Edit this key" :where="where" :call="edit?.call || ''" confirm-label="Save" :busy="busy" :blocked="!edit?.ok" wide @confirm="run" @cancel="emit('close')">
    <template v-if="row && edit">
      <p class="t-sec ink2"><span class="mono ink ka-key">{{ row.key }}</span> in <span class="mono">{{ ns }}</span>, read at version {{ whole(row.version) }}</p>
      <div class="form ka-form">
        <QFormRow v-slot="{ id, noteId, bad: wrong }" :label="asText ? 'Value, as text' : 'Value, as JSON'" wide :error="edit.error" :note="edit.same ? 'Change it to save it.' : ''">
          <textarea :id="id" v-model="text" class="area ka-area" :class="{ bad: wrong }" autocapitalize="off" spellcheck="false" data-first :aria-describedby="noteId" :aria-invalid="wrong || undefined" />
        </QFormRow>
      </div>
      <label class="check ka-check"><input v-model="unchanged" type="checkbox" /><span>Only if nobody has written it since<span class="sub">Without this, what was written since is replaced.</span></span></label>
      <div v-if="edit.changes.length && !edit.same && !edit.error" class="diff">
        <div v-for="c in edit.changes" :key="c.k"><span class="k" :class="{ mono: c.field }">{{ c.k }}</span><template v-if="!c.note"><span class="was" :class="{ mono: !c.size }">{{ c.from }}</span><QIcon name="to" sm /><span class="is" :class="{ mono: !c.size }">{{ c.to }}</span></template></div>
      </div>
      <p v-if="!edit.same && !edit.error" class="t-sec ink2">{{ edit.effect }}</p>
      <p v-if="bad" class="dlg-bad" role="alert"><QRing /><span>{{ bad }}</span></p>
    </template>
  </QDialog>
  <QDialog v-else :open="!!act" title="Delete this key?" :where="where" :call="del?.call || ''" :typed="row?.key || ''" confirm-label="Delete it" danger :busy="busy" @confirm="run" @cancel="emit('close')">
    <template v-if="row">
      <p>The key and its value go from <span class="mono">{{ ns }}</span>, and steps that read it find nothing. This cannot be undone.</p>
      <div v-if="keys" class="diff"><div><span class="k">Keys in <span class="mono">{{ ns }}</span></span><span class="was num">{{ whole(keys) }}</span><QIcon name="to" sm /><span class="is">{{ whole(Math.max(0, keys - 1)) }}</span></div></div>
      <p class="t-sec ink2">{{ row.expired ? 'It has expired: this removes it now, not at the next sweep.' : 'Only if nobody has written it since it was read.' }}</p>
      <p v-if="bad" class="dlg-bad" role="alert"><QRing /><span>{{ bad }}</span></p>
    </template>
  </QDialog>
</template>

<style>
.ka-key { overflow-wrap: anywhere; }
.ka-form { margin-top: 14px; }
.ka-area { min-height: 260px; }
.ka-check { margin-top: 14px; }
</style>
