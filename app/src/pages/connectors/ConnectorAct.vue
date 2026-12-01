<script setup>
// Change one connector: turn it off or on, copy a source's tables again, or
// delete it. A PostgreSQL source's slot goes with it, or stays; when it
// stays, what the broker says to run on the database stays on screen.
import { computed, ref, shallowRef, watch } from 'vue'
import client from '@/api/client'
import { toast } from '@/console/toasts'
import { segments } from '@/console/cluster/clusterViews'
import { changeOf, saidOf } from '@/console/connectors/connectorDraft'
import QDialog from '@/ui/QDialog.vue'
import QFormRow from '@/ui/QFormRow.vue'
import QRing from '@/ui/QRing.vue'
import QSeg from '@/ui/QSeg.vue'

const props = defineProps({
  act: { type: Object, default: null },   // { what: 'on' | 'off' | 'copy' | 'delete', raw }
  where: { type: String, default: '' },
})
const emit = defineEmits(['close', 'done'])
const a = shallowRef(null)   // what it showed stays while it closes
const dropSlot = ref(true)
const busy = ref(false)
const bad = ref('')
const left = ref('')         // what the broker says is left to do on the database
watch(() => props.act, (v) => { if (v?.raw) { a.value = v; dropSlot.value = true; bad.value = ''; left.value = '' } })

const change = computed(() => (a.value ? changeOf(a.value.raw, a.value.what, { dropSlot: dropSlot.value }) : null))
const name = computed(() => a.value?.raw.name || '')
const call = computed(() => (!change.value ? '' : `${change.value.method} ${change.value.path}${change.value.body ? ` ${JSON.stringify(change.value.body)}` : ''}`))
const SLOTS = [{ value: true, label: 'Drop it' }, { value: false, label: 'Leave it' }]

async function run() {
  if (busy.value || !change.value) return
  const c = change.value
  const { what } = a.value
  busy.value = true
  bad.value = ''
  try {
    const send = { PUT: () => client.put(c.path, c.body, { quiet: true }), POST: () => client.post(c.path, null, { quiet: true }), DELETE: () => client.delete(c.path, { quiet: true }) }[c.method]
    const r = await send()
    const on = r.data || {}
    emit('done', { what, name: name.value, gone: on.deleted === true })
    if (on.warning) { left.value = on.warning; return }
    toast(...{
      on: [`${name.value} is on`, 'It starts in a few seconds.'],
      off: [`${name.value} is off`, 'Each node stops it in a few seconds.'],
      copy: [`${name.value} copies its tables again`, 'Its state says how it goes.'],
      delete: on.deleting ? [`${name.value} is going`, 'It goes once its slot is dropped. Its state says if that fails.'] : [`${name.value} is deleted`, ''],
    }[what])
    emit('close')
  } catch (e) {
    bad.value = saidOf(e)
  } finally { busy.value = false }
}
</script>

<template>
  <QDialog
    :open="!!act" :title="left ? 'One thing is left to do' : change?.title || ''" :where="where" :call="left ? '' : call" :typed="left ? '' : change?.typed || ''"
    :confirm-label="change?.label || ''" :danger="!!change?.danger" :busy="busy" :plain="!!left" @confirm="run" @cancel="emit('close')"
  >
    <template v-if="left">
      <p><span class="mono">{{ name }}</span> is deleted.</p>
      <p class="t-sec ca-left"><span v-for="(x, i) in segments(left)" :key="i" :class="{ 'mono ink code-in': x.mono }">{{ i ? x.t : x.t.charAt(0).toUpperCase() + x.t.slice(1) }}</span>.</p>
    </template>
    <template v-else-if="change">
      <p><span class="mono">{{ name }}</span> {{ change.says }}</p>
      <QFormRow v-if="change.slot" class="ca-slot" label="Its replication slot" group><QSeg v-model="dropSlot" :options="SLOTS" label="Its replication slot" /></QFormRow>
      <p v-if="change.why" class="t-sec">{{ change.why }}</p>
      <p v-if="bad" class="dlg-bad" role="alert"><QRing /><span>{{ bad }}</span></p>
    </template>
  </QDialog>
</template>

<style>
.ca-slot { margin-top: 16px; }
.ca-slot + p { margin-top: 10px; }
.ca-left { user-select: text; overflow-wrap: anywhere; }
</style>
