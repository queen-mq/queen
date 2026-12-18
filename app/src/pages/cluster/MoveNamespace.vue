<script setup>
// Move a namespace to another sub-cluster: pick where, each with its load
// (its busiest node, what it stores) and what the move would change in the
// steps across namespaces. The messages are copied while clients keep
// working; the namespace is then paused for a moment while the last changes
// go over. It can be called off until the switch, and undone while the old
// copy is kept. What the broker refuses is said in plain words.
import { computed, ref, shallowRef, watch } from 'vue'
import { cluster as clusterApi } from '@/api'
import { moveTargets } from '@/console/cluster/catalogRows'
import { refusalText } from '@/console/cluster/refusals'
import { toast } from '@/console/toasts'
import QDialog from '@/ui/QDialog.vue'
import QRing from '@/ui/QRing.vue'
import { bytes, plural } from '@/ui/numbers'

const props = defineProps({
  ns: { type: Object, default: null },   // a row of catalogRows.js namespaceRows; null: closed
  c: { type: Object, default: null },    // catalog.js readCluster
  where: { type: String, default: '' },
})
const emit = defineEmits(['close', 'done'])
const row = shallowRef(null)   // what it showed stays while it closes
const to = ref(null)
const busy = ref(false)
const bad = ref('')
const targets = computed(() => (row.value && props.c ? moveTargets(props.c, row.value.tenant, row.value.name) : []))
watch(() => props.ns, (r) => {
  if (!r) return
  row.value = r
  bad.value = ''
  to.value = targets.value.find((t) => !t.off)?.id ?? null
}, { immediate: true })
const target = computed(() => targets.value.find((t) => t.id === to.value) || null)
const body = computed(() => ({ tenant: row.value?.tenant ?? '', namespaces: [row.value?.name ?? ''], to: to.value }))
const call = computed(() => `POST /api/v1/cluster/moves ${JSON.stringify(body.value)}`)

async function start() {
  if (busy.value || to.value == null || !row.value) return
  busy.value = true
  bad.value = ''
  const label = row.value.label
  const dest = to.value
  try {
    const r = await clusterApi.startMove(body.value, { quiet: true })
    toast(`${label} is moving to sub-cluster ${dest}`, r.data?.id ? `The move is ${r.data.id}. It is on the Moves tab.` : 'It is on the Moves tab.')
    emit('done')
    emit('close')
  } catch (e) {
    bad.value = refusalText(e, { names: [row.value.name], from: row.value.sc, to: dest })
  } finally { busy.value = false }
}
</script>

<template>
  <QDialog
    :open="!!ns" :title="`Move ${row?.label || ''} to another sub-cluster`" :where="where" :call="call" confirm-label="Start the move"
    :busy="busy" :blocked="to == null || !!target?.off" @confirm="start" @cancel="emit('close')"
  >
    <template v-if="row">
      <p><span class="mono">{{ row.label }}</span> lives in sub-cluster {{ row.sc }}: {{ plural(row.queues, 'queue') }}, {{ bytes(row.stored) }} stored.</p>
      <fieldset class="choices">
        <legend class="t-sec">Where to</legend>
        <p v-if="!targets.length" class="t-sec">There is no other sub-cluster to move it to.</p>
        <label v-for="t in targets" :key="t.id" class="choice" :class="{ 'mvn-off': t.off }">
          <input v-model="to" type="radio" name="mvn-to" :value="t.id" :disabled="!!t.off" />
          <span>{{ t.label }}<span class="sub">{{ t.off || t.note || 'nothing measured' }}</span></span>
        </label>
      </fieldset>
      <p class="t-sec mvn-how">Its messages are copied while clients keep working. Then it is paused for a moment while the last changes go over, and sub-cluster {{ to ?? '…' }} takes it. Until the switch it can be called off and nothing changes for clients; after it, it can be undone while the old copy is kept.</p>
      <p v-if="bad" class="dlg-bad" role="alert"><QRing /><span>{{ bad }}</span></p>
    </template>
  </QDialog>
</template>

<style>
.choice.mvn-off { cursor: default; color: var(--ink3); }
.choice.mvn-off:hover { background: none; }
.mvn-how { margin-top: 14px !important; }
</style>
