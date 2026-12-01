<script setup>
// Promote this cluster: it stops replaying its source and takes writes. It
// cannot be undone, and nothing tells the source, so it asks for the name.
import { ref, shallowRef, watch } from 'vue'
import client from '@/api/client'
import { describeApiError } from '@/api/errors'
import { toast } from '@/console/toasts'
import QDialog from '@/ui/QDialog.vue'
import QIcon from '@/ui/QIcon.vue'
import QRing from '@/ui/QRing.vue'

const props = defineProps({
  open: { type: Boolean, default: false },
  where: { type: String, default: '' },
  source: { type: String, default: '' },
})
const emit = defineEmits(['close', 'done'])
const from = shallowRef('')   // what it showed stays while it closes
const busy = ref(false)
const bad = ref('')
watch(() => props.open, (on) => { if (on) { from.value = props.source || 'its source'; bad.value = '' } })

async function promote() {
  if (busy.value) return
  busy.value = true
  bad.value = ''
  try {
    const r = await client.post('/api/v1/system/link/promote', null, { quiet: true })
    toast(`${props.where} takes writes now`, `The broker says it is ${r.data?.role || 'promoted'}.`)
    emit('close')
    emit('done')
  } catch (e) {
    bad.value = describeApiError(e)
  } finally { busy.value = false }
}
</script>

<template>
  <QDialog
    :open="open" title="Promote this cluster?" :where="where" call="POST /api/v1/system/link/promote" :typed="where" confirm-label="Promote" danger :busy="busy"
    @confirm="promote" @cancel="emit('close')"
  >
    <p><span class="mono">{{ where }}</span> stops replaying <span class="mono">{{ from }}</span> and takes writes, through any of its nodes. Point the apps at it first.</p>
    <p class="t-sec">Nothing tells <span class="mono">{{ from }}</span>. If it still takes writes, two clusters serve and neither sees what the other writes: stop it first.</p>
    <div class="diff"><div><span class="k mono">{{ where }}</span><span class="was">standby</span><QIcon name="to" sm /><span class="is">takes writes</span></div></div>
    <p v-if="bad" class="dlg-bad" role="alert"><QRing /><span>{{ bad }}</span></p>
  </QDialog>
</template>
