<script setup>
// Retire a sub-cluster that owns nothing: the catalog marks it retired, and its
// nodes can then be deleted. Its number is never used again, so it asks for
// its name first. What the broker refuses (it owns something, a node of it
// holds the catalog, a tenant's home is there) is said in plain words.
import { ref, shallowRef, watch } from 'vue'
import { cluster as clusterApi } from '@/api'
import { refusalText } from '@/console/cluster/refusals'
import { toast } from '@/console/toasts'
import QDialog from '@/ui/QDialog.vue'
import QIcon from '@/ui/QIcon.vue'
import QRing from '@/ui/QRing.vue'

const props = defineProps({
  id: { type: Number, default: null },   // the sub-cluster; null: closed
  state: { type: String, default: 'active' },
  where: { type: String, default: '' },
})
const emit = defineEmits(['close', 'done'])
const busy = ref(false)
const bad = ref('')
const n = shallowRef(null)   // what it showed stays while it closes
const was = shallowRef('active')
watch(() => props.id, (v) => { if (v != null) { n.value = v; was.value = props.state; bad.value = '' } }, { immediate: true })

async function retire() {
  if (busy.value || n.value == null) return
  busy.value = true
  bad.value = ''
  try {
    await clusterApi.retire(n.value, { quiet: true })
    toast(`Sub-cluster ${n.value} is retired`, 'Its nodes can be deleted now.')
    emit('done')
    emit('close')
  } catch (e) {
    bad.value = refusalText(e, { sc: n.value })
  } finally { busy.value = false }
}
</script>

<template>
  <QDialog
    :open="id != null" :title="`Retire sub-cluster ${n}?`" :where="where" :call="`POST /api/v1/cluster/sub-clusters/${n}/retire`"
    :typed="`sub-cluster ${n}`" confirm-label="Retire" danger :busy="busy" @confirm="retire" @cancel="emit('close')"
  >
    <p>The catalog marks sub-cluster {{ n }} retired. It owns no namespace, so no client is served by it. Then its nodes can be deleted.</p>
    <p class="t-sec">It cannot be undone: the number {{ n }} is never used again. More room later is a new sub-cluster, with a new number.</p>
    <div class="diff"><div><span class="k">Sub-cluster {{ n }}</span><span class="was">{{ was }}</span><QIcon name="to" sm /><span class="is">retired</span></div></div>
    <p v-if="bad" class="dlg-bad" role="alert"><QRing /><span>{{ bad }}</span></p>
  </QDialog>
</template>
