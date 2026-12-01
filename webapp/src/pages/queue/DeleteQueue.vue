<script setup>
// Delete a queue. If other queues read it, the broker refuses, and the same
// dialog then offers to delete it anyway, with its name typed again.
import { computed, ref, watch } from 'vue'
import { useRouter } from 'vue-router'
import { queues as queuesApi } from '@/api'
import { describeApiError } from '@/api/errors'
import { deleteQueueCall, filteredGroupsOf, hasReadersOf, readersParts } from '@/console/queues/routeView'
import { toast } from '@/console/toasts'
import { useQueuesStore } from '@/stores/queuesStore'
import QDialog from '@/ui/QDialog.vue'
import QIcon from '@/ui/QIcon.vue'
import QRing from '@/ui/QRing.vue'
import { plural, whole } from '@/ui/numbers'

const props = defineProps({
  open: { type: Boolean, default: false },
  name: { type: String, required: true },
  where: { type: String, default: '' },
  q: { type: Object, required: true },
})
const emit = defineEmits(['close'])
const router = useRouter()
const qs = useQueuesStore()
const refused = ref(null)   // the broker's answer when others read it: { readers, said }
const busy = ref(false)
const bad = ref('')
watch(() => props.open, (o) => { if (o) { refused.value = null; bad.value = '' } })

const call = computed(() => deleteQueueCall(props.name, { force: !!refused.value }))
const filtered = computed(() => filteredGroupsOf(props.q.route.value).map((g) => g.group))
const readers = computed(() => readersParts(refused.value?.readers || []))
const one = computed(() => (refused.value?.readers?.length || 0) === 1)
const r = computed(() => props.q.row.value || {})
const goes = computed(() => [
  ['Messages', r.value.messages?.total],
  ['Still waiting', r.value.messages?.pending],
  ['Dead letters', r.value.messages?.deadLetter],
  ['Partitions', r.value.partitions],
  ['Consumer groups', props.q.groups.value.length],
].filter(([, n]) => Number(n) > 0))

async function remove() {
  if (busy.value) return
  busy.value = true
  bad.value = ''
  try {
    await queuesApi.delete(props.name, { quiet: true, params: call.value.params })
    toast(`${props.name} is deleted`, 'Its messages and partitions are gone with it.')
    qs.invalidate?.()
    emit('close')
    router.push('/queues')
  } catch (e) {
    const others = refused.value ? null : hasReadersOf(e)
    if (others) refused.value = others
    else bad.value = describeApiError(e)
  } finally { busy.value = false }
}
</script>

<template>
  <!-- keyed: the second question starts with an empty field -->
  <QDialog
    :key="String(!!refused)" :open="open" :title="refused ? 'Delete it anyway?' : 'Delete this queue?'" :where="where" :call="call.text" :typed="name"
    :confirm-label="refused ? 'Delete it anyway' : 'Delete it'" danger :busy="busy" @confirm="remove" @cancel="emit('close')"
  >
    <template v-if="refused">
      <p><template v-for="(p, i) in readers" :key="i"><span v-if="p.mono" class="mono">{{ p.t }}</span><template v-else>{{ p.t }}</template></template> {{ one ? 'reads' : 'read' }} <span class="mono">{{ name }}</span>, so the broker refused to delete it.</p>
      <p>If you delete it anyway, its messages go, and what {{ one ? 'that queue holds' : 'those queues hold' }} of them can no longer be read. This cannot be undone.</p>
    </template>
    <template v-else>
      <p><span class="mono">{{ name }}</span> and everything in it are deleted. This cannot be undone.</p>
      <div v-if="goes.length" class="diff"><div v-for="[k, n] in goes" :key="k"><span class="k">{{ k }}</span><span class="was num">{{ whole(n) }}</span><QIcon name="to" sm /><span class="is">0</span></div></div>
    </template>
    <p v-if="filtered.length" class="t-sec ink2">Its {{ plural(filtered.length, 'filtered group') }} <span class="mono ink">{{ filtered.join(', ') }}</span> {{ filtered.length === 1 ? 'goes' : 'go' }} with it.</p>
    <p v-if="bad" class="dlg-bad" role="alert"><QRing /><span>{{ bad }}</span></p>
  </QDialog>
</template>
