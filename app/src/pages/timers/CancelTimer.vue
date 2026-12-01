<script setup>
// Cancel a timer. The broker's word on it is shown as it is: cancelled, too
// late (a node is delivering it), or not there any more (it may have fired).
import { ref, shallowRef, watch } from 'vue'
import { timers as timersApi } from '@/api'
import { timerAddr } from '@/api/timerPath'
import { describeCancel } from '@/composables/useTimers'
import { toast } from '@/console/toasts'
import { refusal } from '@/console/useStatePage'
import QDialog from '@/ui/QDialog.vue'
import QRing from '@/ui/QRing.vue'
import { fullTime } from '@/console/when'

const props = defineProps({
  timer: { type: Object, default: null },
  where: { type: String, default: '' },
})
const emit = defineEmits(['close', 'done'])
const t = shallowRef(null)   // what it showed stays while it closes
const busy = ref(false)
const bad = ref('')
watch(() => props.timer, (v) => { if (v) { t.value = v; bad.value = '' } })

async function cancel() {
  if (busy.value || !t.value) return
  busy.value = true
  bad.value = ''
  try {
    const r = await timersApi.cancel(t.value.queue, t.value.key, { quiet: true })
    const d = describeCancel(r.data, { queue: t.value.queue, timerKey: t.value.key })
    emit('done', { timer: t.value, cancelled: d.status === 'cancelled' })
    if (d.status === 'cancelled') {
      toast('The timer is cancelled', `${t.value.key} will not fire.`)
      emit('close')
    } else bad.value = d.sentence
  } catch (e) {
    bad.value = refusal(e)
  } finally { busy.value = false }
}
</script>

<template>
  <QDialog
    :open="!!timer" title="Cancel this timer?" :where="where" :call="t ? `DELETE ${timerAddr(t.queue, t.key)}` : ''" confirm-label="Cancel the timer" cancel-label="Keep it" danger
    :busy="busy" @confirm="cancel" @cancel="emit('close')"
  >
    <template v-if="t">
      <p><span class="mono">{{ t.key }}</span> will not fire at {{ fullTime(t.atMs) }}, and its message is never pushed to <span class="mono">{{ t.queue }}</span>. Scheduling the same key again brings it back.</p>
      <p v-if="bad" class="dlg-bad" role="alert"><QRing /><span>{{ bad }}</span></p>
    </template>
  </QDialog>
</template>
