<script setup>
// One timer (stateViews.timerRows): when it fires and where, how its tries
// went, and the message it carries, as far as it can be shown. It can be
// cancelled until a node is delivering it.
import { computed, ref, shallowRef, watch } from 'vue'
import { timers as timersApi } from '@/api'
import { timerAddr } from '@/api/timerPath'
import { decodeTimerPayload } from '@/composables/useTimers'
import { fires, msOf } from '@/console/state/stateViews'
import { nowMs } from '@/console/useWindow'
import { refusal } from '@/console/useStatePage'
import { useFrame } from '@/frame/useFrame'
import { currentEpoch } from '@/stores/identity'
import { copyText } from '@/ui/copy'
import QApi from '@/ui/QApi.vue'
import QDetail from '@/ui/QDetail.vue'
import QJson from '@/ui/QJson.vue'
import QRing from '@/ui/QRing.vue'
import QSkel from '@/ui/QSkel.vue'
import { bytes, plural } from '@/ui/numbers'
import { fullTime } from '@/console/when'

const props = defineProps({
  timer: { type: Object, default: null },     // null: not among the timers read
  here: { type: Boolean, default: false },    // on its queue's own page
})
const emit = defineEmits(['close', 'cancel'])
const frame = useFrame()
const canWrite = computed(() => frame.can('produce') || frame.can('consume'))

// ---- the timer as it is stored, with its payload ----
const peeked = shallowRef(null)
const failed = ref('')
let seq = 0
watch(() => props.timer?.id, async (id) => {
  const my = ++seq
  const at = currentEpoch()
  peeked.value = null
  failed.value = ''
  if (!id) return
  try {
    const r = await timersApi.peek(props.timer.queue, props.timer.key, { probe: true, quiet: true })
    if (my === seq && at === currentEpoch()) peeked.value = r.data
  } catch (e) {
    if (my === seq && at === currentEpoch()) failed.value = refusal(e)
  }
}, { immediate: true })

const gone = computed(() => peeked.value?.found === false)
const payload = computed(() => (peeked.value && !gone.value ? decodeTimerPayload(peeked.value) : null))
const says = computed(() => {
  const t = props.timer
  if (gone.value) return 'It is no longer waiting: it fired, or it was cancelled.'
  if (t.claimed) return 'It is being delivered now.'
  return `It fires ${fires(t.atMs, nowMs.value)}, as a message of ${props.here ? 'this queue' : t.queue}.`
})
const size = computed(() => {
  const p = payload.value
  if (!p || p.bytes == null) return ''
  return `${bytes(p.bytes)}${peeked.value.payloadZstd ? `, ${bytes(p.storedBytes)} stored` : ''}`
})
const why = computed(() => ({
  encrypted: 'It was encrypted when it was scheduled, so it cannot be shown here.',
  binary: 'It is binary, not text.',
  empty: 'It is empty.',
  too_large: `It is too large to show: ${bytes(payload.value?.storedBytes)} stored.`,
  error: `It could not be decoded: ${payload.value?.error}.`,
  absent: 'It carries no payload.',
})[payload.value?.state] || '')
</script>

<template>
  <QDetail icon="clock" :title="timer?.key || 'Not among the timers read'" :words="!timer" tall :expand="payload?.state === 'text'" @close="emit('close')">
    <div class="d-cols">
      <div v-if="!timer" class="d-b"><p class="d-say"><span>It fired, it was cancelled, or it is past the ones that were read.</span></p></div>
      <template v-else>
        <div class="d-l">
          <div class="d-b">
            <p class="d-say"><QRing v-if="timer.lastError" /><span>{{ says }}</span></p>
            <p v-if="timer.lastError" class="d-err">{{ timer.lastError }}</p>
            <dl class="dl">
              <dt>Fires</dt><dd>{{ fullTime(timer.atMs) }}</dd>
              <template v-if="!here"><dt>Queue</dt><dd><RouterLink class="in mono" :to="{ path: `/queues/${encodeURIComponent(timer.queue)}`, query: { tab: 'scheduled' } }">{{ timer.queue }}</RouterLink></dd></template>
              <dt>Partition</dt><dd class="mono">{{ timer.partition || 'Default' }}</dd>
              <dt>Tries</dt><dd>{{ timer.attempts ? plural(timer.attempts, 'failed delivery', 'failed deliveries') : 'none yet' }}</dd>
              <template v-if="peeked && !gone">
                <dt>Its id</dt><dd class="mono">{{ peeked.txn || '–' }}</dd>
                <dt>Scheduled</dt><dd>{{ fullTime(msOf(peeked.createdAt)) }}</dd>
              </template>
            </dl>
            <p class="d-api"><QApi :call="`GET ${timerAddr(timer.queue, timer.key)}`" /></p>
          </div>
        </div>
        <div v-if="!gone" class="d-pay">
          <div class="d-pay-h">
            <p>Payload<span v-if="size" class="n">{{ size }}</span></p>
            <span class="grow" />
            <button v-if="payload?.state === 'text'" class="link" type="button" @click="copyText(payload.text, 'Copied the payload')">Copy</button>
          </div>
          <p v-if="failed" class="none" role="alert">It could not be read: {{ failed }}</p>
          <p v-else-if="!peeked" class="code sk-code" aria-busy="true"><span v-for="(w, i) in ['8%', '46%', '58%', '38%', '8%']" :key="i"><QSkel :w="w" :h="9" /></span></p>
          <QJson v-else-if="payload?.state === 'text'" :text="payload.text" label="Payload" />
          <p v-else class="none">{{ why }}</p>
        </div>
      </template>
    </div>
    <template v-if="timer && !gone" #foot>
      <button v-if="canWrite && !timer.claimed" class="btn second" type="button" aria-haspopup="dialog" @click="emit('cancel', timer)">Cancel it…</button>
      <span v-else>{{ timer.claimed ? 'A timer being delivered cannot be cancelled.' : 'Cancelling it needs a role that can push or consume.' }}</span>
    </template>
  </QDetail>
</template>
