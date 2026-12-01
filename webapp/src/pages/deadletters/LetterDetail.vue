<script setup>
// One dead letter: when and how it failed, its error, where it was, its
// headers and its payload. It can be replayed or discarded alone, copied as a
// report in Markdown, and leads to its cause and to the message itself.
import { computed, ref } from 'vue'
import { formatDlqMarkdown } from '@/composables/useDlqMarkdown'
import { isEncryptedEnvelope, payloadToText } from '@/composables/usePushVerdict'
import { breakable, sigOf } from '@/console/deadletters/dlCauses'
import { groupWord, headerRows } from '@/console/queues/messagesView'
import { ago, fullTime } from '@/console/when'
import { useFrame } from '@/frame/useFrame'
import { useIdentity } from '@/stores/identity'
import { copyText } from '@/ui/copy'
import QDetail from '@/ui/QDetail.vue'
import QIcon from '@/ui/QIcon.vue'
import QJson from '@/ui/QJson.vue'
import QMenu from '@/ui/QMenu.vue'
import QSkelDetail from '@/ui/QSkelDetail.vue'
import { bytes, plural, whole } from '@/ui/numbers'

const props = defineProps({ x: { type: Object, required: true } })   // useDead()
const emit = defineEmits(['close'])
const x = props.x
const frame = useFrame()
const { actingTenantSlug, actingClusterSlug, actingCellSlug } = useIdentity()
const canAct = computed(() => frame.can('queueAdmin'))

const it = computed(() => x.letter.value)
const m = computed(() => it.value?.m || null)
const failedAt = computed(() => Date.parse(m.value?.failedAt) || null)
const says = computed(() => {
  if (it.value.gone) return 'It is not a dead letter any more.'
  const n = Number(m.value.retryCount)
  return `Failed${failedAt.value ? ` ${ago(failedAt.value)}` : ''}${Number.isFinite(n) ? `, ${n ? `after ${plural(n, 'retry', 'retries')}` : 'with no retry'}` : ''}.`
})
const headers = computed(() => headerRows(m.value))
const value = computed(() => m.value?.payload ?? m.value?.data)
const sealed = computed(() => isEncryptedEnvelope(value.value))
const size = computed(() => bytes(new TextEncoder().encode(JSON.stringify(value.value) ?? '').length))
const cause = computed(() => {
  const s = sigOf(m.value)
  return x.d.causes.value.find((c) => c.key === s) || x.d.causes.value.find((c) => c.rest && c.members[0].queue === m.value.queue) || null
})

const menu = ref(false)
function copyMarkdown() {
  menu.value = false
  const context = { tenant: actingTenantSlug.value, cluster: actingClusterSlug.value || frame.cluster.value.name, cell: actingCellSlug.value }
  copyText(formatDlqMarkdown(m.value, { ...context, encryptedEnvelope: sealed.value }), 'Copied as Markdown')
}
</script>

<template>
  <QDetail icon="dlq" :title="m?.transactionId || 'A dead letter'" :words="!m?.transactionId" tall :expand="!!m && !sealed" @close="emit('close')">
    <div class="d-cols">
      <QSkelDetail v-if="!m && !x.d.newestRead.value" value :facts="['58%', '40%', '62%']" />
      <div v-else-if="!m" class="d-b"><p class="d-say"><span>It is not among the newest dead letters. It was replayed or discarded, or it is further down: press “more” under Newest to read on.</span></p></div>
      <template v-else>
        <div class="d-l">
          <div class="d-b">
            <p class="d-say"><span>{{ says }} <button v-if="cause" class="in" type="button" @click="x.open.show(`c${cause.key}`)">Its cause</button></span></p>
            <p class="d-err"><template v-for="(p, i) in breakable(m.errorMessage || '(no message)')" :key="i">{{ p }}<wbr></template></p>
            <dl class="dl">
              <template v-if="!x.here"><dt>Queue</dt><dd><RouterLink class="in mono" :to="`/queues/${encodeURIComponent(m.queue || '')}`">{{ m.queue }}</RouterLink></dd></template>
              <dt>Partition</dt><dd :title="m.partitionId ? `partitionId ${m.partitionId}` : undefined"><span class="mono">{{ m.partition }}</span><template v-if="m.offset != null">, offset {{ whole(m.offset) }}</template></dd>
              <dt>Group</dt><dd :class="{ mono: m.consumerGroup && groupWord(m.consumerGroup) === m.consumerGroup }">{{ m.consumerGroup ? groupWord(m.consumerGroup) : '–' }}</dd>
              <template v-if="failedAt"><dt>Failed at</dt><dd :title="m.failedAt">{{ fullTime(failedAt) }}</dd></template>
              <template v-if="headers.length"><dt>Headers</dt><dd><span v-for="h in headers" :key="h.name" class="d-row mono"><span class="ink3">{{ h.name }}</span> {{ h.value }}</span></dd></template>
            </dl>
          </div>
        </div>
        <div class="d-pay">
          <div class="d-pay-h">
            <p>Payload<span class="n">{{ size }}</span></p>
            <span class="grow" />
            <button v-if="!sealed" class="link" type="button" @click="copyText(payloadToText(value), 'Copied the payload')">Copy</button>
          </div>
          <p v-if="sealed" class="none">It is stored encrypted, and the broker that answered has no key for it.</p>
          <QJson v-else :value="value" label="Payload" />
        </div>
      </template>
    </div>

    <template v-if="m" #foot>
      <template v-if="canAct">
        <button class="btn second" type="button" aria-haspopup="dialog" :disabled="it.gone" @click="x.acting.value = { kind: 'replay', letter: m }">Replay it…</button>
        <button class="btn second" type="button" aria-haspopup="dialog" :disabled="it.gone" @click="x.acting.value = { kind: 'discard', letter: m }">Discard it…</button>
      </template>
      <span v-else>Replaying needs the admin role.</span>
      <span class="grow" />
      <QMenu v-model:open="menu" side="top-end" :width="240" label="More for this dead letter">
        <template #trigger="{ toggle, attrs }"><button class="iconbtn" type="button" v-bind="attrs" aria-label="More for this dead letter" title="More" @click="toggle"><QIcon name="more" /></button></template>
        <button class="mi" type="button" role="menuitem" @click="copyMarkdown">Copy as Markdown</button>
        <button class="mi" type="button" role="menuitem" @click="menu = false; copyText(m.transactionId, 'Copied the transactionId')">Copy its transactionId</button>
        <RouterLink v-if="m.partitionId && m.transactionId" class="mi" role="menuitem" :to="{ path: '/queues', query: { view: 'messages', mq: m.queue, mpid: m.partitionId, mtx: m.transactionId } }">Open the message</RouterLink>
      </QMenu>
    </template>
  </QDetail>
</template>
