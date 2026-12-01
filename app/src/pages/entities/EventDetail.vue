<script setup>
// One event of an entity: what it says, where it was, who wrote it, the other
// names it is traced under, and its data as the app wrote it.
import { computed } from 'vue'
import { groupWord } from '@/console/queues/messagesView'
import { ago, fullTime } from '@/console/when'
import { copyText } from '@/ui/copy'
import QDetail from '@/ui/QDetail.vue'
import QJson from '@/ui/QJson.vue'
import QRing from '@/ui/QRing.vue'
import { bytes, whole } from '@/ui/numbers'
import { jsonText } from '@/ui/printJson'

const props = defineProps({
  event: { type: Object, default: null },     // events.eventRows; null: not among them
  to: { type: Function, required: true },     // an entity's page
})
const emit = defineEmits(['close'])
const v = computed(() => props.event)
const has = computed(() => v.value?.data !== null && v.value?.data !== undefined)
const size = computed(() => (has.value ? bytes(new TextEncoder().encode(JSON.stringify(v.value.data) ?? '').length) : ''))
const queue = computed(() => `/queues/${encodeURIComponent(v.value.queue)}`)
const message = computed(() => (v.value?.partitionId && v.value.txn ? { path: queue.value, query: { tab: 'messages', mpid: v.value.partitionId, mtx: v.value.txn } } : null))
</script>

<template>
  <QDetail icon="clock" :title="v ? v.txn || v.type : 'Not among its events'" :words="!v?.txn" tall :expand="has" @close="emit('close')">
    <div class="d-cols">
      <div v-if="!v" class="d-b"><p class="d-say"><span>It is older than the events that were read, or it was removed.</span></p></div>
      <template v-else>
        <div class="d-l">
          <div class="d-b">
            <p class="d-say"><QRing :grey="!v.needs" /><span>{{ v.says || v.type.charAt(0).toUpperCase() + v.type.slice(1) }}</span></p>
            <dl class="dl">
              <dt>Type</dt><dd>{{ v.type }}</dd>
              <dt>At</dt><dd>{{ fullTime(v.at) }}<span v-if="v.at" class="ink3"> {{ ago(v.at) }}</span></dd>
              <template v-if="v.queue"><dt>Queue</dt><dd><RouterLink class="in mono" :to="queue">{{ v.queue }}</RouterLink></dd></template>
              <template v-if="v.partition"><dt>Partition</dt><dd><RouterLink class="in mono" :to="{ path: queue, query: { tab: 'messages', mpart: v.partition } }" title="Its messages">{{ v.partition }}</RouterLink></dd></template>
              <template v-if="v.group"><dt>Group</dt><dd :class="{ mono: groupWord(v.group) === v.group }">{{ groupWord(v.group) }}</dd></template>
              <template v-if="v.worker"><dt>Worker</dt><dd class="mono">{{ v.worker }}</dd></template>
              <template v-if="v.others.length"><dt>Also as</dt><dd><span v-for="n in v.others.slice(0, 8)" :key="n" class="d-row"><RouterLink class="in mono" :to="to(n)">{{ n }}</RouterLink></span><span v-if="v.others.length > 8" class="ink3">and {{ whole(v.others.length - 8) }} more</span></dd></template>
            </dl>
          </div>
        </div>
        <div v-if="has" class="d-pay">
          <div class="d-pay-h"><p>Its data<span class="n">{{ size }}</span></p><span class="grow" /><button class="link" type="button" @click="copyText(jsonText(v.data), 'Copied its data')">Copy</button></div>
          <QJson :value="v.data" label="Its data" />
        </div>
      </template>
    </div>
    <template v-if="message" #foot><RouterLink class="btn second" :to="message">Open the message</RouterLink></template>
  </QDetail>
</template>
