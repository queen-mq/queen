<script setup>
// This queue's newest messages, as on Queues; one opens beside the list.
import MessageDetail from '@/pages/messages/MessageDetail.vue'
import MessageList from '@/pages/messages/MessageList.vue'
import { useMessages } from '@/pages/messages/useMessages'
import QBoard from '@/ui/QBoard.vue'
import QTabs from '@/ui/QTabs.vue'
import QueueSide from './QueueSide.vue'

const props = defineProps({
  q: { type: Object, required: true },
  name: { type: String, required: true },
  tabs: { type: Array, required: true },
})
const emit = defineEmits(['copy'])
const m = useMessages(props.name)
defineExpose({ pushed: m.pushed })
</script>

<template>
  <QBoard shape="list">
    <section class="card b-main ml-card" :aria-label="`Messages of ${name}`">
      <QTabs :tabs="tabs" current="messages" label="Parts of this queue" />
      <MessageList :m="m" here />
    </section>
    <QueueSide :q="q" :name="name" />
    <MessageDetail v-if="m.pick.value" here :pick="m.pick.value" :row="m.row.value" @close="m.open.close()" @copy="emit('copy', $event)" @changed="m.again(); q.refresh(true)" />
  </QBoard>
</template>
