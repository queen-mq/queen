<script setup>
// Queues: six lists, as tabs (?view=): the queues, every consumer group, the
// workers that report themselves, the newest messages of every queue, the
// dead letters by cause, and the ephemeral queues. Each has its own header.
import { ref, watch } from 'vue'
import { useRoute } from 'vue-router'
import DeadTab from './DeadTab.vue'
import EphemeralTab from './EphemeralTab.vue'
import GroupsTab from './GroupsTab.vue'
import ListTab from './ListTab.vue'
import MessagesTab from './MessagesTab.vue'
import WorkersTab from './WorkersTab.vue'
import { viewOf } from './tabs'

const TABS = { queues: ListTab, groups: GroupsTab, workers: WorkersTab, messages: MessagesTab, dlq: DeadTab, ephemeral: EphemeralTab }
const route = useRoute()
// On the way to another page the address is already that page's: the tab
// here stays the one it was.
const view = ref(viewOf(route.query))
watch(() => route.query, (query) => { if (route.path === '/queues') view.value = viewOf(query) })
</script>

<template>
  <component :is="TABS[view]" :key="view" />
</template>
