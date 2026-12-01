<script setup>
// One queue: its name, whether it is all right, and its parts as tabs
// (?tab=). Push and the rest of what you can do are in its header.
import { useRoute } from 'vue-router'
import QueueView from './QueueView.vue'

const route = useRoute()
</script>

<template>
  <!-- another queue is another page: nothing of the last one stays -->
  <QueueView v-if="route.params.queueName" :key="String(route.params.queueName)" :name="String(route.params.queueName)" />
</template>
