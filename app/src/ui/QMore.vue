<script setup>
// The end of a list that has more rows (ui/rows.js useMore).
import { whole } from './numbers'

defineProps({
  more: { type: Object, required: true },
  noun: { type: String, default: '' },       // "queues"
})
</script>

<template>
  <div v-if="more.left.value" class="q-more">
    <button class="btn second" type="button" @click="more.show()">Show {{ whole(Math.min(more.left.value, more.step.value)) }} more</button>
    <span>{{ whole(more.left.value) }} {{ noun }} not shown</span>
  </div>
</template>

<style scoped>
.q-more { display: flex; align-items: center; gap: 14px; margin: 0 var(--pad); padding: 12px 0; border-top: 1px solid var(--line); font-size: var(--t-sec); color: var(--ink3); }
</style>
