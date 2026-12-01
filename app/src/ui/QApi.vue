<script setup>
// The HTTP call behind what is on screen. A press copies all of it, also the
// part there is no room for.
import { copyText } from './copy'

const props = defineProps({
  call: { type: String, required: true },   // "GET /api/v1/messages"
  full: { type: String, default: '' },      // with its query, when that is longer
})
</script>

<template>
  <button class="api" type="button" :title="`${full || call}\nPress to copy it`" @click="copyText(props.full || props.call, 'Copied the call')">{{ call }}</button>
</template>

<style>
button.api { border-radius: 4px; text-align: left; }
button.api:hover { color: var(--ink); }
button.api:focus-visible { outline: none; box-shadow: 0 0 0 2px var(--ink3); }
</style>
