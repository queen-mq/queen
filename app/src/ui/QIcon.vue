<script setup>
// An icon, drawn from icons.js: 20 px, or 14 px with `sm`.
import { ICONS } from './icons'

defineProps({
  name: { type: String, required: true },
  sm: { type: Boolean, default: false },
})
</script>

<template>
  <svg class="ico" :class="{ sm }" viewBox="0 0 24 24" aria-hidden="true" v-html="ICONS[name] || ''" />
</template>
