<script setup>
// How something is: a red ring needs you, a grey one is fine. Never alone:
// words beside it say the same thing.
defineProps({ grey: { type: Boolean, default: false } })
</script>

<template>
  <svg class="ring" :class="{ grey }" viewBox="0 0 12 12" aria-hidden="true"><circle cx="6" cy="6" r="4.1" /></svg>
</template>
