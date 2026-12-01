<script setup>
// Where a list or a chart would be, when there is none: what is so, why, and
// the one thing to do. `failed` is a read that failed: a red ring, what the
// broker said, and Try again.
import QRing from './QRing.vue'

defineProps({
  title: { type: String, required: true },
  failed: { type: Boolean, default: false },
  retry: { type: Function, default: null },
  busy: { type: Boolean, default: false },
})
</script>

<template>
  <div class="q-state" :role="failed ? 'alert' : undefined">
    <p class="t-body q-state-t"><QRing v-if="failed" /><span>{{ title }}</span></p>
    <p v-if="$slots.default" class="t-sec"><slot /></p>
    <div v-if="retry || $slots.act" class="q-state-a">
      <button v-if="retry" class="btn second" type="button" :disabled="busy" @click="retry">{{ busy ? 'Trying…' : 'Try again' }}</button>
      <slot name="act" />
    </div>
  </div>
</template>

<style scoped>
.q-state { padding: 18px var(--pad) 22px; max-width: 640px; }
.q-state-t { display: flex; gap: 9px; color: var(--ink); overflow-wrap: anywhere; }
.q-state-t .ring { margin-top: 6px; }
.q-state .t-sec { margin-top: 4px; overflow-wrap: anywhere; }
.q-state-a { display: flex; flex-wrap: wrap; gap: 8px; margin-top: 14px; }
</style>
