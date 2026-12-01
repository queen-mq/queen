<script setup>
// A JSON value, printed to be read: two spaces, the keys in ink, a list of
// plain values on one line. Text that is not JSON shows as it came, and so
// does anything too long to colour.
import { computed } from 'vue'
import { printJson } from './printJson'

const props = defineProps({
  value: { type: null, default: undefined },   // any JSON value
  text: { type: String, default: null },       // or text, printed when it is JSON
  max: { type: Number, default: 200_000 },     // past this many characters, plain
  label: { type: String, default: 'Value' },
})

const parts = computed(() => {
  if (props.text == null) return printJson(props.value, props.max)
  try {
    const v = JSON.parse(props.text)
    if (v !== null && typeof v === 'object') return printJson(v, props.max)
  } catch { /* not JSON: as it came */ }
  return [{ t: props.text }]
})
</script>

<template>
  <pre class="code scroll" tabindex="0" :aria-label="label"><template v-for="(p, i) in parts" :key="i"><b v-if="p.k">{{ p.t }}</b><template v-else>{{ p.t }}</template></template></pre>
</template>

<style scoped>
.code { position: relative; overflow: auto; }
.code:focus-visible { outline: none; box-shadow: inset 0 0 0 2px var(--ink3); }
</style>
