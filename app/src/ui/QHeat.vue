<script setup>
// One row of cells, each as strong as its number (heat.js). Point at one, or
// touch it, and `at` says which: its place is said by whoever draws the row.
import { computed, ref } from 'vue'
import { cellAt, heatPaths } from './heat'

const props = defineProps({
  values: { type: Array, required: true },   // a number each; null is not known
  most: { type: Number, required: true },    // the strongest cell of every row
})
const emit = defineEmits(['at'])
const box = ref(null)
const paths = computed(() => heatPaths(props.values, props.most))
let last = null
function tell(i) { if (i !== last) { last = i; emit('at', i) } }
function point(e) {
  const r = box.value.getBoundingClientRect()
  tell(cellAt((e.clientX - r.left) / r.width, props.values.length))
}
</script>

<template>
  <svg ref="box" class="heat" :viewBox="`0 0 ${values.length || 1} 1`" preserveAspectRatio="none" aria-hidden="true" @pointermove="point" @pointerdown="point" @pointerleave="tell(null)">
    <path v-for="p in paths" :key="p.step" :class="`h${p.step}`" :d="p.d" />
  </svg>
</template>

<style>
.heat { display: block; width: 100%; height: 18px; }
.heat .h0 { fill: var(--track); }
.heat .h1, .heat-key .h1 { fill: color-mix(in srgb, var(--ink) 26%, var(--card)); background: color-mix(in srgb, var(--ink) 26%, var(--card)); }
.heat .h2, .heat-key .h2 { fill: color-mix(in srgb, var(--ink) 42%, var(--card)); background: color-mix(in srgb, var(--ink) 42%, var(--card)); }
.heat .h3, .heat-key .h3 { fill: color-mix(in srgb, var(--ink) 58%, var(--card)); background: color-mix(in srgb, var(--ink) 58%, var(--card)); }
.heat .h4, .heat-key .h4 { fill: color-mix(in srgb, var(--ink) 76%, var(--card)); background: color-mix(in srgb, var(--ink) 76%, var(--card)); }
.heat .h5, .heat-key .h5 { fill: var(--ink); background: var(--ink); }
/* what the shades mean */
.heat-key { display: inline-flex; align-items: center; gap: 2px; margin: 0 7px; }
.heat-key i { width: 11px; height: 11px; background: var(--track); }
</style>
