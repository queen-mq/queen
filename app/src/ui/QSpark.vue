<script setup>
// The chart's line, small: the shape of an hour, no axes. It fills its place's
// width.
import { computed } from 'vue'
import { sparkPath } from './chartMath'

const props = defineProps({
  values: { type: Array, default: () => [] },  // numbers, oldest first; null is a gap
  height: { type: Number, default: 20 },
  top: { type: Number, default: 0 },           // a fixed top, else the highest value
  label: { type: String, default: '' },        // what it shows; with none it is decoration
})
const W = 1000
const d = computed(() => sparkPath(props.values, W, props.height - 1, { top: props.top }))
</script>

<template>
  <span class="spark" :role="label ? 'img' : undefined" :aria-label="label || undefined" :aria-hidden="label ? undefined : 'true'">
    <svg class="plot" aria-hidden="true" :viewBox="`0 0 ${W} ${height}`" preserveAspectRatio="none" :style="{ height: `${height}px` }"><path v-if="d" :d="d" /></svg>
  </span>
</template>

<style scoped>
.spark { display: block; min-width: 0; }
</style>
