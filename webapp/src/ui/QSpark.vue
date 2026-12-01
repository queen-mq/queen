<script setup>
// The chart's line, small: the shape of an hour, no axes. With `dot` its last
// point is marked, as now is on a chart. It fills its place's width.
import { computed } from 'vue'
import { sparkPath } from './chartMath'

const props = defineProps({
  values: { type: Array, default: () => [] },  // numbers, oldest first; null is a gap
  height: { type: Number, default: 20 },
  top: { type: Number, default: 0 },           // a fixed top, else the highest value
  room: { type: Number, default: 1.08 },       // space over the highest value
  dot: { type: Boolean, default: false },
  label: { type: String, default: '' },        // what it shows; with none it is decoration
})
const W = 1000
const d = computed(() => sparkPath(props.values, W, props.height - 1, { top: props.top, room: props.room }))
const last = computed(() => {
  const vs = props.values
  const v = vs[vs.length - 1]
  if (!props.dot || vs.length < 2 || !Number.isFinite(v)) return null
  const max = props.top || Math.max(0, ...vs.filter((x) => Number.isFinite(x))) * props.room || 1
  return ((props.height - 1) * (1 - Math.max(0, Math.min(v, max)) / max) / props.height) * 100
})
</script>

<template>
  <span class="spark" :role="label ? 'img' : undefined" :aria-label="label || undefined" :aria-hidden="label ? undefined : 'true'">
    <svg class="plot" aria-hidden="true" :viewBox="`0 0 ${W} ${height}`" preserveAspectRatio="none" :style="{ height: `${height}px` }"><path v-if="d" :d="d" /></svg>
    <i v-if="last !== null" class="spark-now" :style="{ top: `${last}%` }" />
  </span>
</template>

<style scoped>
.spark { position: relative; display: block; min-width: 0; }
.spark-now { position: absolute; right: -4px; width: 8px; height: 8px; margin-top: -4px; border-radius: 50%; background: var(--ink2); box-shadow: 0 0 0 2px var(--card); }
</style>
