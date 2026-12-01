<script setup>
// One cell of a table whose columns its page says (grid.js):
//   { text, title?, dim?, bold?, strong?, mark?, level?, tick? }
// `dim` is nothing to see, `bold` stands out, `strong` is worth a look, `mark`
// is a red ring: it needs you. In a column of shares, `level` is 0..1, and
// `tick` is where a limit stands on it.
import QRing from './QRing.vue'

defineProps({
  col: { type: Object, required: true },
  cell: { type: Object, default: () => ({ text: '–', dim: true }) },
  first: { type: Boolean, default: false },   // the number the list is about: a step bolder
})
const part = (v) => `${Math.max(0, Math.min(1, v || 0)) * 100}%`
</script>

<template>
  <span v-if="col.level" class="share" :class="{ 'c-wide': !col.n }" role="cell" :title="cell.title || undefined">
    <span v-if="cell.level != null" class="level" aria-hidden="true"><i :style="{ width: part(cell.level) }" /><b v-if="cell.tick != null" :style="{ left: part(cell.tick) }" /></span>
    <span v-else class="grow" />
    <span class="pc" :class="cell.mark || cell.strong ? 'ink' : { ink3: cell.dim }"><QRing v-if="cell.mark" class="mark" />{{ cell.text }}</span>
  </span>
  <span v-else :class="[cell.dim ? 'ink3' : cell.mark || cell.strong ? 'ink' : 'ink2', { strong: (first || cell.bold) && !cell.dim, r: !col.left, ell: col.left, 'c-wide': !col.n }]" role="cell" :title="cell.title || undefined"><QRing v-if="cell.mark" class="mark" />{{ cell.text }}</span>
</template>
