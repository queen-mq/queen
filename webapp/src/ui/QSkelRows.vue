<script setup>
// A list that is still being read: its rows, in its own columns. `cols` says
// what stands in each column, the row's class gives them their widths:
//   a number     a bar that wide, in px
//   '60%'        a bar that share of its column; rows differ a little, so a
//                column of names does not read as a table of equal bars
//   { r: 40 }    the same, on the right, as numbers are
//   { c: 11 }    a disc (a ring, a mark)
//   null         nothing
// and { w: …, cls: 'c-more' } also gives the cell its column's class, so a
// column that goes when the list is narrow goes here too.
defineProps({
  rows: { type: Number, default: 8 },
  cols: { type: Array, required: true },
  line: { type: String, default: '' },     // the row's own class
  call: { type: String, default: '' },     // what is read, said when it takes long
  bare: { type: Boolean, default: false }, // rows with no line between them
})
const VARY = [1, .72, .88, .6, .94, .78, .66, .84]
function bar(c, i) {
  if (c == null) return null
  if (typeof c !== 'object') return style(c, i, false)
  if (c.c) return { width: `${c.c}px`, height: `${c.c}px`, borderRadius: '50%' }
  if (c.r != null) return style(c.r, i, true)
  return c.w == null ? null : style(c.w, i, false)
}
function style(v, i, right) {
  if (typeof v === 'string' && v.endsWith('%') && v !== '100%') return { width: `${Math.round(parseFloat(v) * VARY[i % VARY.length])}%` }
  return { width: typeof v === 'number' ? `${right ? Math.round(v * (i % 3 === 1 ? .7 : 1)) : v}px` : v }
}
const cls = (c) => [c && typeof c === 'object' ? c.cls : '', { r: c && typeof c === 'object' && c.r != null }]
</script>

<template>
  <div class="sk-rows" aria-hidden="true">
    <div v-for="i in rows" :key="i" class="line" :class="[line, { bare }]">
      <span v-for="(c, k) in cols" :key="k" :class="cls(c)"><span v-if="bar(c, i)" class="sk" :style="{ height: '10px', ...bar(c, i) }" /></span>
    </div>
  </div>
  <p v-if="call" class="sk-slow" role="status"><span class="vh">Loading.</span><span class="late">Still reading <span class="mono">{{ call }}</span></span></p>
</template>

<style>
.sk-rows { display: contents; }
.sk-rows > .line { pointer-events: none; }
/* a read that takes longer than 3 s says what it is waiting for, under its
   rows, or over the last one when there are more rows than fit */
.sk-slow { position: sticky; bottom: -8px; font-size: var(--t-label); color: var(--ink3); }
.sk-slow .mono { font-size: inherit; overflow-wrap: anywhere; }
.sk-slow .late { display: block; padding: 12px var(--pad) 20px; background: var(--card); animation: sk-show 0s 3s both; }
@media (prefers-reduced-motion: reduce) { .sk-slow .late { animation-delay: 3s !important; } }
/* where the cards stack it takes no room, or what is under the list would
   move once it is read: it stands on the last row instead */
@media (max-width: 1179.98px) {
  .sk-slow { position: static; height: 0; }
  .sk-slow .late { position: relative; padding: 14px var(--pad) 12px; transform: translateY(-100%); }
}
</style>
