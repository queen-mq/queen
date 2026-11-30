<script setup>
// Numbers in groups, each a label, a value and a note. A row with `to` opens
// its page; its chevron is always there with `chevron`, else on hover. A value
// that is null is still being read; a 0 or "off" is quiet.
import { computed } from 'vue'
import QIcon from './QIcon.vue'
import QRing from './QRing.vue'
import QSkel from './QSkel.vue'

const props = defineProps({
  groups: { type: Array, required: true },   // [[{ label, value, note?, to?, act?, title?, chevron?, needs?, mono?, quiet? }]]
  tight: { type: Boolean, default: false },  // from the top, not spread over the card's height
  solo: { type: Boolean, default: false },   // none has a note: the values take the right edge
  halves: { type: Boolean, default: false }, // on a tablet, two columns: its third group beside the first two, or its second beside the first
})
const QUIET = new Set(['0', 'off', 'none', 'no', '–'])
const shown = computed(() => props.groups.filter((g) => g.length))
const tag = (r) => (r.to ? 'RouterLink' : r.act ? 'button' : 'div')
</script>

<template>
  <div class="kv" :class="{ tight, solo, halves }">
    <div v-for="(g, i) in shown" :key="i" class="grp">
      <component
        :is="tag(r)" v-for="r in g" :key="r.label" class="tr" :class="{ zero: r.quiet ?? (r.value != null && QUIET.has(String(r.value))), only: r.chevron }"
        :to="r.to" :type="r.act ? 'button' : undefined" :title="r.title || undefined" @click="r.act?.()"
      >
        <span class="l">{{ r.label }}</span>
        <span v-if="r.value != null" class="v" :class="{ mono: r.mono }">{{ r.value }}</span>
        <span v-else class="v"><QSkel :w="44" /></span>
        <span class="n"><QRing v-if="r.needs" />{{ r.note || '' }}</span>
        <QIcon v-if="r.to || r.act" name="right" sm class="chev" />
      </component>
    </div>
  </div>
</template>

<style scoped>
.tr:not(.only) .chev { opacity: 0; }
.tr:is(:hover, :focus-visible) .chev { opacity: 1; }
button.tr { width: 100%; text-align: left; }
.v.mono { font-size: inherit; }
.kv.solo .tr { grid-template-columns: minmax(0, 1fr) auto; }
.kv.solo .n { display: none; }
@media (min-width: 720px) and (max-width: 1179.98px) {
  .halves { display: grid; grid-template-columns: repeat(2, minmax(0, 1fr)); align-content: start; gap: 0 48px; padding-bottom: 16px; }
  .halves > .grp:nth-child(3) { grid-column: 2; grid-row: 1 / span 2; border-top: 0; }
  .halves > .grp:nth-child(2):last-child { border-top: 0; }
  .halves .tr { grid-template-columns: minmax(0, 1fr) auto 108px; padding: 6px 0; }
}
</style>
