<script setup>
// The activity of every row, over the window: a cell for each minute (or
// hour), the stronger the more was delivered. It is the one view of all of
// them at once, which charts cannot be. Point at a cell to read it; a row
// opens its detail.
import { computed, ref } from 'vue'
import { stamp } from '@/console/useWindow'
import QHeat from '@/ui/QHeat.vue'
import QMid from '@/ui/QMid.vue'
import QMore from '@/ui/QMore.vue'
import QSkelRows from '@/ui/QSkelRows.vue'
import { whole } from '@/ui/numbers'
import { useMore } from '@/ui/rows'

const props = defineProps({
  w: { type: Object, required: true },
  win: { type: Object, required: true },
  open: { type: Object, required: true },
  call: { type: String, required: true },
})
const map = computed(() => props.w.map.value)
const level = computed(() => props.w.shownScope.value.level)
const known = computed(() => props.w.recorded.value?.whole ?? -Infinity)
// A queue writes a row only for a minute in which something happened: with
// none it is 0, and before the history begins it is not known.
const rows = computed(() => map.value.rows.map((r) => ({
  key: `${level.value === 'queue' ? 'q' : 'g'}:${r.key}`, name: r.name, mono: r.mono,
  values: r.cells.map((c, i) => (c.v ?? (map.value.times[i] + map.value.width <= known.value ? null : 0))),
})))
const more = useMore(rows, () => props.w.shownAt.value.sig)
const per = computed(() => {
  const m = props.w.bucketMinutes.value
  return m === 1 ? 'a minute' : m === 60 ? 'an hour' : m % 60 === 0 ? `every ${m / 60} hours` : `every ${m} minutes`
})
const withDay = computed(() => props.win.to - props.win.from >= 86_400_000)

const at = ref(null) // { name, mono, i, v }
function point(row, i) { at.value = i === null ? null : { name: row.name, mono: row.mono, time: stamp(map.value.times[i], withDay.value), v: row.values[i] } }
const idle = computed(() => {
  const names = map.value.idle
  if (!names.length) return ''
  const word = `${level.value}${names.length === 1 ? '' : 's'}`
  return names.length <= 4 ? `Nothing delivered in ${names.join(', ')}.` : `Nothing delivered in ${whole(names.length)} more ${word}.`
})
</script>

<template>
  <div v-if="!w.payload.value" class="list-s" aria-busy="true"><QSkelRows :rows="9" line="wm" bare :cols="['64%', '100%']" :call="call" /></div>
  <p v-else-if="!rows.length" class="none">Nothing was delivered in this time.</p>
  <template v-else>
    <p class="wm-say" :class="{ dim: w.stale.value }">
      <template v-if="at"><span :class="{ mono: at.mono }" class="ink ell">{{ at.name }}</span><span>{{ at.time }}</span><span class="ink">{{ at.v === null ? 'not recorded' : `${whole(at.v)} delivered` }}</span></template>
      <template v-else><span>Delivered {{ per }}</span><span class="nowrap">none<span class="heat-key" aria-hidden="true"><i /><i class="h1" /><i class="h2" /><i class="h3" /><i class="h4" /><i class="h5" /></span>{{ whole(map.max) }}</span></template>
    </p>
    <div class="list-s scroll" :class="{ dim: w.stale.value }" tabindex="-1">
      <p class="lab wm" aria-hidden="true"><span /><span class="wm-ax"><span>{{ win.axis[0] }}</span><span>{{ win.axis[1] }}</span><span>{{ win.axis[2] }}</span></span></p>
      <button v-for="r in more.shown.value" :key="r.key" class="line bare wm" type="button" :data-key="r.key" :aria-current="open.is(r.key)" @click="open.toggle(r.key)">
        <QMid v-if="r.mono" class="name" :text="r.name" /><span v-else class="name words">{{ r.name }}</span>
        <QHeat :values="r.values" :most="map.max" @at="(i) => point(r, i)" />
      </button>
      <p v-if="idle" class="none wm-idle">{{ idle }}</p>
      <QMore :more="more" noun="rows" />
    </div>
  </template>
</template>

<style>
.wm { grid-template-columns: minmax(96px, 22%) minmax(0, 1fr); }
.line.wm { min-height: 30px; }
.lab.wm > * { overflow: visible; }
.wm-ax { display: flex; justify-content: space-between; font-variant-numeric: tabular-nums; }
.wm-say { flex: none; display: flex; align-items: center; justify-content: space-between; gap: 4px 16px; min-height: 30px; padding: 0 var(--pad); font-size: var(--t-sec); color: var(--ink3); white-space: nowrap; font-variant-numeric: tabular-nums; }
.wm-say .mono { font-size: inherit; }
.wm-idle { padding-top: 10px; color: var(--ink3); }
@media (max-width: 719.98px) {
  .wm { grid-template-columns: minmax(0, 1fr); row-gap: 6px; }
  .line.wm { min-height: 58px; align-content: center; }
  .lab.wm > span:first-child { display: none; }
}
</style>
