<script setup>
// The rows of Workload: a namespace, a task or a queue each, with the columns
// of the tab. They stay in the order they were first read in, the busiest
// first; a column sorts them once. A row opens its detail beside the list.
import { computed, ref, watch } from 'vue'
import { isPhone } from '@/frame/useLayout'
import { inOrder } from '@/console/workload/workloadViews'
import QCell from '@/ui/QCell.vue'
import QMid from '@/ui/QMid.vue'
import QMore from '@/ui/QMore.vue'
import QRing from '@/ui/QRing.vue'
import QSkelRows from '@/ui/QSkelRows.vue'
import { colClass, gridOf, skelOf } from '@/ui/grid'
import { useMore } from '@/ui/rows'
import { cellOf, columnsOf, mostOf, smallOf } from './workRows'

const props = defineProps({
  w: { type: Object, required: true },       // useWorkloadPage()
  tab: { type: String, required: true },
  sort: { type: Object, required: true },    // useWorkSort()
  open: { type: Object, required: true },    // useOpen()
  compared: { type: Boolean, default: true },
  level: { type: String, required: true },   // what a row will be, while the first read is on its way
  call: { type: String, required: true },
})
const w = props.w
const loaded = computed(() => !!w.payload.value)
const levelNow = computed(() => (loaded.value ? w.shownScope.value.level : props.level))
const columns = computed(() => columnsOf({
  tab: props.tab, level: levelNow.value, measure: w.measureNow.value, compared: props.compared, kafka: w.fetchSeen.value,
}))

const byKey = computed(() => new Map(w.rows.value.map((r) => [r.key, r])))
const ordered = computed(() => inOrder(w.table.value, props.sort.keys.value))
const more = useMore(ordered, () => `${w.shownAt.value.sig}|${props.tab}`)
const most = computed(() => mostOf(w.rows.value))
const cells = computed(() => more.shown.value.map((t) => {
  const r = byKey.value.get(t.key)
  const trend = props.tab === 'work' ? w.trendOf(t.key) : null
  const o = { seconds: w.seconds.value, trend, most: most.value, measure: w.measureNow.value }
  return {
    key: `${r.level === 'queue' ? 'q' : 'g'}:${t.key}`, name: t.name, words: !t.mono,
    ...(isPhone.value ? { small: smallOf(props.tab, t, r, o) } : { cells: columns.value.slice(1).map((c) => ({ col: c, cell: cellOf(c.key, t, r, o) })) }),
  }
}))
watch(() => props.open.key.value, (k) => { if (k) more.reach(ordered.value.findIndex((t) => t.key === k.slice(2))) }, { immediate: true })

const box = ref(null)
watch([() => w.shownAt.value.sig, () => props.tab], () => { if (box.value) box.value.scrollTop = 0 })
const ariaSort = (key) => ({ asc: 'ascending', desc: 'descending' })[props.sort.dir(key)] || 'none'
</script>

<template>
  <div v-if="!loaded" class="list-s" aria-busy="true" :style="gridOf(columns, 52)">
    <p v-if="!isPhone" class="lab cols"><span v-for="(c, i) in columns" :key="c.key" :class="colClass(c, i)">{{ c.label }}</span></p>
    <QSkelRows v-if="isPhone" :rows="8" line="small-row" :cols="['54%', { r: 54 }, '40%', { r: 34 }]" :call="call" />
    <QSkelRows v-else :rows="12" line="cols" :cols="skelOf(columns)" :call="call" />
  </div>
  <p v-else-if="!cells.length" class="none">{{ levelNow === 'queue' ? 'No queue here.' : 'There are no queues yet.' }}</p>
  <div v-else ref="box" class="list-s scroll" :class="{ dim: w.stale.value }" :style="gridOf(columns, 52)" :role="isPhone ? undefined : 'table'" aria-label="The work, a row each" tabindex="-1" :aria-busy="w.stale.value">
    <template v-if="isPhone">
      <button v-for="c in cells" :key="c.key" class="line small-row" type="button" :data-key="c.key" :aria-current="open.is(c.key)" aria-haspopup="dialog" @click="open.toggle(c.key)">
        <span v-if="c.words" class="name words">{{ c.name }}</span><QMid v-else class="name" :text="c.name" />
        <span class="r" :class="c.small.dim ? 'ink3' : c.small.mark ? 'ink' : 'ink2'"><QRing v-if="c.small.mark" class="mark" />{{ c.small.main }}</span>
        <span class="small-sub ink3">{{ c.small.sub }}</span><span class="r ink2">{{ c.small.side }}</span>
      </button>
    </template>
    <template v-else>
      <div class="lab cols" role="row">
        <span v-for="(c, i) in columns" :key="c.key" role="columnheader" :class="colClass(c, i)" :aria-sort="ariaSort(c.key)">
          <button class="sort-by" :class="{ on: sort.dir(c.key) }" type="button" :title="c.title || undefined" @click="sort.by(c.key)">{{ c.label }}<span v-if="sort.dir(c.key)" aria-hidden="true">{{ sort.dir(c.key) === 'desc' ? '↓' : '↑' }}</span></button>
        </span>
      </div>
      <div v-for="row in cells" :key="row.key" class="line click cols wo" role="row" :data-key="row.key" :aria-current="open.is(row.key)" @click="open.toggle(row.key)">
        <span role="rowheader"><button class="open" :class="{ words: row.words }" type="button" :aria-expanded="open.is(row.key)"><template v-if="row.words">{{ row.name }}</template><QMid v-else :text="row.name" /></button></span>
        <QCell v-for="x in row.cells" :key="x.col.key" :col="x.col" :cell="x.cell" :first="x.col.key === w.measureNow.value" />
      </div>
    </template>
    <QMore :more="more" :noun="levelNow === 'queue' ? 'queues' : `${levelNow}s`" />
  </div>
</template>

<style>
/* what was read for another choice, until the one just made is read */
</style>
