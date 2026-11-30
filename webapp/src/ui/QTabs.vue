<script setup>
// A card's tabs: places with their own address, so each can be opened in a
// new window, kept and shared. The one you are on has the yellow line. With
// no room they scroll sideways, and the one you are on is always in view.
import { nextTick, onBeforeUnmount, onMounted, ref, watch } from 'vue'
import QRing from './QRing.vue'

const props = defineProps({
  tabs: { type: Array, required: true },   // [{ id, label, to, n?, ring?, title? }]
  current: { type: String, required: true },
  label: { type: String, required: true },
})
const box = ref(null)

function reveal() {
  const el = box.value
  const on = el?.querySelector('[aria-current]')
  if (!on) return
  const left = on.offsetLeft - 16
  const right = on.offsetLeft + on.offsetWidth + 16
  if (left < el.scrollLeft) el.scrollLeft = left
  else if (right > el.scrollLeft + el.clientWidth) el.scrollLeft = right - el.clientWidth
}
let watcher = null
onMounted(() => {
  watcher = new ResizeObserver(reveal)
  watcher.observe(box.value)
  document.fonts?.ready?.then(reveal)
})
onBeforeUnmount(() => watcher?.disconnect())
watch(() => [props.current, props.tabs.map((t) => t.n).join()], () => nextTick(reveal))
</script>

<template>
  <nav ref="box" class="tabs" :class="{ many: tabs.length > 5 }" :aria-label="label">
    <RouterLink v-for="t in tabs" :key="t.id" class="tab" :to="t.to" :aria-current="t.id === current ? 'page' : undefined" :title="t.title || undefined" draggable="false">
      <QRing v-if="t.ring" />{{ t.label }}<span v-if="t.n != null && t.n !== ''" class="n">{{ t.n }}</span>
    </RouterLink>
  </nav>
</template>

<style scoped>
.tabs { flex: none; position: relative; display: flex; gap: 28px; height: 58px; padding: 0 var(--pad); box-shadow: inset 0 -1px var(--line); overflow: auto hidden; scrollbar-width: none; }
.tabs::-webkit-scrollbar { display: none; }
.tab { position: relative; flex: none; display: flex; align-items: center; padding: 8px 0 0; font-size: var(--t-sec); font-weight: 500; color: var(--ink3); white-space: nowrap; }
.tab:hover, .tab[aria-current] { color: var(--ink); }
.tab[aria-current]::after { content: ''; position: absolute; left: 0; right: 0; bottom: 0; height: 2px; background: var(--yellow); }
.tab:focus-visible { outline: none; box-shadow: inset 0 0 0 2px var(--ink3); border-radius: var(--inner); }
.tab .n { margin-left: 7px; color: var(--ink3); font-weight: 400; font-variant-numeric: tabular-nums; }
.tab .ring { margin-right: 7px; }
@media (max-height: 863px) and (min-width: 1180px) {
  .tabs { height: 50px; }
  .tab { padding-top: 4px; }
}
@media (max-width: 1435px) { .tabs { gap: 20px; } }
/* six tabs: their counts fit from 1366 px beside the sidebar */
@media (min-width: 1180px) and (max-width: 1365px) { .tabs.many .n { display: none; } }
@media (max-width: 719.98px) {
  .tabs { height: 50px; gap: 22px; }
  .tab { padding-top: 2px; font-size: 14.5px; }
}
</style>
