<script setup>
// The pages, each an icon over its name, on the block they stand on. The one
// you are on is filled, with a yellow bar on the column's edge (FrameSide.vue)
// or the phone's bar. The Overview has a yellow dot while something needs you,
// on every page.
import { computed } from 'vue'
import { useRoute } from 'vue-router'
import QIcon from '@/ui/QIcon.vue'
import { useFrame } from './useFrame'
import { SECTIONS } from './sections'

const props = defineProps({
  only: { type: Array, default: null },        // some of them, in this order
  bar: { type: Boolean, default: false },      // the phone's bar: no fill
})
const frame = useFrame()
const route = useRoute()
const here = computed(() => route.meta?.section || '')
const list = computed(() => {
  const all = SECTIONS.filter((s) => !s.operator || frame.canOperate.value)
  return props.only ? props.only.map((id) => all.find((s) => s.id === id)).filter(Boolean) : all
})
const count = computed(() => frame.attention.value.count)
const title = (s) => (s.key ? `${s.label} (G, then ${s.key})` : `${s.label} (⌘ ,)`)
// trial 12-02: a click with the mouse lets go of the tile, so a key pressed
// afterwards (a screenshot, say) does not draw the keyboard's ring round it
const letGo = (e) => { if (e.detail > 0) e.currentTarget.blur() }
</script>

<template>
  <RouterLink
    v-for="s in list" :key="s.id" :to="s.to" class="tile" :class="{ bar }" :data-page="s.id" :aria-current="here === s.id ? 'page' : undefined" :title="title(s)" draggable="false" @click="letGo"
    :aria-label="s.id === 'overview' && count ? `Overview: ${count} ${count === 1 ? 'thing needs' : 'things need'} you` : undefined"
  >
    <QIcon :name="s.id" />
    <span class="nm">{{ s.label }}</span>
    <i v-if="s.id === 'overview' && count" class="alarm" aria-hidden="true" />
  </RouterLink>
</template>

<style>
.tile {
  position: relative; display: flex; flex-direction: column; align-items: center; justify-content: center; gap: 6px; min-width: 0;
  height: var(--tile-h, 58px); border-radius: 6px; color: var(--ink2);
}
.tile:hover { background: var(--tile-hover); color: var(--ink); }
.tile:focus-visible { outline: none; box-shadow: inset 0 0 0 2px var(--ink3); }
.tile .nm { max-width: 100%; font-size: var(--t-label); font-weight: 500; line-height: 15px; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.tile[aria-current] { background: var(--tile-on); color: var(--ink); }
.tile[aria-current] .ico { color: var(--ink); }   /* the icon in ink: the yellow is its bar */
/* on a phone's bar: a 2 px yellow line on the bar's top edge, over the page you are on */
.tile.bar[aria-current]::before { content: ''; position: absolute; top: 0; left: 28%; right: 28%; height: 2px; border-radius: 0 0 2px 2px; background: var(--yellow); }
.tile .alarm { position: absolute; top: 8px; right: 8px; width: 8px; height: 8px; border-radius: 50%; background: var(--yellow); }
.tile.bar, .tile.bar:hover, .tile.bar[aria-current] { background: none; }
.tile.bar .alarm { top: 7px; right: calc(50% - 18px); }
</style>
