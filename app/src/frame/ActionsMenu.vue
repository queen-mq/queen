<script setup>
// Actions: what you can do from anywhere. A choice goes to the page where it is
// done, and opens it there. Only what your role allows; with nothing, no button.
import { computed, ref } from 'vue'
import QIcon from '@/ui/QIcon.vue'
import QMenu from '@/ui/QMenu.vue'
import { useFrame } from './useFrame'
import { ACTIONS } from './sections'

defineProps({
  tile: { type: Boolean, default: false },   // in the rail: a tile, its menu beside it
  icon: { type: Boolean, default: false },   // trial 12-02: in the top bar, an icon button (a bolt) whose menu opens under it
})
const frame = useFrame()
const open = ref(false)
const list = computed(() => ACTIONS.filter((a) => a.can.some((c) => frame.can(c))))
</script>

<template>
  <QMenu v-if="list.length" v-model:open="open" :side="tile ? 'right-end' : icon ? 'bottom-end' : 'bottom-start'" :width="268" label="Actions">
    <template #trigger="{ toggle, attrs }">
      <button v-if="tile" class="tile" type="button" v-bind="attrs" @click="toggle"><QIcon name="plus" /><span class="nm">Actions</span></button>
      <button v-else-if="icon" class="iconbtn acts-i" type="button" v-bind="attrs" aria-label="Actions" title="Actions" @click="toggle"><QIcon name="actions" /></button>
      <button v-else class="acts" type="button" v-bind="attrs" @click="toggle">
        <QIcon name="plus" /><span class="nm">Actions</span><QIcon :name="open ? 'up' : 'down'" sm />
      </button>
    </template>
    <RouterLink v-for="a in list" :key="a.id" :to="a.to" class="go" role="menuitem">
      <QIcon :name="a.id" />
      <span class="tx"><span class="t">{{ a.label }}</span><span class="w">{{ a.where }}</span></span>
      <QIcon name="to" sm />
    </RouterLink>
  </QMenu>
</template>

<style>
.acts { width: 100%; height: 40px; display: flex; align-items: center; gap: 12px; padding: 0 8px 0 6px; border-radius: var(--inner); background: var(--tile); color: var(--ink2); font-size: var(--t-sec); font-weight: 500; }
.acts:hover, .acts[aria-expanded='true'] { background: var(--tile-hover); color: var(--ink); }
.acts:focus-visible { outline: none; box-shadow: inset 0 0 0 2px var(--ink3); }
.acts .nm { flex: 1 1 0; text-align: left; }
.acts > .ico.sm { margin-right: -3px; }
.go { display: flex; align-items: center; gap: 12px; min-height: 50px; padding: 0 12px 0 8px; border-radius: var(--inner); color: var(--ink2); }
.go:hover { background: var(--hover); color: var(--ink); }
.go:focus-visible { outline: none; box-shadow: inset 0 0 0 2px var(--ink3); }
.go .tx { flex: 1 1 0; min-width: 0; display: grid; gap: 1px; }
.go .t { font-size: var(--t-sec); font-weight: 500; line-height: 19px; color: var(--ink); }
.go .w { font-size: var(--t-label); line-height: 16px; color: var(--ink3); }
.go > .ico.sm { color: var(--ink3); }
</style>
