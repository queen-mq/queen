<script setup>
// The frame's left side, in two widths. Under the word it is a few blocks.
//   1280 px and up: the nine pages, Actions, the six system numbers, and you
//   with the cluster you are on.
//   720 to 1279 px, the rail: the pages in one column, as many of the system
//   numbers as fit whole, then Actions and Menu, whose panel holds the six
//   numbers, then you and the cluster.
import { computed, ref } from 'vue'
import word from '@/assets/queenmq-wordmark.svg?raw'
import sun from '@/assets/queenmq-sunflower.svg?raw'
import QIcon from '@/ui/QIcon.vue'
import QMenu from '@/ui/QMenu.vue'
import { hasSidebar } from './useLayout'
import { useFrame } from './useFrame'
import NavTiles from './NavTiles.vue'
import SystemNumbers from './SystemNumbers.vue'
import ActionsMenu from './ActionsMenu.vue'
import YouMenu from './YouMenu.vue'

const frame = useFrame()
const system = ref(false)
const needs = computed(() => frame.system.value.some((s) => s.tone))
</script>

<template>
  <aside v-if="hasSidebar" class="side">
    <RouterLink to="/" class="side-home" aria-label="QueenMQ: overview" draggable="false"><span class="sun side-sun" v-html="sun" /><span class="side-word" v-html="word" /></RouterLink>
    <nav class="side-pages" aria-label="Pages"><NavTiles /></nav>
    <div class="side-acts"><ActionsMenu /></div>
    <div v-if="frame.system.value.length" class="side-sys"><SystemNumbers /></div>
    <div class="side-you"><YouMenu /></div>
  </aside>

  <aside v-else class="side rail">
    <RouterLink to="/" class="side-home" aria-label="QueenMQ: overview" draggable="false"><span class="sun rail-sun" v-html="sun" /></RouterLink>
    <nav class="side-pages scroll" aria-label="Pages"><NavTiles /></nav>
    <div class="rail-sys"><SystemNumbers /></div>
    <div class="rail-end">
      <ActionsMenu tile />
      <QMenu v-model:open="system" side="right-end" :width="232" label="Menu" role="dialog">
        <template #trigger="{ toggle, attrs }">
          <button class="tile" type="button" v-bind="attrs" :title="frame.cluster.value.name" @click="toggle">
            <QIcon name="menu" /><span class="nm">Menu</span><i v-if="needs" class="alarm" aria-hidden="true" />
          </button>
        </template>
        <div class="rail-panel">
          <template v-if="frame.system.value.length"><SystemNumbers /><span class="sep" aria-hidden="true" /></template>
          <YouMenu inline />
        </div>
      </QMenu>
    </div>
  </aside>
</template>

<style scoped>
/* It shares the window's height: the pages' rows go from 58 to 50 px, then the
   system numbers go two at a time, then the pages scroll. */
.side {
  --side-fixed: 350px;   /* everything that is not one of the pages' 5 rows */
  --tile-h: clamp(50px, calc((100dvh - var(--side-fixed)) / 5), 58px);
  position: fixed; inset: 0 auto 0 0; z-index: 12; width: 192px; padding: 0 10px 10px;
  display: flex; flex-direction: column; background: var(--side);
}
@supports (width: round(down, 1.5px, 1px)) {
  .side {
    --tile-h: clamp(50px, round(down, calc((100dvh - var(--side-fixed)) / 5), 1px), 58px);
  }
}
.side-home { flex: none; display: flex; align-items: center; justify-content: center; height: var(--head); border-radius: var(--inner); color: var(--ink); }
.side-home:focus-visible { outline: none; box-shadow: inset 0 0 0 2px var(--ink3); }
/* Its row is as tall as the header, so the pages start at the header's line,
   and its letters stand on the baseline of the page's name: 29 px down. */
.side-word { display: block; }
.side-word :deep(svg) { width: 84px; height: auto; }
/* trial 12-02: the sunflower tile before the word, 2 of the word's x-height (10.2 px), 8 px apart */
.side-sun { width: 20px; height: 20px; margin-right: 8px; }
.rail-sun { width: 28px; height: 28px; }
.side-pages, .rail-end { padding: 4px; border-radius: var(--inner); background: var(--tile); }
.side-pages { position: relative; flex: 0 1 auto; min-height: 0; display: grid; grid-template-columns: repeat(2, minmax(0, 1fr)); overflow-y: auto; scrollbar-width: none; }
.side-pages > :deep(.tile:first-child) { grid-column: 1 / -1; }
/* with one page less (no Cluster), the last one fills its row */
.side-pages > :deep(.tile:last-child:nth-child(even)) { grid-column: 1 / -1; }
.side-acts { flex: none; margin: 14px 0; }
/* both at the bottom; you are as far from the numbers as Actions is from the pages */
.side-sys { flex: none; margin-top: auto; }
.side-you { flex: none; margin-top: 14px; }
.side-acts + .side-you { margin-top: auto; }
.side:not(.rail) > :is(.side-sys, .side-you) { position: relative; }
/* Each step is the tallest window where a row does not fit: a pixel less than
   --side-fixed and 5 rows of 50 px, then 46 px less for each row of numbers
   gone (test/theme.test.js). */
@media (max-height: 599px) { .side-sys :deep(.stat:nth-child(n + 5)) { display: none; } }
@media (max-height: 553px) { .side-sys :deep(.stat:nth-child(n + 3)) { display: none; } }
@media (max-height: 507px) { .side-sys { display: none; } .side-sys + .side-you { margin-top: auto; } }

.rail { --tile-h: clamp(48px, calc((100dvh - 92px) / 11), 58px); width: 88px; padding: 0 8px 8px; }
.rail .side-word { transform: translateY(1.36px); }
.rail .side-word :deep(svg) { width: 60px; }
.rail .side-pages { grid-template-columns: minmax(0, 1fr); align-content: start; }
.rail .side-pages, .rail .rail-end { padding: 2px; }   /* "Connectors" needs 67 px */
/* At the bottom of what is left, as many as fit whole: 46 px each, and the block's 12. */
.rail-sys { flex: 1 1 0; min-height: 0; margin-top: 14px; display: flex; align-items: flex-end; overflow: hidden; container-type: size; }
.rail-sys :deep(.stats) { flex: 1 1 0; grid-template-columns: minmax(0, 1fr); padding: 6px 0; }
@container (max-height: 57px) { .rail-sys :deep(.stats) { display: none; } }
@container (max-height: 103px) { .rail-sys :deep(.stat:nth-child(n + 2)) { display: none; } }
@container (max-height: 149px) { .rail-sys :deep(.stat:nth-child(n + 3)) { display: none; } }
@container (max-height: 195px) { .rail-sys :deep(.stat:nth-child(n + 4)) { display: none; } }
@container (max-height: 241px) { .rail-sys :deep(.stat:nth-child(n + 5)) { display: none; } }
@container (max-height: 287px) { .rail-sys :deep(.stat:nth-child(n + 6)) { display: none; } }
.rail-end { flex: none; display: grid; margin-top: 14px; }
.rail-panel { padding: 5px; display: grid; grid-template-columns: minmax(0, 1fr); gap: 6px; }
.rail-panel .sep { margin: 4px 3px; }
/* on the panel, a fill of its own; labels are too faint there, so they take the second ink */
.rail-panel :deep(:is(.stats, .pick, .you-mark)) { --ink3: var(--ink2); background: var(--hover); }
.rail-panel :deep(.you-in) { padding: 0 5px; }
</style>
