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
import { hasSidebar, oneColumn } from './useLayout'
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
  <aside v-if="hasSidebar && !oneColumn" class="side">
    <RouterLink to="/" class="side-home" aria-label="QueenMQ: overview" draggable="false"><span class="sun side-sun" v-html="sun" /><span class="side-word" v-html="word" /></RouterLink>
    <nav class="side-pages" aria-label="Pages"><NavTiles /></nav>
    <div class="side-acts"><ActionsMenu /></div>
    <div v-if="frame.system.value.length" class="side-sys"><SystemNumbers /></div>
    <div class="side-you"><YouMenu /></div>
  </aside>

  <!-- trial 12-02, one column: the word sits in the header's first cell, over the
       column; the column starts under the header, on the page's own ground -->
  <RouterLink v-if="!hasSidebar && !oneColumn" to="/" class="corner" aria-label="QueenMQ: overview" draggable="false"><span class="corner-word" v-html="word" /></RouterLink>
  <aside v-if="!hasSidebar || oneColumn" class="side rail">
    <nav class="side-pages scroll" aria-label="Pages"><NavTiles /></nav>
    <div v-if="!oneColumn" class="rail-sys"><SystemNumbers /></div>
    <div v-if="!oneColumn" class="rail-end">
      <ActionsMenu tile />
      <QMenu v-if="!oneColumn" v-model:open="system" side="right-end" :width="232" label="Menu" role="dialog">
        <template #trigger="{ toggle, attrs }">
          <button class="tile" type="button" v-bind="attrs" :title="frame.cluster.value.name" @click="toggle">
            <QIcon name="menu" /><span class="nm">Menu</span><i v-if="needs" class="alarm" aria-hidden="true" />
          </button>
        </template>
        <div class="rail-panel">
          <template v-if="frame.system.value.length && !oneColumn"><SystemNumbers /><span class="sep" aria-hidden="true" /></template>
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

/* trial 12-02, one column: square tiles (68 px, the column's width); the column
   starts under the header, on the page's ground, with one line on its right;
   no block or tile has a ground of its own (the page you are on is its yellow icon) */
.rail {
  --tile-h: 68px; --tile: transparent;
  /* the page you are on: the open row's tone, which shows on every theme (the
     light theme's --tile-on is white, as the column) */
  --tile-on: var(--row-on);
  top: calc(var(--tb, 48px) + 1px); width: 88px; padding: 12px 8px 8px;
  background: var(--bg); box-shadow: inset -1px 0 0 var(--rule);
}
/* the pages' icons a size up (24 px), so a square tile is held by its icon */
.rail :deep(.tile .ico) { width: 24px; height: 24px; }
/* you are here (12-02, her ask): the tile's box, a tone above the pointer's
   (--row-on, see .rail), with the icon and name in the brightest ink; no
   yellow, and no bar on the column's edge */
.rail :deep(.tile[aria-current] .ico) { color: var(--ink); }
/* trial 12-02, B: the pages in groups, apart by space: Overview; what flows
   (Queues, Streams, Connectors); what is kept (Entities, State); how it runs
   (Workload, Cluster); Settings at the bottom of the column */
.side.rail .side-pages { flex: 1 1 auto; display: flex; flex-direction: column; margin-left: -8px; padding-left: 10px; }   /* its box reaches the window's edge; the tiles stay centred in the column */
.rail .side-pages > :deep(.tile) { flex: none; }
.rail :deep([data-page='overview']) { order: 1; }
.rail :deep([data-page='queues']) { order: 2; margin-top: 17px; }
.rail :deep([data-page='streams']) { order: 3; }
.rail :deep([data-page='connectors']) { order: 4; }
.rail :deep([data-page='entities']) { order: 5; margin-top: 17px; }
.rail :deep([data-page='state']) { order: 6; }
.rail :deep([data-page='workload']) { order: 7; margin-top: 17px; }
.rail :deep([data-page='cluster']) { order: 8; }
.rail :deep([data-page='settings']) { order: 9; margin-top: auto; }
/* trial 12-02: a short line where each group starts, centred: as wide as an icon, in the
   column's own line colour, 8 px from the tile above and 8 px from its own (17 px gaps) */
.rail :deep(:is([data-page='queues'], [data-page='entities'], [data-page='workload'], [data-page='settings'])::after) {
  content: ''; position: absolute; top: -9px; left: 50%; width: 24px; height: 1px; margin-left: -12px; background: var(--rule); pointer-events: none;
}
/* the header's first cell: its lines are the cards' (1 px of --rule), so its
   right line is the column's and its bottom line the header's */
.corner {
  position: fixed; top: 0; left: 0; z-index: 13; width: 88px; height: var(--head);
  display: flex; align-items: center; justify-content: center;
  background: var(--bg); box-shadow: 0 1px 0 var(--rule); color: var(--ink);
}
.corner:focus-visible { outline: none; box-shadow: 0 1px 0 var(--rule), inset 0 0 0 2px var(--ink3); }
.corner-word { display: block; }
.corner-word :deep(svg) { display: block; width: 72px; height: auto; }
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
