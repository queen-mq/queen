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

/* trial 12-02, one column, drawn since 12-03 as the site's rail (her ask: "the
   sidebar as in the new documentation", assets/redesign/homepage): the column
   starts under the top bar and stands on its grey (--bar), so the bar and the
   column are one frame round the page. No line between it and the page but
   light's faint one (--rail-edge, as the bar's --bar-edge). Tiles 58 px high,
   with no ground of their own until the pointer is on one; their names in the
   frame's inks (--bar-ink2, --bar-ink3), as the top bar's */
/* trial 12-07 (her image 6, "border + 22 px"): the column on the page's own
   grey (--bg), closed by the cards' line (--rule) on its right, so only the
   top bar is a frame; its first page level with the page's content: since the
   Overview's verdict has a filled card of its own (12-07), its square's top on
   that card's top, a card's padding (--pad) under the top bar, where the
   column's own line starts too (until then the square's middle was on the
   title's). Each page is an icon in a 40 px square one step above the
   page (--square: her pick of 12-07, "faint fills" without lines: outlines
   made the column heavy), its name 5 px under it; the pointer tints the
   square (--hover over it), the page you are on fills it with the open row's
   grey (--row-on: in light, --tile-on is white, as the column now is).
   Tiles 60 px high: 40 + 5 + the name's 15 */
.rail {
  --tile-h: 60px; --tile: transparent; --ink2: var(--bar-ink2); --ink3: var(--bar-ink3);
  top: calc(var(--tb, 48px) + 1px); width: 88px; padding: var(--pad) 8px var(--pad);
  background: var(--bg);
}
/* its line on the right, a card's padding (--pad, 22 px) short of the top
   bar and of the window's bottom (her ask 12-07: room at both ends), as every
   line on the page, so it starts level with the Overview's first card */
.rail::after { content: ''; position: absolute; top: var(--pad); bottom: var(--pad); right: 0; width: 1px; background: var(--rule); pointer-events: none; }
.rail :deep(.tile) { gap: 5px; }
.rail :deep(:is(.tile, .tile:hover, .tile[aria-current])) { background: none; }
.rail :deep(.tile .ico) { box-sizing: border-box; width: 40px; height: 40px; padding: 9px; border-radius: 8px; background: var(--square); }
.rail :deep(.tile:hover .ico) { box-shadow: inset 0 0 0 20px var(--hover); }
.rail :deep(.tile[aria-current] .ico) { background: var(--row-on); box-shadow: none; }
/* you are here: the docs' rule, a 3 px yellow bar on the column's edge, 30 px
   tall on the middle of the filled square */
.rail :deep(.tile[aria-current]::before) {
  content: ''; position: absolute; left: -8px; top: 5px; height: 30px; width: 3px; border-radius: 0 2px 2px 0; background: var(--yellow); pointer-events: none;
}
/* the dot that says something needs you (NavTiles.vue), inside the square's top right corner */
.rail :deep(.tile .alarm) { top: 3px; right: calc(50% - 17px); }
/* the pages in groups, in the order sections.js lists them (hers, 12-03):
   Overview; Queues, Streams; State, Entities; Connectors, Workload, Cluster;
   Settings at the bottom of the column. 8 px from a name to the next square,
   21 between two groups (12-07: tried with the space alone, 28 px; her
   "put the separator back") */
.side.rail .side-pages { flex: 1 1 auto; display: flex; flex-direction: column; gap: 8px; margin-left: -8px; padding: 0 0 0 8px; }   /* its box reaches the window's edge, where the yellow bar is */
.rail .side-pages > :deep(.tile) { flex: none; }
.rail :deep(:is([data-page='queues'], [data-page='state'], [data-page='connectors'])) { margin-top: 13px; }
.rail :deep([data-page='settings']) { margin-top: auto; }
/* a line where each group starts, centred, 36 px wide, in the column's own
   line colour: 10 px from the name above and 10 px from its own square */
.rail :deep(:is([data-page='queues'], [data-page='state'], [data-page='connectors'])::after) {
  content: ''; position: absolute; top: -11px; left: 50%; width: 36px; height: 1px; margin-left: -18px; background: var(--rule); pointer-events: none;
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
