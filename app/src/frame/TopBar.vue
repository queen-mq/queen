<script setup>
// Trial 12-02, A: the bar across the top, from the window's left edge. It holds
// what is the same on every page: the word (over the column), the six system
// numbers, search, and you. What the page is and does is in the page's own bar,
// under this one.
import { inject } from 'vue'
import lockup from '@/assets/queenmq-lockup.svg?raw'
import QIcon from '@/ui/QIcon.vue'
import SystemNumbers from './SystemNumbers.vue'
import YouMenu from './YouMenu.vue'
import ActionsMenu from './ActionsMenu.vue'
import HeadTools from './HeadTools.vue'

const openSearch = inject('openSearch', () => {})
</script>

<template>
  <header class="tb">
    <div class="tb-l"><RouterLink to="/" class="tb-home" aria-label="QueenMQ: overview" draggable="false"><span class="tb-word" v-html="lockup" /></RouterLink></div>
    <SystemNumbers />
    <div class="tb-r">
      <HeadTools no-search />
      <ActionsMenu icon />
      <button class="iconbtn" type="button" aria-haspopup="dialog" aria-label="Search" title="Search" @click="openSearch()"><QIcon name="search" /></button>
      <YouMenu side="bottom-end" />
    </div>
  </header>
</template>

<style>
/* one line under it, none in it; no part has a ground of its own. Its words
   in the frame's inks (tokens.css --bar-ink2, --bar-ink3), as the column's */
.tb {
  --tile: transparent; --tile-on: transparent; --ink2: var(--bar-ink2); --ink3: var(--bar-ink3);
  position: fixed; top: 0; left: 0; right: 0; z-index: 13; height: var(--tb, 48px);
  /* three parts: the word at the left, the system numbers in the middle of the
     window, search and you at the right */
  /* the sides never shrink under what they hold, and keep 20 px from the
     numbers: when a side needs more, the numbers move off the middle, never under it */
  display: grid; grid-template-columns: minmax(max-content, 1fr) auto minmax(max-content, 1fr); column-gap: 20px; align-items: center;
  /* the phone bar's grey and no line in the dark themes, the lightest grey and a faint line in
     light (tokens.css --bar, --bar-edge); the edge covers the pixel between the bar and the page */
  background: var(--bar); box-shadow: var(--bar-edge);
}
.tb-l { display: flex; align-self: stretch; min-width: 0; }
/* the right end mirrors the left (12-10): the chevron's ink as far from the window's edge as the
   word's (--pad), less the user button's 6 px of padding and the 2 px of air in the chevron's icon */
.tb-r { display: flex; align-items: center; justify-content: flex-end; gap: 4px; min-width: 0; padding-right: calc(var(--pad) - 8px); }
/* the duck beside the word (12-10, the README's lockup: assets/redesign/src/web.py), the x-height
   between them, 137 px with the word at its 96 px (its letters 11.6 px tall: 64% of the Overview title's capitals, as before
   the 12-04 text size; 120 px until 12-07), as far from the window's edge as a card's words are
   from the card's (--pad, 22 px). The bill in the yellow, gold on paper */
.tb-home { flex: none; align-self: stretch; display: flex; align-items: center; padding: 0 6px 0 var(--pad); color: var(--ink); }
.tb-home:focus-visible { outline: none; box-shadow: inset 0 0 0 2px var(--ink3); }
.tb-word svg { display: block; width: 137px; height: auto; }
.tb-word .accent { stroke: var(--yellow); }
.tb .iconbtn { width: 32px; height: 32px; }
/* the six numbers: one capsule drawn by a line, in the middle of the window;
   each is its name, then its number; the whole capsule opens Cluster */
.tb .stats { display: flex; align-items: center; gap: 16px; height: 32px; padding: 0 14px; background: none; border-radius: var(--inner); box-shadow: inset 0 0 0 1px var(--rule); }
.tb .stats:hover { background: var(--hover); }
.tb .stat { flex-direction: row-reverse; align-items: baseline; gap: 8px; height: auto; padding: 0; }
.tb .stat b { height: auto; line-height: 20px; color: var(--ink2); }
/* quiet while all is well: a number turns white only when it needs you */
.tb .stat.needs b, .tb .stats:hover .stat b { color: var(--ink); }
/* the health score leads, set apart by a short line: grey while fine, white
   from watch, the yellow ring and its band's word from act today */
.tb .stat.score { padding-right: 16px; border-right: 1px solid var(--rule); }
.tb .stat.score.watch b { color: var(--ink); }
.tb .stat .k { font-size: var(--t-sec); line-height: 20px; }
/* the time window and Refresh, first in the right part: whole, and quiet even
   when the time is one of your own; then Actions in words (the page's own
   buttons have the "+"), then search and you, each group 12 px apart */
.tb .tb-r .tw { max-width: none; margin-right: 2px; }
.tb .tb-r .live.away { background: none; }
.tb .tb-r .turn { margin-right: 12px; }
/* Actions: an icon button like search and refresh, held down while its menu is open */
.tb .acts-i[aria-expanded='true'] { background: var(--hover); color: var(--ink); }
/* you, at the right end: the name and the cluster, no block round them */
.tb .you { width: auto; height: 36px; gap: 8px; padding: 0 6px 0 8px; }   /* its two lines are 35 px */
/* a long name stops at 140 px; under 1366 px the button keeps its icon and chevron and the menu says
   who you are, so the bar fits the window (12-10: the duck made the word 41 px wider) */
.tb .you-w { max-width: 140px; }
@media (max-width: 1365.98px) { .tb .you-w { display: none; } }
</style>
