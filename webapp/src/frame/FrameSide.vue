<script setup>
// The frame's left side, in two widths.
//   1280 px and up: one panel with the word, the nine pages, Actions, the
//   cluster with its six tiles, and you.
//   720 to 1279 px, the rail: the word, the pages in one column, as many of
//   the system tiles as fit whole, Actions, and Menu, whose panel holds the
//   cluster, its six tiles and you.
import { computed, ref } from 'vue'
import word from '@/assets/queenmq-wordmark.svg?raw'
import QIcon from '@/ui/QIcon.vue'
import QMenu from '@/ui/QMenu.vue'
import { hasSidebar } from './useLayout'
import { useFrame } from './useFrame'
import NavTiles from './NavTiles.vue'
import SystemTiles from './SystemTiles.vue'
import ActionsMenu from './ActionsMenu.vue'
import ClusterPick from './ClusterPick.vue'
import YouMenu from './YouMenu.vue'

const frame = useFrame()
const system = ref(false)
const needs = computed(() => frame.tiles.value.some((t) => t.tone))
</script>

<template>
  <aside v-if="hasSidebar" class="side">
    <RouterLink to="/" class="side-home" aria-label="QueenMQ: overview" draggable="false"><span class="side-word" v-html="word" /></RouterLink>
    <nav class="side-pages" aria-label="Pages"><NavTiles /></nav>
    <div class="side-acts"><ActionsMenu /></div>
    <section class="side-sys" aria-label="Cluster">
      <ClusterPick />
      <SystemTiles />
    </section>
    <div class="side-you"><YouMenu /></div>
  </aside>

  <aside v-else class="side rail">
    <RouterLink to="/" class="side-home" aria-label="QueenMQ: overview" draggable="false"><span class="side-word" v-html="word" /></RouterLink>
    <nav class="side-pages scroll" aria-label="Pages"><NavTiles /></nav>
    <section class="rail-sys" aria-label="Cluster"><SystemTiles /></section>
    <div class="rail-end">
      <ActionsMenu tile />
      <QMenu v-model:open="system" side="right-end" :width="232" label="Menu" role="dialog">
        <template #trigger="{ toggle, attrs }">
          <button class="tile" type="button" v-bind="attrs" :title="frame.cluster.value.name" @click="toggle">
            <QIcon name="menu" /><span class="nm">Menu</span><i v-if="needs" class="alarm" aria-hidden="true" />
          </button>
        </template>
        <div class="rail-panel">
          <ClusterPick />
          <SystemTiles />
          <span class="sep" aria-hidden="true" />
          <YouMenu inline />
        </div>
      </QMenu>
    </div>
  </aside>
</template>

<style scoped>
/* Its rows share the window's height: tiles go from 58 to 50 px, then the
   system tiles go two at a time, then the pages scroll. */
.side {
  --side-fixed: 334px;   /* everything that is not one of its 8 rows of tiles */
  --tile-h: clamp(50px, calc((100dvh - var(--side-fixed)) / 8), 58px);
  --mid: 12px;           /* a system tile's level and rings: their middle, above its bottom edge */
  position: fixed; inset: var(--m) auto var(--m) var(--m); z-index: 12; width: 192px; padding: 0 10px 10px;
  display: flex; flex-direction: column; border-radius: var(--radius); background: var(--card); box-shadow: var(--shadow);
}
@supports (width: round(down, 1.5px, 1px)) {
  .side {
    --tile-h: clamp(50px, round(down, calc((100dvh - var(--side-fixed)) / 8), 1px), 58px);
    --mid: round(down, calc((var(--tile-h) - 34px) / 2), 1px);
  }
}
.side-home { flex: none; display: flex; align-items: center; justify-content: center; height: 64px; margin-bottom: 12px; border-radius: var(--radius); color: var(--ink); }
.side-home:focus-visible { outline: none; box-shadow: inset 0 0 0 2px var(--ink3); }
/* the same space above its letters as below its tails */
.side-word { display: block; transform: translateY(3.6px); }
.side-word :deep(svg) { width: 108px; height: auto; }
.side-pages { flex: 0 1 auto; min-height: 0; display: grid; grid-template-columns: repeat(2, minmax(0, 1fr)); gap: 6px; overflow-y: auto; scrollbar-width: none; }
.side-pages > :deep(.tile:first-child) { grid-column: 1 / -1; }
/* with one page less (no Cluster), the last one fills its row */
.side-pages > :deep(.tile:last-child:nth-child(even)) { grid-column: 1 / -1; }
.side-acts { flex: none; margin-top: 14px; }
.side-sys { flex: none; display: grid; gap: 4px; margin-top: auto; }
.side-you { flex: none; margin-top: 8px; }
.side:not(.rail) > :is(.side-sys, .side-you) { position: relative; }
@media (max-height: 733px) { .side-sys :deep(.stat:nth-child(n + 5)) { display: none; } }
@media (max-height: 663px) { .side-sys :deep(.stat:nth-child(n + 3)) { display: none; } }
@media (max-height: 593px) { .side-sys :deep(.stats) { display: none; } }

.rail { --tile-h: clamp(48px, calc((100dvh - 190px) / 11), 58px); width: 88px; padding: 0 8px 8px; }
.rail .side-home { height: 48px; margin-bottom: 8px; }
.rail .side-word { transform: translateY(2px); }
.rail .side-word :deep(svg) { width: 64px; }
.rail .side-pages { grid-template-columns: minmax(0, 1fr); align-content: start; }
/* Only whole tiles: in a column that wraps, one that does not fit goes to a second column, out of sight. */
.rail .side-pages { flex: 0 1 auto; }
.rail-sys { flex: 1 1 0; min-height: 0; margin-top: 14px; overflow: hidden; container-type: size; }
@container (max-height: 70px) { .rail-sys :deep(.stat) { display: none; } }
.rail-sys :deep(.stats) { display: flex; flex-flow: column wrap; justify-content: flex-end; align-content: flex-start; gap: 6px; width: 72px; height: 100%; }
.rail-sys :deep(.stat) { flex: none; width: 72px; }
.rail-sys :deep(.stat b) { font-size: var(--t-sec); }
.rail-end { flex: none; display: grid; gap: 6px; padding-top: 14px; }
.rail-panel { --tile-h: 58px; padding: 5px; display: grid; gap: 6px; }
.rail-panel .sep { margin: 4px 3px; }
.rail-panel :deep(.stat) { background: var(--hover); }
.rail-panel :deep(.you-in) { padding: 0 5px; }
</style>
