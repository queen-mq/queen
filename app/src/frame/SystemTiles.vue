<script setup>
// The nodes in six tiles, each a number and what it is, then what it looks
// like: how full a share is, a rate's last hour, a ring for each node that
// votes. Each opens Cluster. Operators only: the nodes serve every tenant.
import QRing from '@/ui/QRing.vue'
import QSkel from '@/ui/QSkel.vue'
import QSpark from '@/ui/QSpark.vue'
import { useFrame } from './useFrame'

const frame = useFrame()
const label = (t) => (t.value == null ? `${t.label}: reading` : `${t.label}: ${t.value}. ${t.title || ''}`)
</script>

<template>
  <div v-if="frame.tiles.value.length" class="stats">
    <RouterLink v-for="t in frame.tiles.value" :key="t.id" to="/cluster" class="stat" :class="{ needs: t.tone }" :title="t.title" :aria-label="label(t)" draggable="false">
      <b v-if="t.value != null"><QRing v-if="t.tone" class="mark" />{{ t.value }}</b>
      <b v-else><QSkel :w="34" /></b>
      <span class="k">{{ t.label }}</span>
      <span v-if="t.level != null" class="level"><i :style="{ width: `${Math.max(1, Math.min(100, t.level * 100))}%` }" /></span>
      <span v-else-if="t.rings" class="rings" :class="{ many: t.rings.length > 5 }"><QRing v-for="(on, i) in t.rings" :key="i" :grey="on" /></span>
      <QSpark v-else-if="t.line?.length" class="sp" :values="t.line" :height="24" :room="1.35" />
    </RouterLink>
  </div>
</template>

<style>
.stats { display: grid; grid-template-columns: repeat(2, minmax(0, 1fr)); gap: 6px; }
/* under its words, never behind them: 48 px of words, then what the number looks like */
.stat {
  position: relative; display: flex; flex-direction: column; align-items: center; gap: 3px; min-width: 0; overflow: hidden;
  height: calc(var(--tile-h, 58px) + 14px); padding-top: 9px; border-radius: var(--inner); background: var(--tile);
}
.stat:hover { background: var(--tile-hover); }
.stat:focus-visible { outline: none; box-shadow: inset 0 0 0 2px var(--ink3); }
.stat b { display: flex; align-items: center; gap: 6px; height: 20px; font-size: var(--t-body); font-weight: 500; line-height: 20px; color: var(--ink); font-variant-numeric: tabular-nums; white-space: nowrap; }
.stat .mark { width: 9px; height: 9px; }
.stat .k { font-size: var(--t-label); line-height: 15px; color: var(--ink3); }
.stat .level { position: absolute; left: 12px; right: 12px; bottom: calc(var(--mid, 12px) - 2px); width: auto; }
.stat .level > i { background: var(--ink3); }
.stat .rings { position: absolute; left: 0; right: 0; bottom: calc(var(--mid, 12px) - 5px); display: flex; justify-content: center; gap: 6px; }
.stat .rings.many { gap: 2px; }
.stat .rings .ring { width: 9px; height: 9px; }
.stat .sp { position: absolute; inset: 48px 0 0; }
.stat .sp .plot { height: 100% !important; }
.stat .sp .plot path { stroke: var(--series2); stroke-width: 1.5px; }
</style>
