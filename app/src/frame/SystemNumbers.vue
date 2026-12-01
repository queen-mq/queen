<script setup>
// The nodes in six numbers: one block, which opens Cluster. Point at one and
// it says more; one that needs you has its ring. Operators only: the nodes
// serve every tenant.
import { computed } from 'vue'
import QRing from '@/ui/QRing.vue'
import QSkel from '@/ui/QSkel.vue'
import { useFrame } from './useFrame'

const frame = useFrame()
const label = computed(() => `Cluster. ${frame.system.value.map((s) => `${s.label}: ${s.value ?? 'reading'}${s.tone ? ', needs you' : ''}`).join('. ')}`)
</script>

<template>
  <RouterLink v-if="frame.system.value.length" to="/cluster" class="stats" :aria-label="label" draggable="false">
    <span v-for="s in frame.system.value" :key="s.id" class="stat" :class="{ needs: s.tone }" :title="s.title">
      <b v-if="s.value != null"><QRing v-if="s.tone" class="mark" />{{ s.value }}</b>
      <b v-else><QSkel :w="34" /></b>
      <span class="k">{{ s.label }}</span>
    </span>
  </RouterLink>
</template>

<style>
/* its two columns are the pages' two */
.stats { display: grid; grid-template-columns: repeat(2, minmax(0, 1fr)); padding: 6px 4px; border-radius: var(--inner); background: var(--tile); }
.stats:hover { background: var(--tile-hover); }
.stats:focus-visible { outline: none; box-shadow: inset 0 0 0 2px var(--ink3); }
.stat { display: flex; flex-direction: column; align-items: center; gap: 1px; min-width: 0; height: 46px; padding-top: 5px; }
.stat b { display: flex; align-items: center; gap: 6px; height: 20px; font-size: var(--t-sec); font-weight: 500; line-height: 20px; color: var(--ink2); font-variant-numeric: tabular-nums; white-space: nowrap; }
.stat.needs b, .stats:hover .stat b { color: var(--ink); }
.stat .mark { width: 9px; height: 9px; margin: 0; }
.stat .k { font-size: var(--t-label); line-height: 15px; color: var(--ink3); }
</style>
