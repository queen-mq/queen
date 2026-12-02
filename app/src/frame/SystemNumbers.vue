<script setup>
// The nodes in six numbers: one block, which opens Cluster. Point at one and
// it says more; one that needs you has its ring. Operators only: the nodes
// serve every tenant.
import { computed } from 'vue'
import QRing from '@/ui/QRing.vue'
import QSkel from '@/ui/QSkel.vue'
import { useFrame } from './useFrame'

const frame = useFrame()
// trial 12-02: the health score leads, for everyone (a tenant's own view)
const BAND = { fine: 'Fine', watch: 'Watch', act_today: 'Act today', act_now: 'Act now', down: 'Down' }
const score = computed(() => frame.health?.value || null)
const act = computed(() => ['act_today', 'act_now', 'down'].includes(score.value?.band))
const to = computed(() => (frame.canOperate.value ? { path: '/cluster', query: { tab: 'health' } } : '/'))
const scoreTitle = computed(() => {
  const h = score.value
  if (!h) return ''
  const top = (h.reasons || []).slice(0, 3).map((r) => r.text).filter(Boolean)
  return [`Health ${h.score} of 100: ${BAND[h.band] || h.band}`, ...(top.length ? top : ['Nothing lowers it'])].join('\n')
})
const label = computed(() => `${score.value ? `Health ${score.value.score} of 100, ${BAND[score.value.band] || score.value.band}. ` : ''}Cluster. ${frame.system.value.map((s) => `${s.label}: ${s.value ?? 'reading'}${s.tone ? ', needs you' : ''}`).join('. ')}`)
</script>

<template>
  <RouterLink v-if="frame.system.value.length || score" :to="to" class="stats" :aria-label="label" draggable="false">
    <span v-if="score" class="stat score" :class="{ needs: act, watch: score.band === 'watch' }" :title="scoreTitle">
      <b><QRing v-if="act" class="mark" />{{ score.score }}</b>
      <span class="k">{{ act ? BAND[score.band] : 'Health' }}</span>
    </span>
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
