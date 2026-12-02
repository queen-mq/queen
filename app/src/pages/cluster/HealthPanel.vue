<script setup>
// Trial 12-02: Cluster's Health tab, from GET /api/v1/status/health. The score
// and its band, how it is made, its four parts (the one that sets it marked),
// what lowers it, each against its lines, the most urgent first, and every
// check, the fine ones folded. Read once a minute by the frame (useFrame).
import { computed, nextTick, ref } from 'vue'
import QApi from '@/ui/QApi.vue'
import QIcon from '@/ui/QIcon.vue'
import QRing from '@/ui/QRing.vue'

const props = defineProps({ health: { type: Object, required: true } })

const BAND = { fine: 'Fine', watch: 'Watch', act_today: 'Act today', act_now: 'Act now', down: 'Down' }
const MEANS = {
  fine: 'Nothing to do.',
  watch: 'A line will be crossed if this goes on, or a reason to scale.',
  act_today: 'No margin left: one more failure, or a few hours of growth, and clients are refused.',
  act_now: 'Some clients are refused, or unread messages are about to be deleted.',
  down: 'Nothing new commits.',
}
const PART = { cluster: 'Cluster', capacity: 'Capacity', apps: 'Apps', dataAtRisk: 'Data at risk' }
// A check's lines: the bands' (watch, actToday, actNow, down), or the node's own ones by their
// names (the guard's soft and hard levels, the disk gate's low, high and critical lines, a cap, a
// ceiling); `actTodayMinFailed` is a floor in its own unit; a few are words ("any in the last
// 5 min"). A restart's line is how long it stays a reason.
const LINE = { watch: 'watch', actToday: 'act today', actNow: 'act now', down: 'down' }
const UNTIL = new Set(['restart'])
const act = (band) => ['act_today', 'act_now', 'down'].includes(band)

const h = computed(() => props.health)
// Which part sets the score: cluster or data at risk when the score is theirs,
// else the weighted sum of cluster, capacity and apps.
const parts = computed(() => {
  const p = h.value.parts || {}
  const s = h.value.score
  const own = ['cluster', 'dataAtRisk'].find((k) => p[k] != null && Math.round(p[k]) === s && p[k] < 100)
  return Object.keys(PART).map((k) => ({ k, label: PART[k], v: p[k] == null ? null : Math.round(p[k]), sets: own ? k === own : k !== 'dataAtRisk' && p[k] != null && p[k] < 100 }))
})
const reasons = computed(() => h.value.reasons || [])
const fineChecks = computed(() => (h.value.checks || []).filter((c) => c && typeof c === 'object' && (c.score ?? 100) >= 100))
const notMeasured = computed(() => h.value.notMeasured || [])
// The fine checks open under the reasons, scrolled into view: the list may be full already.
const open = ref(false)
const list = ref(null)
async function toggle() {
  open.value = !open.value
  if (!open.value) return
  await nextTick()
  list.value?.querySelector('.hp-fine-h')?.scrollIntoView({ block: 'nearest', behavior: 'smooth' })
}

function time(s) {
  if (s < 60) return `${Math.round(s)} s`
  if (s < 3600) return `${Math.round(s / 60)} min`
  if (s < 86400) return `${Math.round(s / 360) / 10} h`.replace('.0 h', ' h')
  return `${Math.round(s / 8640) / 10} d`.replace('.0 d', ' d')
}
// 95.1 stays 95.1, 99.5 is not 100; counts get their plural.
const num = (v) => (Number.isInteger(v) || Math.abs(v) >= 100 ? Math.round(v) : Math.round(v * 10) / 10).toLocaleString('en-US')
function amount(v, unit) {
  if (typeof v === 'string') return v
  if (typeof v !== 'number' || !Number.isFinite(v)) return ''
  if (unit === 's') return time(v)
  if (unit === 'ms') return v < 1000 ? `${Math.round(v)} ms` : time(v / 1000)
  if (unit === 'minutes') return time(v * 60)
  if (unit === '%' || unit === 'pct') return `${num(v)}%`
  if (unit === 'share') return `${num(v * 100)}%`
  if (!unit) return num(v)
  const one = unit.replace(/s$/, '')
  return `${num(v)} ${v === 1 ? one : `${one}s`}`
}
function lines(r) {
  const at = []
  const more = []
  for (const [k, v] of Object.entries(r.lines || {})) {
    const floor = /^(watch|actToday|actNow|down)Min(.+)$/.exec(k)
    if (floor) more.push(`${LINE[floor[1]]} needs ${num(v)} ${floor[2].toLowerCase()}`)
    else if (typeof v === 'number') at.push([v, `${LINE[k] || k} ${UNTIL.has(r.check) ? 'until' : 'at'} ${amount(v, r.unit)}`])
    else if (v != null) more.push(`${LINE[k] || k}: ${v}`)
  }
  return [...at.sort((a, b) => a[0] - b[0]).map((x) => x[1]), ...more].join(', ')
}
// Part, what it measured (unless its sentence says it already), its lines.
const meta = (r) => {
  const v = amount(r.value, r.unit)
  return [PART[r.part] || r.part, v && !(typeof r.value === 'string' && (r.text || '').includes(r.value)) ? v : '', lines(r)].filter(Boolean).join(' · ')
}
const subject = (s) => (!s ? '' : s.queue || s.hostname || (s.nodeId != null ? `node ${s.nodeId}` : ''))
const when = computed(() => {
  const at = Date.parse(h.value.computedAt || '')
  return Number.isFinite(at) ? new Date(at).toLocaleTimeString('en-GB', { hour: '2-digit', minute: '2-digit', second: '2-digit' }) : ''
})
</script>

<template>
  <div class="hp">
    <div class="hp-top">
      <p class="hp-score" :class="{ act: act(h.band) }"><QRing v-if="act(h.band)" class="mark" />{{ h.score }}<span class="hp-of">of 100</span></p>
      <div class="hp-say">
        <p class="hp-band"><b>{{ BAND[h.band] || h.band }}.</b> {{ MEANS[h.band] || '' }}</p>
        <p class="hp-how">The lower of Cluster and Data at risk, or 60% Cluster, 20% Capacity and 20% Apps. Capacity or Apps alone take it to 80 at most, the two together to 60.</p>
      </div>
    </div>

    <div class="hp-parts" role="list" aria-label="Its four parts">
      <div v-for="p in parts" :key="p.k" class="hp-part" :class="{ sets: p.sets }" role="listitem">
        <span class="hp-k">{{ p.label }}<span v-if="p.sets" class="hp-sets"> sets it</span></span>
        <b>{{ p.v ?? '–' }}</b>
        <span class="hp-bar" aria-hidden="true"><i :style="{ width: `${p.v ?? 0}%` }" /></span>
      </div>
    </div>

    <p class="lab hp-lab">
      <span>What lowers it</span>
      <span class="r">
        <template v-if="reasons.length">{{ reasons.length }} {{ reasons.length === 1 ? 'check' : 'checks' }}</template>
        <template v-if="reasons.length && (fineChecks.length || notMeasured.length)"> · </template>
        <button v-if="fineChecks.length || notMeasured.length" class="hp-more" type="button" :aria-expanded="open" @click="toggle">
          {{ fineChecks.length }} fine<template v-if="notMeasured.length">, {{ notMeasured.length }} not measured</template><QIcon :name="open ? 'up' : 'down'" sm />
        </button>
      </span>
    </p>
    <div ref="list" class="hp-list">
      <div v-for="(r, i) in reasons" :key="i" class="hp-r">
        <QRing :grey="!act(r.band)" />
        <div class="hp-w">
          <p class="hp-t">{{ r.text }}</p>
          <p class="hp-m">{{ meta(r) }}</p>
        </div>
        <span class="hp-i" :title="`The score would be ${Math.round(r.impact)} if this were its only problem`">{{ BAND[r.band] || r.band }}</span>
      </div>
      <p v-if="!reasons.length" class="hp-none">Nothing lowers it.</p>
      <template v-if="open">
        <p class="hp-fine-h">Fine</p>
        <p v-for="(c, i) in fineChecks" :key="`f${i}`" class="hp-fine">{{ c.text || c.check }}</p>
        <p v-for="(n, i) in notMeasured" :key="`n${i}`" class="hp-fine">Not measured: {{ n.check }}<template v-if="subject(n.subject)"> on {{ subject(n.subject) }}</template><template v-if="n.why">, {{ n.why }}</template></p>
      </template>
    </div>

    <div class="card-f">
      <span class="ink3">At {{ when }}, over the last {{ time(h.windowSeconds || 900) }}<template v-if="h.queuesExact === false">; some queue figures are from the last full walk</template><template v-if="h.acksComplete === false">; some nodes' acks are missing</template></span>
      <span class="grow" />
      <QApi call="GET /api/v1/status/health" />
    </div>
  </div>
</template>

<style scoped>
.hp { display: flex; flex-direction: column; min-height: 0; flex: 1 1 auto; }
.hp-top { display: flex; align-items: center; gap: 22px; padding: 18px var(--pad) 14px; }
.hp-score { display: flex; align-items: baseline; gap: 6px; margin: 0; font: 500 44px/1 var(--display, var(--text)); color: var(--ink); font-variant-numeric: tabular-nums; }
.hp-score .mark { align-self: center; width: 12px; height: 12px; margin-right: 4px; }
.hp-of { font-size: var(--t-sec); color: var(--ink3); white-space: nowrap; }
.hp-say { min-width: 0; }
.hp-band { margin: 0; color: var(--ink2); }
.hp-band b { color: var(--ink); font-weight: 500; }
.hp-how { margin: 4px 0 0; font-size: var(--t-label); color: var(--ink3); }
.hp-parts { display: grid; grid-template-columns: repeat(4, minmax(0, 1fr)); gap: 0; margin: 0 var(--pad); box-shadow: inset 0 1px 0 var(--line), inset 0 -1px 0 var(--line); }
.hp-part { display: grid; gap: 4px; padding: 12px 14px 12px 0; }
.hp-part + .hp-part { padding-left: 14px; box-shadow: inset 1px 0 0 var(--line); }
.hp-k { font-size: var(--t-label); color: var(--ink3); }
.hp-sets { color: var(--ink2); }
.hp-part b { font-weight: 500; color: var(--ink2); font-variant-numeric: tabular-nums; }
.hp-part.sets b { color: var(--ink); }
.hp-bar { display: block; height: 2px; background: var(--line); }
.hp-bar i { display: block; height: 100%; background: var(--ink3); }
.hp-part.sets .hp-bar i { background: var(--ink); }
.hp-lab { padding: 14px var(--pad) 6px; }
.hp-list { position: relative; flex: 1 1 auto; min-height: 0; overflow: auto; padding: 0 var(--pad) 10px; }
.hp-r { display: grid; grid-template-columns: 20px minmax(0, 1fr) auto; align-items: start; column-gap: 10px; padding: 10px 0; box-shadow: inset 0 -1px 0 var(--line); }
.hp-r > .ring { justify-self: center; transform: translateY(5px); }
.hp-t { margin: 0; color: var(--ink); }
.hp-m { margin: 2px 0 0; font-size: var(--t-label); color: var(--ink3); }
.hp-i { font-size: var(--t-label); color: var(--ink2); white-space: nowrap; padding-top: 2px; }
.hp-none { margin: 8px 0; color: var(--ink3); }
.hp-more { display: inline-flex; align-items: center; gap: 2px; padding: 0; font: inherit; color: var(--ink2); }
.hp-more:hover { color: var(--ink); }
.hp-fine-h { margin: 14px 0 6px; font-size: var(--t-label); color: var(--ink2); }
.hp-fine { margin: 4px 0; font-size: var(--t-label); color: var(--ink3); }
@media (max-width: 719.98px) {
  .hp-top { flex-direction: column; align-items: flex-start; gap: 10px; }
  .hp-parts { grid-template-columns: repeat(2, minmax(0, 1fr)); }
  .hp-part:nth-child(3) { padding-left: 0; box-shadow: none; }
}
</style>
