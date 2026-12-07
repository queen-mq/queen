<script setup>
// A time chart: lines from 0, on three value lines (0, the middle and the
// top, all round numbers), round times under them, and a white dot at now. It
// fills the height its card has left (or `height`), and is drawn at its own
// pixel size, so nothing is stretched.
//
//   Point at it, or focus it and use the arrow keys, to read every line at one
//   moment; Home and End go to its ends. On a phone, drag a finger along it.
//   Drag across it with the mouse (or Shift and the arrows, then Enter) to
//   zoom the whole console to that time.
//
// With nothing to draw it keeps its grid and says why (`empty`). While its
// first answer is on the way (`loading`) it is only the grid.
import { computed, nextTick, onBeforeUnmount, onMounted, ref, watch } from 'vue'
import { clock, stamp } from '@/console/useWindow'
import { barRects, nearest, niceScale, plainValue, runs, stops, timeTicks, valueLines } from './chartMath'
import { useId } from './overlay'

const props = defineProps({
  series: { type: Array, default: () => [] },  // [{ id, label, points: [[ms, v|null]], second?, dashed? }], the main one first
  from: { type: Number, required: true },
  to: { type: Number, required: true },
  live: { type: Boolean, default: false },      // it ends now
  label: { type: String, required: true },      // what it shows, for a screen reader
  format: { type: Function, default: plainValue },  // a value in the readout
  axis: { type: Function, default: null },      // a value on the left (the readout's, if not said)
  min: { type: Number, default: 0 },            // the least top: 1 waiting is not a full chart
  top: { type: Number, default: 0 },            // a fixed top (100 for a share)
  height: { type: Number, default: 0 },         // px; else the room there is
  empty: { type: String, default: '' },
  loading: { type: Boolean, default: false },
  zoom: { type: Boolean, default: true },
  // { points, label, format, axis, min }: bars along the bottom quarter, on a scale of
  // their own, under the lines (12-07, her pick: what waits, in the Overview's Delay card)
  band: { type: Object, default: null },
})
const emit = defineEmits(['zoom'])

// ---- its size ----
const box = ref(null)
const W = ref(0)
const H = ref(0)
let watcher = null
function size() {
  const el = box.value
  if (!el) return
  W.value = Math.round(el.clientWidth)
  H.value = Math.round(props.height || el.clientHeight)
}
onMounted(() => {
  size()
  watcher = new ResizeObserver(size)
  watcher.observe(box.value)
  document.fonts?.ready?.then(() => { fontsReady.value++ })
})
onBeforeUnmount(() => watcher?.disconnect())

let ctx = null
const fontsReady = ref(0)
function textWidth(s) {
  void fontsReady.value
  ctx = ctx || document.createElement('canvas').getContext('2d')
  ctx.font = '400 12px Inter'
  return ctx.measureText(s).width
}

// ---- its grid ----
const nothing = computed(() => props.loading || !props.series.some((s) => s.points?.some((p) => p[1] != null && Number.isFinite(p[1]) && p[0] >= props.from && p[0] <= props.to)))
const STEPS = 2             // from 0 to the top: three value lines, at every height
const scale = computed(() => {
  if (nothing.value) return { step: 1, top: STEPS }
  if (props.top) return niceScale(props.top, STEPS)
  let m = props.min
  for (const s of props.series) for (const [t, v] of s.points || []) if (t >= props.from && t <= props.to && v > m) m = v
  return niceScale(m, STEPS)
})
const onAxis = (v) => (props.axis || props.format)(v)
// the top of the band's own scale: its highest bar in the window, at least its `min`
function bandTopOf(band) {
  let m = band.min || 0
  for (const [t, v] of band.points || []) if (t >= props.from && t <= props.to && v > m) m = v
  return niceScale(m || 1, STEPS).top
}
const values = computed(() => valueLines(scale.value))
const gutter = computed(() => (nothing.value ? 20 : Math.ceil(Math.max(...values.value.map((v) => textWidth(onAxis(v))), props.band ? textWidth((props.band.axis || plainValue)(bandTopOf(props.band))) + 16 : 0)) + 12))
const geo = computed(() => ({ x0: gutter.value, x1: Math.max(gutter.value + 1, W.value - 6), y0: 8, y1: Math.max(9, H.value - 28) }))
// the band: the bottom 26% of the plot, 22 px under the lines, so its scale's
// top and the lines' 0 are each read on their own
const bandH = computed(() => (props.band ? Math.round((geo.value.y1 - geo.value.y0) * 0.26) : 0))
const yb = computed(() => (props.band ? geo.value.y1 - bandH.value - 22 : geo.value.y1))
const X = (t) => geo.value.x0 + ((t - props.from) / Math.max(1, props.to - props.from)) * (geo.value.x1 - geo.value.x0)
const Y = (v) => yb.value - (Math.max(0, Math.min(v, scale.value.top)) / scale.value.top) * (yb.value - geo.value.y0)
const bandTop = computed(() => (props.band ? bandTopOf(props.band) : 1))
const bandLabel = computed(() => (props.band ? (props.band.axis || plainValue)(bandTop.value) : ''))
const bars = computed(() => (props.band ? barRects(props.band.points, props.from, props.to, { x0: geo.value.x0, x1: geo.value.x1, base: geo.value.y1, height: bandH.value, top: bandTop.value }) : []))
const long = computed(() => props.to - props.from >= 86_400_000)
const ticks = computed(() => timeTicks(props.from, props.to, geo.value.x1 - geo.value.x0, long.value ? 64 : 70))
const endLabel = computed(() => (props.live ? 'now' : ''))
const tickLabels = computed(() => {
  const room = endLabel.value ? W.value - textWidth(endLabel.value) - 12 : W.value
  return ticks.value.filter((k) => X(k.t) + textWidth(k.label) / 2 <= room && X(k.t) - textWidth(k.label) / 2 >= 0)
})

// ---- its lines ----
const drawn = computed(() => props.series.map((s, i) => ({
  id: s.id ?? i,
  second: s.second ?? i > 0,
  dashed: !!s.dashed,
  d: runs(s.points, props.from, props.to).filter((run) => run.length > 1)
    .map((run) => `M${run.map(([t, v]) => `${X(t).toFixed(1)},${Y(v).toFixed(1)}`).join('L')}`)
    .join(''),
  // under the first line only, down to the zero line, flat (12-02, as 2.11's charts)
  area: (s.second ?? i > 0) || s.dashed ? '' : runs(s.points, props.from, props.to).filter((run) => run.length > 1)
    .map((run) => `M${X(run[0][0]).toFixed(1)},${yb.value}L${run.map(([t, v]) => `${X(t).toFixed(1)},${Y(v).toFixed(1)}`).join('L')}L${X(run[run.length - 1][0]).toFixed(1)},${yb.value}Z`)
    .join(''),
  // a point with no other beside it
  alone: runs(s.points, props.from, props.to).filter((run) => run.length === 1)
    .map(([[t, v]]) => `M${X(t).toFixed(1)},${Y(v).toFixed(1)}h0`)
    .join(''),
})).reverse())
const now = computed(() => {
  if (!props.live || nothing.value) return null
  const pts = props.series[0]?.points || []
  for (let i = pts.length - 1; i >= 0; i--) {
    const [t, v] = pts[i]
    if (v != null && Number.isFinite(v)) return t >= props.to - (props.to - props.from) / 12 ? { x: X(t), y: Y(v) } : null
  }
  return null
})

// ---- the readout ----
const at = ref(null)         // a moment, in ms
const drag = ref(null)       // { a, b }: the span being picked
const spoken = ref('')       // what a screen reader is told, when the keys move it
const tip = ref(null)
const tipW = ref(0)
const moments = computed(() => (nothing.value ? [] : stops(props.series, props.from, props.to)))
const near = computed(() => {
  const m = moments.value
  return m.length > 1 ? Math.max((props.to - props.from) / 40, ((m[m.length - 1] - m[0]) / (m.length - 1)) * 0.75) : Infinity
})
function closest(t) {
  const m = moments.value
  if (!m.length) return null
  const p = nearest(m.map((x) => [x, 0]), t)
  return p ? p[0] : null
}
const read = computed(() => {
  if (at.value == null || drag.value || nothing.value) return null
  const t = at.value
  const rows = props.series.map((s, i) => {
    const p = nearest(s.points, t, near.value)
    return { id: s.id ?? i, label: s.label, second: s.second ?? i > 0, dashed: !!s.dashed, value: p ? props.format(p[1]) : '–', y: p ? Y(p[1]) : null }
  })
  if (props.band) {
    const p = nearest(props.band.points, t, near.value)
    rows.push({ id: 'band', label: props.band.label || '', bar: true, value: p ? (props.band.format || plainValue)(p[1]) : '–', y: null })
  }
  const x = X(t)
  const last = moments.value[moments.value.length - 1]
  const time = props.live && t === last ? `now, ${clock(t)}` : stamp(t, long.value)
  return { x, rows, time }
})
watch(read, async (r) => { tipW.value = 0; if (r) { await nextTick(); tipW.value = tip.value?.offsetWidth || 0 } })
const tipStyle = computed(() => {
  const r = read.value
  if (!r) return null
  const top = `${geo.value.y0 - 2}px`
  // Until its width is known it waits, unseen, at the left edge. Past the right
  // one it makes the page wider, and a phone then zooms out for a moment.
  if (!tipW.value) return { left: 0, top, visibility: 'hidden' }
  const over = r.x + 16 + tipW.value > W.value
  return { left: `${Math.max(0, over ? r.x - 16 - tipW.value : r.x + 16)}px`, top }
})

// ---- pointing, dragging, the keys ----
let pressed = null
const moment = (e) => {
  const r = box.value.getBoundingClientRect()
  const { x0, x1 } = geo.value
  const f = Math.max(0, Math.min(1, (e.clientX - r.left - x0) / (x1 - x0)))
  return props.from + f * (props.to - props.from)
}
function down(e) {
  if (nothing.value) return
  if (e.pointerType === 'mouse') {
    if (!props.zoom || e.button !== 0) return
    pressed = moment(e)
    box.value.setPointerCapture?.(e.pointerId)
  } else at.value = closest(moment(e))
}
function move(e) {
  if (nothing.value) return
  const t = moment(e)
  if (pressed != null && Math.abs(X(t) - X(pressed)) > 5) drag.value = { a: pressed, b: t }
  else if (!drag.value) at.value = closest(t)
}
function up() {
  const d = drag.value
  pressed = null
  drag.value = null
  if (d) zoomTo(d)
}
function zoomTo({ a, b }) {
  const lo = Math.min(a, b)
  const hi = Math.max(a, b)
  if (hi - lo >= (props.to - props.from) * 0.02) emit('zoom', lo, hi)
}
function leave(e) {
  if (pressed != null) return
  if (e.pointerType === 'mouse' && document.activeElement !== box.value) at.value = null
}
function cancel() { pressed = null; drag.value = null }
function focus() { if (!nothing.value && at.value == null && box.value.matches(':focus-visible')) at.value = moments.value[moments.value.length - 1] ?? null }
function blur() { at.value = null; drag.value = null; spoken.value = '' }
function key(e) {
  const m = moments.value
  if (!m.length) return
  const i = at.value == null ? m.length - 1 : Math.max(0, m.indexOf(at.value))
  const to = { ArrowLeft: i - 1, ArrowRight: i + 1, Home: 0, End: m.length - 1 }[e.key]
  if (to !== undefined) {
    e.preventDefault()
    const next = m[Math.max(0, Math.min(m.length - 1, to))]
    if (e.shiftKey && props.zoom) drag.value = { a: drag.value?.a ?? m[i], b: next }
    else drag.value = null
    at.value = next
    nextTick(() => {
      spoken.value = drag.value ? `Selected ${stamp(Math.min(drag.value.a, drag.value.b), long.value)} to ${stamp(Math.max(drag.value.a, drag.value.b), long.value)}. Enter zooms.`
        : read.value ? `${read.value.time}: ${read.value.rows.map((r) => `${r.value} ${r.label}`).join(', ')}` : ''
    })
  } else if (e.key === 'Enter' && drag.value) { e.preventDefault(); const d = drag.value; drag.value = null; zoomTo(d) }
  else if (e.key === 'Escape' && drag.value) { e.preventDefault(); e.stopPropagation(); drag.value = null }
}
const brush = computed(() => {
  const d = drag.value
  if (!d) return null
  const a = X(Math.min(d.a, d.b))
  return { x: a, w: X(Math.max(d.a, d.b)) - a }
})
const emptyW = computed(() => textWidth(props.empty) * 13.5 / 12 + 24)
const descId = useId('chart')
</script>

<template>
  <div
    ref="box" class="chart-box" :class="{ fixed: height, brush: zoom && !nothing }" :style="height ? { height: `${height}px` } : null"
    :tabindex="nothing ? undefined : 0" :data-own-esc="drag ? '' : undefined" role="img" :aria-label="label" :aria-busy="loading || undefined" :aria-describedby="nothing ? undefined : descId"
    @pointerdown="down" @pointermove="move" @pointerup="up" @pointercancel="cancel" @pointerleave="leave" @focus="focus" @blur="blur" @keydown="key"
  >
    <svg v-if="W && H" :width="W" :height="H" :viewBox="`0 0 ${W} ${H}`" aria-hidden="true">
      <template v-for="v in values" :key="`h${v}`">
        <line class="gh" :x1="geo.x0" :x2="W" :y1="Math.round(Y(v)) + .5" :y2="Math.round(Y(v)) + .5" />
        <text v-if="!nothing || (!v && !loading)" :x="geo.x0 - 10" :y="Math.round(Y(v)) + 4.5" text-anchor="end">{{ onAxis(v) }}</text>
      </template>
      <text v-for="k in tickLabels" :key="`t${k.t}`" :x="X(k.t)" :y="H - 7" text-anchor="middle">{{ k.label }}</text>
      <text v-if="endLabel" :x="W" :y="H - 7" text-anchor="end">{{ endLabel }}</text>

      <template v-if="nothing">
        <template v-if="empty && !loading">
          <rect class="mask" :x="(geo.x0 + W) / 2 - emptyW / 2" :y="Math.round((geo.y0 + geo.y1) / 2) - 14" :width="emptyW" height="28" />
          <text class="nodata" :x="(geo.x0 + W) / 2" :y="Math.round((geo.y0 + geo.y1) / 2) + 5" text-anchor="middle">{{ empty }}</text>
        </template>
      </template>
      <template v-else>
        <rect v-if="brush" class="span" :x="brush.x" :y="geo.y0" :width="brush.w" :height="geo.y1 - geo.y0" />
        <template v-if="band">
          <line class="gh" :x1="geo.x0" :x2="W" :y1="Math.round(geo.y1) + .5" :y2="Math.round(geo.y1) + .5" />
          <!-- the bars' own scale, with the legend's bar mark: not the lines' axis going on -->
          <rect class="bar" :x="geo.x0 - 10 - textWidth(bandLabel) - 14" :y="Math.round(geo.y1 - bandH) - 4.5" width="8" height="10" />
          <text :x="geo.x0 - 10" :y="Math.round(geo.y1 - bandH) + 4.5" text-anchor="end">{{ bandLabel }}</text>
          <rect v-for="b in bars" :key="'b' + b.t" class="bar" :x="b.x" :y="b.y" :width="b.w" :height="b.h" />
        </template>
        <template v-for="s in drawn" :key="'a' + s.id"><path v-if="s.area" class="area" :d="s.area" /></template>
        <template v-for="s in drawn" :key="s.id">
          <path :class="[s.second ? 's2' : 's1', { dashed: s.dashed }]" :d="s.d" />
          <path v-if="s.alone" class="alone" :class="s.second ? 's2' : 's1'" :d="s.alone" />
        </template>
        <template v-if="read">
          <line class="xh" :x1="read.x" :x2="read.x" :y1="geo.y0" :y2="geo.y1" />
          <template v-for="r in read.rows" :key="r.id">
            <template v-if="r.y != null">
              <circle class="halo" :cx="read.x" :cy="r.y" r="6" />
              <circle :class="r.second ? 'd2' : 'd1'" :cx="read.x" :cy="r.y" r="4" />
            </template>
          </template>
        </template>
        <template v-if="now">
          <circle class="halo" :cx="now.x" :cy="now.y" r="6" />
          <circle class="d1" :cx="now.x" :cy="now.y" r="4" />
        </template>
      </template>
    </svg>
    <div v-if="read" ref="tip" class="tip" :style="tipStyle">
      <p class="t">{{ read.time }}</p>
      <p v-for="r in read.rows" :key="r.id" class="r"><i :class="{ s2: r.second, dashed: r.dashed, bar: r.bar }" /><b>{{ r.value }}</b> {{ r.label }}</p>
    </div>
    <span :id="descId" class="vh">Arrow keys read the values.{{ zoom ? ' Shift and the arrows pick a time, Enter zooms to it.' : '' }}</span>
    <span class="vh" aria-live="polite">{{ spoken }}</span>
  </div>
</template>

<style scoped>
.chart-box { position: relative; flex: 1 1 96px; min-height: 96px; min-width: 0; margin-top: 14px; outline: none; touch-action: pan-y; user-select: none; -webkit-user-select: none; }
.chart-box.fixed { flex: none; min-height: 0; }
.chart-box:focus-visible { box-shadow: 0 0 0 2px var(--card), 0 0 0 4px var(--ink3); border-radius: 4px; }
svg { position: absolute; inset: 0; overflow: visible; }
.gh { stroke: var(--grid); }
text { fill: var(--ink3); font: 400 var(--t-label) var(--text); font-variant-numeric: tabular-nums; }
.s1, .s2 { fill: none; stroke-width: 1.5px; stroke-linecap: butt; stroke-linejoin: round; }
.area { fill: var(--area); stroke: none; }
.alone { stroke-width: 4px; stroke-linecap: round; }
.s1 { stroke: var(--ink); }   /* the main line is white (12-02, her ask) */
.s2 { stroke: var(--series2); }
.dashed { stroke-dasharray: 4 4; }
.halo { fill: var(--card); }
.d1 { fill: var(--ink); }
.d2 { fill: var(--series2); }
.xh { stroke: var(--ink3); }
.span { fill: var(--brush); }
.bar { fill: var(--ink3); opacity: .5; }
.mask { fill: var(--card); }
.nodata { fill: var(--ink2); font-size: var(--t-sec); }
.tip { position: absolute; z-index: 2; padding: 8px 12px 9px; border-radius: var(--radius); background: var(--tip); box-shadow: var(--float); pointer-events: none; font-size: var(--t-sec); }
.tip .t { margin-bottom: 3px; font-size: var(--t-label); color: var(--ink3); font-variant-numeric: tabular-nums; white-space: nowrap; }
.tip .r { display: flex; align-items: baseline; gap: 7px; white-space: nowrap; color: var(--ink2); line-height: 1.6; }
.tip .r i { display: inline-block; width: 12px; height: 2px; background: var(--ink); transform: translateY(-4px); }
.tip .r i.s2 { background: var(--ink3); }
.tip .r i.dashed { height: 0; background: none; border-top: 2px dashed var(--ink3); }
.tip .r i.bar { width: 8px; height: 10px; background: var(--ink3); opacity: .5; transform: translateY(1px); }
.tip .r b { font-weight: 500; color: var(--ink); font-variant-numeric: tabular-nums; }
</style>
