<script setup>
// What a row says in full. The list never moves:
//   on a wide window it takes the place of the card beside the list, and the
//   rest of that column only when it needs the room. What it says is measured
//   with its lists at their least height; `tall` takes the column at once.
//   `expand` adds a button that reads it across the page, its facts in one
//   column and its value in two;
//   below 1180 px it is a sheet over the page, the whole screen on a phone.
// × or Escape closes it (Escape first goes back from across the page).
import { computed, inject, nextTick, onBeforeUnmount, onMounted, ref, watch } from 'vue'
import { isPhone, isStacked } from '@/frame/useLayout'
import { focusables, useEscape, useId, useScrollLock } from './overlay'
import QIcon from './QIcon.vue'
import QMid from './QMid.vue'

const props = defineProps({
  icon: { type: String, required: true },
  title: { type: String, required: true },
  words: { type: Boolean, default: false },   // the title is words, not a name
  tall: { type: Boolean, default: false },
  expand: { type: Boolean, default: false },
})
const emit = defineEmits(['close'])

const board = inject('board')
const el = ref(null)
const wide = ref(false)
const id = useId('detail')

// ---- how tall: the card beside the list, or the whole column ----
function measure() {
  const box = el.value
  if (!box || isStacked.value) return
  if (props.tall) { board.size = 'tall'; return }
  const beside = box.closest('.board')?.querySelector(':scope > .b-side')
  if (!beside) { board.size = 'tall'; return }
  box.classList.add('measure')
  const needs = box.offsetHeight
  box.classList.remove('measure')
  board.size = needs <= beside.offsetHeight + 1 ? 'short' : 'tall'
}
let watcher = null
let queued = 0
const later = () => { cancelAnimationFrame(queued); queued = requestAnimationFrame(measure) }
const inner = ref(null)
onMounted(() => {
  board.open = true
  board.wide = false
  measure()
  watcher = new MutationObserver(later)
  watcher.observe(inner.value, { childList: true, subtree: true })
  window.addEventListener('resize', later)
})
onBeforeUnmount(() => {
  board.open = false
  board.wide = false
  watcher?.disconnect()
  cancelAnimationFrame(queued)
  window.removeEventListener('resize', later)
})
watch(() => [props.title, props.tall], () => { nextTick(measure) })
watch(isStacked, () => { wide.value = false; nextTick(measure) })
watch(wide, (w) => { board.wide = w })
watch(() => props.expand, (can) => { if (!can) wide.value = false })

// ---- a sheet: the page behind it waits ----
useScrollLock(isStacked)
const always = ref(true)
useEscape(always, () => { if (wide.value) wide.value = false; else emit('close') }, { under: true })
watch([isStacked, el], async ([stacked, box]) => {
  if (!stacked || !box) return
  await nextTick()
  if (!box.contains(document.activeElement)) box.focus({ preventScroll: true })
}, { immediate: true, flush: 'post' })
function keys(e) {
  if (e.key !== 'Tab' || !isStacked.value) return
  const all = focusables(el.value)
  if (!all.length) return
  const first = all[0]
  const last = all[all.length - 1]
  if (e.shiftKey && (document.activeElement === first || document.activeElement === el.value)) { e.preventDefault(); last.focus() }
  else if (!e.shiftKey && document.activeElement === last) { e.preventDefault(); first.focus() }
}
const across = computed(() => wide.value && !isStacked.value)
</script>

<template>
  <Teleport to="body" :disabled="!isStacked">
    <div class="detail-slot" :class="{ sheet: isStacked, full: isPhone, wide: across, short: board.size === 'short' && !across }">
      <div v-if="isStacked" class="detail-scrim" @click="emit('close')" />
      <section
        ref="el" class="card detail" :class="{ wide: across }" :role="isStacked ? 'dialog' : 'region'" :aria-modal="isStacked || undefined"
        :aria-labelledby="id" :tabindex="isStacked ? -1 : undefined" @keydown="keys"
      >
        <header class="card-h detail-h">
          <button v-if="isPhone" class="iconbtn back" type="button" aria-label="Back" @click="emit('close')"><QIcon name="left" /></button>
          <QIcon v-else :name="icon" />
          <h2 :id="id" class="dname" :class="words ? 't-title' : ['mono', { long: title.length > 22 }]" ><template v-if="words">{{ title }}</template><QMid v-else :text="title" /></h2>
          <span class="grow" />
          <slot name="tools" />
          <button v-if="expand && !isStacked" class="iconbtn" type="button" :aria-pressed="wide" :aria-label="wide ? 'Back beside the list' : 'Read it across the page'" :title="wide ? 'Back beside the list (Esc)' : 'Read it across the page'" @click="wide = !wide">
            <QIcon :name="wide ? 'narrow' : 'wide'" />
          </button>
          <button v-if="!isPhone" class="iconbtn" type="button" aria-label="Close" title="Close (Esc)" @click="emit('close')"><QIcon name="close" /></button>
        </header>
        <div ref="inner" class="detail-in"><slot :wide="across" /></div>
        <footer v-if="$slots.foot" class="card-f detail-f"><slot name="foot" /></footer>
      </section>
    </div>
  </Teleport>
</template>

<style>
.detail-slot { z-index: 2; display: flex; min-width: 0; min-height: 0; grid-column: 3; grid-row: 1 / -1; }
.detail-slot.short { grid-row: 1; }
.detail-slot.wide { grid-column: 1 / -1; grid-row: 1 / -1; }
.detail { flex: 1 1 0; min-width: 0; min-height: 0; overflow: hidden; }
/* measured with its lists at their least height */
.detail.measure { position: absolute; visibility: hidden; height: auto; width: 100%; }
.detail.measure :is(.detail-in, .list-b, .d-cols, .d-scroll) { flex: none; overflow: visible; }
.detail.measure .list-b > .line { flex: none; height: 36px; }
.detail.measure .list-b > [hidden] { display: grid !important; }
.detail-slot:has(> .detail.measure) { position: relative; }

.detail-h { gap: 10px; padding-right: 13px; }
.detail-h .iconbtn + .iconbtn { margin-left: -6px; }
.detail .dname { min-width: 0; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.detail .dname.mono { font-size: var(--t-body); font-weight: 500; }
.detail .dname.mono.long { font-size: var(--t-sec); }
.detail-in { flex: 1 1 0; min-height: 0; display: flex; flex-direction: column; overflow: hidden; }
.detail-f { gap: 8px; padding-top: 8px; padding-bottom: 8px; }
.detail-f .btn { min-width: 0; }

/* what it says, then its facts */
.d-b { flex: none; padding: 2px var(--pad) 14px; }
.d-on { margin-bottom: 10px; font-size: var(--t-sec); line-height: 1.45; color: var(--ink3); overflow-wrap: anywhere; }
.d-on.apart { display: flex; flex-wrap: wrap; column-gap: 14px; }
.d-say { display: flex; gap: 9px; font-size: var(--t-body); line-height: 1.5; overflow-wrap: anywhere; }
.d-say .ring { margin-top: 6px; }
.d-say + .d-say, .d-say + .d-why { margin-top: 6px; }
.d-why { font-size: var(--t-sec); line-height: 1.45; color: var(--ink2); overflow-wrap: anywhere; }
.d-b .dl { margin-top: 12px; }
.d-err { margin-top: 10px; padding: 10px 12px; border-radius: var(--inner); background: var(--ctl2); font: 400 var(--t-sec)/1.5 var(--mono); font-feature-settings: var(--code); color: var(--ink); overflow-wrap: anywhere; white-space: pre-wrap; }
/* several things in one fact, one a line */
.d-row { display: block; overflow-wrap: anywhere; }
/* the call behind it, on one line */
.d-api { display: flex; margin-top: 12px; }
.d-api .api { font-size: var(--t-label); color: var(--ink3); }
/* it scrolls when it is longer than its place */
.d-scroll { position: relative; flex: 1 1 0; min-height: 0; overflow: hidden auto; overscroll-behavior: contain; scrollbar-width: thin; scrollbar-color: var(--track) transparent; }
/* a block under the facts: a small table, or a chart */
.d-blk { position: relative; flex: none; border-top: 1px solid transparent; padding-bottom: 6px; }
.d-blk::after, .d-pay::after { content: ''; position: absolute; left: var(--pad); right: var(--pad); height: 1px; background: var(--line); pointer-events: none; top: -1px; }   /* stops at the panel's padding (12-02) */
.d-blk > .lab { height: 38px; }
.d-blk > .line { min-height: 34px; }
.d-blk.chart-in { display: flex; flex-direction: column; height: 252px; padding: 0 var(--pad) 12px; }
.d-blk.chart-in > .lab { padding: 0 0 6px; }

/* a value: its facts keep their height, the value takes the rest and scrolls */
.d-cols { position: relative; flex: 1 1 0; min-height: 0; display: flex; flex-direction: column; overflow: hidden auto; overscroll-behavior: contain; scrollbar-width: thin; scrollbar-color: var(--track) transparent; }
.d-l { flex: none; min-width: 0; }
.d-pay { flex: 1 1 0; min-height: 200px; min-width: 0; display: flex; flex-direction: column; position: relative; border-top: 1px solid transparent; }
.d-pay-h { flex: none; display: flex; align-items: center; gap: 12px; min-height: 40px; padding: 4px var(--pad); font-size: var(--t-label); color: var(--ink3); }
.d-pay-h .n { margin-left: 6px; }
.d-pay > .code { flex: 0 1 auto; min-height: 0; margin: 0 12px 12px; }
.detail.wide .d-cols { flex-direction: row; overflow: hidden; }
.detail.wide .d-l { position: relative; width: calc((100% - 2 * var(--gap)) / 3); overflow: hidden auto; scrollbar-width: thin; scrollbar-color: var(--track) transparent; }
.detail.wide .d-pay { border-top: 0; border-left: 1px solid var(--line); }
.detail.wide .d-pay > .code { font-size: var(--t-sec); }

/* a sheet: over the page, from the right; the whole screen on a phone */
.detail-slot.sheet { position: fixed; inset: 0; z-index: 40; justify-content: flex-end; }
.detail-scrim { position: absolute; inset: 0; background: var(--scrim); }
.detail-slot.sheet .detail { position: relative; flex: 0 1 560px; border-radius: 0; outline: none; box-shadow: var(--float); }
.detail-slot.full .detail { flex: 1 1 auto; box-shadow: none; padding-top: env(safe-area-inset-top); }
.detail-slot.full .detail-h { gap: 6px; padding-left: 8px; border-bottom: 1px solid var(--line); padding-bottom: 12px; margin-bottom: 12px; }
.detail-slot.sheet .detail-f { flex-wrap: wrap; padding-bottom: calc(10px + env(safe-area-inset-bottom)); }
.detail-slot.sheet :is(.d-cols, .detail-in) { position: relative; overflow-y: auto; }
.detail-slot.sheet .detail-in > * { flex-shrink: 0; }
.detail-slot.sheet .detail-in > :is(.d-cols, .d-scroll) { flex: 1 0 auto; overflow: visible; }
.detail-slot.sheet .d-pay { flex: 1 0 auto; min-height: 0; }
@media (prefers-reduced-motion: no-preference) {
  .detail-slot.sheet .detail { animation: detail-in .22s var(--rise); }
  .detail-slot.sheet .detail-scrim { animation: detail-back .18s ease; }
}
@keyframes detail-in { from { transform: translateX(32px); opacity: 0; } }
@keyframes detail-back { from { opacity: 0; } }
</style>
