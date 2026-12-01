<script>
let opened = 0 // menus opened so far: a later one may belong to an earlier one
</script>

<script setup>
// What opens from a button: a menu, a list of choices, a small panel. It sits
// against its button, 8 px inside the window at least, and turns over when
// there is no room on its side. On a phone it is a sheet at the bottom, under
// its own title. It closes on a choice (the slot's `close`), a press outside,
// Escape, and a change of page; Escape and a choice give the focus back.
//
// Keys: the arrows, Home and End go through its items; Tab past the last one
// closes it.
import { computed, nextTick, onBeforeUnmount, ref, watch } from 'vue'
import { useRoute } from 'vue-router'
import { isPhone, isTouch } from '@/frame/useLayout'
import { focusables, useEscape, useId, useOverlayRoot, useScrollLock } from './overlay'
import QIcon from './QIcon.vue'

const props = defineProps({
  open: { type: Boolean, default: false },
  side: { type: String, default: 'bottom-end' },  // bottom-start | bottom-end | top-start | top-end | right-end
  width: { type: Number, default: 216 },
  matchWidth: { type: Boolean, default: false },  // at least as wide as its button
  label: { type: String, required: true },        // what it is: its name, and its title on a phone
  role: { type: String, default: 'menu' },        // menu | listbox | dialog
  gap: { type: Number, default: 6 },
})
const emit = defineEmits(['update:open'])

const root = ref(null)
const panel = ref(null)
const target = useOverlayRoot()
const route = useRoute()
const id = useId('menu')
const sheet = computed(() => isPhone.value)
const isOpen = computed(() => props.open)

const trigger = () => root.value?.querySelector('[aria-haspopup]') || root.value?.firstElementChild
function close(back = true) {
  if (!props.open) return
  emit('update:open', false)
  if (back) nextTick(() => trigger()?.focus?.({ preventScroll: true }))
}
function toggle() { props.open ? close() : emit('update:open', true) }
useEscape(isOpen, () => close())
useScrollLock(computed(() => props.open && sheet.value))

// ---- where it goes ----
const EDGE = 8
const pos = ref(null)
function place() {
  const t = trigger()?.getBoundingClientRect()
  if (!t || sheet.value) { pos.value = null; return }
  const vw = document.documentElement.clientWidth
  const vh = window.innerHeight
  const width = Math.min(props.matchWidth ? Math.max(props.width, t.width) : props.width, vw - 2 * EDGE)
  const inside = (x) => Math.max(EDGE, Math.min(x, vw - EDGE - width))
  if (props.side.startsWith('right') && t.right + 10 + width <= vw - EDGE) {
    pos.value = { left: t.right + 10, bottom: Math.max(EDGE, vh - t.bottom), width, max: t.bottom - EDGE }
    return
  }
  const left = inside(props.side.endsWith('start') ? t.left : t.right - width)
  const below = vh - t.bottom - props.gap - EDGE
  const above = t.top - props.gap - EDGE
  const need = Math.min(panel.value?.scrollHeight || 240, 420)
  const up = props.side.startsWith('top') ? above >= need || above > below : below < need && above > below
  pos.value = up
    ? { left, bottom: vh - t.top + props.gap, width, max: above }
    : { left, top: t.bottom + props.gap, width, max: below }
}
const style = computed(() => {
  if (sheet.value) return null
  const p = pos.value
  if (!p) return { visibility: 'hidden' }
  return { left: `${p.left}px`, width: `${p.width}px`, maxHeight: `${Math.max(120, p.max)}px`, ...(p.top != null ? { top: `${p.top}px` } : { bottom: `${p.bottom}px` }) }
})

// A menu opened from inside this one is not outside it.
const order = ref(0)
function outside(e) {
  const other = e.target.closest?.('.menu-layer')
  if (other && Number(other.dataset.order) > order.value) return
  if (!panel.value?.contains(e.target) && !root.value?.contains(e.target)) close(false)
}
function bind(on) {
  const doc = on ? 'addEventListener' : 'removeEventListener'
  document[doc]('pointerdown', outside, true)
  window[doc]('scroll', place, true)
  window[doc]('resize', place)
}
watch(isOpen, async (on) => {
  bind(on)
  if (!on) return
  order.value = ++opened
  await nextTick()
  place()
  await nextTick()
  // A field is focused only with a mouse: on a phone it would open the keyboard.
  const el = panel.value
  const first = el?.querySelector('[data-first], [aria-checked="true"], [aria-selected="true"]') || focusables(el).find((x) => !(isTouch.value && x.tagName === 'INPUT') && !x.hasAttribute('data-close'))
  ;(first || el)?.focus?.({ preventScroll: true })
}, { immediate: true })
onBeforeUnmount(() => bind(false))
watch(() => route.fullPath, () => close(false))
watch(sheet, place)

function keys(e) {
  const typing = /^(INPUT|TEXTAREA)$/.test(e.target.tagName)
  const all = focusables(panel.value)
  const at = all.indexOf(document.activeElement)
  if (e.key === 'Tab') {
    if ((!e.shiftKey && at === all.length - 1) || (e.shiftKey && at <= 0)) { e.preventDefault(); close() }
    return
  }
  const to = { ArrowDown: at + 1, ArrowUp: at - 1, Home: 0, End: all.length - 1 }[e.key]
  if (to === undefined || (typing && e.key !== 'ArrowDown' && e.key !== 'ArrowUp')) return
  e.preventDefault()
  all[Math.max(0, Math.min(all.length - 1, to))]?.focus()
}
</script>

<template>
  <span ref="root" class="menu-root">
    <slot name="trigger" :open="open" :toggle="toggle" :attrs="{ 'aria-haspopup': role, 'aria-expanded': open, 'aria-controls': open ? id : undefined }" />
    <Teleport :to="target">
      <Transition :name="sheet ? 'sheet' : 'fade'">
        <div v-if="open" :id="id" class="menu-layer" :class="{ sheet }" :data-order="order">
          <div v-if="sheet" class="menu-scrim" @click="close()" />
          <div ref="panel" class="menu scroll" :role="role" :aria-label="label" tabindex="-1" :style="style" @keydown="keys">
            <div v-if="sheet" class="menu-title">
              <span class="t-title">{{ label }}</span>
              <button class="iconbtn" type="button" data-close aria-label="Close" @click="close()"><QIcon name="close" /></button>
            </div>
            <slot :close="close" />
          </div>
        </div>
      </Transition>
    </Teleport>
  </span>
</template>

<style>
.menu-root { display: contents; }
/* The level is the layer's, not only the menu's. While the layer fades it is a
   group of its own, and a level inside it counts for nothing outside: the
   sidebar was drawn over the menu until the fade ended. */
.menu-layer { position: relative; z-index: 60; }
.menu { position: fixed; z-index: 60; padding: 5px; border-radius: var(--radius); background: var(--tip); box-shadow: var(--float); overflow: hidden auto; outline: none; color: var(--ink); text-align: left; white-space: normal; }
.menu .mi {
  display: flex; align-items: center; gap: 12px; width: 100%; min-height: 36px; padding: 6px 12px; border-radius: var(--inner);
  font-size: var(--t-sec); font-weight: 500; line-height: 1.35; color: var(--ink); text-align: left;
}
.menu .mi:hover { background: var(--hover); }
.menu .mi:focus-visible { outline: none; box-shadow: inset 0 0 0 2px var(--ink3); }
.menu .mi:disabled { color: var(--ink3); background: none; }
.menu .mi > .ico { color: var(--ink2); }
.menu .mi .note { margin-left: auto; padding: 0; font-weight: 400; color: var(--ink3); white-space: nowrap; }
.menu .mi[aria-checked='true'], .menu .mi[aria-selected='true'] { background: var(--hover); }
.menu .sep { display: block; height: 1px; margin: 5px 12px; background: var(--line); }
.menu .say { padding: 8px 12px 6px; font-size: var(--t-label); line-height: 1.45; color: var(--ink3); }
.menu .field { background: var(--ctl2); }

/* on a phone: a sheet, with room for a thumb */
.menu-layer.sheet { position: fixed; inset: 0; }
.menu-scrim { position: absolute; inset: 0; background: var(--scrim); }
.menu-layer.sheet .menu {
  position: absolute; inset: auto 0 0; width: auto; max-height: 85dvh; padding: 6px 10px calc(14px + env(safe-area-inset-bottom));
  border-radius: 16px 16px 0 0; overscroll-behavior: contain;
}
.menu-title { display: flex; align-items: center; justify-content: space-between; padding: 4px 0 6px 12px; }
.menu-layer.sheet .mi { min-height: 48px; font-size: var(--t-body); }
.sheet-enter-active, .sheet-leave-active { transition: opacity .18s ease; }
.sheet-enter-active .menu, .sheet-leave-active .menu { transition: transform .22s var(--rise); }
.sheet-enter-from, .sheet-leave-to { opacity: 0; }
.sheet-enter-from .menu, .sheet-leave-to .menu { transform: translateY(40px); }
</style>
