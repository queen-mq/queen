// What every floating part shares (menus, sheets, dialogs): where they are
// drawn, the page behind a sheet that must not scroll, and which one the
// Escape key closes (the last one opened, and only that one).
import { inject, onBeforeUnmount, provide, ref, shallowRef, watch } from 'vue'

const ROOT = Symbol('overlay root')

/** A dialog is in the browser's top layer: what opens inside it must be drawn inside it. */
export function provideOverlayRoot(el) { provide(ROOT, el) }
export function useOverlayRoot() { return inject(ROOT, null) || shallowRef('body') }

// ---- Escape: one thing at a time ----
const stack = []   // [{ close, modal }], the last one on top
function onKey(e) {
  if (e.key !== 'Escape' || e.defaultPrevented || !stack.length) return
  // A field that holds words, or a chart with a span picked, has its own use for it.
  if (e.target.closest?.('[data-own-esc]')) return
  const top = stack[stack.length - 1]
  e.preventDefault()
  e.stopPropagation()
  top.close()
}
/**
 * While `open` is true, Escape calls `close` (if nothing was opened after it).
 * `modal`: a dialog. It has to be here too: what is under it would close in its
 * place. `under`: a part of the page, which goes below an open dialog even
 * when it opens after it.
 */
export function useEscape(open, close, { modal = false, under = false } = {}) {
  const entry = { close: () => close(), modal }
  const off = () => {
    const i = stack.indexOf(entry)
    if (i >= 0) stack.splice(i, 1)
    if (!stack.length) document.removeEventListener('keydown', onKey, true)
  }
  watch(open, (on) => {
    off()
    if (!on) return
    const over = under ? stack.findIndex((x) => x.modal) : -1
    stack.splice(over < 0 ? stack.length : over, 0, entry)
    document.addEventListener('keydown', onKey, true)
  }, { immediate: true })
  onBeforeUnmount(off)
}
/** Something is open over the page (more than `but` things): the page's own keys wait. */
export const overlayOpen = (but = 0) => stack.length > but || !!document.querySelector('dialog[open]')

// ---- the page behind a sheet stays where it is ----
let locks = 0
export function useScrollLock(on) {
  let mine = false
  const set = (want) => {
    if (want === mine) return
    mine = want
    locks += want ? 1 : -1
    document.documentElement.style.overflow = locks ? 'hidden' : ''
  }
  watch(on, (v) => set(!!v), { immediate: true })
  onBeforeUnmount(() => set(false))
}

/** The controls inside an element that Tab reaches, in order. */
export function focusables(el) {
  if (!el) return []
  return [...el.querySelectorAll('a[href], button:not(:disabled), input:not(:disabled), select:not(:disabled), textarea:not(:disabled), [tabindex]:not([tabindex="-1"])')]
    .filter((x) => x.offsetParent !== null || x === document.activeElement)
}

/** An id that is this component's own, for aria attributes. */
let ids = 0
export function useId(prefix = 'q') { return ref(`${prefix}-${++ids}`).value }
