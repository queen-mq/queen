// How wide the window is, for the few things a style cannot decide: where a
// detail opens, whether a list scrolls inside its card, where a menu goes.
// The same widths as the styles (styles/tokens.css names them).
import { ref } from 'vue'

function match(query) {
  const media = typeof window !== 'undefined' && window.matchMedia ? window.matchMedia(query) : null
  const on = ref(media?.matches === true)
  media?.addEventListener?.('change', (e) => { on.value = e.matches })
  return on
}

/** Up to 719 px: the bar at the top, the main pages at the bottom. */
export const isPhone = match('(max-width: 719.98px)')
/** Up to 899 px: search and the time are as short as on a phone. */
export const isNarrow = match('(max-width: 899.98px)')
/** Up to 1179 px: cards stack and the page scrolls; a detail is a sheet. */
export const isStacked = match('(max-width: 1179.98px)')
/** 1280 px and up: the whole sidebar. Below it, the rail (or the phone's bars). */
export const hasSidebar = match('(min-width: 1280px)')
/** Trial 12-02: the one-column sidebar (the rail) at every width above a phone. */
export const oneColumn = true
/** A finger, not a mouse: nothing may need a hover. */
export const isTouch = match('(hover: none)')
