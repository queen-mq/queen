// What long lists share.
import { computed, ref, watch } from 'vue'
import { isStacked } from '@/frame/useLayout'

/**
 * A press anywhere on a row opens its page, as its link does: not on another
 * link or button of the row, and not while selecting its words. With ⌘ or
 * Ctrl it opens in a new tab.
 */
export function makeRowClick(router) {
  return (e, to) => {
    if (e.target.closest('a, button, input, label') || String(window.getSelection?.() || '')) return
    if (e.metaKey || e.ctrlKey) window.open(router.resolve(to).href, '_blank', 'noopener')
    else router.push(to)
  }
}

/**
 * The first rows of a list, and more when asked: 300 at a time where it
 * scrolls inside its card, 20 where the page itself scrolls, so what is under
 * it stays near. Another search starts over.
 *   const more = useMore(list, () => find.value)
 *   more.shown.value, more.left.value, more.show()
 */
export function useMore(list, reset = () => '', { wide = 300, stacked = 20 } = {}) {
  const pages = ref(1)
  const step = computed(() => (isStacked.value ? stacked : wide))
  watch([reset, isStacked], () => { pages.value = 1 })
  const shown = computed(() => list.value.slice(0, pages.value * step.value))
  return {
    shown,
    left: computed(() => Math.max(0, list.value.length - shown.value.length)),
    step,
    show: () => { pages.value += 1 },
    /** Enough rows that this one is there. */
    reach: (i) => { if (i >= 0) pages.value = Math.max(pages.value, Math.ceil((i + 1) / step.value)) },
  }
}
