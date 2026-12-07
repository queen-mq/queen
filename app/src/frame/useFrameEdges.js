// Marks every card of the page with the sides it has on the frame
// (frameEdges.js), as data-frame, which its lines read (parts.css .card).
// Once a frame of the window after anything moves: the window's size, a card
// that grows or goes, a page that is opened.
import { onBeforeUnmount, onMounted } from 'vue'
import { frameEdges } from './frameEdges.js'

export function useFrameEdges(root) {
  let raf = 0
  let sizes = null
  let changes = null

  function mark() {
    raf = 0
    const page = root.value
    if (!page) return
    const doc = document.documentElement
    // the top bar on a computer, a phone's bar; the column where there is one
    const bar = document.querySelector('.tb, .pbar')
    const rail = document.querySelector('aside.rail')
    const frame = {
      top: bar ? bar.getBoundingClientRect().height : 0,
      left: rail && rail.offsetParent !== null ? rail.getBoundingClientRect().right : 0,
      right: doc.clientWidth,
      bottom: doc.scrollHeight,
    }
    const x = window.scrollX
    const y = window.scrollY
    for (const card of page.querySelectorAll('.card')) {
      const r = card.getBoundingClientRect()
      const on = r.width && r.height ? frameEdges({ top: r.top + y, left: r.left + x, right: r.right + x, bottom: r.bottom + y }, frame) : ''
      if ((card.dataset.frame || '') !== on) {
        if (on) card.dataset.frame = on
        else delete card.dataset.frame
      }
      sizes.observe(card)
    }
  }
  const soon = () => { if (!raf) raf = requestAnimationFrame(mark) }

  onMounted(() => {
    sizes = new ResizeObserver(soon)
    sizes.observe(document.documentElement)
    changes = new MutationObserver(soon)
    changes.observe(root.value, { childList: true, subtree: true })
    window.addEventListener('resize', soon)
    soon()
  })
  onBeforeUnmount(() => {
    if (raf) cancelAnimationFrame(raf)
    sizes?.disconnect()
    changes?.disconnect()
    window.removeEventListener('resize', soon)
  })
}
