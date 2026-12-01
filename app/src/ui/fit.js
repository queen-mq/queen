// A list that shows the rows that fit whole, and counts the rest. Rows come in
// groups (data-kind); a group's label (.lab) shows only with its first row. A
// group stops at the first row that does not fit, so no row is skipped.
//
//   <div class="list-b" v-fit="(out) => …">   out: { [kind]: rows left out }
//
// The arithmetic is `pickRows`, pure: test/ui-lists.test.js.

/**
 * @param {{ kind: string, cost: number, label?: number }[]} rows  in order: a
 *   row's least height, and the height its group's label takes (on the first
 *   row of a group only)
 * @param {number} room
 * @returns {{ shown: boolean[], out: Record<string, number> }}
 */
export function pickRows(rows, room) {
  const out = {}
  const started = new Set()
  let left = room
  const shown = rows.map((r) => {
    out[r.kind] ??= 0
    const need = r.cost + (started.has(r.kind) ? 0 : r.label || 0)
    if (out[r.kind] || need > left + 0.5) { out[r.kind]++; return false }
    started.add(r.kind)
    left -= need
    return true
  })
  return { shown, out }
}

function fit(el) {
  const state = el._fit
  if (!state || !el.isConnected) return
  const items = [...el.children].filter((x) => x.classList.contains('lab') || x.dataset.kind)
  const { overflowY, paddingTop, paddingBottom } = getComputedStyle(el)
  const off = el.clientHeight < 1 || overflowY === 'visible'
  for (const x of items) x.hidden = false
  if (off) { report(state, {}); return }
  const rows = []
  let label = null
  for (const x of items) {
    if (x.classList.contains('lab')) { label = x; continue }
    // A row that stretches gives its least height; one with its own text, the height it has.
    const basis = x.classList.contains('line') ? parseFloat(getComputedStyle(x).flexBasis) : NaN
    rows.push({ el: x, lab: label, kind: x.dataset.kind, cost: Number.isFinite(basis) ? basis : x.offsetHeight, label: label?.offsetHeight || 0 })
    label = null
  }
  const { shown, out } = pickRows(rows, el.clientHeight - parseFloat(paddingTop) - parseFloat(paddingBottom))
  const labs = new Map()
  let owner = null
  rows.forEach((r, i) => {
    if (r.lab) owner = r.lab
    if (owner) labs.set(owner, labs.get(owner) || shown[i])
    r.el.hidden = !shown[i]
  })
  for (const x of items) if (x.classList.contains('lab')) x.hidden = !labs.get(x)
  report(state, out)
}
function report(state, out) {
  const key = JSON.stringify(out)
  if (key === state.last) return
  state.last = key
  state.tell?.(out)
}

export const vFit = {
  mounted(el, { value }) {
    el._fit = { tell: value, last: '', watch: new ResizeObserver(() => fit(el)) }
    el._fit.watch.observe(el)
    document.fonts?.ready?.then(() => fit(el))
    fit(el)
  },
  updated(el, { value }) {
    if (!el._fit) return
    el._fit.tell = value
    fit(el)
  },
  beforeUnmount(el) {
    el._fit?.watch.disconnect()
    el._fit = null
  },
}
