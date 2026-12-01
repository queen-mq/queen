// A row of cells that says how much by its shade: five steps of grey over the
// ground, so a few paths draw it however many cells it has.
// Pure: test/ui-lists.test.js.

export const STEPS = 5

/**
 * The step of a value: 0 for none, up to 5. It follows the square root of its
 * share of the most, or every row but the busiest would look empty.
 */
export function stepOf(v, most) {
  const x = Number(v) || 0
  if (x <= 0 || !(most > 0)) return 0
  return Math.max(1, Math.min(STEPS, Math.ceil(Math.sqrt(x / most) * STEPS)))
}

/**
 * The paths of one row, a step each, in a box of one unit a cell and one
 * tall. A cell that is null is not known, and nothing is drawn for it.
 * @param {Array<number|null>} values
 * @param {number} most  the strongest cell there is, in any row
 * @param {number} [fill] how much of its unit a cell takes
 * @returns {Array<{ step: number, d: string }>}
 */
export function heatPaths(values, most, fill = 0.86) {
  const byStep = new Map()
  values.forEach((v, i) => {
    if (v === null || v === undefined) return
    const s = stepOf(v, most)
    byStep.set(s, `${byStep.get(s) || ''}M${i} 0h${fill}v1h-${fill}z`)
  })
  return [...byStep.entries()].sort((a, b) => a[0] - b[0]).map(([step, d]) => ({ step, d }))
}

/** Which cell is at a place 0..1 of the row; null outside it. */
export const cellAt = (place, count) => (place < 0 || place >= 1 || !count ? null : Math.floor(place * count))
