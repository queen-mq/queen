// The columns of a table, said by its page, for the class `cols`:
//   { key, label, title?, w, n, level?, left? }
// `w` is a column's width on a wide card and `n` on a narrow one, where a
// column without it goes. The first is the row's name. `level` is a share,
// drawn as a level with its number; `left` is words, not a number.
// Pure: test/ui-lists.test.js.

/** A column: its widths in px, the same on both cards unless told. */
export const col = (key, label, w, n = w, more = {}) => ({ key, label, title: '', w: `${w}px`, n: n ? `${n}px` : null, ...more })
/** The column of the rows' names: it takes the room the others leave. */
export const nameCol = (label, more = {}) => ({ key: 'name', label, title: '', w: 'minmax(0, 1fr)', n: 'minmax(0, 1fr)', ...more })

/** The widths, for the style of the list; `pc` is the room of a share's number. */
export const gridOf = (columns, pc = 0) => ({
  '--w': columns.map((c) => c.w).join(' '),
  '--n': columns.filter((c) => c.n).map((c) => c.n).join(' '),
  ...(pc ? { '--pc': `${pc}px` } : {}),
})

/** The class of a column's cells, and of its name. */
export const colClass = (c, i) => ({ r: i > 0 && !c.level && !c.left, share: !!c.level, 'c-wide': !c.n })

/** What stands in each column while the rows are read (QSkelRows `cols`). */
export const skelOf = (columns) => columns.map((c, i) => {
  if (!i) return '62%'
  const cls = c.n ? '' : 'c-wide'
  if (c.level) return { w: '78%', cls: `share ${cls}`.trim() }
  return c.left ? { w: '60%', cls } : { r: Math.max(14, Math.min(40, parseInt(c.w, 10) - 20)), cls }
})
