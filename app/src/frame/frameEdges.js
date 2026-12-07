// Which sides of a card lie on the frame: the top bar, the column, the
// window's right edge, the page's end (12-07, her ask: "every contour line of
// every page does not touch the screen, the top bar or the sidebar"). A card
// draws its right and bottom lines itself (parts.css .card); on a side that
// lies on the frame its line is not drawn, and the line that runs into that
// side stops 22 px short of it. Where two cards' lines meet they still meet.
// Pure: no Vue, no DOM (test/frame.test.js); useFrameEdges.js reads the boxes.

const NEAR = 2   // px: a box this close to the frame stands on it

/**
 * `card` and `frame` in the page's own coordinates (the window's, plus how far
 * it is scrolled): frame = { top, left, right, bottom }, the top bar's bottom,
 * the column's right edge, the window's width and the page's height.
 * Returns the sides on the frame, as data-frame's words: 'top left', or ''.
 */
export function frameEdges(card, frame) {
  const on = []
  if (Math.abs(card.top - frame.top) <= NEAR) on.push('top')
  if (card.left - frame.left <= NEAR) on.push('left')
  if (card.right >= frame.right - NEAR) on.push('right')
  if (card.bottom >= frame.bottom - NEAR) on.push('bottom')
  return on.join(' ')
}
