// The letter that stands for you, and where its middle is (YouMark.vue). Pure:
// test/frame.test.js.

/** The first letter or number of a name, small as in the word; '' without one. */
export const letterOf = (name) => (/[\p{L}\p{N}]/u.exec(name || '')?.[0] || '').toLowerCase()

/**
 * The middle of a letter's ink: how far right of where it starts, and how far
 * above its baseline. By its line, an "a" would sit low and an "f" high.
 */
export const inkMiddle = (m) => ({
  x: (m.actualBoundingBoxRight - m.actualBoundingBoxLeft) / 2,
  y: (m.actualBoundingBoxAscent - m.actualBoundingBoxDescent) / 2,
})
