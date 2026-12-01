// Rows that never move while you look. The first order there is stays: a row
// that comes later goes last, one that leaves leaves its place to nobody, and
// one that comes back has its old place. A new page view starts over.
// Pure: test/ui-lists.test.js.

/** @returns {(list: any[], key: (x: any) => string) => any[]} the list, in its steady order */
export function makeSteady() {
  const place = new Map()
  return (list, key) => {
    for (const x of list) {
      const k = key(x)
      if (!place.has(k)) place.set(k, place.size)
    }
    return [...list].sort((a, b) => place.get(key(a)) - place.get(key(b)))
  }
}
