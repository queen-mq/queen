// The time window (?range=, or ?from= and ?to=) goes with you from page to
// page: a link with no window of its own takes the one you are in. Going back
// to live on the same page drops it, and Back and Forward keep their own
// addresses. Pure: test/keep-window.test.js.

const FIELDS = ['range', 'from', 'to']
const has = (query) => FIELDS.some((k) => typeof query?.[k] === 'string' && query[k] !== '')

/** The query `to` should have, or null when it is right as it is. */
export function windowFor(to, from) {
  if (!from?.matched?.length || to.path === from.path) return null
  if (has(to.query) || !has(from.query)) return null
  const query = { ...to.query }
  for (const k of FIELDS) if (typeof from.query[k] === 'string' && from.query[k] !== '') query[k] = from.query[k]
  return query
}
