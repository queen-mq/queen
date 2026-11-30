// The KV page's sub sidebar — PURE functions, no Vue, no DOM (the useKvView.js
// convention), so `npm test` can assert them without a browser.
//
// THE LIST IS THE TENANT'S NAMESPACES, AND ONLY THAT. A fixed list, by name,
// each with the exact key count `GET /api/v1/resources/kv/namespaces` gives
// (every row, expired ones awaiting sweep included). A click opens one on the
// right and moves the highlight; nothing is ever inserted under it. The key
// prefix is a filter of the keys on the right (the page's tools row), not a
// level of this list.
//
// The column adds no request of its own: the namespace listing is the page's.

/**
 * Every key of every namespace: the sum of the listing's exact counts, or null
 * when a namespace came without one (a sum that skipped it would undercount
 * and still look exact).
 */
export function namespaceTotal(options) {
  const list = Array.isArray(options) ? options : []
  let total = 0
  for (const o of list) {
    if (!Number.isFinite(o?.keys)) return null
    total += o.keys
  }
  return total
}
