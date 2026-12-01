// How many keys the KV namespaces hold, from the exact counts that
// `GET /api/v1/resources/kv/namespaces` gives (every row, expired ones
// awaiting sweep included). Pure: no Vue (test/kv-side.test.js).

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
