

/**
 * The `POST /api/v1/resources/kv/list` body for one page.
 *
 * Optional fields are OMITTED rather than sent empty: `prefix: ""` and
 * `after: ""` both mean "not given" to the broker, but a body that carries
 * them makes the request log read as though a filter were applied. `limit` is
 * passed straight through — the broker clamps it to 1..1000 and never rejects
 * it, so there is no second place for that number to live.
 */
export function kvListBody({ namespace, prefix = '', after = null, limit = null } = {}) {
  const body = { namespace: typeof namespace === 'string' ? namespace : '', includeExpired: true }
  if (typeof prefix === 'string' && prefix !== '') body.prefix = prefix
  if (typeof after === 'string' && after !== '') body.after = after
  if (Number.isFinite(limit)) body.limit = limit
  return body
}

const ENCODER = new TextEncoder()

/**
 * One row's value as bytes, or null when the row carries no value at all.
 *
 * `'value' in row` and not `row.value != null`: a stored JSON `null` is a
 * legitimate value four bytes long, and the ABSENCE of the field is what a
 * `keysOnly` page answers. Confusing the two would print "—" over a key that
 * really does hold `null`.
 */
export function valueBytes(row) {
  if (!row || typeof row !== 'object' || !('value' in row)) return null
  let text
  try {
    text = JSON.stringify(row.value)
  } catch {
    return null
  }
  if (typeof text !== 'string') return null
  return ENCODER.encode(text).length
}

/**
 * `{namespaces:[{namespace, keys}]}` → the selector's rows, IN THE ORDER THE
 * BROKER GAVE THEM (byte order), which is the order the list itself walks.
 * Re-sorting them in the browser would put the selector and the pages it opens
 * in two different orders for no gain.
 *
 * The bare array is accepted too: that is what the broker's namespace read
 * produces before the route wraps it (server/src/handlers/kv.rs).
 */
export function namespaceOptions(payload) {
  const raw = Array.isArray(payload) ? payload : (payload && Array.isArray(payload.namespaces) ? payload.namespaces : null)
  if (!raw) return []
  const rows = []
  for (const entry of raw) {
    const namespace = typeof entry?.namespace === 'string' ? entry.namespace : null
    if (!namespace) continue
    const keys = Number.isFinite(entry?.keys) ? entry.keys : null
    // The count is EXACT (a count(*) at the moment of the call), so it is
    // rendered in full with separators rather than abbreviated to "1.2M": the
    // approximate figure on this page is the header's, and only the header's.
    const label = keys === null
      ? namespace
      : `${namespace} · ${keys.toLocaleString('en-US')} ${keys === 1 ? 'key' : 'keys'}`
    rows.push({ namespace, keys, label })
  }
  return rows
}

/**
 * Is the tenant-wide footprint on the queue listing a MEASUREMENT this page can
 * print, or a zero the page on screen contradicts?
 *
 * `kvRows` / `kvBytes` ride on the queue listing, which is TTL-cached and
 * shared by every page, so it can be older than the namespace listing this page
 * has just fetched. A tenant that wrote its first keys after the listing was
 * read answers `kvRows: 0`, and the header would render a confident `0 keys`
 * next to a selector that says `30,000 in perf` — two numbers on one strip, one
 * of them certainly wrong.
 *
 * The namespace listing is the witness, and this page has already fetched it:
 * it counts every row. A zero it contradicts is not a measurement, so the page
 * prints nothing at all — `—` would be a claim of its own, and the honest
 * rendering of "not measured since" is silence. A genuinely empty tenant still
 * shows `0`, because then the two figures agree.
 */
export function sweeperUsageIsMeasured(kvRows, namespaces) {
  if (!Number.isFinite(kvRows)) return false
  if (kvRows > 0) return true
  const known = (Array.isArray(namespaces) ? namespaces : [])
    .reduce((n, o) => n + (Number.isFinite(o?.keys) ? o.keys : 0), 0)
  return known === 0
}

/**
 * The broker's own sentence for a refusal it minted, or null.
 *
 * The KV handlers answer `{error:<code>, reason:<identifier>, detail:<human>}`
 * (handlers/kv.rs err()), while api/errors.js describeApiError only knows the
 * proxy's `{error:<message>, code:<code>}` envelope — so on a 400
 * `kv_bad_namespace` the sentence that names what to fix is in a field the
 * shared formatter never reads. Views call this first and fall back to
 * describeApiError, exactly as views/Timers.vue does for the count route.
 */
export function kvRefusalText(err) {
  const body = err && typeof err.body === 'object' ? err.body : null
  if (!body) return null
  if (typeof body.detail === 'string' && body.detail) return body.detail
  if (typeof body.reason === 'string' && body.reason) return body.reason
  return null
}
