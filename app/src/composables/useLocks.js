
/** The default namespace permits live in (server/src/locks.rs NAMESPACE). */
export const LOCKS_NAMESPACE = 'queen-locks'
/** Prefix of a named Queen namespace's lock KV namespace (`queen-locks.<ns>`). */
export const LOCKS_NAMESPACE_PREFIX = 'queen-locks.'

/** Whether `ns` is `queen-locks` or `queen-locks.<namespace>`. */
export function isLocksNamespace(ns) {
  return ns === LOCKS_NAMESPACE
    || (typeof ns === 'string' && ns.startsWith(LOCKS_NAMESPACE_PREFIX) && ns.length > LOCKS_NAMESPACE_PREFIX.length)
}

/** The Queen namespace a locks KV namespace belongs to (`''` for `queen-locks`). */
export function lockAppNamespace(kvNs) {
  if (typeof kvNs !== 'string' || kvNs === LOCKS_NAMESPACE) return ''
  return kvNs.startsWith(LOCKS_NAMESPACE_PREFIX) ? kvNs.slice(LOCKS_NAMESPACE_PREFIX.length) : ''
}

/**
 * The `POST /api/v1/resources/kv/list` body for one page of permits.
 *
 * `prefix` is the start of a lock's NAME. Optional fields are omitted rather
 * than sent empty, as in useKvView.kvListBody.
 */
export function locksListBody({ namespace = LOCKS_NAMESPACE, prefix = '', after = null, limit = null } = {}) {
  const body = { namespace: namespace || LOCKS_NAMESPACE, includeExpired: false }
  if (typeof prefix === 'string' && prefix !== '') body.prefix = prefix
  if (typeof after === 'string' && after !== '') body.after = after
  if (Number.isFinite(limit)) body.limit = limit
  return body
}

/**
 * `<name>#<slot>` → `{name, slot}`, or null for a key that is not a permit's.
 * The slot is the plain decimal the broker writes: `#07` and `#+7` are not it.
 */
export function splitPermitKey(key) {
  if (typeof key !== 'string') return null
  const at = key.lastIndexOf('#')
  if (at <= 0) return null
  const digits = key.slice(at + 1)
  if (!/^(0|[1-9][0-9]{0,3})$/.test(digits)) return null
  return { name: key.slice(0, at), slot: Number(digits) }
}

/**
 * One row of the KV listing as a permit.
 *
 * `foreign: true` marks a row that is in the namespace and is not a permit the
 * broker wrote: a key without a slot, or a value with no owner field at all.
 * It still occupies its key, so it is listed, as a row and not as a lock.
 */
export function permitOf(row, kvNamespace = LOCKS_NAMESPACE) {
  if (!row || typeof row !== 'object' || typeof row.key !== 'string') return null
  const parts = splitPermitKey(row.key)
  const value = row.value && typeof row.value === 'object' && !Array.isArray(row.value) ? row.value : null
  const owner = value && typeof value.owner === 'string' && value.owner !== '' ? value.owner : null
  const since = value && typeof value.since === 'string' && value.since !== '' ? value.since : row.updatedAt
  const kvNs = kvNamespace || LOCKS_NAMESPACE
  return {
    key: row.key,
    name: parts ? parts.name : row.key,
    namespace: lockAppNamespace(kvNs),
    kvNamespace: kvNs,
    slot: parts ? parts.slot : null,
    owner,
    token: Number.isFinite(row.version) ? row.version : null,
    since: since ?? null,
    renewedAt: row.updatedAt ?? null,
    expiresAt: row.expiresAt ?? null,
    foreign: !parts || !value || !('owner' in value),
  }
}

/**
 * A page of the listing as permits, each told whether its lock is a semaphore
 * as far as this page can see: a slot above 0, or a second permit of the same
 * name on the page. A semaphore with one holder in slot 0 reads as a lock,
 * which is what it is at that moment; the limit is stored nowhere to ask.
 */
export function permitsOf(rows, kvNamespace = LOCKS_NAMESPACE) {
  const permits = (Array.isArray(rows) ? rows : []).map((r) => permitOf(r, kvNamespace)).filter(Boolean)
  const count = new Map()
  for (const p of permits) {
    if (p.slot !== null) count.set(p.name, (count.get(p.name) || 0) + 1)
  }
  return permits.map((p) => ({
    ...p,
    shared: p.slot !== null && (p.slot > 0 || count.get(p.name) > 1),
  }))
}
