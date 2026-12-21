/**
 * Namespace scoping helpers for feed stream KV state (`queen-feed.<ns>`).
 */

/** Default KV namespace for feed stream positions, layouts, descriptions, and snapshots. */
export const POSITION_NAMESPACE = 'queen-feed'

const VALID_NAMESPACE_RE = /^[a-z0-9][a-z0-9._-]{0,51}$/

/**
 * KV namespace for feed stream state: `'queen-feed'` when `namespace` is empty,
 * else `'queen-feed.' + namespace`.
 */
export function positionNamespaceOf(namespace = '') {
  return namespace ? `${POSITION_NAMESPACE}.${namespace}` : POSITION_NAMESPACE
}

/**
 * Validate an optional Queen namespace name against the broker's rule:
 * `^[a-z0-9][a-z0-9._-]{0,51}$` and not starting with `'queen-'`.
 * Empty / null / undefined returns `''` (default namespace).
 */
export function requireNamespace(namespace) {
  if (namespace === undefined || namespace === null || namespace === '') return ''
  if (typeof namespace !== 'string' || !VALID_NAMESPACE_RE.test(namespace) || namespace.startsWith('queen-')) {
    throw new Error(
      `Stream.fromFeed: namespace must match ^[a-z0-9][a-z0-9._-]{0,51}$ and not start with "queen-", got ${JSON.stringify(namespace)}`
    )
  }
  return namespace
}
