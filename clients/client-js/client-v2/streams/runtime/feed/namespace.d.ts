/** Default KV namespace for feed stream positions, layouts, descriptions, and snapshots. */
export declare const POSITION_NAMESPACE: 'queen-feed'

/**
 * KV namespace for feed stream state: `'queen-feed'` when `namespace` is empty,
 * else `'queen-feed.' + namespace`.
 */
export declare function positionNamespaceOf(namespace?: string | null): string

/** Validate an optional Queen namespace name (`^[a-z0-9][a-z0-9._-]{0,51}$`, not starting with `'queen-'`). */
export declare function requireNamespace(namespace?: string | null): string
