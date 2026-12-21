/**
 * QueenMQ Client - Entry Point
 *
 * One npm package for everything:
 *   import { Queen, Stream, tokenBucketGate, slidingWindowGate } from 'queen-mq'
 *
 * The broker client (`Queen`, `Admin`) and the fluent streaming SDK
 * (`Stream`, `tokenBucketGate`, `slidingWindowGate`, plus all operator
 * classes) ship in the same package. ESM named exports + tree-shaking
 * mean bundlers (Vite, Rollup, webpack with `sideEffects:false`) can
 * drop the streaming code from your output if you only import broker
 * symbols.
 *
 * Streaming source lives under `./streams/` of this package.
 */

export { Queen } from './Queen.js'
export { Admin } from './admin/Admin.js'
export {
  NamespaceRouter,
  RouteMap,
  parseRouteMap,
  groupOfLease,
  groupOfPartitionId,
  namespaceOfKV,
  ROUTES_PATH,
  GROUP_HEADER,
  GROUP_LEADER_HEADER,
  SUB_CLUSTER_HEADER,
  SUB_CLUSTER_LEADER_HEADER,
  WRONG_GROUP_CODE,
  PID_GROUP_SHIFT,
  MAX_GROUPS
} from './http/NamespaceRouter.js'
// Client tokens: `queen.tokens.mint()` on the backend that holds a scoped key;
// `bearerToken` may be a function (TokenSource) on the device that uses one.
export { Tokens } from './tokens/Tokens.js'
export { TokenSource, expiresAtMs, CLIENT_TOKEN_PREFIX } from './utils/tokenSource.js'
// Locks and semaphores. Reached as `queen.lock()`, `queen.semaphore()` and
// `queen.locks`; the classes are exported for typing. `LOCK_NOT_HELD` is the
// `.code` of the error a guard throws for a handle that holds nothing, and of
// the reason `lock.signal` aborts with.
export { Lock, Locks, LOCK_NOT_HELD, LOCK_NAMESPACE, lockKVNamespace } from './locks/Locks.js'
// RAM-class queues (EPHEMERAL_QUEUES.md §4). Reached as `queen.ephemeral`; the
// class is exported for typing and for embedding it on a client of your own.
// The two `.code`s the family's 404s carry, which are NOT the same fact:
// `EPHEMERAL_UNSUPPORTED` is a broker or proxy older than 1.1 (the routes are
// not there), `EPHEMERAL_QUEUE_NOT_FOUND` is `depth` on a queue that does not
// exist. Branch on the code, never on the message.
export { Ephemeral, EPHEMERAL_UNSUPPORTED, EPHEMERAL_QUEUE_NOT_FOUND } from './ephemeral/Ephemeral.js'
export { CLIENT_DEFAULTS, QUEUE_DEFAULTS, CONSUME_DEFAULTS, POP_DEFAULTS, BUFFER_DEFAULTS } from './utils/defaults.js'
// Conflation degrade-loudly (PLAN_CONFLATION §4): a consumer that declares
// `.conflation(true)` against a broker older than 1.1.0 gets an error with this
// `.code`, so callers can branch on it (alert, fall back, exit) without
// matching on the message text.
export { CONFLATION_UNSUPPORTED } from './utils/conflation.js'
// The same degrade-loudly codes for routing (utils/routing.js): a pop with a
// where whose answer lacks the `filtered` echo, and a configure with `from`
// whose answer lacks its `route`, on a broker older than these features.
export { FILTERED_GROUPS_UNSUPPORTED, READING_QUEUES_UNSUPPORTED } from './utils/routing.js'

// Tenant feed — every push of the tenant's queues in log order (queen.feed()).
export { FeedReader, whereCondition, sinceToIso } from './feed/Feed.js'

// Streaming SDK — full source under ./streams/.
export { Stream } from './streams/Stream.js'
export { POSITION_NAMESPACE, positionNamespaceOf } from './streams/runtime/feed/namespace.js'
export { tokenBucketGate, slidingWindowGate } from './streams/helpers/rateLimiter.js'
