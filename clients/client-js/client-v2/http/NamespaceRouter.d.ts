/**
 * Namespace-aware client routing (`loadBalancingStrategy: 'namespace'`).
 */

/** Broker routing map endpoint. */
export declare const ROUTES_PATH: '/api/v1/namespaces'
/** Response header naming the raft group that served the request. */
export declare const GROUP_HEADER: 'x-queen-group'
/** Response header naming the node that leads that group, when known. */
export declare const GROUP_LEADER_HEADER: 'x-queen-group-leader'
/** Response header naming the sub-cluster that served the request. */
export declare const SUB_CLUSTER_HEADER: 'x-queen-sub-cluster'
/** Response header naming the node that leads that sub-cluster. */
export declare const SUB_CLUSTER_LEADER_HEADER: 'x-queen-sub-cluster-leader'
/** Error code returned when a request reached a group that does not own its object. */
export declare const WRONG_GROUP_CODE: 'wrong_group'
/** Partition ID group bit shift (group g >= 1 starts at g << 40n). */
export declare const PID_GROUP_SHIFT: 40n
/** Maximum number of group / sub-cluster IDs (0..4095). */
export declare const MAX_GROUPS: 4096

/** What a request names that the broker routes it by. */
export interface RouteHint {
  leaseId?: string | null | undefined
  partitionId?: string | number | bigint | null | undefined
  queue?: string | null | undefined
  namespace?: string | null | undefined
  kvNamespace?: string | null | undefined
}

/** One node of a raft group / sub-cluster in the routing map. */
export interface RouteNode {
  id: number
  address: string
  voter: boolean
}

/** One raft group / sub-cluster's membership and leader in the routing map. */
export interface GroupRoute {
  group: number
  leader: number | null
  hasLeader: boolean
  nodes: RouteNode[]
}

/** Configuration of the `namespace` load-balancing strategy (`QueenConfig.namespaceRouting`). */
export interface NamespaceRoutingOptions {
  /** Periodic map refresh interval in milliseconds (default 60000). */
  refreshMillis?: number | undefined
  /** Minimum gap between reactive refreshes triggered by headers or errors (default 500). */
  minRefreshGapMillis?: number | undefined
  /** How long a failed routed node is skipped before retrying (default `healthRetryAfterMillis` / 5000). */
  suspectMillis?: number | undefined
  /** Route to group members rather than leader only (default `true`). */
  members?: boolean | undefined
  /** With `members`, prefer followers over the leader (default `true`). */
  followers?: boolean | undefined
  /** With `members`, stick to one node per group for this router's life (default `true`). */
  sticky?: boolean | undefined
  /** Seed for sticky selection (default random). */
  seed?: number | undefined
  /** Route only to nodes whose address matches one of the configured URLs (default `false`). */
  knownUrlsOnly?: boolean | undefined
  /** Force leader-only routing (equivalent to `members: false`). */
  leaderOnly?: boolean | undefined
}

/** Constructor options of `NamespaceRouter`. */
export interface NamespaceRouterOptions extends NamespaceRoutingOptions {
  /** Configured seed broker URLs. */
  urls?: string[] | undefined
  /** Fetches `GET /api/v1/namespaces` from any node. */
  fetch?: ((signal?: AbortSignal) => Promise<unknown>) | undefined
  /**
   * Fetches `GET /api/v1/namespaces` from the node at `url`. A node the map
   * named is used only after it has answered this once; without `probe`, at once.
   */
  probe?: ((url: string, signal?: AbortSignal) => Promise<unknown>) | undefined
}

/** Extract the group number from a lease ID tag (`g<g>.<tail>`), or `null` when untagged/invalid. */
export declare function groupOfLease(lease: string | null | undefined): number | null

/** Extract the group number from a decimal unsigned partition ID (`n >> 40n`), or `null` when below range or invalid. */
export declare function groupOfPartitionId(pid: string | number | bigint | null | undefined): number | null

/** Map a KV namespace to the Queen namespace it belongs to (`''` for default). */
export declare function namespaceOfKV(kvNs: string | null | undefined): string

/** The broker's routing map for the client's tenant (`GET /api/v1/namespaces`). */
export declare class RouteMap {
  constructor(init?: {
    version?: string | undefined
    defaultGroup?: number | undefined
    namespaces?: Map<string, number> | Record<string, number> | undefined
    queues?: Map<string, string> | Record<string, string> | undefined
    groups?: Map<number, GroupRoute> | Record<number, GroupRoute> | undefined
  })
  get version(): string
  get defaultGroup(): number
  get namespaces(): Map<string, number>
  get queues(): Map<string, string>
  get groups(): Map<number, GroupRoute>
  /** Resolve the group / sub-cluster for `hint` (precedence: leaseId, partitionId, queue, namespace, kvNamespace, defaultGroup). */
  groupOf(hint?: RouteHint | null): number
}

/** Parse a `GET /api/v1/namespaces` response body (object, JSON string, or UTF-8 bytes) into a `RouteMap`. */
export declare function parseRouteMap(body: unknown): RouteMap

/** Client-side namespace router. */
export declare class NamespaceRouter {
  constructor(options?: NamespaceRouterOptions)
  /** The current routing map, or `null` before the first refresh completes. */
  get map(): RouteMap | null
  /** Number of completed reads of the routing map. */
  get reads(): number
  /** Start background refreshes of the routing map. */
  start(): void
  /** Look at the headers of any answer: the first one that names a sub-cluster starts the router. */
  wake(headers: Headers | Record<string, string | undefined> | null | undefined): void
  /** Stop background refreshes and abort any in-flight refresh. */
  close(): void
  /** Fetch and apply the routing map now. */
  refresh(): Promise<RouteMap>
  /** Select `{ url, group }` for `hint`, or `null` to fall back to any node. */
  route(hint?: RouteHint | null): { url: string; group: number } | null
  /** Observe response headers from a routed request to detect failovers or stale maps. */
  observe(base: string, group: number, headers: Headers | Record<string, string | undefined> | null | undefined): void
  /** Mark `base` suspected for `suspectMillis` and schedule a refresh. */
  failed(base: string): void
  /** Schedule a refresh after a `wrong_group` refusal. */
  wrongGroup(): void
}

/** Build a route hint for a push batch (first item's queue). */
export declare function pushRoute(items: ReadonlyArray<{ queue?: string | null | undefined }> | null | undefined): RouteHint | null

/** Build a route hint for a pop / consume (queue or discovery namespace). */
export declare function popRoute(queue?: string | null, namespace?: string | null): RouteHint

/** Build a route hint for a transaction bundle. */
export declare function transactionRoute(
  operations?: ReadonlyArray<Record<string, any>> | null,
  requiredLeases?: ReadonlyArray<string> | null,
  kv?: ReadonlyArray<{ ns?: string }> | null,
  timers?: ReadonlyArray<{ queue?: string }> | null
): RouteHint | null

/** Build a route hint for a feed read (explicit namespace or first literal non-glob queue). */
export declare function feedRoute(options?: { namespace?: string | null; queues?: ReadonlyArray<string> | null } | null): RouteHint | null
