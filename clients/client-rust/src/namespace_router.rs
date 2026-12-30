//! Routing by namespace (`PLAN_NAMESPACES.md`, "Clients that route by
//! namespace"): a cluster with several raft groups keeps each namespace in one
//! group, and any node takes any request, sending it on to the group that
//! holds its objects (one hop when the node does not run that group, one more
//! when it does not lead it). A client that knows where everything lives sends
//! each request straight to that namespace's group instead.
//!
//! The broker publishes that map on `GET /api/v1/namespaces`: for the caller's
//! tenant, every placed namespace and its group, every queue configured into a
//! namespace of another group, the tenant's default group, each group's nodes
//! (client addresses) and leader, and a version of all of it. Every answer the
//! router serves names, in response headers (`x-queen-sub-cluster` /
//! `x-queen-group` and `x-queen-sub-cluster-leader` / `x-queen-group-leader`),
//! the group that served it and the node that leads that group, so a client
//! notices a stale map or a failover on the answers themselves.
//!
//! The map only ever saves a hop. The broker still routes and fences every
//! call, so a stale map costs a hop and never an error, and any failure here
//! (no map, a node that does not answer, a request a group refused) falls back
//! to any configured node.

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock, Weak};
use std::time::{Duration, Instant};

use serde::{Deserialize, Deserializer, Serialize};
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;

use crate::error::{Error, Result};

/// The broker's routing map endpoint.
pub const ROUTES_PATH: &str = "/api/v1/namespaces";
/// Response header naming the raft group that served an answer.
pub const GROUP_HEADER: &str = "x-queen-group";
/// Response header naming the node that leads that group, when known.
pub const GROUP_LEADER_HEADER: &str = "x-queen-group-leader";
/// Response header naming the sub-cluster that served an answer (preferred
/// over [`GROUP_HEADER`] when present).
pub const SUB_CLUSTER_HEADER: &str = "x-queen-sub-cluster";
/// Response header naming the sub-cluster's leader node (preferred over
/// [`GROUP_LEADER_HEADER`] when present).
pub const SUB_CLUSTER_LEADER_HEADER: &str = "x-queen-sub-cluster-leader";
/// Broker error code when a routed write reached the wrong raft group.
pub const WRONG_GROUP_CODE: &str = "wrong_group";

/// Group `g >= 1` numbers its partitions from `g << PID_GROUP_SHIFT`.
pub const PID_GROUP_SHIFT: u32 = 40;
/// Maximum raft group numbers a cluster may ever use (`server/src/namespaces.rs`).
pub const MAX_GROUPS: usize = 4096;

/// Default periodic map refresh interval (milliseconds).
const DEFAULT_REFRESH_MS: u64 = 60_000;
/// Default minimum gap between answer-triggered refreshes (milliseconds).
const DEFAULT_MIN_REFRESH_GAP_MS: u64 = 500;
/// Default duration a failed routed node stays suspected (milliseconds).
const DEFAULT_SUSPECT_MS: u64 = 5_000;
/// Per-refresh timeout for background map reads.
const REFRESH_TIMEOUT: Duration = Duration::from_secs(10);
/// A map read that failed is tried again this soon.
const READ_AGAIN: Duration = Duration::from_secs(5);
/// How long a node has to answer the router's question whether it is reachable.
const PROBE_TIMEOUT: Duration = Duration::from_secs(5);
/// An address that never answers is asked again at least this often.
const MAX_ASK_AGAIN: Duration = Duration::from_secs(60);

/// What a request names that the broker routes it by.
///
/// Precedence in [`RouteMap::group_of`] matches broker Part 5 (`1e88ed8c7`):
/// 1. `lease_id` (a lease — tagged or untagged — always names the group that leased it)
/// 2. `partition_id`
/// 3. `queue`
/// 4. `namespace`
/// 5. `kv_namespace`
/// 6. fallback: `default_group`
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub struct RouteHint {
    pub partition_id: Option<String>,
    pub lease_id: Option<String>,
    pub queue: Option<String>,
    pub namespace: Option<String>,
    pub kv_namespace: Option<String>,
}

impl RouteHint {
    /// Route by queue name.
    pub fn queue(queue: impl Into<String>) -> Self {
        Self {
            queue: non_empty(queue.into()),
            ..Default::default()
        }
    }

    /// Route by Queen namespace name (e.g. discovery pop or namespaced feed).
    pub fn namespace(namespace: impl Into<String>) -> Self {
        Self {
            namespace: non_empty(namespace.into()),
            ..Default::default()
        }
    }

    /// Route by KV namespace (including broker-owned `queen-locks.<ns>`,
    /// `queen-pg.<ns>`, `queen-feed.<ns>`).
    pub fn kv_namespace(kv_namespace: impl Into<String>) -> Self {
        Self {
            kv_namespace: non_empty(kv_namespace.into()),
            ..Default::default()
        }
    }

    /// Route by lease id (`g<g>.<tail>` or untagged default-group lease).
    pub fn lease_id(lease_id: impl Into<String>) -> Self {
        Self {
            lease_id: non_empty(lease_id.into()),
            ..Default::default()
        }
    }

    /// Route by decimal partition id.
    pub fn partition_id(partition_id: impl Into<String>) -> Self {
        Self {
            partition_id: non_empty(partition_id.into()),
            ..Default::default()
        }
    }

    /// Route an ack by both its partition id and lease id (lease takes precedence).
    pub fn ack(partition_id: impl Into<String>, lease_id: impl Into<String>) -> Self {
        Self {
            partition_id: non_empty(partition_id.into()),
            lease_id: non_empty(lease_id.into()),
            ..Default::default()
        }
    }
}

fn non_empty(s: String) -> Option<String> {
    (!s.is_empty()).then_some(s)
}

/// One node of a raft group: its id, client address and voter role.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RouteNode {
    pub id: u64,
    #[serde(default)]
    pub address: String,
    #[serde(default)]
    pub voter: bool,
}

/// One raft group's place in the routing map.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GroupRoute {
    pub group: usize,
    pub leader: Option<u64>,
    pub nodes: Vec<RouteNode>,
}

/// The broker's routing map for the client's tenant (`GET /api/v1/namespaces`).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct RouteMap {
    /// Changes whenever a placement, queue row, member or leader changes.
    pub version: String,
    /// Holds the tenant's default namespace (every unlisted queue / unplaced namespace).
    pub default_group: usize,
    /// Every placed namespace by its group.
    pub namespaces: HashMap<String, usize>,
    /// Every queue configured into a namespace of another group than the default.
    pub queues: HashMap<String, String>,
    /// Every raft group's members and leader.
    pub groups: HashMap<usize, GroupRoute>,
}

fn deserialize_null_default<'de, D, T>(deserializer: D) -> std::result::Result<T, D::Error>
where
    T: Default + Deserialize<'de>,
    D: Deserializer<'de>,
{
    Ok(Option::deserialize(deserializer)?.unwrap_or_default())
}

#[derive(Deserialize)]
struct WireNamespace {
    #[serde(default)]
    namespace: String,
    #[serde(default)]
    group: Option<usize>,
    #[serde(rename = "subCluster", default)]
    sub_cluster: Option<usize>,
}

#[derive(Deserialize)]
struct WireQueue {
    #[serde(default)]
    queue: String,
    #[serde(default)]
    namespace: String,
}

#[derive(Deserialize, Default)]
struct WireGroups {
    #[serde(default)]
    default: usize,
}

#[derive(Deserialize)]
struct WireRoute {
    #[serde(default)]
    group: Option<usize>,
    #[serde(rename = "subCluster", default)]
    sub_cluster: Option<usize>,
    #[serde(default)]
    leader: Option<u64>,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    nodes: Vec<RouteNode>,
}

#[derive(Deserialize)]
struct WireRouteMap {
    #[serde(default)]
    version: Option<String>,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    namespaces: Vec<WireNamespace>,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    queues: Vec<WireQueue>,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    groups: WireGroups,
    #[serde(default)]
    routes: Option<Vec<WireRoute>>,
}

/// Parse the broker's `GET /api/v1/namespaces` response.
///
/// An answer without a non-empty `version` or without a non-null `routes` array
/// is an older broker without the routing call and returns an error so the
/// client keeps using any configured node.
///
/// Accepts `"subCluster"` as an alias for `"group"` on `namespaces[]` and
/// `routes[]`, preferring `"subCluster"` when both are present.
pub fn parse_route_map(body: &[u8]) -> Result<RouteMap> {
    let wire: WireRouteMap =
        serde_json::from_slice(body).map_err(|e| Error::Decode(format!("routing map: {e}")))?;
    let version = match wire.version {
        Some(v) if !v.is_empty() => v,
        _ => {
            return Err(Error::Decode(
                "routing map: no version or no routes (a broker without the routing call)".into(),
            ));
        }
    };
    let Some(routes) = wire.routes else {
        return Err(Error::Decode(
            "routing map: no version or no routes (a broker without the routing call)".into(),
        ));
    };

    let mut namespaces = HashMap::with_capacity(wire.namespaces.len());
    for n in wire.namespaces {
        let g = n.sub_cluster.or(n.group).unwrap_or(0);
        namespaces.insert(n.namespace, g);
    }

    let mut queues = HashMap::with_capacity(wire.queues.len());
    for q in wire.queues {
        queues.insert(q.queue, q.namespace);
    }

    let mut groups = HashMap::with_capacity(routes.len());
    for r in routes {
        let g = r.sub_cluster.or(r.group).unwrap_or(0);
        groups.insert(
            g,
            GroupRoute {
                group: g,
                leader: r.leader,
                nodes: r.nodes,
            },
        );
    }

    Ok(RouteMap {
        version,
        default_group: wire.groups.default,
        namespaces,
        queues,
        groups,
    })
}

impl RouteMap {
    /// The raft group a request with hint `h` goes to.
    ///
    /// Precedence (broker Part 5 / `1e88ed8c7`):
    /// `lease_id` -> `partition_id` -> `queue` -> `namespace` -> `kv_namespace` -> `default_group`.
    pub fn group_of(&self, h: &RouteHint) -> usize {
        if let Some(lease) = h.lease_id.as_deref().filter(|s| !s.is_empty()) {
            return group_of_lease(lease).unwrap_or(self.default_group);
        }
        if let Some(pid) = h.partition_id.as_deref().filter(|s| !s.is_empty()) {
            return group_of_partition_id(pid).unwrap_or(self.default_group);
        }
        if let Some(q) = h.queue.as_deref().filter(|s| !s.is_empty()) {
            let ns = self.queues.get(q).map(String::as_str).unwrap_or("");
            return self.group_of_namespace(ns);
        }
        if let Some(ns) = h.namespace.as_deref().filter(|s| !s.is_empty()) {
            return self.group_of_namespace(ns);
        }
        if let Some(kv_ns) = h.kv_namespace.as_deref().filter(|s| !s.is_empty()) {
            return self.group_of_namespace(namespace_of_kv(kv_ns));
        }
        self.default_group
    }

    fn group_of_namespace(&self, ns: &str) -> usize {
        if !ns.is_empty() {
            if let Some(&g) = self.namespaces.get(ns) {
                return g;
            }
        }
        self.default_group
    }
}

/// The group a lease id's tag (`g<digits>.<tail>`) names, or `None` for an
/// untagged or malformed lease (which belongs to the tenant's default group).
///
/// Mirrors `server/src/namespaces.rs::group_of_lease`: `1 <= digits.len() <= 4`,
/// no leading `'0'`, `1 <= g < MAX_GROUPS`, and non-empty `tail`.
pub fn group_of_lease(lease: &str) -> Option<usize> {
    let rest = lease.strip_prefix('g')?;
    let dot = rest.find('.')?;
    let (digits, tail) = (&rest[..dot], &rest[dot + 1..]);
    if digits.is_empty()
        || digits.len() > 4
        || digits.starts_with('0')
        || !digits.bytes().all(|c| c.is_ascii_digit())
        || tail.is_empty()
    {
        return None;
    }
    let g: usize = digits.parse().ok()?;
    (1..MAX_GROUPS).contains(&g).then_some(g)
}

/// The group a decimal partition id names (`n >> 40`), or `None` for an id
/// below every non-default group's range or out of bounds.
pub fn group_of_partition_id(pid: &str) -> Option<usize> {
    let n: u64 = pid.trim().parse().ok()?;
    let g = n >> PID_GROUP_SHIFT;
    if g == 0 || g >= MAX_GROUPS as u64 {
        None
    } else {
        Some(g as usize)
    }
}

/// The Queen namespace a KV namespace belongs to (`server/src/namespaces.rs`).
pub fn namespace_of_kv(kv_ns: &str) -> &str {
    if matches!(
        kv_ns,
        "queen-catalog" | "queen-locks" | "queen-cross" | "queen-pg" | "queen-feed"
    ) {
        return "";
    }
    for prefix in ["queen-locks.", "queen-pg.", "queen-feed."] {
        if let Some(ns) = kv_ns.strip_prefix(prefix) {
            if !ns.is_empty() {
                return ns;
            }
        }
    }
    kv_ns
}

/// Configuration for [`NamespaceRouter`] under [`crate::Strategy::Namespace`].
///
/// The default routes to **sticky followers** (`members: true, followers: true,
/// sticky: true`), keeping request parsing and command preparation off each
/// group's leader while pinning a client to one member per group. Use
/// [`NamespaceRoutingConfig::leader_only`] to send requests directly to each
/// group's leader.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NamespaceRoutingConfig {
    /// Periodic map refresh interval in milliseconds (default: 60000; the
    /// answers say when the map went stale before).
    pub refresh_ms: u64,
    /// Minimum gap between answer-triggered refreshes in milliseconds (default: 500).
    pub min_refresh_gap_ms: u64,
    /// How long a failed routed node is skipped in milliseconds. `None` falls
    /// back to `Config::health_retry_after` (5000 ms by default).
    pub suspect_ms: Option<u64>,
    /// Spread each group's requests over its members rather than sending all
    /// traffic to its leader (default: `true`).
    pub members: bool,
    /// With `members`, prefer the group's followers over its leader, falling
    /// back to all members only when no follower is available (default: `true`).
    pub followers: bool,
    /// With `members`, stick to one node per group for this router's lifetime
    /// (chosen by `seed`) instead of round-robin per request (default: `true`).
    pub sticky: bool,
    /// Picks a sticky router's node in each group; `0` picks one at random.
    pub seed: u64,
    /// Route only to nodes whose address matches the host of one of the
    /// configured broker URLs (default: `false`).
    pub known_urls_only: bool,
}

impl Default for NamespaceRoutingConfig {
    fn default() -> Self {
        Self {
            refresh_ms: DEFAULT_REFRESH_MS,
            min_refresh_gap_ms: DEFAULT_MIN_REFRESH_GAP_MS,
            suspect_ms: None,
            members: true,
            followers: true,
            sticky: true,
            seed: 0,
            known_urls_only: false,
        }
    }
}

impl NamespaceRoutingConfig {
    pub fn new() -> Self {
        Self::default()
    }

    /// Send each group's requests directly to its leader (`members: false,
    /// followers: false, sticky: false`).
    pub fn leader_only(mut self) -> Self {
        self.members = false;
        self.followers = false;
        self.sticky = false;
        self
    }

    pub fn refresh_ms(mut self, ms: u64) -> Self {
        self.refresh_ms = ms;
        self
    }

    pub fn min_refresh_gap_ms(mut self, ms: u64) -> Self {
        self.min_refresh_gap_ms = ms;
        self
    }

    pub fn suspect_ms(mut self, ms: u64) -> Self {
        self.suspect_ms = Some(ms);
        self
    }

    pub fn members(mut self, enabled: bool) -> Self {
        self.members = enabled;
        self
    }

    pub fn followers(mut self, enabled: bool) -> Self {
        self.followers = enabled;
        self
    }

    pub fn sticky(mut self, enabled: bool) -> Self {
        self.sticky = enabled;
        self
    }

    pub fn seed(mut self, seed: u64) -> Self {
        self.seed = seed;
        self
    }

    pub fn known_urls_only(mut self, enabled: bool) -> Self {
        self.known_urls_only = enabled;
        self
    }
}

/// Async callback that fetches the raw JSON bytes of `GET /api/v1/namespaces`.
pub type FetchFn =
    Arc<dyn Fn() -> Pin<Box<dyn Future<Output = Result<Vec<u8>>> + Send>> + Send + Sync>;

/// Async callback that fetches the raw JSON bytes of `GET /api/v1/namespaces`
/// from the node at one base URL, once.
pub type ProbeFn =
    Arc<dyn Fn(String) -> Pin<Box<dyn Future<Output = Result<Vec<u8>>> + Send>> + Send + Sync>;

/// A node that is not used before `until`; `misses` is how often in a row it
/// did not answer the router.
struct Suspect {
    until: Instant,
    misses: u32,
}

#[derive(Clone)]
struct RouteState {
    map: RouteMap,
    /// `(group, node_id) -> base URL` (`""` when unreachable / filtered out).
    /// Keyed by group as well as node id because sub-clusters may reuse node ids.
    node_url: HashMap<(usize, u64), String>,
    /// `group -> leader node id` (absent when unknown).
    leader: HashMap<usize, u64>,
    /// `group -> reachable member base URLs`.
    members: HashMap<usize, Vec<String>>,
    /// `group -> reachable member base URLs excluding the group's leader`.
    followers: HashMap<usize, Vec<String>>,
}

/// Client-side namespace router driven by `GET /api/v1/namespaces`.
///
/// It sleeps until an answer names the sub-cluster that served it
/// ([`Self::wake`]). A cluster without sub-clusters, or a proxy, never does:
/// the client then sends no request of its own.
///
/// The map names each node by the address the cluster uses inside, which a
/// client outside its network may not reach. No request ever waits for such an
/// address: it is asked in the background ([`Self::set_probe`]), and used once
/// it has answered. Until then requests go to the configured URLs.
///
/// Safe for concurrent use across tasks. The hot path ([`Self::route`]) takes
/// only brief shared `RwLock` reads.
pub struct NamespaceRouter {
    me: Weak<Self>,
    config: NamespaceRoutingConfig,
    refresh_interval: Duration,
    min_gap: Duration,
    suspect_for: Duration,
    seeds: HashMap<String, String>,
    seed_urls: HashSet<String>,
    scheme: String,
    fetch: Option<FetchFn>,
    probe: OnceLock<ProbeFn>,
    state: RwLock<Option<Arc<RouteState>>>,
    suspects: RwLock<HashMap<String, Suspect>>,
    /// The nodes the map named that have answered this client, and those being asked.
    reached: RwLock<HashSet<String>>,
    asking: Mutex<HashSet<String>>,
    rr: AtomicU64,
    seed: u64,
    reads: AtomicU64,
    kick_tx: mpsc::Sender<()>,
    kick_rx: Mutex<Option<mpsc::Receiver<()>>>,
    stop_tx: watch::Sender<bool>,
    started: AtomicBool,
    closed: AtomicBool,
    task: Mutex<Option<JoinHandle<()>>>,
}

impl std::fmt::Debug for NamespaceRouter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NamespaceRouter")
            .field("config", &self.config)
            .field("reads", &self.reads.load(Ordering::Relaxed))
            .field("closed", &self.closed.load(Ordering::Relaxed))
            .finish()
    }
}

impl NamespaceRouter {
    /// Construct a router. Background refreshes begin at the first answer that
    /// names a sub-cluster ([`Self::wake`]), or with [`Self::start`]. Until the
    /// first map is read, [`Self::route`] returns `None` and requests
    /// fall back to any configured node.
    pub fn new(
        urls: &[String],
        config: NamespaceRoutingConfig,
        fallback_suspect_ms: u64,
        fetch: Option<FetchFn>,
    ) -> Arc<Self> {
        let refresh_ms = if config.refresh_ms == 0 {
            DEFAULT_REFRESH_MS
        } else {
            config.refresh_ms
        };
        let min_gap_ms = if config.min_refresh_gap_ms == 0 {
            DEFAULT_MIN_REFRESH_GAP_MS
        } else {
            config.min_refresh_gap_ms
        };
        let suspect_ms =
            config
                .suspect_ms
                .filter(|&ms| ms > 0)
                .unwrap_or(if fallback_suspect_ms > 0 {
                    fallback_suspect_ms
                } else {
                    DEFAULT_SUSPECT_MS
                });

        let mut seeds = HashMap::with_capacity(urls.len());
        let mut scheme = "http".to_string();
        for (i, raw) in urls.iter().enumerate() {
            let trimmed = raw.trim_end_matches('/');
            let Some((s, host)) = parse_scheme_and_host(trimmed) else {
                continue;
            };
            if i == 0 {
                scheme = s.to_string();
            }
            seeds
                .entry(host.to_string())
                .or_insert_with(|| trimmed.to_string());
        }

        let seed = if config.seed == 0 {
            rand::random::<u64>()
        } else {
            config.seed
        };

        let (kick_tx, kick_rx) = mpsc::channel(1);
        let (stop_tx, _) = watch::channel(false);

        Arc::new_cyclic(|me| Self {
            me: me.clone(),
            config,
            refresh_interval: Duration::from_millis(refresh_ms),
            min_gap: Duration::from_millis(min_gap_ms),
            suspect_for: Duration::from_millis(suspect_ms),
            seed_urls: seeds.values().cloned().collect(),
            seeds,
            scheme,
            fetch,
            probe: OnceLock::new(),
            state: RwLock::new(None),
            suspects: RwLock::new(HashMap::new()),
            reached: RwLock::new(HashSet::new()),
            asking: Mutex::new(HashSet::new()),
            rr: AtomicU64::new(0),
            seed,
            reads: AtomicU64::new(0),
            kick_tx,
            kick_rx: Mutex::new(Some(kick_rx)),
            stop_tx,
            started: AtomicBool::new(false),
            closed: AtomicBool::new(false),
            task: Mutex::new(None),
        })
    }

    /// Start background refreshes if a Tokio runtime is available. Safe to call
    /// multiple times; only the first call spawns the task.
    pub fn start(self: &Arc<Self>) {
        if self.closed.load(Ordering::Acquire) || self.started.load(Ordering::Acquire) {
            return;
        }
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let kick_rx = {
            let mut guard = self.kick_rx.lock().unwrap_or_else(|e| e.into_inner());
            guard.take()
        };
        let Some(kick_rx) = kick_rx else {
            return;
        };
        if self.closed.load(Ordering::Acquire) {
            return;
        }
        self.started.store(true, Ordering::Release);
        let weak = Arc::downgrade(self);
        let stop_rx = self.stop_tx.subscribe();
        let join = handle.spawn(refresh_loop(weak, kick_rx, stop_rx));
        let mut task = self.task.lock().unwrap_or_else(|e| e.into_inner());
        if self.closed.load(Ordering::Acquire) {
            join.abort();
        } else {
            *task = Some(join);
        }
    }

    /// How to ask one node for its map. Without it, a node the map names is
    /// used without having answered first. Only the first call counts.
    pub fn set_probe(&self, probe: ProbeFn) {
        let _ = self.probe.set(probe);
    }

    /// Look at the headers of any answer: the first one that names a
    /// sub-cluster starts the router.
    pub fn wake(self: &Arc<Self>, headers: &reqwest::header::HeaderMap) {
        if self.started.load(Ordering::Acquire) || self.closed.load(Ordering::Acquire) {
            return;
        }
        if header_str(headers, SUB_CLUSTER_HEADER).is_some()
            || header_str(headers, GROUP_HEADER).is_some()
        {
            self.start();
        }
    }

    /// Stop background refreshes and abort any in-flight refresh task.
    pub fn close(&self) {
        self.closed.store(true, Ordering::Release);
        let _ = self.stop_tx.send(true);
        if let Some(join) = self.task.lock().unwrap_or_else(|e| e.into_inner()).take() {
            join.abort();
        }
    }

    /// The current routing map, or `None` before the first successful refresh.
    pub fn map(&self) -> Option<RouteMap> {
        self.state
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .map(|st| st.map.clone())
    }

    /// How many map refreshes have completed successfully.
    pub fn reads(&self) -> u64 {
        self.reads.load(Ordering::Relaxed)
    }

    /// Read the map now. A failed read keeps whatever map the router already has.
    pub async fn refresh(&self) -> Result<()> {
        let Some(fetch) = &self.fetch else {
            return Err(Error::Invalid("routing map: no fetch configured".into()));
        };
        let body = (fetch)().await?;
        let map = parse_route_map(&body)?;
        self.install_map(map);
        Ok(())
    }

    /// Install a parsed [`RouteMap`] directly (useful in unit tests and after
    /// [`Self::refresh`]).
    pub fn install_map(&self, map: RouteMap) {
        let st = Arc::new(self.derive(map));
        let changed = {
            let mut guard = self.state.write().unwrap_or_else(|e| e.into_inner());
            let changed = guard
                .as_ref()
                .is_none_or(|old| old.map.version != st.map.version);
            *guard = Some(Arc::clone(&st));
            changed
        };
        // A node that left the cluster: another one may get its address.
        let named: HashSet<&String> = st.members.values().flatten().collect();
        let mut reached = self.reached.write().unwrap_or_else(|e| e.into_inner());
        reached.retain(|u| named.contains(u));
        drop(reached);
        let mut suspects = self.suspects.write().unwrap_or_else(|e| e.into_inner());
        suspects.retain(|u, _| named.contains(u));
        drop(suspects);
        self.reads.fetch_add(1, Ordering::Relaxed);
        if changed {
            tracing::debug!(
                version = %st.map.version,
                groups = st.map.groups.len(),
                "NamespaceRouter.map"
            );
        }
    }

    fn derive(&self, map: RouteMap) -> RouteState {
        let mut node_url = HashMap::new();
        let mut leader = HashMap::with_capacity(map.groups.len());
        let mut members = HashMap::with_capacity(map.groups.len());
        let mut followers = HashMap::with_capacity(map.groups.len());

        for (&g, route) in &map.groups {
            let mut ms = Vec::with_capacity(route.nodes.len());
            let mut fs = Vec::with_capacity(route.nodes.len());
            for n in &route.nodes {
                let u = self.url_of(&n.address).unwrap_or_default();
                node_url.insert((g, n.id), u.clone());
                if !u.is_empty() {
                    ms.push(u.clone());
                    if route.leader != Some(n.id) {
                        fs.push(u);
                    }
                }
            }
            if !ms.is_empty() {
                members.insert(g, ms);
            }
            if !fs.is_empty() {
                followers.insert(g, fs);
            }
            if let Some(id) = route.leader {
                leader.insert(g, id);
            }
        }

        RouteState {
            map,
            node_url,
            leader,
            members,
            followers,
        }
    }

    fn url_of(&self, address: &str) -> Option<String> {
        let address = address.trim();
        if address.is_empty() {
            return None;
        }
        if let Some(u) = self.seeds.get(address) {
            return Some(u.clone());
        }
        let trimmed = address.trim_end_matches('/');
        if let Some((_, host)) = parse_scheme_and_host(trimmed) {
            if let Some(u) = self.seeds.get(host) {
                return Some(u.clone());
            }
        }
        if self.config.known_urls_only {
            return None;
        }
        if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
            Some(trimmed.to_string())
        } else {
            Some(format!("{}://{}", self.scheme, trimmed))
        }
    }

    /// Pick `(base_url, group)` for a request with hint `h`, or `None` when the
    /// router cannot place it (no map yet, no node this client can use now).
    pub fn route(&self, h: &RouteHint) -> Option<(String, usize)> {
        let st = {
            let guard = self.state.read().unwrap_or_else(|e| e.into_inner());
            Arc::clone(guard.as_ref()?)
        };
        let g = st.map.group_of(h);

        let base = if self.config.members {
            let followers = if self.config.followers {
                st.followers.get(&g)
            } else {
                None
            };
            let members = st.members.get(&g);
            self.pick(followers.into_iter().chain(members).map(Vec::as_slice))
        } else {
            let leader = st.leader.get(&g).and_then(|id| st.node_url.get(&(g, *id)));
            self.pick(
                leader
                    .filter(|u| !u.is_empty())
                    .into_iter()
                    .map(std::slice::from_ref),
            )
        };
        base.map(|u| (u, g))
    }

    /// The first node of `pools`, in their order, that this client can use now.
    /// One it would have preferred but has never reached is asked meanwhile.
    fn pick<'a>(&self, pools: impl Iterator<Item = &'a [String]>) -> Option<String> {
        let start = if self.config.sticky {
            self.seed
        } else {
            self.rr.fetch_add(1, Ordering::Relaxed)
        };
        let mut unreached: Option<&String> = None;
        let mut picked: Option<&String> = None;
        'pools: for pool in pools {
            let first = (start % pool.len().max(1) as u64) as usize;
            for off in 0..pool.len() {
                let cand = &pool[(first + off) % pool.len()];
                if self.is_suspected(cand) {
                    continue;
                }
                if self.is_reached(cand) {
                    picked = Some(cand);
                    break 'pools;
                }
                unreached.get_or_insert(cand);
            }
        }
        if let Some(cand) = unreached {
            self.ask(cand);
        }
        picked.cloned()
    }

    fn is_suspected(&self, base: &str) -> bool {
        let guard = self.suspects.read().unwrap_or_else(|e| e.into_inner());
        guard.get(base).is_some_and(|s| Instant::now() < s.until)
    }

    /// A configured URL is the user's word; an address of the map has to
    /// answer first.
    fn is_reached(&self, base: &str) -> bool {
        self.probe.get().is_none()
            || self.seed_urls.contains(base)
            || self
                .reached
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .contains(base)
    }

    /// Read the map from `base` itself, in the background.
    fn ask(&self, base: &str) {
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            return;
        };
        if self.closed.load(Ordering::Acquire) {
            return;
        }
        let Some(me) = self.me.upgrade() else {
            return;
        };
        let base = base.to_string();
        let mut asking = self.asking.lock().unwrap_or_else(|e| e.into_inner());
        if !asking.insert(base.clone()) {
            return;
        }
        drop(asking);
        let mut stop = self.stop_tx.subscribe();
        handle.spawn(async move {
            let answer = tokio::select! {
                _ = stop.wait_for(|&s| s) => return,
                r = tokio::time::timeout(PROBE_TIMEOUT, me.same_cluster(&base)) => {
                    r.unwrap_or_else(|_| Err(Error::Network("no answer in time".into())))
                }
            };
            me.asked(&base, answer);
        });
    }

    /// `base` is one of this cluster's nodes when its map is the same as ours:
    /// at a private address something else can answer, another cluster too.
    async fn same_cluster(&self, base: &str) -> Result<()> {
        let Some(probe) = self.probe.get() else {
            return Ok(());
        };
        let theirs = parse_route_map(&(probe)(base.to_string()).await?)?.version;
        if self.version().as_ref() != Some(&theirs) {
            // Ours may only be older.
            self.refresh().await?;
        }
        if self.version().as_ref() != Some(&theirs) {
            return Err(Error::Invalid("it has another routing map".into()));
        }
        Ok(())
    }

    fn version(&self) -> Option<String> {
        let guard = self.state.read().unwrap_or_else(|e| e.into_inner());
        guard.as_ref().map(|st| st.map.version.clone())
    }

    fn asked(&self, base: &str, answer: Result<()>) {
        let mut suspects = self.suspects.write().unwrap_or_else(|e| e.into_inner());
        match answer {
            Ok(()) => {
                suspects.remove(base);
                let mut reached = self.reached.write().unwrap_or_else(|e| e.into_inner());
                reached.insert(base.to_string());
            }
            Err(e) => {
                let misses = suspects.get(base).map_or(0, |s| s.misses).saturating_add(1);
                let wait = self
                    .suspect_for
                    .saturating_mul(1 << (misses - 1).min(16))
                    .min(MAX_ASK_AGAIN);
                let until = Instant::now() + wait;
                suspects.insert(base.to_string(), Suspect { until, misses });
                tracing::debug!(url = %base, error = %e, ask_again = ?wait, "NamespaceRouter.unreachable");
            }
        }
        drop(suspects);
        let mut asking = self.asking.lock().unwrap_or_else(|e| e.into_inner());
        asking.remove(base);
    }

    /// Inspect response headers from a request routed to `base` for `group`.
    ///
    /// Reads `x-queen-sub-cluster` falling back to `x-queen-group`, and
    /// `x-queen-sub-cluster-leader` falling back to `x-queen-group-leader`.
    /// A mismatched group or missing leader schedules a map refresh. A new
    /// leader id is followed immediately if known in `node_url`, plus a refresh.
    pub fn observe(&self, _base: &str, group: usize, headers: &reqwest::header::HeaderMap) {
        let gs =
            header_str(headers, SUB_CLUSTER_HEADER).or_else(|| header_str(headers, GROUP_HEADER));
        let Some(gs) = gs else {
            // No single group served it, or the broker sends no such header.
            return;
        };
        let Ok(g) = gs.parse::<usize>() else {
            return;
        };
        let st = {
            let guard = self.state.read().unwrap_or_else(|e| e.into_inner());
            match guard.as_ref() {
                Some(s) => Arc::clone(s),
                None => return,
            }
        };
        if g != group {
            self.refresh_soon();
            return;
        }
        let ls = header_str(headers, SUB_CLUSTER_LEADER_HEADER)
            .or_else(|| header_str(headers, GROUP_LEADER_HEADER));
        let Some(ls) = ls else {
            self.refresh_soon();
            return;
        };
        let Ok(id) = ls.parse::<u64>() else {
            return;
        };
        if st.leader.get(&g) == Some(&id) {
            return;
        }
        if st.node_url.get(&(g, id)).is_some_and(|u| !u.is_empty()) {
            self.follow(g, id);
        }
        self.refresh_soon();
    }

    /// Publish a copy of the state with `id` as group `g`'s leader (and
    /// recomputed followers list for group `g`).
    fn follow(&self, g: usize, id: u64) {
        let mut guard = self.state.write().unwrap_or_else(|e| e.into_inner());
        let Some(cur) = guard.as_ref() else {
            return;
        };
        if cur.leader.get(&g) == Some(&id) {
            return;
        }
        if cur.node_url.get(&(g, id)).is_none_or(|u| u.is_empty()) {
            return;
        }
        let mut next = (**cur).clone();
        next.leader.insert(g, id);
        if let Some(route) = next.map.groups.get(&g) {
            let fs: Vec<String> = route
                .nodes
                .iter()
                .filter(|n| n.id != id)
                .filter_map(|n| next.node_url.get(&(g, n.id)))
                .filter(|u| !u.is_empty())
                .cloned()
                .collect();
            if fs.is_empty() {
                next.followers.remove(&g);
            } else {
                next.followers.insert(g, fs);
            }
        }
        *guard = Some(Arc::new(next));
    }

    /// A request routed to `base` failed with a 5xx or transport error: mark
    /// `base` suspected for `suspect_for` and schedule a map refresh. A node
    /// the map named has to answer in the background before it is used again.
    pub fn failed(&self, base: &str) {
        let suspect = Suspect {
            until: Instant::now() + self.suspect_for,
            misses: 0,
        };
        let mut suspects = self.suspects.write().unwrap_or_else(|e| e.into_inner());
        suspects.insert(base.to_string(), suspect);
        drop(suspects);
        let mut reached = self.reached.write().unwrap_or_else(|e| e.into_inner());
        reached.remove(base);
        drop(reached);
        self.refresh_soon();
    }

    /// The broker refused a routed request with `wrong_group`: schedule a map
    /// refresh without marking the answering node suspected.
    pub fn wrong_group(&self) {
        self.refresh_soon();
    }

    fn refresh_soon(&self) {
        let _ = self.kick_tx.try_send(());
    }
}

impl Drop for NamespaceRouter {
    fn drop(&mut self) {
        self.close();
    }
}

async fn refresh_loop(
    weak: Weak<NamespaceRouter>,
    mut kick_rx: mpsc::Receiver<()>,
    mut stop_rx: watch::Receiver<bool>,
) {
    let Some(first) = weak.upgrade() else {
        return;
    };
    let min_gap = first.min_gap;
    drop(first);

    let mut again = run_one_refresh(&weak, &mut stop_rx).await;
    let mut last = Instant::now();

    loop {
        let was_kicked = tokio::select! {
            _ = stop_rx.wait_for(|&s| s) => return,
            _ = tokio::time::sleep(again.saturating_sub(last.elapsed())) => false,
            kicked = kick_rx.recv() => {
                if kicked.is_none() {
                    return;
                }
                true
            }
        };
        if was_kicked {
            let elapsed = last.elapsed();
            if elapsed < min_gap {
                let wait = min_gap - elapsed;
                tokio::select! {
                    _ = stop_rx.wait_for(|&s| s) => return,
                    _ = tokio::time::sleep(wait) => {}
                }
            }
        }
        if weak.strong_count() == 0 {
            return;
        }
        again = run_one_refresh(&weak, &mut stop_rx).await;
        last = Instant::now();
    }
}

/// Read the map; returns how long until it is read again.
async fn run_one_refresh(
    weak: &Weak<NamespaceRouter>,
    stop_rx: &mut watch::Receiver<bool>,
) -> Duration {
    let Some(router) = weak.upgrade() else {
        return Duration::ZERO;
    };
    let usual = router.refresh_interval;
    let res = tokio::select! {
        _ = stop_rx.wait_for(|&s| s) => return usual,
        r = tokio::time::timeout(REFRESH_TIMEOUT, router.refresh()) => {
            r.unwrap_or_else(|_| Err(Error::Network("the read of the map timed out".into())))
        }
    };
    let Err(e) = res else {
        return usual;
    };
    if !router.closed.load(Ordering::Acquire) {
        tracing::debug!(error = %e, "NamespaceRouter.refresh");
    }
    // Refused (a 4xx): no sooner than usual. Anything else may pass.
    match e.status() {
        Some(400..=499) => usual,
        _ => usual.min(READ_AGAIN),
    }
}

fn header_str<'a>(headers: &'a reqwest::header::HeaderMap, name: &str) -> Option<&'a str> {
    headers
        .get(name)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

fn parse_scheme_and_host(raw: &str) -> Option<(&str, &str)> {
    let (scheme, rest) = raw
        .strip_prefix("https://")
        .map(|r| ("https", r))
        .or_else(|| raw.strip_prefix("http://").map(|r| ("http", r)))?;
    let host = rest.split('/').next().unwrap_or("");
    if host.is_empty() {
        return None;
    }
    Some((scheme, host))
}

/// Push route hint: goes where the first item's queue lives.
pub(crate) fn push_route(items: &[queen_protocol::PushItem]) -> Option<RouteHint> {
    let q = items.first()?.queue.as_str();
    (!q.is_empty()).then(|| RouteHint::queue(q))
}

/// Pop route hint: named queue if set, else discovery namespace (or empty hint
/// -> default group).
pub(crate) fn pop_route(queue: Option<&str>, namespace: Option<&str>) -> RouteHint {
    if let Some(q) = queue.filter(|s| !s.is_empty()) {
        return RouteHint::queue(q);
    }
    if let Some(ns) = namespace.filter(|s| !s.is_empty()) {
        return RouteHint::namespace(ns);
    }
    RouteHint::default()
}

/// Feed route hint: namespace if set, else first literal (non-glob) queue.
pub(crate) fn feed_route(namespace: Option<&str>, queues: Option<&[String]>) -> Option<RouteHint> {
    if let Some(ns) = namespace.filter(|s| !s.is_empty()) {
        return Some(RouteHint::namespace(ns));
    }
    if let Some(qs) = queues {
        for q in qs {
            if !q.is_empty() && !q.contains(['*', '?']) {
                return Some(RouteHint::queue(q));
            }
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use reqwest::header::{HeaderMap, HeaderName, HeaderValue};

    fn headers(pairs: &[(&str, &str)]) -> HeaderMap {
        let mut h = HeaderMap::new();
        for (k, v) in pairs {
            h.insert(
                HeaderName::from_bytes(k.as_bytes()).unwrap(),
                HeaderValue::from_str(v).unwrap(),
            );
        }
        h
    }

    fn billing_map() -> RouteMap {
        parse_route_map(
            br#"{
                "version": "v1",
                "namespaces": [{"namespace": "billing", "group": 1}],
                "queues": [{"queue": "invoices", "namespace": "billing"}],
                "groups": {"default": 0, "tenantGroups": 1},
                "routes": [
                    {"group": 0, "leader": 1, "nodes": [
                        {"id": 1, "address": "127.0.0.1:6601", "voter": true},
                        {"id": 2, "address": "127.0.0.1:6602", "voter": true}
                    ]},
                    {"group": 1, "leader": 4, "nodes": [
                        {"id": 3, "address": "127.0.0.1:6603", "voter": true},
                        {"id": 4, "address": "127.0.0.1:6604", "voter": true},
                        {"id": 5, "address": "127.0.0.1:6605", "voter": true}
                    ]}
                ]
            }"#,
        )
        .unwrap()
    }

    #[test]
    fn group_of_lease_accepts_up_to_4095_and_rejects_malformed() {
        for (lease, want) in [
            ("g1.abc", Some(1)),
            ("g12.x", Some(12)),
            ("g999.uuid", Some(999)),
            ("g4095.tail", Some(4095)),
            ("g4096.tail", None),
            ("g10000.tail", None),
            ("g0.x", None),
            ("g01.x", None),
            ("g1.", None),
            ("g.x", None),
            ("G1.x", None),
            ("g+1.x", None),
            ("abc", None),
            ("", None),
        ] {
            assert_eq!(group_of_lease(lease), want, "lease {lease:?}");
        }
    }

    #[test]
    fn group_of_partition_id_covers_4096_groups() {
        for (pid, want) in [
            ("0".to_string(), None),
            ("1".to_string(), None),
            (((1u64 << 40) - 1).to_string(), None),
            ((1u64 << 40).to_string(), Some(1)),
            (((2u64 << 40) + 99).to_string(), Some(2)),
            (((4095u64 << 40) + 7).to_string(), Some(4095)),
            ((4096u64 << 40).to_string(), None),
            (format!(" {} ", 3u64 << 40), Some(3)),
            ("not-a-number".to_string(), None),
            (String::new(), None),
        ] {
            assert_eq!(group_of_partition_id(&pid), want, "pid {pid:?}");
        }
    }

    #[test]
    fn namespace_of_kv_mirrors_broker_rules() {
        for (kv, want) in [
            ("billing", "billing"),
            ("queen-catalog", ""),
            ("queen-locks", ""),
            ("queen-cross", ""),
            ("queen-pg", ""),
            ("queen-feed", ""),
            ("queen-locks.billing", "billing"),
            ("queen-pg.billing", "billing"),
            ("queen-feed.billing", "billing"),
            ("queen-locks.", "queen-locks."),
            ("queen-pg.", "queen-pg."),
            ("queen-feed.", "queen-feed."),
        ] {
            assert_eq!(namespace_of_kv(kv), want, "kv {kv:?}");
        }
    }

    #[test]
    fn route_map_group_of_puts_lease_first_then_pid_then_queue_namespace_kv() {
        let m = billing_map();
        let pid_g1 = (1u64 << 40).to_string();
        let pid_g2 = (2u64 << 40).to_string();

        // Lease beats partition id: an untagged lease routes to default_group even
        // if the partition id carries a group tag (broker Part 5 / 1e88ed8c7).
        assert_eq!(
            m.group_of(&RouteHint::ack(&pid_g1, "untagged-lease")),
            0,
            "untagged lease must win over tagged partition id"
        );
        assert_eq!(
            m.group_of(&RouteHint::ack(&pid_g2, "g1.tagged")),
            1,
            "tagged lease must win over a different partition id"
        );
        // No lease: partition id wins over queue.
        assert_eq!(
            m.group_of(&RouteHint {
                partition_id: Some(pid_g1.clone()),
                queue: Some("orders".into()),
                ..Default::default()
            }),
            1
        );
        // Queue uses catalog row, never name prefix.
        assert_eq!(m.group_of(&RouteHint::queue("invoices")), 1);
        assert_eq!(m.group_of(&RouteHint::queue("billing.invoices")), 0);
        // Namespace & KV namespace.
        assert_eq!(m.group_of(&RouteHint::namespace("billing")), 1);
        assert_eq!(m.group_of(&RouteHint::namespace("other")), 0);
        assert_eq!(
            m.group_of(&RouteHint::kv_namespace("queen-locks.billing")),
            1
        );
        assert_eq!(
            m.group_of(&RouteHint::kv_namespace("queen-feed.billing")),
            1
        );
        assert_eq!(m.group_of(&RouteHint::kv_namespace("queen-pg.billing")), 1);
        assert_eq!(m.group_of(&RouteHint::kv_namespace("queen-locks")), 0);
        assert_eq!(m.group_of(&RouteHint::kv_namespace("queen-feed")), 0);
        assert_eq!(m.group_of(&RouteHint::default()), 0);
    }

    #[test]
    fn parse_route_map_requires_version_and_routes_and_accepts_sub_cluster_alias() {
        assert!(
            parse_route_map(br#"{"namespaces":[],"queues":[],"groups":{"default":0}}"#).is_err()
        );
        assert!(parse_route_map(br#"{"version":"","routes":[]}"#).is_err());
        assert!(parse_route_map(br#"{"version":"v1","routes":null}"#).is_err());

        // Accepts subCluster alias and prefers subCluster when both are present.
        let m = parse_route_map(
            br#"{
                "version": "v2",
                "namespaces": [
                    {"namespace": "a", "subCluster": 2},
                    {"namespace": "b", "group": 9, "subCluster": 3},
                    {"namespace": "c", "group": 4}
                ],
                "queues": null,
                "groups": {"default": 0},
                "routes": [
                    {"subCluster": 2, "leader": 1, "nodes": [{"id": 1, "address": "10.0.0.1:6632", "voter": true}]},
                    {"group": 9, "subCluster": 3, "leader": null, "nodes": null},
                    {"group": 4, "leader": 2, "nodes": []}
                ]
            }"#,
        )
        .unwrap();
        assert_eq!(m.version, "v2");
        assert_eq!(m.namespaces["a"], 2);
        assert_eq!(m.namespaces["b"], 3);
        assert_eq!(m.namespaces["c"], 4);
        assert!(m.groups.contains_key(&2));
        assert!(m.groups.contains_key(&3));
        assert!(!m.groups.contains_key(&9));
        assert_eq!(m.groups[&2].leader, Some(1));
        assert_eq!(m.groups[&3].leader, None);
        assert!(m.groups[&3].nodes.is_empty());
    }

    #[test]
    fn default_config_is_sticky_followers_and_skips_suspected_nodes() {
        let cfg = NamespaceRoutingConfig::default();
        assert!(cfg.members && cfg.followers && cfg.sticky);
        assert_eq!(cfg.refresh_ms, 60_000);
        assert_eq!(cfg.min_refresh_gap_ms, 500);
        assert_eq!(cfg.suspect_ms, None);
        assert!(!cfg.known_urls_only);

        let r = NamespaceRouter::new(
            &["http://127.0.0.1:6601".into()],
            cfg.seed(1).suspect_ms(5_000),
            5_000,
            None,
        );
        r.install_map(billing_map());

        // Group 1 followers are 6603 and 6605 (6604 leads). Sticky seed=1 picks 6605 every time.
        let first = r.route(&RouteHint::queue("invoices")).unwrap();
        assert_eq!(first, ("http://127.0.0.1:6605".into(), 1));
        for _ in 0..10 {
            assert_eq!(r.route(&RouteHint::queue("invoices")), Some(first.clone()));
        }

        // Suspect 6605 -> skips to the other follower 6603.
        r.failed("http://127.0.0.1:6605");
        assert_eq!(
            r.route(&RouteHint::queue("invoices")),
            Some(("http://127.0.0.1:6603".into(), 1))
        );

        // Suspect 6603 too -> all followers suspected, falls back to non-suspected member (leader 6604).
        r.failed("http://127.0.0.1:6603");
        assert_eq!(
            r.route(&RouteHint::queue("invoices")),
            Some(("http://127.0.0.1:6604".into(), 1))
        );

        // Suspect 6604 too -> all suspected, returns None.
        r.failed("http://127.0.0.1:6604");
        assert_eq!(r.route(&RouteHint::queue("invoices")), None);
    }

    #[test]
    fn leader_only_and_observe_headers_follow_sub_cluster_and_group_headers() {
        let r = NamespaceRouter::new(
            &["http://127.0.0.1:6601".into()],
            NamespaceRoutingConfig::default().leader_only(),
            5_000,
            None,
        );
        r.install_map(billing_map());
        assert_eq!(
            r.route(&RouteHint::queue("invoices")),
            Some(("http://127.0.0.1:6604".into(), 1))
        );

        // x-queen-sub-cluster-leader takes precedence over x-queen-group-leader.
        r.observe(
            "http://127.0.0.1:6604",
            1,
            &headers(&[
                (SUB_CLUSTER_HEADER, "1"),
                (SUB_CLUSTER_LEADER_HEADER, "3"),
                (GROUP_HEADER, "1"),
                (GROUP_LEADER_HEADER, "4"),
            ]),
        );
        assert_eq!(
            r.route(&RouteHint::queue("invoices")),
            Some(("http://127.0.0.1:6603".into(), 1))
        );

        // Fallback to x-queen-group / x-queen-group-leader when sub-cluster headers are absent.
        r.observe(
            "http://127.0.0.1:6603",
            1,
            &headers(&[(GROUP_HEADER, "1"), (GROUP_LEADER_HEADER, "5")]),
        );
        assert_eq!(
            r.route(&RouteHint::queue("invoices")),
            Some(("http://127.0.0.1:6605".into(), 1))
        );
    }

    #[test]
    fn repeated_node_ids_across_sub_clusters_do_not_collide() {
        let m = parse_route_map(
            br#"{
                "version": "v1",
                "namespaces": [{"namespace": "billing", "subCluster": 1}],
                "queues": [{"queue": "invoices", "namespace": "billing"}],
                "groups": {"default": 0},
                "routes": [
                    {"subCluster": 0, "leader": 1, "nodes": [
                        {"id": 1, "address": "127.0.0.1:6601", "voter": true},
                        {"id": 2, "address": "127.0.0.1:6602", "voter": true}
                    ]},
                    {"subCluster": 1, "leader": 1, "nodes": [
                        {"id": 1, "address": "127.0.0.1:6611", "voter": true},
                        {"id": 2, "address": "127.0.0.1:6612", "voter": true}
                    ]}
                ]
            }"#,
        )
        .unwrap();
        let r = NamespaceRouter::new(
            &["http://127.0.0.1:6601".into()],
            NamespaceRoutingConfig::default().leader_only(),
            5_000,
            None,
        );
        r.install_map(m);
        assert_eq!(
            r.route(&RouteHint::queue("orders")),
            Some(("http://127.0.0.1:6601".into(), 0))
        );
        assert_eq!(
            r.route(&RouteHint::queue("invoices")),
            Some(("http://127.0.0.1:6611".into(), 1))
        );
    }

    #[test]
    fn known_urls_only_matches_both_bare_and_scheme_prefixed_addresses() {
        let m = parse_route_map(
            br#"{
                "version": "v1",
                "namespaces": [{"namespace": "billing", "group": 1}],
                "queues": [{"queue": "invoices", "namespace": "billing"}],
                "groups": {"default": 0},
                "routes": [
                    {"group": 0, "leader": 1, "nodes": [
                        {"id": 1, "address": "http://127.0.0.1:6601/", "voter": true}
                    ]},
                    {"group": 1, "leader": 4, "nodes": [
                        {"id": 4, "address": "127.0.0.1:6604", "voter": true}
                    ]}
                ]
            }"#,
        )
        .unwrap();
        let r = NamespaceRouter::new(
            &["http://127.0.0.1:6601".into()],
            NamespaceRoutingConfig::default()
                .leader_only()
                .known_urls_only(true),
            5_000,
            None,
        );
        r.install_map(m);
        assert_eq!(
            r.route(&RouteHint::queue("orders")),
            Some(("http://127.0.0.1:6601".into(), 0))
        );
        assert_eq!(r.route(&RouteHint::queue("invoices")), None);
    }

    #[test]
    fn non_zero_default_group_is_honoured_by_fallback_and_untagged_lease() {
        let m = RouteMap {
            version: "v1".into(),
            default_group: 7,
            namespaces: HashMap::from([("billing".into(), 2)]),
            queues: HashMap::from([("invoices".into(), "billing".into())]),
            groups: HashMap::new(),
        };
        assert_eq!(m.group_of(&RouteHint::default()), 7);
        assert_eq!(m.group_of(&RouteHint::queue("orders")), 7);
        assert_eq!(
            m.group_of(&RouteHint::ack((2u64 << 40).to_string(), "untagged")),
            7
        );
        assert_eq!(m.group_of(&RouteHint::queue("invoices")), 2);
    }

    // --------------------------------------------------------- mock cluster tests

    use super::mock_http::{MockAction, MockHit, MockServer};
    use crate::buffer::BufferOptions;
    use crate::config::Config;
    use crate::feed::FeedOptions;
    use crate::lb::Strategy;
    use crate::locks::{LockOp, LockOptions};
    use crate::Queen;
    use queen_protocol::{Expiry, KvOperation, Message};
    use serde_json::{json, Value};
    use tokio::sync::watch;

    type NodeHandler = Arc<dyn Fn(&MockHit) -> MockAction + Send + Sync>;

    struct FakeGroup {
        group: usize,
        leader: Option<u64>,
        members: Vec<u64>,
    }

    struct FakeCluster {
        nodes: HashMap<u64, MockServer>,
        handlers: HashMap<u64, Arc<Mutex<Option<NodeHandler>>>>,
        routes_body: Arc<Mutex<Option<String>>>,
        map_reads: Arc<AtomicU64>,
        /// Whether a read of the map gets its answer (`true`) or waits for it.
        map_gate: watch::Sender<bool>,
    }

    impl FakeCluster {
        async fn start(ids: &[u64]) -> Self {
            let routes_body: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
            let map_reads = Arc::new(AtomicU64::new(0));
            let (map_gate, gate) = watch::channel(true);
            let mut nodes = HashMap::new();
            let mut handlers = HashMap::new();
            for &id in ids {
                let handler_slot: Arc<Mutex<Option<NodeHandler>>> = Arc::new(Mutex::new(None));
                let slot_c = Arc::clone(&handler_slot);
                let routes_c = Arc::clone(&routes_body);
                let reads_c = Arc::clone(&map_reads);
                let gate_c = gate.clone();
                let srv = MockServer::start(move |hit| {
                    if hit.method == "GET" && hit.route() == ROUTES_PATH {
                        reads_c.fetch_add(1, Ordering::SeqCst);
                        let body = routes_c.lock().unwrap().clone();
                        return match body {
                            Some(b) => MockAction::ok(b).held(gate_c.clone()),
                            None => MockAction::json(404, r#"{"error":"not found"}"#),
                        };
                    }
                    let custom = slot_c.lock().unwrap().clone();
                    if let Some(f) = custom {
                        return f(hit);
                    }
                    default_broker_reply(hit)
                })
                .await;
                nodes.insert(id, srv);
                handlers.insert(id, handler_slot);
            }
            Self {
                nodes,
                handlers,
                routes_body,
                map_reads,
                map_gate,
            }
        }

        /// From here on a read of the map is counted and gets no answer, until
        /// [`Self::answer_map_reads`].
        fn hold_map_reads(&self) {
            self.map_gate.send_replace(false);
        }

        fn answer_map_reads(&self) {
            self.map_gate.send_replace(true);
        }

        fn url(&self, id: u64) -> String {
            self.nodes[&id].url()
        }

        fn addr(&self, id: u64) -> String {
            self.nodes[&id].addr()
        }

        fn set_map(
            &self,
            version: &str,
            default_group: usize,
            namespaces: &[(&str, usize)],
            queues: &[(&str, &str)],
            groups: &[FakeGroup],
        ) {
            let ns: Vec<Value> = namespaces
                .iter()
                .map(|(n, g)| json!({"namespace": n, "group": g}))
                .collect();
            let qs: Vec<Value> = queues
                .iter()
                .map(|(q, n)| json!({"queue": q, "namespace": n}))
                .collect();
            let rs: Vec<Value> = groups
                .iter()
                .map(|g| {
                    let nodes: Vec<Value> = g
                        .members
                        .iter()
                        .map(|&m| json!({"id": m, "address": self.addr(m), "voter": true}))
                        .collect();
                    json!({"group": g.group, "leader": g.leader, "nodes": nodes})
                })
                .collect();
            let body = json!({
                "version": version,
                "namespaces": ns,
                "queues": qs,
                "groups": {"default": default_group, "tenantGroups": 1},
                "routes": rs,
            })
            .to_string();
            *self.routes_body.lock().unwrap() = Some(body);
        }

        fn billing_map(&self, version: &str) {
            self.billing_led_by(version, 4);
        }

        fn billing_led_by(&self, version: &str, leader: u64) {
            self.set_map(
                version,
                0,
                &[("billing", 1)],
                &[("invoices", "billing")],
                &[
                    FakeGroup {
                        group: 0,
                        leader: Some(1),
                        members: vec![1, 2],
                    },
                    FakeGroup {
                        group: 1,
                        leader: Some(leader),
                        members: vec![3, 4],
                    },
                ],
            );
        }

        fn set_handler<F>(&self, id: u64, f: F)
        where
            F: Fn(&MockHit) -> MockAction + Send + Sync + 'static,
        {
            *self.handlers[&id].lock().unwrap() = Some(Arc::new(f));
        }

        fn clear_handler(&self, id: u64) {
            *self.handlers[&id].lock().unwrap() = None;
        }

        fn set_group_headers(&self, id: u64, group: usize, leader: Option<&str>) {
            let leader = leader.map(str::to_string);
            self.set_handler(id, move |hit| {
                let mut act = default_broker_reply(hit).header(GROUP_HEADER, &group.to_string());
                if let Some(l) = &leader {
                    act = act.header(GROUP_LEADER_HEADER, l);
                }
                act
            });
        }

        fn set_sub_cluster_headers(&self, id: u64, group: usize, leader: Option<&str>) {
            let leader = leader.map(str::to_string);
            self.set_handler(id, move |hit| {
                let mut act =
                    default_broker_reply(hit).header(SUB_CLUSTER_HEADER, &group.to_string());
                if let Some(l) = &leader {
                    act = act.header(SUB_CLUSTER_LEADER_HEADER, l);
                }
                act
            });
        }

        fn clear_hits(&self) {
            for srv in self.nodes.values() {
                srv.clear();
            }
        }

        /// Non-route-map hits taken by `id`, clearing them.
        fn took(&self, id: u64) -> Vec<MockHit> {
            self.nodes[&id]
                .take_hits()
                .into_iter()
                .filter(|h| !(h.method == "GET" && h.route() == ROUTES_PATH))
                .collect()
        }

        /// Single node that received non-route-map traffic since last clear (`0` if none or >1).
        fn who_took(&self) -> (u64, Vec<String>) {
            let mut ids: Vec<u64> = self.nodes.keys().copied().collect();
            ids.sort_unstable();
            let mut who = 0u64;
            let mut all = Vec::new();
            for id in ids {
                let hs: Vec<String> = self
                    .took(id)
                    .into_iter()
                    .map(|h| format!("{} {}", h.method, h.route()))
                    .collect();
                if !hs.is_empty() {
                    if who != 0 {
                        all.extend(hs);
                        return (0, all);
                    }
                    who = id;
                    all = hs;
                }
            }
            (who, all)
        }

        fn reads(&self) -> u64 {
            self.map_reads.load(Ordering::SeqCst)
        }
    }

    fn default_broker_reply(hit: &MockHit) -> MockAction {
        let route = hit.route();
        if route == "/api/v1/push" {
            let n = hit.json()["items"].as_array().map_or(1, |a| a.len());
            let res: Vec<Value> = (0..n)
                .map(|i| json!({"index": i, "status": "queued", "message_id": format!("m{i}"), "transaction_id": format!("t{i}"), "queueName": "q"}))
                .collect();
            return MockAction::ok(Value::Array(res).to_string());
        }
        if route == "/api/v1/ack" || route == "/api/v1/ack/batch" {
            let n = if route == "/api/v1/ack/batch" {
                hit.json()["acknowledgments"]
                    .as_array()
                    .map_or(1, |a| a.len())
            } else {
                1
            };
            let res: Vec<Value> = (0..n)
                .map(|i| json!({"index": i, "transactionId": format!("t{i}"), "success": true, "leaseReleased": true, "dlq": false, "noop": false}))
                .collect();
            return MockAction::ok(Value::Array(res).to_string());
        }
        if route.starts_with("/api/v1/pop") {
            return MockAction::ok(r#"{"success":true,"messages":[]}"#);
        }
        if route.starts_with("/api/v1/lease/") {
            return MockAction::ok(r#"{"leaseId":"l","success":true,"renewed":1}"#);
        }
        if route == "/api/v1/transaction" {
            return MockAction::ok(r#"{"transactionId":"tx1","success":true,"results":[]}"#);
        }
        if route == "/api/v1/kv" {
            let n = hit.json()["operations"].as_array().map_or(1, |a| a.len());
            let res: Vec<Value> = (0..n)
                .map(|i| json!({"index": i, "op": "get", "found": false, "applied": true, "version": 1}))
                .collect();
            return MockAction::ok(json!({"results": res}).to_string());
        }
        if route.starts_with("/api/v1/kv/") {
            return MockAction::ok(
                r#"{"index":0,"op":"get","found":false,"applied":true,"version":1}"#,
            );
        }
        if route == "/api/v1/timers" {
            let n = hit.json()["operations"].as_array().map_or(1, |a| a.len());
            let res: Vec<Value> = (0..n)
                .map(|i| json!({"index": i, "op": "schedule", "ok": true, "status": "scheduled"}))
                .collect();
            return MockAction::ok(json!({"results": res}).to_string());
        }
        if route.starts_with("/api/v1/timers/") {
            if hit.path.contains("mode=count") {
                return MockAction::ok(r#"{"count":0}"#);
            }
            if hit.method == "DELETE" {
                return MockAction::ok(
                    r#"{"index":0,"op":"cancel","ok":true,"status":"cancelled"}"#,
                );
            }
            if route.matches('/').count() == 4 {
                // GET /api/v1/timers/:queue (list)
                return MockAction::ok(r#"{"timers":[],"truncated":false}"#);
            }
            // GET /api/v1/timers/:queue/:key (peek)
            return MockAction::ok(r#"{"found":false}"#);
        }
        if route == "/api/v1/locks" {
            let ops = hit.json()["operations"]
                .as_array()
                .cloned()
                .unwrap_or_default();
            let res: Vec<Value> = ops
                .iter()
                .enumerate()
                .map(|(i, op)| {
                    let kind = op["op"].as_str().unwrap_or("get");
                    let name = op["name"].as_str().unwrap_or("l");
                    let ns = op["namespace"].as_str().unwrap_or("");
                    let kv_ns = crate::locks::lock_kv_namespace(ns);
                    let guard = json!({"op":"check","ns":kv_ns,"key":format!("{name}#0"),"expect":10,"required":true});
                    match kind {
                        "acquire" => json!({"index":i,"op":"acquire","name":name,"acquired":true,"slot":0,"token":10,"owner":"o","guard":guard}),
                        "renew" => json!({"index":i,"op":"renew","name":name,"renewed":true,"slot":0,"token":11,"guard":guard}),
                        "release" => json!({"index":i,"op":"release","name":name,"released":true,"slot":0}),
                        _ => json!({"index":i,"op":"get","name":name,"held":false,"holders":[]}),
                    }
                })
                .collect();
            return MockAction::ok(json!({"results": res}).to_string());
        }
        if route == "/api/v1/feed" {
            return MockAction::ok(r#"{"entries":[],"next":0,"caughtUp":true}"#);
        }
        if route == "/api/v1/fetch" {
            let req_entries = hit.json()["entries"]
                .as_array()
                .cloned()
                .unwrap_or_default();
            let entries: Vec<Value> = req_entries
                .iter()
                .map(|e| {
                    json!({
                        "queue": e["queue"].as_str().unwrap_or("q"),
                        "partition": e["partition"].as_str().unwrap_or("Default"),
                        "records": [],
                        "highWatermark": 0,
                        "logStartOffset": 0
                    })
                })
                .collect();
            return MockAction::ok(json!({"entries": entries}).to_string());
        }
        if route == "/api/v1/partitions/changed" {
            let q = hit.json()["entries"][0]["queue"]
                .as_str()
                .unwrap_or("q")
                .to_string();
            return MockAction::ok(
                json!({
                    "safeTime": "2026-12-21T00:00:00.000000Z",
                    "safeTimeDegraded": false,
                    "entries": [{"queue": q, "partitions": []}]
                })
                .to_string(),
            );
        }
        if route == "/api/v1/dlq" {
            return MockAction::ok(r#"{"messages":[],"total":0}"#);
        }
        MockAction::ok("{}")
    }

    async fn wait_for<F>(what: &str, mut cond: F)
    where
        F: FnMut() -> bool,
    {
        let deadline = Instant::now() + Duration::from_secs(3);
        while !cond() {
            assert!(Instant::now() < deadline, "timed out waiting for {what}");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    fn ns_client(urls: Vec<String>, nr: Option<NamespaceRoutingConfig>) -> Queen {
        let mut cfg = Config::urls(urls)
            .strategy(Strategy::Namespace)
            .retry_attempts(2)
            .retry_delay(Duration::from_millis(1))
            .failover(true);
        if let Some(nr) = nr {
            cfg = cfg.namespace_routing(nr);
        }
        let q = Queen::connect(cfg).unwrap();
        // It sleeps until an answer names a sub-cluster, which most of these
        // nodes' answers do not.
        q.namespace_router().unwrap().start();
        q
    }

    /// Wait until every one of `urls` has answered `q` and gets the requests of
    /// `queue`.
    async fn reaches(q: &Queen, queue: &str, urls: &[String]) {
        let router = q.namespace_router().unwrap();
        let mut seen = HashSet::new();
        wait_for(&format!("{queue} routed to {urls:?}"), || {
            seen.extend(router.route(&RouteHint::queue(queue)).map(|(u, _)| u));
            urls.iter().all(|u| seen.contains(u))
        })
        .await;
    }

    fn sample_msg(pid: &str, lease: &str) -> Message {
        Message {
            id: "m1".into(),
            transaction_id: "t1".into(),
            trace_id: None,
            data: json!({"n": 1}),
            producer_sub: None,
            headers: None,
            created_at: "2026-12-21T00:00:00Z".into(),
            partition_id: pid.into(),
            partition: "Default".into(),
            lease_id: lease.into(),
            consumer_group: "g".into(),
            offset: Some(1),
        }
    }

    #[tokio::test]
    async fn default_namespace_strategy_uses_sticky_followers_and_fails_over_within_group() {
        let c = FakeCluster::start(&[1, 2, 3, 4, 5]).await;
        c.set_map(
            "v1",
            0,
            &[("billing", 1)],
            &[("invoices", "billing")],
            &[
                FakeGroup {
                    group: 0,
                    leader: Some(1),
                    members: vec![1, 2],
                },
                FakeGroup {
                    group: 1,
                    leader: Some(4),
                    members: vec![3, 4, 5],
                },
            ],
        );

        // Omitted namespace_routing defaults to sticky followers!
        let q = ns_client(vec![c.url(1)], None);
        let router = q.namespace_router().expect("namespace router");
        let invoices = RouteHint::queue("invoices");
        wait_for("a node for invoices", || router.route(&invoices).is_some()).await;
        c.clear_hits();

        for _ in 0..6 {
            q.queue("invoices").push(json!({"n": 1})).await.unwrap();
        }
        assert!(
            c.took(4).is_empty(),
            "default sticky-follower routing must not hit leader 4"
        );
        let n3 = c.took(3).len();
        let n5 = c.took(5).len();
        assert_eq!(n3 + n5, 6);
        assert!(
            n3 == 6 || n5 == 6,
            "default sticky follower should pin to one follower: n3={n3}, n5={n5}"
        );

        let (picked, peer) = if n3 == 6 { (3, 5) } else { (5, 3) };
        router.failed(&c.url(picked));
        reaches(&q, "invoices", &[c.url(peer)]).await;
        c.clear_hits();
        q.queue("invoices").push(json!({"n": 2})).await.unwrap();
        let (who, hits) = c.who_took();
        assert_eq!(
            who, peer,
            "failover from suspected follower {picked} should stay in group 1 on peer {peer}, got {who} ({hits:?})"
        );

        // Suspect peer follower too -> falls back to group 1's remaining member (leader 4).
        router.failed(&c.url(peer));
        reaches(&q, "invoices", &[c.url(4)]).await;
        c.clear_hits();
        q.queue("invoices").push(json!({"n": 3})).await.unwrap();
        let (who, hits) = c.who_took();
        assert_eq!(
            who, 4,
            "with all followers suspected, should fall back to member/leader 4, got {who} ({hits:?})"
        );

        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn explicit_leader_mode_routes_every_call_site_to_its_groups_leader() {
        let c = FakeCluster::start(&[1, 2, 3, 4]).await;
        c.billing_map("v1");

        // Seed only follower 2 of group 0; router discovers nodes 1, 3, 4 from the map.
        let q = ns_client(
            vec![c.url(2)],
            Some(
                NamespaceRoutingConfig::new()
                    .leader_only()
                    .refresh_ms(60_000),
            ),
        );
        reaches(&q, "invoices", &[c.url(4)]).await;
        reaches(&q, "orders", &[c.url(1)]).await;
        let pid_g1 = ((1u64 << 40) + 5).to_string();

        // 1. Direct push (placed queue -> 4, unplaced -> 1, name-prefix only -> 1)
        c.clear_hits();
        q.queue("invoices").push(json!({"n": 1})).await.unwrap();
        assert_eq!(c.who_took().0, 4, "push invoices");

        c.clear_hits();
        q.queue("orders").push(json!({"n": 1})).await.unwrap();
        assert_eq!(c.who_took().0, 1, "push orders");

        c.clear_hits();
        q.queue("billing.x").push(json!({"n": 1})).await.unwrap();
        assert_eq!(c.who_took().0, 1, "push billing.x");

        // 2. Buffered push + flush
        c.clear_hits();
        q.queue("invoices")
            .buffer(BufferOptions::default())
            .push(json!({"n": 1}))
            .await
            .unwrap();
        q.flush_all_buffers().await.unwrap();
        assert_eq!(c.who_took().0, 4, "buffered push invoices");

        // 3. Named pop & discovery pop
        c.clear_hits();
        q.queue("invoices").wait(false).pop().await.unwrap();
        assert_eq!(c.who_took().0, 4, "pop invoices");

        c.clear_hits();
        q.queue_opt(None)
            .namespace("billing")
            .wait(false)
            .pop()
            .await
            .unwrap();
        assert_eq!(c.who_took().0, 4, "discovery pop billing");

        // 4. Single ack & batch ack (including lease-first precedence!)
        c.clear_hits();
        q.ack(&sample_msg(&pid_g1, "g1.lease")).await.unwrap();
        assert_eq!(c.who_took().0, 4, "ack group 1");

        c.clear_hits();
        q.ack(&sample_msg(&pid_g1, "untagged-lease")).await.unwrap();
        assert_eq!(
            c.who_took().0,
            1,
            "ack with untagged lease must route to default group (lease first!)"
        );

        c.clear_hits();
        q.ack(&sample_msg("17", "l")).await.unwrap();
        assert_eq!(c.who_took().0, 1, "ack default group");

        c.clear_hits();
        q.ack_all(&[sample_msg(&pid_g1, "g1.l"), sample_msg(&pid_g1, "g1.l")])
            .await
            .unwrap();
        assert_eq!(c.who_took().0, 4, "ack_all group 1");

        // 5. Lease renew (Queen::renew & Admin::renew_lease)
        c.clear_hits();
        q.renew(&sample_msg(&pid_g1, "g1.lease"), Some(30))
            .await
            .unwrap();
        assert_eq!(c.who_took().0, 4, "renew g1.lease");

        c.clear_hits();
        q.admin().renew_lease("untagged", None).await.unwrap();
        assert_eq!(c.who_took().0, 1, "renew untagged lease");

        // 6. Consumer loop pop + background lease renewal
        let served_once = Arc::new(AtomicBool::new(false));
        let pid_c = pid_g1.clone();
        c.set_handler(4, move |hit| {
            if hit.route().starts_with("/api/v1/pop/") && !served_once.swap(true, Ordering::SeqCst)
            {
                return MockAction::ok(
                    json!({"success": true, "messages": [{
                        "id": "m1", "transactionId": "t1", "data": {"n": 1},
                        "createdAt": "2026-12-21T00:00:00Z", "partitionId": pid_c,
                        "partition": "Default", "leaseId": "g1.consumer-lease",
                        "consumerGroup": "g"
                    }]})
                    .to_string(),
                );
            }
            default_broker_reply(hit)
        });
        c.clear_hits();
        q.queue("invoices")
            .group("g")
            .batch(1)
            .wait(false)
            .limit(1)
            .renew_lease(Duration::from_millis(25))
            .consume(|_msg| async {
                tokio::time::sleep(Duration::from_millis(65)).await;
                Ok::<_, std::convert::Infallible>(())
            })
            .await
            .unwrap();
        let hits4 = c.took(4);
        assert!(
            hits4.iter().any(|h| h.route().starts_with("/api/v1/pop/")),
            "consumer pop on node 4: {hits4:?}"
        );
        assert!(
            hits4
                .iter()
                .any(|h| h.route() == "/api/v1/lease/g1.consumer-lease/extend"),
            "consumer lease renew on node 4: {hits4:?}"
        );
        assert!(
            hits4.iter().any(|h| h.route() == "/api/v1/ack"),
            "consumer auto-ack on node 4: {hits4:?}"
        );
        c.clear_handler(4);

        // 7. Transactions (ack+push, link, KV-only, timer-only, guarded)
        c.clear_hits();
        q.transaction()
            .ack(&sample_msg(&pid_g1, "g1.l"))
            .push("invoices", json!({"n": 1}))
            .unwrap()
            .commit()
            .await
            .unwrap();
        assert_eq!(c.who_took().0, 4, "txn ack+push g1");

        c.clear_hits();
        q.transaction()
            .link("invoices", "p", [&sample_msg(&pid_g1, "g1.l")])
            .unwrap()
            .commit()
            .await
            .unwrap();
        assert_eq!(c.who_took().0, 4, "txn link invoices");

        c.clear_hits();
        q.transaction()
            .kv_put("queen-feed.billing", "q1", json!({"p": 1}), Expiry::Forever)
            .unwrap()
            .commit()
            .await
            .unwrap();
        assert_eq!(c.who_took().0, 4, "txn kv queen-feed.billing");

        c.clear_hits();
        q.transaction()
            .schedule("invoices", "tk1", Duration::from_secs(5), b"hi".to_vec())
            .commit()
            .await
            .unwrap();
        assert_eq!(c.who_took().0, 4, "txn timer invoices");

        // 8. KV (get, put, delete, batch with queen-locks/pg/feed)
        c.clear_hits();
        q.kv().get("billing", "k").await.unwrap();
        assert_eq!(c.who_took().0, 4, "kv get billing");

        c.clear_hits();
        q.kv().get("shop", "k").await.unwrap();
        assert_eq!(c.who_took().0, 1, "kv get shop");

        c.clear_hits();
        q.kv()
            .put("billing", "k", json!(1), Expiry::seconds(60))
            .send()
            .await
            .unwrap();
        assert_eq!(c.who_took().0, 4, "kv put billing");

        c.clear_hits();
        q.kv().delete("billing", "k").send().await.unwrap();
        assert_eq!(c.who_took().0, 4, "kv delete billing");

        for kv_ns in [
            "queen-locks.billing",
            "queen-pg.billing",
            "queen-feed.billing",
        ] {
            c.clear_hits();
            q.kv()
                .batch(vec![KvOperation::get(kv_ns, "k")])
                .await
                .unwrap();
            assert_eq!(c.who_took().0, 4, "kv batch {kv_ns}");
        }

        // 9. Timers (schedule, peek, list, count, cancel)
        c.clear_hits();
        q.timers()
            .schedule("invoices", "t1", Duration::from_secs(10))
            .payload(b"x".to_vec())
            .send()
            .await
            .unwrap();
        assert_eq!(c.who_took().0, 4, "timer schedule invoices");

        c.clear_hits();
        q.timers().peek("invoices", "t1").await.unwrap();
        assert_eq!(c.who_took().0, 4, "timer peek invoices");

        c.clear_hits();
        q.timers().list("invoices").send().await.unwrap();
        assert_eq!(c.who_took().0, 4, "timer list invoices");

        c.clear_hits();
        q.timers().count("invoices", "t").await.unwrap();
        assert_eq!(c.who_took().0, 4, "timer count invoices");

        c.clear_hits();
        q.timers().cancel("invoices", "t1").await.unwrap();
        assert_eq!(c.who_took().0, 4, "timer cancel invoices");

        // 10. Locks (get_in, get, handle with namespace + guarded txn)
        c.clear_hits();
        q.locks().get_in("billing", "inv-run").await.unwrap();
        assert_eq!(c.who_took().0, 4, "locks get_in billing");

        c.clear_hits();
        q.locks().get("daily").await.unwrap();
        assert_eq!(c.who_took().0, 1, "locks get default");

        let lock = q.lock_with(
            "inv-run",
            LockOptions::new(Duration::from_secs(30))
                .namespace("billing")
                .manual_renew(),
        );
        c.clear_hits();
        assert!(lock.acquire().await.unwrap());
        assert_eq!(c.who_took().0, 4, "namespaced lock acquire");
        c.clear_hits();
        q.transaction().guard(&lock).commit().await.unwrap();
        assert_eq!(c.who_took().0, 4, "txn guarded by billing lock");
        c.clear_hits();
        assert!(lock.renew().await.unwrap());
        assert_eq!(c.who_took().0, 4, "namespaced lock renew");
        c.clear_hits();
        assert!(lock.release().await.unwrap());
        assert_eq!(c.who_took().0, 4, "namespaced lock release");

        // 11. Feed (namespace, literal queue, glob queue)
        c.clear_hits();
        let mut fr = q.feed(FeedOptions::new().namespace("billing")).unwrap();
        fr.probe().await.unwrap();
        assert_eq!(c.who_took().0, 4, "feed probe namespace billing");
        fr.read(Some(0)).await.unwrap();
        assert_eq!(c.who_took().0, 4, "feed read namespace billing");
        fr.close();

        c.clear_hits();
        let mut fr_q = q.feed(FeedOptions::new().queues(["invoices"])).unwrap();
        fr_q.read(Some(0)).await.unwrap();
        assert_eq!(c.who_took().0, 4, "feed literal queue invoices");
        fr_q.close();

        c.clear_hits();
        let mut fr_glob = q.feed(FeedOptions::new().queues(["inv*"])).unwrap();
        fr_glob.read(Some(0)).await.unwrap();
        assert_eq!(
            c.who_took().0,
            2,
            "feed glob queue falls back to seed node 2"
        );
        fr_glob.close();

        // 12. Reads (fetch, changed_since) & DLQ
        c.clear_hits();
        q.queue("invoices").fetch(["p1"]).await.unwrap();
        assert_eq!(c.who_took().0, 4, "fetch invoices");

        c.clear_hits();
        q.queue("invoices")
            .changed_since(crate::Since::All)
            .await
            .unwrap();
        assert_eq!(c.who_took().0, 4, "changed_since invoices");

        c.clear_hits();
        q.queue("invoices").dlq(None, None).await.unwrap();
        assert_eq!(c.who_took().0, 4, "dlq invoices");

        // 13. Admin::routes() reads the same map
        let m = q.admin().routes().await.unwrap();
        assert_eq!(m.version, "v1");
        assert_eq!(m.namespaces.get("billing"), Some(&1));
        assert_eq!(
            m.queues.get("invoices").map(String::as_str),
            Some("billing")
        );
        assert_eq!(m.groups[&1].leader, Some(4));

        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn members_round_robin_followers_only_and_known_urls_only() {
        let c = FakeCluster::start(&[1, 2, 3, 4, 5]).await;
        c.set_map(
            "v1",
            0,
            &[("billing", 1)],
            &[("invoices", "billing")],
            &[
                FakeGroup {
                    group: 0,
                    leader: Some(1),
                    members: vec![1, 2],
                },
                FakeGroup {
                    group: 1,
                    leader: Some(4),
                    members: vec![3, 4, 5],
                },
            ],
        );

        // members: true, followers: false, sticky: false -> spread evenly across 3, 4, 5
        let q_all = ns_client(
            vec![c.url(1)],
            Some(
                NamespaceRoutingConfig::new()
                    .refresh_ms(60_000)
                    .members(true)
                    .followers(false)
                    .sticky(false),
            ),
        );
        reaches(&q_all, "invoices", &[c.url(3), c.url(4), c.url(5)]).await;
        c.clear_hits();
        for _ in 0..6 {
            q_all.queue("invoices").push(json!({"n": 1})).await.unwrap();
        }
        assert_eq!(c.took(3).len(), 2);
        assert_eq!(c.took(4).len(), 2);
        assert_eq!(c.took(5).len(), 2);
        assert!(c.took(1).is_empty() && c.took(2).is_empty());
        q_all.close().await.unwrap();

        // members: true, followers: true, sticky: false -> spread evenly across followers 3 & 5 only
        let q_f = ns_client(
            vec![c.url(1)],
            Some(
                NamespaceRoutingConfig::new()
                    .refresh_ms(60_000)
                    .members(true)
                    .followers(true)
                    .sticky(false),
            ),
        );
        reaches(&q_f, "invoices", &[c.url(3), c.url(5)]).await;
        c.clear_hits();
        for _ in 0..6 {
            q_f.queue("invoices").push(json!({"n": 1})).await.unwrap();
        }
        assert_eq!(c.took(3).len(), 3);
        assert_eq!(c.took(5).len(), 3);
        assert!(
            c.took(4).is_empty(),
            "leader must not be hit in followers mode"
        );
        q_f.close().await.unwrap();

        // known_urls_only: seeds [1, 3] with leader_only -> group 1 leader 4 is unknown, group 0 leader 1 is known
        let q_k = ns_client(
            vec![c.url(1), c.url(3)],
            Some(
                NamespaceRoutingConfig::new()
                    .leader_only()
                    .refresh_ms(60_000)
                    .known_urls_only(true),
            ),
        );
        reaches(&q_k, "orders", &[c.url(1)]).await;
        c.clear_hits();
        q_k.queue("invoices").push(json!({"n": 1})).await.unwrap();
        assert!(
            c.took(4).is_empty(),
            "unknown leader 4 must not be routed to"
        );
        c.clear_hits();
        q_k.queue("orders").push(json!({"n": 1})).await.unwrap();
        assert_eq!(c.who_took().0, 1);
        q_k.close().await.unwrap();
    }

    #[tokio::test]
    async fn header_observation_follows_leaders_handles_group_mismatch_and_skips_redundant_refreshes(
    ) {
        let c = FakeCluster::start(&[1, 2, 3, 4]).await;
        // Node 3 led before, so it has answered this client already.
        c.billing_led_by("v0", 3);

        let q = ns_client(
            vec![c.url(1)],
            Some(
                NamespaceRoutingConfig::new()
                    .leader_only()
                    .refresh_ms(60_000)
                    .min_refresh_gap_ms(1),
            ),
        );
        let router = q.namespace_router().unwrap();
        reaches(&q, "invoices", &[c.url(3)]).await;
        c.billing_map("v1");
        router.refresh().await.unwrap();
        reaches(&q, "invoices", &[c.url(4)]).await;

        // 1. x-queen-group-leader names node 3 -> immediate follow + refresh.
        // The map still names node 4, and the client believes a map it reads: the
        // read is held until the second push is out, or it could end before it.
        let before = c.reads();
        c.hold_map_reads();
        c.set_group_headers(4, 1, Some("3"));
        c.clear_hits();
        q.queue("invoices").push(json!({"n": 1})).await.unwrap();
        assert_eq!(c.who_took().0, 4);
        wait_for("refresh after leader change", || c.reads() > before).await;
        q.queue("invoices").push(json!({"n": 2})).await.unwrap();
        assert_eq!(c.who_took().0, 3, "must immediately follow leader=3");
        c.answer_map_reads();

        // 2. Agreeing headers trigger ZERO extra refreshes
        c.set_group_headers(4, 1, Some("4"));
        c.billing_map("v1");
        router.refresh().await.unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
        let settled = c.reads();
        for _ in 0..5 {
            q.queue("invoices").push(json!({"n": 1})).await.unwrap();
        }
        tokio::time::sleep(Duration::from_millis(40)).await;
        assert_eq!(
            c.reads(),
            settled,
            "agreeing headers must not trigger extra refreshes"
        );

        // 3. x-queen-sub-cluster / x-queen-sub-cluster-leader also followed immediately
        let before = c.reads();
        c.hold_map_reads();
        c.set_sub_cluster_headers(4, 1, Some("3"));
        c.clear_hits();
        q.queue("invoices").push(json!({"n": 1})).await.unwrap();
        assert_eq!(c.who_took().0, 4);
        wait_for("refresh after sub-cluster header", || c.reads() > before).await;
        q.queue("invoices").push(json!({"n": 2})).await.unwrap();
        assert_eq!(
            c.who_took().0,
            3,
            "must immediately follow x-queen-sub-cluster-leader=3"
        );
        c.answer_map_reads();

        // 4. Missing leader header triggers refresh
        c.clear_handler(4);
        router.refresh().await.unwrap();
        tokio::time::sleep(Duration::from_millis(15)).await;
        let before = c.reads();
        c.set_group_headers(4, 1, None);
        q.queue("invoices").push(json!({"n": 1})).await.unwrap();
        wait_for("refresh on missing leader header", || c.reads() > before).await;

        // 5. Mismatched group header triggers refresh to new map
        let before = c.reads();
        c.set_group_headers(4, 0, Some("1"));
        c.set_map(
            "v2",
            0,
            &[("billing", 1)],
            &[],
            &[
                FakeGroup {
                    group: 0,
                    leader: Some(1),
                    members: vec![1, 2],
                },
                FakeGroup {
                    group: 1,
                    leader: Some(4),
                    members: vec![3, 4],
                },
            ],
        );
        q.queue("invoices").push(json!({"n": 1})).await.unwrap();
        wait_for("map v2", || {
            c.reads() > before && router.map().is_some_and(|m| m.version == "v2")
        })
        .await;
        c.clear_hits();
        q.queue("invoices").push(json!({"n": 1})).await.unwrap();
        assert_eq!(c.who_took().0, 1, "after v2 invoices lives in group 0");

        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn wrong_group_refreshes_without_retrying_or_suspecting() {
        let c = FakeCluster::start(&[1, 2, 3, 4]).await;
        c.billing_map("v1");
        let q = ns_client(
            vec![c.url(1)],
            Some(
                NamespaceRoutingConfig::new()
                    .leader_only()
                    .refresh_ms(60_000)
                    .min_refresh_gap_ms(1),
            ),
        );
        let router = q.namespace_router().unwrap();
        reaches(&q, "invoices", &[c.url(4)]).await;
        let before = c.reads();

        c.set_handler(4, |_| {
            MockAction::json(
                400,
                r#"{"error":"wrong_group: not in this raft group; group=0 placed=0","code":"wrong_group"}"#,
            )
        });
        c.clear_hits();
        let err = q.queue("invoices").push(json!({"n": 1})).await.unwrap_err();
        assert_eq!(err.status(), Some(400));
        assert_eq!(err.code().map(|c| c.as_str()), Some(WRONG_GROUP_CODE));
        assert_eq!(c.took(4).len(), 1, "4xx wrong_group must not retry");
        assert!(c.took(1).is_empty(), "4xx wrong_group must not fail over");
        assert!(
            !router.is_suspected(&c.url(4)),
            "wrong_group must not mark answering node suspected"
        );
        wait_for("refresh after wrong_group", || c.reads() > before).await;

        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn failover_suspect_backoff_recovery_periodic_refresh_and_old_broker_fallback() {
        // 1. Old broker (404 on /api/v1/namespaces) -> the seeds, as with affinity
        let old = FakeCluster::start(&[1, 2]).await;
        let q_old = ns_client(
            vec![old.url(1), old.url(2)],
            Some(NamespaceRoutingConfig::new().refresh_ms(60_000)),
        );
        wait_for("404 probe", || old.reads() > 0).await;
        old.clear_hits();
        let affinity = Config::urls([old.url(1), old.url(2)]).strategy(Strategy::Affinity);
        let q_affinity = Queen::connect(affinity).unwrap();
        let mut used = HashSet::new();
        for i in 0..20 {
            let queue = format!("invoices-{i}");
            q_old.queue(&queue).push(json!({"n": 1})).await.unwrap();
            let who = old.who_took().0;
            q_affinity
                .queue(&queue)
                .push(json!({"n": 1}))
                .await
                .unwrap();
            assert_eq!(
                who,
                old.who_took().0,
                "{queue} goes where affinity sends it"
            );
            used.insert(who);
        }
        assert_eq!(used, HashSet::from([1, 2]));
        q_old.close().await.unwrap();

        // 2. Dropped connection on routed leader -> immediate failover to seed node 1,
        //    leader stays suspected, then recovers after suspect_ms.
        let c = FakeCluster::start(&[1, 2, 3, 4]).await;
        c.billing_map("v1");
        let q = ns_client(
            vec![c.url(1)],
            Some(
                NamespaceRoutingConfig::new()
                    .leader_only()
                    .refresh_ms(60_000)
                    .suspect_ms(200),
            ),
        );
        reaches(&q, "invoices", &[c.url(4)]).await;

        c.set_handler(4, |_| MockAction::Close);
        c.clear_hits();
        q.queue("invoices").push(json!({"n": 1})).await.unwrap();
        assert_eq!(c.took(4).len(), 1, "first attempt went to leader 4");
        assert_eq!(c.took(1).len(), 1, "failover succeeded on seed node 1");

        // While suspected: skips 4 completely.
        q.queue("invoices").push(json!({"n": 2})).await.unwrap();
        assert_eq!(c.who_took().0, 1, "skips suspected leader 4");

        // Recover node 4 and wait out suspect_ms.
        c.clear_handler(4);
        tokio::time::sleep(Duration::from_millis(240)).await;
        reaches(&q, "invoices", &[c.url(4)]).await;
        c.clear_hits();
        q.queue("invoices").push(json!({"n": 3})).await.unwrap();
        assert_eq!(c.who_took().0, 4, "returns to leader 4 after suspect_ms");
        q.close().await.unwrap();

        // 3. Periodic refresh picks up leader move with zero traffic
        let q_p = ns_client(
            vec![c.url(1)],
            Some(NamespaceRoutingConfig::new().leader_only().refresh_ms(25)),
        );
        let r_p = q_p.namespace_router().unwrap();
        wait_for("v1", || r_p.map().is_some_and(|m| m.version == "v1")).await;
        c.set_map(
            "v2",
            0,
            &[("billing", 1)],
            &[("invoices", "billing")],
            &[
                FakeGroup {
                    group: 0,
                    leader: Some(1),
                    members: vec![1, 2],
                },
                FakeGroup {
                    group: 1,
                    leader: Some(3),
                    members: vec![3, 4],
                },
            ],
        );
        wait_for("v2", || r_p.map().is_some_and(|m| m.version == "v2")).await;
        reaches(&q_p, "invoices", &[c.url(3)]).await;
        c.clear_hits();
        q_p.queue("invoices").push(json!({"n": 1})).await.unwrap();
        assert_eq!(c.who_took().0, 3);
        q_p.close().await.unwrap();
    }

    #[tokio::test]
    async fn non_idempotent_kv_and_lock_writes_never_failover_or_retry() {
        let c = FakeCluster::start(&[1, 2]).await;
        // Node 1 returns 500 on every non-route call; node 2 returns 200.
        c.set_handler(1, |_| MockAction::json(500, r#"{"error":"boom"}"#));

        // Use a single-node + multi-node RoundRobin client to test both non-routed
        // and routed no_failover_retry!
        let make_two = || {
            Queen::connect(
                Config::urls([c.url(1), c.url(2)])
                    .strategy(Strategy::RoundRobin)
                    .retry_attempts(3)
                    .retry_delay(Duration::from_millis(1))
                    .failover(true),
            )
            .unwrap()
        };

        // Idempotent KV get fails over from node 1 -> node 2 and succeeds.
        c.clear_hits();
        make_two().kv().get("billing", "k").await.unwrap();
        assert_eq!(c.took(1).len(), 1);
        assert_eq!(c.took(2).len(), 1);

        // Idempotent unconditional KV put fails over from node 1 -> node 2.
        c.clear_hits();
        make_two()
            .kv()
            .put("billing", "k", json!(1), Expiry::seconds(60))
            .send()
            .await
            .unwrap();
        assert_eq!(c.took(1).len(), 1);
        assert_eq!(c.took(2).len(), 1);

        // Non-idempotent KV writes: put_if_absent, incr, delete, conditional put (expect) -> 1 attempt only!
        c.clear_hits();
        assert!(make_two()
            .kv()
            .put_if_absent("billing", "k", json!(1), Expiry::seconds(60))
            .send()
            .await
            .is_err());
        assert_eq!(c.took(1).len(), 1);
        assert_eq!(c.took(2).len(), 0, "put_if_absent must not fail over");

        c.clear_hits();
        assert!(make_two()
            .kv()
            .incr("billing", "k", 1, Expiry::seconds(60))
            .send()
            .await
            .is_err());
        assert_eq!(c.took(1).len(), 1);
        assert_eq!(c.took(2).len(), 0, "incr must not fail over");

        c.clear_hits();
        assert!(make_two().kv().delete("billing", "k").send().await.is_err());
        assert_eq!(c.took(1).len(), 1);
        assert_eq!(c.took(2).len(), 0, "delete must not fail over");

        c.clear_hits();
        assert!(make_two()
            .kv()
            .put("billing", "k", json!(1), Expiry::seconds(60))
            .expect(1)
            .send()
            .await
            .is_err());
        assert_eq!(c.took(1).len(), 1);
        assert_eq!(c.took(2).len(), 0, "conditional put must not fail over");

        // Idempotent lock ops: get and acquire WITH owner -> fail over to node 2!
        c.clear_hits();
        make_two().locks().get("job").await.unwrap();
        assert_eq!(c.took(1).len(), 1);
        assert_eq!(c.took(2).len(), 1);

        c.clear_hits();
        make_two()
            .locks()
            .send(LockOp::acquire("job", 30).owner("w1"))
            .await
            .unwrap();
        assert_eq!(c.took(1).len(), 1);
        assert_eq!(c.took(2).len(), 1);

        // Non-idempotent lock ops: release, renew, ownerless acquire -> 1 attempt only!
        for (what, op) in [
            ("release", LockOp::release("job", 10)),
            ("renew", LockOp::renew("job", 10, 30).owner("w1")),
            ("ownerless acquire", LockOp::acquire("job", 30)),
        ] {
            c.clear_hits();
            assert!(make_two().locks().send(op).await.is_err(), "{what}");
            assert_eq!(c.took(1).len(), 1, "{what} hit node 1 once");
            assert_eq!(c.took(2).len(), 0, "{what} must not fail over");
        }
    }

    // As the default strategy: nodes this client cannot reach, clusters
    // without sub-clusters.

    /// A map whose one group, the default, has its nodes at these addresses;
    /// the first one leads.
    fn map_naming(version: &str, addresses: &[String]) -> String {
        let nodes: Vec<Value> = addresses
            .iter()
            .enumerate()
            .map(|(i, a)| json!({"id": i + 1, "address": a, "voter": true}))
            .collect();
        json!({
            "version": version,
            "namespaces": [],
            "queues": [],
            "groups": {"default": 0},
            "routes": [{"group": 0, "leader": 1, "nodes": nodes}],
        })
        .to_string()
    }

    fn quick() -> NamespaceRoutingConfig {
        NamespaceRoutingConfig::new().suspect_ms(10)
    }

    #[tokio::test]
    async fn a_request_never_waits_for_an_address_that_does_not_answer() {
        let c = FakeCluster::start(&[1]).await;
        // They accept connections and never answer: a request there waits for
        // its timeout.
        let silent: Vec<std::net::TcpListener> = (0..2)
            .map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap())
            .collect();
        let addresses: Vec<String> = silent
            .iter()
            .map(|l| l.local_addr().unwrap().to_string())
            .collect();
        *c.routes_body.lock().unwrap() = Some(map_naming("v1", &addresses));

        let q = ns_client(vec![c.url(1)], Some(quick()));
        let router = q.namespace_router().unwrap();
        wait_for("map", || router.map().is_some()).await;
        c.clear_hits();
        for i in 0..20 {
            let start = Instant::now();
            let queue = q.queue("invoices");
            tokio::time::timeout(Duration::from_secs(2), queue.push(json!({"n": i})))
                .await
                .unwrap_or_else(|_| panic!("push {i} waited for a silent address"))
                .unwrap();
            assert!(start.elapsed() < Duration::from_secs(1), "push {i} waited");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(c.took(1).len(), 20, "the configured node took them all");
        let tried = silent.iter().any(|l| {
            l.set_nonblocking(true).unwrap();
            l.accept().is_ok()
        });
        assert!(tried, "the addresses were tried, in the background");
        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn another_cluster_at_an_address_of_the_map_gets_no_request() {
        let mine = FakeCluster::start(&[1]).await;
        let other = FakeCluster::start(&[9]).await;
        *mine.routes_body.lock().unwrap() = Some(map_naming("mine", &[other.addr(9)]));
        *other.routes_body.lock().unwrap() = Some(map_naming("other", &[other.addr(9)]));

        let q = ns_client(vec![mine.url(1)], Some(quick()));
        let router = q.namespace_router().unwrap();
        wait_for("map", || router.map().is_some()).await;
        for i in 0..10 {
            q.queue("invoices").push(json!({"n": i})).await.unwrap();
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(other.reads() > 0, "it was asked for its map");
        assert!(other.took(9).is_empty(), "and got no request");
        assert_eq!(mine.took(1).len(), 10);
        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn a_node_that_failed_is_asked_before_it_gets_a_request() {
        let c = FakeCluster::start(&[1]).await;
        // Dead, it drops every request, the reads of the map too.
        let dead = Arc::new(AtomicBool::new(false));
        let (is_dead, routes) = (Arc::clone(&dead), Arc::clone(&c.routes_body));
        let node = MockServer::start(move |hit| {
            if is_dead.load(Ordering::SeqCst) {
                return MockAction::Close;
            }
            if hit.route() == ROUTES_PATH {
                return MockAction::ok(routes.lock().unwrap().clone().unwrap());
            }
            default_broker_reply(hit)
        })
        .await;
        *c.routes_body.lock().unwrap() = Some(map_naming("v1", &[node.addr()]));

        let q = ns_client(vec![c.url(1)], Some(quick().min_refresh_gap_ms(60_000)));
        reaches(&q, "invoices", &[node.url()]).await;
        c.clear_hits();
        node.clear();
        dead.store(true, Ordering::SeqCst);
        for i in 0..10 {
            q.queue("invoices").push(json!({"n": i})).await.unwrap();
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        let hits = node.hits();
        let asked = hits.iter().filter(|h| h.route() == ROUTES_PATH).count();
        assert_eq!(
            hits.len() - asked,
            1,
            "only the request that found it dead: {hits:?}"
        );
        assert!(
            asked > 0 && asked < 10,
            "and the router's questions, less and less often: {asked}"
        );
        assert_eq!(c.took(1).len(), 10);
        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn the_default_sends_nothing_of_its_own_until_an_answer_names_a_sub_cluster() {
        let c = FakeCluster::start(&[1, 2]).await;
        *c.routes_body.lock().unwrap() = Some(map_naming("v1", &[c.addr(2)]));
        let q = Queen::connect_to(c.url(1)).unwrap();
        for i in 0..3 {
            q.queue("invoices").push(json!({"n": i})).await.unwrap();
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(c.reads(), 0, "no read of the map");
        assert_eq!(c.took(1).len(), 3);

        c.set_sub_cluster_headers(1, 0, Some("1"));
        q.queue("invoices").push(json!({"n": 4})).await.unwrap();
        reaches(&q, "invoices", &[c.url(2)]).await;
        c.clear_hits();
        q.queue("invoices").push(json!({"n": 5})).await.unwrap();
        assert_eq!(c.who_took().0, 2);
        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn a_single_configured_node_gets_the_attempts_it_always_had() {
        let c = FakeCluster::start(&[1, 2]).await;
        // (strategy, the node the map routes to)
        for (strategy, routed) in [
            (Strategy::Namespace, None),
            (Strategy::Affinity, None),
            (Strategy::Namespace, Some(1)),
            (Strategy::Namespace, Some(2)),
        ] {
            c.clear_handler(1);
            c.clear_handler(2);
            let q = Queen::connect(
                Config::new(c.url(1))
                    .strategy(strategy)
                    .retry_delay(Duration::from_millis(5)),
            )
            .unwrap();
            if let Some(id) = routed {
                *c.routes_body.lock().unwrap() = Some(map_naming("v1", &[c.addr(id)]));
                q.namespace_router().unwrap().start();
                reaches(&q, "invoices", &[c.url(id)]).await;
            }
            let calls = AtomicU64::new(0);
            c.set_handler(1, move |hit| {
                if calls.fetch_add(1, Ordering::SeqCst) < 2 {
                    return MockAction::json(503, r#"{"error":"no leader"}"#);
                }
                default_broker_reply(hit)
            });
            c.set_handler(2, |_| MockAction::json(503, r#"{"error":"no leader"}"#));
            c.clear_hits();
            q.queue("invoices").push(json!({"n": 1})).await.unwrap();
            assert_eq!(c.took(1).len(), 3, "{strategy}, routed to {routed:?}");
            q.close().await.unwrap();
        }
    }

    #[tokio::test]
    async fn admin_namespace_methods_match_wire_contract() {
        let srv = MockServer::start(|hit| match (hit.method.as_str(), hit.route()) {
            ("PUT", "/api/v1/namespaces/billing") => {
                MockAction::ok(r#"{"namespace":"billing","group":1,"declared":true}"#)
            }
            ("GET", "/api/v1/namespaces/billing") => {
                MockAction::ok(r#"{"namespace":"billing","group":1,"declared":true}"#)
            }
            ("PUT", "/api/v1/namespaces/billing/aliases") => {
                MockAction::ok(r#"{"namespace":"billing","aliases":{"kv":["rates"],"locks":["inv-run"]}}"#)
            }
            ("GET", "/api/v1/namespaces") => MockAction::ok(
                r#"{"version":"v9","namespaces":[{"namespace":"billing","subCluster":1}],"queues":[],"groups":{"default":0},"routes":[{"subCluster":1,"leader":4,"nodes":[{"id":4,"address":"127.0.0.1:6604","voter":true}]}]}"#,
            ),
            _ => MockAction::json(404, r#"{"error":"unexpected"}"#),
        })
        .await;

        let q = Queen::connect_to(srv.url()).unwrap();
        let placed = q.admin().place_namespace("billing", 1).await.unwrap();
        assert_eq!(placed["declared"], true);
        let got = q.admin().get_namespace("billing").await.unwrap();
        assert_eq!(got["group"], 1);
        let aliases = q
            .admin()
            .set_namespace_aliases("billing", &["rates"], &["inv-run"])
            .await
            .unwrap();
        assert_eq!(aliases["namespace"], "billing");
        let map = q.admin().routes().await.unwrap();
        assert_eq!(map.version, "v9");
        assert_eq!(map.namespaces["billing"], 1);
        assert_eq!(map.groups[&1].leader, Some(4));

        let hits = srv.hits();
        assert_eq!(hits.len(), 4);
        assert_eq!(hits[0].method, "PUT");
        assert_eq!(hits[0].route(), "/api/v1/namespaces/billing");
        assert_eq!(hits[0].json(), json!({"group": 1}));
        assert_eq!(hits[1].method, "GET");
        assert_eq!(hits[1].route(), "/api/v1/namespaces/billing");
        assert_eq!(hits[2].method, "PUT");
        assert_eq!(hits[2].route(), "/api/v1/namespaces/billing/aliases");
        assert_eq!(
            hits[2].json(),
            json!({"kv": ["rates"], "locks": ["inv-run"]})
        );
        assert_eq!(hits[3].method, "GET");
        assert_eq!(hits[3].route(), "/api/v1/namespaces");
    }
}

#[cfg(test)]
pub(crate) mod mock_http {
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::watch;

    #[derive(Debug, Clone)]
    pub(crate) struct MockHit {
        pub method: String,
        pub path: String,
        pub body: String,
    }

    impl MockHit {
        pub fn route(&self) -> &str {
            self.path.split('?').next().unwrap_or(&self.path)
        }

        pub fn json(&self) -> serde_json::Value {
            serde_json::from_str(&self.body).unwrap_or(serde_json::Value::Null)
        }
    }

    #[derive(Debug, Clone)]
    pub(crate) enum MockAction {
        Respond {
            status: u16,
            headers: Vec<(String, String)>,
            body: String,
        },
        /// The answer goes out once the gate is open (`true`).
        Held {
            gate: watch::Receiver<bool>,
            then: Box<MockAction>,
        },
        Close,
    }

    impl MockAction {
        pub fn held(self, gate: watch::Receiver<bool>) -> Self {
            Self::Held {
                gate,
                then: Box::new(self),
            }
        }

        pub fn ok(body: impl Into<String>) -> Self {
            Self::json(200, body)
        }

        pub fn json(status: u16, body: impl Into<String>) -> Self {
            Self::Respond {
                status,
                headers: Vec::new(),
                body: body.into(),
            }
        }

        pub fn header(mut self, name: &str, value: &str) -> Self {
            if let Self::Respond { headers, .. } = &mut self {
                headers.push((name.into(), value.into()));
            }
            self
        }
    }

    type Handler = Arc<dyn Fn(&MockHit) -> MockAction + Send + Sync>;

    pub(crate) struct MockServer {
        port: u16,
        hits: Arc<Mutex<Vec<MockHit>>>,
        accept: tokio::task::JoinHandle<()>,
        conns: Arc<Mutex<Vec<tokio::task::JoinHandle<()>>>>,
    }

    impl Drop for MockServer {
        fn drop(&mut self) {
            self.accept.abort();
            for t in self.conns.lock().unwrap().drain(..) {
                t.abort();
            }
        }
    }

    impl MockServer {
        pub async fn start<F>(f: F) -> Self
        where
            F: Fn(&MockHit) -> MockAction + Send + Sync + 'static,
        {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let hits = Arc::new(Mutex::new(Vec::new()));
            let conns: Arc<Mutex<Vec<tokio::task::JoinHandle<()>>>> =
                Arc::new(Mutex::new(Vec::new()));
            let handler: Handler = Arc::new(f);
            let hits_c = Arc::clone(&hits);
            let conns_c = Arc::clone(&conns);
            let accept = tokio::spawn(async move {
                loop {
                    let Ok((stream, _)) = listener.accept().await else {
                        return;
                    };
                    let h = Arc::clone(&handler);
                    let hs = Arc::clone(&hits_c);
                    let t = tokio::spawn(async move { serve_conn(stream, hs, h).await });
                    let mut guard = conns_c.lock().unwrap();
                    guard.retain(|j| !j.is_finished());
                    guard.push(t);
                }
            });
            Self {
                port,
                hits,
                accept,
                conns,
            }
        }

        pub fn url(&self) -> String {
            format!("http://127.0.0.1:{}", self.port)
        }

        pub fn addr(&self) -> String {
            format!("127.0.0.1:{}", self.port)
        }

        pub fn hits(&self) -> Vec<MockHit> {
            self.hits.lock().unwrap().clone()
        }

        pub fn take_hits(&self) -> Vec<MockHit> {
            std::mem::take(&mut *self.hits.lock().unwrap())
        }

        pub fn clear(&self) {
            self.hits.lock().unwrap().clear();
        }
    }

    async fn serve_conn(mut stream: TcpStream, hits: Arc<Mutex<Vec<MockHit>>>, handler: Handler) {
        let mut buf: Vec<u8> = Vec::with_capacity(2048);
        loop {
            let head_end = loop {
                if let Some(i) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                    break i + 4;
                }
                let mut chunk = [0u8; 2048];
                match stream.read(&mut chunk).await {
                    Ok(0) | Err(_) => return,
                    Ok(n) => buf.extend_from_slice(&chunk[..n]),
                }
            };
            let head = String::from_utf8_lossy(&buf[..head_end]).to_string();
            let mut lines = head.split("\r\n");
            let req_line = lines.next().unwrap_or_default().to_string();
            let mut parts = req_line.split_whitespace();
            let method = parts.next().unwrap_or_default().to_string();
            let path = parts.next().unwrap_or_default().to_string();
            let mut hdrs: HashMap<String, String> = HashMap::new();
            for line in lines {
                if let Some((k, v)) = line.split_once(':') {
                    hdrs.insert(k.trim().to_ascii_lowercase(), v.trim().to_string());
                }
            }
            let want: usize = hdrs
                .get("content-length")
                .and_then(|v| v.parse().ok())
                .unwrap_or(0);
            buf.drain(..head_end);
            while buf.len() < want {
                let mut chunk = [0u8; 4096];
                match stream.read(&mut chunk).await {
                    Ok(0) | Err(_) => return,
                    Ok(n) => buf.extend_from_slice(&chunk[..n]),
                }
            }
            let body = String::from_utf8_lossy(&buf[..want]).to_string();
            buf.drain(..want);

            let hit = MockHit { method, path, body };
            let mut action = handler(&hit);
            hits.lock().unwrap().push(hit);
            while let MockAction::Held { mut gate, then } = action {
                let _ = gate.wait_for(|open| *open).await;
                action = *then;
            }

            match action {
                MockAction::Held { .. } => unreachable!("opened above"),
                MockAction::Close => return,
                MockAction::Respond {
                    status,
                    headers,
                    body,
                } => {
                    let mut resp =
                        format!("HTTP/1.1 {status} Status\r\nContent-Type: application/json\r\n");
                    for (k, v) in headers {
                        resp.push_str(&format!("{k}: {v}\r\n"));
                    }
                    let body = if status == 204 { String::new() } else { body };
                    resp.push_str(&format!("Content-Length: {}\r\n\r\n", body.len()));
                    if stream.write_all(resp.as_bytes()).await.is_err() {
                        return;
                    }
                    if !body.is_empty() && stream.write_all(body.as_bytes()).await.is_err() {
                        return;
                    }
                    let _ = stream.flush().await;
                }
            }
        }
    }
}
