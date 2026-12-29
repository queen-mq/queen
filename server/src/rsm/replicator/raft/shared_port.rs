//! One Raft port for every raft group of a node (PLAN_NAMESPACES.md, decision
//! 4).
//!
//! A node of several raft groups opens one Raft port per group: group `g` on
//! the base port plus `g` (`cluster::group_raft_addr`). Every group a node
//! runs is now also served on its BASE port (group 0's, `QUEEN_RAFT_LISTEN`):
//! group 0 at the paths it always had, group `g` ≥ 1 under `/g/<g>`
//! (`/g/2/raft/v1/append`), and [`GROUPS_PATH`] answers what the port serves.
//! With `QUEEN_RAFT_GROUP_PORTS=0` a node opens the base port only: one port
//! to open in Kubernetes and in a firewall, whatever the number of groups.
//!
//! # The server
//!
//! The node's first group to start binds the base port ([`serve::hold`]).
//! Group 0 serves it on its own runtime, as it always did, its own requests
//! taking no step more; another group's request is handed to that group's
//! routes and runs on that group's own runtime. A node that runs no group 0
//! and whose groups keep no ports of their own (`QUEEN_RAFT_GROUP_PORTS=0`;
//! every node of a sub-cluster other than 0, `QUEEN_SUB_CLUSTER`) has the
//! first group to serve do as group 0 does, on its own runtime: all that
//! group's raft calls, and every call a follower forwards to its leader, come
//! here, so none of them takes a hop from a runtime of the port's own, and its
//! socket work is not left to that runtime's two threads. (At 3M msg/s into
//! each of two sub-clusters, 2026-12-21, sub-cluster 1 measured the same with
//! and without the hop: push p99 19.6 ms against 19.8; it is the cost at more
//! than that this saves.) A node that runs no group 0 and keeps its own ports
//! serves the base port, which then carries little, on a small runtime of the
//! port's own.
//!
//! # The callers
//!
//! A member's address for group `g` stays its base port plus `g`: the group's
//! membership records it so. A caller asks the base port behind it what it
//! serves ([`prefix`], the answer kept [`FRESH`]) and calls group `g` there,
//! under `/g/<g>`, only when the node said it keeps no port of its own for
//! its groups; else on port plus `g`, as before. So by default nothing a
//! group sends moves; the base port carries other groups only on a node set
//! to `QUEEN_RAFT_GROUP_PORTS=0`. A node of a release before this one answers
//! [`GROUPS_PATH`] with a 404 and is called as before. A call that cannot
//! connect makes the caller ask again ([`refresh`]): a node restarted with
//! another setting is followed within a second. A standby link cannot ask
//! (it holds the source's link token only): it tries the group's own port,
//! then the base port, and keeps to the one that answered ([`link_urls`]).
//!
//! The cost of the one port: that node's group 0 runtime carries the socket
//! work of every group it serves, and each of their requests takes one hop to
//! its group's runtime.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, RwLock};
use std::time::{Duration, Instant};

/// Where a caller asks a base port what it serves: a JSON
/// `{"groups": [0, 2], "ownPorts": false}`.
pub(crate) const GROUPS_PATH: &str = "/raft/v1/groups";

/// How long a base port's answer is used before it is asked again.
pub(crate) const FRESH: Duration = Duration::from_secs(10);

/// How soon a base port that did not answer is asked again.
const RETRY: Duration = Duration::from_secs(1);

/// How long a caller waits for a base port's first answer.
const ASK_TTL: Duration = Duration::from_secs(2);

/// Group `group`'s paths on a base port: behind this.
pub(crate) fn group_prefix(group: usize) -> String {
    format!("/g/{group}")
}

/// The base Raft address (group 0's) of a member whose Raft address for
/// `group` is `addr`: its port minus `group`. `None` for an address that is
/// not `host:port`, or a port below `group`.
pub(crate) fn base_of(addr: &str, group: usize) -> Option<String> {
    let addr = addr.trim();
    if group == 0 {
        return Some(addr.to_string());
    }
    let (host, port) = addr.rsplit_once(':')?;
    let port: u16 = port.parse().ok()?;
    let base = port.checked_sub(u16::try_from(group).ok()?)?;
    Some(format!("{host}:{base}"))
}

/// A request path on a base port: its group and the path its group's routes
/// know. `None`: a group prefix that names no group.
pub(crate) fn split_path(path: &str) -> Option<(usize, &str)> {
    match path.strip_prefix("/g/") {
        Some(after) => {
            let (n, rest) = match after.find('/') {
                Some(i) => (&after[..i], &after[i..]),
                None => (after, "/"),
            };
            let g: usize = n.parse().ok()?;
            (g >= 1 && !n.starts_with('0')).then_some((g, rest))
        }
        None => Some((0, path)),
    }
}

/// What a base port said.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Said {
    /// Nothing yet.
    Unknown,
    /// A node of a release before the shared port.
    Legacy,
    /// It serves its groups; `own_ports`: on their own ports too.
    Shared { own_ports: bool },
}

impl Said {
    /// Whether the node's groups are called on its base port.
    fn via_base(self) -> bool {
        self == Said::Shared { own_ports: false }
    }
}

/// A [`GROUPS_PATH`] answer: what it says of the node's own ports (a missing
/// field: it keeps them).
fn said_of(body: &[u8]) -> Option<Said> {
    let v: serde_json::Value = serde_json::from_slice(body).ok()?;
    v.get("groups")?.as_array()?;
    let own_ports = v.get("ownPorts").and_then(|o| o.as_bool()).unwrap_or(true);
    Some(Said::Shared { own_ports })
}

// ---------------------------------------------------------------------------
// The callers
// ---------------------------------------------------------------------------

/// What a base port said, and until when that is used.
struct Known {
    said: Said,
    until: Instant,
    asking: bool,
    /// When it was last asked.
    asked: Option<Instant>,
    /// Set once the base port was first asked: the callers that find nothing
    /// known wait for that answer ([`prefix`]).
    first: Arc<tokio::sync::OnceCell<()>>,
}

impl Known {
    fn new() -> Known {
        Known {
            said: Said::Unknown,
            until: Instant::now(),
            asking: false,
            asked: None,
            first: Arc::new(tokio::sync::OnceCell::new()),
        }
    }
}

static PEERS: LazyLock<RwLock<HashMap<String, Known>>> = LazyLock::new(Default::default);

/// Bumped whenever a base port's answer changes where its groups are called:
/// a caller that keeps a URL ([`super::network`]'s peers) builds it again.
static GENERATION: AtomicU64 = AtomicU64::new(0);

/// [`GENERATION`]'s value.
pub(crate) fn generation() -> u64 {
    GENERATION.load(Ordering::Acquire)
}

/// The URL prefix (`http://host:port[/g/<g>]`) of group `group` on the member
/// whose Raft address for it is `addr`, from what its base port said: the
/// base port when the node keeps no port of its own for its groups, else
/// `addr` itself. Asks the base port again, in the background, when that
/// answer is old.
pub(crate) fn url_prefix(addr: &str, group: usize, token: Option<&str>) -> String {
    let addr = addr.trim();
    if group == 0 {
        return format!("http://{addr}");
    }
    let Some(base) = base_of(addr, group) else {
        return format!("http://{addr}");
    };
    let (via_base, ask) = {
        let peers = PEERS.read().unwrap_or_else(|p| p.into_inner());
        match peers.get(&base) {
            Some(k) => (k.said.via_base(), !k.asking && Instant::now() >= k.until),
            None => (false, true),
        }
    };
    if ask {
        ask_later(base.clone(), token.map(str::to_string));
    }
    if via_base {
        format!("http://{base}{}", group_prefix(group))
    } else {
        format!("http://{addr}")
    }
}

/// [`url_prefix`], waiting for the base port's first answer (at most
/// [`ASK_TTL`]) when it was never asked.
pub(crate) async fn prefix(addr: &str, group: usize, token: Option<&str>) -> String {
    if group != 0 {
        if let Some(base) = base_of(addr, group) {
            let first = PEERS
                .write()
                .unwrap_or_else(|p| p.into_inner())
                .entry(base.clone())
                .or_insert_with(Known::new)
                .first
                .clone();
            if !first.initialized() {
                let token = token.map(str::to_string);
                let _ = tokio::time::timeout(
                    ASK_TTL + Duration::from_millis(500),
                    first.get_or_init(|| ask(base, token)),
                )
                .await;
            }
        }
    }
    url_prefix(addr, group, token)
}

/// [`prefix`] and `path`.
pub(crate) async fn url(addr: &str, group: usize, path: &str, token: Option<&str>) -> String {
    format!("{}{path}", prefix(addr, group, token).await)
}

/// [`prefix`], for a caller that writes its own request on a socket: the
/// address to connect to, and the path its group's routes are behind there
/// (empty: at the root).
pub(crate) async fn endpoint(addr: &str, group: usize, token: Option<&str>) -> (String, String) {
    let p = prefix(addr, group, token).await;
    let rest = p.strip_prefix("http://").unwrap_or(&p);
    match rest.find('/') {
        Some(i) => (rest[..i].to_string(), rest[i..].to_string()),
        None => (rest.to_string(), String::new()),
    }
}

/// A call to group `group` at `addr` failed: ask the base port behind it
/// again what it serves, now unless it was asked within [`RETRY`] (the node
/// may have restarted with its own ports turned off, or with an older
/// release). A caller that keeps its URL builds it again when the answer
/// changes where the group is called ([`generation`]).
pub(crate) fn refresh(addr: &str, group: usize, token: Option<&str>) {
    if group == 0 {
        return;
    }
    let Some(base) = base_of(addr, group) else {
        return;
    };
    let due = {
        let mut peers = PEERS.write().unwrap_or_else(|p| p.into_inner());
        let k = peers.entry(base.clone()).or_insert_with(Known::new);
        k.until = Instant::now();
        !k.asking && k.asked.is_none_or(|t| t.elapsed() >= RETRY)
    };
    if due {
        ask_later(base, token.map(str::to_string));
    }
}

/// Ask base port `base` what it serves, in the background (nothing when no
/// runtime runs here, or while it is being asked already).
fn ask_later(base: String, token: Option<String>) {
    let Ok(rt) = tokio::runtime::Handle::try_current() else {
        return;
    };
    {
        let mut peers = PEERS.write().unwrap_or_else(|p| p.into_inner());
        let k = peers.entry(base.clone()).or_insert_with(Known::new);
        if k.asking {
            return;
        }
        k.asking = true;
        k.asked = Some(Instant::now());
    }
    rt.spawn(async move {
        ask(base.clone(), token).await;
        if let Some(k) = PEERS
            .write()
            .unwrap_or_else(|p| p.into_inner())
            .get_mut(&base)
        {
            k.asking = false;
        }
    });
}

/// Ask base port `base` what it serves, and keep the answer. A port that
/// does not answer keeps what it said last.
async fn ask(base: String, token: Option<String>) {
    // A client of its own: asked every [`FRESH`] at most, and a client kept
    // across calls would keep connections of a runtime that may be gone.
    let answer = super::network::post_status(
        &super::network::http_client(),
        &format!("http://{base}{GROUPS_PATH}"),
        token.as_deref(),
        "application/json",
        axum::body::Body::empty(),
        ASK_TTL,
    )
    .await;
    let (said, fresh) = match answer {
        Ok((status, body)) if status.is_success() => match said_of(&body) {
            Some(s) => (Some(s), FRESH),
            None => (None, RETRY),
        },
        Ok((status, _)) if status == axum::http::StatusCode::NOT_FOUND => {
            (Some(Said::Legacy), FRESH)
        }
        _ => (None, RETRY),
    };
    let mut peers = PEERS.write().unwrap_or_else(|p| p.into_inner());
    let k = peers.entry(base).or_insert_with(Known::new);
    if let Some(said) = said {
        if k.said.via_base() != said.via_base() {
            GENERATION.fetch_add(1, Ordering::AcqRel);
        }
        k.said = said;
    }
    k.until = Instant::now() + fresh;
}

/// Whether a node of group `group` is there on base port `base`: a process
/// answers within `wait`, whatever it says (a refusal comes from a process that
/// runs too), or takes the connection and says nothing, for it may go on later
/// (a machine that was paused). `wait` is longer than a connection may take
/// (2 s, [`super::network::http_client`]). Asked on a connection of its own:
/// one kept from before says nothing of a machine that is gone.
///
/// A node that says it runs other groups and not this one has the address now:
/// it is not the one asked for.
pub(crate) async fn answers(base: &str, group: usize, token: Option<&str>, wait: Duration) -> bool {
    let said = super::network::post_status(
        &super::network::http_client(),
        &format!("http://{}{GROUPS_PATH}", base.trim()),
        token,
        "application/json",
        axum::body::Body::empty(),
        wait,
    )
    .await;
    match said {
        Err(super::network::Fail::Unreachable(_)) => false,
        Ok((status, body)) if status.is_success() => runs(&body, group).unwrap_or(true),
        _ => true,
    }
}

/// Whether the node whose address for group `group` is `addr` says that it is
/// not a node of sub-clusters (`"subCluster": null`). One that does not answer
/// does not say so, nor does one of a release before 2026-12-29, which leaves it
/// out, nor a node of sub-clusters that has not opened all of its groups yet.
pub(crate) async fn says_plain(addr: &str, group: usize, token: Option<&str>) -> bool {
    let Some(base) = base_of(addr.trim(), group) else {
        return false;
    };
    let said = super::network::post(
        &super::network::http_client(),
        &format!("http://{base}{GROUPS_PATH}"),
        token,
        "application/json",
        axum::body::Body::empty(),
        ASK_TTL,
    )
    .await;
    said.is_ok_and(|body| is_plain(&body))
}

fn is_plain(body: &[u8]) -> bool {
    serde_json::from_slice::<serde_json::Value>(body)
        .is_ok_and(|v| v.get("subCluster").is_some_and(|n| n.is_null()))
}

/// Whether a [`GROUPS_PATH`] answer names `group`. `None`: it is not one.
fn runs(body: &[u8], group: usize) -> Option<bool> {
    let v: serde_json::Value = serde_json::from_slice(body).ok()?;
    let groups = v.get("groups")?.as_array()?;
    Some(groups.iter().any(|g| g.as_u64() == Some(group as u64)))
}

/// The source addresses a standby last reached on the source's base port. A
/// standby holds the source's link token, not its Raft token, so it cannot
/// ask what a base port serves: it tries ([`link_urls`]).
static LINKS: LazyLock<std::sync::Mutex<std::collections::HashSet<String>>> =
    LazyLock::new(Default::default);

/// Direct base-port URL for `path` of group `group` on a source node whose
/// base Raft address is `base` (`QUEEN_SUB_CLUSTER` / `group_ports = false`,
/// where every group ≥ 1 lives behind `/g/<group>` on the base port).
pub(crate) fn link_base_url(base: &str, group: usize, path: &str) -> String {
    let base = base.trim();
    if group == 0 {
        format!("http://{base}{path}")
    } else {
        format!("http://{base}{}{path}", group_prefix(group))
    }
}

/// The URLs a standby tries, in order, for `path` of a source's group `group`
/// whose address for it is `addr` (its own port): where it was reached last
/// first, then the other. Each says whether it is the base port.
pub(crate) fn link_urls(addr: &str, group: usize, path: &str) -> Vec<(String, bool)> {
    let addr = addr.trim();
    let own = (format!("http://{addr}{path}"), false);
    let Some(base) = (group != 0).then(|| base_of(addr, group)).flatten() else {
        return vec![own];
    };
    let shared = (format!("http://{base}{}{path}", group_prefix(group)), true);
    let base_first = LINKS
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .contains(addr);
    if base_first {
        vec![shared, own]
    } else {
        vec![own, shared]
    }
}

/// A standby reached the source address `addr` on its base port, or not.
pub(crate) fn link_reached(addr: &str, on_base: bool) {
    let mut links = LINKS.lock().unwrap_or_else(|p| p.into_inner());
    if on_base {
        links.insert(addr.trim().to_string());
    } else {
        links.remove(addr.trim());
    }
}

// ---------------------------------------------------------------------------
// The server
// ---------------------------------------------------------------------------

#[cfg(feature = "server")]
pub(crate) mod serve {
    use std::collections::{BTreeMap, BTreeSet, HashMap};
    use std::sync::{Arc, LazyLock, Mutex, RwLock};

    use axum::http::StatusCode;
    use axum::response::{IntoResponse, Response};
    use tokio::sync::oneshot;

    use super::super::cluster::TOKEN_HEADER;
    use super::super::network;
    use super::{group_prefix, split_path, GROUPS_PATH};

    /// A group's routes on the port, and the runtime they run on.
    struct Group {
        router: axum::Router,
        rt: tokio::runtime::Handle,
    }

    /// A node's base Raft port.
    struct Port {
        /// The groups whose requests [`dispatch`] hands over: every group
        /// served here but a group 0 that serves the port itself (another
        /// group that serves it is here too, for the requests its routes do
        /// not take). Written only when a group starts or stops; read once a
        /// request.
        groups: RwLock<BTreeMap<usize, Group>>,
        state: Mutex<PortState>,
        /// The cluster's Raft token: what [`GROUPS_PATH`] asks for.
        token: Option<Arc<str>>,
        /// The node's groups listen on their own ports too
        /// (`QUEEN_RAFT_GROUP_PORTS`): said to callers, who call them there.
        own_ports: bool,
        /// The node's sub-cluster, if it is a node of sub-clusters: said to
        /// callers ([`super::says_plain`]).
        sub_cluster: Option<usize>,
    }

    #[derive(Default)]
    struct PortState {
        /// The node's groups that hold the port.
        holders: BTreeSet<usize>,
        /// Bound, and not listened on yet.
        socket: Option<tokio::net::TcpSocket>,
        /// The group that serves the port on its own runtime: group 0, or on
        /// a node without one whose groups keep no ports of their own, the
        /// first group to serve.
        direct: Option<usize>,
        stop: Option<oneshot::Sender<()>>,
        /// The port's own runtime, when no group 0 serves it.
        runtime: Option<tokio::runtime::Runtime>,
    }

    static PORTS: LazyLock<Mutex<HashMap<String, Arc<Port>>>> = LazyLock::new(Default::default);

    /// A group's hold on its node's base Raft port. Let go when the group
    /// stops: the last hold stops the port, and the group that serves the
    /// port on its runtime takes it down with it.
    pub(crate) struct Hold {
        base: String,
        group: usize,
        port: Arc<Port>,
        registered: bool,
    }

    /// Take `group`'s hold on its node's base port `base` (the address the
    /// node's group 0 listens on). The node's first hold binds it: a port
    /// another process holds fails the open, as a group's own port does.
    pub(crate) fn hold(
        base: &str,
        group: usize,
        token: Option<Arc<str>>,
        own_ports: bool,
        sub_cluster: Option<usize>,
    ) -> std::io::Result<Hold> {
        let mut ports = PORTS.lock().unwrap_or_else(|p| p.into_inner());
        // Port 0 is a port of its own each time it is bound: never shared.
        let shared = !base.trim().ends_with(":0");
        let port = match ports.get(base).filter(|_| shared) {
            Some(port) => port.clone(),
            None => {
                let socket = network::bind(base)?;
                let port = Arc::new(Port {
                    groups: RwLock::new(BTreeMap::new()),
                    state: Mutex::new(PortState {
                        socket: Some(socket),
                        ..PortState::default()
                    }),
                    token,
                    own_ports,
                    sub_cluster,
                });
                if shared {
                    ports.insert(base.to_string(), port.clone());
                }
                port
            }
        };
        let mut st = port.state.lock().unwrap_or_else(|p| p.into_inner());
        if !st.holders.insert(group) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::AddrInUse,
                format!("the raft port {base} serves raft group {group} already"),
            ));
        }
        drop(st);
        Ok(Hold {
            base: base.to_string(),
            group,
            port,
            registered: false,
        })
    }

    impl Hold {
        /// Serve the group's `router` on the port from now on, on the
        /// calling runtime (the group's own). The first group to serve
        /// listens: group 0 on its runtime, its routes first and the other
        /// groups' behind them; on a node without group 0 whose groups keep no
        /// ports of their own, that first group the same way, its routes under
        /// its `/g/<group>`; any other first group on a runtime of the port's
        /// own.
        pub(crate) fn serve(&mut self, router: axum::Router) -> std::io::Result<()> {
            let rt = tokio::runtime::Handle::current();
            let port = self.port.clone();
            let mut st = port.state.lock().unwrap_or_else(|p| p.into_inner());
            if self.group == 0 || !port.own_ports {
                if let Some(socket) = st.socket.take() {
                    let listener = network::listen(socket)?;
                    let routes = if self.group == 0 {
                        router
                    } else {
                        // Its requests its routes do not take (a path they do
                        // not know) still reach them through `dispatch`.
                        port.groups
                            .write()
                            .unwrap_or_else(|p| p.into_inner())
                            .insert(
                                self.group,
                                Group {
                                    router: router.clone(),
                                    rt: rt.clone(),
                                },
                            );
                        self.registered = true;
                        axum::Router::new().nest(&group_prefix(self.group), router)
                    };
                    let others = port.clone();
                    let app = routes.fallback(move |req: axum::extract::Request| {
                        let port = others.clone();
                        async move { dispatch(&port, req).await }
                    });
                    let (stop_tx, stop_rx) = oneshot::channel::<()>();
                    st.stop = Some(stop_tx);
                    st.direct = Some(self.group);
                    rt.spawn(serve_app(listener, app, port.token.is_some(), stop_rx));
                    return Ok(());
                }
            }
            port.groups
                .write()
                .unwrap_or_else(|p| p.into_inner())
                .insert(self.group, Group { router, rt });
            self.registered = true;
            let Some(socket) = st.socket.take() else {
                return Ok(());
            };
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .thread_name("queen-raft-port")
                .enable_all()
                .build()?;
            let listener = {
                let _in = runtime.enter();
                network::listen(socket)?
            };
            let served = port.clone();
            let app = axum::Router::new().fallback(move |req: axum::extract::Request| {
                let port = served.clone();
                async move { dispatch(&port, req).await }
            });
            let (stop_tx, stop_rx) = oneshot::channel::<()>();
            st.stop = Some(stop_tx);
            runtime.spawn(serve_app(listener, app, port.token.is_some(), stop_rx));
            st.runtime = Some(runtime);
            Ok(())
        }
    }

    async fn serve_app(
        listener: tokio::net::TcpListener,
        app: axum::Router,
        token: bool,
        stop: oneshot::Receiver<()>,
    ) {
        network::serve_router(listener, app, token, async move {
            let _ = stop.await;
        })
        .await;
    }

    impl Drop for Hold {
        fn drop(&mut self) {
            if self.registered {
                self.port
                    .groups
                    .write()
                    .unwrap_or_else(|p| p.into_inner())
                    .remove(&self.group);
            }
            let mut ports = PORTS.lock().unwrap_or_else(|p| p.into_inner());
            let mut st = self.port.state.lock().unwrap_or_else(|p| p.into_inner());
            st.holders.remove(&self.group);
            // The group serving the port on its runtime takes it down with
            // it: the node's other groups are no longer reached there (a
            // node stops its groups together).
            if !(st.holders.is_empty() || st.direct == Some(self.group)) {
                return;
            }
            if let Some(stop) = st.stop.take() {
                let _ = stop.send(());
            }
            st.direct = None;
            st.socket = None;
            let runtime = st.runtime.take();
            drop(st);
            if ports
                .get(&self.base)
                .is_some_and(|p| Arc::ptr_eq(p, &self.port))
            {
                ports.remove(&self.base);
            }
            drop(ports);
            // On a thread of its own, as a group's runtime is
            // (`shutdown_raft`): a hold may be let go on a runtime's thread.
            // The port is free again once this returns.
            if let Some(rt) = runtime {
                std::thread::scope(|s| {
                    s.spawn(move || rt.shutdown_timeout(std::time::Duration::from_secs(5)));
                });
            }
        }
    }

    /// Whether the node's base port `base` is served on a runtime of the
    /// port's own (tests).
    #[cfg(test)]
    pub(crate) fn on_a_runtime_of_its_own(base: &str) -> bool {
        PORTS
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(base)
            .is_some_and(|p| {
                p.state
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .runtime
                    .is_some()
            })
    }

    fn token_ok(want: &Option<Arc<str>>, headers: &axum::http::HeaderMap) -> bool {
        let Some(want) = want else {
            return true;
        };
        let Some(got) = headers.get(TOKEN_HEADER) else {
            return false;
        };
        let (got, want) = (got.as_bytes(), want.as_bytes());
        if got.len() != want.len() {
            return false;
        }
        let diff = got.iter().zip(want).fold(0u8, |d, (a, b)| d | (a ^ b));
        std::hint::black_box(diff) == 0
    }

    /// A request of the base port that a group 0 serving the port did not
    /// take: what the port serves, or a group's request, run by its routes on
    /// its own runtime.
    async fn dispatch(port: &Port, mut req: axum::extract::Request) -> Response {
        let path = req.uri().path().to_string();
        if path == GROUPS_PATH {
            if !token_ok(&port.token, req.headers()) {
                return (StatusCode::UNAUTHORIZED, "bad raft token").into_response();
            }
            let direct = port.state.lock().unwrap_or_else(|p| p.into_inner()).direct == Some(0);
            let mut groups: Vec<usize> = port
                .groups
                .read()
                .unwrap_or_else(|p| p.into_inner())
                .keys()
                .copied()
                .collect();
            if direct {
                groups.insert(0, 0);
            }
            return (
                StatusCode::OK,
                [(axum::http::header::CONTENT_TYPE, "application/json")],
                serde_json::json!({
                    "groups": groups,
                    "ownPorts": port.own_ports,
                    "subCluster": port.sub_cluster,
                })
                .to_string(),
            )
                .into_response();
        }
        let Some((group, rest)) = split_path(&path) else {
            return (StatusCode::NOT_FOUND, "no such raft group").into_response();
        };
        let target = port
            .groups
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .get(&group)
            .map(|g| (g.router.clone(), g.rt.clone()));
        let Some((router, rt)) = target else {
            // Group 0's own routes did not take it (an unknown path), or
            // the node runs no group 0: what a node of any release answers.
            if group == 0 {
                return (StatusCode::NOT_FOUND, "not found").into_response();
            }
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                format!("raft group {group} is not served on this node"),
            )
                .into_response();
        };
        if group != 0 {
            let at = match req.uri().query() {
                Some(q) => format!("{rest}?{q}"),
                None => rest.to_string(),
            };
            match at.parse() {
                Ok(uri) => *req.uri_mut() = uri,
                Err(_) => return (StatusCode::BAD_REQUEST, "bad path").into_response(),
            }
        }
        use tower::ServiceExt;
        match rt.spawn(async move { router.oneshot(req).await }).await {
            Ok(Ok(resp)) => resp,
            _ => (
                StatusCode::SERVICE_UNAVAILABLE,
                format!("raft group {group} is stopping"),
            )
                .into_response(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_groups_address_comes_back_to_its_base_port() {
        assert_eq!(base_of("h:7400", 0).as_deref(), Some("h:7400"));
        assert_eq!(base_of("h:7402", 2).as_deref(), Some("h:7400"));
        assert_eq!(
            base_of("10.0.0.1:7401", 1).as_deref(),
            Some("10.0.0.1:7400")
        );
        assert_eq!(base_of("[::1]:7403", 3).as_deref(), Some("[::1]:7400"));
        assert_eq!(base_of("h:1", 2), None);
        assert_eq!(base_of("nohost", 1), None);
    }

    #[test]
    fn a_base_port_path_names_its_group() {
        assert_eq!(split_path("/raft/v1/append"), Some((0, "/raft/v1/append")));
        assert_eq!(
            split_path("/g/2/raft/v1/append"),
            Some((2, "/raft/v1/append"))
        );
        assert_eq!(
            split_path("/g/12/link/v1/read"),
            Some((12, "/link/v1/read"))
        );
        assert_eq!(split_path("/g/1"), Some((1, "/")));
        for bad in ["/g/0/raft/v1/append", "/g/01/raft", "/g/x/raft", "/g//raft"] {
            assert_eq!(split_path(bad), None, "{bad}");
        }
    }

    #[test]
    fn a_node_is_without_sub_clusters_only_when_it_says_so() {
        let plain = |body: &str| is_plain(body.as_bytes());
        assert!(plain(
            r#"{"groups":[0],"ownPorts":false,"subCluster":null}"#
        ));
        assert!(!plain(r#"{"groups":[0],"ownPorts":false,"subCluster":0}"#));
        // A release before 2026-12-29: nobody knows.
        assert!(!plain(r#"{"groups":[0],"ownPorts":false}"#));
        assert!(!plain(""));
    }

    #[test]
    fn an_answer_says_whether_the_node_keeps_its_own_ports() {
        let off = said_of(br#"{"groups":[0,2],"ownPorts":false}"#).unwrap();
        assert!(off.via_base());
        let on = said_of(br#"{"groups":[0,2],"ownPorts":true}"#).unwrap();
        assert!(!on.via_base());
        // Said by nothing: it keeps them.
        assert!(!said_of(br#"{"groups":[0]}"#).unwrap().via_base());
        assert_eq!(said_of(b"nope"), None);
        assert!(!Said::Legacy.via_base() && !Said::Unknown.via_base());
    }

    #[test]
    fn a_standby_tries_the_place_it_reached_last_first() {
        assert_eq!(
            link_urls("s:7400", 0, "/link/v1/read"),
            vec![("http://s:7400/link/v1/read".to_string(), false)]
        );
        let own = ("http://s:7402/link/v1/read".to_string(), false);
        let base = ("http://s:7400/g/2/link/v1/read".to_string(), true);
        assert_eq!(
            link_urls("s:7402", 2, "/link/v1/read"),
            vec![own.clone(), base.clone()]
        );
        link_reached("s:7402", true);
        assert_eq!(
            link_urls("s:7402", 2, "/link/v1/read"),
            vec![base.clone(), own.clone()]
        );
        link_reached("s:7402", false);
        assert_eq!(link_urls("s:7402", 2, "/link/v1/read"), vec![own, base]);
    }

    #[test]
    fn a_caller_uses_the_base_port_only_for_a_node_without_its_own_ports() {
        // Nothing known, and no runtime to ask with: the group's own port.
        assert_eq!(url_prefix("h1:7402", 2, None), "http://h1:7402");
        assert_eq!(url_prefix("h1:7400", 0, None), "http://h1:7400");
        {
            let mut peers = PEERS.write().unwrap();
            let mut one_port = Known::new();
            one_port.said = Said::Shared { own_ports: false };
            one_port.until = Instant::now() + FRESH;
            peers.insert("h2:7400".into(), one_port);
            let mut own_ports = Known::new();
            own_ports.said = Said::Shared { own_ports: true };
            own_ports.until = Instant::now() + FRESH;
            peers.insert("h3:7400".into(), own_ports);
            let mut legacy = Known::new();
            legacy.said = Said::Legacy;
            legacy.until = Instant::now() + FRESH;
            peers.insert("h4:7400".into(), legacy);
        }
        assert_eq!(url_prefix("h2:7402", 2, None), "http://h2:7400/g/2");
        assert_eq!(url_prefix("h2:7401", 1, None), "http://h2:7400/g/1");
        assert_eq!(url_prefix("h2:7400", 0, None), "http://h2:7400");
        assert_eq!(url_prefix("h3:7402", 2, None), "http://h3:7402");
        assert_eq!(url_prefix("h4:7402", 2, None), "http://h4:7402");
    }
}

#[cfg(all(test, feature = "server"))]
mod serve_tests {
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use super::serve::hold;
    use super::{prefix, refresh, url_prefix, GROUPS_PATH};

    fn runtime(name: &'static str) -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .thread_name(name)
            .enable_all()
            .build()
            .unwrap()
    }

    /// A group's routes: its number, and the thread that ran it.
    fn routes(g: usize) -> axum::Router {
        axum::Router::new().route(
            "/raft/v1/state",
            axum::routing::post(move || async move {
                format!("{g} {}", std::thread::current().name().unwrap_or(""))
            }),
        )
    }

    /// A free port with a few free ones above it.
    fn free_base() -> u16 {
        crate::rsm::tests::ports::free_port_runs(1, 4)[0]
    }

    /// The status and body of a POST, or what failed.
    async fn post(url: &str, token: Option<&str>) -> Result<(u16, String), String> {
        super::super::network::post_status(
            &super::super::network::http_client(),
            url,
            token,
            "application/json",
            axum::body::Body::empty(),
            Duration::from_secs(2),
        )
        .await
        .map(|(s, b)| (s.as_u16(), String::from_utf8_lossy(&b).into_owned()))
        .map_err(|e| format!("{e:?}"))
    }

    #[test]
    fn every_group_of_a_node_is_served_on_its_base_port_and_runs_on_its_own_runtime() {
        let port = free_base();
        let base = format!("127.0.0.1:{port}");
        let token: Option<Arc<str>> = Some(Arc::from("t"));
        let t = Some("t");
        let (g0, g2, client) = (runtime("group-0"), runtime("group-2"), runtime("client"));
        let mut h0 = hold(&base, 0, token.clone(), false, None).unwrap();
        let mut h2 = hold(&base, 2, token.clone(), false, None).unwrap();
        assert!(
            hold(&base, 2, token.clone(), false, None).is_err(),
            "one hold a group"
        );
        g0.block_on(async { h0.serve(routes(0)).unwrap() });
        g2.block_on(async { h2.serve(routes(2)).unwrap() });
        client.block_on(async {
            let at = |path: &str| format!("http://{base}{path}");
            assert_eq!(
                post(&at("/raft/v1/state"), t).await.unwrap(),
                (200, "0 group-0".into())
            );
            assert_eq!(
                post(&at("/g/2/raft/v1/state"), t).await.unwrap(),
                (200, "2 group-2".into())
            );
            let (status, said) = post(&at(GROUPS_PATH), t).await.unwrap();
            assert_eq!(status, 200);
            assert_eq!(
                serde_json::from_str::<serde_json::Value>(&said).unwrap(),
                serde_json::json!({"groups": [0, 2], "ownPorts": false, "subCluster": null})
            );
            assert_eq!(post(&at(GROUPS_PATH), None).await.unwrap().0, 401);
            // A group the node does not run; a group 0 behind a prefix; a
            // path no group has.
            assert_eq!(post(&at("/g/3/raft/v1/state"), t).await.unwrap().0, 503);
            assert_eq!(post(&at("/g/0/raft/v1/state"), t).await.unwrap().0, 404);
            assert_eq!(post(&at("/raft/v1/nothing"), t).await.unwrap().0, 404);
            // A caller calls group 2 there: the node keeps no port of its own.
            let own = format!("127.0.0.1:{}", port + 2);
            assert_eq!(prefix(&own, 2, t).await, format!("http://{base}/g/2"));
            assert_eq!(prefix(&base, 0, t).await, format!("http://{base}"));
        });
        drop(h2);
        client.block_on(async {
            let gone = post(&format!("http://{base}/g/2/raft/v1/state"), t).await;
            assert_eq!(gone.unwrap().0, 503);
        });
        // Group 0 takes the port down with it.
        drop(h0);
        client.block_on(async {
            let end = Instant::now() + Duration::from_secs(5);
            while post(&format!("http://{base}/raft/v1/state"), t)
                .await
                .is_ok()
            {
                assert!(Instant::now() < end, "the port still answers");
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        });
    }

    #[test]
    fn a_caller_follows_a_node_restarted_without_its_own_ports() {
        let port = free_base();
        let base = format!("127.0.0.1:{port}");
        let own = format!("127.0.0.1:{}", port + 1);
        let (g1, client) = (runtime("group-1"), runtime("client"));
        let mut h = hold(&base, 1, None, true, Some(1)).unwrap();
        g1.block_on(async { h.serve(routes(1)).unwrap() });
        client.block_on(async {
            assert_eq!(prefix(&own, 1, None).await, format!("http://{own}"));
        });
        drop(h);
        let end = Instant::now() + Duration::from_secs(5);
        let mut h = loop {
            match hold(&base, 1, None, false, None) {
                Ok(h) => break h,
                Err(e) => {
                    assert!(Instant::now() < end, "the port stays taken: {e}");
                    std::thread::sleep(Duration::from_millis(20));
                }
            }
        };
        g1.block_on(async { h.serve(routes(1)).unwrap() });
        client.block_on(async {
            // What it said is fresh: nothing asks it again by itself, and a
            // raft peer keeps its URL until what a base port said changes.
            assert_eq!(url_prefix(&own, 1, None), format!("http://{own}"));
            // A call to its own port fails: that alone asks again.
            refresh(&own, 1, None);
            let end = Instant::now() + Duration::from_secs(5);
            let learned = || {
                super::PEERS
                    .read()
                    .unwrap()
                    .get(&base)
                    .is_some_and(|k| k.said.via_base())
            };
            while !learned() {
                assert!(Instant::now() < end, "the caller did not follow the node");
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            assert_eq!(url_prefix(&own, 1, None), format!("http://{base}/g/1"));
        });
    }

    #[test]
    fn a_node_without_group_0_serves_its_base_port_on_a_runtime_of_its_own() {
        let port = free_base();
        let base = format!("127.0.0.1:{port}");
        let (g0, g1, client) = (runtime("group-0"), runtime("group-1"), runtime("client"));
        let mut h1 = hold(&base, 1, None, true, Some(1)).unwrap();
        g1.block_on(async { h1.serve(routes(1)).unwrap() });
        client.block_on(async {
            let at = |path: &str| format!("http://{base}{path}");
            assert_eq!(
                post(&at("/g/1/raft/v1/state"), None).await.unwrap(),
                (200, "1 group-1".into())
            );
            // No group 0 here: what a node of any release answers.
            assert_eq!(post(&at("/raft/v1/state"), None).await.unwrap().0, 404);
            let said = post(&at(GROUPS_PATH), None).await.unwrap().1;
            assert_eq!(
                serde_json::from_str::<serde_json::Value>(&said).unwrap(),
                serde_json::json!({"groups": [1], "ownPorts": true, "subCluster": 1})
            );
            // A node that keeps its own ports is called on them.
            let own = format!("127.0.0.1:{}", port + 1);
            assert_eq!(prefix(&own, 1, None).await, format!("http://{own}"));
        });
        // A group 0 that starts later is handed its requests too.
        let mut h0 = hold(&base, 0, None, true, None).unwrap();
        g0.block_on(async { h0.serve(routes(0)).unwrap() });
        client.block_on(async {
            assert_eq!(
                post(&format!("http://{base}/raft/v1/state"), None)
                    .await
                    .unwrap(),
                (200, "0 group-0".into())
            );
        });
        drop(h0);
        drop(h1);
        // Let go by every group: the port is free for the node's next life
        // in this process.
        let end = Instant::now() + Duration::from_secs(5);
        let mut again = loop {
            match hold(&base, 0, None, true, None) {
                Ok(h) => break h,
                Err(e) => {
                    assert!(Instant::now() < end, "the port stays taken: {e}");
                    std::thread::sleep(Duration::from_millis(20));
                }
            }
        };
        g0.block_on(async { again.serve(routes(0)).unwrap() });
        client.block_on(async {
            assert_eq!(
                post(&format!("http://{base}/raft/v1/state"), None)
                    .await
                    .unwrap(),
                (200, "0 group-0".into())
            );
        });
    }

    /// A sub-cluster's node (no group 0, no ports of its own): all its
    /// group's raft calls and forwarded calls come to the base port, so the
    /// group serves it on its own runtime, as group 0 does, with no runtime of
    /// the port's own between them.
    #[test]
    fn a_node_without_group_0_or_ports_of_its_own_serves_its_base_port_on_its_groups_runtime() {
        let port = free_base();
        let base = format!("127.0.0.1:{port}");
        let (g1, g2, client) = (runtime("group-1"), runtime("group-2"), runtime("client"));
        let mut h1 = hold(&base, 1, None, false, None).unwrap();
        g1.block_on(async { h1.serve(routes(1)).unwrap() });
        assert!(
            !super::serve::on_a_runtime_of_its_own(&base),
            "the port is served on group 1's runtime, not one of its own"
        );
        client.block_on(async {
            let at = |path: &str| format!("http://{base}{path}");
            assert_eq!(
                post(&at("/g/1/raft/v1/state"), None).await.unwrap(),
                (200, "1 group-1".into())
            );
            // A path group 1 does not know, and no group 0: as before.
            assert_eq!(
                post(&at("/g/1/raft/v1/nothing"), None).await.unwrap().0,
                404
            );
            assert_eq!(post(&at("/raft/v1/state"), None).await.unwrap().0, 404);
            let said = post(&at(GROUPS_PATH), None).await.unwrap().1;
            assert_eq!(
                serde_json::from_str::<serde_json::Value>(&said).unwrap(),
                serde_json::json!({"groups": [1], "ownPorts": false, "subCluster": null})
            );
        });
        // Another group of the node is handed its requests, on its runtime.
        let mut h2 = hold(&base, 2, None, false, None).unwrap();
        g2.block_on(async { h2.serve(routes(2)).unwrap() });
        client.block_on(async {
            assert_eq!(
                post(&format!("http://{base}/g/2/raft/v1/state"), None)
                    .await
                    .unwrap(),
                (200, "2 group-2".into())
            );
        });
        drop(h2);
        // Group 1 takes the port down with it, and lets it go.
        drop(h1);
        let end = Instant::now() + Duration::from_secs(5);
        loop {
            match hold(&base, 1, None, false, None) {
                Ok(_) => break,
                Err(e) => {
                    assert!(Instant::now() < end, "the port stays taken: {e}");
                    std::thread::sleep(Duration::from_millis(20));
                }
            }
        }
    }
}
