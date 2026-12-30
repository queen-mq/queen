//! A node of a cluster made of sub-clusters (PLAN_GROUPS_AND_MOVES.md,
//! parts 1 and 2): its copy of the catalog, its report every 5 seconds to
//! each catalog member, and its router's table kept from the copy.
//!
//! The router holds one handle per sub-cluster number: this node's own data
//! group, and a remote handle for each other sub-cluster made from the node
//! rows of the copy. A sub-cluster that joins later is a new handle in a new
//! table; no node restarts.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use futures_util::stream::{FuturesUnordered, StreamExt};

use crate::membudget::ByteBudget;
use crate::rsm::catalog::{
    self as cat, CatalogCopy, ClusterOut, ClusterReq, NodeReport, NodeRow, PairLoad, ReportIn,
    SubState,
};
use crate::rsm::facade::{answer_permit, Deadline, ReqCtx, Rsm, RsmError};

use crate::rsm::replicator::raft::before_catalog::BeforeCatalog;

use super::asking::Asking;
use super::nsroute::{for_parts, list_read_timeout, read_with_room, Parts};
use super::remote::RemoteGroup;
use super::series::{join_texts, Joined};
use super::GroupRouter;

mod take_back;

/// What a node of a sub-cluster knows of the cluster.
pub struct ClusterView {
    /// This node, as it reports itself.
    pub me: NodeRow,
    /// One handle per catalog member: this node's own catalog group when it
    /// is one, a remote handle with that member's address otherwise.
    members: Vec<Arc<dyn Rsm>>,
    /// Which of them a call asks first.
    asking: Asking,
    copy: CopyCell,
    /// Each sub-cluster's latest leader node id as learned from catalog
    /// reports (`sub_cluster → node_id`).
    leaders: RwLock<std::collections::BTreeMap<usize, u64>>,
    /// Where the copy is kept for the next boot.
    path: Option<PathBuf>,
    /// The data directory: its disk is in the report.
    data_dir: PathBuf,
    token: Option<String>,
    /// Each sub-cluster through its nodes, this node's own as well: the handles
    /// that the router's table and the moves use.
    made: Mutex<HashMap<usize, Arc<RemoteGroup>>>,
    /// The catalog's last refusal of this node, if any.
    refused: Mutex<Option<String>>,
    /// This node's own catalog group, when it is a member: it writes the
    /// advice once a minute while it leads.
    local_catalog: Option<Arc<dyn Rsm>>,
    prev: Mutex<Option<Prev>>,
    /// Tests: a move started here dies after this step
    /// ([`super::mover::MoveOptions::die_after`]).
    #[doc(hidden)]
    pub test_die_after: Mutex<Option<&'static str>>,
    /// Tests: told once a move started here died at `test_die_after`.
    #[doc(hidden)]
    pub test_driver_died: tokio::sync::Notify,
    /// Tests: how the driver of a move started here reaches its groups, and a
    /// retirement asked here its sub-cluster (the source).
    #[doc(hidden)]
    pub test_move_groups: Mutex<Option<TestGroups>>,
    /// A move whose row has not changed for this long has lost its driver
    /// (µs; 60 s).
    #[doc(hidden)]
    pub stale_move_us: std::sync::atomic::AtomicI64,
    /// Report calls answered by a member, and not.
    reports_ok: std::sync::atomic::AtomicU64,
    reports_failed: std::sync::atomic::AtomicU64,
    /// See [`ClusterView::heard`].
    heard: std::sync::atomic::AtomicBool,
    /// See [`ClusterView::none_yet`].
    before_catalog: Option<Arc<BeforeCatalog>>,
    /// Whether the next report asks for the whole catalog, and not only for what
    /// is above this node's copy of it ([`GroupRouter::report_once`]).
    whole: std::sync::atomic::AtomicBool,
    /// What this node remembers of the take-backs that go on, by the id of
    /// their steps (`take_back.rs`).
    take_backs: Mutex<HashMap<String, take_back::Known>>,
    /// How long the nodes of a lost sub-cluster have to be silent, once the
    /// catalog shuts it out, before a namespace of it is served elsewhere (ms).
    /// A node that runs learns it from the catalog's answer to its report: that
    /// is every 5 s, and every 20 s at worst, while members of the catalog are
    /// down. As long as a node may be silent before it counts as not reporting.
    #[doc(hidden)]
    pub shut_out_wait_ms: std::sync::atomic::AtomicU64,
    /// Tests: the bytes of a page of rows whose indexes a take-back builds
    /// again (0: as a move's pages).
    #[doc(hidden)]
    pub take_back_page_bytes: std::sync::atomic::AtomicUsize,
    /// Tests: the driver of a take-back dies after so many pages (0: never).
    #[doc(hidden)]
    pub take_back_dies_after: std::sync::atomic::AtomicUsize,
}

/// See [`ClusterView::test_move_groups`].
#[doc(hidden)]
pub type TestGroups = Box<dyn Fn(super::mover::MoveGroups) -> super::mover::MoveGroups + Send>;

/// The readings of the last report, for rates.
struct Prev {
    at: Instant,
    cpu_us: u64,
    net: Option<(u64, u64)>,
    pushed: HashMap<(String, String), (u64, u64, u64)>,
    pairs: HashMap<(String, String, String), u64>,
}

impl ClusterView {
    /// `members`: one handle per catalog member. `path`: the copy's file.
    pub fn new(
        me: NodeRow,
        members: Vec<Arc<dyn Rsm>>,
        path: Option<PathBuf>,
        data_dir: PathBuf,
        token: Option<String>,
    ) -> ClusterView {
        // The member handle that is this node's own facade, if any.
        let local_catalog = members
            .iter()
            .find(|m| m.cluster_reports().is_some())
            .cloned();
        let copy = path
            .as_deref()
            .and_then(CatalogCopy::load)
            .unwrap_or_default();
        ClusterView {
            me,
            asking: Asking::new(members.len()),
            members,
            copy: CopyCell::new(copy),
            leaders: RwLock::new(Default::default()),
            path,
            data_dir,
            token,
            made: Mutex::new(HashMap::new()),
            refused: Mutex::new(None),
            local_catalog,
            prev: Mutex::new(None),
            reports_ok: Default::default(),
            reports_failed: Default::default(),
            heard: Default::default(),
            before_catalog: None,
            whole: std::sync::atomic::AtomicBool::new(true),
            test_die_after: Mutex::new(None),
            test_driver_died: tokio::sync::Notify::new(),
            test_move_groups: Mutex::new(None),
            stale_move_us: std::sync::atomic::AtomicI64::new(STALE_MOVE_US),
            take_backs: Mutex::new(HashMap::new()),
            shut_out_wait_ms: std::sync::atomic::AtomicU64::new(
                cat::overview::NOT_REPORTING_US as u64 / 1000,
            ),
            take_back_page_bytes: Default::default(),
            take_back_dies_after: Default::default(),
        }
    }

    /// What this node's catalog group learns before a catalog exists. A node
    /// that has a copy of the catalog knows that one did, and leaves it.
    pub fn with_before_catalog(mut self, before: Arc<BeforeCatalog>) -> ClusterView {
        if self.copy().subs.is_empty() {
            self.before_catalog = Some(before);
        }
        self
    }

    /// Whether this node knows that no catalog exists yet: the cluster is being
    /// made one of sub-clusters, and not every node has restarted for it. Its
    /// own sub-cluster is all there is then, and it serves as a node of a
    /// cluster without sub-clusters ([`BeforeCatalog`]).
    pub(crate) fn none_yet(&self) -> bool {
        self.before_catalog.as_ref().is_some_and(|b| b.none_yet())
    }

    /// The catalog as this node holds it.
    pub fn copy(&self) -> CatalogCopy {
        self.copy.read().unwrap_or_else(|e| e.into_inner()).clone()
    }

    /// Whether the catalog, as this node holds it, says that move `id` is over
    /// and was called off.
    pub(super) fn called_off(&self, id: &str) -> bool {
        let copy = self.copy.read().unwrap_or_else(|e| e.into_inner());
        copy.moves.get(id).is_some_and(|m| m.step == "calledOff")
    }

    /// `tenant`'s home as this node's catalog copy records it: its `homes` row,
    /// else sub-cluster 0 at version 0, as every sub-cluster's own log has it
    /// ([`cat::HOME_WITHOUT_A_ROW`]). `None` while the node has no copy of the
    /// catalog: on its first start, or when the copy on its disk is lost, until
    /// the catalog has answered it; but its own sub-cluster while there is no
    /// catalog ([`ClusterView::none_yet`]). The router asks it for nearly every
    /// request: it reads the copy's home index, a snapshot swapped whole by each
    /// write that changes it, with no lock and no clone.
    ///
    /// Until 2026-12-30 a tenant without a row went where the catalog's row
    /// `default-home` said. No log knows that row: once it named another
    /// sub-cluster, that one refused all these tenants.
    pub fn home_of(&self, tenant: &str) -> Option<(usize, u64)> {
        let ix = self.copy.homes.load();
        let home = ix.homes.get(tenant).copied();
        home.or(ix.listed.then_some((cat::HOME_WITHOUT_A_ROW, 0)))
            .or_else(|| self.none_yet().then_some((self.me.sub_cluster, 0)))
    }

    /// Whether sub-cluster `n` is retired, or `None` when this node's copy of
    /// the catalog does not list it, or lists no node of it. The router asks
    /// it for the ids of nearly every ack: with no lock and no clone, as
    /// [`ClusterView::home_of`].
    pub(super) fn retired(&self, n: usize) -> Option<bool> {
        self.copy.homes.load().retired.get(&n).copied()
    }

    /// Whether the catalog has answered this node since it started, and the
    /// router's table is made from that: whoever reads `true` here reads that
    /// table after it. Until then a sub-cluster that joined while the node was
    /// down is not known here.
    pub(crate) fn heard(&self) -> bool {
        self.heard.load(std::sync::atomic::Ordering::Acquire)
    }

    /// The catalog has answered, and what it said is in the copy.
    fn has_heard(&self) {
        self.heard.store(true, std::sync::atomic::Ordering::Release);
        if let Some(before) = &self.before_catalog {
            before.ended();
        }
    }

    /// See [`BeforeCatalog::reads_first`].
    fn reads_first(&self) -> bool {
        self.before_catalog
            .as_ref()
            .is_some_and(|b| b.reads_first())
    }

    /// Each sub-cluster's latest leader node id as learned from catalog
    /// reports (and local catalog reports directly when this node is a catalog
    /// member).
    pub fn leaders(&self) -> std::collections::BTreeMap<usize, u64> {
        let mut out = self
            .leaders
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        if let Some(rep) = self
            .local_catalog
            .as_ref()
            .and_then(|c| c.cluster_reports())
        {
            for (sc, leader) in rep.leaders() {
                out.insert(sc, leader);
            }
        }
        out
    }

    /// Sub-cluster `n`'s latest leader node id from catalog reports, if known.
    pub fn sub_cluster_leader(&self, n: usize) -> Option<u64> {
        self.leaders().get(&n).copied()
    }

    /// Record a freshly observed leader for sub-cluster `n` (e.g. from a
    /// live membership query).
    pub fn note_leader(&self, n: usize, leader: Option<u64>) {
        let mut map = self.leaders.write().unwrap_or_else(|e| e.into_inner());
        match leader {
            Some(id) => {
                map.insert(n, id);
            }
            None => {
                map.remove(&n);
            }
        }
    }

    /// The catalog's last refusal of this node.
    pub fn refused(&self) -> Option<String> {
        self.refused
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /// The handles of the catalog members.
    pub fn members(&self) -> &[Arc<dyn Rsm>] {
        &self.members
    }

    /// This node's own catalog group, when it is a member.
    pub fn local_catalog(&self) -> Option<&Arc<dyn Rsm>> {
        self.local_catalog.as_ref()
    }

    /// The catalog's rows of the grants and the switches (`rsm/limits.rs`), as
    /// this node holds them, and the version up to which it has the catalog.
    pub(super) fn limits(&self) -> (Arc<std::collections::BTreeMap<String, cat::LimitRow>>, u64) {
        let copy = self.copy.read().unwrap_or_else(|e| e.into_inner());
        (copy.limits.clone(), copy.version)
    }

    /// Take in rows of grants and switches that this node has just written:
    /// key, value, version. The copy's own version stays: a row that another
    /// node wrote in between comes with the next report.
    pub(super) fn note_limits(&self, written: Vec<(String, Value, u64)>) {
        let mut copy = self.copy.write().unwrap_or_else(|e| e.into_inner());
        for (key, value, version) in written {
            copy.put_limit(&key, value, version);
        }
    }

    /// Take in the rows of a member's answer to a report. Whether anything
    /// changed. `anew`: they are the whole catalog, and nothing of the copy
    /// before stays. A row that this node wrote meanwhile can be missing then,
    /// for one report: an answer has every row up to its version, so a row that
    /// is not in it was written after it, above the new copy's version, and the
    /// next report asks for it.
    fn take_in(&self, rows: &[cat::CatalogRow], anew: bool) -> bool {
        let mut copy = self.copy.write().unwrap_or_else(|e| e.into_inner());
        if !anew {
            return copy.apply(rows);
        }
        let mut now = CatalogCopy::default();
        now.apply(rows);
        let changed = *copy != now;
        *copy = now;
        changed
    }

    /// Take in a row that this node has just written ([`CatalogCopy::note`]).
    fn note(&self, row: cat::CatalogRow) {
        let mut copy = self.copy.write().unwrap_or_else(|e| e.into_inner());
        copy.note(row);
    }

    /// The catalog's members, by their index, in the order a call asks them.
    pub(super) fn order(&self) -> Vec<usize> {
        self.asking.order()
    }

    /// A call to catalog member `i`, and what came of it noted for the calls
    /// after it. A failure counts as no answer: a member's handle says `Retry`
    /// both for one that said nothing and for one that could not do it.
    pub(super) async fn ask(
        &self,
        i: usize,
        ctx: ReqCtx,
        req: ClusterReq,
    ) -> Result<ClusterOut, RsmError> {
        let asked = self.asking.begin(i);
        let answer = self.members[i].cluster(ctx, req).await;
        if answer.is_ok() {
            asked.answered();
        }
        answer
    }

    /// A call to the catalog, its members in turn until one answers.
    async fn call(&self, req: ClusterReq) -> Result<ClusterOut, RsmError> {
        let mut last = RsmError::NoLeader;
        for i in self.order() {
            match self.ask(i, ctx(), req.clone()).await {
                Ok(out) => return Ok(out),
                Err(e) => last = e,
            }
        }
        Err(last)
    }

    /// Write one catalog row: its new version, or `None` when its condition
    /// did not hold. No answer: it may be stored, now or later.
    async fn write(&self, w: CatalogWrite) -> Result<Option<u64>, RsmError> {
        match self.call(ClusterReq::Write(w)).await? {
            ClusterOut::Written(v) => Ok(v),
            other => Err(RsmError::Internal(format!("catalog write: {other:?}"))),
        }
    }

    /// Row `key` of the catalog as it is now.
    async fn row(&self, key: &str) -> Result<Option<cat::CatalogRow>, RsmError> {
        match self.call(ClusterReq::Rows { since: 0 }).await? {
            ClusterOut::Rows(out) => Ok(out.rows.into_iter().find(|r| r.key == key)),
            other => Err(RsmError::Internal(format!("rows: {other:?}"))),
        }
    }

    /// The whole catalog as it is now.
    async fn catalog_now(&self) -> Result<CatalogCopy, RsmError> {
        match self.call(ClusterReq::Rows { since: 0 }).await? {
            ClusterOut::Rows(out) => {
                let mut copy = CatalogCopy::default();
                copy.apply(&out.rows);
                Ok(copy)
            }
            other => Err(RsmError::Internal(format!("rows: {other:?}"))),
        }
    }

    /// Whether a namespace can go to sub-cluster `n`: it is active, by the
    /// catalog as it is now. Whoever brings one there asks after it has written
    /// so, in the catalog or in `n`. A retirement writes its state and then
    /// looks for both ([`GroupRouter::retire`]): one of the two sees the other.
    async fn takes(&self, n: usize) -> Result<bool, RsmError> {
        let copy = self.catalog_now().await?;
        let sub = copy.subs.get(&n);
        Ok(sub.is_some_and(|s| s.state == SubState::Active))
    }

    /// The calls to each sub-cluster begin with the node that the reports name
    /// as its leader ([`RemoteGroup::led_by`]).
    async fn start_with_leaders(&self) {
        let leaders = self.leaders();
        let mut led = Vec::new();
        {
            let copy = self.copy.read().unwrap_or_else(|e| e.into_inner());
            let made = self.made.lock().unwrap_or_else(|e| e.into_inner());
            for (n, handle) in made.iter() {
                let id = leaders.get(n).map(|id| cat::gid(*n, *id));
                let Some(node) = id.and_then(|id| copy.nodes.get(&id)) else {
                    continue;
                };
                let addr = crate::rsm::replicator::raft::cluster::group_raft_addr(&node.raft, *n);
                if let Ok(addr) = addr {
                    led.push((handle.clone(), addr));
                }
            }
        }
        let told = led
            .into_iter()
            .map(|(handle, addr)| async move { handle.led_by(&addr).await });
        futures_util::future::join_all(told).await;
    }
}

/// The answer of `GET /api/v1/analytics/system-metrics` in a cluster made of
/// sub-clusters ([`GroupRouter::cluster_system_metrics`]) from each
/// sub-cluster's own: its `replicas` put together, `nodesMissing` by name.
/// Where none has an answer, one that says why (the read is too large, or there
/// is no room for it now) is passed on: it says what to do.
fn merge_samples(
    answers: Parts,
    copy: &CatalogCopy,
    budget: &ByteBudget,
) -> Result<ApiOut, RsmError> {
    /// What an answer says beside its samples.
    #[derive(serde::Deserialize)]
    struct Said {
        error: Option<serde::de::IgnoredAny>,
        #[serde(default, rename = "nodesMissing")]
        nodes_missing: Vec<u64>,
    }
    let name = |n: usize, id: u64| {
        copy.nodes
            .get(&cat::gid(n, id))
            .map_or_else(|| json!(format!("sc{n}-node-{id}")), |r| json!(r.name))
    };
    let mut parts: Vec<ApiOut> = Vec::new();
    let mut missing: Vec<Value> = Vec::new();
    let (mut too_large, mut no_room) = (None, None);
    for (n, answer) in answers {
        match answer {
            Ok(out) => match serde_json::from_str::<Said>(&out.body) {
                // A query every group refuses alike (a window it cannot read).
                Ok(said) if said.error.is_some() => return Ok(out),
                Ok(said) if out.status == 200 => {
                    missing.extend(said.nodes_missing.into_iter().map(|id| name(n, id)));
                    parts.push(out);
                    continue;
                }
                _ => {}
            },
            Err(e @ RsmError::Rejected { .. }) => too_large = too_large.or(Some(e)),
            Err(e @ RsmError::Overloaded { .. }) => no_room = no_room.or(Some(e)),
            Err(_) => {}
        }
        let nodes = copy.nodes.values().filter(|r| r.sub_cluster == n);
        missing.extend(nodes.map(|r| json!(r.name)));
    }
    let mut whole = if parts.is_empty() {
        if let Some(e) = too_large.or(no_room) {
            return Err(e);
        }
        Joined::from(json!({"replicas": [], "replicaCount": 0, "pointCount": 0}))
    } else {
        join_texts(&parts, budget)?
    };
    // Its numbers, which repeat across sub-clusters.
    whole.lists.remove("nodesMissing");
    whole.rest["nodesMissing"] = Value::Array(missing);
    let mut out = ApiOut::json(200, whole.text());
    drop(whole);
    answer_permit::attach(&mut out, answer_permit::of_all(parts));
    Ok(out)
}

fn ctx() -> ReqCtx {
    ReqCtx::new(cat::TENANT, Deadline::after(Duration::from_secs(4)))
}

/// How long a read of the catalog waits for one member before it asks the
/// next as well ([`GroupRouter::ask_catalog`]): a member that answers at all
/// answers a read in milliseconds (a read index through the catalog's leader
/// and a scan of its rows), and a slow one is still heard.
const CATALOG_READ_TRY: Duration = Duration::from_secs(1);

/// The part of a health score of a sub-cluster none of whose nodes answered:
/// its nodes as the catalog names them, every one unreachable, no leader,
/// and nothing known of its queues.
fn unanswered_part(copy: &CatalogCopy, n: usize) -> crate::health_score::GroupPart {
    let nodes: Vec<&NodeRow> = copy.nodes.values().filter(|r| r.sub_cluster == n).collect();
    crate::health_score::GroupPart {
        members: json!({
            "voters": nodes.len(),
            "leaderId": null,
            "members": nodes.iter().map(|r| json!({
                "nodeId": r.id, "hostname": r.name, "role": "voter",
                "state": "unreachable", "reachable": false,
            })).collect::<Vec<_>>(),
        }),
        ack_rows_missing: nodes.iter().map(|r| r.id).collect(),
        queues_exact: false,
        ..Default::default()
    }
}

impl GroupRouter {
    /// This node's view of the cluster, when it is a node of sub-clusters.
    pub fn cluster_view(&self) -> Option<&Arc<ClusterView>> {
        self.cluster.as_ref()
    }

    /// This router on a node of sub-clusters ([`ClusterView`]): its table
    /// is made from the view's copy now and on every change.
    pub fn with_cluster(mut self, view: ClusterView) -> GroupRouter {
        // Before this node answers anybody: what another sub-cluster may have
        // taken back while it was down waits for its first answered report.
        self.group(self.local_sub_cluster())
            .wait_for_take_backs(&view.copy());
        self.cluster = Some(Arc::new(view));
        self.refresh_table();
        self
    }

    /// The sub-cluster this node is a member of: its one local data group.
    pub fn local_sub_cluster(&self) -> usize {
        let t = self.table();
        t.local.iter().position(|l| *l).unwrap_or(0)
    }

    /// One remote handle per sub-cluster of the copy; a handle is made again
    /// only when its addresses changed. The table takes those of the other
    /// sub-clusters. A retired sub-cluster keeps the handle it had (its number
    /// answers no new placement; a stale call still reaches it while it runs).
    fn refresh_table(&self) {
        let Some(view) = &self.cluster else { return };
        let copy = view.copy();
        let me = self.local_sub_cluster();
        let mut made = view.made.lock().unwrap_or_else(|e| e.into_inner());
        for (n, sub) in &copy.subs {
            if *n >= cat::GROUP || sub.state == SubState::Retired {
                continue;
            }
            let addrs: Vec<String> = copy
                .raft_addrs_of(*n)
                .iter()
                .filter_map(|a| crate::rsm::replicator::raft::cluster::group_raft_addr(a, *n).ok())
                .collect();
            if addrs.is_empty() || made.get(n).is_some_and(|h| h.members() == addrs) {
                continue;
            }
            let handle = Arc::new(RemoteGroup::new(*n, addrs, view.token.clone()));
            if *n != me {
                tracing::info!(target: "rsm", sub_cluster = n, members = ?handle.members(), "cluster: a sub-cluster is reachable");
                self.set_group(*n, handle.clone(), false);
            }
            made.insert(*n, handle);
        }
    }

    /// This node's report: its role in its sub-cluster, its machine, what
    /// it says of its log, store and traffic (`live`), and when it leads, its
    /// sub-cluster's namespaces and pairs.
    fn build_report(&self, view: &ClusterView, live: Option<cat::NodeLive>) -> NodeReport {
        let me = self.local_sub_cluster();
        let group = self.group(me);
        let h = group.health();
        let now = Instant::now();
        let (user, sys, rss) = crate::syscollect::rusage();
        let cpu_us = user + sys;
        let net = crate::syscollect::net_bytes();
        let leads = h.role == "leader";
        let role = if leads {
            "leader"
        } else if !h.leader_known {
            "unknown"
        } else if h.lag_ms > 5_000 {
            "catchingUp"
        } else {
            "follower"
        };
        let disk = crate::syscollect::filesystem_usage(&view.data_dir);
        let mut report = NodeReport {
            node: view.me.id,
            sub_cluster: me,
            at_us: wall_us(),
            role: role.to_string(),
            version: env!("CARGO_PKG_VERSION").to_string(),
            uptime_seconds: started().elapsed().as_secs(),
            term: h.term,
            applied: h.applied,
            lag_ms: h.lag_ms,
            cluster_version: h.cluster_version,
            cpus: crate::syscollect::cpus(),
            mem_bytes: crate::syscollect::anon_bytes().or(Some(rss)),
            mem_limit_bytes: crate::syscollect::memory_limit_bytes(),
            disk_used_bytes: disk.map(|(total, avail)| total.saturating_sub(avail)),
            disk_total_bytes: disk.map(|(total, _)| total),
            live,
            ..NodeReport::default()
        };
        let loads = if leads {
            group.namespace_loads()
        } else {
            Vec::new()
        };
        let touched = self.steps.touched();
        let mut prev = view.prev.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(p) = prev.as_ref() {
            let dt = now.duration_since(p.at).as_secs_f64().max(0.001);
            report.cpu_cores = Some(cpu_us.saturating_sub(p.cpu_us) as f64 / 1e6 / dt);
            if let (Some((i, o)), Some((pi, po))) = (net, p.net) {
                report.net_in_per_s = Some(i.saturating_sub(pi) as f64 / dt);
                report.net_out_per_s = Some(o.saturating_sub(po) as f64 / dt);
            }
            report.namespaces = loads
                .iter()
                .map(|l| {
                    let (was, was_acked, was_consumed) = p
                        .pushed
                        .get(&(l.tenant.clone(), l.namespace.clone()))
                        .copied()
                        .unwrap_or((l.messages, l.acked, l.consumed));
                    let mut l = l.clone();
                    l.push_per_s = l.messages.saturating_sub(was) as f64 / dt;
                    l.ack_per_s = l.acked.saturating_sub(was_acked) as f64 / dt;
                    l.pop_per_s = l.consumed.saturating_sub(was_consumed) as f64 / dt;
                    l
                })
                .collect();
            report.pairs = touched
                .iter()
                .filter_map(|((t, a, b), n)| {
                    let was = p
                        .pairs
                        .get(&(t.clone(), a.clone(), b.clone()))
                        .copied()
                        .unwrap_or(0);
                    (*n > was).then(|| PairLoad {
                        tenant: t.clone(),
                        a: a.clone(),
                        b: b.clone(),
                        steps_per_s: (n - was) as f64 / dt,
                    })
                })
                .collect();
        } else {
            report.namespaces = loads.clone();
        }
        *prev = Some(Prev {
            at: now,
            cpu_us,
            net,
            pushed: loads
                .iter()
                .map(|l| {
                    (
                        (l.tenant.clone(), l.namespace.clone()),
                        (l.messages, l.acked, l.consumed),
                    )
                })
                .collect(),
            pairs: touched.into_iter().collect(),
        });
        drop(prev);
        report.cap();
        report
    }

    /// What this node says of its log, store, traffic and work: its data
    /// group's block of `GET /api/v1/raft/status`, asked in process. `None`
    /// when the group does not answer it.
    async fn local_live(&self) -> Option<cat::NodeLive> {
        let req = crate::rsm::facade::ApiReq {
            method: "GET".into(),
            path: "/api/v1/raft/status".into(),
            query: None,
            body: Vec::new(),
        };
        let out = self
            .group(self.local_sub_cluster())
            .api(ctx(), req)
            .await
            .ok()?;
        if out.status != 200 {
            return None;
        }
        let block: serde_json::Value = serde_json::from_str(&out.body).ok()?;
        Some(cat::NodeLive::from_block(&block))
    }

    /// See [`ClusterView::none_yet`].
    fn none_yet(&self) -> bool {
        self.cluster.as_ref().is_some_and(|view| view.none_yet())
    }

    /// Read the catalog that a node which started without one waits for, and go
    /// on with it. Whether there is one: it is no catalog before it lists this
    /// node's sub-cluster, which the founder's first report does.
    async fn first_read(&self) -> bool {
        let Some(view) = self.cluster.clone() else {
            return false;
        };
        let read = ClusterReq::Rows { since: 0 };
        let asked = (0..view.members.len()).map(|i| view.ask(i, ctx(), read.clone()));
        let mut answers: FuturesUnordered<_> = asked.collect();
        while let Some(a) = answers.next().await {
            let Ok(ClusterOut::Rows(out)) = a else {
                continue;
            };
            let own = cat::sub_key(view.me.sub_cluster);
            if out.rows.iter().any(|row| row.key == own) {
                view.take_in(&out.rows, true);
                self.refresh_table();
                view.has_heard();
                return true;
            }
        }
        false
    }

    /// Report to every catalog member at once and take the catalog's changes
    /// in. How many members answered.
    ///
    /// A report asks for the rows above the version of this node's copy. Three
    /// ask for the whole catalog, and the copy is made anew from the first answer:
    /// the node's first one, the one after an answer whose version is below what
    /// this node had, and the one after a round that no member answered.
    ///
    /// The reason is a catalog that comes back from a backup. What was written
    /// after the backup is gone then, and new rows take the same versions. Until
    /// 2026-12-23 a node kept its copy, also when it started again: the copy
    /// went on naming what the catalog had lost, and never had the new rows up
    /// to its version. When few rows were lost, the catalog can be past that
    /// version before this node asks again, and then no answer shows it. But
    /// every member is down for a restore: a round had no answer before.
    ///
    /// None is made before this node has read the catalog, when it started
    /// without one: the catalog lists a node at its first report, and another
    /// sub-cluster once its members are listed ([`BeforeCatalog`]).
    pub async fn report_once(&self) -> usize {
        let Some(view) = self.cluster.clone() else {
            return 0;
        };
        if view.reads_first() && !self.first_read().await {
            return 0;
        }
        let live = self.local_live().await;
        let report = self.build_report(&view, live);
        let whole = view.whole.load(std::sync::atomic::Ordering::Relaxed);
        let have = if whole {
            0
        } else {
            view.copy.read().unwrap_or_else(|e| e.into_inner()).version
        };
        let calls = (0..view.members.len()).map(|i| {
            let req = ClusterReq::Report(ReportIn {
                node: view.me.clone(),
                report: report.clone(),
                have,
            });
            view.ask(i, ctx(), req)
        });
        // Taken in as they come: until the first one this node does not know
        // what there is beside its own sub-cluster, and a member that is down is
        // waited for as long as the call has.
        let mut answers: FuturesUnordered<_> = calls.collect();
        let mut answered = 0;
        let mut changed = false;
        let mut went_back = false;
        while let Some(a) = answers.next().await {
            let counter = if a.is_ok() {
                &view.reports_ok
            } else {
                &view.reports_failed
            };
            counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            match a {
                Ok(ClusterOut::Report(out)) => {
                    answered += 1;
                    if let Some(why) = &out.refused {
                        tracing::error!(target: "rsm", reason = %why, "cluster: the catalog refuses this node");
                    }
                    *view.refused.lock().unwrap_or_else(|e| e.into_inner()) = out.refused.clone();
                    if !out.leaders.is_empty() {
                        let mut leaders = view.leaders.write().unwrap_or_else(|e| e.into_inner());
                        for (sc, id) in &out.leaders {
                            leaders.insert(*sc, *id);
                        }
                    }
                    went_back |= out.version < have;
                    if view.take_in(&out.rows, whole && answered == 1) {
                        changed = true;
                        self.refresh_table();
                    }
                    view.has_heard();
                }
                Ok(other) => {
                    tracing::warn!(target: "rsm", answer = ?other, "cluster: a catalog member answered a report with something else")
                }
                Err(e) => log_unanswered(&e),
            }
        }
        let again = went_back || answered == 0;
        view.whole
            .store(again, std::sync::atomic::Ordering::Relaxed);
        if went_back {
            tracing::warn!(target: "rsm", have, "cluster: the catalog is older than this node's copy of it, so its group came back from a backup; the next report reads the whole catalog");
        }
        // Rule 4: this node's group restored or recovered, and the catalog
        // heard: check the moves that name it, then serve.
        if answered > 0 {
            let me = self.local_sub_cluster();
            let local = self.group(me);
            // What another sub-cluster took back from this one goes first: the
            // restore check judges by the rows that say so.
            let obeyed = self.obey_take_backs(&view).await;
            if local.restore_held() && obeyed {
                let copy = view.copy();
                let taken = copy.take_backs.values().map(cat::TakeBackRow::as_move);
                let moves: Vec<cat::MoveRow> = copy.moves.values().cloned().chain(taken).collect();
                // The group's rows through its members: its leader may be
                // another node; each node releases its own hold.
                let ops = self.move_groups(&view, &copy, "", me, me).source;
                let of = |m: &MoveRow| self.move_groups(&view, &copy, &m.tenant, m.from, m.to);
                let up = |s: &&cat::SubClusterRow| s.id != me && s.state == SubState::Active;
                let others = copy.subs.values().filter(up).map(|s| s.id);
                let others: Vec<(usize, Arc<dyn Rsm>)> = others
                    .map(|g| (g, self.move_groups(&view, &copy, "", g, g).source))
                    .collect();
                let home = |tenant: &str| self.default_group(tenant) == me;
                let checked = super::mover::check_after_restore(
                    &*ops, &*local, me, &moves, &of, &others, &home,
                );
                match checked.await {
                    Ok(c) => {
                        tracing::warn!(target: "rsm", away = ?c.away, held = ?c.held, elsewhere = ?c.elsewhere, names_written = c.written, names_removed = c.removed, "cluster: the restore check is done; namespaces that left are marked, namespaces that came after the restore stay frozen, and the list of queues says what the other sub-clusters have")
                    }
                    Err(e) => {
                        tracing::warn!(target: "rsm", code = %e.code, error = %e.message, "cluster: the restore check failed; the group stays held, again at the next report")
                    }
                }
            }
        }
        if let Some(path) = view.path.clone().filter(|_| changed) {
            // It waits for the disk.
            let copy = view.copy();
            let saved = tokio::task::spawn_blocking(move || copy.save(&path)).await;
            let saved = saved.unwrap_or_else(|e| Err(std::io::Error::other(e)));
            if let Err(e) = saved {
                tracing::warn!(target: "rsm", error = %e, "cluster: the catalog copy could not be written");
            }
        }
        if answered > 0 {
            view.start_with_leaders().await;
            self.level_limits(&view).await;
        }
        answered
    }

    /// Report every [`cat::REPORT_EVERY`] for as long as the router lives;
    /// once a minute, write the advice where this node's catalog leads.
    ///
    /// The moves and the take-backs have tasks of their own: ending a move can
    /// wait 30 s for a group that does not answer, and a node whose reports stop
    /// looks lost. Until 2026-12-23 the leader of the catalog sent none
    /// meanwhile.
    pub fn spawn_reporter(self: &Arc<Self>) {
        if self.cluster.is_none() {
            return;
        }
        let me = Arc::downgrade(self);
        tokio::spawn(async move {
            loop {
                let Some(r) = me.upgrade() else { return };
                r.report_once().await;
                // Some calls are not answered here before the catalog has
                // answered: it is asked again at once.
                let waits = !r.knows_all()
                    || r.none_yet()
                    || r.group(r.local_sub_cluster()).waits_for_take_backs();
                drop(r);
                let pause = if waits {
                    Duration::from_secs(1)
                } else {
                    cat::REPORT_EVERY
                };
                tokio::time::sleep(pause).await;
            }
        });
        let me = Arc::downgrade(self);
        tokio::spawn(async move {
            let mut n = 0u64;
            loop {
                let Some(r) = me.upgrade() else { return };
                r.supervise_moves().await;
                r.note_kept_copies().await;
                n += 1;
                if n % 12 == 0 {
                    r.advise_once().await;
                }
                drop(r);
                tokio::time::sleep(cat::REPORT_EVERY).await;
            }
        });
        let me = Arc::downgrade(self);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(1)).await;
                let Some(r) = me.upgrade() else { return };
                r.take_backs_go_on().await;
            }
        });
    }

    /// Ask this node's catalog group to write its advice: pieces written,
    /// `None` when it does not lead (or is not here), or while this node's
    /// sub-cluster is an unpromoted standby.
    pub async fn advise_once(&self) -> Option<u64> {
        if self.group(self.local_sub_cluster()).is_standby() {
            return None;
        }
        let local = self.cluster.as_ref()?.local_catalog.clone()?;
        match local.cluster(ctx(), ClusterReq::Advise).await {
            Ok(ClusterOut::Written(n)) => n,
            _ => None,
        }
    }

    /// Record `link/promoted` in the cluster catalog and update our local copy
    /// immediately so logical source-catalog mirroring stops permanently.
    pub(in crate::rsm) async fn mark_catalog_link_promoted(&self) -> bool {
        let Some(view) = &self.cluster else {
            return false;
        };
        {
            let mut copy = view.copy.write().unwrap_or_else(|e| e.into_inner());
            copy.link_promoted = true;
        }
        let w = CatalogWrite {
            key: cat::LINK_PROMOTED_KEY.to_string(),
            value: json!({"atUs": wall_us()}),
            if_version: None,
        };
        match self.write_catalog(w).await {
            // The copy keeps its version ([`CatalogCopy::note`]). It has the row
            // already, unless a report made it anew meanwhile.
            Ok(_) => {
                let mut copy = view.copy.write().unwrap_or_else(|e| e.into_inner());
                copy.link_promoted = true;
                true
            }
            Err(e) => {
                tracing::warn!(
                    target: "rsm",
                    error = %e,
                    "rsm link: could not write link/promoted to the standby catalog",
                );
                false
            }
        }
    }

    /// Pull logical catalog rows (`home/*`, `default-home`, `flag/*`, `quota/*`)
    /// from the source cluster's catalog members and mirror any changes into
    /// this standby cluster's catalog group. Only runs when this node leads
    /// the local catalog group and `link/promoted` has not been recorded.
    pub async fn sync_catalog_once(
        &self,
        sources: &[String],
        token: Option<&str>,
    ) -> Result<usize, String> {
        let Some(view) = &self.cluster else {
            return Ok(0);
        };
        let Some(local) = view.local_catalog.clone() else {
            return Ok(0);
        };
        if !local.leads(cat::TENANT) {
            return Ok(0);
        }
        if view.copy().link_promoted {
            return Ok(0);
        }
        // Check authoritative catalog rows so a newly elected catalog leader
        // never overwrites state after promotion even before its first report.
        let local_rows = match local.cluster(ctx(), ClusterReq::Rows { since: 0 }).await {
            Ok(ClusterOut::Rows(out)) => out.rows,
            Ok(_) => return Err("unexpected catalog rows reply".into()),
            Err(e) => return Err(format!("read local catalog: {e}")),
        };
        if local_rows.iter().any(|r| r.key == cat::LINK_PROMOTED_KEY) {
            view.copy
                .write()
                .unwrap_or_else(|e| e.into_inner())
                .link_promoted = true;
            return Ok(0);
        }
        let mut answer = None;
        let mut last_err = String::from("no catalog link sources configured");
        for src in sources {
            match crate::rsm::link::driver::http_catalog(src, token, 0).await {
                Ok(a) => {
                    answer = Some(a);
                    break;
                }
                Err(e) => last_err = e,
            }
        }
        let Some(answer) = answer else {
            return Err(last_err);
        };
        let local_by_key: HashMap<String, Value> =
            local_rows.into_iter().map(|r| (r.key, r.value)).collect();
        let mut mirrored = 0usize;
        for row in answer.rows {
            if !cat::is_mirrored_key(&row.key) {
                continue;
            }
            // Re-check promotion right before each write so a concurrent
            // `link_promote` cannot be raced by an in-flight poll.
            if view.copy().link_promoted {
                return Ok(mirrored);
            }
            let should_write = if row.key.starts_with("home/") {
                match (
                    serde_json::from_value::<cat::HomeRow>(row.value.clone()).ok(),
                    local_by_key
                        .get(&row.key)
                        .and_then(|v| serde_json::from_value::<cat::HomeRow>(v.clone()).ok()),
                ) {
                    (Some(src_h), Some(loc_h)) => {
                        src_h.version > loc_h.version
                            || (src_h.version == loc_h.version
                                && src_h.sub_cluster != loc_h.sub_cluster)
                    }
                    (Some(_), None) => true,
                    _ => false,
                }
            } else {
                local_by_key.get(&row.key) != Some(&row.value)
            };
            if !should_write {
                continue;
            }
            let w = CatalogWrite {
                key: row.key.clone(),
                value: row.value.clone(),
                if_version: None,
            };
            match local.cluster(ctx(), ClusterReq::Write(w)).await {
                Ok(ClusterOut::Written(Some(version))) => {
                    view.note(cat::CatalogRow {
                        key: row.key,
                        value: row.value,
                        version,
                    });
                    mirrored += 1;
                }
                Ok(_) => {}
                Err(e) => return Err(format!("mirror catalog row {}: {e}", row.key)),
            }
        }
        Ok(mirrored)
    }

    /// Background loop on standby catalog members that mirrors logical source
    /// catalog rows until `link/promoted` is recorded.
    pub fn spawn_catalog_link_sync(self: &Arc<Self>, sources: Vec<String>, token: Option<String>) {
        if sources.is_empty() || self.cluster.is_none() {
            return;
        }
        let me = Arc::downgrade(self);
        let every = if cfg!(test) {
            Duration::from_millis(200)
        } else {
            Duration::from_secs(2)
        };
        tokio::spawn(async move {
            loop {
                let Some(r) = me.upgrade() else { return };
                if r.cluster.as_ref().is_some_and(|v| v.copy().link_promoted) {
                    return;
                }
                if let Err(e) = r.sync_catalog_once(&sources, token.as_deref()).await {
                    tracing::debug!(
                        target: "rsm",
                        error = %e,
                        "rsm link: standby catalog mirror poll failed; will retry",
                    );
                }
                drop(r);
                tokio::time::sleep(every).await;
            }
        });
    }
}

fn log_unanswered(e: &RsmError) {
    tracing::debug!(target: "rsm", error = %e, "cluster: a catalog member did not take this node's report");
}

pub(super) fn wall_us() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_micros() as i64)
        .unwrap_or(0)
}

/// When this process started (first asked): the report's uptime.
fn started() -> Instant {
    static AT: std::sync::OnceLock<Instant> = std::sync::OnceLock::new();
    *AT.get_or_init(Instant::now)
}

// ---------------------------------------------------------------------------
// The routes of `/api/v1/cluster` (PLAN_GROUPS_AND_MOVES_API.md)
// ---------------------------------------------------------------------------

use crate::rsm::catalog::{CatalogWrite, MoveRow, StepAt};
use crate::rsm::facade::{ApiOut, ApiReq};
use serde_json::{json, Value};

pub(super) fn refusal(status: u16, code: &str, message: impl Into<String>, extra: Value) -> ApiOut {
    let mut body = json!({"code": code, "error": message.into()});
    if let (Some(b), Some(e)) = (body.as_object_mut(), extra.as_object()) {
        for (k, v) in e {
            b.insert(k.clone(), v.clone());
        }
    }
    ApiOut::json(status, &body.to_string())
}

/// An instant of a query: epoch milliseconds, or ISO-8601 UTC
/// (`2026-12-18T09:00:05.123Z`).
pub(crate) fn parse_instant_us(v: &str) -> Option<i64> {
    if let Ok(ms) = v.parse::<i64>() {
        return Some(ms * 1000);
    }
    let v = v.trim_end_matches('Z');
    let (date, time) = v.split_once('T')?;
    let mut d = date.split('-').map(|x| x.parse::<i64>());
    let (y, m, day) = (d.next()?.ok()?, d.next()?.ok()?, d.next()?.ok()?);
    let (hms, frac) = time.split_once('.').unwrap_or((time, "0"));
    let mut t = hms.split(':').map(|x| x.parse::<i64>());
    let (h, mi, s) = (t.next()?.ok()?, t.next()?.ok()?, t.next()?.ok()?);
    let ms: i64 = format!("{frac:0<3}")[..3].parse().ok()?;
    // Days from civil (Howard Hinnant's algorithm).
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let mp = (m + 9) % 12;
    let doy = (153 * mp + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;
    Some(((days * 86_400 + h * 3600 + mi * 60 + s) * 1000 + ms) * 1000)
}

fn query<'a>(q: Option<&'a str>, key: &str) -> Option<&'a str> {
    q?.split('&').find_map(|kv| {
        let (k, v) = kv.split_once('=')?;
        (k == key).then_some(v)
    })
}

impl GroupRouter {
    /// The catalog's handles, for its membership: this node's own member
    /// when it is one, and every member (this node's own among them).
    pub(super) fn catalog_handles(
        &self,
    ) -> Result<(Option<Arc<dyn Rsm>>, Vec<Arc<dyn Rsm>>), RsmError> {
        let Some(view) = &self.cluster else {
            return Err(RsmError::Rejected {
                code: "no_catalog".into(),
                message: "this node is not one of sub-clusters: it has no catalog".into(),
            });
        };
        Ok((view.local_catalog().cloned(), view.members().to_vec()))
    }

    /// A call to the catalog: its members in turn until one answers. A read
    /// asks the next member as well once one has not answered for
    /// [`CATALOG_READ_TRY`], and takes the first answer: a member that takes
    /// the call and never answers (its node stopped) held a read for its
    /// whole deadline and the wait for the answer beyond it, 6 s, before the
    /// next was asked. Every node asked in the same order, so with the
    /// catalog's first member paused no node answered a move's status
    /// within a client's 3 s (Jepsen mv-eph-step, 2026-12-21: 180 s). A
    /// write is sent to one member at a time: sent twice, it may land twice.
    pub(super) async fn ask_catalog(&self, req: ClusterReq) -> Result<ClusterOut, RsmError> {
        let Some(view) = &self.cluster else {
            return Err(RsmError::Rejected {
                code: "no_catalog".into(),
                message: "this node is not one of sub-clusters".into(),
            });
        };
        let read = matches!(
            req,
            ClusterReq::Overview | ClusterReq::History { .. } | ClusterReq::Rows { .. }
        );
        if !read {
            return view.call(req).await;
        }
        let mut last = RsmError::NoLeader;
        let mut rest = view.order().into_iter();
        let mut asked = futures_util::stream::FuturesUnordered::new();
        loop {
            // One member more: the first, the next after a refusal, or the
            // next beside one that has not answered yet.
            if let Some(i) = rest.next() {
                asked.push(view.ask(i, ctx(), req.clone()));
            }
            let answer = if rest.len() > 0 {
                match tokio::time::timeout(CATALOG_READ_TRY, asked.next()).await {
                    Ok(answer) => answer,
                    Err(_) => continue,
                }
            } else {
                asked.next().await
            };
            match answer {
                Some(Ok(out)) => return Ok(out),
                Some(Err(e)) => last = e,
                None => return Err(last),
            }
        }
    }

    async fn overview_json(&self) -> Result<Value, RsmError> {
        match self.ask_catalog(ClusterReq::Overview).await? {
            ClusterOut::Json(v) => Ok(v),
            other => Err(RsmError::Internal(format!("overview: {other:?}"))),
        }
    }

    /// Write one catalog row through a member.
    async fn write_catalog(&self, w: CatalogWrite) -> Result<Option<u64>, RsmError> {
        match self.ask_catalog(ClusterReq::Write(w)).await? {
            ClusterOut::Written(v) => Ok(v),
            other => Err(RsmError::Internal(format!("catalog write: {other:?}"))),
        }
    }

    /// `GET /api/v1/status/health` in a cluster made of sub-clusters: one
    /// score over all of them. Each sub-cluster's group gives its part
    /// (`?inputs=1`, asked of a node of it): its members, the tenant's
    /// queues it holds, its members' ack counts. Each group's leader and
    /// majority are judged apart, every node's room and every queue once, in
    /// the sub-cluster that owns its namespace now. A sub-cluster none of
    /// whose nodes answers is scored as down: its nodes, from the catalog,
    /// unreachable.
    pub(super) async fn cluster_health(
        &self,
        ctx: ReqCtx,
        query: Option<&str>,
    ) -> Result<ApiOut, RsmError> {
        use crate::health_score::{self as hs, GroupPart};
        let view = self.cluster.clone().expect("checked");
        let tenant_view = query.unwrap_or("").split('&').any(|kv| kv == "view=tenant");
        let copy = view.copy();
        let me = self.local_sub_cluster();
        let subs = self.sub_clusters_to_ask(&copy);
        let asks = subs.iter().map(|&n| {
            let group = self.group_opt(n);
            let ctx = ctx.clone();
            async move {
                let req = crate::rsm::facade::ApiReq {
                    method: "GET".into(),
                    path: "/api/v1/status/health".into(),
                    query: Some("inputs=1".into()),
                    body: Vec::new(),
                };
                let part = match group {
                    Some(g) => match g.api(ctx, req).await {
                        Ok(o) if o.status == 200 => serde_json::from_str::<GroupPart>(&o.body).ok(),
                        _ => None,
                    },
                    None => None,
                };
                (n, part)
            }
        });
        let parts: Vec<(Option<usize>, GroupPart)> = futures_util::future::join_all(asks)
            .await
            .into_iter()
            .map(|(n, part)| (Some(n), part.unwrap_or_else(|| unanswered_part(&copy, n))))
            .collect();
        let cat = self.catalog(&ctx).await;
        let tenant = ctx.tenant.clone();
        let owns = |sc: Option<usize>, q: &str| {
            sc.is_none_or(|sc| self.group_of_queue(&cat, &tenant, q) == sc)
        };
        let (inputs, missing) = hs::inputs_of(&parts, &owns);
        let mut extra = serde_json::Map::new();
        extra.insert("tenant".into(), json!(ctx.tenant));
        extra.insert(
            "computedAt".into(),
            json!(crate::rsm::planner::timers::iso_us(wall_us())),
        );
        extra.insert("acksComplete".into(), json!(missing.is_empty()));
        let hview = if tenant_view {
            hs::View::Tenant
        } else {
            extra.insert("answeredBy".into(), json!(view.me.name));
            // Node ids repeat across sub-clusters: the missing are named.
            let named: Vec<Value> = missing
                .iter()
                .map(|(sc, id)| {
                    let sc = sc.unwrap_or(me);
                    copy.nodes
                        .get(&cat::gid(sc, *id))
                        .map_or_else(|| json!(format!("sc{sc}-node-{id}")), |r| json!(r.name))
                })
                .collect();
            extra.insert("ackRowsMissing".into(), Value::Array(named));
            hs::View::Operator
        };
        Ok(ApiOut::json(
            200,
            hs::report(&inputs, hview, extra).to_string(),
        ))
    }

    /// The sub-clusters a read of every node asks: each one the catalog
    /// lists that is there ([`CatalogCopy::subs_to_ask`]), and this node's own.
    pub(super) fn sub_clusters_to_ask(&self, copy: &CatalogCopy) -> Vec<usize> {
        let mut subs = copy.subs_to_ask();
        subs.insert(self.local_sub_cluster());
        subs.into_iter().collect()
    }

    /// `GET /api/v1/analytics/system-metrics` in a cluster made of
    /// sub-clusters: every node's samples. Each sub-cluster's group gathers
    /// its own members' (`phase2/dash.rs`), every group at once; their
    /// `replicas` are put together (node names are unique in the cluster).
    /// `nodesMissing` names the nodes that did not answer, every node of a
    /// sub-cluster none of whose nodes did: node ids repeat across
    /// sub-clusters. All of it ends within [`list_read_timeout`].
    pub(super) async fn cluster_system_metrics(
        &self,
        mut ctx: ReqCtx,
        req: ApiReq,
    ) -> Result<ApiOut, RsmError> {
        let view = self.cluster.clone().expect("checked");
        let copy = view.copy();
        let subs = self.sub_clusters_to_ask(&copy);
        ctx.deadline = Deadline::after(ctx.deadline.remaining().min(list_read_timeout()));
        let (parts, budget) = (for_parts(&ctx), answer_permit::budget_of(&ctx));
        let part = |n: usize| {
            let (group, ctx, req) = (self.group_opt(n), parts.clone(), req.clone());
            async move {
                let Some(group) = group else {
                    return (n, Err(RsmError::Retry { leader_hint: None }));
                };
                let end = ctx.deadline.instant().into();
                let answer = tokio::time::timeout_at(end, group.api(ctx, req)).await;
                (n, answer.unwrap_or(Err(RsmError::Timeout)))
            }
        };
        let ask = || futures_util::future::join_all(subs.iter().copied().map(part));
        let join = |parts| std::future::ready(merge_samples(parts, &copy, &budget));
        read_with_room(&req, parts.deadline, ask, join).await
    }

    /// `/api/v1/cluster` and below; `None` for any other path.
    pub(super) async fn cluster_api(
        self: &Self,
        ctx: &ReqCtx,
        req: &ApiReq,
    ) -> Option<Result<ApiOut, RsmError>> {
        let path = req.path.as_str();
        if !(path == "/api/v1/cluster" || path.starts_with("/api/v1/cluster/")) {
            return None;
        }
        if self.cluster.is_none() {
            return Some(Ok(refusal(
                404,
                "no_catalog",
                "this cluster has no catalog: it is not made of sub-clusters",
                Value::Null,
            )));
        }
        let parts: Vec<&str> = path
            .trim_start_matches("/api/v1/cluster")
            .split('/')
            .filter(|p| !p.is_empty())
            .collect();
        Some(self.cluster_route(ctx, req, &parts).await)
    }

    async fn cluster_route(
        &self,
        ctx: &ReqCtx,
        req: &ApiReq,
        parts: &[&str],
    ) -> Result<ApiOut, RsmError> {
        let ok = |v: Value| Ok(ApiOut::json(200, &v.to_string()));
        match (req.method.as_str(), parts) {
            ("GET", []) => ok(self.overview_json().await?),
            ("GET", ["history"]) => {
                let now = wall_us();
                let q = req.query.as_deref();
                let to = query(q, "to").and_then(parse_instant_us).unwrap_or(now);
                let from = query(q, "from")
                    .and_then(parse_instant_us)
                    .unwrap_or(to - 3_600_000_000)
                    .max(to - 86_400_000_000);
                match self
                    .ask_catalog(ClusterReq::History {
                        from_us: from,
                        to_us: to,
                    })
                    .await?
                {
                    ClusterOut::Json(v) => ok(v),
                    other => Err(RsmError::Internal(format!("history: {other:?}"))),
                }
            }
            ("GET", ["sub-clusters"]) => {
                let o = self.overview_json().await?;
                ok(json!({"subClusters": o["subClusters"]}))
            }
            ("POST", ["sub-clusters", n, "retire"]) => self.retire(n).await,
            ("GET", ["moves"]) => {
                let o = self.overview_json().await?;
                let running = query(req.query.as_deref(), "state") == Some("running");
                let moves: Vec<Value> = o["moves"]
                    .as_array()
                    .cloned()
                    .unwrap_or_default()
                    .into_iter()
                    .filter(|m| !running || m["endedAt"].is_null())
                    .collect();
                ok(json!({ "moves": moves }))
            }
            ("GET", ["moves", id]) => {
                let o = self.overview_json().await?;
                match o["moves"]
                    .as_array()
                    .and_then(|ms| ms.iter().find(|m| m["id"] == *id))
                {
                    Some(m) => ok(m.clone()),
                    None => Ok(refusal(
                        404,
                        "unknown_move",
                        format!("no move {id}"),
                        Value::Null,
                    )),
                }
            }
            ("POST", ["moves"]) => {
                let body: Value = serde_json::from_slice(&req.body).unwrap_or(Value::Null);
                let tenant = body["tenant"]
                    .as_str()
                    .filter(|t| !t.is_empty())
                    .unwrap_or(&ctx.tenant)
                    .to_string();
                // One namespace a move: a set (both ends of a route together)
                // is not built, and taking the first would move part of it.
                if let Some(n) = body["namespaces"]
                    .as_array()
                    .map(Vec::len)
                    .filter(|n| *n != 1)
                {
                    return Ok(refusal(
                        400,
                        "one_namespace_per_move",
                        format!(
                            "a move takes one namespace (moves of several at once are not \
                             built yet): this call named {n}"
                        ),
                        Value::Null,
                    ));
                }
                let ns = body["namespaces"]
                    .as_array()
                    .and_then(|a| a.first())
                    .or_else(|| body.get("namespace"))
                    .and_then(Value::as_str)
                    .map(str::to_string);
                let to = body["to"].as_u64().map(|t| t as usize);
                match (ns, to) {
                    (Some(ns), Some(to)) => {
                        let skip = body["skipConsumed"].as_bool().unwrap_or(false);
                        self.start_move(&tenant, &ns, to, None, skip, false).await
                    }
                    _ => Ok(refusal(
                        400,
                        "bad_request",
                        "a move names its namespace and the sub-cluster it goes to: \
                         {\"namespaces\": [\"billing\"], \"to\": 1}",
                        Value::Null,
                    )),
                }
            }
            ("POST", ["moves", id, "cancel"]) => self.cancel_move(id).await,
            ("POST", ["moves", id, "undo"]) => self.undo_move(id).await,
            ("POST", ["moves", id, "take-back"]) => {
                let body: Value = serde_json::from_slice(&req.body).unwrap_or(Value::Null);
                self.take_back_move(id, body["acceptLoss"] == true).await
            }
            ("POST", ["moves", id, "release"]) => self.release_after_restore(id).await,
            ("GET", ["homes"]) => self.list_homes().await,
            ("POST", ["homes", "move"]) => {
                let body: Value = serde_json::from_slice(&req.body).unwrap_or(Value::Null);
                let tenant = body["tenant"]
                    .as_str()
                    .filter(|t| !t.is_empty())
                    .unwrap_or(&ctx.tenant)
                    .to_string();
                let skip = body["skipConsumed"].as_bool().unwrap_or(false);
                let to = match &body["to"] {
                    Value::Number(n) => n.as_u64().map(|v| v as usize),
                    Value::String(s) if s == "auto" => self.most_room().await?,
                    _ => None,
                };
                match to {
                    Some(to) => self.start_move(&tenant, "", to, None, skip, true).await,
                    None => Ok(refusal(
                        400,
                        "bad_request",
                        "a home move names the target sub-cluster (number or \"auto\"): \
                         {\"tenant\": \"\", \"to\": 1}",
                        Value::Null,
                    )),
                }
            }
            ("PUT", ["homes", "default"]) => {
                let body: Value = serde_json::from_slice(&req.body).unwrap_or(Value::Null);
                match body["subCluster"].as_u64().map(|v| v as usize) {
                    Some(sc) => self.set_default_home(sc).await,
                    None => Ok(refusal(
                        400,
                        "bad_request",
                        "expected {\"subCluster\": <n>}",
                        Value::Null,
                    )),
                }
            }
            ("GET", ["advice"]) => {
                let o = self.overview_json().await?;
                ok(json!({"advice": o["advice"]}))
            }
            ("POST", ["advice", id, action]) => self.advice_action(id, action).await,
            _ => Ok(refusal(404, "no_such_route", "not found", Value::Null)),
        }
    }

    /// `POST /api/v1/cluster/sub-clusters/<n>/retire`. A `200` says that
    /// nothing lives there: its nodes can go, and their disks with them.
    ///
    /// The sub-cluster says itself what lives there ([`lives_there`]). Until
    /// 2026-12-23 it was read from its leader's last report, which is some
    /// seconds old and names queues alone: a namespace with KV rows, locks or
    /// timers and no queue was not in it, nor one placed there without data,
    /// and what they held went with the disks.
    ///
    /// It is asked before the state is written, and once more after
    /// ([`mark_retired`]): something can come there in between, and then the
    /// state is put back. What comes later sees the state
    /// ([`ClusterView::takes`]).
    async fn retire(&self, n: &str) -> Result<ApiOut, RsmError> {
        let Ok(n) = n.parse::<usize>() else {
            return Ok(refusal(
                404,
                "unknown_sub_cluster",
                format!("{n} is not a sub-cluster"),
                Value::Null,
            ));
        };
        let view = self.cluster.clone().expect("checked");
        // The copy as fresh as the catalog's.
        let rows = match self.ask_catalog(ClusterReq::Rows { since: 0 }).await? {
            ClusterOut::Rows(out) => out.rows,
            other => return Err(RsmError::Internal(format!("rows: {other:?}"))),
        };
        let mut copy = cat::CatalogCopy::default();
        copy.apply(&rows);
        let Some(sub) = copy.subs.get(&n).cloned() else {
            return Ok(refusal(
                404,
                "unknown_sub_cluster",
                format!("no sub-cluster {n}"),
                Value::Null,
            ));
        };
        let at = rows
            .iter()
            .find(|r| r.key == cat::sub_key(n))
            .map_or(0, |r| r.version);
        // Through its members, its own node's too: its leader answers.
        let mut groups = self.move_groups(&view, &copy, "", n, n);
        if let Some(way) = &*view
            .test_move_groups
            .lock()
            .unwrap_or_else(|e| e.into_inner())
        {
            groups = way(groups);
        }
        let group = groups.source;
        // A task of its own for the rest: a client that hangs up once the state
        // is written takes no second look with it.
        let rest = if sub.state == SubState::Retired {
            tokio::spawn(stays_retired(view, copy, group, sub, at))
        } else {
            let kept = match Self::needed_by_the_catalog(&copy, n) {
                None => lives_there(&copy, n, &*group).await.unwrap_or_else(Some),
                needed => needed,
            };
            if let Some(out) = kept {
                return Ok(out);
            }
            tokio::spawn(mark_retired(view, group, sub, at))
        };
        match tokio::time::timeout(RETIRE_WAIT, rest).await {
            Ok(out) => out.unwrap_or_else(|e| Err(RsmError::Internal(format!("retire: {e}")))),
            // It goes on to its end.
            Err(_) => Ok(refusal(
                504,
                "timeout",
                format!(
                    "it is not known yet whether sub-cluster {n} is retired: the catalog or the \
                     sub-cluster is slow to answer. Keep its nodes and send the call again"
                ),
                Value::Null,
            )),
        }
    }

    /// Whether a namespace can be placed in group `n` by its number, without a
    /// move ([`ClusterView::takes`]). Asked before `n` accepts it, so that a
    /// retired one is given none, and again before the tenant's home names `n`.
    /// The groups of a cluster without sub-clusters are never retired.
    pub(super) async fn takes(&self, n: usize) -> Result<bool, RsmError> {
        match &self.cluster {
            Some(view) => view.takes(n).await,
            None => Ok(true),
        }
    }

    /// The answer to a placement in group `n` when it takes none
    /// ([`GroupRouter::takes`]).
    pub(super) async fn takes_none(&self, n: usize) -> Option<ApiOut> {
        match self.takes(n).await {
            Ok(true) => None,
            Ok(false) => Some(refusal(
                409,
                "sub_cluster_not_active",
                format!("sub-cluster {n} is not active"),
                Value::Null,
            )),
            Err(e) => Some(refusal(
                503,
                e.code(),
                format!(
                    "the catalog does not say whether sub-cluster {n} is active: {e}. Send the \
                     call again once it answers"
                ),
                Value::Null,
            )),
        }
    }

    /// What keeps sub-cluster `n` from being retired by the catalog's rows, as
    /// the answer that says so: it is a home, a move needs it, or a node of it
    /// is a member of the catalog. Sub-cluster 0 always is a home: that of the
    /// tenants without a row ([`cat::HOME_WITHOUT_A_ROW`]).
    fn needed_by_the_catalog(copy: &CatalogCopy, n: usize) -> Option<ApiOut> {
        let home_tenants: Vec<String> = copy
            .homes
            .values()
            .filter(|h| h.sub_cluster == n)
            .map(|h| h.tenant.clone())
            .collect();
        if n == cat::HOME_WITHOUT_A_ROW || !home_tenants.is_empty() {
            return Some(refusal(
                409,
                "is_home",
                if n == cat::HOME_WITHOUT_A_ROW {
                    format!(
                        "sub-cluster {n} cannot be retired: it is the home of every tenant \
                         without one of its own"
                    )
                } else {
                    format!(
                        "sub-cluster {n} is still the home of {} tenant(s): move their homes first",
                        home_tenants.len()
                    )
                },
                json!({"defaultHome": cat::HOME_WITHOUT_A_ROW, "tenants": home_tenants}),
            ));
        }
        if let Some(m) = copy
            .moves
            .values()
            .find(|m| (m.from == n || m.to == n) && (!m.ended() || m.keeps_copy(wall_us())))
        {
            return Some(refusal(
                409,
                "move_running",
                format!(
                    "move {} still runs or keeps its copy in sub-cluster {n}",
                    m.id
                ),
                json!({"move": m.id, "subCluster": n}),
            ));
        }
        if copy
            .nodes
            .values()
            .any(|x| x.sub_cluster == n && x.catalog_member)
        {
            return Some(refusal(
                409,
                "holds_catalog",
                format!("a node of sub-cluster {n} is a catalog member: move the member first"),
                Value::Null,
            ));
        }
        None
    }
}

/// How long a retirement waits for its end ([`GroupRouter::retire`]) before it
/// answers that the end is not known yet. Clients wait 30 s for an answer, and
/// the first look at the sub-cluster takes some of that.
const RETIRE_WAIT: Duration = Duration::from_secs(20);

/// What keeps sub-cluster `n` from being retired by its own word (`group`), as
/// the answer that says so: what lives there, or that it cannot say. `Err`: the
/// answer when none of its nodes gives one.
///
/// One without a node in the catalog as it is now (`copy`) is not asked, and
/// holds nothing: no node's row is ever deleted, so it never had one. Its first
/// node was refused by its name, once the row of the sub-cluster was written.
async fn lives_there(
    copy: &CatalogCopy,
    n: usize,
    group: &dyn Rsm,
) -> Result<Option<ApiOut>, ApiOut> {
    if !copy.nodes.values().any(|x| x.sub_cluster == n) {
        return Ok(None);
    }
    let (first, total) = match super::mover::still_in(n, group).await {
        Ok(found) => found,
        Err(e) => {
            let silent = matches!(e.code.as_str(), "retry" | "no_leader" | "timeout");
            let code = if silent { "no_leader" } else { e.code.as_str() };
            let out = refusal(
                503,
                code,
                format!(
                    "{}. It is not retired: send the call again once it answers",
                    e.message
                ),
                Value::Null,
            );
            return if silent { Err(out) } else { Ok(Some(out)) };
        }
    };
    if total == 0 {
        return Ok(None);
    }
    let named = first.iter().map(|(tenant, ns)| match ns.as_str() {
        "" => format!("the home of tenant {tenant:?}"),
        ns => format!("namespace {ns:?} of tenant {tenant:?}"),
    });
    let mut why = format!(
        "sub-cluster {n} still holds {}",
        named.collect::<Vec<_>>().join(", ")
    );
    if total > first.len() {
        why += &format!(" and {} more", total - first.len());
    }
    // One that was accepted here and never placed lives elsewhere: no move
    // takes it away (`GroupRouter::place_by_home`).
    why += ": move them away first, a namespace with POST /api/v1/cluster/moves (one whose \
            placement there was refused or not answered: send that PUT again instead), a home with \
            POST /api/v1/cluster/homes/move";
    let names: std::collections::BTreeSet<&str> = first.iter().map(|(_, ns)| ns.as_str()).collect();
    let holds: Vec<Value> = first
        .iter()
        .map(|(tenant, ns)| json!({"tenant": tenant, "namespace": ns}))
        .collect();
    Ok(Some(refusal(
        409,
        "not_empty",
        why,
        json!({
            "subCluster": n,
            "namespaces": names,
            "holds": holds,
            "total": total,
            "holdsHistoryFor": [],
        }),
    )))
}

/// The rest of [`GroupRouter::retire`] for the sub-cluster of row `sub`, which
/// the catalog holds at version `at`: its state is written, and it is looked at
/// again. With something there, or no answer, `sub` is put back.
async fn mark_retired(
    view: Arc<ClusterView>,
    group: Arc<dyn Rsm>,
    sub: cat::SubClusterRow,
    at: u64,
) -> Result<ApiOut, RsmError> {
    let mark = cat::SubClusterRow {
        state: SubState::Retired,
        retired_us: Some(wall_us()),
        ..sub.clone()
    };
    let (mark, at) = match put_sub(&view, &mark, at).await {
        Ok((held, version)) if held.state == SubState::Retired => (held, version),
        Ok(_) => return Ok(sub_cluster_changed()),
        Err(e) => {
            // It may be stored, now or later.
            put_back(view, &sub, &mark, at).await;
            return Err(e);
        }
    };
    match look_again(&view, sub.id, &*group).await {
        None => Ok(retired(&mark)),
        Some(out) => {
            put_back(view, &sub, &mark, at).await;
            Ok(out)
        }
    }
}

/// [`mark_retired`] for a sub-cluster whose row `sub` says already that it is
/// retired. The call that wrote it can have been cut off before its second look
/// (its node stopped), so this one looks as well. The sub-cluster is active
/// again when something lives there, when it answers and cannot say what does,
/// or when the catalog (`copy`) needs it. When none of its nodes answers, they
/// are gone, as they may be: but not those of sub-cluster 0, which always is
/// needed.
async fn stays_retired(
    view: Arc<ClusterView>,
    copy: CatalogCopy,
    group: Arc<dyn Rsm>,
    sub: cat::SubClusterRow,
    at: u64,
) -> Result<ApiOut, RsmError> {
    let needed = || GroupRouter::needed_by_the_catalog(&copy, sub.id);
    let kept = match lives_there(&copy, sub.id, &*group).await {
        Ok(there) => there.or_else(needed),
        Err(_) if sub.id == cat::HOME_WITHOUT_A_ROW => needed(),
        Err(_) => None,
    };
    let Some(out) = kept else {
        return Ok(retired(&sub));
    };
    let back = cat::SubClusterRow {
        state: SubState::Active,
        retired_us: None,
        ..sub.clone()
    };
    put_back(view, &back, &sub, at).await;
    Ok(out)
}

/// The answer for a sub-cluster that is retired: its row.
fn retired(sub: &cat::SubClusterRow) -> ApiOut {
    ApiOut::json(200, serde_json::to_string(sub).unwrap_or_default())
}

/// What keeps sub-cluster `n` from staying retired, now that its state says
/// so: what the catalog says since, and what lives there.
async fn look_again(view: &ClusterView, n: usize, group: &dyn Rsm) -> Option<ApiOut> {
    let copy = match view.catalog_now().await {
        Ok(copy) => copy,
        Err(e) => {
            return Some(refusal(
                503,
                e.code(),
                format!(
                    "the catalog does not say whether something goes to sub-cluster {n}: {e}. It \
                     is not retired: send the call again"
                ),
                Value::Null,
            ))
        }
    };
    let state = copy.subs.get(&n).map(|s| s.state);
    if state != Some(SubState::Retired) {
        // Another call has put it back.
        return Some(sub_cluster_changed());
    }
    match GroupRouter::needed_by_the_catalog(&copy, n) {
        None => lives_there(&copy, n, group).await.unwrap_or_else(Some),
        needed => needed,
    }
}

fn sub_cluster_changed() -> ApiOut {
    refusal(
        409,
        "changed",
        "the sub-cluster changed meanwhile; try again",
        Value::Null,
    )
}

/// [`put_move`] for the row of a sub-cluster.
async fn put_sub(
    view: &ClusterView,
    row: &cat::SubClusterRow,
    over: u64,
) -> Result<(cat::SubClusterRow, u64), RsmError> {
    let bad = |e: serde_json::Error| RsmError::Internal(format!("sub-cluster {}: {e}", row.id));
    let key = cat::sub_key(row.id);
    let value = serde_json::to_value(row).map_err(bad)?;
    let w = CatalogWrite {
        key: key.clone(),
        value: value.clone(),
        if_version: Some(over),
    };
    let held = match view.write(w).await? {
        Some(version) => cat::CatalogRow {
            key,
            value,
            version,
        },
        None => view.row(&key).await?.ok_or_else(|| {
            RsmError::Internal(format!("the catalog holds no sub-cluster {}", row.id))
        })?,
    };
    let version = held.version;
    let row = serde_json::from_value(held.value.clone()).map_err(bad)?;
    view.note(held);
    Ok((row, version))
}

/// Write row `sub` over `mark`, which says that the sub-cluster is retired, and
/// which the catalog holds at version `at` or takes only now: sent again every
/// second until the catalog says that `mark` is gone. A node that closes
/// meanwhile is not held open for it.
async fn put_back(
    view: Arc<ClusterView>,
    sub: &cat::SubClusterRow,
    mark: &cat::SubClusterRow,
    mut at: u64,
) {
    let weak = Arc::downgrade(&view);
    drop(view);
    let mut warned = false;
    while let Some(view) = weak.upgrade() {
        match put_sub(&view, sub, at).await {
            Ok((held, version)) if held == *mark => at = version,
            Ok(_) => return,
            Err(e) => {
                if !std::mem::replace(&mut warned, true) {
                    tracing::warn!(target: "rsm", sub_cluster = sub.id, error = %e, "cluster: a sub-cluster that is not empty may be marked retired: do not remove its nodes; the catalog does not take the state back, sent again every second until it does");
                }
                drop(view);
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        }
    }
}

/// The step names the driver reports, as the catalog and the API name them.
fn step_name(driver: &str) -> &'static str {
    match driver {
        "registered" => "registered",
        "copyingMessages" => "copyingMessages",
        "copyingRows" => "copyingRows",
        "following" => "following",
        "frozen" => "frozen",
        "givenAway" => "givenAway",
        "taken" => "taken",
        "keeping" => "keeping",
        "calledOff" => "calledOff",
        _ => "registered",
    }
}

/// A move's row, brought to `p`.
fn advance(row: &mut MoveRow, p: &super::mover::Progress) {
    let step = step_name(p.step);
    if row.step != step {
        row.step = step.to_string();
        row.steps.push(StepAt {
            step: step.to_string(),
            at_us: wall_us(),
        });
    }
    row.bytes_copied = p.bytes_copied;
    row.rows_copied = p.rows_copied;
    row.rows_total = p.rows_total;
    row.passes = p.passes;
    row.estimated_pause_ms = p.estimated_pause_ms;
    row.paused_ms = p.paused_ms;
    row.updated_us = wall_us();
}

/// Why the move to sub-cluster `to` whose row the catalog has just taken cannot
/// begin: `to` is not active any more. A retirement that has not seen the row
/// is seen here ([`ClusterView::takes`]). A catalog that does not answer is
/// asked again for as long as a group is for a step of a move.
async fn shut(view: &ClusterView, to: usize) -> Option<super::mover::MoveFailed> {
    let end = Instant::now() + Duration::from_secs(30);
    loop {
        match view.takes(to).await {
            Ok(true) => return None,
            Ok(false) => {
                return Some(super::mover::MoveFailed::of(
                    "sub_cluster_not_active",
                    format!("sub-cluster {to} is not active"),
                ))
            }
            Err(e) if super::mover::retryable(&e) && Instant::now() < end => {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            Err(e) => {
                return Some(super::mover::MoveFailed::of(
                    e.code(),
                    format!(
                        "the catalog does not say whether sub-cluster {to} is active: {e}. Start \
                         the move again once it answers"
                    ),
                ))
            }
        }
    }
}

/// Write move row `row` over the one the catalog holds at version `over`:
/// what the catalog holds then, and its version. That is another row, and
/// nothing is written, when another node wrote the row first, or an earlier
/// write of this node was stored and its answer lost. This node's copy takes
/// what the catalog holds, never what it was only asked to hold.
async fn put_move(
    view: &ClusterView,
    row: &MoveRow,
    over: u64,
) -> Result<(MoveRow, u64), RsmError> {
    let bad = |e: serde_json::Error| RsmError::Internal(format!("move {}: {e}", row.id));
    let key = cat::move_key(&row.id);
    let w = CatalogWrite {
        key: key.clone(),
        value: serde_json::to_value(row).map_err(bad)?,
        if_version: Some(over),
    };
    let (held, version) = match view.write(w).await? {
        Some(version) => (row.clone(), version),
        None => {
            let r = view.row(&key).await?.ok_or_else(|| {
                RsmError::Internal(format!("the catalog holds no move {}", row.id))
            })?;
            (serde_json::from_value(r.value).map_err(bad)?, r.version)
        }
    };
    let mut copy = view.copy.write().unwrap_or_else(|e| e.into_inner());
    // A copy at this version or above holds this row already, or a later one.
    if version > copy.version {
        copy.moves.insert(row.id.clone(), held.clone());
    }
    Ok((held, version))
}

/// Record in the catalog that sub-cluster `to` is `tenant`'s home, as its own
/// group (`target`) says, above any version recorded before. A home that has
/// moved on since is its later move's to record.
async fn put_home(
    view: &ClusterView,
    target: &dyn Rsm,
    tenant: &str,
    to: usize,
) -> Result<(), RsmError> {
    use crate::rsm::moving::{Here, MoveOut, MoveReq};
    let key = cat::home_key(tenant);
    loop {
        // The catalog's row before the group's: a home recorded after this
        // read fails the write below.
        let held = view.row(&key).await?;
        let owner = MoveReq::Owner {
            tenant: tenant.to_string(),
            namespace: String::new(),
        };
        let tctx = ReqCtx::new(tenant, Deadline::after(Duration::from_secs(10)));
        let owned = match target.moving(tctx, owner).await? {
            MoveOut::Owner(Some(o)) if o.here(to) == Here::Active => o.version,
            _ => return Ok(()),
        };
        let prev = held
            .as_ref()
            .and_then(|r| serde_json::from_value::<cat::HomeRow>(r.value.clone()).ok());
        let there = |h: &cat::HomeRow| h.sub_cluster == to && h.version >= owned;
        if prev.as_ref().is_some_and(there) {
            return Ok(());
        }
        let row = cat::HomeRow {
            tenant: tenant.to_string(),
            sub_cluster: to,
            version: owned.max(prev.map_or(1, |h| h.version) + 1),
            updated_us: wall_us(),
        };
        let w = CatalogWrite {
            key: key.clone(),
            value: serde_json::to_value(&row).map_err(|e| RsmError::Internal(e.to_string()))?,
            if_version: Some(held.map_or(0, |r| r.version)),
        };
        if view.write(w).await?.is_some() {
            let mut copy = view.copy.write().unwrap_or_else(|e| e.into_inner());
            let newer = |h: &cat::HomeRow| h.version < row.version;
            if copy.homes.get(tenant).is_none_or(newer) {
                copy.homes.insert(tenant.to_string(), row);
            }
            return Ok(());
        }
    }
}

impl GroupRouter {
    /// `GET /api/v1/cluster/homes`: the home of tenants without a row (always
    /// sub-cluster 0) and every tenant home mapping.
    async fn list_homes(&self) -> Result<ApiOut, RsmError> {
        let rows = match self.ask_catalog(ClusterReq::Rows { since: 0 }).await? {
            ClusterOut::Rows(out) => out.rows,
            other => return Err(RsmError::Internal(format!("rows: {other:?}"))),
        };
        let mut copy = cat::CatalogCopy::default();
        copy.apply(&rows);
        let active_move = |tenant: &str| -> Option<String> {
            copy.moves
                .values()
                .find(|m| m.home && m.tenant == tenant && !m.ended())
                .map(|m| m.id.clone())
        };
        let mut homes: Vec<Value> = copy
            .homes
            .values()
            .map(|h| {
                json!({
                    "tenant": h.tenant,
                    "subCluster": h.sub_cluster,
                    "version": h.version,
                    "updatedAt": cat::overview::iso(h.updated_us),
                    "move": active_move(&h.tenant),
                })
            })
            .collect();
        let def_tenant = crate::config::DEFAULT_TENANT;
        if !copy.homes.contains_key(def_tenant) {
            homes.insert(
                0,
                json!({
                    "tenant": def_tenant,
                    "subCluster": cat::HOME_WITHOUT_A_ROW,
                    "version": 1,
                    "updatedAt": Value::Null,
                    "move": active_move(def_tenant),
                }),
            );
        }
        Ok(ApiOut::json(
            200,
            &json!({
                "defaultHome": cat::HOME_WITHOUT_A_ROW,
                "homes": homes,
            })
            .to_string(),
        ))
    }

    /// `PUT /api/v1/cluster/homes/default`: it takes sub-cluster 0 and no other
    /// ([`cat::HOME_WITHOUT_A_ROW`]). Until 2026-12-30 it took any, and cut off
    /// every tenant whose home had never moved ([`ClusterView::home_of`]).
    async fn set_default_home(&self, sc: usize) -> Result<ApiOut, RsmError> {
        if sc != cat::HOME_WITHOUT_A_ROW {
            return Ok(refusal(
                409,
                "default_home_fixed",
                format!(
                    "a tenant without a home of its own lives in sub-cluster 0, and that cannot \
                     change. To have a tenant live in sub-cluster {sc}, move its home there with \
                     POST /api/v1/cluster/homes/move and {{\"tenant\": \"<tenant>\", \"to\": \
                     {sc}}}. It can be done before the tenant's first message"
                ),
                json!({"defaultHome": cat::HOME_WITHOUT_A_ROW}),
            ));
        }
        // Nodes of an older release go by this row: one that names another
        // sub-cluster is put right for them too.
        let view = self.cluster.as_ref().expect("checked");
        let key = cat::DEFAULT_HOME_KEY.to_string();
        let value = json!({"subCluster": sc});
        let w = CatalogWrite {
            key: key.clone(),
            value: value.clone(),
            if_version: None,
        };
        if let Some(version) = self.write_catalog(w).await? {
            // Until 2026-12-23 it replaced whatever the copy had: also a later
            // row of another node that a report had just brought, and no report
            // brings that one again.
            view.note(cat::CatalogRow {
                key,
                value,
                version,
            });
        }
        Ok(ApiOut::json(200, &json!({"defaultHome": sc}).to_string()))
    }

    /// Start moving namespace `ns` of `tenant` to sub-cluster `to`
    /// (`home`: moving `tenant`'s home sub-cluster, `ns == ""`; `undoes`: the
    /// move this one undoes). The driver runs here, in the background; its row
    /// in the catalog follows it.
    async fn start_move(
        &self,
        tenant: &str,
        ns: &str,
        to: usize,
        undoes: Option<MoveRow>,
        skip_consumed: bool,
        home: bool,
    ) -> Result<ApiOut, RsmError> {
        let view = self.cluster.clone().expect("checked");
        let rows = match self.ask_catalog(ClusterReq::Rows { since: 0 }).await? {
            ClusterOut::Rows(out) => out.rows,
            other => return Err(RsmError::Internal(format!("rows: {other:?}"))),
        };
        let mut copy = cat::CatalogCopy::default();
        copy.apply(&rows);
        if !home && !crate::namespaces::valid_name(ns) {
            return Ok(refusal(
                400,
                "bad_request",
                format!("namespace {ns:?} is not a valid name"),
                Value::Null,
            ));
        }
        match copy.subs.get(&to) {
            None => {
                return Ok(refusal(
                    404,
                    "unknown_sub_cluster",
                    format!("no sub-cluster {to}"),
                    Value::Null,
                ))
            }
            Some(s) if s.state != SubState::Active => {
                return Ok(refusal(
                    409,
                    "sub_cluster_not_active",
                    format!("sub-cluster {to} is not active"),
                    Value::Null,
                ))
            }
            Some(_) => {}
        }
        if to >= self.group_count() {
            return Ok(refusal(
                503,
                "unknown_sub_cluster",
                format!("this node has not learned sub-cluster {to} yet; try again in 5 seconds"),
                Value::Null,
            ));
        }
        let tctx = ReqCtx::new(tenant, Deadline::after(Duration::from_secs(10)));
        // Read now: by an old copy the move would start where the namespace is
        // not any more, or be refused for being there already.
        let cat = self.catalog_now(&tctx).await;
        let from = match cat {
            _ if home => self.default_group(tenant),
            Ok(cat) => self.group_of_ns(&cat, tenant, ns),
            Err(_) => super::UNKNOWN,
        };
        if from == super::UNKNOWN {
            return Ok(refusal(
                503,
                "unknown_sub_cluster",
                "this node has not learned yet where the namespace lives; try again in 5 seconds"
                    .to_string(),
                Value::Null,
            ));
        }
        if from == to {
            return Ok(refusal(
                409,
                "same_sub_cluster",
                if home {
                    format!("tenant {tenant:?}'s home already lives in sub-cluster {to}")
                } else {
                    format!("namespace {ns:?} already lives in sub-cluster {to}")
                },
                Value::Null,
            ));
        }
        let taken = if home { "" } else { ns };
        if let Some(t) = take_back::under_way(&copy, tenant, taken) {
            return Ok(take_back::wait_for_its_end(t, "start this move"));
        }
        // Mutual exclusion: a home move cannot overlap any other move of the
        // same tenant (running, or within its keep time, unless this is an
        // undo of that very home move), and no namespace move of `tenant` may
        // start while its home is moving.
        let undoing_id = undoes.as_ref().map(|u| u.id.as_str());
        if let Some(m) = copy.moves.values().find(|m| {
            if m.tenant != tenant || undoing_id == Some(m.id.as_str()) {
                return false;
            }
            if home {
                !m.ended() || m.keeps_copy(wall_us())
            } else {
                m.home && !m.ended()
            }
        }) {
            let until = match m.keep_until_us {
                _ if m.ended() && m.unconfirmed_us.is_some() => format!(
                    "keeps the copy it left past its time, because sub-cluster {} does not say \
                     that it has the namespace: bring that sub-cluster back, or, when it is lost \
                     for good, take the move back with POST /api/v1/cluster/moves/{}/take-back",
                    m.to, m.id
                ),
                Some(k) if m.ended() => format!(
                    "keeps the copy it left, for an undo, until {}: this move can start then",
                    cat::overview::iso(k)
                ),
                _ => "must finish before starting this move".to_string(),
            };
            return Ok(refusal(
                409,
                "move_running",
                format!("move {} of tenant {tenant:?} {until}", m.id),
                json!({"move": m.id}),
            ));
        }
        if let Some(m) = copy
            .moves
            .values()
            .find(|m| !m.ended() && [m.from, m.to].iter().any(|g| *g == from || *g == to))
        {
            let busy = if m.from == from || m.to == from {
                from
            } else {
                to
            };
            return Ok(refusal(
                409,
                "move_running",
                format!(
                    "move {} is running in sub-cluster {busy}: one at a time",
                    m.id
                ),
                json!({"move": m.id, "subCluster": busy}),
            ));
        }
        let id = format!("m-{}", uuid_hex());
        let now = wall_us();
        let row = MoveRow {
            id: id.clone(),
            tenant: tenant.to_string(),
            namespace: if home { String::new() } else { ns.to_string() },
            from,
            to,
            step: "registered".into(),
            started_us: now,
            updated_us: now,
            steps: vec![StepAt {
                step: "registered".into(),
                at_us: now,
            }],
            error: None,
            bytes_copied: 0,
            rows_copied: 0,
            rows_total: 0,
            passes: 0,
            estimated_pause_ms: None,
            paused_ms: None,
            keep_until_us: None,
            undoes: undoes.as_ref().map(|u| u.id.clone()),
            skip_consumed,
            home,
            unconfirmed_us: None,
        };
        let w = CatalogWrite {
            key: cat::move_key(&id),
            value: serde_json::to_value(&row).map_err(|e| RsmError::Internal(e.to_string()))?,
            if_version: Some(0),
        };
        let Some(version) = self.write_catalog(w).await? else {
            return Ok(refusal(
                409,
                "move_running",
                "a move with this id exists",
                Value::Null,
            ));
        };
        // Every group through its members, this node's own too: a move's
        // reads are its leader's, and the leader may be another node or
        // change while the move runs.
        let mut groups = self.move_groups(&view, &copy, tenant, from, to);
        if let Some(way) = &*view
            .test_move_groups
            .lock()
            .unwrap_or_else(|e| e.into_inner())
        {
            groups = way(groups);
        }
        let catalogs = self.catalogs.clone();
        let cancel_view = view.clone();
        let cancel_id = id.clone();
        let opts = super::mover::MoveOptions {
            cancelled: Some(Arc::new(move || {
                cancel_view.copy().cancels.contains(&cancel_id)
            })),
            die_after: *view
                .test_die_after
                .lock()
                .unwrap_or_else(|e| e.into_inner()),
            skip_consumed,
            ..super::mover::MoveOptions::default()
        };
        let spec = crate::rsm::moving::MoveSpec {
            id: id.clone(),
            tenant: tenant.to_string(),
            namespace: ns.to_string(),
            from,
            to,
            version: 0,
        };
        let tenant_s = tenant.to_string();
        tokio::spawn(async move {
            let latest: Arc<Mutex<Option<super::mover::Progress>>> = Arc::new(Mutex::new(None));
            let feed = latest.clone();
            let report = move |p: &super::mover::Progress| {
                *feed.lock().unwrap_or_else(|e| e.into_inner()) = Some(p.clone());
            };
            // The row, and the version the catalog holds it at: each write
            // goes over the one before it, so none that arrives late does
            // over a later one.
            let writer_row = Arc::new(Mutex::new((row, version)));
            let (wv, wl, wr) = (view.clone(), latest.clone(), writer_row.clone());
            let writer = tokio::spawn(async move {
                // The row follows the driver every second it moves, and at
                // least every 10 seconds: a row that stops changing tells the
                // catalog the driver is gone (`supervise_moves`).
                let mut beat = Instant::now();
                let mut stored = true;
                loop {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    let p = wl.lock().unwrap_or_else(|e| e.into_inner()).take();
                    if p.is_none() && stored && beat.elapsed() < MOVE_HEARTBEAT {
                        continue;
                    }
                    beat = Instant::now();
                    let (r, over) = {
                        let mut w = wr.lock().unwrap_or_else(|e| e.into_inner());
                        match &p {
                            Some(p) => advance(&mut w.0, p),
                            None => w.0.updated_us = wall_us(),
                        }
                        w.clone()
                    };
                    // Its end is written below, once all it says is so.
                    if r.ended() {
                        return;
                    }
                    let held = put_move(&wv, &r, over).await;
                    stored = matches!(&held, Ok((h, _)) if *h == r);
                    match held {
                        // The catalog took the driver for gone and ended the
                        // move: the driver is refused at its next step.
                        Ok((h, _)) if h.ended() => return,
                        Ok((_, v)) => wr.lock().unwrap_or_else(|e| e.into_inner()).1 = v,
                        Err(_) => {}
                    }
                }
            });
            let out = match (shut(&view, to).await, &undoes) {
                (Some(e), _) => Err(e),
                (None, Some(u)) => {
                    let original = crate::rsm::moving::MoveSpec {
                        id: u.id.clone(),
                        tenant: u.tenant.clone(),
                        namespace: u.namespace.clone(),
                        from: u.from,
                        to: u.to,
                        version: 0,
                    };
                    let g = super::mover::MoveGroups {
                        source: groups.target.clone(),
                        target: groups.source.clone(),
                        home: groups.home.clone(),
                    };
                    super::mover::undo(&g, &original, &spec.id, opts, &report).await
                }
                (None, None) => super::mover::run(&groups, spec, opts, &report).await,
            };
            writer.abort();
            let _ = writer.await;
            // Tests: a driver that "died" takes its whole task with it, as a
            // node that stops would: no last row; the catalog settles it.
            if matches!(&out, Err(e) if e.code == super::mover::DRIVER_DIED) {
                view.test_driver_died.notify_one();
                return;
            }
            let (mut row, mut over) = writer_row.lock().unwrap_or_else(|e| e.into_inner()).clone();
            if let Some(p) = latest.lock().unwrap_or_else(|e| e.into_inner()).take() {
                advance(&mut row, &p);
            }
            let new_home = (home && out.is_ok()).then(|| groups.target.clone());
            match out {
                Ok(moved) => {
                    row.step = "keeping".into();
                    row.paused_ms = Some(moved.paused.as_millis() as u64);
                    row.passes = moved.passes;
                    row.keep_until_us =
                        Some(wall_us() + crate::rsm::moving::keep_seconds() as i64 * 1_000_000);
                }
                Err(e) => {
                    row.error = Some(format!("{}: {}", e.code, e.message));
                    // Not over: the row stays open with what the driver last
                    // knew and why it stops, and `supervise_moves` ends it from
                    // what the groups say, without waiting for it to go stale.
                    if e.open {
                        tracing::warn!(target: "rsm", move_id = %row.id, step = %row.step, code = %e.code, error = %e.message, "moves: a move's driver stops before its end is known; the catalog ends it");
                    } else {
                        row.step = "calledOff".into();
                    }
                }
            }
            if row.ended() {
                row.steps.push(StepAt {
                    step: row.step.clone(),
                    at_us: wall_us(),
                });
            }
            row.updated_us = wall_us();
            catalogs.forget(&tenant_s);
            // The driver's last row, until the catalog holds it, or an end: it
            // may take no write now. The new home goes first: nobody looks at
            // a move that is over. A node that closes meanwhile is not held
            // open for it, and leaves the move to `supervise_moves`.
            let weak = Arc::downgrade(&view);
            drop((view, groups));
            let mut warned = false;
            while let Some(view) = weak.upgrade() {
                let held = async {
                    if let Some(target) = &new_home {
                        put_home(&view, &**target, &tenant_s, to).await?;
                    }
                    put_move(&view, &row, over).await
                };
                match held.await {
                    // The driver saw the move through: a catalog that took it
                    // for gone and called the move off is wrong.
                    Ok((h, at)) if h.step == "calledOff" && row.step == "keeping" => over = at,
                    Ok((h, _)) if h == row || h.ended() => break,
                    // A write of its progress whose answer was lost.
                    Ok((_, at)) => over = at,
                    Err(e) => {
                        if !std::mem::replace(&mut warned, true) {
                            tracing::warn!(target: "rsm", move_id = %row.id, step = %row.step, error = %e, "moves: the catalog did not take the last row of a move's driver; sent again every second until it does");
                        }
                        drop(view);
                        tokio::time::sleep(Duration::from_secs(1)).await;
                    }
                }
            }
        });
        Ok(ApiOut::json(201, &json!({ "id": id }).to_string()))
    }

    /// `POST /api/v1/cluster/moves/<id>/cancel`.
    async fn cancel_move(&self, id: &str) -> Result<ApiOut, RsmError> {
        let o = self.overview_json().await?;
        let Some(m) = o["moves"]
            .as_array()
            .and_then(|a| a.iter().find(|m| m["id"] == id))
            .cloned()
        else {
            return Ok(refusal(
                404,
                "unknown_move",
                format!("no move {id}"),
                Value::Null,
            ));
        };
        if m["canCancel"] != true {
            return Ok(refusal(
                409,
                "move_given_away",
                "the move is past the point of return (or over): undo it instead",
                Value::Null,
            ));
        }
        self.write_catalog(CatalogWrite {
            key: cat::cancel_key(id),
            value: json!({"at": wall_us()}),
            if_version: Some(0),
        })
        .await?;
        if let Some(view) = &self.cluster {
            view.copy
                .write()
                .unwrap_or_else(|e| e.into_inner())
                .cancels
                .insert(id.to_string());
        }
        Ok(ApiOut::json(200, &m.to_string()))
    }

    /// `POST /api/v1/cluster/moves/<id>/release`: a person's decision after
    /// a restore (rule 4). The move's target was restored from before the
    /// move took the namespace, so it holds it frozen; this serves what it
    /// holds there, older than what it served before the restore. A tenant's
    /// home first says where the other namespaces live now
    /// ([`GroupRouter::correct_held_home`]).
    async fn release_after_restore(&self, id: &str) -> Result<ApiOut, RsmError> {
        use crate::rsm::moving::{MoveOp, MoveOut, MoveReq, MoveSpec};
        let view = self.cluster.clone().expect("checked");
        let copy = view.copy();
        // A take-back is a move too: the lost sub-cluster's, back to the source.
        let taken_back = copy.take_backs.values().find(|t| t.id() == id);
        let m = copy.moves.get(id).cloned();
        let Some(m) = m.or_else(|| taken_back.map(cat::TakeBackRow::as_move)) else {
            return Ok(refusal(
                404,
                "unknown_move",
                format!("no move {id}"),
                Value::Null,
            ));
        };
        let groups = self.move_groups(&view, &copy, &m.tenant, m.from, m.to);
        // In the tenant's own name: a group refuses a move command that comes
        // in another's.
        let tctx = || ReqCtx::new(&m.tenant, Deadline::after(Duration::from_secs(10)));
        let owner_in = |g: Arc<dyn Rsm>| {
            let req = MoveReq::Owner {
                tenant: m.tenant.clone(),
                namespace: m.namespace.clone(),
            };
            async move {
                match g.moving(tctx(), req).await? {
                    MoveOut::Owner(o) => Ok(o),
                    other => Err(RsmError::Internal(format!("an owner read: {other:?}"))),
                }
            }
        };
        let row = owner_in(groups.target.clone()).await?;
        let ours = row.filter(|o| o.move_id.as_deref() == Some(m.id.as_str()));
        let held = ours.is_some_and(|o| o.held_after_restore());
        if !held {
            return Ok(refusal(
                409,
                "not_held",
                format!(
                    "namespace {} is not held after a restore in sub-cluster {}",
                    m.namespace, m.to
                ),
                Value::Null,
            ));
        }
        if m.namespace.is_empty() {
            let refused = self.correct_held_home(&view, &*groups.target, &m).await?;
            if let Some(refused) = refused {
                return Ok(refused);
            }
        }
        // Released at the highest version the other groups know, the move's:
        // the source judges by it whether the target has the namespace, and
        // the tenant's default group whether a later move is later. The catalog
        // knows a take-back's.
        let mut version = taken_back.map_or(0, |t| t.version);
        for g in [&groups.home, &groups.source] {
            if let Ok(Some(o)) = owner_in(g.clone()).await {
                version = version.max(o.version);
            }
        }
        let spec = MoveSpec {
            id: m.id.clone(),
            tenant: m.tenant.clone(),
            namespace: m.namespace.clone(),
            from: m.to,
            to: m.to,
            version,
        };
        let req = MoveReq::Write(MoveOp::Thaw { spec });
        groups.target.moving(tctx(), req).await?;
        Ok(ApiOut::json(
            200,
            &json!({"move": id, "namespace": m.namespace, "subCluster": m.to, "released": true})
                .to_string(),
        ))
    }

    /// `POST /api/v1/cluster/moves/<id>/undo`: the move back, inside the
    /// keep time.
    async fn undo_move(&self, id: &str) -> Result<ApiOut, RsmError> {
        let rows = match self.ask_catalog(ClusterReq::Rows { since: 0 }).await? {
            ClusterOut::Rows(out) => out.rows,
            other => return Err(RsmError::Internal(format!("rows: {other:?}"))),
        };
        let mut copy = cat::CatalogCopy::default();
        copy.apply(&rows);
        let Some(m) = copy.moves.get(id).cloned() else {
            return Ok(refusal(
                404,
                "unknown_move",
                format!("no move {id}"),
                Value::Null,
            ));
        };
        if let Some(t) = copy.take_backs.get(id) {
            return Ok(refusal(
                409,
                "taken_back",
                format!(
                    "this move was taken back from sub-cluster {}, which was lost: sub-cluster {} \
                     serves the namespace from the copy it kept, and there is nothing to undo",
                    t.from, t.to
                ),
                json!({"move": id}),
            ));
        }
        let kept = m.step == "keeping" && m.keep_until_us.is_some_and(|k| wall_us() < k);
        if !kept {
            return Ok(refusal(
                409,
                "move_not_kept",
                "outside the keep time",
                Value::Null,
            ));
        }
        let (tenant, ns, to, is_home) = (m.tenant.clone(), m.namespace.clone(), m.from, m.home);
        // An undo moves back what the target holds, whole.
        self.start_move(&tenant, &ns, to, Some(m), false, is_home)
            .await
    }
}

fn uuid_hex() -> String {
    crate::util::uuidv7_bytes()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

impl GroupRouter {
    /// `POST /api/v1/cluster/advice/<id>/start|dismiss`.
    async fn advice_action(&self, id: &str, action: &str) -> Result<ApiOut, RsmError> {
        let rows = match self.ask_catalog(ClusterReq::Rows { since: 0 }).await? {
            ClusterOut::Rows(out) => out.rows,
            other => return Err(RsmError::Internal(format!("rows: {other:?}"))),
        };
        let Some(row) = rows.iter().find(|r| r.key == cat::advice_key(id)) else {
            return Ok(refusal(
                404,
                "unknown_advice",
                format!("no advice {id}"),
                Value::Null,
            ));
        };
        let mut v = row.value.clone();
        if v["state"] != "waiting" {
            return Ok(refusal(
                409,
                "advice_not_waiting",
                format!("advice {id} is {}", v["state"]),
                Value::Null,
            ));
        }
        match action {
            "dismiss" => {
                v["state"] = json!("dismissed");
                v["endedAt"] = json!(cat::overview::iso(wall_us()));
            }
            "start" => {
                if v["kind"] != "move" {
                    return Ok(refusal(
                        409,
                        "advice_not_a_move",
                        "this advice is not a move",
                        Value::Null,
                    ));
                }
                let m = &v["move"];
                let (Some(ns), Some(to)) = (m["namespaces"][0].as_str(), m["to"].as_u64()) else {
                    return Ok(refusal(
                        409,
                        "advice_not_a_move",
                        "this advice names no move",
                        Value::Null,
                    ));
                };
                let tenant = m["tenant"].as_str().unwrap_or("").to_string();
                let out = self
                    .start_move(&tenant, ns, to as usize, None, false, false)
                    .await?;
                if out.status != 201 {
                    return Ok(out);
                }
                let started: Value = serde_json::from_str(&out.body).unwrap_or(Value::Null);
                v["state"] = json!("started");
                v["endedAt"] = json!(cat::overview::iso(wall_us()));
                v["startedMove"] = started["id"].clone();
                self.write_catalog(CatalogWrite {
                    key: cat::advice_key(id),
                    value: v,
                    if_version: Some(row.version),
                })
                .await?;
                return Ok(out);
            }
            _ => return Ok(refusal(404, "no_such_route", "not found", Value::Null)),
        }
        match self
            .write_catalog(CatalogWrite {
                key: cat::advice_key(id),
                value: v.clone(),
                if_version: Some(row.version),
            })
            .await?
        {
            Some(_) => Ok(ApiOut::json(200, &v.to_string())),
            None => Ok(refusal(
                409,
                "changed",
                "the advice changed meanwhile; try again",
                Value::Null,
            )),
        }
    }
}

impl GroupRouter {
    /// `PUT /api/v1/namespaces/<ns>` with `{"subCluster": n | "auto"}`:
    /// `200` when it lives there already, and stays there from now on
    /// ([`GroupRouter::place_where_it_lives`]), else `202 {"move": id}`:
    /// placing a namespace elsewhere is a move, whatever it holds.
    pub(super) async fn place_by_move(
        &self,
        ctx: &ReqCtx,
        ns: &str,
        to: &Value,
        skip_consumed: bool,
    ) -> Result<ApiOut, RsmError> {
        if self.cluster.is_none() {
            return Ok(refusal(
                404,
                "no_catalog",
                "this cluster is not made of sub-clusters: place with {\"group\": n}",
                Value::Null,
            ));
        }
        if !crate::namespaces::valid_name(ns) {
            return Ok(refusal(
                400,
                "bad_request",
                format!("namespace {ns:?} is not a valid name"),
                Value::Null,
            ));
        }
        let target = match to {
            Value::Number(n) => n.as_u64().map(|n| n as usize),
            Value::String(s) if s == "auto" => self.most_room().await?,
            _ => None,
        };
        let Some(target) = target else {
            return Ok(refusal(
                400,
                "bad_request",
                "subCluster is a sub-cluster's number, or \"auto\"",
                Value::Null,
            ));
        };
        if let Some(out) = self.place_where_it_lives(&ctx.tenant, ns, target).await? {
            return Ok(out);
        }
        let out = self
            .start_move(&ctx.tenant, ns, target, None, skip_consumed, false)
            .await?;
        if out.status != 201 {
            return Ok(out);
        }
        let started: Value = serde_json::from_str(&out.body).unwrap_or(Value::Null);
        Ok(ApiOut::json(
            202,
            &json!({"move": started["id"], "subCluster": target}).to_string(),
        ))
    }

    /// The answer to placing namespace `ns` of `tenant` in sub-cluster
    /// `target` when it lives there already, `None` when it lives elsewhere: a
    /// move brings it then.
    ///
    /// A `200` says that a row of its own in the tenant's catalog places it
    /// there: a move of the tenant's home leaves it. One that lives there as a
    /// part of the home gets that row here. Until 2026-12-23 the answer was
    /// `200` and nothing was written: the home moved later and took the
    /// namespace along.
    ///
    /// A move that is about to take it away refuses the call. One that starts
    /// after the moves were read finds the row, or is called off by it
    /// (`Planner::plan_place_here`).
    async fn place_where_it_lives(
        &self,
        tenant: &str,
        ns: &str,
        target: usize,
    ) -> Result<Option<ApiOut>, RsmError> {
        let tctx = ReqCtx::new(tenant, Deadline::after(Duration::from_secs(10)));
        for _ in 0..super::nsroute::REROUTES {
            let rows = match self.ask_catalog(ClusterReq::Rows { since: 0 }).await? {
                ClusterOut::Rows(out) => out.rows,
                other => return Err(RsmError::Internal(format!("rows: {other:?}"))),
            };
            let mut copy = cat::CatalogCopy::default();
            copy.apply(&rows);
            let Some((at, placed)) = self.lives_in(&tctx, ns).await else {
                return Ok(Some(refusal(
                    503,
                    "unavailable",
                    format!(
                        "where namespace {ns:?} lives could not be read: send the call again in 5 \
                         seconds"
                    ),
                    Value::Null,
                )));
            };
            if at != target {
                return Ok(None);
            }
            if let Some(t) = take_back::under_way(&copy, tenant, ns) {
                let refused = take_back::wait_for_its_end(t, "send this call again");
                return Ok(Some(refused));
            }
            // A move of the home leaves a namespace that has its own row.
            if let Some(m) = copy.moves.values().find(|m| {
                m.tenant == tenant
                    && !m.ended()
                    && m.to != target
                    && (m.namespace == ns || (m.home && !placed))
            }) {
                let what = if m.home {
                    format!("tenant {tenant:?}'s home, and namespace {ns:?} with it,")
                } else {
                    format!("namespace {ns:?}")
                };
                return Ok(Some(refusal(
                    409,
                    "move_running",
                    format!(
                        "move {} is taking {what} from sub-cluster {} to sub-cluster {}: to keep \
                         the namespace where it is, cancel the move (POST \
                         /api/v1/cluster/moves/{}/cancel). Send this call again once the move has \
                         ended",
                        m.id, m.from, m.to, m.id
                    ),
                    json!({"move": m.id, "subCluster": target}),
                )));
            }
            if !placed {
                match self.place_here(&tctx, ns, target).await {
                    Ok(true) => {}
                    // It left meanwhile: where it lives now is read again.
                    Ok(false) => continue,
                    Err(e) => {
                        return Ok(Some(refusal(
                            503,
                            e.code(),
                            format!(
                                "namespace {ns:?} lives in sub-cluster {target} as a part of its \
                                 tenant's home, and placing it there was not confirmed ({e}): \
                                 send the call again, it is written once"
                            ),
                            Value::Null,
                        )))
                    }
                }
            }
            return Ok(Some(ApiOut::json(
                200,
                &json!({
                    "namespace": ns,
                    "subCluster": target,
                    "group": target,
                    "declared": true,
                })
                .to_string(),
            )));
        }
        Ok(Some(refusal(
            503,
            "unavailable",
            format!("namespace {ns:?} is changing sub-clusters: send the call again in 5 seconds"),
            Value::Null,
        )))
    }

    /// The active sub-cluster with the most room: the one whose busiest node
    /// uses the smallest share of its cores (the lowest number when equal).
    async fn most_room(&self) -> Result<Option<usize>, RsmError> {
        let o = self.overview_json().await?;
        let mut best: Option<(f64, usize)> = None;
        for s in o["subClusters"].as_array().cloned().unwrap_or_default() {
            if s["state"] != "active" {
                continue;
            }
            let Some(id) = s["id"].as_u64().map(|v| v as usize) else {
                continue;
            };
            if id >= self.group_count() {
                continue;
            }
            let used = s["busiestNode"]["usedCores"].as_f64().unwrap_or(0.0);
            let cores = s["busiestNode"]["cores"].as_f64().unwrap_or(1.0).max(1.0);
            let share = used / cores;
            if best.is_none_or(|(b, bid)| share < b || (share == b && id < bid)) {
                best = Some((share, id));
            }
        }
        Ok(best.map(|(_, id)| id))
    }
}

impl GroupRouter {
    /// The cluster's metrics on this node (part 7): its copy of the catalog,
    /// its reports, and each local group's namespaces that are not active.
    pub(super) fn cluster_exposition(&self) -> String {
        use std::fmt::Write;
        let mut out = String::new();
        let _ = writeln!(
            out,
            "# HELP queen_namespace_guard_backstop_hits_total Effects of a namespace that is not active here that reached the propose or apply check: a path that skipped the guard. Must stay 0.\n\
             # TYPE queen_namespace_guard_backstop_hits_total counter\n\
             queen_namespace_guard_backstop_hits_total {}",
            self.table()
                .groups
                .iter()
                .map(|h| h.backstop_hits())
                .sum::<u64>()
        );
        let _ = writeln!(
            out,
            "# HELP queen_namespaces_not_active Namespaces arriving, frozen or moved (kept) in this node's groups.\n\
             # TYPE queen_namespaces_not_active gauge"
        );
        let t = self.table();
        for (g, h) in t.groups.iter().enumerate() {
            if !t.local.get(g).copied().unwrap_or(false) {
                continue;
            }
            for (state, n) in h.owner_counts() {
                let _ = writeln!(
                    out,
                    "queen_namespaces_not_active{{group=\"{g}\",state=\"{state}\"}} {n}"
                );
            }
        }
        let Some(view) = &self.cluster else {
            return out;
        };
        let copy = view.copy();
        let get = |c: &std::sync::atomic::AtomicU64| c.load(std::sync::atomic::Ordering::Relaxed);
        let _ = writeln!(
            out,
            "# HELP queen_catalog_version The catalog version this node's copy holds.\n\
             # TYPE queen_catalog_version gauge\n\
             queen_catalog_version {}\n\
             # HELP queen_catalog_refused Whether the catalog refuses this node (1): a retired number, or a node that changed sub-cluster.\n\
             # TYPE queen_catalog_refused gauge\n\
             queen_catalog_refused {}\n\
             # HELP queen_cluster_reports_total This node's reports to catalog members, by whether one answered.\n\
             # TYPE queen_cluster_reports_total counter\n\
             queen_cluster_reports_total{{outcome=\"answered\"}} {}\n\
             queen_cluster_reports_total{{outcome=\"failed\"}} {}",
            copy.version,
            u8::from(view.refused().is_some()),
            get(&view.reports_ok),
            get(&view.reports_failed),
        );
        let _ = writeln!(
            out,
            "# HELP queen_cluster_sub_clusters Sub-clusters the catalog lists, by state.\n\
             # TYPE queen_cluster_sub_clusters gauge"
        );
        for (state, name) in [
            (SubState::Joining, "joining"),
            (SubState::Active, "active"),
            (SubState::Retired, "retired"),
        ] {
            let n = copy.subs.values().filter(|s| s.state == state).count();
            let _ = writeln!(out, "queen_cluster_sub_clusters{{state=\"{name}\"}} {n}");
        }
        let _ = writeln!(
            out,
            "# HELP queen_cluster_nodes Nodes the catalog lists, by sub-cluster.\n\
             # TYPE queen_cluster_nodes gauge"
        );
        for n in copy.subs.keys() {
            let _ = writeln!(
                out,
                "queen_cluster_nodes{{sub_cluster=\"{n}\"}} {}",
                copy.nodes_of(*n)
            );
        }
        let running = copy.moves.values().filter(|m| !m.ended()).count();
        let _ = writeln!(
            out,
            "# HELP queen_moves_running Moves of namespaces not over yet.\n\
             # TYPE queen_moves_running gauge\n\
             queen_moves_running {running}"
        );
        out
    }
}

/// How often a move's row is written while its driver lives, at least.
const MOVE_HEARTBEAT: Duration = Duration::from_secs(10);

/// A move whose row has not changed for this long has lost its driver.
const STALE_MOVE_US: i64 = 60_000_000;

impl GroupRouter {
    /// The three groups of a move, each through its members (this node's
    /// own group too): a move's reads are its leader's, wherever it is.
    pub(super) fn move_groups(
        &self,
        view: &ClusterView,
        copy: &cat::CatalogCopy,
        tenant: &str,
        from: usize,
        to: usize,
    ) -> super::mover::MoveGroups {
        let handle = |g: usize| -> Arc<dyn Rsm> {
            let addrs: Vec<String> = copy
                .raft_addrs_of(g)
                .iter()
                .filter_map(|a| crate::rsm::replicator::raft::cluster::group_raft_addr(a, g).ok())
                .collect();
            // With no address and no place in the table yet, the handle made
            // below says that no node is known.
            if let (true, Some(group)) = (addrs.is_empty(), self.group_opt(g)) {
                return group;
            }
            let made = view.made.lock().unwrap_or_else(|e| e.into_inner());
            match made.get(&g) {
                // It knows who leads there, and who gives no answer.
                Some(h) if h.members() == addrs => h.clone(),
                _ => Arc::new(RemoteGroup::new(g, addrs, view.token.clone())),
            }
        };
        super::mover::MoveGroups {
            source: handle(from),
            target: handle(to),
            home: handle(self.default_group(tenant)),
        }
    }

    /// Moves whose driver is gone (it said why it stopped before the end, or
    /// their row stopped changing) are ended from the groups' own rows
    /// ([`super::mover::settle`]) by the node whose catalog group leads, and
    /// their row says how. How many it looked at.
    pub async fn supervise_moves(&self) -> usize {
        let Some(view) = self.cluster.clone() else {
            return 0;
        };
        let Some(local) = view.local_catalog.clone() else {
            return 0;
        };
        if !local.leads(cat::TENANT) || self.group(self.local_sub_cluster()).is_standby() {
            return 0;
        }
        // The rows as the catalog holds them, each with its version: an end is
        // written over the row it was judged by, never over a later one.
        let read = ClusterReq::Rows { since: 0 };
        let Ok(ClusterOut::Rows(out)) = local.cluster(ctx(), read).await else {
            return 0;
        };
        let mut copy = CatalogCopy::default();
        copy.apply(&out.rows);
        let now = wall_us();
        let stale = view
            .stale_move_us
            .load(std::sync::atomic::Ordering::Relaxed);
        let mut looked = 0;
        for r in &out.rows {
            let id = r.key.strip_prefix("move/");
            // Nobody drives it: its driver said why it stopped before the end,
            // or its row stopped changing. One that is taken back is ended by
            // the take-back: its target is lost, and has no answer to wait for.
            let m = match id.and_then(|id| copy.moves.get(id)) {
                Some(m) if copy.take_backs.contains_key(&m.id) => continue,
                Some(m) if !m.ended() && (m.error.is_some() || now - m.updated_us > stale) => m,
                _ => continue,
            };
            looked += 1;
            let groups = self.move_groups(&view, &copy, &m.tenant, m.from, m.to);
            let spec = crate::rsm::moving::MoveSpec {
                id: m.id.clone(),
                tenant: m.tenant.clone(),
                namespace: m.namespace.clone(),
                from: m.from,
                to: m.to,
                version: 0,
            };
            let out = super::mover::settle(&groups, &spec, 2_000).await;
            let mut row = m.clone();
            match out {
                Ok(super::mover::Settled::Moved) => {
                    row.step = "keeping".into();
                    row.keep_until_us =
                        Some(now + crate::rsm::moving::keep_seconds() as i64 * 1_000_000);
                    row.error = Some(
                        "driver_stopped: the node that ran the move stopped after the give-away; \
                         the catalog finished it"
                            .into(),
                    );
                }
                Ok(super::mover::Settled::CalledOff) => {
                    row.step = "calledOff".into();
                    row.error = Some(match &m.error {
                        Some(e) => format!(
                            "{e}; the catalog then called it off: nothing changed for clients"
                        ),
                        None => "driver_stopped: the node that ran the move stopped before the \
                                 give-away; nothing changed for clients"
                            .into(),
                    });
                }
                // The copy still goes, a chunk at a time: the next look goes on.
                Ok(super::mover::Settled::Pending) => continue,
                Err(e) => {
                    tracing::warn!(target: "rsm", move_id = %m.id, code = %e.code, error = %e.message, "moves: a move whose driver stopped could not be settled; again in 5 seconds");
                    continue;
                }
            }
            row.steps.push(StepAt {
                step: row.step.clone(),
                at_us: now,
            });
            row.updated_us = now;
            // The new home first, as the driver does; not stored: the next
            // look settles the move the same way.
            let held = async {
                if m.home && row.step == "keeping" {
                    put_home(&view, &*groups.target, &m.tenant, m.to).await?;
                }
                put_move(&view, &row, r.version).await
            };
            if let Err(e) = held.await {
                tracing::warn!(target: "rsm", move_id = %m.id, step = %row.step, error = %e, "moves: how a move whose driver stopped ended could not be recorded; again in 5 seconds");
                continue;
            }
            self.catalogs.forget(&m.tenant);
        }
        looked
    }
}

#[cfg(test)]
mod whole_cluster_tests {
    use super::*;

    /// The router reads a tenant's home off the copy's home index, with no
    /// lock: each write of the copy that changes a home must swap a new index
    /// in, or the router routes by a home the catalog no longer gives (or misses
    /// a new one). The row `default-home` of an older release changes nothing.
    #[test]
    fn the_home_index_follows_every_write_of_the_copy() {
        let mut copy = two_sub_clusters();
        copy.subs.insert(
            0,
            cat::SubClusterRow {
                id: 0,
                state: SubState::Active,
                created_us: 1,
                retired_us: None,
            },
        );
        let cell = CopyCell::new(copy);
        let ix = |c: &CopyCell| {
            let i = c.homes.load();
            (i.listed, i.homes.get("acme").copied())
        };
        assert_eq!(ix(&cell), (true, None));
        let before = cell.homes.load_full();
        cell.write().unwrap_or_else(|e| e.into_inner()).default_home = 1;
        assert_eq!(cell.homes.load_full(), before, "no home is read off it");
        cell.write()
            .unwrap_or_else(|e| e.into_inner())
            .homes
            .insert(
                "acme".into(),
                cat::HomeRow {
                    tenant: "acme".into(),
                    sub_cluster: 0,
                    version: 3,
                    updated_us: 0,
                },
            );
        let seen = (true, Some((0, 3)));
        assert_eq!(ix(&cell), seen, "a new home row is seen");
        cell.write()
            .unwrap_or_else(|e| e.into_inner())
            .homes
            .clear();
        assert_eq!(ix(&cell), (true, None), "a home row gone is gone");
        let nothing = CopyCell::new(CatalogCopy::default());
        assert_eq!(ix(&nothing), (false, None), "no copy yet: no home is known");
    }

    /// The router looks for a tenant without a home row where every
    /// sub-cluster's own log has it, also when a row `default-home` of an older
    /// release names another sub-cluster. Until 2026-12-30 it went by that row.
    #[test]
    fn a_tenant_without_a_home_row_lives_where_every_log_has_it() {
        let me = two_sub_clusters().nodes[&cat::gid(1, 1)].clone();
        let view = ClusterView::new(me, Vec::new(), None, std::env::temp_dir(), None);
        assert_eq!(view.home_of("acme"), None, "no copy yet: no home is known");
        let sub = json!({"id": 0, "state": "active", "createdUs": 1});
        let old = json!({"subCluster": 1});
        let rows = [(cat::sub_key(0), sub), (cat::DEFAULT_HOME_KEY.into(), old)];
        let rows = rows.map(|(key, value)| cat::CatalogRow {
            key,
            value,
            version: 1,
        });
        view.take_in(&rows, true);
        assert_eq!(view.copy().default_home, 1);
        for n in [0, 1] {
            let log = super::super::group_place(n, 1, &Arc::default());
            let home = (log.default_group("acme"), 0);
            assert_eq!(view.home_of("acme"), Some(home), "sub-cluster {n}'s log");
        }
    }

    fn two_sub_clusters() -> CatalogCopy {
        let mut c = CatalogCopy::default();
        for (sc, id) in [(0usize, 1u64), (0, 2), (1, 1), (1, 2)] {
            c.nodes.insert(
                cat::gid(sc, id),
                NodeRow {
                    id,
                    name: format!("sc{sc}-node-{id}"),
                    sub_cluster: sc,
                    raft: format!("127.0.0.1:{}", 17_750 + 3 * sc as u64 + id),
                    http: format!("127.0.0.1:{}", 17_650 + 3 * sc as u64 + id),
                    kafka: None,
                    zone: None,
                    catalog_member: sc == 0,
                },
            );
        }
        c
    }

    fn samples(hosts: &[&str], missing: &[u64]) -> Result<ApiOut, RsmError> {
        Ok(ApiOut::json(
            200,
            json!({
                "timeRange": {"from": "a", "to": "b"}, "bucketMinutes": 1,
                "replicas": hosts.iter().map(|h| json!({"hostname": h, "timeSeries": []})).collect::<Vec<_>>(),
                "replicaCount": hosts.len(), "pointCount": hosts.len() * 10, "nodesMissing": missing,
            })
            .to_string(),
        ))
    }

    fn merged(parts: Parts) -> Result<ApiOut, RsmError> {
        merge_samples(parts, &two_sub_clusters(), &ByteBudget::new("t", 32 << 20))
    }

    /// Every sub-cluster's nodes' samples in one answer: the replicas put
    /// together; a node that did not answer, and every node of a
    /// sub-cluster that did not, by name (ids repeat across sub-clusters);
    /// a query refused is refused.
    #[test]
    fn every_sub_clusters_samples_are_one_answer() {
        let v = |out: ApiOut| serde_json::from_str::<Value>(&out.body).unwrap();
        let o = v(merged(vec![
            (0, samples(&["sc0-node-1"], &[2])),
            (1, samples(&["sc1-node-1", "sc1-node-2"], &[])),
        ])
        .unwrap());
        let hosts: Vec<&str> = o["replicas"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| r["hostname"].as_str().unwrap())
            .collect();
        assert_eq!(hosts, ["sc0-node-1", "sc1-node-1", "sc1-node-2"]);
        assert_eq!(o["replicaCount"], 3);
        assert_eq!(o["pointCount"], 30);
        assert_eq!(o["nodesMissing"], json!(["sc0-node-2"]));
        let none = Err(RsmError::NoLeader);
        let o = v(merged(vec![
            (0, samples(&["sc0-node-1", "sc0-node-2"], &[])),
            (1, none),
        ])
        .unwrap());
        assert_eq!(o["replicaCount"], 2);
        assert_eq!(o["nodesMissing"], json!(["sc1-node-1", "sc1-node-2"]));
        let refused = ApiOut::json(500, json!({"error": "from is after to"}).to_string());
        let out = merged(vec![(0, Ok(refused)), (1, samples(&[], &[]))]);
        assert_eq!(out.unwrap().status, 500);
    }

    /// A read that no sub-cluster can make says why, and what to do. Until
    /// 2026-12-30 it answered 200, with every node missing.
    #[test]
    fn a_refusal_of_every_sub_cluster_is_the_answer() {
        let large = || {
            Err(RsmError::Rejected {
                code: "read_too_large".into(),
                message: "ask for a shorter time".into(),
            })
        };
        let full = || Err(RsmError::Overloaded { retry_after_s: 1 });
        let down = || Err(RsmError::NoLeader);
        for parts in [
            vec![(0, large()), (1, full())],
            vec![(0, full()), (1, large())],
            vec![(0, down()), (1, large())],
        ] {
            let said = merged(parts);
            let is_that =
                matches!(&said, Err(RsmError::Rejected { code, .. }) if code == "read_too_large");
            assert!(is_that, "{said:?}");
        }
        let said = merged(vec![(0, down()), (1, full())]);
        assert!(matches!(said, Err(RsmError::Overloaded { .. })), "{said:?}");
        // One that has an answer: the nodes of the others are missing.
        for part in [large(), full(), down(), Ok(ApiOut::json(200, "[1"))] {
            let out = merged(vec![(0, part), (1, samples(&["sc1-node-1"], &[2]))]);
            let out: Value = serde_json::from_str(&out.unwrap().body).unwrap();
            assert_eq!(out["replicaCount"], 1, "{out}");
            let missing = json!(["sc0-node-1", "sc0-node-2", "sc1-node-2"]);
            assert_eq!(out["nodesMissing"], missing, "{out}");
        }
        // None has one, and none says why.
        let out = merged(vec![(0, down()), (1, down())]).unwrap();
        let out: Value = serde_json::from_str(&out.body).unwrap();
        assert_eq!(out["replicas"], json!([]));
        assert_eq!(out["nodesMissing"].as_array().map(Vec::len), Some(4));
    }

    /// A sub-cluster none of whose nodes answered is scored as down: its
    /// nodes, unreachable, and no leader.
    #[test]
    fn a_silent_sub_cluster_is_scored_as_down() {
        let p = unanswered_part(&two_sub_clusters(), 1);
        assert_eq!(p.members["voters"], 2);
        assert_eq!(p.members["leaderId"], Value::Null);
        let names: Vec<&str> = p.members["members"]
            .as_array()
            .unwrap()
            .iter()
            .map(|m| m["hostname"].as_str().unwrap())
            .collect();
        assert_eq!(names, ["sc1-node-1", "sc1-node-2"]);
        assert!(p.members["members"]
            .as_array()
            .unwrap()
            .iter()
            .all(|m| m["reachable"] == false));
        assert!(!p.queues_exact);
        let (inp, _) = crate::health_score::inputs_of(&[(Some(1), p)], &|_, _| true);
        let (checks, _) = crate::health_score::checks(&inp);
        assert!(
            checks.iter().any(|c| c.check == "voters" && c.score == 0.0),
            "{checks:?}"
        );
    }
}

/// The catalog copy behind its lock, with what the router reads on nearly
/// every request kept beside it as a snapshot swapped whole: each tenant's
/// home row, and which sub-clusters there are ([`HomeIndex`]). Every write goes
/// through [`CopyCell::write`], whose guard swaps a new index in when the write
/// changed it, before it lets the lock go.
struct CopyCell {
    lock: RwLock<CatalogCopy>,
    homes: arc_swap::ArcSwap<HomeIndex>,
}

/// The homes of a catalog copy: `tenant -> (sub-cluster, version)` for each
/// `homes` row, and whether the copy lists a sub-cluster. One of the catalog
/// does, that of the node that holds it: a copy that lists none has nothing yet,
/// and says nothing of a tenant without a row either. And its sub-clusters, each
/// with whether it is retired: one that is not is there only when a call can be
/// sent to it ([`CatalogCopy::subs_to_ask`]).
#[derive(Debug, Default, PartialEq)]
struct HomeIndex {
    homes: std::collections::HashMap<String, (usize, u64)>,
    listed: bool,
    retired: std::collections::BTreeMap<usize, bool>,
}

impl HomeIndex {
    fn of(copy: &CatalogCopy) -> HomeIndex {
        let to_ask = copy.subs_to_ask();
        HomeIndex {
            homes: copy
                .homes
                .iter()
                .map(|(t, h)| (t.clone(), (h.sub_cluster, h.version)))
                .collect(),
            listed: !copy.subs.is_empty(),
            retired: copy
                .subs
                .iter()
                .map(|(n, s)| (*n, s.state == SubState::Retired))
                .filter(|(n, retired)| *retired || to_ask.contains(n))
                .collect(),
        }
    }
}

impl CopyCell {
    fn new(copy: CatalogCopy) -> CopyCell {
        CopyCell {
            homes: arc_swap::ArcSwap::from_pointee(HomeIndex::of(&copy)),
            lock: RwLock::new(copy),
        }
    }

    fn read(&self) -> std::sync::LockResult<std::sync::RwLockReadGuard<'_, CatalogCopy>> {
        self.lock.read()
    }

    fn write(&self) -> std::sync::LockResult<CopyWrite<'_>> {
        match self.lock.write() {
            Ok(guard) => Ok(CopyWrite { guard, cell: self }),
            Err(e) => Err(std::sync::PoisonError::new(CopyWrite {
                guard: e.into_inner(),
                cell: self,
            })),
        }
    }
}

/// A write to the catalog copy: on drop, still under the lock (so writers
/// swap in order), it swaps in the copy's new [`HomeIndex`] if the write
/// changed it.
struct CopyWrite<'a> {
    guard: std::sync::RwLockWriteGuard<'a, CatalogCopy>,
    cell: &'a CopyCell,
}

impl std::ops::Deref for CopyWrite<'_> {
    type Target = CatalogCopy;
    fn deref(&self) -> &CatalogCopy {
        &self.guard
    }
}

impl std::ops::DerefMut for CopyWrite<'_> {
    fn deref_mut(&mut self) -> &mut CatalogCopy {
        &mut self.guard
    }
}

impl Drop for CopyWrite<'_> {
    fn drop(&mut self) {
        let next = HomeIndex::of(&self.guard);
        if **self.cell.homes.load() != next {
            self.cell.homes.store(Arc::new(next));
        }
    }
}
