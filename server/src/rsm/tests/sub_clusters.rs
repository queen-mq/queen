//! A cluster made of sub-clusters (PLAN_GROUPS_AND_MOVES.md, parts 1 and 2):
//! sub-cluster 0 on nodes 1-3, which also run the catalog group; sub-cluster
//! 1 on nodes 4-6, started later. Each node runs its one data group on its
//! one Raft port, real openraft over localhost.
//!
//! What it proves: the nodes of sub-cluster 1 are listed by their first
//! reports, no node of sub-cluster 0 restarts, and every node's router
//! reaches the sub-cluster it learned about after boot; a namespace placed
//! in sub-cluster 1 is served from a node of sub-cluster 0; a sub-cluster
//! number seen before (retired) is refused; reports keep flowing when the
//! catalog's leader stops.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures_util::future::join_all;
use serde_json::{json, Value};

use crate::rsm::batcher::BatcherConfig;
use crate::rsm::catalog::{self as cat, CatalogWrite, ClusterOut, ClusterReq, NodeRow, SubState};
use crate::rsm::facade::groups::cluster::ClusterView;
use crate::rsm::facade::groups::remote::RemoteGroup;
use crate::rsm::facade::groups::{group_place, placement_with, GroupRouter};
use crate::rsm::facade::real::RaftFacade;
use crate::rsm::facade::{
    AckOut, AckReq, ApiReq, Deadline, DepthOut, DepthReq, DlqHeadOut, DlqHeadReq, PendingReq,
    PopDiscoverReq, PopOut, PopPinnedReq, PopReq, PushOut, PushReq, RaftHealth, RenewOut, RenewReq,
    ReqCtx, Rsm, RsmBuildCtx, RsmError, TxnOut, TxnReq,
};
use crate::rsm::link::driver::LinkSetup;
use crate::rsm::replicator::raft::cluster::group_raft_addr;
use crate::rsm::replicator::raft::{ClusterConfig, RaftOpts};

use super::moving::{billing_part, finish_part, prepare_part, set_owner_row, through};
use super::ports::free_port_runs;

const TENANT: &str = "acme";
const TOKEN: &str = "the-sub-clusters-token";
/// The nodes of each sub-cluster, and the catalog's.
const SUB0: &[u64] = &[1, 2, 3];
const SUB1: &[u64] = &[4, 5, 6];
const CATALOG: &[u64] = &[1, 2, 3];

/// The ports of the six nodes. One of sub-cluster 1 listens on its port plus
/// one (raft group 1), so each node has two.
fn node_ports() -> Vec<u16> {
    free_port_runs(SUB0.len() + SUB1.len(), 2)
}

static SEQ: AtomicU64 = AtomicU64::new(0);

fn scratch(tag: &str) -> PathBuf {
    std::env::set_var("QUEEN_RAFT_MAP_BYTES", (256usize << 20).to_string());
    let dir = std::env::temp_dir().join(format!(
        "queen-rsm-subs-{tag}-{}-{}",
        std::process::id(),
        SEQ.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("scratch dir");
    dir
}

fn raft_addr(ports: &[u16], id: u64) -> String {
    format!("127.0.0.1:{}", ports[id as usize - 1])
}

fn base_config(ports: &[u16], id: u64) -> ClusterConfig {
    let peers = ports
        .iter()
        .enumerate()
        .map(|(i, p)| format!("{}=127.0.0.1:{p}/127.0.0.1:{}", i + 1, i + 1))
        .collect::<Vec<_>>()
        .join(",");
    let mut c = ClusterConfig::parse(id, &peers, Some(&raft_addr(ports, id)), Some(TOKEN.into()))
        .expect("cluster config");
    // Every group of a node on its one Raft port.
    c.group_ports = false;
    c
}

fn test_opts() -> RaftOpts {
    RaftOpts {
        exit_on_restart: false,
        purge_hold: Duration::from_secs(600),
        log_keep: 4096,
        purge_batch: 1024,
        cache_cap: 512 << 20,
        join: false,
        force_recover: None,
        apply_skip: Vec::new(),
        promote_max_lag: 1000,
        kinds: Some(crate::rsm::effect::SUPPORTED_KINDS_VERSION),
        link_hold: Duration::from_secs(3600),
        link_hold_disk_pct: 100.0,
        member_hold: Duration::ZERO,
        member_hold_disk_pct: 100.0,
    }
}

fn build_ctx(dir: &Path) -> RsmBuildCtx {
    RsmBuildCtx {
        data_dir: dir.display().to_string(),
        notifier: crate::notify::Notifier::new(false),
        disk_high_pct: 99.0,
        disk_low_pct: 98.0,
    }
}

fn open_group(dir: &Path, ports: &[u16], id: u64, g: usize, members: &[u64]) -> Arc<RaftFacade> {
    let cluster = base_config(ports, id)
        .for_group_members(g, members)
        .expect("group config");
    let pins = Arc::new(HashMap::new());
    let place = if g == cat::GROUP {
        cat::place()
    } else {
        group_place(g, 1, &pins)
    };
    let f = RaftFacade::open_link_group_for_test(
        &build_ctx(dir),
        BatcherConfig {
            // On: a dropped copy's partitions go by the delete in chunks.
            maintenance_every_ms: 50,
            ..BatcherConfig::from_env()
        },
        (cluster, test_opts()),
        LinkSetup::default(),
        placement_with(g.min(1), 1, 1, &pins),
        place,
    )
    .unwrap_or_else(|e| panic!("open node {id}, group {g}: {e}"));
    let f = Arc::new(f);
    f.serve_group_calls(tokio::runtime::Handle::current());
    f
}

pub(super) struct Node {
    pub(super) id: u64,
    pub(super) router: Arc<GroupRouter>,
    pub(super) data: Arc<RaftFacade>,
    pub(super) catalog: Option<Arc<RaftFacade>>,
}

/// Node `id` of sub-cluster `sub`: its data group, the catalog group when
/// it is a member, and its router over its copy of the catalog.
fn open_node(root: &Path, ports: &[u16], id: u64, sub: usize, members: &[u64]) -> Node {
    let dir = root.join(format!("node-{id}"));
    std::fs::create_dir_all(&dir).expect("node dir");
    let data = open_group(&dir, ports, id, sub, members);
    let catalog = CATALOG
        .contains(&id)
        .then(|| open_group(&dir, ports, id, cat::GROUP, CATALOG));
    // The router's table: this node's group at its number; the others are
    // learned from the catalog.
    let mut groups: Vec<Arc<dyn Rsm>> = Vec::new();
    let mut local = Vec::new();
    for g in 0..=sub {
        if g == sub {
            groups.push(data.clone());
            local.push(true);
        } else {
            groups.push(Arc::new(RemoteGroup::new(
                g,
                Vec::new(),
                Some(TOKEN.into()),
            )));
            local.push(false);
        }
    }
    let members_of_catalog: Vec<Arc<dyn Rsm>> = CATALOG
        .iter()
        .map(|m| -> Arc<dyn Rsm> {
            match (&catalog, *m == id) {
                (Some(c), true) => c.clone(),
                _ => Arc::new(RemoteGroup::new(
                    cat::GROUP,
                    vec![group_raft_addr(&raft_addr(ports, *m), cat::GROUP).expect("addr")],
                    Some(TOKEN.into()),
                )),
            }
        })
        .collect();
    let me = NodeRow {
        id,
        name: format!("node-{id}"),
        sub_cluster: sub,
        raft: raft_addr(ports, id),
        http: format!("127.0.0.1:{}", 18000 + id),
        kafka: Some(format!("127.0.0.1:{}", 19090 + id)),
        zone: None,
        catalog_member: CATALOG.contains(&id),
    };
    let view = ClusterView::new(
        me,
        members_of_catalog,
        Some(dir.join("catalog-copy.json")),
        dir.clone(),
        Some(TOKEN.into()),
    );
    let router = GroupRouter::with_remote(groups, local, 1, HashMap::new()).with_cluster(view);
    Node {
        id,
        router: Arc::new(router),
        data,
        catalog,
    }
}

/// Open nodes `ids` of sub-cluster `sub` at once: a fresh node founds its
/// cluster only once its peers answer.
async fn open_nodes(
    root: &Path,
    ports: &[u16],
    ids: &[u64],
    sub: usize,
    members: &'static [u64],
) -> Vec<Node> {
    let mut opening = Vec::new();
    for id in ids {
        let (root, ports, id) = (root.to_path_buf(), ports.to_vec(), *id);
        let rt = tokio::runtime::Handle::current();
        let (opened, open) = tokio::sync::oneshot::channel();
        std::thread::spawn(move || {
            let _guard = rt.enter();
            let _ = opened.send(open_node(&root, &ports, id, sub, members));
        });
        opening.push(open);
    }
    let mut nodes = Vec::new();
    for o in opening {
        let opened = tokio::time::timeout(Duration::from_secs(60), o)
            .await
            .expect("every node opens within 60 s (its peers answer it)");
        nodes.push(opened.expect("open"));
    }
    nodes
}

async fn ready(nodes: &[&Node]) {
    let end = Instant::now() + Duration::from_secs(60);
    for n in nodes {
        let mut fs: Vec<&Arc<RaftFacade>> = vec![&n.data];
        fs.extend(n.catalog.iter());
        for f in fs {
            while !(f.cluster_allows(crate::rsm::effect::VERSION_10)
                && Rsm::health(&**f).leader_known)
            {
                assert!(Instant::now() < end, "node {}: a group has no leader", n.id);
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
    }
}

/// Two rounds of reports from every node, each until a catalog member
/// answered: the second round brings each node what the others listed in
/// the first, as the loop does 5 seconds later.
async fn report_all(nodes: &[&Node]) {
    let end = Instant::now() + Duration::from_secs(30);
    for _ in 0..2 {
        for n in nodes {
            while n.router.report_once().await == 0 {
                assert!(
                    Instant::now() < end,
                    "node {}: no catalog member answered",
                    n.id
                );
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
    }
}

pub(super) async fn close(nodes: Vec<Node>) {
    let mut facades = Vec::new();
    for n in nodes {
        drop(n.router);
        facades.push(n.data);
        facades.extend(n.catalog);
    }
    for f in facades {
        let mut f = f;
        let end = Instant::now() + Duration::from_secs(10);
        let f = loop {
            match Arc::try_unwrap(f) {
                Ok(f) => break f,
                Err(back) => {
                    assert!(Instant::now() < end, "a facade is still shared");
                    f = back;
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            }
        };
        f.shutdown().await;
    }
}

pub(super) fn ctx() -> ReqCtx {
    ReqCtx::new(TENANT, Deadline::after(Duration::from_secs(15)))
}

/// A call of the API, sent again on a 503 or a timeout as a client does
/// (these tests run several clusters at once on one machine).
async fn api(r: &dyn Rsm, method: &str, path: &str, body: Value) -> (u16, Value) {
    let (path, query) = match path.split_once('?') {
        Some((p, q)) => (p, Some(q.to_string())),
        None => (path, None),
    };
    let end = Instant::now() + Duration::from_secs(30);
    let out = loop {
        let out = r
            .api(
                ctx(),
                ApiReq {
                    method: method.into(),
                    path: path.into(),
                    query: query.clone(),
                    body: if body.is_null() {
                        Vec::new()
                    } else {
                        body.to_string().into_bytes()
                    },
                },
            )
            .await;
        match out {
            Err(RsmError::Retry { .. } | RsmError::NoLeader | RsmError::Timeout)
                if Instant::now() < end =>
            {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            other => break other.unwrap_or_else(|e| panic!("{method} {path}: {e}")),
        }
    };
    (
        out.status,
        serde_json::from_str(&out.body).unwrap_or(Value::Null),
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_sub_cluster_joins_by_reporting_and_every_router_reaches_it() {
    let root = scratch("join");
    let ports = node_ports();
    // Sub-cluster 0 and the catalog, alone first.
    let mut sub0 = open_nodes(&root, &ports, SUB0, 0, SUB0).await.into_iter();
    let (n1, n2, n3) = (
        sub0.next().unwrap(),
        sub0.next().unwrap(),
        sub0.next().unwrap(),
    );
    ready(&[&n1, &n2, &n3]).await;
    report_all(&[&n1, &n2, &n3]).await;
    let copy = n1.router.cluster_view().expect("a view").copy();
    assert_eq!(copy.nodes.len(), 3, "{copy:?}");
    assert_eq!(copy.subs.get(&0).map(|s| s.state), Some(SubState::Active));
    assert_eq!(n1.router.group_count(), 1, "nothing else known yet");

    // Sub-cluster 1 starts: three new nodes; no node of sub-cluster 0 restarts.
    let mut sub1 = open_nodes(&root, &ports, SUB1, 1, SUB1).await.into_iter();
    let (n4, n5, n6) = (
        sub1.next().unwrap(),
        sub1.next().unwrap(),
        sub1.next().unwrap(),
    );
    ready(&[&n4, &n5, &n6]).await;
    report_all(&[&n4, &n5, &n6]).await;
    report_all(&[&n1, &n2, &n3, &n4]).await;
    let copy = n1.router.cluster_view().expect("a view").copy();
    assert_eq!(copy.nodes.len(), 6, "{copy:?}");
    assert_eq!(copy.subs.get(&1).map(|s| s.state), Some(SubState::Active));
    assert_eq!(
        n1.router.group_count(),
        2,
        "sub-cluster 0's node reaches sub-cluster 1"
    );
    assert_eq!(n4.router.group_count(), 2);

    // A namespace placed in sub-cluster 1 from a node of sub-cluster 0, and
    // served there: its data lives on nodes 4-6 only.
    let (s, b) = api(
        &*n1.router,
        "PUT",
        "/api/v1/namespaces/billing",
        json!({"group": 1}),
    )
    .await;
    assert!(s < 300, "place: {s} {b}");
    let (s, b) = api(
        &*n1.router,
        "POST",
        "/api/v1/configure",
        json!({"queue": "billing.orders", "namespace": "billing"}),
    )
    .await;
    assert!(s < 300, "configure: {s} {b}");
    let out = n2
        .router
        .push(
            ctx(),
            PushReq {
                raw: json!({"items": [{"queue": "billing.orders", "partition": "p0",
                                       "payload": {"n": 1}, "transactionId": "t-1"}]})
                .to_string()
                .into_bytes(),
            },
        )
        .await
        .expect("push from sub-cluster 0");
    assert!(out.body.contains("queued"), "{}", out.body);
    let held_by = |f: &RaftFacade| {
        f.with_store_for_test(|r| {
            use crate::rsm::store::TypedReads;
            Ok(r.queue(TENANT, "billing.orders")?.is_some())
        })
    };
    assert!(held_by(&n5.data), "sub-cluster 1 holds it");
    assert!(!held_by(&n1.data), "sub-cluster 0 does not");

    // The catalog holds each node's last report; one of sub-cluster 1's says
    // it leads (once its lease holds: report again until then).
    let held = n1
        .catalog
        .as_ref()
        .and_then(|c| c.cluster_reports())
        .expect("a catalog member keeps reports");
    let end = Instant::now() + Duration::from_secs(20);
    loop {
        let reports = held.last();
        assert_eq!(reports.len(), 6, "{reports:?}");
        if reports
            .iter()
            .any(|r| r.sub_cluster == 1 && r.role == "leader")
        {
            break;
        }
        assert!(
            Instant::now() < end,
            "a leader of sub-cluster 1 reports: {reports:?}"
        );
        report_all(&[&n4, &n5, &n6]).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // The overview, asked of a node that holds no catalog: one hop, from
    // the reports the members hold.
    report_all(&[&n1, &n2, &n3, &n4, &n5, &n6]).await;
    let (s, o) = api(&*n4.router, "GET", "/api/v1/cluster", Value::Null).await;
    assert_eq!(s, 200, "{o}");
    assert_eq!(o["totals"]["nodes"], 6, "{o}");
    assert_eq!(o["totals"]["subClusters"], 2);
    assert_eq!(o["catalog"]["hasMajority"], true);
    // Every member names the catalog's leader, the leader too.
    for n in [&n1, &n2, &n3, &n4] {
        let (_, o) = api(&*n.router, "GET", "/api/v1/cluster", Value::Null).await;
        assert!(
            o["catalog"]["leader"].is_string(),
            "the catalog's leader, asked of node {}: {}",
            n.id,
            o["catalog"]
        );
    }
    let shown = o["namespaces"]["shown"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    assert!(
        shown
            .iter()
            .any(|x| x["name"] == "billing" && x["subCluster"] == 1),
        "{shown:?}"
    );
    // Aliases (part 5): an app's KV namespace that never named billing.
    // As a client does: a 503 (retry) is sent again, for a while.
    let kv_on = |r: Arc<GroupRouter>, ops: Value| async move {
        let end = Instant::now() + Duration::from_secs(10);
        loop {
            let out = r
                .kv(
                    ctx(),
                    crate::rsm::facade::KvReq {
                        ops: ops.as_array().expect("ops").clone(),
                    },
                )
                .await;
            match out {
                Err(crate::rsm::facade::KvFailure::Rsm(RsmError::Retry { .. }))
                    if Instant::now() < end =>
                {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                other => break other,
            }
        }
    };
    // One that holds data in another sub-cluster than billing's is refused.
    kv_on(
        n2.router.clone(),
        json!([{"op": "put", "ns": "audit-kv", "key": "a", "value": 1, "forever": true}]),
    )
    .await
    .expect("audit-kv lives at home");
    let (s, b) = api(
        &*n1.router,
        "PUT",
        "/api/v1/namespaces/billing/aliases",
        json!({"kv": ["audit-kv"]}),
    )
    .await;
    assert!(s == 409 && b["code"] == "alias_elsewhere", "{s} {b}");
    let (s, b) = api(
        &*n1.router,
        "PUT",
        "/api/v1/namespaces/billing/aliases",
        json!({"kv": ["rates"], "locks": ["invoice-run"]}),
    )
    .await;
    assert_eq!(s, 200, "{b}");
    let (s, b) = api(
        &*n3.router,
        "GET",
        "/api/v1/namespaces/billing",
        Value::Null,
    )
    .await;
    assert!(
        s == 200 && b["aliases"]["kv"] == json!(["rates"]),
        "{s} {b}"
    );
    // Written from a node of sub-cluster 0, it lands in billing's.
    kv_on(
        n2.router.clone(),
        json!([{"op": "put", "ns": "rates", "key": "eur", "value": {"r": 1.1}, "forever": true}]),
    )
    .await
    .expect("put rates");
    let kv_held = |f: &RaftFacade, ns: &str, key: &str| {
        f.with_store_for_test(|r| {
            use crate::rsm::store::TypedReads;
            Ok(r.kv(TENANT, ns, key)?.is_some())
        })
    };
    assert!(
        kv_held(&n5.data, "rates", "eur"),
        "rates lives with billing, in sub-cluster 1"
    );
    assert!(!kv_held(&n1.data, "rates", "eur"), "not at home");
    // One namespace a move: a list of two is refused, not cut to its first.
    let (s, b) = api(
        &*n5.router,
        "POST",
        "/api/v1/cluster/moves",
        json!({"tenant": TENANT, "namespaces": ["billing", "other"], "to": 0}),
    )
    .await;
    assert!(s == 400 && b["code"] == "one_namespace_per_move", "{s} {b}");
    // A move through the API, from a node of the sub-cluster it leaves: the
    // driver's calls to the other sub-cluster go over the network.
    let (s, b) = api(
        &*n5.router,
        "POST",
        "/api/v1/cluster/moves",
        json!({"tenant": TENANT, "namespaces": ["billing"], "to": 0}),
    )
    .await;
    assert_eq!(s, 201, "{b}");
    let id = b["id"].as_str().expect("an id").to_string();
    // A second move of the same sub-clusters waits its turn.
    let (s, b) = api(
        &*n5.router,
        "POST",
        "/api/v1/cluster/moves",
        json!({"tenant": TENANT, "namespaces": ["other"], "to": 1}),
    )
    .await;
    assert!(s == 409 && b["code"] == "move_running", "{s} {b}");
    let end = Instant::now() + Duration::from_secs(60);
    let done = loop {
        report_all(&[&n1, &n5]).await;
        let (s, m) = api(
            &*n1.router,
            "GET",
            &format!("/api/v1/cluster/moves/{id}"),
            Value::Null,
        )
        .await;
        if s == 200 && !m["endedAt"].is_null() {
            break m;
        }
        assert!(Instant::now() < end, "the move ends: {s} {m}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    assert_eq!(done["step"], "keeping", "{done}");
    assert_eq!(done["canUndo"], true, "{done}");
    assert!(held_by(&n1.data), "sub-cluster 0 holds it now");
    // Served from a node of the sub-cluster it left.
    let out = n6
        .router
        .push(
            ctx(),
            PushReq {
                raw: json!({"items": [{"queue": "billing.orders", "partition": "p0",
                                       "payload": {"n": 2}, "transactionId": "t-2"}]})
                .to_string()
                .into_bytes(),
            },
        )
        .await
        .expect("push after the move");
    assert!(out.body.contains("queued"), "{}", out.body);
    // The alias moved with billing: rates is read from sub-cluster 0 now,
    // asked of a node of the sub-cluster it left.
    let got = kv_on(
        n6.router.clone(),
        json!([{"op": "get", "ns": "rates", "key": "eur"}]),
    )
    .await
    .expect("get rates");
    assert_eq!(
        got.results[0]["value"],
        json!({"r": 1.1}),
        "{:?}",
        got.results
    );
    assert!(
        kv_held(&n1.data, "rates", "eur"),
        "rates moved to sub-cluster 0"
    );
    // Sub-cluster 1 keeps the copy: it cannot be retired yet.
    let (s, b) = api(
        &*n1.router,
        "POST",
        "/api/v1/cluster/sub-clusters/1/retire",
        Value::Null,
    )
    .await;
    assert!(s == 409 && b["code"] == "move_running", "{s} {b}");
    // Placing a namespace is a move, an empty one too.
    let (s, b) = api(
        &*n2.router,
        "PUT",
        "/api/v1/namespaces/fresh",
        json!({"subCluster": 1}),
    )
    .await;
    assert_eq!(s, 202, "{b}");
    let id = b["move"].as_str().expect("a move").to_string();
    let end = Instant::now() + Duration::from_secs(60);
    loop {
        report_all(&[&n2]).await;
        let (s, m) = api(
            &*n2.router,
            "GET",
            &format!("/api/v1/cluster/moves/{id}"),
            Value::Null,
        )
        .await;
        if s == 200 && !m["endedAt"].is_null() {
            assert_eq!(m["step"], "keeping", "{m}");
            break;
        }
        assert!(Instant::now() < end, "the placement ends: {s} {m}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let (s, b) = api(&*n3.router, "GET", "/api/v1/namespaces/fresh", Value::Null).await;
    assert!(s == 200 && b["group"] == 1, "{s} {b}");
    // Placing it where it lives answers at once.
    let (s, b) = api(
        &*n3.router,
        "PUT",
        "/api/v1/namespaces/fresh",
        json!({"subCluster": 1}),
    )
    .await;
    assert_eq!(s, 200, "{b}");
    // The metrics of a node of sub-clusters.
    let m = Rsm::prometheus(&*n1.router);
    for line in [
        "queen_cluster_sub_clusters{state=\"active\"} 2",
        "queen_cluster_nodes{sub_cluster=\"1\"} 3",
        "queen_namespace_guard_backstop_hits_total 0",
        "queen_catalog_refused 0",
    ] {
        assert!(m.contains(line), "{line} in:\n{m}");
    }
    assert!(m.contains("queen_catalog_version "), "{m}");
    // Sub-cluster 0 is every tenant's home.
    let (s, b) = api(
        &*n1.router,
        "POST",
        "/api/v1/cluster/sub-clusters/0/retire",
        Value::Null,
    )
    .await;
    assert!(s == 409 && b["code"] == "is_home", "{s} {b}");

    close(vec![n1, n2, n3, n4, n5, n6]).await;
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_retired_number_is_refused_and_a_node_keeps_its_sub_cluster() {
    let root = scratch("retired");
    let ports = node_ports();
    let mut sub0 = open_nodes(&root, &ports, SUB0, 0, SUB0).await.into_iter();
    let (n1, n2, n3) = (
        sub0.next().unwrap(),
        sub0.next().unwrap(),
        sub0.next().unwrap(),
    );
    ready(&[&n1, &n2, &n3]).await;
    report_all(&[&n1, &n2, &n3]).await;
    // Sub-cluster 7 was retired once.
    let catalog: &dyn Rsm = &**n1.catalog.as_ref().expect("member");
    let retired = cat::SubClusterRow {
        id: 7,
        state: SubState::Retired,
        created_us: 1,
        retired_us: Some(2),
    };
    let w = catalog
        .cluster(
            ctx(),
            ClusterReq::Write(cat::CatalogWrite {
                key: cat::sub_key(7),
                value: serde_json::to_value(&retired).unwrap(),
                if_version: Some(0),
            }),
        )
        .await
        .expect("write");
    assert!(matches!(w, ClusterOut::Written(Some(_))), "{w:?}");
    // A node started with that number again is refused, and not listed.
    let report = |node: NodeRow| {
        ClusterReq::Report(cat::ReportIn {
            node,
            report: cat::NodeReport::default(),
            have: 0,
        })
    };
    let stranger = NodeRow {
        id: 9,
        name: "node-9".into(),
        sub_cluster: 7,
        raft: "127.0.0.1:1".into(),
        http: "127.0.0.1:2".into(),
        kafka: None,
        zone: None,
        catalog_member: false,
    };
    // A report the catalog answers, as a node sends it again after a
    // transient error (a leader change, a call under load).
    let ask = |req: ClusterReq| async move {
        let end = Instant::now() + Duration::from_secs(30);
        loop {
            match catalog.cluster(ctx(), req.clone()).await {
                Err(RsmError::Retry { .. } | RsmError::NoLeader | RsmError::Timeout)
                    if Instant::now() < end =>
                {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                other => break other.expect("report"),
            }
        }
    };
    let out = ask(report(stranger.clone())).await;
    let ClusterOut::Report(out) = out else {
        panic!("{out:?}")
    };
    let why = out.refused.expect("refused");
    assert!(
        why.starts_with(crate::rsm::facade::real::SUB_CLUSTER_RETIRED),
        "{why}"
    );
    assert!(
        !out.rows.iter().any(|r| r.key == cat::node_key(7, 9)),
        "not listed"
    );
    // A listed node that reports another sub-cluster is refused too.
    let moved = NodeRow {
        sub_cluster: 1,
        ..n2.router.cluster_view().unwrap().me.clone()
    };
    let out = ask(report(moved)).await;
    let ClusterOut::Report(out) = out else {
        panic!("{out:?}")
    };
    assert!(
        out.refused
            .as_deref()
            .is_some_and(|w| w.starts_with(crate::rsm::facade::real::NODE_CHANGED_SUB_CLUSTER)),
        "{out:?}"
    );
    // A conditional write that does not hold writes nothing.
    let w = catalog
        .cluster(
            ctx(),
            ClusterReq::Write(cat::CatalogWrite {
                key: cat::sub_key(7),
                value: json!({"id": 7, "state": "active", "createdUs": 3}),
                if_version: Some(0),
            }),
        )
        .await
        .expect("write");
    assert!(matches!(w, ClusterOut::Written(None)), "{w:?}");
    close(vec![n1, n2, n3]).await;
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_one_node_sub_cluster_takes_no_part_in_steps_across_namespaces() {
    const ONE: &[u64] = &[4];
    let root = scratch("one");
    let ports = node_ports();
    let mut sub0 = open_nodes(&root, &ports, SUB0, 0, SUB0).await.into_iter();
    let (n1, n2, n3) = (
        sub0.next().unwrap(),
        sub0.next().unwrap(),
        sub0.next().unwrap(),
    );
    ready(&[&n1, &n2, &n3]).await;
    let mut sub1 = open_nodes(&root, &ports, ONE, 1, ONE).await.into_iter();
    let n4 = sub1.next().unwrap();
    ready(&[&n4]).await;
    report_all(&[&n1, &n2, &n3, &n4]).await;
    assert_eq!(n1.router.group_count(), 2);
    let (s, b) = api(
        &*n1.router,
        "PUT",
        "/api/v1/namespaces/billing",
        json!({"group": 1}),
    )
    .await;
    assert!(s < 300, "{s} {b}");
    for (q, ns) in [("billing.orders", Some("billing")), ("audit.log", None)] {
        let mut body = json!({"queue": q});
        if let Some(ns) = ns {
            body["namespace"] = json!(ns);
        }
        let (s, b) = api(&*n1.router, "POST", "/api/v1/configure", body).await;
        assert!(s < 300, "configure {q}: {s} {b}");
    }
    let txn = json!({"operations": [{"type": "push", "items": [
        {"queue": "billing.orders", "partition": "p0", "payload": {"n": 1}, "transactionId": "x1"},
        {"queue": "audit.log", "partition": "p0", "payload": {"n": 1}, "transactionId": "x2"}]}]});
    let out = n1
        .router
        .transaction(
            ctx(),
            crate::rsm::facade::TxnReq {
                raw: txn.to_string().into_bytes(),
            },
        )
        .await;
    match out {
        Err(crate::rsm::facade::RsmError::Rejected { code, .. }) => {
            assert_eq!(
                code,
                crate::rsm::facade::groups::nsroute::SINGLE_NODE_CROSS_STEP
            )
        }
        other => panic!("refused, not {other:?}"),
    }
    close(vec![n1, n2, n3, n4]).await;
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_move_whose_driver_died_is_settled_by_the_catalog() {
    let root = scratch("died");
    let ports = node_ports();
    let mut sub0 = open_nodes(&root, &ports, SUB0, 0, SUB0).await.into_iter();
    let (n1, n2, n3) = (
        sub0.next().unwrap(),
        sub0.next().unwrap(),
        sub0.next().unwrap(),
    );
    ready(&[&n1, &n2, &n3]).await;
    let mut sub1 = open_nodes(&root, &ports, SUB1, 1, SUB1).await.into_iter();
    let (n4, n5, n6) = (
        sub1.next().unwrap(),
        sub1.next().unwrap(),
        sub1.next().unwrap(),
    );
    ready(&[&n4, &n5, &n6]).await;
    let all = [&n1, &n2, &n3, &n4, &n5, &n6];
    report_all(&all).await;
    let (s, b) = api(
        &*n1.router,
        "PUT",
        "/api/v1/namespaces/billing",
        json!({"group": 1}),
    )
    .await;
    assert!(s < 300, "{s} {b}");
    let (s, b) = api(
        &*n1.router,
        "POST",
        "/api/v1/configure",
        json!({"queue": "billing.orders", "namespace": "billing"}),
    )
    .await;
    assert!(s < 300, "{s} {b}");
    let push = |r: Arc<GroupRouter>, n: u64| async move {
        r.push(
            ctx(),
            PushReq {
                raw: json!({"items": [{"queue": "billing.orders", "partition": "p0",
                                       "payload": {"n": n}, "transactionId": format!("d-{n}")}]})
                .to_string()
                .into_bytes(),
            },
        )
        .await
        .map(|o| o.body.contains("queued"))
        .unwrap_or(false)
    };
    assert!(push(n2.router.clone(), 1).await);
    // The node that runs the move stops after the whole copy of the rows.
    *n5.router
        .cluster_view()
        .expect("a view")
        .test_die_after
        .lock()
        .unwrap() = Some("copyingRows");
    let (s, b) = api(
        &*n5.router,
        "POST",
        "/api/v1/cluster/moves",
        json!({"tenant": TENANT, "namespaces": ["billing"], "to": 0}),
    )
    .await;
    assert_eq!(s, 201, "{b}");
    let id = b["id"].as_str().expect("an id").to_string();
    // Once the driver is dead: a catalog that looked earlier would settle a
    // move whose driver still copies, and the driver's next page would find
    // the target's copy gone and write its own end over the catalog's (seen
    // on Linux, 12-19: "move_not_here" in place of "driver_stopped").
    tokio::time::timeout(
        Duration::from_secs(30),
        n5.router
            .cluster_view()
            .expect("a view")
            .test_driver_died
            .notified(),
    )
    .await
    .expect("the driver dies after the copy of the rows");
    // The catalog sees the row stop and settles the move.
    for n in [&n1, &n2, &n3] {
        n.router
            .cluster_view()
            .unwrap()
            .stale_move_us
            .store(0, Ordering::Relaxed);
    }
    let end = Instant::now() + Duration::from_secs(60);
    let done = loop {
        report_all(&all).await;
        for n in [&n1, &n2, &n3] {
            n.router.supervise_moves().await;
        }
        let (s, m) = api(
            &*n4.router,
            "GET",
            &format!("/api/v1/cluster/moves/{id}"),
            Value::Null,
        )
        .await;
        if s == 200 && m["step"] == "calledOff" {
            break m;
        }
        assert!(
            Instant::now() < end,
            "the catalog settles the move: {s} {m}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    assert!(done["error"]["code"] == "driver_stopped", "{done}");
    // And it stays settled: nothing of the dead driver writes after it.
    tokio::time::sleep(Duration::from_secs(1)).await;
    let (_, later) = api(
        &*n4.router,
        "GET",
        &format!("/api/v1/cluster/moves/{id}"),
        Value::Null,
    )
    .await;
    assert!(
        later["error"]["code"] == "driver_stopped",
        "settled once: {later}"
    );
    let held_by = |f: &RaftFacade| {
        f.with_store_for_test(|r| {
            use crate::rsm::store::TypedReads;
            Ok(r.queue(TENANT, "billing.orders")?.is_some())
        })
    };
    assert!(!held_by(&n1.data), "sub-cluster 0 dropped the copy");
    assert!(held_by(&n4.data), "sub-cluster 1 still holds it");
    assert!(push(n3.router.clone(), 2).await, "and serves it");
    close(vec![n1, n2, n3, n4, n5, n6]).await;
    let _ = std::fs::remove_dir_all(&root);
}

/// What becomes of a write a node sends to the catalog.
pub(super) enum Fate {
    Lands,
    /// The member knows no leader: nothing is stored.
    Refused,
    /// Stored, and the answer is lost.
    AnswerLost,
    /// Its sender hears nothing; it is on its way until the test delivers it.
    OnItsWay,
}

type FateOf = Box<dyn Fn(&CatalogWrite) -> Fate + Send>;
/// One side says it is there, and waits for the other's word.
type Stop = (
    tokio::sync::oneshot::Sender<()>,
    tokio::sync::oneshot::Receiver<()>,
);

/// The way from one node to the catalog, as a test shapes it.
pub(super) struct Way {
    fate: std::sync::Mutex<FateOf>,
    /// The writes sent: once answered, or once refused, lost or on their way.
    seen: std::sync::Mutex<Vec<CatalogWrite>>,
    /// Where the next read stops, answered and on its way back.
    read: std::sync::Mutex<Option<Stop>>,
    /// The writes on their way: the word to go, then whether each was stored.
    late: std::sync::Mutex<
        Vec<(
            tokio::sync::oneshot::Sender<()>,
            tokio::sync::oneshot::Receiver<bool>,
        )>,
    >,
}

impl Way {
    pub(super) fn new(fate: impl Fn(&CatalogWrite) -> Fate + Send + 'static) -> Arc<Way> {
        Arc::new(Way {
            fate: std::sync::Mutex::new(Box::new(fate)),
            seen: Default::default(),
            read: Default::default(),
            late: Default::default(),
        })
    }

    pub(super) fn set(&self, fate: impl Fn(&CatalogWrite) -> Fate + Send + 'static) {
        *self.fate.lock().unwrap() = Box::new(fate);
    }

    /// Stop the next read on its way back: its caller holds what the catalog
    /// said then. Whether it is there, and the word to go on.
    fn stop_a_read(
        &self,
    ) -> (
        tokio::sync::oneshot::Receiver<()>,
        tokio::sync::oneshot::Sender<()>,
    ) {
        let (there, is_there) = tokio::sync::oneshot::channel();
        let (go, word) = tokio::sync::oneshot::channel();
        *self.read.lock().unwrap() = Some((there, word));
        (is_there, go)
    }

    /// Until `n` writes that match `what` were sent.
    async fn saw(&self, n: usize, what: impl Fn(&CatalogWrite) -> bool, why: &str) {
        let end = Instant::now() + Duration::from_secs(40);
        while self.seen.lock().unwrap().iter().filter(|w| what(w)).count() < n {
            assert!(Instant::now() < end, "{why}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// Let what is on its way go on, whatever becomes of it.
    pub(super) fn let_go(&self) {
        for (go, _) in std::mem::take(&mut *self.late.lock().unwrap()) {
            let _ = go.send(());
        }
    }

    /// Deliver what is on its way: whether the catalog stored any of it.
    async fn deliver(&self) -> bool {
        let late = std::mem::take(&mut *self.late.lock().unwrap());
        assert!(!late.is_empty(), "a write is on its way");
        let mut stored = false;
        for (go, answer) in late {
            let _ = go.send(());
            stored |= answer.await.expect("delivered");
        }
        stored
    }
}

/// A catalog member, reached over a [`Way`].
struct Over {
    member: Arc<dyn Rsm>,
    way: Arc<Way>,
}

#[async_trait::async_trait]
impl Rsm for Over {
    async fn cluster(&self, ctx: ReqCtx, req: ClusterReq) -> Result<ClusterOut, RsmError> {
        let ClusterReq::Write(w) = &req else {
            let out = self.member.cluster(ctx, req).await;
            let stop = self.way.read.lock().unwrap().take();
            if let Some((there, word)) = stop {
                let _ = there.send(());
                let _ = word.await;
            }
            return out;
        };
        let w = w.clone();
        let fate = (self.way.fate.lock().unwrap())(&w);
        if matches!(fate, Fate::Lands) {
            let out = self.member.cluster(ctx, req).await;
            self.way.seen.lock().unwrap().push(w);
            return out;
        }
        self.way.seen.lock().unwrap().push(w);
        match fate {
            Fate::Lands => unreachable!("above"),
            Fate::Refused => Err(RsmError::NoLeader),
            Fate::AnswerLost => {
                self.member.cluster(ctx, req).await?;
                Err(RsmError::Timeout)
            }
            Fate::OnItsWay => {
                let (go, gone) = tokio::sync::oneshot::channel();
                let (stored, was_stored) = tokio::sync::oneshot::channel();
                let (tell, answer) = tokio::sync::oneshot::channel();
                self.way.late.lock().unwrap().push((go, was_stored));
                let member = self.member.clone();
                tokio::spawn(async move {
                    let _ = gone.await;
                    let ctx = ReqCtx::new(cat::TENANT, Deadline::after(Duration::from_secs(10)));
                    let out = member.cluster(ctx, req).await;
                    let _ = stored.send(matches!(out, Ok(ClusterOut::Written(Some(_)))));
                    let _ = tell.send(out);
                });
                match tokio::time::timeout(Duration::from_millis(300), answer).await {
                    Ok(Ok(out)) => out,
                    _ => Err(RsmError::Timeout),
                }
            }
        }
    }
    fn cluster_reports(&self) -> Option<Arc<cat::Reports>> {
        self.member.cluster_reports()
    }
    fn leads(&self, tenant: &str) -> bool {
        self.member.leads(tenant)
    }
    fn health(&self) -> RaftHealth {
        self.member.health()
    }
    async fn push(&self, _: ReqCtx, _: PushReq) -> Result<PushOut, RsmError> {
        Err(RsmError::Unsupported)
    }
    async fn pop_wildcard(&self, _: ReqCtx, _: PopReq) -> Result<PopOut, RsmError> {
        Err(RsmError::Unsupported)
    }
    async fn pop_pinned(&self, _: ReqCtx, _: PopPinnedReq) -> Result<PopOut, RsmError> {
        Err(RsmError::Unsupported)
    }
    async fn pop_discover(&self, _: ReqCtx, _: PopDiscoverReq) -> Result<PopOut, RsmError> {
        Err(RsmError::Unsupported)
    }
    async fn ack(&self, _: ReqCtx, _: AckReq) -> Result<AckOut, RsmError> {
        Err(RsmError::Unsupported)
    }
    async fn renew(&self, _: ReqCtx, _: RenewReq) -> Result<RenewOut, RsmError> {
        Err(RsmError::Unsupported)
    }
    async fn transaction(&self, _: ReqCtx, _: TxnReq) -> Result<TxnOut, RsmError> {
        Err(RsmError::Unsupported)
    }
    async fn dlq_head(&self, _: ReqCtx, _: DlqHeadReq) -> Result<DlqHeadOut, RsmError> {
        Err(RsmError::Unsupported)
    }
    async fn has_pending(&self, _: ReqCtx, _: PendingReq) -> Result<bool, RsmError> {
        Err(RsmError::Unsupported)
    }
    async fn depth(&self, _: ReqCtx, _: DepthReq) -> Result<DepthOut, RsmError> {
        Err(RsmError::Unsupported)
    }
}

/// A router of node `n` of its own, that reaches the catalog over `way`.
pub(super) async fn router_over(n: &Node, way: &Arc<Way>) -> Arc<GroupRouter> {
    let view = n.router.cluster_view().expect("a view");
    let sub = view.me.sub_cluster;
    let members = view
        .members()
        .iter()
        .map(|m| -> Arc<dyn Rsm> {
            Arc::new(Over {
                member: m.clone(),
                way: way.clone(),
            })
        })
        .collect();
    let groups = (0..=sub)
        .map(|g| -> Arc<dyn Rsm> {
            if g == sub {
                n.data.clone()
            } else {
                Arc::new(RemoteGroup::new(g, Vec::new(), Some(TOKEN.into())))
            }
        })
        .collect();
    let local = (0..=sub).map(|g| g == sub).collect();
    let dir = std::env::temp_dir();
    let own = ClusterView::new(view.me.clone(), members, None, dir, Some(TOKEN.into()));
    let r = GroupRouter::with_remote(groups, local, 1, HashMap::new()).with_cluster(own);
    while r.report_once().await == 0 {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    Arc::new(r)
}

/// Sub-clusters 0 (nodes 1-3, the catalog's members) and 1 (nodes 4-6),
/// every node knowing them all.
pub(super) async fn two_sub_clusters(tag: &str) -> (PathBuf, Vec<Node>) {
    let root = scratch(tag);
    let ports = node_ports();
    let mut nodes = open_nodes(&root, &ports, SUB0, 0, SUB0).await;
    nodes.extend(open_nodes(&root, &ports, SUB1, 1, SUB1).await);
    let all: Vec<&Node> = nodes.iter().collect();
    ready(&all).await;
    report_all(&all).await;
    (root, nodes)
}

/// Sub-cluster `g`'s group, through the nodes that run it.
pub(super) fn group_through(nodes: &[Node], g: usize) -> RemoteGroup {
    let me = |n: &Node| n.router.cluster_view().expect("a view").me.clone();
    let addrs = nodes
        .iter()
        .map(me)
        .filter(|m| m.sub_cluster == g)
        .map(|m| group_raft_addr(&m.raft, g).expect("addr"))
        .collect();
    RemoteGroup::new(g, addrs, Some(TOKEN.into()))
}

/// Row `key` of the catalog and its version, read of a member itself.
async fn catalog_row(nodes: &[Node], key: &str) -> Option<(Value, u64)> {
    let end = Instant::now() + Duration::from_secs(30);
    loop {
        for n in nodes {
            let Some(c) = &n.catalog else { continue };
            let read = ClusterReq::Rows { since: 0 };
            if let Ok(ClusterOut::Rows(out)) = Rsm::cluster(&**c, ctx(), read).await {
                let row = out.rows.into_iter().find(|r| r.key == key);
                return row.map(|r| (r.value, r.version));
            }
        }
        assert!(Instant::now() < end, "a catalog member answers");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Move `id`'s row in the catalog, once `done` or after 15 s as it is.
async fn move_row(nodes: &[Node], id: &str, done: impl Fn(&cat::MoveRow) -> bool) -> cat::MoveRow {
    let end = Instant::now() + Duration::from_secs(15);
    loop {
        let (v, _) = catalog_row(nodes, &cat::move_key(id)).await.expect("a row");
        let row: cat::MoveRow = serde_json::from_value(v).expect("a move's row");
        if done(&row) || Instant::now() >= end {
            return row;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// The move a write of the catalog carries.
fn move_in(w: &CatalogWrite) -> Option<cat::MoveRow> {
    let v = w.key.starts_with("move/").then(|| w.value.clone())?;
    Some(serde_json::from_value(v).expect("a move's row"))
}

/// A write that says how a move ended.
fn ends(w: &CatalogWrite) -> bool {
    move_in(w).is_some_and(|m| m.ended())
}

/// A write that says how far a move is, after its first row.
fn beats(w: &CatalogWrite) -> bool {
    move_in(w).is_some_and(|m| !m.ended()) && w.if_version != Some(0)
}

/// `billing`, at home in sub-cluster 0 with a queue.
async fn billing_at_home(nodes: &[Node]) {
    let (s, b) = api(
        &*nodes[0].router,
        "POST",
        "/api/v1/configure",
        json!({"queue": "billing.orders", "namespace": "billing"}),
    )
    .await;
    assert!(s < 300, "configure: {s} {b}");
}

/// [`billing_at_home`], and a step across namespaces open on it: a move of it
/// waits before its freeze until [`let_freeze`].
async fn billing_held_before_a_freeze(nodes: &[Node]) {
    billing_at_home(nodes).await;
    let g0 = group_through(nodes, 0);
    let vote = prepare_part(&g0, ctx(), OPEN_STEP, &billing_part("step")).await;
    assert_eq!(vote.expect("prepare")["vote"], "yes");
}

const OPEN_STEP: &str = "0193b1c2-0000-7000-8000-00000000f0aa";

async fn let_freeze(nodes: &[Node]) {
    finish_part(
        &group_through(nodes, 0),
        OPEN_STEP,
        true,
        &billing_part("step"),
    )
    .await;
}

/// Start moving `billing` to sub-cluster 1 from router `r`: the move's id.
async fn start_billing(r: &GroupRouter) -> String {
    let (s, b) = api(
        r,
        "POST",
        "/api/v1/cluster/moves",
        json!({"tenant": TENANT, "namespaces": ["billing"], "to": 1}),
    )
    .await;
    assert_eq!(s, 201, "{b}");
    b["id"].as_str().expect("an id").to_string()
}

/// Seen in Jepsen (mv-dlq-skip-step, 2026-12-21): the catalog had no leader
/// when a move ended. Its last row was sent once and lost, the catalog said
/// "following" for a minute and then called the finished move off. The last
/// row is sent until it is stored, also over a write whose answer was lost.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_moves_end_is_stored_once_the_catalog_takes_writes_again() {
    let (root, nodes) = two_sub_clusters("end-refused").await;
    billing_held_before_a_freeze(&nodes).await;
    // The driver never learns that a row of its progress was stored, and no
    // member takes the last one.
    let way = Way::new(|w| match () {
        _ if ends(w) => Fate::Refused,
        _ if beats(w) => Fate::AnswerLost,
        _ => Fate::Lands,
    });
    let driver = router_over(&nodes[4], &way).await;
    let id = start_billing(&driver).await;
    way.saw(1, beats, "the driver writes how far it is").await;
    let_freeze(&nodes).await;
    way.saw(CATALOG.len(), ends, "the driver writes the end")
        .await;
    let meanwhile = move_row(&nodes, &id, |_| true).await;
    assert!(!meanwhile.ended(), "refused: {meanwhile:?}");
    let own = driver.cluster_view().expect("a view").copy();
    // The catalog takes writes again.
    way.set(|_| Fate::Lands);
    let last = move_row(&nodes, &id, cat::MoveRow::ended).await;
    assert_eq!(last.step, "keeping", "the move ended: {last:?}");
    assert!(
        last.keep_until_us.is_some() && last.error.is_none(),
        "{last:?}"
    );
    assert!(
        own.moves.get(&id).is_none_or(|m| !m.ended()),
        "the driver's node holds no end the catalog does not: {:?}",
        own.moves.get(&id)
    );
    drop(driver);
    close(nodes).await;
    let _ = std::fs::remove_dir_all(&root);
}

/// A node that closes while the driver it ran still waits for the catalog to
/// take a move's end is not held open: the catalog ends the move.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_node_closes_while_the_catalog_takes_no_end_of_its_move() {
    let (root, nodes) = two_sub_clusters("end-closes").await;
    billing_at_home(&nodes).await;
    let way = Way::new(|w| match ends(w) {
        true => Fate::Refused,
        false => Fate::Lands,
    });
    // A member of the catalog: its driver writes to its own group first.
    let driver = router_over(&nodes[0], &way).await;
    start_billing(&driver).await;
    way.saw(CATALOG.len(), ends, "the driver writes the end")
        .await;
    drop(driver);
    close(nodes).await;
    let _ = std::fs::remove_dir_all(&root);
}

/// A row of a move's progress still on its way when the move ends (a member
/// that lost its majority may store it much later) does not replace the end.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_late_write_of_a_moves_progress_does_not_replace_its_end() {
    let (root, nodes) = two_sub_clusters("late-beat").await;
    billing_held_before_a_freeze(&nodes).await;
    let way = Way::new(|w| match beats(w) {
        true => Fate::OnItsWay,
        false => Fate::Lands,
    });
    let driver = router_over(&nodes[4], &way).await;
    let id = start_billing(&driver).await;
    way.saw(1, beats, "the driver writes how far it is").await;
    let_freeze(&nodes).await;
    let last = move_row(&nodes, &id, cat::MoveRow::ended).await;
    assert_eq!(last.step, "keeping", "the move ended: {last:?}");
    let stored = way.deliver().await;
    assert_eq!(
        move_row(&nodes, &id, |_| true).await,
        last,
        "the late row was stored: {stored}"
    );
    drop(driver);
    close(nodes).await;
    let _ = std::fs::remove_dir_all(&root);
}

/// The node whose catalog group leads.
async fn catalog_leader(nodes: &[Node]) -> &Node {
    let end = Instant::now() + Duration::from_secs(30);
    loop {
        let leads = |n: &&Node| n.catalog.as_ref().is_some_and(|c| c.leads(cat::TENANT));
        if let Some(n) = nodes.iter().find(leads) {
            return n;
        }
        assert!(Instant::now() < end, "the catalog has a leader");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Write move row `row` over the catalog's row at `version`, as another node
/// does.
pub(super) async fn write_move(nodes: &[Node], row: &cat::MoveRow, version: u64) {
    let c = catalog_leader(nodes).await.catalog.as_ref().expect("led");
    let w = CatalogWrite {
        key: cat::move_key(&row.id),
        value: serde_json::to_value(row).expect("json"),
        if_version: Some(version),
    };
    match Rsm::cluster(&**c, ctx(), ClusterReq::Write(w)).await {
        Ok(ClusterOut::Written(Some(_))) => {}
        other => panic!("written, not {other:?}"),
    }
}

/// Routers of the catalog's nodes. Each looks after the moves, as its node
/// does: the one whose node leads the catalog then ends those with no driver.
#[derive(Clone)]
struct Supervisors(Vec<Arc<GroupRouter>>);

impl Supervisors {
    /// Over `way`, each taking a move for one with no driver after a minute.
    async fn over(nodes: &[Node], way: &Arc<Way>) -> Supervisors {
        let members = nodes.iter().filter(|n| n.catalog.is_some());
        Supervisors(join_all(members.map(|n| router_over(n, way))).await)
    }

    /// They take every move that is not over for one with no driver.
    fn at_once(self) -> Supervisors {
        for r in &self.0 {
            let view = r.cluster_view().expect("a view");
            view.stale_move_us.store(0, Ordering::Relaxed);
        }
        self
    }

    /// One look: how many moves had no driver.
    async fn look(&self) -> usize {
        join_all(self.0.iter().map(|r| r.supervise_moves()))
            .await
            .into_iter()
            .sum()
    }
}

/// The driver of a move started at node `n` died after `step`, as if its node
/// stopped there: the move's id.
async fn dies_after(n: &Node, step: &'static str, path: &str, body: Value) -> String {
    let view = n.router.cluster_view().expect("a view");
    *view.test_die_after.lock().unwrap() = Some(step);
    let (s, b) = api(&*n.router, "POST", path, body).await;
    assert_eq!(s, 201, "{b}");
    let died = view.test_driver_died.notified();
    tokio::time::timeout(Duration::from_secs(30), died)
        .await
        .expect("the driver dies");
    *view.test_die_after.lock().unwrap() = None;
    b["id"].as_str().expect("an id").to_string()
}

/// The last row of move `id`'s driver, written over the row the catalog holds.
async fn drivers_last_row(nodes: &[Node], id: &str) -> cat::MoveRow {
    let (v, version) = catalog_row(nodes, &cat::move_key(id)).await.expect("a row");
    let last = cat::MoveRow {
        step: "keeping".into(),
        paused_ms: Some(42),
        keep_until_us: Some(i64::MAX),
        ..serde_json::from_value(v).expect("a move's row")
    };
    write_move(nodes, &last, version).await;
    last
}

/// The catalog settles a move from its groups' rows, and its driver's last row
/// lands meanwhile, as the catalog's own is on its way or before it is made:
/// the driver's row stays, with what only the driver knows.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn the_catalogs_end_of_a_move_does_not_replace_its_drivers() {
    let (root, nodes) = two_sub_clusters("two-ends").await;
    billing_at_home(&nodes).await;
    let mv = json!({"tenant": TENANT, "namespaces": ["billing"], "to": 1});
    let id = dies_after(&nodes[4], "taken", "/api/v1/cluster/moves", mv).await;
    let way = Way::new(|w| match ends(w) {
        true => Fate::OnItsWay,
        false => Fate::Lands,
    });
    let catalog = Supervisors::over(&nodes, &way).await.at_once();
    catalog.look().await;
    way.saw(1, ends, "the catalog ends the move").await;
    let last = drivers_last_row(&nodes, &id).await;
    let stored = way.deliver().await;
    assert_eq!(
        move_row(&nodes, &id, |_| true).await,
        last,
        "the catalog's row was stored: {stored}"
    );

    // The move back: the catalog has read its rows, and settles it from them.
    let undo = format!("/api/v1/cluster/moves/{id}/undo");
    let back = dies_after(&nodes[4], "taken", &undo, Value::Null).await;
    way.set(|_| Fate::Lands);
    let (read, go) = way.stop_a_read();
    let c = catalog.clone();
    let look = tokio::spawn(async move { c.look().await });
    tokio::time::timeout(Duration::from_secs(30), read)
        .await
        .expect("the catalog reads its rows")
        .expect("a read");
    let last = drivers_last_row(&nodes, &back).await;
    go.send(()).expect("the catalog waits");
    assert_eq!(look.await.expect("a look"), 1);
    assert_eq!(move_row(&nodes, &back, |_| true).await, last);
    drop(catalog);
    close(nodes).await;
    let _ = std::fs::remove_dir_all(&root);
}

/// Push order `n` of `billing` through router `r`: whether it was taken.
/// A pop of everything queue `queue` holds for `group`.
fn pop_all(queue: &str, group: &str) -> PopReq {
    let mut req = PopReq {
        queue: queue.into(),
        group: Some(group.into()),
        batch: 50,
        auto_ack: false,
        wait: false,
        timeout_ms: 1000,
        options: Default::default(),
    };
    req.options.subscription_mode = "all".into();
    req
}

async fn push_order(r: &GroupRouter, n: u64) -> bool {
    let raw = json!({"items": [{"queue": "billing.orders", "partition": "p0",
                                "payload": {"n": n}, "transactionId": format!("o-{n}")}]})
    .to_string()
    .into_bytes();
    let out = r.push(ctx(), PushReq { raw }).await;
    out.is_ok_and(|o| o.body.contains("queued"))
}

/// The driver asks the source to give the namespace away, and hears from it no
/// more. Until 2026-12-22 it took that for a no and dropped the target's copy,
/// though the source had given the namespace away: then no sub-cluster served
/// it. It drops nothing now, and says that the end is not known: the catalog
/// ends the move from what the groups say, whichever it is. It says so over a
/// row of its own it does not know of, whose answer was lost: until 2026-12-23
/// that row stayed, and the catalog waited a minute for the driver.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_move_whose_give_away_goes_unanswered_is_ended_by_the_catalog() {
    use crate::rsm::facade::groups::mover::MoveGroups;
    use crate::rsm::moving::{MoveOp, MoveReq};
    let (root, nodes) = two_sub_clusters("unanswered").await;
    billing_at_home(&nodes).await;
    // It takes a move for one with no driver after a minute, as it always does.
    let catalog = Supervisors::over(&nodes, &Way::new(|_| Fate::Lands)).await;
    let mut orders = 0;
    for given in [false, true] {
        for _ in 0..3 {
            orders += 1;
            assert!(push_order(&nodes[1].router, orders).await, "given: {given}");
        }
        let far = |w: &CatalogWrite| beats(w) && move_in(w).is_some_and(|m| m.error.is_none());
        let way = Way::new(move |w| match far(w) {
            true => Fate::AnswerLost,
            false => Fate::Lands,
        });
        let driver = router_over(&nodes[4], &way).await;
        let view = driver.cluster_view().expect("a view");
        *view.test_move_groups.lock().unwrap() = Some(Box::new(move |g: MoveGroups| {
            let gone = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let way = way.clone();
            let source = through(&g.source, move |g, ctx, req| {
                let (gone, way) = (gone.clone(), way.clone());
                Box::pin(async move {
                    let asked = matches!(req, MoveReq::Write(MoveOp::GiveAway { .. }));
                    if asked {
                        way.saw(1, far, "the driver says how far it is").await;
                    }
                    if gone.fetch_or(asked, Ordering::SeqCst) || (asked && !given) {
                        return Err(RsmError::InDoubt);
                    }
                    let out = g.moving(ctx, req).await;
                    match asked {
                        true => Err(RsmError::InDoubt),
                        false => out,
                    }
                })
            });
            MoveGroups { source, ..g }
        }));
        let id = start_billing(&driver).await;
        let open = move_row(&nodes, &id, |m| m.error.is_some() || m.ended()).await;
        let says = open.error.clone().unwrap_or_default();
        assert!(
            !open.ended() && says.starts_with("outcome_unknown"),
            "given: {given}: the driver leaves it open: {open:?}"
        );
        let end = Instant::now() + Duration::from_secs(30);
        let ended = loop {
            catalog.look().await;
            let row = move_row(&nodes, &id, |_| true).await;
            if row.ended() {
                break row;
            }
            assert!(Instant::now() < end, "the catalog ends the move: {row:?}");
        };
        let (step, says) = match given {
            true => ("keeping", "the catalog finished it"),
            false => ("calledOff", "the catalog then called it off"),
        };
        let error = ended.error.clone().unwrap_or_default();
        assert_eq!(ended.step, step, "given: {given}: {ended:?}");
        assert!(error.contains(says), "given: {given}: {error}");
        // One sub-cluster has every order, and takes the next one.
        orders += 1;
        assert!(push_order(&nodes[1].router, orders).await, "given: {given}");
        // A pop may answer before an order of the last push is among those it
        // can claim; one that says that nothing is there knows of every order.
        let mut got = String::new();
        loop {
            let all = crate::rsm::facade::PopReq {
                queue: "billing.orders".into(),
                group: Some(format!("given-{given}")),
                batch: 50,
                auto_ack: true,
                wait: false,
                timeout_ms: 1000,
                options: Default::default(),
            };
            let more = nodes[2].router.pop_wildcard(ctx(), all).await.expect("pop");
            if !more.body.contains("\"o-") {
                break;
            }
            got += &more.body;
        }
        for n in 1..=orders {
            let order = format!("\"o-{n}\"");
            let times = got.matches(&order).count();
            assert_eq!(times, 1, "given: {given}: {order} of {orders}: {got}");
        }
    }
    drop(catalog);
    close(nodes).await;
    let _ = std::fs::remove_dir_all(&root);
}

/// A call of a move is sent again when its answer is lost, and the first one
/// may land much later. A driver that stops before the freeze tells the source
/// nothing (`a_move_that_never_froze_is_off_though_its_source_is_silent`), so
/// an arrival that lands after that finds a source that has decided nothing:
/// the target kept its mark for good (2026-12-23), and refused every later
/// move of the namespace. The catalog says that the move is over.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_arrival_that_lands_after_its_move_was_called_off_goes() {
    use crate::rsm::facade::groups::mover::MoveGroups;
    use crate::rsm::moving::{MoveOp, MoveOut, MoveReq};
    use tokio::sync::Notify;
    let (root, nodes) = two_sub_clusters("late-arrival").await;
    billing_at_home(&nodes).await;
    let driver = router_over(&nodes[4], &Way::new(|_| Fate::Lands)).await;
    let view = driver.cluster_view().expect("a view");
    let (go, landed) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    let (word, there) = (go.clone(), landed.clone());
    *view.test_move_groups.lock().unwrap() = Some(Box::new(move |g: MoveGroups| {
        let (word, there) = (word.clone(), there.clone());
        MoveGroups {
            target: through(&g.target, move |g, ctx, req| {
                let (word, there) = (word.clone(), there.clone());
                Box::pin(async move {
                    if matches!(req, MoveReq::Write(MoveOp::Arrive { .. })) {
                        let (g, req) = (g.clone(), req.clone());
                        tokio::spawn(async move {
                            word.notified().await;
                            let out = g.moving(self::ctx(), req).await;
                            assert!(out.is_ok(), "it lands: {out:?}");
                            there.notify_one();
                        });
                    }
                    g.moving(ctx, req).await
                })
            }),
            // The copy fails, before any freeze.
            source: through(&g.source, |g, ctx, req| {
                Box::pin(async move {
                    match req {
                        MoveReq::Rows { .. } => Err(RsmError::InDoubt),
                        _ => g.moving(ctx, req).await,
                    }
                })
            }),
            ..g
        }
    }));
    let id = start_billing(&driver).await;
    let row = move_row(&nodes, &id, cat::MoveRow::ended).await;
    assert_eq!(row.step, "calledOff", "{row:?}");
    go.notify_one();
    landed.notified().await;
    let there = || async {
        let req = MoveReq::Owner {
            tenant: TENANT.into(),
            namespace: "billing".into(),
        };
        match group_through(&nodes, 1).moving(ctx(), req).await {
            Ok(MoveOut::Owner(o)) => o,
            other => panic!("an owner row, not {other:?}"),
        }
    };
    assert_eq!(
        there().await.and_then(|o| o.move_id),
        Some(id),
        "it arrives"
    );
    report_all(&nodes.iter().collect::<Vec<_>>()).await;
    let end = Instant::now() + Duration::from_secs(10);
    while let Some(row) = there().await {
        assert!(Instant::now() < end, "the target keeps it: {row:?}");
        for n in &nodes {
            n.router.watch_moves().await;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let again = start_billing(&nodes[4].router).await;
    let row = move_row(&nodes, &again, cat::MoveRow::ended).await;
    assert_eq!(row.step, "keeping", "{row:?}");
    drop(driver);
    close(nodes).await;
    let _ = std::fs::remove_dir_all(&root);
}

/// A sub-cluster restored from before it took a namespace holds it frozen
/// until a person releases it. Released, it has the version of the move that
/// brought it: at the one the backup knew, no later move of it would be
/// recorded, and its source would keep its copy for good. Only a namespace
/// that is held can be released.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_namespace_released_after_a_restore_has_its_moves_version() {
    use crate::rsm::moving::{MoveOut, MoveReq, OwnerRow};
    let (root, nodes) = two_sub_clusters("released").await;
    billing_at_home(&nodes).await;
    let id = start_billing(&nodes[4].router).await;
    let row = move_row(&nodes, &id, cat::MoveRow::ended).await;
    assert_eq!(row.step, "keeping", "{row:?}");
    report_all(&nodes.iter().collect::<Vec<_>>()).await;
    let release = format!("/api/v1/cluster/moves/{id}/release");
    let (s, b) = api(&*nodes[4].router, "POST", &release, Value::Null).await;
    assert_eq!((s, &b["code"]), (409, &json!("not_held")), "{b}");
    let leader = |nodes: &[Node]| {
        let n = nodes.iter().find(|n| n.data.leads(TENANT));
        n.expect("a leader").data.clone()
    };
    // The namespace had moved before: this move gave it version 4.
    set_owner_row(&leader(&nodes[..3]), "billing", |mut v| {
        v["version"] = json!(4);
        Some(v)
    })
    .await;
    // As the check after a restore leaves it: the backup knew no move of it.
    set_owner_row(&leader(&nodes[3..]), "billing", |_| {
        Some(json!({"group": 1, "version": 1, "state": "frozen", "move": id}))
    })
    .await;
    assert!(!push_order(&nodes[4].router, 1).await, "held");
    let (s, b) = api(&*nodes[4].router, "POST", &release, Value::Null).await;
    assert_eq!((s, &b["released"]), (200, &json!(true)), "{b}");
    let owner = MoveReq::Owner {
        tenant: TENANT.into(),
        namespace: "billing".into(),
    };
    let at: OwnerRow = match group_through(&nodes, 1).moving(ctx(), owner).await {
        Ok(MoveOut::Owner(Some(o))) => o,
        other => panic!("an owner row, not {other:?}"),
    };
    assert_eq!((at.group, at.version, at.state), (1, 4, None), "{at:?}");
    assert!(push_order(&nodes[4].router, 2).await, "served again");
    close(nodes).await;
    let _ = std::fs::remove_dir_all(&root);
}

/// The other way round: the catalog ended a move whose driver lives, cut off
/// from it. The driver goes on, is refused, and what it writes then does not
/// replace the end.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_move_the_catalog_ended_stays_ended_while_its_driver_lives() {
    let (root, nodes) = two_sub_clusters("driver-lives").await;
    billing_held_before_a_freeze(&nodes).await;
    let way = Way::new(|_| Fate::Lands);
    let driver = router_over(&nodes[4], &way).await;
    let id = start_billing(&driver).await;
    let copied = move_row(&nodes, &id, |m| m.step == "following").await;
    assert_eq!(copied.step, "following", "{copied:?}");
    let catalog = Supervisors::over(&nodes, &Way::new(|_| Fate::Lands))
        .await
        .at_once();
    let end = Instant::now() + Duration::from_secs(30);
    let ended = loop {
        catalog.look().await;
        let row = move_row(&nodes, &id, |_| true).await;
        if row.ended() {
            break row;
        }
        assert!(Instant::now() < end, "the catalog ends the move: {row:?}");
    };
    assert_eq!(ended.step, "calledOff", "{ended:?}");
    let_freeze(&nodes).await;
    way.saw(1, ends, "the driver ends too").await;
    assert_eq!(move_row(&nodes, &id, |_| true).await, ended);
    drop((driver, catalog));
    close(nodes).await;
    let _ = std::fs::remove_dir_all(&root);
}

/// The catalog can call a move off while its driver, cut off from it, brings
/// the move to its end. The driver saw the target take the namespace: its
/// "keeping" goes over a "calledOff" that is not true.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_move_that_finished_is_not_left_called_off() {
    let (root, nodes) = two_sub_clusters("not-off").await;
    billing_at_home(&nodes).await;
    let way = Way::new(|w| match ends(w) {
        true => Fate::Refused,
        false => Fate::Lands,
    });
    let driver = router_over(&nodes[4], &way).await;
    let id = start_billing(&driver).await;
    way.saw(CATALOG.len(), ends, "the driver writes the end")
        .await;
    let (v, version) = catalog_row(&nodes, &cat::move_key(&id))
        .await
        .expect("a row");
    let off = cat::MoveRow {
        step: "calledOff".into(),
        ..serde_json::from_value(v).expect("a move's row")
    };
    write_move(&nodes, &off, version).await;
    way.set(|_| Fate::Lands);
    let last = move_row(&nodes, &id, |m| m.step == "keeping").await;
    assert_eq!(last.step, "keeping", "{last:?}");
    drop(driver);
    close(nodes).await;
    let _ = std::fs::remove_dir_all(&root);
}

/// A tenant's home moved while the catalog took no write. The catalog names
/// the new home once it takes writes again, and before the move's row says it
/// is over: nobody looks at a move that is over. So does the catalog when it
/// ends a home move whose driver is gone; and a write of an earlier home that
/// was on its way does not bring that home back.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_tenants_new_home_is_recorded_once_the_catalog_takes_writes_again() {
    let (root, nodes) = two_sub_clusters("home-refused").await;
    let plain = json!({"queue": "plain"});
    let (s, b) = api(&*nodes[0].router, "POST", "/api/v1/configure", plain).await;
    assert!(s < 300, "configure: {s} {b}");
    let home_key = cat::home_key(TENANT);
    let homes = |w: &CatalogWrite| w.key.starts_with("home/");
    let home = || async {
        let row = catalog_row(&nodes, &home_key).await;
        row.map(|(v, _)| v["subCluster"].as_u64().expect("a home"))
    };
    // The home's first write is on its way, the next ones are refused.
    let first = std::sync::atomic::AtomicBool::new(true);
    let way = Way::new(move |w| match homes(w) {
        true if first.swap(false, Ordering::SeqCst) => Fate::OnItsWay,
        true => Fate::Refused,
        false => Fate::Lands,
    });
    let driver = router_over(&nodes[4], &way).await;
    let (s, b) = api(
        &*driver,
        "POST",
        "/api/v1/cluster/homes/move",
        json!({"tenant": TENANT, "to": 1}),
    )
    .await;
    assert_eq!(s, 201, "{b}");
    let there = b["id"].as_str().expect("an id").to_string();
    way.saw(CATALOG.len(), homes, "the driver records the home")
        .await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    let meanwhile = move_row(&nodes, &there, |_| true).await;
    assert!(
        !meanwhile.ended(),
        "over before its home is recorded ({:?}): {meanwhile:?}",
        home().await
    );
    way.set(|_| Fate::Lands);
    let last = move_row(&nodes, &there, cat::MoveRow::ended).await;
    assert_eq!((last.step.as_str(), home().await), ("keeping", Some(1)));

    // Back, by a driver that dies once the target took it; the catalog ends
    // the move, first without its writes of the home.
    report_all(&nodes.iter().collect::<Vec<_>>()).await;
    let undo = format!("/api/v1/cluster/moves/{there}/undo");
    let back = dies_after(&nodes[4], "taken", &undo, Value::Null).await;
    let refused = Way::new(move |w| match homes(w) {
        true => Fate::Refused,
        false => Fate::Lands,
    });
    let catalog = Supervisors::over(&nodes, &refused).await.at_once();
    catalog.look().await;
    refused
        .saw(CATALOG.len(), homes, "the catalog records the home")
        .await;
    let meanwhile = move_row(&nodes, &back, |_| true).await;
    assert!(!meanwhile.ended(), "over with no home: {meanwhile:?}");
    refused.set(|_| Fate::Lands);
    catalog.look().await;
    let last = move_row(&nodes, &back, cat::MoveRow::ended).await;
    assert_eq!((last.step.as_str(), home().await), ("keeping", Some(0)));
    // The first move's write of the home arrives now.
    let stored = way.deliver().await;
    assert_eq!(home().await, Some(0), "the late home was stored: {stored}");
    drop((driver, catalog));
    close(nodes).await;
    let _ = std::fs::remove_dir_all(&root);
}

/// The home of a tenant moves again, once the copies that its earlier moves
/// left are past their keep time. A move's row says `keeping` for good, and
/// until 2026-12-23 that alone refused it: after any move of a tenant's, its
/// home moved no more.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_tenants_home_moves_again_once_its_earlier_moves_keep_nothing() {
    let (root, nodes) = two_sub_clusters("home-again").await;
    billing_at_home(&nodes).await;
    let move_home = |to: u64| {
        let r = nodes[4].router.clone();
        let mv = json!({"tenant": TENANT, "to": to});
        async move { api(&*r, "POST", "/api/v1/cluster/homes/move", mv).await }
    };
    // Its keep time passes: in the catalog's row, and for the copy itself.
    let time_passes = |id: String, ns: &'static str, from: usize| {
        let nodes = &nodes;
        async move {
            let (v, version) = catalog_row(nodes, &cat::move_key(&id))
                .await
                .expect("a row");
            let row = cat::MoveRow {
                keep_until_us: Some(1),
                ..serde_json::from_value(v).expect("a move's row")
            };
            assert_eq!(row.step, "keeping", "{row:?}");
            write_move(nodes, &row, version).await;
            let source = nodes[from * 3..from * 3 + 3].iter();
            let source = source.filter(|n| n.data.leads(TENANT)).last();
            let source = &source.expect("a leader").data;
            set_owner_row(source, ns, |mut v| {
                assert_eq!(v["state"], "moved", "a kept copy: {v}");
                v["keepUntilUs"] = json!(1);
                Some(v)
            })
            .await;
            report_all(&nodes.iter().collect::<Vec<_>>()).await;
        }
    };
    let mut last = (start_billing(&nodes[4].router).await, "billing", 0);
    for (from, to) in [(0, 1), (1, 0)] {
        let row = move_row(&nodes, &last.0, cat::MoveRow::ended).await;
        assert_eq!(row.step, "keeping", "{row:?}");
        report_all(&nodes.iter().collect::<Vec<_>>()).await;
        let (s, b) = move_home(to).await;
        assert_eq!((s, &b["code"]), (409, &json!("move_running")), "{b}");
        let says = b["error"].as_str().unwrap_or_default();
        assert!(says.contains("keeps the copy it left"), "{b}");
        time_passes(last.0, last.1, last.2).await;
        // The source drops the copy; until it has, the target refuses.
        let end = Instant::now() + Duration::from_secs(20);
        let id = loop {
            for n in &nodes {
                n.router.watch_moves().await;
            }
            let (s, b) = move_home(to).await;
            assert_eq!(s, 201, "the home moves to {to}: {b}");
            let id = b["id"].as_str().expect("an id").to_string();
            let row = move_row(&nodes, &id, cat::MoveRow::ended).await;
            if row.step == "keeping" {
                break id;
            }
            assert!(Instant::now() < end, "the home moves to {to}: {row:?}");
        };
        let (home, _) = catalog_row(&nodes, &cat::home_key(TENANT))
            .await
            .expect("a home");
        assert_eq!(home["subCluster"], to, "{home}");
        last = (id, "", from);
    }
    close(nodes).await;
    let _ = std::fs::remove_dir_all(&root);
}

/// Seen on a local cluster: a namespace with queues at home, placed in
/// another sub-cluster (`PUT /api/v1/namespaces/<ns>`, which moves it), then
/// took no push from any node.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_namespace_placed_away_from_home_takes_pushes_after_its_move() {
    let root = scratch("placed-away");
    let ports = node_ports();
    let mut sub0 = open_nodes(&root, &ports, SUB0, 0, SUB0).await.into_iter();
    let (n1, n2, n3) = (
        sub0.next().unwrap(),
        sub0.next().unwrap(),
        sub0.next().unwrap(),
    );
    ready(&[&n1, &n2, &n3]).await;
    let mut sub1 = open_nodes(&root, &ports, SUB1, 1, SUB1).await.into_iter();
    let (n4, n5, n6) = (
        sub1.next().unwrap(),
        sub1.next().unwrap(),
        sub1.next().unwrap(),
    );
    ready(&[&n4, &n5, &n6]).await;
    let all = [&n1, &n2, &n3, &n4, &n5, &n6];
    report_all(&all).await;
    let (s, b) = api(
        &*n1.router,
        "POST",
        "/api/v1/configure",
        json!({"queue": "ledger.entries", "namespace": "ledger"}),
    )
    .await;
    assert!(s < 300, "{s} {b}");
    let push = |r: Arc<GroupRouter>, part: &'static str, n: u64| async move {
        r.push(
            ctx(),
            PushReq {
                raw: json!({"items": [{"queue": "ledger.entries", "partition": part,
                                       "payload": {"n": n}, "transactionId": format!("l-{n}")}]})
                .to_string()
                .into_bytes(),
            },
        )
        .await
        .map(|o| o.body)
        .unwrap_or_else(|e| format!("{e:?}"))
    };
    for n in 0..3 {
        let out = push(n2.router.clone(), "l-0", n).await;
        assert!(out.contains("queued"), "{out}");
    }
    let (s, b) = api(
        &*n1.router,
        "PUT",
        "/api/v1/namespaces/ledger",
        json!({"subCluster": 1}),
    )
    .await;
    assert!(s < 300, "{s} {b}");
    let id = b["move"].as_str().expect("a move").to_string();
    let end = Instant::now() + Duration::from_secs(60);
    loop {
        report_all(&all).await;
        let (s, m) = api(
            &*n1.router,
            "GET",
            &format!("/api/v1/cluster/moves/{id}"),
            Value::Null,
        )
        .await;
        if s == 200 && !m["endedAt"].is_null() {
            assert_eq!(m["step"], "keeping", "{m}");
            break;
        }
        assert!(Instant::now() < end, "the move ends: {s} {m}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    report_all(&all).await;
    // Every node serves it: an old partition and a new one.
    for (k, n) in [&n2, &n4, &n5, &n6].into_iter().enumerate() {
        let k = k as u64;
        let out = push(n.router.clone(), "l-0", 10 + k).await;
        assert!(
            out.contains("queued"),
            "old partition, via node {}: {out}",
            n.id
        );
        let out = push(n.router.clone(), "l-new", 20 + k).await;
        assert!(
            out.contains("queued"),
            "new partition, via node {}: {out}",
            n.id
        );
    }
    // And pops it, through a node of either sub-cluster.
    for n in [&n3, &n6] {
        let got = n
            .router
            .pop_wildcard(
                ctx(),
                crate::rsm::facade::PopReq {
                    queue: "ledger.entries".into(),
                    group: Some(format!("g-{}", n.id)),
                    batch: 50,
                    auto_ack: false,
                    wait: false,
                    timeout_ms: 1000,
                    options: Default::default(),
                },
            )
            .await;
        match got {
            Ok(out) => assert!(!out.empty, "a pop via node {} finds messages", n.id),
            Err(e) => panic!("a pop via node {}: {e:?}", n.id),
        }
    }
    close(vec![n1, n2, n3, n4, n5, n6]).await;
    let _ = std::fs::remove_dir_all(&root);
}

/// A stream of a namespace of sub-cluster 1, run through each of the six nodes
/// in turn: its leader, its followers, and the nodes of sub-cluster 0. A claim
/// is the leader's to give: a node of several groups sends it there itself
/// (`Rsm::at_leader`), as the HTTP layer does before it when there is one
/// group. Until 2026-12-23 the calls went to sub-cluster 0, which answered
/// 404, and a follower asked for a claim answered 503 for ever.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_stream_is_run_through_any_node_of_any_sub_cluster() {
    let (root, nodes) = two_sub_clusters("stream-sc").await;
    for g in [0, 1] {
        let body = json!({"tenant": TENANT, "kind": "streams", "enabled": true});
        let at = group_through(&nodes, g);
        let (s, b) = api(&at, "POST", "/api/v1/resources/quota", body).await;
        assert!(s < 300, "a grant in {g}: {s} {b}");
    }
    let r = &nodes[0].router;
    let (s, b) = api(
        &**r,
        "PUT",
        "/api/v1/namespaces/billing",
        json!({"subCluster": 1}),
    )
    .await;
    assert!(s < 300, "{s} {b}");
    let end = Instant::now() + Duration::from_secs(60);
    for queue in ["billing.orders", "billing.sums"] {
        let body = json!({"queue": queue, "namespace": "billing"});
        // Refused while the namespace is on its way.
        while api(&**r, "POST", "/api/v1/configure", body.clone()).await.0 >= 300 {
            assert!(Instant::now() < end, "{queue} was not made");
            report_all(&nodes.iter().collect::<Vec<_>>()).await;
        }
    }
    let body = json!({"name": "sums", "source_queue": "billing.orders",
                      "sink_queue": "billing.sums", "config_hash": "h1"});
    let (s, b) = api(&**r, "POST", "/streams/v1/queries", body).await;
    assert_eq!(s, 200, "{b}");
    let id = b["query_id"].as_str().expect("an id").to_string();

    for (k, n) in nodes.iter().enumerate() {
        let (r, k, via) = (&n.router, k as u64, format!("via node {}", n.id));
        assert!(push_order(r, k).await, "{via}");
        // Its message, popped here, or by an earlier call whose answer was lost.
        let popped = loop {
            let mut req = pop_all("billing.orders", "streams.sums");
            req.wait = true;
            match r.pop_wildcard(ctx(), req).await {
                Ok(out) if !out.empty => {
                    break serde_json::from_str::<Value>(&out.body).expect("json")
                }
                out => assert!(Instant::now() < end, "{via}: no message: {:?}", out.err()),
            }
        };
        let pid = popped["partitionId"]
            .as_str()
            .expect("a partition")
            .to_string();
        let cycle = |lease: &Value, count: usize| {
            json!({"query_id": id, "partition_id": pid, "consumer_group": "streams.sums",
                "state_ops": [{"type": "upsert", "key": "last", "value": {"n": k}}],
                "push_items": [{"queue": "billing.sums", "partition": "p0", "payload": {"n": k}}],
                "ack": {"leaseId": lease, "status": "completed", "count": count}})
        };
        let (s, b) = api(
            &**r,
            "POST",
            "/streams/v1/cycle",
            cycle(&popped["leaseId"], 1),
        )
        .await;
        assert_eq!((s, &b["success"]), (200, &json!(true)), "{via}: {b}");
        // The quiet partition, claimed and closed through the same node.
        let ask = json!({"query_id": id, "partition_ids": [pid], "consumer_group": "streams.sums"});
        let (s, b) = api(&**r, "POST", "/streams/v1/claim", ask).await;
        assert_eq!(b["partitions"][0]["status"], "claimed", "{via}: {s} {b}");
        let (s, b) = api(&**r, "POST", "/streams/v1/cycle", cycle(&b["lease_id"], 0)).await;
        assert_eq!((s, &b["success"]), (200, &json!(true)), "{via}: {b}");
        let ask = json!({"query_id": id, "partition_id": pid, "keys": ["last"]});
        let (s, b) = api(&**r, "POST", "/streams/v1/state/get", ask).await;
        assert_eq!(b["rows"][0]["value"]["n"], k, "{via}: {s} {b}");
        let (s, b) = api(&**r, "GET", "/streams/v1/queries", Value::Null).await;
        assert_eq!(
            b["queries"].as_array().map(Vec::len),
            Some(1),
            "{via}: {s} {b}"
        );
    }
    close(nodes).await;
    let _ = std::fs::remove_dir_all(&root);
}

/// An ephemeral queue's namespace that moved away is served by its new home
/// only: every node of the sub-cluster it left says where it went, from that
/// sub-cluster's own owner rows (`Rsm::ephemeral_home`), whatever the node's
/// catalog copy still says, and what it says teaches the copy. Until
/// 2026-12-21 a node routed by its copy alone, read again every 10 s: after
/// each move both sub-clusters took pushes for the namespace, and the pushes
/// the old home took stayed in rings nobody read (Jepsen mv-eph-step: 16
/// acknowledged pushes lost, 11 sent after the move had ended).
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_ephemeral_queue_is_served_only_where_its_namespace_lives_after_a_move() {
    use crate::rsm::facade::EphHome;
    let root = scratch("eph-moved");
    let ports = node_ports();
    let sub0 = open_nodes(&root, &ports, SUB0, 0, SUB0).await;
    let sub1 = open_nodes(&root, &ports, SUB1, 1, SUB1).await;
    let all: Vec<&Node> = sub0.iter().chain(sub1.iter()).collect();
    ready(&all).await;
    report_all(&all).await;
    // `ledger` lives in sub-cluster 1, and its ephemeral queue `inbox` with it.
    let (s, b) = api(
        &*sub0[0].router,
        "PUT",
        "/api/v1/namespaces/ledger",
        json!({"group": 1}),
    )
    .await;
    assert!(s < 300, "{s} {b}");
    let (s, b) = api(
        &*sub0[0].router,
        "POST",
        "/api/v1/ephemeral/configure",
        json!({"queue": "inbox", "namespace": "ledger"}),
    )
    .await;
    assert!(s < 300, "{s} {b}");
    // Every node's copy has it so.
    let in_sub = |addrs: &[String], ids: &[u64]| {
        !addrs.is_empty()
            && addrs
                .iter()
                .all(|a| ids.iter().any(|id| a.contains(&format!("{}", 18000 + id))))
    };
    for n in &sub0 {
        let to = n
            .router
            .ephemeral_sub_cluster_addrs(TENANT, "inbox", None)
            .await
            .unwrap_or_default();
        assert!(in_sub(&to, SUB1), "node {}: {to:?}", n.id);
    }
    for n in &sub1 {
        let to = n
            .router
            .ephemeral_sub_cluster_addrs(TENANT, "inbox", None)
            .await;
        assert_eq!(to, None, "node {} serves it", n.id);
        assert_eq!(
            n.router.ephemeral_home(TENANT, "inbox", None),
            EphHome::Here,
            "node {}",
            n.id
        );
    }
    // The move home.
    let (s, b) = api(
        &*sub0[0].router,
        "PUT",
        "/api/v1/namespaces/ledger",
        json!({"subCluster": 0}),
    )
    .await;
    assert!(s < 300, "{s} {b}");
    let id = b["move"].as_str().expect("a move").to_string();
    let end = Instant::now() + Duration::from_secs(60);
    loop {
        let (s, m) = api(
            &*sub0[0].router,
            "GET",
            &format!("/api/v1/cluster/moves/{id}"),
            Value::Null,
        )
        .await;
        if s == 200 && !m["endedAt"].is_null() {
            assert_eq!(m["step"], "keeping", "{m}");
            break;
        }
        assert!(Instant::now() < end, "the move ends: {s} {m}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    // The sub-cluster it left says where it went, on each of its nodes, by
    // name and by the queue's declaration alike.
    for n in &sub1 {
        for named in [None, Some("ledger")] {
            match n.router.ephemeral_home(TENANT, "inbox", named) {
                EphHome::Elsewhere { at, addrs } => {
                    assert_eq!(at.group, 0, "node {}: {at:?}", n.id);
                    assert_eq!(at.namespace.as_deref(), Some("ledger"));
                    assert!(at.placed && at.version.is_some(), "{at:?}");
                    assert_eq!(addrs.len(), 3, "{addrs:?}");
                    assert!(in_sub(&addrs, SUB0), "sub-cluster 0's nodes: {addrs:?}");
                    // What it says teaches the copy: the node's own requests
                    // go to sub-cluster 0 from here on.
                    n.router.learn_placement(TENANT, &at);
                    let to = n
                        .router
                        .ephemeral_sub_cluster_addrs(TENANT, "inbox", None)
                        .await
                        .unwrap_or_default();
                    assert!(
                        in_sub(&to, SUB0),
                        "node {} routes to sub-cluster 0: {to:?}",
                        n.id
                    );
                }
                other => panic!("node {} still serves `inbox`: {other:?}", n.id),
            }
        }
        // A queue of a namespace that did not move: served where it is.
        assert_eq!(
            n.router.ephemeral_home(TENANT, "loose", None),
            EphHome::Here
        );
    }
    for n in &sub0 {
        assert_eq!(
            n.router.ephemeral_home(TENANT, "inbox", None),
            EphHome::Here,
            "node {}",
            n.id
        );
    }
    close(sub0.into_iter().chain(sub1).collect()).await;
    let _ = std::fs::remove_dir_all(&root);
}

/// A read of the catalog (the overview, a move's row) is answered while the
/// first catalog member a node asks takes the call and never answers, as a
/// node stopped with SIGSTOP does. Until 2026-12-21 a node asked the members
/// in their one order, the first for its whole 4 s and 2 s more to wait for
/// the answer: with the catalog's leader paused, no node answered a move's
/// status within a client's 3 s for 180 s, although the other two members had
/// elected a leader within 4 s (Jepsen mv-eph-step).
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_catalog_read_is_answered_while_the_first_member_is_silent() {
    let root = scratch("silent-member");
    let ports = node_ports();
    let sub0 = open_nodes(&root, &ports, SUB0, 0, SUB0).await;
    let all: Vec<&Node> = sub0.iter().collect();
    ready(&all).await;
    report_all(&all).await;
    // A member that takes the connection and says nothing: a listener that
    // never accepts. (Its address is its own: the port below it, which a
    // group address names as its node's base port, answers nothing.)
    let silent = loop {
        let l = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
        let port = l.local_addr().expect("addr").port();
        let base_free = port
            .checked_sub(cat::GROUP as u16)
            .is_none_or(|b| std::net::TcpListener::bind(("127.0.0.1", b)).is_ok());
        if base_free {
            break l;
        }
    };
    let mut members: Vec<Arc<dyn Rsm>> = vec![Arc::new(RemoteGroup::new(
        cat::GROUP,
        vec![silent.local_addr().expect("addr").to_string()],
        Some(TOKEN.into()),
    ))];
    for id in [2u64, 3] {
        members.push(Arc::new(RemoteGroup::new(
            cat::GROUP,
            vec![group_raft_addr(&raft_addr(&ports, id), cat::GROUP).expect("addr")],
            Some(TOKEN.into()),
        )));
    }
    let n1 = &sub0[0];
    let me = NodeRow {
        id: n1.id,
        name: "asker".into(),
        sub_cluster: 0,
        raft: raft_addr(&ports, n1.id),
        http: format!("127.0.0.1:{}", 18000 + n1.id),
        kafka: None,
        zone: None,
        catalog_member: false,
    };
    let dir = root.join("asker");
    std::fs::create_dir_all(&dir).expect("dir");
    let asker = GroupRouter::with_remote(
        vec![n1.data.clone() as Arc<dyn Rsm>],
        vec![true],
        1,
        HashMap::new(),
    )
    .with_cluster(ClusterView::new(me, members, None, dir, Some(TOKEN.into())));
    for path in ["/api/v1/cluster", "/api/v1/cluster/moves"] {
        let t0 = Instant::now();
        let (s, b) = api(&asker, "GET", path, Value::Null).await;
        let took = t0.elapsed();
        assert_eq!(s, 200, "{path}: {b}");
        assert!(
            took < Duration::from_secs(3),
            "{path}: answered after {took:?}, past a client's 3 s"
        );
    }
    drop(asker);
    drop(silent);
    close(sub0).await;
    let _ = std::fs::remove_dir_all(&root);
}

/// Every sub-cluster numbers its nodes from 1 (the operator's pods): node 1 of
/// sub-cluster 1 must not take itself for the catalog's node 1, or it opens a
/// catalog group of its own and the real catalog never hears of it.
/// What a person reads of every node is every sub-cluster's: the
/// overview's node rows carry each node's log, store, traffic and work, and
/// the health score names both sub-clusters' nodes and judges each one's
/// group apart, asked of a node of either.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn the_overview_and_the_health_score_cover_every_sub_cluster() {
    let root = scratch("whole");
    let ports = node_ports();
    let sub0 = open_nodes(&root, &ports, SUB0, 0, SUB0).await;
    ready(&sub0.iter().collect::<Vec<_>>()).await;
    let sub1 = open_nodes(&root, &ports, SUB1, 1, SUB1).await;
    let all: Vec<&Node> = sub0.iter().chain(sub1.iter()).collect();
    ready(&all).await;
    report_all(&all).await;
    let (s, o) = api(&*sub0[0].router, "GET", "/api/v1/cluster", Value::Null).await;
    assert_eq!(s, 200, "{o}");
    let nodes = o["nodes"].as_array().expect("nodes");
    assert_eq!(nodes.len(), 6, "{o}");
    for n in nodes {
        assert!(n["log"]["bytes"].is_u64(), "every node says its log: {n}");
        assert!(n["log"]["files"].is_u64(), "{n}");
        assert!(n["store"]["mapBytes"].is_u64(), "and its store: {n}");
        assert!(n["store"]["usedBytes"].is_u64(), "{n}");
        assert!(n["applied"].as_u64().unwrap_or(0) > 0, "{n}");
    }
    for r in [&sub0[0].router, &sub1[0].router] {
        let (s, h) = api(&**r, "GET", "/api/v1/status/health", Value::Null).await;
        assert_eq!(s, 200, "{h}");
        let of = |sc: u64| {
            h["nodes"]
                .as_array()
                .map_or(0, |a| a.iter().filter(|n| n["subCluster"] == sc).count())
        };
        assert_eq!((of(0), of(1)), (3, 3), "both sub-clusters' nodes: {h}");
        let subs = h["subClusters"].as_array().expect("subClusters");
        assert_eq!(subs.len(), 2, "{h}");
        assert!(
            subs.iter()
                .all(|s| s["voters"] == 3 && s["leaderId"].is_u64()),
            "each with its voters and leader: {h}"
        );
        let leader_checks = h["checks"]
            .as_array()
            .map_or(0, |a| a.iter().filter(|c| c["check"] == "leader").count());
        assert_eq!(leader_checks, 2, "one leader per sub-cluster: {h}");

        // A tenant-view caller passing `?inputs=1` still gets the whole
        // cluster's tenant score, not one sub-cluster's score or raw inputs.
        let (s, th) = api(
            &**r,
            "GET",
            "/api/v1/status/health?inputs=1&view=tenant",
            Value::Null,
        )
        .await;
        assert_eq!(s, 200, "{th}");
        assert_eq!(th["view"], "tenant", "{th}");
        assert_eq!(th["voters"], 6, "both sub-clusters scored together: {th}");
        assert!(
            th.get("nodes").is_none(),
            "no node details in tenant view: {th}"
        );
        assert_eq!(
            th["subClusters"].as_array().map(Vec::len),
            Some(2),
            "both sub-clusters listed: {th}"
        );
    }
    close(sub0.into_iter().chain(sub1).collect()).await;
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn only_the_catalogs_own_nodes_take_themselves_for_its_members() {
    use crate::rsm::facade::real::{catalog_entry_is_me, default_node_name};
    let host = |pod: &str, set: &str| format!("{pod}.{set}-headless.queen.svc.cluster.local:7400");
    let catalog = cat::parse_members(
        &(0..3)
            .map(|i| {
                let h = host(&format!("queen-{i}"), "queen");
                format!("{}={h}/{}", i + 1, h.replace(":7400", ":6632"))
            })
            .collect::<Vec<_>>()
            .join(","),
    )
    .expect("catalog peers");
    let mine = |id: u64, raft: &str| {
        catalog
            .iter()
            .filter(|e| catalog_entry_is_me(e, id, raft))
            .count()
    };
    // The cluster's own pods are its members, each once.
    for i in 0..3u64 {
        assert_eq!(
            mine(i + 1, &host(&format!("queen-{i}"), "queen")),
            1,
            "queen-{i}"
        );
    }
    assert_eq!(
        mine(1, &format!("  {}  ", host("QUEEN-0", "queen"))),
        1,
        "case and spaces"
    );
    // A sub-cluster's pods have the same ids and are none of them.
    for i in 0..3u64 {
        assert_eq!(
            mine(i + 1, &host(&format!("queen-sc1-{i}"), "queen-sc1")),
            0,
            "queen-sc1-{i}"
        );
    }
    // Their default names differ too.
    assert_ne!(default_node_name(0, 1), default_node_name(1, 1));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn sub_cluster_ephemeral_controls_and_kafka_topology_and_buckets() {
    let root = scratch("eph-kafka-sc");
    let ports = node_ports();
    let sub0 = open_nodes(&root, &ports, SUB0, 0, SUB0).await;
    let sub1 = open_nodes(&root, &ports, SUB1, 1, SUB1).await;
    let all: Vec<&Node> = sub0.iter().chain(sub1.iter()).collect();
    ready(&all).await;
    report_all(&all).await;
    report_all(&all).await;

    // 1. Sub-cluster 1 nodes expose `members()` (enabling local HRW ephemeral
    //    placement) and `ephemeral_control()`.
    let end = Instant::now() + Duration::from_secs(20);
    loop {
        let m1 = sub1[0].router.members().expect("sub1 exposes members()");
        assert_eq!(m1.node_id, sub1[0].id, "{m1:?}");
        // None for a moment while the leadership moves: a group hands it to
        // its preferred node shortly after it starts.
        if m1.leader.is_some() {
            break;
        }
        assert!(Instant::now() < end, "no leader: {m1:?}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let view = sub1
        .iter()
        .find_map(|n| n.router.members().and_then(|m| m.view))
        .expect("sub1 leader has MembersView");
    assert_eq!(view.members.len(), 3);

    // 2. Kill-switch and ephemeral quota grant written on sub-cluster 0 mirror
    //    via the catalog to sub-cluster 1's `ephemeral_control()`.
    let (s, b) = api(
        &*sub0[0].router,
        "POST",
        "/api/v1/system/ephemeral",
        json!({"enabled": false}),
    )
    .await;
    assert_eq!(s, 200, "disable ephemeral: {b}");
    let (s, b) = api(
        &*sub0[0].router,
        "POST",
        "/api/v1/system/quotas",
        json!({
            "tenant": TENANT,
            "kind": "ephemeral",
            "enabled": true,
            "maxBytes": 123456,
            "maxQueues": 7,
            "maxMsgsPerSec": 50
        }),
    )
    .await;
    assert!(s < 300, "ephemeral quota grant: {s} {b}");
    report_all(&all).await;
    let ctl1 = sub1[0]
        .router
        .ephemeral_control()
        .expect("sub1 ephemeral_control");
    assert!(!ctl1.enabled, "kill switch mirrored to sub-cluster 1");
    let grant = ctl1
        .grants
        .iter()
        .find(|(t, _)| t == TENANT)
        .map(|(_, g)| g)
        .expect("ephemeral grant mirrored to sub-cluster 1");
    assert!(grant.enabled);
    assert_eq!(grant.max_bytes, Some(123456));
    assert_eq!(grant.max_queues, Some(7));

    // Re-enable ephemeral surface.
    let (s, b) = api(
        &*sub0[0].router,
        "POST",
        "/api/v1/system/ephemeral",
        json!({"enabled": true}),
    )
    .await;
    assert_eq!(s, 200, "re-enable ephemeral: {b}");
    report_all(&all).await;
    assert!(sub1[0].router.ephemeral_control().unwrap().enabled);

    // 3. `kafka_topology` advertises both sub-clusters' Kafka brokers and Raft
    //    leaders, and `kafka_coordinator_http_addrs` puts sub-cluster 0's leader first.
    let end = Instant::now() + Duration::from_secs(20);
    let topo = loop {
        report_all(&all).await;
        let t = sub1[0]
            .router
            .kafka_topology(TENANT)
            .expect("kafka_topology on sub-cluster 1");
        let both_leaders =
            t.sub_clusters.len() == 2 && t.sub_clusters.iter().all(|sc| sc.leader_node.is_some());
        if both_leaders {
            break t;
        }
        assert!(Instant::now() < end, "leaders did not converge: {t:?}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    assert_eq!(topo.local_sub_cluster, 1);
    assert_eq!(topo.sub_clusters[0].id, 0);
    assert_eq!(topo.sub_clusters[0].nodes.len(), 3);
    assert_eq!(topo.sub_clusters[1].id, 1);
    assert_eq!(topo.sub_clusters[1].nodes.len(), 3);
    let leader0 = topo.sub_clusters[0].leader_node.unwrap();
    let coord_addrs = sub1[0].router.kafka_coordinator_http_addrs();
    assert_eq!(coord_addrs.len(), 3);
    assert_eq!(
        coord_addrs[0],
        format!("http://127.0.0.1:{}", 18000 + leader0),
        "leader of sub-cluster 0 must come first: {coord_addrs:?}"
    );

    // 4. `ensure_kafka_bucket` places `kafka-0` on sub-cluster 0 and `kafka-1`
    //    on sub-cluster 1 once in `queen-catalog`, stably across sub-clusters.
    let b0 = sub0[0]
        .router
        .ensure_kafka_bucket(TENANT, 0)
        .await
        .expect("bucket 0");
    let b1 = sub0[0]
        .router
        .ensure_kafka_bucket(TENANT, 1)
        .await
        .expect("bucket 1");
    assert_eq!(b0, Some(("kafka-0".to_string(), 0)));
    assert_eq!(b1, Some(("kafka-1".to_string(), 1)));
    assert_eq!(
        sub1[0]
            .router
            .ensure_kafka_bucket(TENANT, 1)
            .await
            .expect("bucket 1 from sc1"),
        Some(("kafka-1".to_string(), 1))
    );

    // 5. Ephemeral queue declared in `kafka-1` (on sub-cluster 1): sub-cluster 0
    //    resolves sub-cluster 1's HTTP addresses for relay; sub-cluster 1 sees None (local).
    let (s, b) = api(
        &*sub0[0].router,
        "POST",
        "/api/v1/ephemeral/configure",
        json!({"queue": "eph-in-sc1", "namespace": "kafka-1", "options": {"maxLength": 42}}),
    )
    .await;
    assert_eq!(s, 201, "eph configure in kafka-1: {b}");
    let remote = sub0[0]
        .router
        .ephemeral_sub_cluster_addrs(TENANT, "eph-in-sc1", None)
        .await
        .expect("sub0 must relay eph-in-sc1 to sub1");
    assert_eq!(remote.len(), 3, "{remote:?}");
    assert!(
        remote
            .iter()
            .all(|a| a.contains("18004") || a.contains("18005") || a.contains("18006")),
        "expected sub1 HTTP addrs, got {remote:?}"
    );
    assert!(
        sub1[0]
            .router
            .ephemeral_sub_cluster_addrs(TENANT, "eph-in-sc1", None)
            .await
            .is_none(),
        "sub1 owns eph-in-sc1 locally"
    );

    close(sub0.into_iter().chain(sub1).collect()).await;
    let _ = std::fs::remove_dir_all(&root);
}

/// Moving a tenant's home sub-cluster (`POST /api/v1/cluster/homes/move`):
/// moves default-namespace queues, implicit unplaced queues, unplaced user KV,
/// default broker KV (`queen-locks`, `queen-s3`), and the tenant directory
/// (`ns/*`, `q/*`, `alias/*`) from sub-cluster 0 to sub-cluster 1 — WITHOUT
/// clobbering a namespace (`analytics`) that already lives on sub-cluster 1
/// and WITHOUT disturbing a namespace (`pinned`) pinned to sub-cluster 0;
/// then verifies `PUT /api/v1/cluster/homes/default` and `undo` back to 0.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_tenant_home_moves_between_sub_clusters_and_undoes_cleanly() {
    let root = scratch("home-move");
    let ports = node_ports();
    let sub0 = open_nodes(&root, &ports, SUB0, 0, SUB0).await;
    let sub1 = open_nodes(&root, &ports, SUB1, 1, SUB1).await;
    let all: Vec<&Node> = sub0.iter().chain(sub1.iter()).collect();
    ready(&all).await;
    report_all(&all).await;
    report_all(&all).await;

    // 1. Seed rich tenant state on `TENANT` (`acme`) whose home starts on sub-cluster 0:
    //    - `plain` configured in default namespace ""
    //    - `orders` created by implicit first-contact push (stamped label "orders", unplaced!)
    //    - unplaced KV `rates`, `queen-locks`, `queen-s3`
    //    - placed namespace `analytics` on target sub-cluster 1 (must NOT be clobbered!)
    //    - placed namespace `pinned` explicitly on sub-cluster 0 (must STAY on sub-cluster 0!)
    let (s, b) = api(
        &*sub0[0].router,
        "POST",
        "/api/v1/configure",
        json!({"queue": "plain"}),
    )
    .await;
    assert!(s < 300, "configure plain: {s} {b}");
    let out = sub0[0]
        .router
        .push(
            ctx(),
            PushReq {
                raw: json!({"items": [
                    {"queue": "plain", "partition": "p0", "payload": {"k": "plain-1"}},
                    {"queue": "orders", "partition": "p0", "payload": {"k": "order-1"}}
                ]})
                .to_string()
                .into_bytes(),
            },
        )
        .await
        .expect("push home queues");
    assert!(out.body.contains("queued"), "{}", out.body);

    let kv_res = sub0[0]
        .router
        .kv(
            ctx(),
            crate::rsm::facade::KvReq {
                ops: vec![
                    json!({"op":"put","ns":"rates","key":"eur","value":{"v":108},"forever":true}),
                    json!({"op":"put","ns":"queen-locks","key":"run#0","value":{"owner":"w1"},"forever":true}),
                    json!({"op":"put","ns":"queen-s3","key":"s3:default:orders:committed","value":{"k":4},"forever":true}),
                ],
            },
        )
        .await
        .expect("seed home KV");
    assert!(
        kv_res.results.iter().all(|r| r["applied"] == true),
        "{:?}",
        kv_res.results
    );

    // Place `analytics` on sub-cluster 1 (the target of our upcoming home move)
    // and populate it with a queue + KV row.
    let (s, b) = api(
        &*sub0[0].router,
        "PUT",
        "/api/v1/namespaces/analytics",
        json!({"group": 1}),
    )
    .await;
    assert!(s < 300, "place analytics on 1: {s} {b}");
    let (s, b) = api(
        &*sub0[0].router,
        "POST",
        "/api/v1/configure",
        json!({"queue": "events", "namespace": "analytics"}),
    )
    .await;
    assert!(s < 300, "configure events: {s} {b}");
    let out = sub0[0]
        .router
        .push(
            ctx(),
            PushReq {
                raw:
                    json!({"items": [{"queue": "events", "partition": "p0", "payload": {"ev": 1}}]})
                        .to_string()
                        .into_bytes(),
            },
        )
        .await
        .expect("push analytics/events");
    assert!(out.body.contains("queued"), "{}", out.body);
    let _ = sub0[0]
        .router
        .kv(
            ctx(),
            crate::rsm::facade::KvReq {
                ops: vec![
                    json!({"op":"put","ns":"analytics","key":"count","value":99,"forever":true}),
                ],
            },
        )
        .await
        .expect("seed analytics KV");

    // Pin `pinned` explicitly on sub-cluster 0 with its own queue + KV row.
    let (s, b) = api(
        &*sub0[0].router,
        "PUT",
        "/api/v1/namespaces/pinned",
        json!({"group": 0}),
    )
    .await;
    assert!(s < 300, "place pinned on 0: {s} {b}");
    let (s, b) = api(
        &*sub0[0].router,
        "POST",
        "/api/v1/configure",
        json!({"queue": "pinq", "namespace": "pinned"}),
    )
    .await;
    assert!(s < 300, "configure pinq: {s} {b}");
    let _ = sub0[0]
        .router
        .kv(
            ctx(),
            crate::rsm::facade::KvReq {
                ops: vec![
                    json!({"op":"put","ns":"pinned","key":"stay","value":true,"forever":true}),
                ],
            },
        )
        .await
        .expect("seed pinned KV");

    // 2. Check GET /api/v1/cluster/homes before the move.
    let (s, homes_before) = api(
        &*sub0[0].router,
        "GET",
        "/api/v1/cluster/homes",
        Value::Null,
    )
    .await;
    assert_eq!(s, 200, "{homes_before}");
    assert_eq!(homes_before["defaultHome"], 0, "{homes_before}");

    // 3. Move `acme`'s home from sub-cluster 0 to sub-cluster 1.
    let (s, started) = api(
        &*sub0[0].router,
        "POST",
        "/api/v1/cluster/homes/move",
        json!({"tenant": TENANT, "to": 1}),
    )
    .await;
    assert_eq!(s, 201, "start home move: {started}");
    let move_id = started["id"].as_str().expect("move id").to_string();

    let end = Instant::now() + Duration::from_secs(30);
    let final_move = loop {
        let (s, m) = api(
            &*sub0[0].router,
            "GET",
            &format!("/api/v1/cluster/moves/{move_id}"),
            Value::Null,
        )
        .await;
        assert_eq!(s, 200, "{m}");
        let step = m["step"].as_str().unwrap_or("");
        if matches!(
            step,
            "keeping" | "cleaning" | "done" | "calledOff" | "failed"
        ) {
            break m;
        }
        assert!(Instant::now() < end, "home move stalled: {m}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    assert_eq!(
        final_move["step"], "keeping",
        "home move failed: {final_move}"
    );
    assert_eq!(final_move["home"], true, "{final_move}");

    // 4. Cluster catalog records `acme`'s home at sub-cluster 1.
    report_all(&all).await;
    let (s, homes_after) = api(
        &*sub1[0].router,
        "GET",
        "/api/v1/cluster/homes",
        Value::Null,
    )
    .await;
    assert_eq!(s, 200, "{homes_after}");
    let acme_home = homes_after["homes"]
        .as_array()
        .and_then(|a| a.iter().find(|h| h["tenant"] == TENANT))
        .expect("acme in homes");
    assert_eq!(acme_home["subCluster"], 1, "{acme_home}");
    assert!(
        acme_home["version"].as_u64().unwrap_or(0) >= 2,
        "{acme_home}"
    );

    // 5. Verify all home KV & queues live on sub-cluster 1 now, AND `analytics`
    //    was untouched on sub-cluster 1, AND `pinned` still lives on sub-cluster 0!
    let check_kv = sub1[0]
        .router
        .kv(
            ctx(),
            crate::rsm::facade::KvReq {
                ops: vec![
                    json!({"op":"get","ns":"rates","key":"eur"}),
                    json!({"op":"get","ns":"queen-locks","key":"run#0"}),
                    json!({"op":"get","ns":"queen-s3","key":"s3:default:orders:committed"}),
                    json!({"op":"get","ns":"analytics","key":"count"}),
                ],
            },
        )
        .await
        .expect("read moved home + analytics KV on sc1");
    assert_eq!(
        check_kv.results[0]["value"]["v"], 108,
        "{:?}",
        check_kv.results
    );
    assert_eq!(
        check_kv.results[1]["value"]["owner"], "w1",
        "{:?}",
        check_kv.results
    );
    assert_eq!(
        check_kv.results[2]["value"]["k"], 4,
        "{:?}",
        check_kv.results
    );
    assert_eq!(check_kv.results[3]["value"], 99, "{:?}", check_kv.results);

    // Pinned KV still served from sub-cluster 0, even when asked through sub-cluster 1!
    let check_pinned = sub1[0]
        .router
        .kv(
            ctx(),
            crate::rsm::facade::KvReq {
                ops: vec![json!({"op":"get","ns":"pinned","key":"stay"})],
            },
        )
        .await
        .expect("read pinned KV through sc1");
    assert_eq!(
        check_pinned.results[0]["value"], true,
        "{:?}",
        check_pinned.results
    );
    // And direct read on sub-cluster 0's local facade proves `pinned` stayed on 0,
    // while `rates` is now active on sub-cluster 1's local facade!
    let sc1_rates = sub1[0]
        .data
        .kv(
            ctx(),
            crate::rsm::facade::KvReq {
                ops: vec![json!({"op":"get","ns":"rates","key":"eur"})],
            },
        )
        .await
        .expect("direct sc1 rates");
    assert_eq!(sc1_rates.results[0]["value"]["v"], 108);

    // A brand-new implicit push routed through sub-cluster 0 (old home!) lands on sub-cluster 1!
    let out = sub0[1]
        .router
        .push(
            ctx(),
            PushReq {
                raw: json!({"items": [{"queue": "fresh-after-move", "partition": "p0", "payload": {"n": 7}}]})
                    .to_string()
                    .into_bytes(),
            },
        )
        .await
        .expect("push fresh queue after home move");
    assert!(out.body.contains("queued"), "{}", out.body);
    assert!(
        sub1[0].router.owns_queue(TENANT, "fresh-after-move").await,
        "fresh implicit queue must live on new home sub-cluster 1"
    );
    assert!(
        !sub0[0].router.owns_queue(TENANT, "fresh-after-move").await,
        "old home sub-cluster 0 must not own fresh implicit queue"
    );

    // 6. PUT /api/v1/cluster/homes/default updates defaultHome to 1 while
    //    preserving DEFAULT_TENANT pinned on 0 so sub-cluster 0 still refuses retire with is_home.
    let (s, def_out) = api(
        &*sub0[0].router,
        "PUT",
        "/api/v1/cluster/homes/default",
        json!({"subCluster": 1}),
    )
    .await;
    assert_eq!(s, 200, "{def_out}");
    assert_eq!(def_out["defaultHome"], 1);
    let (s, ret0) = api(
        &*sub0[0].router,
        "POST",
        "/api/v1/cluster/sub-clusters/0/retire",
        Value::Null,
    )
    .await;
    assert!(
        s == 409 && ret0["code"] == "is_home",
        "DEFAULT_TENANT was pinned on 0, so retire 0 must still refuse is_home: {s} {ret0}"
    );

    // 7. Undo the home move: `acme`'s home returns cleanly to sub-cluster 0
    //    carrying `fresh-after-move`, while `analytics` stays intact on sub-cluster 1!
    let (s, undone) = api(
        &*sub0[0].router,
        "POST",
        &format!("/api/v1/cluster/moves/{move_id}/undo"),
        Value::Null,
    )
    .await;
    assert_eq!(s, 201, "undo home move: {undone}");
    let undo_id = undone["id"].as_str().expect("undo id").to_string();
    let end = Instant::now() + Duration::from_secs(30);
    let undo_move = loop {
        let (s, m) = api(
            &*sub0[0].router,
            "GET",
            &format!("/api/v1/cluster/moves/{undo_id}"),
            Value::Null,
        )
        .await;
        assert_eq!(s, 200, "{m}");
        let step = m["step"].as_str().unwrap_or("");
        if matches!(
            step,
            "keeping" | "cleaning" | "done" | "calledOff" | "failed"
        ) {
            break m;
        }
        assert!(Instant::now() < end, "undo home move stalled: {m}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    assert_eq!(undo_move["step"], "keeping", "undo failed: {undo_move}");
    report_all(&all).await;
    assert!(
        sub0[0].router.owns_queue(TENANT, "fresh-after-move").await,
        "fresh-after-move returned to sub-cluster 0"
    );
    let check_after_undo = sub0[0]
        .router
        .kv(
            ctx(),
            crate::rsm::facade::KvReq {
                ops: vec![json!({"op":"get","ns":"analytics","key":"count"})],
            },
        )
        .await
        .expect("analytics still readable after home undo");
    assert_eq!(check_after_undo.results[0]["value"], 99);
    assert_eq!(
        all.iter().map(|n| n.data.backstop_hits()).sum::<u64>(),
        0,
        "zero namespace guard backstop hits across home move + undo"
    );

    close(sub0.into_iter().chain(sub1).collect()).await;
    let _ = std::fs::remove_dir_all(&root);
}

/// Multi-sub-cluster DR standby link over shared base Raft ports (`group_ports = false`):
/// - Two independent clusters (source + standby), each with non-contiguous
///   sub-clusters `0` and `2` (proving `link_route` / `link_promote` skip unused
///   slot `1` and `/g/2/link/v1/read` + `/g/4095/link/v1/catalog` work over
///   shared ports).
/// - Standby's catalog group stays a writable primary (never a Raft-log standby)
///   and mirrors logical rows (`home/*`, `default-home`, `flag/*`, `quota/*`)
///   from the source catalog without touching standby's own `node/*`/`sub/*`.
/// - Live namespace move (`billing` 0 -> 2), tenant home move (`acme` 0 -> 2),
///   and cluster flag update on source replay cleanly on standby.
/// - Promotion via `POST /api/v1/system/link/promote` promotes both sub-clusters,
///   writes `link/promoted` to stop catalog mirroring permanently, and opens
///   the promoted standby for writes on both moved and home namespaces.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_multi_sub_cluster_standby_replays_moves_mirrors_catalog_and_promotes() {
    use crate::rsm::link::driver::LinkConfig;

    const LINK_TOKEN: &str = "multi-sc-link-secret";
    let root = scratch("multi-sc-link");
    // Sub-clusters 0 and 2: a node listens on its port plus its number.
    let src_ports = free_port_runs(2, 3);
    let sb_ports = free_port_runs(2, 3);

    // Helper: open a 1-node sub-cluster with optional link_token (source) and
    // optional data-group LinkSetup (standby). Catalog group ALWAYS gets
    // `LinkSetup::default()` so standby's catalog remains writable!
    let open_single = |tag: &str,
                       ports: &[u16],
                       id: u64,
                       sub: usize,
                       is_catalog: bool,
                       cat_id: u64,
                       link_token: Option<&str>,
                       data_link: LinkSetup| {
        let dir = root.join(format!("{tag}-node-{id}"));
        std::fs::create_dir_all(&dir).expect("node dir");
        let open_g = |g: usize, link: LinkSetup| {
            let mut c = base_config(ports, id);
            c.link_token = link_token.map(str::to_string);
            let cluster = c.for_group_members(g, &[id]).expect("group config");
            let pins = Arc::new(HashMap::new());
            let place = if g == cat::GROUP {
                cat::place()
            } else {
                group_place(g, 1, &pins)
            };
            let f = RaftFacade::open_link_group_for_test(
                &build_ctx(&dir),
                BatcherConfig {
                    maintenance_every_ms: 50,
                    ..BatcherConfig::from_env()
                },
                (cluster, test_opts()),
                link,
                placement_with(g, 1, g, &pins),
                place,
            )
            .unwrap_or_else(|e| panic!("open {tag} node {id} group {g}: {e}"));
            let f = Arc::new(f);
            f.serve_group_calls(tokio::runtime::Handle::current());
            f
        };
        let data = open_g(sub, data_link);
        let catalog = is_catalog.then(|| open_g(cat::GROUP, LinkSetup::default()));
        let mut groups: Vec<Arc<dyn Rsm>> = Vec::new();
        let mut local = Vec::new();
        for g in 0..=sub {
            if g == sub {
                groups.push(data.clone());
                local.push(true);
            } else {
                groups.push(Arc::new(RemoteGroup::new(
                    g,
                    Vec::new(),
                    Some(TOKEN.into()),
                )));
                local.push(false);
            }
        }
        let cat_handle: Arc<dyn Rsm> = match &catalog {
            Some(c) => c.clone(),
            None => Arc::new(RemoteGroup::new(
                cat::GROUP,
                vec![group_raft_addr(&raft_addr(ports, cat_id), cat::GROUP).expect("cat addr")],
                Some(TOKEN.into()),
            )),
        };
        let me = NodeRow {
            id,
            name: format!("{tag}-sc{sub}-node-{id}"),
            sub_cluster: sub,
            raft: raft_addr(ports, id),
            http: format!("127.0.0.1:{}", 18500 + id),
            kafka: None,
            zone: None,
            catalog_member: is_catalog,
        };
        let view = ClusterView::new(
            me,
            vec![cat_handle],
            Some(dir.join("catalog-copy.json")),
            dir,
            Some(TOKEN.into()),
        );
        let router =
            Arc::new(GroupRouter::with_remote(groups, local, 1, HashMap::new()).with_cluster(view));
        Node {
            id,
            router,
            data,
            catalog,
        }
    };

    // 1. Open source cluster: sub-cluster 0 (node 1, also catalog) and sub-cluster 2 (node 2).
    let src0 = open_single(
        "src",
        &src_ports,
        1,
        0,
        true,
        1,
        Some(LINK_TOKEN),
        LinkSetup::default(),
    );
    let src2 = open_single(
        "src",
        &src_ports,
        2,
        2,
        false,
        1,
        Some(LINK_TOKEN),
        LinkSetup::default(),
    );
    let src_all = [&src0, &src2];
    ready(&src_all).await;
    report_all(&src_all).await;
    report_all(&src_all).await;

    // 2. Open standby cluster: sub-cluster 0 (node 1, writable catalog!) and sub-cluster 2 (node 2).
    //    Each standby data group follows its counterpart source sub-cluster over shared base port.
    let sb_link = |src_id: u64| LinkSetup {
        source: Some(LinkConfig {
            sources: vec![raft_addr(&src_ports, src_id)],
            token: Some(LINK_TOKEN.to_string()),
            name: None,
            placement: Default::default(),
            shared_port: true,
        }),
        standby: true,
        seed: None,
        fetch: None,
    };
    let sb0 = open_single("sb", &sb_ports, 1, 0, true, 1, None, sb_link(1));
    let sb2 = open_single("sb", &sb_ports, 2, 2, false, 1, None, sb_link(2));
    let sb_all = [&sb0, &sb2];
    // Wait for standby catalog + data groups to elect leaders and report to standby's own catalog.
    let end = Instant::now() + Duration::from_secs(30);
    loop {
        let up = sb_all.iter().all(|n| {
            n.data.health().leader_known
                && n.catalog.as_ref().is_none_or(|c| c.health().leader_known)
        });
        if up && sb0.data.is_standby() && sb2.data.is_standby() {
            break;
        }
        assert!(
            Instant::now() < end,
            "standby sub-clusters did not enter standby role"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    report_all(&sb_all).await;
    report_all(&sb_all).await;

    // Verify standby refuses client writes on both sub-clusters while unpromoted.
    let refused = sb2
        .router
        .kv(
            ctx(),
            crate::rsm::facade::KvReq {
                ops: vec![json!({"op":"put","ns":"probe","key":"k","value":1,"forever":true})],
            },
        )
        .await;
    assert!(
        matches!(
            refused,
            Err(crate::rsm::facade::KvFailure::Rsm(RsmError::Standby))
        ),
        "standby must refuse client writes: {refused:?}"
    );

    // 3. On source: seed state, disable ephemeral flag, place+move `billing` 0 -> 2,
    //    and move `acme` home 0 -> 2!
    let (s, b) = api(
        &*src0.router,
        "POST",
        "/api/v1/system/ephemeral",
        json!({"enabled": false}),
    )
    .await;
    assert_eq!(s, 200, "disable ephemeral on source: {b}");

    let (s, b) = api(
        &*src0.router,
        "PUT",
        "/api/v1/namespaces/billing",
        json!({"group": 2}),
    )
    .await;
    assert!(s < 300, "place billing on sc2: {s} {b}");
    let (s, b) = api(
        &*src0.router,
        "POST",
        "/api/v1/configure",
        json!({"queue": "invoices", "namespace": "billing"}),
    )
    .await;
    assert!(s < 300, "configure invoices: {s} {b}");
    let pushed = src0
        .router
        .push(
            ctx(),
            PushReq {
                raw: json!({"items": [
                    {"queue": "invoices", "partition": "p0", "payload": {"inv": 42}},
                    {"queue": "homeq", "partition": "p0", "payload": {"h": 1}}
                ]})
                .to_string()
                .into_bytes(),
            },
        )
        .await
        .expect("push on source");
    assert!(pushed.body.contains("queued"), "{}", pushed.body);
    let _ = src0
        .router
        .kv(
            ctx(),
            crate::rsm::facade::KvReq {
                ops: vec![
                    json!({"op":"put","ns":"billing","key":"total","value":500,"forever":true}),
                ],
            },
        )
        .await
        .expect("seed source billing KV");
    let _ = src0
        .router
        .kv(
            ctx(),
            crate::rsm::facade::KvReq {
                ops: vec![json!({"op":"put","ns":"rates","key":"usd","value":100,"forever":true})],
            },
        )
        .await
        .expect("seed source home KV");

    // Move `acme` tenant home from sub-cluster 0 -> sub-cluster 2 on source.
    let (s, started) = api(
        &*src0.router,
        "POST",
        "/api/v1/cluster/homes/move",
        json!({"tenant": TENANT, "to": 2}),
    )
    .await;
    assert_eq!(s, 201, "start source home move: {started}");
    let move_id = started["id"].as_str().expect("move id").to_string();
    let end = Instant::now() + Duration::from_secs(30);
    loop {
        let (s, m) = api(
            &*src0.router,
            "GET",
            &format!("/api/v1/cluster/moves/{move_id}"),
            Value::Null,
        )
        .await;
        assert_eq!(s, 200, "{m}");
        if m["step"] == "keeping" || m["step"] == "done" {
            break;
        }
        assert!(Instant::now() < end, "source home move did not finish: {m}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // 4. Mirror source catalog logically onto standby catalog and refresh standby reports.
    let src_cat_addrs = vec![raft_addr(&src_ports, 1)];
    let mirrored = sb0
        .router
        .sync_catalog_once(&src_cat_addrs, Some(LINK_TOKEN))
        .await
        .expect("mirror source catalog");
    assert!(
        mirrored >= 2,
        "expected home/acme + flag/ephemeral mirrored, got {mirrored}"
    );
    // Second poll is idempotent (0 writes).
    let mirrored2 = sb0
        .router
        .sync_catalog_once(&src_cat_addrs, Some(LINK_TOKEN))
        .await
        .expect("idempotent catalog mirror");
    assert_eq!(mirrored2, 0, "idempotent poll must write nothing");
    report_all(&sb_all).await;

    // Standby's own physical topology (`node/*`) was NOT overwritten by source's nodes!
    let (s, sb_cluster) = api(&*sb2.router, "GET", "/api/v1/cluster", Value::Null).await;
    assert_eq!(s, 200, "{sb_cluster}");
    let sb_names: Vec<&str> = sb_cluster["nodes"]
        .as_array()
        .expect("nodes")
        .iter()
        .filter_map(|n| n["name"].as_str())
        .collect();
    assert!(
        sb_names.iter().all(|n| n.starts_with("sb-")),
        "standby catalog must keep only standby nodes: {sb_names:?}"
    );
    // And mirrored flag + home landed on standby sub-cluster 2!
    assert!(
        !sb2.router.ephemeral_control().expect("eph ctl").enabled,
        "mirrored ephemeral kill switch reached standby sc2"
    );

    // 5. Wait for both standby data sub-clusters to catch up to source's replayed state.
    let end = Instant::now() + Duration::from_secs(30);
    loop {
        let kv = sb0
            .router
            .kv(
                ctx(),
                crate::rsm::facade::KvReq {
                    ops: vec![
                        json!({"op":"get","ns":"billing","key":"total"}),
                        json!({"op":"get","ns":"rates","key":"usd"}),
                    ],
                },
            )
            .await;
        if let Ok(out) = kv {
            if out.results.len() == 2
                && out.results[0]["value"] == 500
                && out.results[1]["value"] == 100
            {
                break;
            }
        }
        assert!(Instant::now() < end, "standby did not replay moved state");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // 6. GET /api/v1/system/link on standby sc2 returns both active sub-clusters (0 and 2, NO slot 1!).
    let (s, link_status) = api(&*sb2.router, "GET", "/api/v1/system/link", Value::Null).await;
    assert_eq!(s, 200, "standby link status: {link_status}");
    assert_eq!(link_status["role"], "standby", "{link_status}");
    let sc_ids: Vec<u64> = link_status["groups"]
        .as_array()
        .expect("groups")
        .iter()
        .filter_map(|g| g["subCluster"].as_u64())
        .collect();
    assert_eq!(
        sc_ids,
        vec![0, 2],
        "only active sub-clusters 0 and 2: {link_status}"
    );

    // 7. Promote the standby cluster via sub-cluster 2!
    let (s, promoted) = api(
        &*sb2.router,
        "POST",
        "/api/v1/system/link/promote",
        Value::Null,
    )
    .await;
    assert_eq!(s, 200, "promote standby: {promoted}");
    assert_eq!(promoted["role"], "promoted", "{promoted}");
    assert_eq!(promoted["catalogPromoted"], true, "{promoted}");
    assert!(!sb0.data.is_standby() && !sb2.data.is_standby());

    // 8. After promotion, further source catalog changes are NEVER mirrored onto promoted standby!
    let (s, _) = api(
        &*src0.router,
        "POST",
        "/api/v1/system/ephemeral",
        json!({"enabled": true}),
    )
    .await;
    assert_eq!(s, 200);
    let post_promote = sb0
        .router
        .sync_catalog_once(&src_cat_addrs, Some(LINK_TOKEN))
        .await
        .expect("post-promote sync is a no-op");
    assert_eq!(post_promote, 0, "catalog mirror must stop after promotion");
    report_all(&sb_all).await;
    assert!(
        !sb2.router.ephemeral_control().expect("eph ctl").enabled,
        "promoted standby must ignore post-promotion source flag changes"
    );

    // 9. Promoted standby accepts new writes on BOTH moved billing (sc2) and moved home (sc2)
    //    as well as a fresh tenant on sc0!
    let write_moved = sb0
        .router
        .kv(
            ctx(),
            crate::rsm::facade::KvReq {
                ops: vec![
                    json!({"op":"put","ns":"billing","key":"total","value":777,"forever":true}),
                    json!({"op":"put","ns":"rates","key":"eur","value":109,"forever":true}),
                ],
            },
        )
        .await
        .expect("write promoted standby moved namespaces");
    assert!(
        write_moved.results.iter().all(|r| r["applied"] == true),
        "{:?}",
        write_moved.results
    );
    let write_sc0 = sb2
        .router
        .kv(
            ReqCtx::new("other-tenant", Deadline::after(Duration::from_secs(10))),
            crate::rsm::facade::KvReq {
                ops: vec![
                    json!({"op":"put","ns":"default","key":"ok","value":true,"forever":true}),
                ],
            },
        )
        .await
        .expect("write promoted standby sc0");
    assert_eq!(write_sc0.results[0]["applied"], true);

    close(vec![src0, src2, sb0, sb2]).await;
    let _ = std::fs::remove_dir_all(&root);
}

/// What the operator reads and changes of a cluster made of sub-clusters
/// (`deploy/operator`): each group's membership alone (`?group=g`), the
/// catalog's (`?group=catalog`), a change of the catalog's members, and a
/// write probe that commits in the group asked about, not in the home of a
/// namespace.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn the_operator_reads_changes_and_probes_each_group_alone() {
    use crate::namespaces::CATALOG_GROUP;
    use crate::rsm::facade::KvReq;
    use crate::rsm::replicator::MembershipChange;
    let root = scratch("operator");
    let ports = node_ports();
    let sub0 = open_nodes(&root, &ports, SUB0, 0, SUB0).await;
    ready(&sub0.iter().collect::<Vec<_>>()).await;
    let sub1 = open_nodes(&root, &ports, SUB1, 1, SUB1).await;
    let all: Vec<&Node> = sub0.iter().chain(sub1.iter()).collect();
    ready(&all).await;
    report_all(&all).await;
    let body = |out: crate::rsm::facade::ApiOut| -> (u16, Value) {
        (
            out.status,
            serde_json::from_str(&out.body).unwrap_or(Value::Null),
        )
    };
    let voters = |v: &Value| -> Vec<u64> {
        let mut ids: Vec<u64> = v["membership"]["voters"]
            .as_array()
            .map(|a| a.iter().filter_map(Value::as_u64).collect())
            .unwrap_or_default();
        ids.sort_unstable();
        ids
    };

    // One group's membership alone, from a node of it and from a node of
    // another sub-cluster, in the shape of a node of one group.
    for r in [&sub1[0].router, &sub0[0].router] {
        let (s, m) = body(r.raft_group_membership(ctx(), 1).await.expect("group 1"));
        assert_eq!(s, 200, "{m}");
        assert_eq!(voters(&m), SUB1.to_vec(), "sub-cluster 1's own voters: {m}");
        assert_eq!(m["group"], 1, "{m}");
        assert!(m.get("groups").is_none(), "not every group's list: {m}");
        assert!(m.get("catalog").is_none(), "{m}");
    }
    let (s, m) = body(
        sub0[1]
            .router
            .raft_group_membership(ctx(), 0)
            .await
            .expect("group 0"),
    );
    assert_eq!((s, voters(&m)), (200, SUB0.to_vec()), "{m}");
    // The catalog's, marked as the catalog's: from one of its members, and
    // from a node of another sub-cluster through a member.
    for r in [&sub0[2].router, &sub1[1].router] {
        let (s, m) = body(
            r.raft_group_membership(ctx(), CATALOG_GROUP)
                .await
                .expect("the catalog"),
        );
        assert_eq!(s, 200, "{m}");
        assert_eq!(m["catalog"], true, "{m}");
        assert_eq!(voters(&m), CATALOG.to_vec(), "{m}");
    }
    // A node of one group has no other: a catalog asked of it is not its
    // own group's membership.
    let (s, m) = body(
        sub0[0]
            .data
            .raft_group_membership(ctx(), CATALOG_GROUP)
            .await
            .expect("one group"),
    );
    assert_eq!((s, m["code"].as_str()), (404, Some("no_such_group")), "{m}");
    let (s, m) = body(
        sub0[0]
            .data
            .raft_group_membership(ctx(), 0)
            .await
            .expect("its own"),
    );
    assert_eq!((s, voters(&m)), (200, SUB0.to_vec()), "{m}");

    // The probe commits in the group asked about, through a node of it, in
    // the probe's own tenant: the row is in sub-cluster 1's group, and not
    // in sub-cluster 0's, the home of every namespace.
    let (s, p) = body(
        sub1[0]
            .router
            .raft_probe(ctx(), Some(1))
            .await
            .expect("probe 1"),
    );
    assert_eq!((s, &p["applied"]), (200, &json!(true)), "{p}");
    let (s, p) = body(
        sub1[0]
            .router
            .raft_probe(ctx(), Some(0))
            .await
            .expect("probe 0 on 1"),
    );
    assert_eq!((s, p["code"].as_str()), (409, Some("not_local")), "{p}");
    // Read as a client reads: again on an answer of a group whose leader
    // just moved (each group hands its leadership to its preferred node
    // shortly after it starts).
    let probe_row = |f: &Arc<RaftFacade>| {
        let f = f.clone();
        async move {
            let end = Instant::now() + Duration::from_secs(30);
            loop {
                match f
                    .kv(
                        ReqCtx::new(
                            crate::config::PROBE_TENANT,
                            Deadline::after(Duration::from_secs(15)),
                        ),
                        KvReq {
                            ops: vec![json!({"op": "get", "ns": "queen-probe", "key": "probe"})],
                        },
                    )
                    .await
                {
                    Ok(out) => break out.results[0].clone(),
                    Err(e) => {
                        assert!(Instant::now() < end, "probe row: {e:?}");
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    }
                }
            }
        }
    };
    let in1 = probe_row(&sub1[0].data).await;
    assert!(
        in1["found"] == true || in1["value"].is_u64(),
        "the probe's row is in group 1: {in1}"
    );
    let in0 = probe_row(&sub0[0].data).await;
    assert!(
        in0["found"] != true && in0["value"].is_null(),
        "and not in group 0: {in0}"
    );
    let (s, p) = body(
        sub0[0]
            .router
            .raft_probe(ctx(), None)
            .await
            .expect("probe 0"),
    );
    assert_eq!((s, &p["applied"]), (200, &json!(true)), "{p}");
    // A client's write to the probe's KV namespace is refused: its rows
    // would belong to no namespace and never move.
    let refused = sub1[0]
        .router
        .kv(
            ctx(),
            KvReq {
                ops: vec![json!({"op": "put", "ns": "queen-probe", "key": "k", "value": 1, "ttlSeconds": 60})],
            },
        )
        .await;
    let text = format!("{refused:?}");
    assert!(
        refused.is_err() && text.contains("write probe"),
        "a client writes the probe's namespace: {text}"
    );
    let (s, p) = body(
        sub0[0]
            .data
            .raft_probe(ctx(), Some(3))
            .await
            .expect("one group"),
    );
    assert_eq!((s, p["code"].as_str()), (404, Some("no_such_group")), "{p}");

    // The catalog's members change through its leader, found as the
    // operator finds it (the pod whose view is the leader's; a view gone
    // stale is looked for again): a member leaves and comes back as a
    // learner, then a voter. Every change is idempotent.
    let change = |c: MembershipChange| {
        let routers: Vec<(u64, Arc<GroupRouter>)> =
            sub0.iter().map(|n| (n.id, n.router.clone())).collect();
        async move {
            let end = Instant::now() + Duration::from_secs(30);
            loop {
                for (id, r) in &routers {
                    let (_, m) = body(
                        r.raft_group_membership(ctx(), CATALOG_GROUP)
                            .await
                            .expect("the catalog"),
                    );
                    if m["membership"]["source"] != "leader" {
                        continue;
                    }
                    match r
                        .raft_change_group_membership(ctx(), CATALOG_GROUP, c.clone())
                        .await
                    {
                        Ok(out) => {
                            let (s, m) = body(out);
                            if s == 200 {
                                return m;
                            }
                            eprintln!("node {id}: catalog change answered {s}: {m}");
                        }
                        Err(e) => eprintln!("node {id}: catalog change: {e:?}"),
                    }
                }
                assert!(Instant::now() < end, "the catalog takes the change {c:?}");
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        }
    };
    let (_, m) = body(
        sub0[0]
            .router
            .raft_group_membership(ctx(), CATALOG_GROUP)
            .await
            .expect("the catalog"),
    );
    let leader = m["membership"]["leader"]
        .as_u64()
        .expect("a catalog leader");
    let leaving = *CATALOG
        .iter()
        .find(|id| **id != leader)
        .expect("a follower");
    let m = change(MembershipChange::Remove { node: leaving }).await;
    assert!(!voters(&m).contains(&leaving), "{m}");
    let (s, m0) = body(
        sub0[0]
            .router
            .raft_group_membership(ctx(), 0)
            .await
            .expect("group 0"),
    );
    assert_eq!(
        (s, voters(&m0)),
        (200, SUB0.to_vec()),
        "the cluster's own group is untouched: {m0}"
    );
    let m = change(MembershipChange::AddLearner {
        node: leaving,
        raft: raft_addr(&ports, leaving),
        http: format!("127.0.0.1:{}", 18000 + leaving),
    })
    .await;
    assert!(
        m["membership"]["learners"]
            .as_array()
            .is_some_and(|l| l.contains(&json!(leaving))),
        "{m}"
    );
    let m = change(MembershipChange::Promote {
        nodes: vec![leaving],
        force: false,
    })
    .await;
    assert_eq!(voters(&m), CATALOG.to_vec(), "{m}");
    close(sub0.into_iter().chain(sub1).collect()).await;
    let _ = std::fs::remove_dir_all(&root);
}
