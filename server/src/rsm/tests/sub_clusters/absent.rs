//! What is not there. A sub-cluster that is retired, or a number that none has:
//! a call to all of them leaves it out. A row of the catalog that a node has not
//! seen yet: its next report brings it. A row that the catalog lost when it was
//! put back from a backup: no node keeps it. A node that the catalog refuses: it
//! has no row there, and its sub-cluster has none.

use super::super::moving::copy_dir;
use super::super::retry::NotNow;
use super::limits::{changed, each_holds, for_streams, streams, QUOTA};
use super::*;
use crate::rsm::facade::real::NODE_CHANGED_SUB_CLUSTER;
use crate::rsm::facade::TimersAllReq;
use crate::rsm::limits::at_of;
use crate::rsm::link::wire::CatalogAnswer;
use crate::rsm::store::Store;

/// The delete of a consumer group, which every sub-cluster may have a part of.
fn delete() -> ApiReq {
    ApiReq {
        method: "DELETE".into(),
        path: "/api/v1/consumer-groups/audit".into(),
        query: None,
        body: Vec::new(),
    }
}

/// `r` answers every call that goes to all sub-clusters.
async fn all_answer(r: &GroupRouter) {
    let out = api_until_answered(r, ctx(), delete()).await;
    let out = out.expect("the delete of a consumer group");
    assert_eq!(out.status, 200, "{}", out.body);
    let start = json!({"subscriptionTimestamp": "2100-01-01T00:00:00Z"});
    let subscription = "/api/v1/consumer-groups/audit/subscription";
    let (s, b) = api(r, "POST", subscription, start).await;
    assert_eq!(s, 200, "a group's start: {b}");
    // One that no sub-cluster has.
    let message = "/api/v1/messages/123456789/order-1";
    let (s, b) = api(r, "DELETE", message, Value::Null).await;
    assert_eq!(s, 404, "a message by its partition's id: {b}");
    let over = RenewReq {
        lease_id: "a-lease-that-is-over".into(),
        seconds: 30,
    };
    let out = until_answered(ctx(), |cx| r.renew(cx, over.clone())).await;
    let out = out.expect("the renew of a lease that is over");
    let renewed: Value = serde_json::from_str(&out.body).expect("json");
    assert_eq!(renewed["renewed"], 0, "{renewed}");
    let timers = TimersAllReq { per_queue: 10 };
    let out = until_answered(ctx(), |cx| r.timers_list_all(cx, timers.clone())).await;
    out.expect("the timers of every queue");
    let out = until_answered(ctx(), |cx| r.kv_namespaces(cx)).await;
    out.expect("the KV namespaces");
    let out = until_answered(ctx(), |cx| r.raft_membership(cx)).await;
    out.expect("the nodes of every group");
}

/// `r` does not do a write that every sub-cluster has a part in, as one of them
/// does not answer.
async fn not_done(r: &GroupRouter) {
    let out = r.api(ctx(), delete()).await;
    assert!(matches!(&out, Err(e) if e.not_now()), "{out:?}");
}

/// A call to every sub-cluster does not go to one that is retired, whose nodes
/// are gone, to one that never had a node, or to a number that none has. Until
/// 2026-12-23 it did, and they answered `Retry` for ever: once a sub-cluster was
/// retired, no consumer group was deleted, no start of one was changed, and no
/// list of all timers was read. A lease that was over and a message that nobody
/// has were errors, not "no".
///
/// One that is down and not retired may have a part of what a write changes. So
/// the write fails.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_call_to_every_sub_cluster_leaves_out_those_that_are_gone() {
    let (root, mut nodes) = two_sub_clusters("gone").await;
    let retire = "/api/v1/cluster/sub-clusters/1/retire";
    let (s, b) = api(&*nodes[0].router, "POST", retire, Value::Null).await;
    assert_eq!(s, 200, "{b}");
    close(nodes.split_off(3)).await;
    all_answer(&nodes[0].router).await;
    let map = api(&*nodes[0].router, "GET", "/api/v1/namespaces", Value::Null).await;
    assert_eq!(map.1["groups"]["namespaceGroups"], json!([]), "{map:?}");
    let routes = map.1["routes"].as_array().map(Vec::len);
    assert_eq!(routes, Some(1), "{map:?}");

    // Node 2 has not heard of the retirement: for it, sub-cluster 1 is down.
    not_done(&nodes[1].router).await;
    report_all(&[&nodes[1]]).await;
    all_answer(&nodes[1].router).await;

    // Sub-cluster 3 is there, and its one node does not answer. No sub-cluster
    // has number 2.
    let catalog = catalog_leader(&nodes).await.catalog.as_ref().expect("led");
    let write = |key: String, value: Value| {
        let w = CatalogWrite {
            key,
            value,
            if_version: None,
        };
        write_row(&**catalog, w)
    };
    let node = NodeRow {
        id: 1,
        name: "node-of-3".into(),
        sub_cluster: 3,
        raft: format!("127.0.0.1:{}", free_port_runs(1, 4)[0]),
        http: "127.0.0.1:2".into(),
        kafka: None,
        zone: None,
        catalog_member: false,
    };
    let mut sub = cat::SubClusterRow {
        id: 3,
        state: SubState::Active,
        created_us: 1,
        retired_us: None,
    };
    assert!(write(cat::node_key(3, 1), json!(node)).await);
    assert!(write(cat::sub_key(3), json!(sub)).await);
    report_all(&[&nodes[0]]).await;
    assert_eq!(nodes[0].router.group_count(), 4);
    not_done(&nodes[0].router).await;
    (sub.state, sub.retired_us) = (SubState::Retired, Some(2));
    assert!(write(cat::sub_key(3), json!(sub)).await);
    report_all(&[&nodes[0]]).await;
    all_answer(&nodes[0].router).await;

    // Sub-cluster 2 is listed, and has no node: its first one was refused. It
    // gets no share of the Kafka topics.
    (sub.id, sub.state, sub.retired_us) = (2, SubState::Active, None);
    assert!(write(cat::sub_key(2), json!(sub)).await);
    report_all(&[&nodes[0]]).await;
    let r = &*nodes[0].router;
    all_answer(r).await;
    for bucket in 0..2 {
        let placed = until_answered(ctx(), |_| r.ensure_kafka_bucket(TENANT, bucket)).await;
        let placed = placed.expect("a place for its topics");
        assert_eq!(placed, Some((format!("kafka-{bucket}"), 0)));
    }
    close(nodes).await;
    let _ = std::fs::remove_dir_all(&root);
}

/// The rows of the catalog that a standby writes by itself. The node that does
/// takes them in at once.
#[derive(Clone, Copy, Debug)]
enum Own {
    /// One of its source's rows.
    FromTheSource,
    /// It is promoted: it takes no row of the source any more.
    Promotion,
}

/// Node `n` writes a row of its own: whether it did.
async fn writes(n: &Node, own: Own, source: &[String]) -> bool {
    match own {
        Own::FromTheSource => n.router.sync_catalog_once(source, None).await == Ok(1),
        Own::Promotion => n.router.mark_catalog_link_promoted().await,
    }
}

/// The catalog of a source: a home that has moved each time it is asked.
async fn source() -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await;
    let listener = listener.expect("a port");
    let addr = listener.local_addr().expect("an address").to_string();
    let versions = Arc::new(AtomicU64::new(1));
    let app = axum::Router::new().fallback(move |_asked: bytes::Bytes| {
        let version = versions.fetch_add(1, Ordering::Relaxed);
        async move {
            let row = cat::CatalogRow {
                key: cat::home_key("initech"),
                value: home("initech", version),
                version,
            };
            let rows = vec![row];
            json!(CatalogAnswer { version, rows }).to_string()
        }
    });
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    addr
}

/// The row of a tenant whose home is sub-cluster 0.
fn home(tenant: &str, version: u64) -> Value {
    json!(cat::HomeRow {
        tenant: tenant.into(),
        sub_cluster: 0,
        version,
        updated_us: 1,
    })
}

/// A row that another node writes to the catalog, right before this node writes
/// one of its own, comes with this node's next report. Until 2026-12-23 the
/// node's copy of the catalog took the version of its own row, and a report
/// brings what is above the copy's version: this node never saw the other row,
/// not after a restart either.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_row_from_right_before_a_nodes_own_comes_with_the_next_report() {
    let root = scratch("between");
    let ports = node_ports();
    let nodes = open_nodes(&root, &ports, SUB0, 0, SUB0).await;
    ready(&nodes.iter().collect::<Vec<_>>()).await;
    let source = [source().await];
    let mut missed = Vec::new();
    for own in [Own::FromTheSource, Own::Promotion] {
        let end = Instant::now() + Duration::from_secs(60);
        for k in 0.. {
            assert!(Instant::now() < end, "{own:?}: never written");
            // Only the node that leads the catalog asks the source.
            let n = catalog_leader(&nodes).await;
            report_all(&[n]).await;
            let tenant = format!("{own:?}-{k}");
            write_home(&nodes, &tenant).await;
            let view = n.router.cluster_view().expect("a view");
            assert_eq!(view.home_of(&tenant), Some((0, 0)), "no report since");
            if !writes(n, own, &source).await {
                continue;
            }
            report_all(&[n]).await;
            if view.home_of(&tenant) != Some((0, 1)) {
                missed.push(own);
            }
            break;
        }
    }
    assert!(missed.is_empty(), "the row before is not seen: {missed:?}");
    close(nodes).await;
    let _ = std::fs::remove_dir_all(&root);
}

/// The catalog as node `n` has it.
fn copy_of(n: &Node) -> cat::CatalogCopy {
    n.router.cluster_view().expect("a view").copy()
}

/// Node `n` has every row of the catalog, and no other.
async fn has_the_catalog(nodes: &[Node], n: &Node) {
    let catalog = catalog_leader(nodes).await.catalog.as_ref().expect("led");
    let read = |cx| catalog.cluster(cx, ClusterReq::Rows { since: 0 });
    let out = until_answered(ctx(), read).await.expect("a read");
    let ClusterOut::Rows(out) = out else {
        panic!("rows, not {out:?}")
    };
    let mut want = cat::CatalogCopy::default();
    want.apply(&out.rows);
    let mut copy = copy_of(n);
    // A grant that the node itself has just written there is in its copy, and
    // the copy's version is the last report's.
    copy.version = want.version;
    assert_eq!(copy, want, "node {}", n.id);
}

/// Tenant `tenant` gets a home of its own: the version of its row.
async fn write_home(nodes: &[Node], tenant: &str) -> u64 {
    let catalog = catalog_leader(nodes).await.catalog.as_ref().expect("led");
    let key = cat::home_key(tenant);
    let w = CatalogWrite {
        key: key.clone(),
        value: home(tenant, 1),
        if_version: None,
    };
    assert!(write_row(&**catalog, w).await, "{tenant}");
    catalog_row(nodes, &key).await.expect("a row").1
}

/// The group with the catalog is put back from a backup, and sub-cluster 1 runs
/// on. Each of its nodes then has the catalog's rows and no others, whatever it
/// did meanwhile: ask for nothing, ask and get no answer, or be down. A grant
/// that changed after the backup counts again everywhere, and one that is
/// removed now does not come back.
///
/// Until 2026-12-23 a node kept its copy of the catalog. New rows take the
/// versions of those that are lost, and a node asks for what is above its copy's
/// version. So it never saw the new ones, not after a restart either, and went
/// on with the homes, the moves and the sub-clusters that the catalog had lost.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn every_node_follows_a_catalog_that_came_back_from_a_backup() {
    let (root, backup) = (scratch("followed"), scratch("backup"));
    let ports = node_ports();
    let nodes = open_nodes(&root, &ports, SUB0, 0, SUB0).await;
    let all: Vec<&Node> = nodes.iter().collect();
    ready(&all).await;
    report_all(&all).await;
    changed(&nodes[0].router, QUOTA, for_streams(1)).await;
    close(nodes).await;
    copy_dir(&root, &backup, &[]);

    // What the backup does not have: sub-cluster 1, a later grant, the grant of
    // another tenant, and homes.
    let mut nodes = open_nodes(&root, &ports, SUB0, 0, SUB0).await;
    nodes.extend(open_nodes(&root, &ports, SUB1, 1, SUB1).await);
    let all: Vec<&Node> = nodes.iter().collect();
    ready(&all).await;
    report_all(&all).await;
    let r = &nodes[0].router;
    let last = at_of(&changed(r, QUOTA, for_streams(2)).await);
    let others = json!({"tenant": "globex", "kind": "streams", "maxQueries": 1});
    changed(r, QUOTA, others).await;
    for k in 0..40 {
        write_home(&nodes, &format!("lost-{k}")).await;
    }
    report_all(&all).await;

    // Sub-cluster 0 is down. In sub-cluster 1 the leader asks for nothing
    // meanwhile, the second node asks, and the third is down too.
    let mut sub1 = nodes.split_off(3);
    close(nodes).await;
    let leader = leading(&sub1).await.id;
    sub1.sort_by_key(|n| n.id != leader);
    let had = copy_of(&sub1[0]).version;
    let third = [sub1[2].id];
    close(sub1.split_off(2)).await;
    assert_eq!(sub1[1].router.report_once().await, 0, "nobody answers");

    let mut nodes = open_nodes(&backup, &ports, SUB0, 0, SUB0).await;
    nodes.extend(sub1);
    ready(&nodes.iter().collect::<Vec<_>>()).await;
    write_home(&nodes, "new").await;
    // The node that is asked knows the grant by a version that is gone.
    let removal = "/api/v1/resources/tenant?tenant=globex";
    let (s, b) = api(&*nodes[4].router, "DELETE", removal, Value::Null).await;
    assert_eq!(s, 200, "{b}");

    // The leader's next two reports. The catalog is behind its copy.
    report_all(&[&nodes[3]]).await;
    let view = nodes[3].router.cluster_view().expect("a view");
    let homes = ["lost-0", "new"].map(|tenant| view.home_of(tenant));
    let want = [Some((0, 0)), Some((0, 1))];
    assert_eq!(homes, want, "the lost home, and the new one");
    has_the_catalog(&nodes, &nodes[3]).await;

    // The catalog is past the version that the two others had.
    let mut k = 0;
    while write_home(&nodes, &format!("later-{k}")).await <= had {
        k += 1;
    }
    report_all(&[&nodes[4]]).await;
    has_the_catalog(&nodes, &nodes[4]).await;
    nodes.extend(open_nodes(&root, &ports, &third, 1, SUB1).await);
    ready(&[&nodes[5]]).await;
    report_all(&[&nodes[5]]).await;
    has_the_catalog(&nodes, &nodes[5]).await;

    each_holds(&nodes, &[streams(2)]).await;
    let key = cat::quota_key("streams", TENANT);
    let (row, _) = catalog_row(&nodes, &key).await.expect("a row");
    assert_eq!(at_of(&row), last, "{row}");
    close(nodes).await;
    for dir in [root, backup] {
        let _ = std::fs::remove_dir_all(dir);
    }
}

/// A catalog whose one member is this node.
fn lone_catalog(tag: &str) -> (PathBuf, RaftFacade) {
    let dir = scratch(tag);
    let c = RaftFacade::open_group_for_test(
        &build_ctx(&dir),
        BatcherConfig::from_env(),
        placement_with(1, 1, 1, &HashMap::new()),
        cat::place(),
    );
    (dir, c.expect("the catalog opens"))
}

/// What the catalog answers a report of node `name` of sub-cluster `sub`, which
/// has its rows up to version `have`.
async fn report(c: &RaftFacade, name: &str, sub: usize, have: u64) -> cat::ReportOut {
    let node = NodeRow {
        id: 1,
        name: name.into(),
        sub_cluster: sub,
        raft: "127.0.0.1:1".into(),
        http: "127.0.0.1:2".into(),
        kafka: None,
        zone: None,
        catalog_member: false,
    };
    let report = cat::NodeReport::default();
    let req = ClusterReq::Report(cat::ReportIn { node, report, have });
    match c.cluster(ctx(), req).await.expect("an answer") {
        ClusterOut::Report(out) => out,
        other => panic!("a report's answer, not {other:?}"),
    }
}

/// The keys of an answer's rows, in order.
fn keys(out: &cat::ReportOut) -> Vec<&str> {
    out.rows.iter().map(|row| row.key.as_str()).collect()
}

/// The first report of a node that the catalog accepts lists it and its
/// sub-cluster. A node that is refused adds no row, and the number of its
/// sub-cluster stays free.
///
/// Until 2026-12-23 the sub-cluster was listed before the node was judged: when
/// the first node of a new one was refused, it stayed listed, active and without
/// a node. And the member that wrote its row did not write the node's: the two
/// writes had one id, and the second was taken for a repeat of the first.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_report_lists_its_node_and_sub_cluster_or_nothing() {
    let (dir, c) = lone_catalog("refused");
    let first = report(&c, "queen-0", 0, 0).await;
    assert_eq!(keys(&first), ["node/0/1", "sub/0"], "{first:?}");
    // The name belongs to that node.
    let out = report(&c, "queen-0", 1, 0).await;
    let why = out.refused.as_deref().expect("refused");
    assert!(why.starts_with(NODE_CHANGED_SUB_CLUSTER), "{why}");
    assert_eq!(keys(&out), keys(&first), "after a refusal");
    let out = report(&c, "queen-1", 1, 0).await;
    let both = ["node/0/1", "node/1/1", "sub/0", "sub/1"];
    assert_eq!(keys(&out), both, "{out:?}");
    c.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// The catalog answers its own version, and every row up to it.
///
/// Until 2026-12-23 a node whose copy was ahead, as it is after a restore of the
/// catalog, got its own version back from the report that listed it, and did not
/// learn that it was ahead. And the rows were read while an entry was applied:
/// the answer could lack one below its version, which no later report brought.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_answer_has_the_catalogs_version_and_every_row_up_to_it() {
    let (dir, c) = lone_catalog("version");
    let first = report(&c, "queen-0", 0, 1_000).await;
    let rows = report(&c, "queen-0", 0, 0).await.rows;
    let top = rows.iter().map(|row| row.version).max();
    assert_eq!(Some(first.version), top, "{rows:?}");

    let store = c.store_for_test();
    let c = Arc::new(c);
    let asked = c.clone();
    let read = async move { asked.cluster(ctx(), ClusterReq::Rows { since: 0 }).await };
    let read = {
        // Apply holds this while it writes the rows of one entry.
        let _entry = store.entry_gate().entry();
        let read = tokio::spawn(read);
        // Ample for a read that does not wait.
        std::thread::sleep(Duration::from_millis(300));
        assert!(!read.is_finished(), "read in the middle of an entry");
        read
    };
    read.await.expect("no panic").expect("the rows");
    drop(store);
    let c = Arc::into_inner(c).expect("no other user");
    c.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// One of two real sub-clusters is stopped. Each list of the other's nodes has
/// the part that is there, and says that one is missing. The reads that programs
/// act on are refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_list_says_that_a_stopped_sub_cluster_is_missing() {
    let (root, mut nodes) = two_sub_clusters("stopped").await;
    let router = nodes[0].router.clone();
    let r = &*router;
    let place = json!({"group": 1});
    let (s, b) = api(r, "PUT", "/api/v1/namespaces/billing", place).await;
    assert!(s < 300, "place: {s} {b}");
    for (queue, namespace) in [("orders", ""), ("billing.orders", "billing")] {
        let body = json!({"queue": queue, "namespace": namespace});
        let (s, b) = api(r, "POST", "/api/v1/configure", body).await;
        assert!(s < 300, "configure {queue}: {s} {b}");
    }
    // The answer as it comes: the tests' own calls ask again on a 503.
    let read = |path: &'static str| async move {
        let (route, query) = path.split_once('?').unwrap_or((path, ""));
        let (method, body) = match route.ends_with("/positions") {
            true => ("POST", r#"{"consumerGroup":"audit"}"#),
            false => ("GET", ""),
        };
        let req = ApiReq {
            method: method.into(),
            path: route.into(),
            query: Some(query.into()),
            body: body.into(),
        };
        let mut cx = ctx();
        cx.sees_sub_clusters = true;
        let out = r
            .api(cx, req)
            .await
            .unwrap_or_else(|e| panic!("{path}: {e}"));
        let body: Value = serde_json::from_str(&out.body).expect("json");
        (out.status, out.missing, body)
    };
    const LISTS: &[&str] = &[
        "/api/v1/messages",
        "/api/v1/dlq",
        "/api/v1/traces/names",
        "/api/v1/resources/queues",
        "/api/v1/resources/partitions",
        "/api/v1/resources/overview",
        "/api/v1/resources/namespaces",
        "/api/v1/resources/tasks",
        "/api/v1/consumer-groups",
        "/api/v1/consumer-groups/lagging",
        "/api/v1/status",
        "/api/v1/status/queues",
        "/api/v1/status/analytics",
        "/api/v1/analytics/queue-lag",
        "/streams/v1/queries",
    ];
    const PROGRAMS: &[&str] = &[
        "/api/v1/resources/queues?stats=cached",
        "/api/v1/resources/queues?stats=lanes",
        "/api/v1/consumer-groups/positions",
    ];
    let end = Instant::now() + Duration::from_secs(60);
    for path in LISTS.iter().chain(PROGRAMS) {
        // A busy machine can hold an election here.
        while read(path).await.1.is_some() {
            assert!(Instant::now() < end, "{path}: both are up");
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }

    close(nodes.split_off(3)).await;
    for path in LISTS {
        let (status, missing, body) = read(path).await;
        assert_eq!((status, missing), (200, Some(vec![1])), "{path}: {body}");
    }
    let (_, _, body) = read("/api/v1/resources/queues").await;
    let names: Vec<&Value> = body["queues"]
        .as_array()
        .map(|q| q.iter().map(|q| &q["name"]).collect())
        .unwrap_or_default();
    assert_eq!(names, ["orders"], "{body}");
    for path in PROGRAMS {
        let (status, missing, body) = read(path).await;
        assert_eq!((status, missing), (503, Some(vec![1])), "{path}: {body}");
        assert_eq!(body["code"], "list_incomplete", "{path}: {body}");
    }
    drop(router);
    close(nodes).await;
    let _ = std::fs::remove_dir_all(&root);
}
