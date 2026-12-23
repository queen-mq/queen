//! A tenant's grants and the four switches are alike in every sub-cluster, and
//! in every raft group of a cluster without sub-clusters (`rsm/limits.rs`,
//! `facade/groups/limits.rs`).
//!
//! Until 2026-12-23 the group of the caller's home alone had them. Only the
//! ephemeral switch and grants went to the other sub-clusters, through the
//! cluster's catalog, and the grants lost their message rate on the way.

use super::*;
use crate::rsm::effect::{QuotaGrant, QuotaKind};
use crate::rsm::limits::{self, Limit};
use crate::switches::Switches;

pub(super) const QUOTA: &str = "/api/v1/resources/quota";
const REMOVAL: &str = "/api/v1/resources/tenant?tenant=acme";

/// A grant of the tenant, with no time.
fn granted(kind: QuotaKind, grant: QuotaGrant) -> Limit {
    Limit::Grant {
        kind,
        tenant: TENANT.to_string(),
        grant,
    }
}

/// The grant that [`for_streams`] asks for.
pub(super) fn streams(queries: i64) -> Limit {
    let grant = QuotaGrant {
        enabled: true,
        max_queries: Some(queries),
        ..QuotaGrant::default()
    };
    granted(QuotaKind::Streams, grant)
}

pub(super) fn for_streams(queries: i64) -> Value {
    json!({"kind": "streams", "maxQueries": queries})
}

/// A switch that is off, with no time.
fn off(switch: &'static str) -> Limit {
    Limit::Switch {
        switch,
        enabled: false,
        at_us: 0,
    }
}

/// What a group holds on one node, in order and without the times.
fn held(f: &RaftFacade) -> Vec<Limit> {
    let held = f.with_store_for_test(|r| limits::held_in(r));
    let mut held: Vec<Limit> = held.into_iter().map(|limit| limit.at(0)).collect();
    held.sort();
    held
}

/// Until every node holds `want` and nothing else. The nodes report meanwhile,
/// as they do every few seconds.
pub(super) async fn each_holds(nodes: &[Node], want: &[Limit]) {
    let all: Vec<&Node> = nodes.iter().collect();
    let end = Instant::now() + Duration::from_secs(60);
    while let Some(n) = nodes.iter().find(|n| held(&n.data) != want) {
        assert!(
            Instant::now() < end,
            "node {} holds {:?}, not {want:?}",
            n.id,
            held(&n.data)
        );
        report_all(&all).await;
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// A change through `r`, sent until every group and the catalog have it: the
/// answer.
pub(super) async fn changed(r: &GroupRouter, path: &str, body: Value) -> Value {
    let end = Instant::now() + Duration::from_secs(60);
    loop {
        let (s, b) = api(r, "POST", path, body.clone()).await;
        assert_eq!(s, 200, "{path} {body}: {b}");
        if b["pendingSubClusters"].is_null() && b["pendingCatalog"].is_null() {
            return b;
        }
        assert!(Instant::now() < end, "{path} {body}: {b}");
    }
}

/// A call through `r` that some group cannot take: what its 503 says.
async fn refused(r: &GroupRouter, method: &str, path: &str, body: Value) -> Value {
    let (path, query) = match path.split_once('?') {
        Some((path, query)) => (path, Some(query.to_string())),
        None => (path, None),
    };
    let req = ApiReq {
        method: method.into(),
        path: path.into(),
        query,
        body: body.to_string().into_bytes(),
    };
    let out = until_answered(ctx(), |cx| r.api(cx, req.clone()))
        .await
        .expect("an answer");
    let b: Value = serde_json::from_str(&out.body).expect("json");
    let is = (out.status, b["code"].as_str());
    assert_eq!(is, (503, Some("partly_applied")), "{b}");
    b
}

/// A grant given once, through a node of any sub-cluster, lets the tenant's
/// streams run in every one. Until 2026-12-23 a stream whose queues live in
/// another sub-cluster than the home was refused there: "streams not granted
/// for this tenant".
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_grant_given_once_lets_streams_run_in_each_sub_cluster() {
    let (root, nodes) = two_sub_clusters("limits-streams").await;
    let all: Vec<&Node> = nodes.iter().collect();
    let r = &nodes[4].router;
    changed(r, QUOTA, for_streams(5)).await;

    let to = json!({"subCluster": 1});
    let (s, b) = api(&**r, "PUT", "/api/v1/namespaces/billing", to).await;
    assert!(s < 300, "{s} {b}");
    let end = Instant::now() + Duration::from_secs(60);
    let there = group_through(&nodes, 1);
    while !owner_row(&there, "billing")
        .await
        .is_some_and(|o| o.group == 1 && o.state.is_none())
    {
        assert!(Instant::now() < end, "billing came to sub-cluster 1");
        report_all(&all).await;
    }
    for body in [
        json!({"queue": "orders"}),
        json!({"queue": "sums"}),
        json!({"queue": "billing.orders", "namespace": "billing"}),
        json!({"queue": "billing.sums", "namespace": "billing"}),
    ] {
        while api(&**r, "POST", "/api/v1/configure", body.clone()).await.0 >= 300 {
            assert!(Instant::now() < end, "{body} was not made");
            report_all(&all).await;
        }
    }

    for (g, ns) in [(0, ""), (1, "billing.")] {
        let name = format!("{ns}sums");
        let body = json!({"name": &name, "source_queue": format!("{ns}orders"),
                          "sink_queue": &name, "config_hash": "h1"});
        let (s, b) = api(&**r, "POST", "/streams/v1/queries", body).await;
        assert_eq!(s, 200, "{name} in sub-cluster {g}: {b}");
        // It runs there: the grant of that sub-cluster let it in.
        let at = group_through(&nodes, g);
        let (s, b) = api(&at, "GET", "/streams/v1/queries", Value::Null).await;
        assert_eq!(b["queries"][0]["name"], json!(name), "{g}: {s} {b}");
    }
    close(nodes).await;
    let _ = std::fs::remove_dir_all(&root);
}

/// Every limit of every kind of grant and every switch, set through a node of
/// sub-cluster 0, is in the store of every node of both. Until 2026-12-23 the
/// KV limits and the KV and timer switches stayed in the home, and the message
/// rate of an ephemeral grant did too: the router read it under another name
/// than the API's.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn every_limit_and_switch_is_in_every_sub_cluster() {
    let (root, nodes) = two_sub_clusters("limits-all").await;
    let r = &nodes[0].router;
    let all_named = QuotaGrant {
        enabled: true,
        max_rows: Some(1),
        max_bytes: Some(2),
        max_timers: Some(3),
        max_timer_horizon_s: Some(4),
        max_reads_per_sec: Some(5),
        max_writes_per_sec: Some(6),
        max_queues: Some(7),
        max_msgs_per_sec: Some(8),
        max_queries: Some(9),
        updated_at_us: 0,
    };
    let mut want = Vec::new();
    for (kind, name) in [
        (QuotaKind::Kv, "kv"),
        (QuotaKind::Ephemeral, "ephemeral"),
        (QuotaKind::Streams, "streams"),
    ] {
        let body = json!({"kind": name, "maxRows": 1, "maxBytes": 2, "maxTimers": 3,
            "maxTimerHorizonSeconds": 4, "maxReadsPerSecond": 5, "maxWritesPerSecond": 6,
            "maxQueues": 7, "maxMessagesPerSecond": 8, "maxQueries": 9});
        changed(r, QUOTA, body).await;
        want.push(granted(kind, all_named.clone()));
    }
    let body = json!({"kv": false, "timersSchedule": false, "timersFire": false});
    changed(r, limits::KV_TIMERS_ROUTE, body).await;
    changed(r, limits::EPHEMERAL_ROUTE, json!({"enabled": false})).await;
    want.extend(limits::SWITCHES.map(off));
    want.sort();
    each_holds(&nodes, &want).await;

    // What a node of sub-cluster 1 starts with.
    let b = nodes[5].router.bootstrap();
    let on = [
        b.kv_enabled,
        b.timers_schedule_enabled,
        b.timers_fire_enabled,
        b.ephemeral_enabled,
    ];
    assert_eq!(on, [false; 4]);
    let kv: Vec<_> = b.kv_grants.iter().map(|g| (&*g.0, g.1.max_rows)).collect();
    assert_eq!(kv, [(TENANT, Some(1))]);
    let rates = b.ephemeral_grants.iter();
    let rates: Vec<_> = rates.map(|(t, g)| (&**t, g.max_msgs_per_sec)).collect();
    assert_eq!(rates, [(TENANT, Some(8))]);
    close(nodes).await;
    let _ = std::fs::remove_dir_all(&root);
}

/// A sub-cluster that joins later has every grant and switch after its report,
/// also a grant that the home alone held, as an older release left it. Until
/// 2026-12-23 it had the ephemeral ones only.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_sub_cluster_that_joins_later_has_them_after_its_report() {
    let root = scratch("limits-join");
    let ports = node_ports();
    let mut nodes = open_nodes(&root, &ports, SUB0, 0, SUB0).await;
    let first: Vec<&Node> = nodes.iter().collect();
    ready(&first).await;
    report_all(&first).await;
    let home = group_through(&nodes, 0);
    let body = json!({"kind": "kv", "maxRows": 5});
    let (s, b) = api(&home, "POST", QUOTA, body).await;
    assert_eq!(s, 200, "{b}");
    let r = &nodes[0].router;
    changed(r, QUOTA, for_streams(3)).await;
    changed(r, limits::KV_TIMERS_ROUTE, json!({"timersFire": false})).await;

    nodes.extend(open_nodes(&root, &ports, SUB1, 1, SUB1).await);
    ready(&nodes.iter().collect::<Vec<_>>()).await;
    let rows = QuotaGrant {
        enabled: true,
        max_rows: Some(5),
        ..QuotaGrant::default()
    };
    let mut want = vec![
        granted(QuotaKind::Kv, rows),
        streams(3),
        off(Switches::KEY_TIMERS_FIRE),
    ];
    want.sort();
    each_holds(&nodes, &want).await;
    close(nodes).await;
    let _ = std::fs::remove_dir_all(&root);
}

/// The later change stays, by the time it was made: an older one that comes
/// late to a sub-cluster, or is in the catalog again, does not come back. And a
/// change made now counts, also where a clock that is ahead set the one before
/// it. Until 2026-12-23 nothing compared them.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_older_change_does_not_come_back() {
    let (root, nodes) = two_sub_clusters("limits-older").await;
    let r = &nodes[0].router;
    let first = limits::at_of(&changed(r, QUOTA, for_streams(1)).await);
    let second = limits::at_of(&changed(r, QUOTA, for_streams(2)).await);
    assert!(0 < first && first < second, "{first}, then {second}");
    each_holds(&nodes, &[streams(2)]).await;

    let sub1 = group_through(&nodes, 1);
    let late = format!("{QUOTA}?{}={first}", limits::AT);
    let (s, b) = api(&sub1, "POST", &late, for_streams(1)).await;
    let is = (s, &b["superseded"], limits::at_of(&b));
    assert_eq!(is, (200, &json!(true), second), "{b}");
    let key = cat::quota_key("streams", TENANT);
    let c = catalog_leader(&nodes).await.catalog.as_ref().expect("led");
    let w = CatalogWrite {
        key: key.clone(),
        value: streams(1).at(first).row(),
        if_version: None,
    };
    assert!(write_row(&**c, w).await, "the older row is in the catalog");
    let all: Vec<&Node> = nodes.iter().collect();
    let end = Instant::now() + Duration::from_secs(60);
    loop {
        report_all(&all).await;
        let (row, _) = catalog_row(&nodes, &key).await.expect("a row");
        if limits::at_of(&row) == second {
            break;
        }
        assert!(Instant::now() < end, "the older row stays: {row}");
    }
    each_holds(&nodes, &[streams(2)]).await;

    let ahead = second + 3_600_000_000;
    let path = format!("{QUOTA}?{}={ahead}", limits::AT);
    let (s, b) = api(&sub1, "POST", &path, for_streams(3)).await;
    assert_eq!((s, limits::at_of(&b)), (200, ahead), "{b}");
    let last = limits::at_of(&changed(r, QUOTA, for_streams(4)).await);
    assert!(last > ahead, "{last} is later than {ahead}");
    each_holds(&nodes, &[streams(4)]).await;
    close(nodes).await;
    let _ = std::fs::remove_dir_all(&root);
}

/// The grants of a tenant that was removed are in no sub-cluster, and the
/// catalog does not bring them back. A grant given afterwards counts. Until
/// 2026-12-23 the ephemeral grant stayed in the catalog, and every node took
/// it from there again.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_removed_tenants_grants_are_gone_everywhere() {
    let (root, nodes) = two_sub_clusters("limits-removed").await;
    let r = &nodes[0].router;
    let rows = QuotaGrant {
        enabled: true,
        max_rows: Some(5),
        ..QuotaGrant::default()
    };
    let mut want = Vec::new();
    for kind in limits::KINDS {
        let body = json!({"kind": limits::kind_name(kind), "maxRows": 5});
        changed(r, QUOTA, body).await;
        want.push(granted(kind, rows.clone()));
    }
    want.sort();
    each_holds(&nodes, &want).await;

    let (s, b) = api(&**r, "DELETE", REMOVAL, Value::Null).await;
    let is = (s, b["done"].as_bool(), b["tenant"].as_str());
    assert_eq!(is, (200, Some(true), Some(TENANT)), "{b}");
    each_holds(&nodes, &[]).await;
    report_all(&nodes.iter().collect::<Vec<_>>()).await;
    for n in &nodes {
        assert_eq!(held(&n.data), [], "node {}", n.id);
        let ctl = n.router.ephemeral_control().expect("its store is read");
        assert!(ctl.grants.is_empty(), "node {}: {:?}", n.id, ctl.grants);
    }
    for kind in limits::KINDS {
        let key = cat::quota_key(limits::kind_name(kind), TENANT);
        let (row, _) = catalog_row(&nodes, &key).await.expect("a row");
        assert!(limits::is_removed(&row), "{key}: {row}");
    }

    changed(r, QUOTA, for_streams(1)).await;
    each_holds(&nodes, &[streams(1)]).await;
    close(nodes).await;
    let _ = std::fs::remove_dir_all(&root);
}

/// A report waits for the answer of every member of the catalog, and one can be
/// slow: what the others said is old by then. A grant that it still names, of a
/// tenant that was removed meanwhile, is not written again.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_old_copy_of_the_catalog_brings_no_removed_grant_back() {
    let (root, nodes) = two_sub_clusters("limits-old-copy").await;
    changed(&nodes[0].router, QUOTA, for_streams(3)).await;
    each_holds(&nodes, &[streams(3)]).await;
    // Routers of the nodes of sub-cluster 1 that read the catalog now, and not
    // again before the tenant is gone.
    let way = Way::new(|_| Fate::Lands);
    let there = nodes[SUB0.len()..].iter();
    let routers = join_all(there.map(|n| router_over(n, &way))).await;
    let (s, b) = api(&*nodes[0].router, "DELETE", REMOVAL, Value::Null).await;
    assert_eq!(s, 200, "{b}");
    each_holds(&nodes, &[]).await;

    let key = cat::quota_key("streams", TENANT);
    for r in &routers {
        let view = r.cluster_view().expect("a view");
        let copy = view.copy();
        let row = &copy.limits[&key].value;
        assert!(!limits::is_removed(row), "an old copy: {row}");
        r.level_limits(view).await;
    }
    for n in &nodes {
        assert_eq!(held(&n.data), [], "node {}", n.id);
    }
    drop(routers);
    close(nodes).await;
    let _ = std::fs::remove_dir_all(&root);
}

/// A sub-cluster that is down does not take a change. The answer says so, and
/// that nothing will bring it there when the catalog did not take it either.
/// Once the catalog has it, the change is there with the first report of the
/// sub-cluster after it came back. Until 2026-12-23 the answer was a plain 200
/// every time.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_change_that_a_sub_cluster_did_not_take_is_said_and_comes_later() {
    let root = scratch("limits-down");
    let ports = node_ports();
    let mut nodes = open_nodes(&root, &ports, SUB0, 0, SUB0).await;
    nodes.extend(open_nodes(&root, &ports, SUB1, 1, SUB1).await);
    let all: Vec<&Node> = nodes.iter().collect();
    ready(&all).await;
    report_all(&all).await;
    close(nodes.split_off(SUB0.len())).await;

    let way = Way::new(|_| Fate::Refused);
    let r = router_over(&nodes[0], &way).await;
    let b = refused(&r, "POST", QUOTA, for_streams(1)).await;
    assert_eq!(b["missingIn"], json!([1]), "{b}");
    let said = b["error"].as_str().expect("a text");
    assert!(
        said.contains("sub-cluster 1") && said.contains("catalog"),
        "{said}"
    );
    // A removal begins at the catalog: without it nothing is deleted.
    let removal = ApiReq {
        method: "DELETE".into(),
        path: "/api/v1/resources/tenant".into(),
        query: None,
        body: Vec::new(),
    };
    let out = until_answered(ctx(), |cx| r.api(cx, removal.clone())).await;
    let out = out.expect("an answer");
    assert_eq!(out.status, 503, "{}", out.body);
    each_holds(&nodes, &[streams(1)]).await;

    way.set(|_| Fate::Lands);
    let (s, b) = api(&*r, "POST", QUOTA, for_streams(2)).await;
    let is = (s, &b["pendingSubClusters"], &b["pendingCatalog"]);
    assert_eq!(is, (200, &json!([1]), &Value::Null), "{b}");
    drop(r);

    nodes.extend(open_nodes(&root, &ports, SUB1, 1, SUB1).await);
    ready(&nodes.iter().collect::<Vec<_>>()).await;
    each_holds(&nodes, &[streams(2)]).await;
    close(nodes).await;
    let _ = std::fs::remove_dir_all(&root);
}

/// Raft groups of a cluster without sub-clusters, and so without a catalog: a
/// tenant group and a namespace group on this node, and a group whose nodes
/// cannot be reached. Every group has a change, and a removed tenant is gone
/// from every group. The one that was not reached is named. Until 2026-12-23
/// the tenant's group alone took a grant, and nothing said so.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_group_without_a_catalog_has_them() {
    let dir = scratch("limits-groups");
    let pins = Arc::new(HashMap::new());
    let mut groups = Vec::new();
    for g in 0..2 {
        let f = RaftFacade::open_group_for_test(
            &build_ctx(&dir),
            BatcherConfig::from_env(),
            placement_with(g, 1, 1, &pins),
            group_place(g, 1, &pins),
        )
        .unwrap_or_else(|e| panic!("open group {g}: {e}"));
        groups.push(Arc::new(f));
    }
    let here = || groups.iter().map(|f| f.clone() as Arc<dyn Rsm>);
    let r = GroupRouter::with_namespaces(here().collect(), 1, HashMap::new());
    changed(&r, QUOTA, for_streams(1)).await;
    changed(&r, limits::EPHEMERAL_ROUTE, json!({"enabled": false})).await;
    let mut want = vec![streams(1), off(Switches::KEY_EPHEMERAL)];
    want.sort();
    for (g, f) in groups.iter().enumerate() {
        assert_eq!(held(f), want, "group {g}");
    }
    let (s, b) = api(&r, "DELETE", REMOVAL, Value::Null).await;
    assert_eq!((s, &b["done"]), (200, &json!(true)), "{b}");
    for (g, f) in groups.iter().enumerate() {
        assert_eq!(held(f), [off(Switches::KEY_EPHEMERAL)], "group {g}");
    }
    drop(r);

    let away: Arc<dyn Rsm> = Arc::new(RemoteGroup::new(2, Vec::new(), Some(TOKEN.into())));
    let three = here().chain([away]).collect();
    let r = GroupRouter::with_remote(three, vec![true, true, false], 1, HashMap::new());
    for (method, path) in [("POST", QUOTA), ("DELETE", REMOVAL)] {
        let b = refused(&r, method, path, for_streams(2)).await;
        assert_eq!(b["missingIn"], json!([2]), "{b}");
        let said = b["error"].as_str().expect("a text");
        assert!(said.contains("raft group 2"), "{said}");
        let there: Vec<bool> = groups
            .iter()
            .map(|f| held(f).contains(&streams(2)))
            .collect();
        assert_eq!(there, [method == "POST"; 2], "after {method} {path}");
    }

    drop(r);
    for mut f in groups {
        let end = Instant::now() + Duration::from_secs(10);
        let f = loop {
            match Arc::try_unwrap(f) {
                Ok(f) => break f,
                Err(back) => {
                    assert!(Instant::now() < end, "a group is still shared");
                    f = back;
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            }
        };
        f.shutdown().await;
    }
    let _ = std::fs::remove_dir_all(&dir);
}
