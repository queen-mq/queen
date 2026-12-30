//! A namespace placed in the sub-cluster where it lives already: the placement
//! is recorded, and a move of its tenant's home leaves the namespace there.

use super::*;

use std::sync::atomic::AtomicBool;

use crate::rsm::facade::groups::mover::{self, MoveGroups, MoveOptions};
use crate::rsm::facade::TimersReq;
use crate::rsm::moving::{MoveOp, MoveReq, MoveSpec, OwnerRow};
use crate::rsm::planner::catalog::CatalogOp;
use crate::rsm::tests::moving::given_names::Reached;
use crate::rsm::tests::moving::rows_of;

/// A second step across namespaces, beside [`OPEN_STEP`].
const OWN_STEP: &str = "0193b1c2-0000-7000-8000-00000000f0ab";

/// `PUT /api/v1/namespaces/<ns>` with `body`, through node `n`.
async fn place(n: &Node, ns: &str, body: Value) -> (u16, Value) {
    let path = format!("/api/v1/namespaces/{ns}");
    api(&*n.router, "PUT", &path, body).await
}

/// What a placement that is recorded answers.
fn recorded(ns: &str, at: usize) -> (u16, Value) {
    let says = json!({"namespace": ns, "subCluster": at, "group": at, "declared": true});
    (200, says)
}

/// Namespace `ns` is placed in `at`, where it lives, through node `n`: the
/// same answer by either way to name the place.
async fn placed(n: &Node, ns: &str, at: usize) {
    for by in ["subCluster", "group"] {
        let out = place(n, ns, json!({ by: at })).await;
        assert_eq!(out, recorded(ns, at), "{ns} by {by} via node {}", n.id);
    }
}

/// Every node says that a row of its own places namespace `ns` in `at`. Until
/// 2026-12-25 a node that could not read the tenant's catalog answered from the
/// one it had read last.
async fn placed_in(nodes: &[Node], ns: &str, at: usize) {
    let path = format!("/api/v1/namespaces/{ns}");
    for n in nodes {
        let (s, b) = api(&*n.router, "GET", &path, Value::Null).await;
        let says = (s, &b["subCluster"], &b["declared"]);
        assert_eq!(says, (200, &json!(at), &json!(true)), "node {}: {b}", n.id);
    }
}

/// Queue `queue` of namespace `ns`, configured through node `n`.
pub(super) async fn configured(n: &Node, queue: &str, ns: &str) {
    let body = json!({"queue": queue, "namespace": ns});
    let (s, b) = api(&*n.router, "POST", "/api/v1/configure", body).await;
    assert!(s < 300, "configure {queue}: {s} {b}");
}

/// Move `id` ends as `step`, and every node hears of it.
async fn ended(nodes: &[Node], id: &str, step: &str) {
    let row = move_row(nodes, id, cat::MoveRow::ended).await;
    assert_eq!(row.step, step, "{row:?}");
    report_all(&nodes.iter().collect::<Vec<_>>()).await;
}

/// Start moving the tenant's home to sub-cluster `to`: the move's id. The
/// fifth node drives it.
async fn start_home(nodes: &[Node], to: usize) -> String {
    let (r, body) = (&*nodes[4].router, json!({"tenant": TENANT, "to": to}));
    let (s, b) = api(r, "POST", "/api/v1/cluster/homes/move", body).await;
    assert_eq!(s, 201, "{b}");
    b["id"].as_str().expect("an id").to_string()
}

/// The tenant's home moves to sub-cluster `to`: the move's id.
async fn move_home(nodes: &[Node], to: usize) -> String {
    let id = start_home(nodes, to).await;
    ended(nodes, &id, "keeping").await;
    id
}

/// Message `txn` is pushed into `queue` through node `n`.
pub(super) async fn pushed(n: &Node, queue: &str, txn: &str) {
    let items = json!([{"queue": queue, "partition": "p0", "payload": {"txn": txn},
                        "transactionId": txn}]);
    let out = push(&*n.router, items).await;
    let taken = matches!(&out, Ok(o) if o.body.contains("queued"));
    assert!(taken, "{txn} into {queue} via node {}: {out:?}", n.id);
}

/// Node `n` gives a new consumer group of `queue` each message of `txns`. A
/// new group for each try: a pop whose answer was lost holds what it took.
pub(super) async fn popped(n: &Node, queue: &str, txns: &[&str]) {
    let end = Instant::now() + Duration::from_secs(60);
    loop {
        let group = format!("g-{}", SEQ.fetch_add(1, Ordering::Relaxed));
        let req = pop_all(queue, &group);
        let out = until_answered(ctx(), |cx| n.router.pop_wildcard(cx, req.clone())).await;
        let got = out.map_or_else(|e| format!("{e:?}"), |o| o.body);
        if txns.iter().all(|t| got.contains(&format!("\"{t}\""))) {
            return;
        }
        assert!(
            Instant::now() < end,
            "{txns:?} of {queue} via node {}: {got}",
            n.id
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// A timer that pushes message `txn` into `billing.orders` after `ms`, set
/// through node `n`.
async fn timer(n: &Node, txn: &str, ms: u64) {
    let op = json!({"op": "schedule", "queue": "billing.orders", "timerKey": txn,
                    "partition": "p0", "delayMs": ms, "txn": txn, "payload": "e30="});
    let req = TimersReq {
        ops: vec![op],
        producer_sub: None,
    };
    let set = until_answered(ctx(), |cx| n.router.timers_apply(cx, req.clone())).await;
    assert!(set.is_ok(), "{txn} via node {}: {set:?}", n.id);
}

/// Order `k`, pushed and then handled as one step of stream query `query`
/// through node `n`: its state, its message to the sink and its ack. The
/// partition's id.
pub(super) async fn cycle(n: &Node, query: &str, k: u64) -> String {
    let (r, via) = (&n.router, format!("order {k} via node {}", n.id));
    assert!(push_order(r, k).await, "{via}");
    let end = Instant::now() + Duration::from_secs(60);
    let got: Value = loop {
        let mut req = pop_all("billing.orders", "streams.sums");
        req.wait = true;
        match r.pop_wildcard(ctx(), req).await {
            Ok(out) if !out.empty => break serde_json::from_str(&out.body).expect("json"),
            out => assert!(Instant::now() < end, "{via}: no message: {:?}", out.err()),
        }
    };
    let pid = got["partitionId"]
        .as_str()
        .expect("a partition")
        .to_string();
    let count = got["messages"].as_array().map_or(0, Vec::len);
    let step = json!({"query_id": query, "partition_id": pid, "consumer_group": "streams.sums",
        "state_ops": [{"type": "upsert", "key": "last", "value": {"n": k}}],
        "push_items": [{"queue": "billing.sums", "partition": "p0", "payload": {"n": k}}],
        "ack": {"leaseId": got["leaseId"], "status": "completed", "count": count}});
    let (s, b) = api(&**r, "POST", "/streams/v1/cycle", step).await;
    assert_eq!((s, &b["success"]), (200, &json!(true)), "{via}: {b}");
    pid
}

/// Sub-cluster 0 on one node, which is no member of the catalog. Nobody runs
/// that: the node goes by the list on its disk, as one that starts again while
/// the catalog is down.
async fn one_node(tag: &str) -> (PathBuf, Node) {
    const ONE: &[u64] = &[4];
    let root = scratch(tag);
    let sub = cat::SubClusterRow {
        id: 0,
        state: SubState::Active,
        created_us: 1,
        retired_us: None,
    };
    let mut list = cat::CatalogCopy::default();
    list.subs.insert(0, sub);
    let dir = root.join("node-4");
    std::fs::create_dir_all(&dir).expect("node dir");
    list.save(&dir.join("catalog-copy.json"))
        .expect("the list on the disk");
    let node = open_nodes(&root, &node_ports(), ONE, 0, ONE)
        .await
        .remove(0);
    ready(&[&node]).await;
    (root, node)
}

/// What group `g` says of `billing`, and of the tenant's home.
async fn rows(g: &dyn Rsm) -> [Option<OwnerRow>; 2] {
    [owner_row(g, "billing").await, owner_row(g, "").await]
}

/// No group was given a write of a namespace it does not serve, and the nodes
/// close.
async fn done(root: PathBuf, nodes: Vec<Node>) {
    let hits: u64 = nodes.iter().map(|n| n.data.backstop_hits()).sum();
    assert_eq!(hits, 0);
    close(nodes).await;
    let _ = std::fs::remove_dir_all(&root);
}

/// Seen in two Jepsen runs of 2026-12-23: a namespace was placed in the
/// sub-cluster where it lived as a part of its tenant's home. The answer was
/// 200, and nothing was recorded: the home moved later and took the namespace
/// along. It stays now, with its queues, KV, aliases, timers and streams, and
/// every node of both sub-clusters reaches it there.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_namespace_placed_where_it_lives_stays_when_its_home_moves() {
    let (root, nodes) = two_sub_clusters("placed-home").await;
    for g in [0, 1] {
        let body = json!({"tenant": TENANT, "kind": "streams", "enabled": true});
        let at = group_through(&nodes, g);
        let (s, b) = api(&at, "POST", "/api/v1/resources/quota", body).await;
        assert!(s < 300, "a grant in {g}: {s} {b}");
    }
    billing_at_home(&nodes).await;
    configured(&nodes[0], "billing.sums", "billing").await;
    let body = json!({"name": "sums", "source_queue": "billing.orders",
                      "sink_queue": "billing.sums", "config_hash": "h1"});
    let (s, b) = api(&*nodes[0].router, "POST", "/streams/v1/queries", body).await;
    assert_eq!(s, 200, "{b}");
    let query = b["query_id"].as_str().expect("an id").to_string();
    let pid = cycle(&nodes[0], &query, 1).await;
    // A queue of the namespace by its name alone: its first push makes it.
    pushed(&nodes[0], "billing.early", "early-1").await;
    // A KV namespace that is `billing`'s by an alias.
    let path = "/api/v1/namespaces/billing/aliases";
    let body = json!({"kv": ["rates"]});
    let (s, b) = api(&*nodes[0].router, "PUT", path, body).await;
    assert_eq!(s, 200, "{b}");
    let put = |ns: &str| json!({"op": "put", "ns": ns, "key": "eur", "value": 7, "forever": true});
    kv(&*nodes[0].router, json!([put("billing"), put("rates")]))
        .await
        .expect("a KV write");
    timer(&nodes[0], "tm-before", 3_000).await;

    placed(&nodes[4], "billing", 0).await;
    placed_in(&nodes, "billing", 0).await;
    move_home(&nodes, 1).await;
    placed_in(&nodes, "billing", 0).await;

    timer(&nodes[4], "tm-after", 1).await;
    let get = |ns: &str| json!({"op": "get", "ns": ns, "key": "eur"});
    for (k, n) in nodes.iter().enumerate() {
        assert!(push_order(&n.router, 10 + k as u64).await, "node {}", n.id);
        let got = kv(&*n.router, json!([get("billing"), get("rates")]))
            .await
            .expect("a KV read");
        for row in &got.results {
            assert_eq!(row["value"], 7, "via node {}: {:?}", n.id, got.results);
        }
    }
    let orders = ["o-1", "o-10", "o-15", "tm-before", "tm-after"];
    for (before, k, n) in [(1, 20, &nodes[1]), (20, 21, &nodes[4])] {
        popped(n, "billing.orders", &orders).await;
        popped(n, "billing.early", &["early-1"]).await;
        let ask = json!({"query_id": query, "partition_id": pid, "keys": ["last"]});
        let (s, b) = api(&*n.router, "POST", "/streams/v1/state/get", ask).await;
        assert_eq!(b["rows"][0]["value"]["n"], before, "node {}: {s} {b}", n.id);
        cycle(n, &query, k).await;
    }
    // The new home names it, and holds nothing of it.
    let row = owner_row(&group_through(&nodes, 1), "billing").await;
    assert_eq!(row.map(|r| r.group), Some(0));
    let home = leading(&nodes[3..]).await;
    assert_eq!(rows_of(&home.data, "billing"), HashMap::new());
    done(root, nodes).await;
}

/// The same call again answers the same and changes nothing, through any node
/// and by either way to name the place, also for a namespace that a move
/// brought where it is. A later move of a placed namespace still starts.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn placing_a_namespace_again_changes_nothing() {
    let (root, nodes) = two_sub_clusters("placed-again").await;
    billing_at_home(&nodes).await;
    assert!(push_order(&nodes[0].router, 1).await);
    let out = place(&nodes[0], "billing", json!({"group": 0})).await;
    assert_eq!(out, recorded("billing", 0));
    let first = rows(&group_through(&nodes, 0)).await;
    let up = Some(OwnerRow::active(0, 2));
    assert_eq!(first, [up.clone(), up]);
    for n in &nodes {
        placed(n, "billing", 0).await;
    }
    assert_eq!(rows(&group_through(&nodes, 0)).await, first);

    let (s, b) = place(&nodes[4], "billing", json!({"subCluster": 1})).await;
    assert_eq!(s, 202, "{b}");
    ended(&nodes, b["move"].as_str().expect("a move"), "keeping").await;
    placed_in(&nodes, "billing", 1).await;
    let there = rows(&group_through(&nodes, 1)).await;
    let at = there[0].as_ref().map(|r| (r.group, r.version));
    assert_eq!(at, Some((1, 3)));
    for n in &nodes {
        placed(n, "billing", 1).await;
    }
    assert_eq!(rows(&group_through(&nodes, 1)).await, there);
    for (k, n) in [(2, &nodes[1]), (3, &nodes[4])] {
        assert!(push_order(&n.router, k).await, "via node {}", n.id);
    }
    for n in [&nodes[1], &nodes[4]] {
        popped(n, "billing.orders", &["o-1", "o-2", "o-3"]).await;
    }
    done(root, nodes).await;
}

/// A placement writes a row only where there is none, and raises the version
/// of the namespace and of its home, so that a move surveyed before is refused.
/// A row that is there stays as it is: one that places the namespace here is
/// the placement, and one of a namespace that leaves, arrives, has left or
/// lives elsewhere refuses it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_placement_changes_no_row_that_is_there() {
    let (root, node) = one_node("placed-rows").await;
    let g = &node.data;
    let place = |secs: u64, ns: &str| {
        let cx = ReqCtx::new(TENANT, Deadline::after(Duration::from_secs(secs)));
        let namespace = ns.to_string();
        g.catalog_change(cx, CatalogOp::PlaceHere { namespace })
    };
    place(15, "billing").await.expect("placed");
    let up = Some(OwnerRow::active(0, 2));
    assert_eq!(rows(&**g).await, [up.clone(), up]);
    let max = i64::MAX;
    for (row, taken) in [
        (json!({"group": 0, "version": 7}), true),
        (
            json!({"group": 0, "version": 7, "state": "frozen", "move": "m-1", "to": 1,
                   "deadlineUs": max}),
            false,
        ),
        (
            json!({"group": 1, "version": 7, "state": "arriving", "move": "m-1", "from": 1}),
            false,
        ),
        (
            json!({"group": 1, "version": 7, "state": "moved", "move": "m-1",
                   "keepUntilUs": max}),
            false,
        ),
        (json!({"group": 1, "version": 7}), false),
    ] {
        set_owner_row(g, "billing", |_| Some(row.clone())).await;
        let before = rows(&**g).await;
        // A frozen namespace is waited for until the call's deadline.
        let out = place(if taken { 15 } else { 1 }, "billing").await;
        assert_eq!(out.is_ok(), taken, "{row}: {out:?}");
        assert_eq!(rows(&**g).await, before, "{row}");
    }
    for ns in ["", "queen-x", "Billing"] {
        let out = place(15, ns).await;
        let no = matches!(&out, Err(RsmError::Rejected { code, .. }) if code == "bad_request");
        assert!(no, "{ns:?}: {out:?}");
    }
    close(vec![node]).await;
    let _ = std::fs::remove_dir_all(&root);
}

/// While move `id` takes namespace `ns` away from sub-cluster `at`, where it
/// lives, a call that places it there is refused, with what to do, by either
/// way to name the place. Then the move is cancelled, through the node that
/// drives it.
async fn refused_then_cancelled(nodes: &[Node], id: &str, ns: &str, at: usize) {
    let row = move_row(nodes, id, |m| m.step == "following").await;
    assert_eq!(row.step, "following", "{row:?}");
    let cancel = format!("/api/v1/cluster/moves/{id}/cancel");
    let (code, by) = (json!("move_running"), json!(id));
    for way in ["subCluster", "group"] {
        let (s, b) = place(&nodes[1], ns, json!({ way: at })).await;
        assert_eq!((s, &b["code"], &b["move"]), (409, &code, &by), "{b}");
        let says = b["error"].as_str().unwrap_or_default();
        assert!(says.contains(&cancel), "it says what to do: {says}");
    }
    let (s, b) = api(&*nodes[4].router, "POST", &cancel, Value::Null).await;
    assert_eq!(s, 200, "{b}");
}

/// A move that takes the namespace away, its home's or its own, refuses its
/// placement, and says how to keep the namespace. Until 2026-12-23 the answer
/// was 200, and the move took the namespace along. Once the move is called
/// off, the same call places it.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_move_that_takes_the_namespace_away_refuses_its_placement() {
    let (root, nodes) = two_sub_clusters("placed-while-moving").await;
    // `billing` is a part of the home, which moves.
    billing_held_before_a_freeze(&nodes).await;
    assert!(push_order(&nodes[0].router, 1).await);
    let id = start_home(&nodes, 1).await;
    refused_then_cancelled(&nodes, &id, "billing", 0).await;
    let_freeze(&nodes).await;
    ended(&nodes, &id, "calledOff").await;
    placed(&nodes[1], "billing", 0).await;

    // `ledger` lives away from its home and moves there, held before its
    // freeze in the same way.
    let (s, b) = place(&nodes[0], "ledger", json!({"group": 1})).await;
    assert!(s < 300, "{s} {b}");
    let g1 = group_through(&nodes, 1);
    let part = json!({"kv": [{"op": "put", "ns": "ledger", "key": "own", "value": 1,
                              "forever": true}]});
    let vote = until_answered(ctx(), |cx| prepare_part(&g1, cx, OWN_STEP, &part)).await;
    assert_eq!(vote.expect("prepare")["vote"], "yes");
    let (s, b) = place(&nodes[4], "ledger", json!({"subCluster": 0})).await;
    assert_eq!(s, 202, "{b}");
    let id = b["move"].as_str().expect("a move").to_string();
    refused_then_cancelled(&nodes, &id, "ledger", 1).await;
    finish_part(&g1, OWN_STEP, true, &part).await;
    ended(&nodes, &id, "calledOff").await;
    placed(&nodes[1], "ledger", 1).await;

    // The home moves then, and leaves both where they were placed.
    move_home(&nodes, 1).await;
    placed_in(&nodes, "billing", 0).await;
    placed_in(&nodes, "ledger", 1).await;
    for n in [&nodes[1], &nodes[4]] {
        popped(n, "billing.orders", &["o-1"]).await;
    }
    done(root, nodes).await;
}

/// A placement and a move that start at the same moment do not see each other
/// in the catalog. The placement holds: the move is called off at its freeze,
/// and nothing of the namespace stays where it was copied to. So at each moment
/// of a home's move, and for the namespace's own. Until 2026-12-23 the
/// placement was answered 200 and the move took the namespace along.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_placement_calls_off_a_move_that_did_not_see_it() {
    /// Whether the move is at the moment of the placement: at this call.
    type When = fn(&MoveReq) -> bool;
    let freeze: When = |r| matches!(r, MoveReq::Write(MoveOp::Freeze { .. }));
    let races: [(&str, &str, When); 4] = [
        ("", "early", |r| matches!(r, MoveReq::Records { .. })),
        ("", "copied", |r| matches!(r, MoveReq::Changes { .. })),
        ("", "late", freeze),
        ("own", "own", freeze),
    ];
    let (root, nodes) = two_sub_clusters("placed-in-a-race").await;
    for (_, ns, _) in races {
        let (queue, txn) = (format!("{ns}.log"), format!("{ns}-1"));
        configured(&nodes[0], &queue, ns).await;
        pushed(&nodes[0], &queue, &txn).await;
    }
    for (moving, ns, when) in races {
        let hook = Arc::new((tokio::sync::Notify::new(), tokio::sync::Notify::new()));
        let (waits, met) = (hook.clone(), AtomicBool::new(false));
        let source: Arc<dyn Rsm> = Arc::new(group_through(&nodes, 0));
        let groups = MoveGroups {
            source: through(&source, move |g, cx, req| {
                let hook = waits.clone();
                let now = when(&req) && !met.swap(true, Ordering::SeqCst);
                Box::pin(async move {
                    if now {
                        hook.0.notify_one();
                        hook.1.notified().await;
                    }
                    // The time the driver gave its call may be over by now.
                    let deadline = Deadline::after(Duration::from_secs(15));
                    g.moving(ReqCtx { deadline, ..cx }, req).await
                })
            }),
            target: Arc::new(group_through(&nodes, 1)),
            home: Arc::new(group_through(&nodes, 0)),
        };
        let spec = MoveSpec {
            id: format!("m-{ns}"),
            tenant: TENANT.into(),
            namespace: moving.into(),
            from: 0,
            to: 1,
            version: 0,
        };
        let mv = tokio::spawn(async move {
            mover::run(&groups, spec, MoveOptions::default(), &|_p| {}).await
        });
        tokio::time::timeout(Duration::from_secs(60), hook.0.notified())
            .await
            .expect("the move comes that far");
        placed(&nodes[4], ns, 0).await;
        hook.1.notify_one();
        let off = mv.await.expect("join").expect_err("it is called off");
        assert_eq!(off.code, "move_not_here", "{ns}: {}", off.message);
        let there = leading(&nodes[3..]).await;
        assert_eq!(rows_of(&there.data, ns), HashMap::new(), "{ns}");
    }
    move_home(&nodes, 1).await;
    for (_, ns, _) in races {
        placed_in(&nodes, ns, 0).await;
        let (queue, txn) = (format!("{ns}.log"), format!("{ns}-1"));
        for n in [&nodes[1], &nodes[4]] {
            popped(n, &queue, &[txn.as_str()]).await;
        }
    }
    done(root, nodes).await;
}

/// A namespace nobody has used yet is placed too: its first queue is made
/// where it was placed, after the home has left. `"auto"` records the place
/// as well when it picks the one where the namespace lives. Until 2026-12-23
/// both were forgotten.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_namespace_with_no_queue_yet_is_placed_too() {
    let (root, nodes) = two_sub_clusters("placed-empty").await;
    placed(&nodes[4], "ledger", 0).await;
    move_home(&nodes, 1).await;
    placed_in(&nodes, "ledger", 0).await;
    configured(&nodes[4], "ledger.entries", "ledger").await;
    pushed(&nodes[1], "ledger.entries", "l-1").await;
    pushed(&nodes[4], "ledger.entries", "l-2").await;
    for n in [&nodes[1], &nodes[4]] {
        popped(n, "ledger.entries", &["l-1", "l-2"]).await;
    }
    let (here, home) = (leading(&nodes[..3]).await, leading(&nodes[3..]).await);
    assert!(!rows_of(&here.data, "ledger").is_empty());
    assert_eq!(rows_of(&home.data, "ledger"), HashMap::new());

    // Sub-cluster 0 takes no more namespaces: "auto" picks 1, the home's.
    let key = cat::sub_key(0);
    let (mut value, version) = catalog_row(&nodes, &key).await.expect("a row");
    value["state"] = json!("retired");
    let w = CatalogWrite {
        key,
        value,
        if_version: Some(version),
    };
    let catalog = catalog_leader(&nodes).await.catalog.as_ref().expect("led");
    assert!(write_row(&**catalog, w).await);
    let out = place(&nodes[1], "audit", json!({"subCluster": "auto"})).await;
    assert_eq!(out, recorded("audit", 1));
    placed_in(&nodes, "audit", 1).await;
    let row = owner_row(&group_through(&nodes, 1), "audit").await;
    // Its feed was the home's until now: a reader of it keeps its place.
    let home = owner_row(&group_through(&nodes, 1), "").await;
    let feed = home.expect("the home's row").feed;
    assert!(feed.is_some(), "the home came by a move");
    let placed = OwnerRow {
        feed,
        ..OwnerRow::active(1, 2)
    };
    assert_eq!(row, Some(placed));
    done(root, nodes).await;
}

/// The home goes to the other sub-cluster and comes back, by an undo. What was
/// placed in either stays there. A queue first used at the new home under the
/// name of the namespace that stayed behind is the home's and goes back with
/// it. Until 2026-12-23 it was labelled as that namespace's: the home left it
/// behind, where no node looks for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_home_that_goes_back_leaves_what_was_placed_meanwhile() {
    let (root, nodes) = two_sub_clusters("placed-undo").await;
    billing_at_home(&nodes).await;
    assert!(push_order(&nodes[0].router, 1).await);
    configured(&nodes[0], "audit.log", "audit").await;
    pushed(&nodes[0], "audit.log", "a-1").await;
    placed(&nodes[1], "billing", 0).await;
    let id = move_home(&nodes, 1).await;
    placed(&nodes[1], "audit", 1).await;
    pushed(&nodes[4], "billing.new", "new-1").await;
    // Made by its first pop, which is answered once the queue is there.
    let first = pop_all("billing.popped", "g-first");
    let out = until_answered(ctx(), |cx| nodes[1].router.pop_wildcard(cx, first.clone())).await;
    assert!(out.expect("an answer").empty, "nobody pushed to it");
    pushed(&nodes[4], "billing.popped", "popped-1").await;

    let undo = format!("/api/v1/cluster/moves/{id}/undo");
    let (s, b) = api(&*nodes[4].router, "POST", &undo, Value::Null).await;
    assert_eq!(s, 201, "{b}");
    ended(&nodes, b["id"].as_str().expect("an id"), "keeping").await;
    placed_in(&nodes, "billing", 0).await;
    placed_in(&nodes, "audit", 1).await;
    for n in [&nodes[1], &nodes[4]] {
        popped(n, "billing.orders", &["o-1"]).await;
        popped(n, "audit.log", &["a-1"]).await;
        popped(n, "billing.new", &["new-1"]).await;
        popped(n, "billing.popped", &["popped-1"]).await;
    }
    let home = leading(&nodes[..3]).await;
    assert_eq!(rows_of(&home.data, "audit"), HashMap::new());
    done(root, nodes).await;
}

/// A queue nobody made, first popped under the name of a namespace whose moved
/// copy is still kept here, is the home's. Until 2026-12-23 it was labelled as
/// the namespace's: the guard refused the registration of its group at every
/// checkpoint, and with it whatever the same checkpoint carried, so no first
/// pop of any queue was answered.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_first_pop_named_after_a_moved_namespace_holds_nothing_up() {
    let (root, node) = one_node("placed-first-pop").await;
    configured(&node, "billing.orders", "billing").await;
    configured(&node, "audit.log", "audit").await;
    let op = CatalogOp::PlaceHere {
        namespace: "billing".into(),
    };
    node.data.catalog_change(ctx(), op).await.expect("placed");
    // As a move to sub-cluster 1 leaves it, for its keep time.
    let left = json!({"group": 1, "version": 3, "state": "moved", "move": "m-1",
                      "keepUntilUs": i64::MAX});
    set_owner_row(&node.data, "billing", |_| Some(left.clone())).await;
    for queue in ["billing.late", "audit.log"] {
        let mut first = pop_all(queue, "g-first");
        first.auto_ack = true;
        let out = until_answered(ctx(), |cx| node.data.pop_wildcard(cx, first.clone())).await;
        let out = out.unwrap_or_else(|e| panic!("a first pop of {queue}: {e:?}"));
        assert!(out.empty, "{queue}: {}", out.body);
    }
    for queue in ["billing.late", "audit.log"] {
        pushed(&node, queue, "m-1").await;
        popped(&node, queue, &["m-1"]).await;
    }
    close(vec![node]).await;
    let _ = std::fs::remove_dir_all(&root);
}

/// A move starts where the namespace is now. Node 4 knows `ledger` as a part of
/// the tenant's home, sub-cluster 0, from before it was placed in 1. While the
/// home does not let node 4 read the catalog, a move to 0 is to be asked for
/// again. Until 2026-12-25 it was refused for good, as `ledger` was "already"
/// in 0; and a move to a third one would have started from there.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_move_is_not_started_by_an_old_catalog() {
    let (root, nodes) = two_sub_clusters("unread-move").await;
    let r = &*nodes[3].router;
    let (s, b) = api(r, "GET", "/api/v1/namespaces", Value::Null).await;
    assert_eq!(s, 200, "{b}");
    let home = Reached::over(Arc::new(group_through(&nodes, 0)));
    let unread = home.unread.clone();
    unread.store(true, Ordering::Relaxed);
    r.set_group(0, Arc::new(home), false);
    let (s, b) = place(&nodes[0], "ledger", json!({"group": 1})).await;
    assert_eq!(s, 200, "{b}");

    let to_the_home = json!({"tenant": TENANT, "namespaces": ["ledger"], "to": 0});
    let req = ApiReq {
        method: "POST".into(),
        path: "/api/v1/cluster/moves".into(),
        query: None,
        body: to_the_home.to_string().into_bytes(),
    };
    let out = r.api(ctx(), req).await.expect("an answer");
    assert_eq!(out.status, 503, "{}", out.body);

    unread.store(false, Ordering::Relaxed);
    let (s, b) = api(r, "POST", "/api/v1/cluster/moves", to_the_home).await;
    assert_eq!(s, 201, "{b}");
    let id = b["id"].as_str().expect("an id");
    ended(&nodes, id, "keeping").await;
    assert_eq!(move_row(&nodes, id, |_| true).await.from, 1);
    done(root, nodes).await;
}
