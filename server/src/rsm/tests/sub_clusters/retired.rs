//! The retirement of a sub-cluster. A 200 says that nothing lives there: its
//! nodes go, and their disks with them. So the sub-cluster says itself what
//! lives there, before its state is written and once more after.

use super::*;

use std::sync::atomic::{AtomicBool, AtomicUsize};

use crate::config::DEFAULT_TENANT;
use crate::rsm::facade::groups::mover::MoveGroups;
use crate::rsm::facade::TimersReq;
use crate::rsm::planner::catalog::{CatalogOp, CATALOG_CONFLICT, NAMESPACE_HAS_DATA};
use crate::rsm::store::TypedReads;

/// The call that retires sub-cluster `n`, through router `r`: the status and the
/// answer, a 503 too.
async fn retire(r: &GroupRouter, n: usize) -> (u16, Value) {
    let req = ApiReq {
        method: "POST".into(),
        path: format!("/api/v1/cluster/sub-clusters/{n}/retire"),
        query: None,
        body: Vec::new(),
    };
    let out = until_answered(ctx(), |cx| r.api(cx, req.clone())).await;
    let out = out.expect("an answer");
    (out.status, serde_json::from_str(&out.body).expect("json"))
}

/// [`retire`], sent again after a 503 as a client does.
async fn asked(r: &GroupRouter, n: usize) -> (u16, Value) {
    let path = format!("/api/v1/cluster/sub-clusters/{n}/retire");
    api(r, "POST", &path, Value::Null).await
}

/// Sub-cluster `n` is retired, through router `r`.
async fn is_retired(r: &GroupRouter, n: usize) {
    let (s, b) = asked(r, n).await;
    assert_eq!((s, &b["state"]), (200, &json!("retired")), "{b}");
}

/// Sub-cluster `n` is not retired: `left` lives there, by tenant and namespace
/// (`""`: the tenant's home). The answer names it, and nothing is written.
async fn refuses(nodes: &[Node], r: &GroupRouter, n: usize, left: &[(&str, &str)]) {
    let before = row_of(nodes, n).await;
    names(asked(r, n).await, left);
    assert_eq!(row_of(nodes, n).await, before, "nothing is written");
}

/// The answer to a retirement is that `left` still lives there, and nothing
/// else.
fn names((s, b): (u16, Value), left: &[(&str, &str)]) {
    assert_eq!((s, &b["code"]), (409, &json!("not_empty")), "{b}");
    let named = |(t, ns): &(&str, &str)| json!({"tenant": t, "namespace": ns});
    let holds: Vec<Value> = left.iter().map(named).collect();
    assert_eq!(b["holds"], json!(holds), "{b}");
    assert_eq!(b["total"], json!(left.len()), "{b}");
    let names: std::collections::BTreeSet<&str> = left.iter().map(|(_, ns)| *ns).collect();
    assert_eq!(b["namespaces"], json!(names), "{b}");
}

/// Sub-cluster 0 is not retired, whatever lives there: it is the home of every
/// tenant without a row. The catalog says after the call that it is active.
async fn stays(nodes: &[Node], r: &GroupRouter) {
    let (s, b) = asked(r, 0).await;
    assert_eq!((s, &b["code"]), (409, &json!("is_home")), "{b}");
    let says = b["error"].as_str().unwrap_or_default();
    assert!(says.contains("cannot be retired"), "{b}");
    assert_eq!(b["defaultHome"], 0, "{b}");
    assert_eq!(row_of(nodes, 0).await.0.state, SubState::Active, "{b}");
}

/// The catalog's row of sub-cluster `n`, and its version.
async fn row_of(nodes: &[Node], n: usize) -> (cat::SubClusterRow, u64) {
    let (v, at) = catalog_row(nodes, &cat::sub_key(n)).await.expect("a row");
    (serde_json::from_value(v).expect("a sub-cluster's row"), at)
}

/// Row `key` of the catalog says `value`, whatever it said before.
pub(super) async fn written(nodes: &[Node], key: String, value: Value) {
    let c = catalog_leader(nodes).await.catalog.as_ref().expect("led");
    let w = CatalogWrite {
        key,
        value,
        if_version: None,
    };
    assert!(write_row(&**c, w).await, "the catalog takes the row");
}

/// The catalog says that sub-cluster `n` is in `state`, whatever lives there.
async fn marked(nodes: &[Node], n: usize, state: SubState) {
    let row = cat::SubClusterRow {
        state,
        retired_us: (state == SubState::Retired).then_some(1),
        ..row_of(nodes, n).await.0
    };
    written(nodes, cat::sub_key(n), json!(row)).await;
}

/// Move `id` ends, and its keep time is over. The copy that it left is still
/// there.
async fn over(nodes: &[Node], id: &str) {
    let row = move_row(nodes, id, cat::MoveRow::ended).await;
    assert_eq!(row.step, "keeping", "{row:?}");
    let (v, at) = catalog_row(nodes, &cat::move_key(id)).await.expect("a row");
    let row = cat::MoveRow {
        keep_until_us: Some(1),
        ..serde_json::from_value(v).expect("a move's row")
    };
    write_move(nodes, &row, at).await;
}

/// The home of `tenant` moves to sub-cluster 1 through router `r`, whole.
async fn home_leaves(nodes: &[Node], r: &GroupRouter, tenant: &str) {
    let body = json!({"tenant": tenant, "to": 1});
    let (s, b) = api(r, "POST", "/api/v1/cluster/homes/move", body).await;
    assert_eq!(s, 201, "{tenant}: {b}");
    over(nodes, b["id"].as_str().expect("an id")).await;
}

/// The context of a call by `tenant`.
pub(super) fn of(tenant: &str) -> ReqCtx {
    ReqCtx::new(tenant, Deadline::after(Duration::from_secs(15)))
}

/// A call of the API by `tenant` through router `r`, which is carried out.
async fn by(r: &GroupRouter, tenant: &str, method: &str, path: &str, body: Vec<u8>) {
    let req = ApiReq {
        method: method.into(),
        path: path.into(),
        query: None,
        body,
    };
    let out = api_until_answered(r, of(tenant), req).await;
    let out = out.unwrap_or_else(|e| panic!("{method} {path}: {e}"));
    assert!(out.status < 300, "{method} {path}: {}", out.body);
}

/// Timer op `op` of `tenant`, through router `r`: what is said of it.
pub(super) async fn timer(r: &GroupRouter, tenant: &str, op: Value) -> Value {
    let req = TimersReq {
        ops: vec![op],
        producer_sub: None,
    };
    let done = until_answered(of(tenant), |cx| r.timers_apply(cx, req.clone())).await;
    done.expect("a timer").results.remove(0)
}

/// The op that sets a timer of queue `queue`, due in an hour.
pub(super) fn in_an_hour(queue: &str) -> Value {
    json!({"op": "schedule", "queue": queue, "timerKey": "t", "txn": "t",
           "delayMs": 3_600_000, "payload": "e30="})
}

/// Whether node `n` holds KV row `key` of `ns`, a copy that a move left too.
fn holds(n: &Node, ns: &str, key: &str) -> bool {
    n.data
        .with_store_for_test(|r| Ok(r.kv(TENANT, ns, key)?.is_some()))
}

/// What `f` waits for comes in time.
async fn within<T>(f: impl std::future::Future<Output = T>) -> T {
    let out = tokio::time::timeout(Duration::from_secs(60), f).await;
    out.expect("within 60 s")
}

/// Three namespaces live in sub-cluster 1, and the last report of its leader
/// names none of them: it is some seconds old, and lists queues alone. One has
/// a KV row. One has a timer, and a queue without a message made since. One was
/// placed there and has nothing yet. Until 2026-12-23 a retirement went by that
/// report: it answered 200, the operator deleted the disks, and what the three
/// had was gone. It is refused now and names them, until each has moved away
/// and no copy has to be kept. A copy that is still there does not count.
///
/// A sub-cluster that is listed and never had a node holds nothing, and nobody
/// can say so. Its retirement was answered with a 503, for ever.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_sub_cluster_is_retired_once_nothing_lives_there() {
    let (root, nodes) = two_sub_clusters("retire-holds").await;
    let r = &*nodes[0].router;
    let mut left = vec![(TENANT, "fresh"), (TENANT, "rates"), (TENANT, "reminders")];
    for (_, ns) in &left {
        let path = format!("/api/v1/namespaces/{ns}");
        let (s, b) = api(r, "PUT", &path, json!({"group": 1})).await;
        assert_eq!(s, 200, "{b}");
    }
    let put = json!({"op": "put", "ns": "rates", "key": "eur", "value": 1, "forever": true});
    kv(r, json!([put])).await.expect("a row");
    let queue = json!({"queue": "reminders.daily", "namespace": "reminders"});
    let (s, b) = api(r, "POST", "/api/v1/configure", queue).await;
    assert!(s < 300, "{s} {b}");
    timer(r, TENANT, in_an_hour("reminders.daily")).await;

    while let Some((_, ns)) = left.first().copied() {
        refuses(&nodes, r, 1, &left).await;
        let path = format!("/api/v1/namespaces/{ns}");
        let (s, b) = api(r, "PUT", &path, json!({"subCluster": 0})).await;
        assert_eq!(s, 202, "{b}");
        over(&nodes, b["move"].as_str().expect("a move")).await;
        left.remove(0);
    }
    let source = leading(&nodes[3..]).await;
    assert!(holds(source, "rates", "eur"), "the copy is still there");
    // Asked again, it says the same.
    for _ in 0..2 {
        is_retired(r, 1).await;
        assert_eq!(row_of(&nodes, 1).await.0.state, SubState::Retired);
    }

    // The first node of sub-cluster 2 was refused by its name.
    let row = cat::SubClusterRow {
        id: 2,
        state: SubState::Active,
        created_us: 1,
        retired_us: None,
    };
    written(&nodes, cat::sub_key(2), json!(row)).await;
    is_retired(r, 2).await;
    close(nodes).await;
    let _ = std::fs::remove_dir_all(&root);
}

/// No row of the catalog names the home of a tenant that never moved: it lives
/// in sub-cluster 0. Three do: one with a KV row, one with an ephemeral queue it
/// declared, one with a timer for a queue that does not exist yet. The next
/// tenant will too: sub-cluster 0 is never retired, also when it is empty.
///
/// Until 2026-12-30 an empty one was, once the default home was another one and
/// its nodes held no catalog; until 2026-12-23 even one with all that the three
/// had. When an older release has retired it, the call makes it active again and
/// names the three. What a home leaves there when it moves is a copy and does
/// not count, nor does the row of the operator's probe.
///
/// Another sub-cluster has a home without a row when the catalog has lost that
/// row. It says so, and is not retired.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_home_that_no_row_names_keeps_its_sub_cluster() {
    let (root, nodes) = two_sub_clusters("retire-homes").await;
    // One router for all of it: it knows what it has changed.
    let r = &*nodes[4].router;
    let put = json!({"op": "put", "ns": "settings", "key": "k", "value": 1, "forever": true});
    kv(r, json!([put])).await.expect("a row");
    let inbox = json!({"queue": "inbox"}).to_string().into_bytes();
    let declare = "/api/v1/ephemeral/configure";
    by(r, "globex", "POST", declare, inbox).await;
    timer(r, "initech", in_an_hour("later")).await;
    let probe = until_answered(ctx(), |cx| nodes[0].router.raft_probe(cx, None)).await;
    assert_eq!(probe.expect("a probe").status, 200);

    // What an older release asked for first: the default home is sub-cluster 1,
    // and so is that of the default tenant, whose row was made with that change.
    let changed = json!({"subCluster": 1});
    written(&nodes, cat::DEFAULT_HOME_KEY.into(), changed).await;
    report_all(&nodes.iter().collect::<Vec<_>>()).await;
    home_leaves(&nodes, r, DEFAULT_TENANT).await;
    // The catalog's members are other nodes by then. No node reports from here
    // on: a report would say again that these are.
    for n in &nodes[..3] {
        let row = NodeRow {
            catalog_member: false,
            ..n.router.cluster_view().expect("a view").me.clone()
        };
        written(&nodes, cat::node_key(0, n.id), json!(row)).await;
    }
    let before = row_of(&nodes, 0).await;
    stays(&nodes, r).await;
    assert_eq!(row_of(&nodes, 0).await, before, "nothing is written");
    let homes = [(TENANT, ""), ("globex", ""), ("initech", "")];
    marked(&nodes, 0, SubState::Retired).await;
    let (s, b) = asked(r, 0).await;
    let says = b["error"].as_str().unwrap_or_default().to_string();
    names((s, b), &homes);
    let how = "a home with POST /api/v1/cluster/homes/move";
    assert!(says.ends_with(how), "nothing else is needed: {says}");
    assert_eq!(row_of(&nodes, 0).await.0, before.0, "it is active again");

    // As the answer says. The two others remove what they have.
    home_leaves(&nodes, r, TENANT).await;
    let inbox = "/api/v1/ephemeral/queue/inbox";
    by(r, "globex", "DELETE", inbox, Vec::new()).await;
    let cancel = json!({"op": "cancel", "queue": "later", "timerKey": "t"});
    timer(r, "initech", cancel).await;
    let source = leading(&nodes[..3]).await;
    assert!(holds(source, "settings", "k"), "the copy is still there");
    marked(&nodes, 0, SubState::Retired).await;
    stays(&nodes, r).await;
    // Nor is it when none of its nodes answers, as another one would be.
    marked(&nodes, 0, SubState::Retired).await;
    let silent = retires_over(&nodes[4], |g| saying(g, SILENT)).await;
    stays(&nodes, &silent).await;
    drop(silent);

    // The catalog has lost the rows of the two homes that sub-cluster 1 has: one
    // that says nothing is as none, for a node that has not read it before.
    for tenant in [DEFAULT_TENANT, TENANT] {
        written(&nodes, cat::home_key(tenant), json!({})).await;
    }
    let r = router_over(&nodes[4], &Way::new(|_| Fate::Lands)).await;
    refuses(&nodes, &r, 1, &[(DEFAULT_TENANT, ""), (TENANT, "")]).await;
    drop(r);
    close(nodes).await;
    let _ = std::fs::remove_dir_all(&root);
}

/// What is heard of a sub-cluster that is asked what lives there, by how many
/// such questions it has answered so far. `None`: its own answer.
type Says = fn(usize) -> Option<RsmError>;

/// Group `g` as `says` has it.
fn saying(g: &Arc<dyn Rsm>, says: Says) -> Arc<dyn Rsm> {
    let answered = Arc::new(AtomicUsize::new(0));
    through(g, move |g, ctx, req| {
        let answered = answered.clone();
        Box::pin(async move {
            if let Some(e) = says(answered.load(Ordering::SeqCst)) {
                return Err(e);
            }
            let out = g.moving(ctx, req).await;
            answered.fetch_add(usize::from(out.is_ok()), Ordering::SeqCst);
            out
        })
    })
}

/// A router of node `n` of its own, which reaches the sub-cluster it retires
/// over `way`.
async fn retires_over(
    n: &Node,
    way: impl Fn(&Arc<dyn Rsm>) -> Arc<dyn Rsm> + Send + 'static,
) -> Arc<GroupRouter> {
    let r = router_over(n, &Way::new(|_| Fate::Lands)).await;
    let view = r.cluster_view().expect("a view");
    *view.test_move_groups.lock().unwrap() = Some(Box::new(move |g: MoveGroups| {
        let source = way(&g.source);
        MoveGroups { source, ..g }
    }));
    r
}

/// Nobody answers for the sub-cluster.
const SILENT: Says = |_| Some(RsmError::NoLeader);

/// A sub-cluster is retired once it has said twice that nothing lives there: the
/// second time after its state is written. What comes there in between is found
/// then, and the state is put back. So it is when the second answer does not
/// come. Without the first one nothing is written. Until 2026-12-23 each of
/// these was a 200.
///
/// A call can be cut off between the write and the second answer. Then the next
/// one asks again. Only when nobody answers is a sub-cluster that is retired
/// taken for empty: its nodes are gone, as they may be.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_sub_cluster_says_twice_that_it_is_empty() {
    let (root, nodes) = two_sub_clusters("retire-twice").await;
    // As a member of an older release answers a question that it does not know.
    let older: Says = |_| Some(RsmError::Internal("move call: decode: no such call".into()));
    let once: Says = |n| (n > 0).then_some(RsmError::NoLeader);
    for (what, says, code, stored) in [
        ("no answer", SILENT, "no_leader", false),
        ("an older release", older, "internal", false),
        ("no second answer", once, "no_leader", true),
    ] {
        let (row, at) = row_of(&nodes, 1).await;
        let r = retires_over(&nodes[0], move |g| saying(g, says)).await;
        let (s, b) = retire(&r, 1).await;
        assert_eq!((s, &b["code"]), (503, &json!(code)), "{what}: {b}");
        let text = b["error"].as_str().unwrap_or_default();
        assert!(text.contains("upgrade them"), "{what}: {text}");
        let (after, then) = row_of(&nodes, 1).await;
        assert_eq!(after, row, "{what}");
        assert_eq!(then > at, stored, "{what}: from {at} to {then}");
    }

    // Placed there through another node, once the first answer is made.
    let other = nodes[1].router.clone();
    let r = retires_over(&nodes[0], move |g| {
        let (other, placed) = (other.clone(), Arc::new(AtomicBool::new(false)));
        through(g, move |g, ctx, req| {
            let (other, placed) = (other.clone(), placed.clone());
            Box::pin(async move {
                let out = g.moving(ctx, req).await;
                if out.is_ok() && !placed.swap(true, Ordering::SeqCst) {
                    let path = "/api/v1/namespaces/late";
                    let (s, b) = api(&*other, "PUT", path, json!({"group": 1})).await;
                    assert_eq!(s, 200, "{b}");
                }
                out
            })
        })
    })
    .await;
    let (row, _) = row_of(&nodes, 1).await;
    let (s, b) = asked(&r, 1).await;
    let late = json!([{"tenant": TENANT, "namespace": "late"}]);
    assert_eq!((s, &b["holds"]), (409, &late), "{b}");
    assert_eq!(row_of(&nodes, 1).await.0, row, "it is active again");
    drop(r);

    // Its state is written, and the call went no further.
    marked(&nodes, 1, SubState::Retired).await;
    let (s, b) = asked(&nodes[0].router, 1).await;
    assert_eq!((s, &b["holds"]), (409, &late), "{b}");
    assert_eq!(row_of(&nodes, 1).await.0, row, "it is active again");
    marked(&nodes, 1, SubState::Retired).await;
    let r = retires_over(&nodes[0], |g| saying(g, SILENT)).await;
    is_retired(&r, 1).await;
    assert_eq!(row_of(&nodes, 1).await.0.state, SubState::Retired);
    drop(r);
    close(nodes).await;
    let _ = std::fs::remove_dir_all(&root);
}

/// Nothing goes to a sub-cluster that is not active: `out` says so.
fn not_active((s, b): (u16, Value)) {
    assert_eq!(s, 409, "{b}");
    assert_eq!(b["code"], "sub_cluster_not_active", "{b}");
}

/// A retirement can be over between the moment when a move or a placement has
/// read that its sub-cluster is active, and the one when it says that it goes
/// there: the retirement has not seen it. So each asks again after that. Until
/// 2026-12-23 none did, and a placement by number did not ask at all: the
/// namespace went to a sub-cluster whose disks were about to be deleted.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn nothing_goes_to_a_sub_cluster_retired_meanwhile() {
    let (root, nodes) = two_sub_clusters("retire-meanwhile").await;
    let (home, there) = (group_through(&nodes, 0), group_through(&nodes, 1));
    billing_at_home(&nodes).await;
    // A move has read the catalog, and is about to write its row. The try that
    // waits is refused in the end, and the next one has all of its time.
    let (reached, mut is_there) = tokio::sync::mpsc::unbounded_channel();
    let (go, word) = std::sync::mpsc::channel();
    let way = Way::new(move |w| {
        if move_in(w).is_none() || w.if_version != Some(0) {
            return Fate::Lands;
        }
        let _ = reached.send(());
        match tokio::task::block_in_place(|| word.recv()) {
            Ok(()) => Fate::Refused,
            Err(_) => Fate::Lands,
        }
    });
    let driver = router_over(&nodes[4], &way).await;
    let r = driver.clone();
    let start = tokio::spawn(async move { start_billing(&r).await });
    within(is_there.recv()).await.expect("the move's first row");
    is_retired(&nodes[0].router, 1).await;
    go.send(()).expect("it waits");
    drop(go);
    let id = within(start).await.expect("the move is started");
    let row = move_row(&nodes, &id, cat::MoveRow::ended).await;
    assert_eq!(row.step, "calledOff", "{row:?}");
    let why = row.error.unwrap_or_default();
    assert!(why.starts_with("sub_cluster_not_active"), "{why}");
    assert_eq!(owner_row(&there, "billing").await, None);
    assert!(push_order(&driver, 1).await, "billing is served at home");
    drop(driver);

    // A placement by number has read the same, and goes on to write its row in
    // the sub-cluster. The tenant's home never names that place.
    marked(&nodes, 1, SubState::Active).await;
    let way = Way::new(|_| Fate::Lands);
    let placer = router_over(&nodes[4], &way).await;
    let (read, go) = way.stop_a_read();
    let put = tokio::spawn(async move {
        let path = "/api/v1/namespaces/late";
        api(&*placer, "PUT", path, json!({"group": 1})).await
    });
    within(read).await.expect("it reads the catalog");
    is_retired(&nodes[0].router, 1).await;
    go.send(()).expect("it waits");
    not_active(within(put).await.expect("an answer"));
    assert_eq!(owner_row(&home, "late").await, None);

    // Node 2 has not heard that sub-cluster 1 is retired.
    let old = &nodes[1].router;
    let path = "/api/v1/namespaces/later";
    not_active(api(&**old, "PUT", path, json!({"group": 1})).await);
    let bucket = old.ensure_kafka_bucket(TENANT, 1).await;
    assert!(bucket.is_err(), "{bucket:?}");
    for ns in ["later", "kafka-1"] {
        let rows = (owner_row(&home, ns).await, owner_row(&there, ns).await);
        assert_eq!(rows, (None, None), "{ns}");
    }
    report_all(&[&nodes[1]]).await;
    let bucket = until_answered(ctx(), |_| old.ensure_kafka_bucket(TENANT, 1)).await;
    let place = bucket.expect("a place");
    assert_eq!(place, Some(("kafka-1".to_string(), 0)));
    close(nodes).await;
    let _ = std::fs::remove_dir_all(&root);
}

/// Sub-cluster 1 accepts namespace `ns`: the first half of a placement by
/// number, whose call goes no further.
async fn accepted(nodes: &[Node], ns: &str) {
    let there = group_through(nodes, 1);
    let op = CatalogOp::Place {
        namespace: ns.to_string(),
        group: 1,
    };
    let done = until_answered(ctx(), |cx| there.catalog_change(cx, op.clone())).await;
    done.expect("accepted");
}

/// A sub-cluster accepts a namespace before the tenant's home places it there,
/// and the home can refuse: the namespace has a queue at home, or a place of its
/// own. Until 2026-12-23 the acceptance stayed, and the sub-cluster could not be
/// retired any more: it said that the namespace lives there, no move took that
/// away, and no other call did. It goes with the refusal now. One that was left
/// by a call that broke off goes when the placement is sent again, as the
/// refused retirement says. The buckets of Kafka topics are placed the same way.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_refused_placement_does_not_keep_a_sub_cluster() {
    let (root, nodes) = two_sub_clusters("retire-refused").await;
    let (there, r) = (group_through(&nodes, 1), &*nodes[0].router);
    billing_at_home(&nodes).await;
    let path = "/api/v1/namespaces/billing";
    for code in [NAMESPACE_HAS_DATA, CATALOG_CONFLICT] {
        accepted(&nodes, "billing").await;
        refuses(&nodes, r, 1, &[(TENANT, "billing")]).await;
        let (s, b) = api(r, "PUT", path, json!({"group": 1})).await;
        assert_eq!((s, &b["code"]), (409, &json!(code)), "{b}");
        assert_eq!(owner_row(&there, "billing").await, None, "{code}");
        // From here on it has a place of its own at home.
        let (s, b) = api(r, "PUT", path, json!({"subCluster": 0})).await;
        assert_eq!(s, 200, "{b}");
    }
    let queue = json!({"queue": "topics", "namespace": "kafka-1"});
    let (s, b) = api(r, "POST", "/api/v1/configure", queue).await;
    assert!(s < 300, "{s} {b}");
    let bucket = until_answered(ctx(), |_| r.ensure_kafka_bucket(TENANT, 1)).await;
    assert!(
        matches!(&bucket, Err(RsmError::Rejected { code, .. }) if code == NAMESPACE_HAS_DATA),
        "{bucket:?}"
    );
    assert_eq!(owner_row(&there, "kafka-1").await, None);
    is_retired(r, 1).await;
    close(nodes).await;
    let _ = std::fs::remove_dir_all(&root);
}
