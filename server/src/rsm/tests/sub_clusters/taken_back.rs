//! A namespace is taken back from a sub-cluster that is lost for good, out of
//! the copy that its move left (`POST /api/v1/cluster/moves/<id>/take-back`).

use super::*;

use crate::rsm::facade::TimersReq;
use crate::rsm::moving::{MoveOp, MoveReq, MoveSpec, OwnerRow};
use crate::rsm::planner::catalog::CatalogOp;
use crate::rsm::store::{Keyspace, TypedReads};

const ORDERS: &str = "billing.orders";
const PARCELS: &str = "shipping.parcels";

/// How long a state may take to come.
const PATIENCE: Duration = Duration::from_secs(60);

/// A lost sub-cluster has to be silent for a second here, not for 30.
fn short_silence(nodes: &[Node]) {
    for n in nodes {
        let view = n.router.cluster_view().expect("a view");
        view.shut_out_wait_ms.store(1_000, Ordering::Relaxed);
    }
}

async fn all_report(nodes: &[Node]) {
    report_all(&nodes.iter().collect::<Vec<_>>()).await;
}

/// Move `id` took, and its source keeps the copy. Every node has heard of it.
async fn took(nodes: &[Node], id: &str) {
    let row = move_row(nodes, id, cat::MoveRow::ended).await;
    assert_eq!(row.step, "keeping", "{row:?}");
    all_report(nodes).await;
}

/// `billing` moved to sub-cluster 1: the move's id.
async fn billing_moved(nodes: &[Node]) -> String {
    let id = start_billing(&nodes[0].router).await;
    took(nodes, &id).await;
    id
}

/// Router `r` takes message `n` of `queue`, within a minute: a node can hold
/// for some seconds where a namespace lived before.
async fn takes(r: &GroupRouter, queue: &str, n: u64) {
    let item = json!([{"queue": queue, "partition": "p0", "payload": {"n": n},
                       "transactionId": format!("o-{n}")}]);
    // A try whose answer was lost can have pushed it.
    let there = |o: &PushOut| o.body.contains("queued") || o.body.contains("duplicate");
    let end = Instant::now() + PATIENCE;
    loop {
        let out = push(r, item.clone()).await;
        if out.as_ref().is_ok_and(there) {
            return;
        }
        assert!(Instant::now() < end, "{queue} takes message {n}: {out:?}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// The transaction ids of the messages in the answer of a pop.
fn ids_of(body: &str) -> Vec<String> {
    let b: Value = serde_json::from_str(body).unwrap_or(Value::Null);
    let messages = b["messages"].as_array().cloned().unwrap_or_default();
    let id = |m: &Value| m["transactionId"].as_str().map(str::to_string);
    messages.iter().filter_map(id).collect()
}

/// What group `group` takes of `queue` through router `r`, by transaction id:
/// asked until it takes something, within a minute.
async fn read(r: &GroupRouter, queue: &str, group: &str) -> Vec<String> {
    let end = Instant::now() + PATIENCE;
    loop {
        let out = until_answered(ctx(), |cx| r.pop_wildcard(cx, pop_all(queue, group))).await;
        let out = out.unwrap_or_else(|e| panic!("a pop of {queue}: {e}"));
        let ids = ids_of(&out.body);
        if !ids.is_empty() {
            return ids;
        }
        assert!(Instant::now() < end, "{group} takes messages of {queue}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

fn accepted() -> Value {
    json!({"acceptLoss": true})
}

/// The call that takes move `id` back, through router `r`. It is sent again for
/// as long as it says that the lost sub-cluster reported a moment ago.
async fn take_back(r: &GroupRouter, id: &str, body: Value) -> (u16, Value) {
    let path = format!("/api/v1/cluster/moves/{id}/take-back");
    let end = Instant::now() + PATIENCE;
    loop {
        let (s, b) = api(r, "POST", &path, body.clone()).await;
        if b["code"] != "target_reported" || Instant::now() >= end {
            return (s, b);
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// One look of what `nodes` do by themselves every second and every 5 seconds.
async fn look(nodes: &[Node]) {
    for n in nodes {
        n.router.report_once().await;
        n.router.take_backs_go_on().await;
    }
}

/// The take-back of move `id` goes on until the catalog says that it is done.
async fn goes_on(nodes: &[Node], id: &str) {
    let end = Instant::now() + PATIENCE;
    loop {
        let row = catalog_row(nodes, &cat::take_back_key(id)).await;
        let (row, _) = row.expect("the catalog shuts the lost sub-cluster out");
        let row: cat::TakeBackRow = serde_json::from_value(row).expect("a take-back's row");
        if row.done_us.is_some() {
            break;
        }
        assert!(Instant::now() < end, "move {id} is taken back: {row:?}");
        look(nodes).await;
    }
    all_report(nodes).await;
}

/// A person takes move `id` back through node 1, and it is done.
async fn taken_back(nodes: &[Node], id: &str) {
    let (s, b) = take_back(&nodes[0].router, id, accepted()).await;
    assert_eq!(s, 202, "{b}");
    goes_on(nodes, id).await;
}

/// The keep time of the copy that move `id` of `billing` left passes: in the
/// catalog's row, and for the copy itself.
async fn time_passes(nodes: &[Node], id: &str) {
    let (v, at) = catalog_row(nodes, &cat::move_key(id)).await.expect("a row");
    let row = cat::MoveRow {
        keep_until_us: Some(1),
        ..serde_json::from_value(v).expect("a move's row")
    };
    write_move(nodes, &row, at).await;
    let source = leading(&nodes[..3]).await;
    set_owner_row(&source.data, "billing", |mut v| {
        assert_eq!(v["state"], "moved", "a kept copy: {v}");
        v["keepUntilUs"] = json!(1);
        Some(v)
    })
    .await;
    all_report(nodes).await;
}

/// Timer `key` of `queue`, due after `delay`. Its message goes to partition p0.
fn timer(queue: &str, key: &str, delay: Duration) -> Value {
    json!({"op": "schedule", "queue": queue, "partition": "p0", "timerKey": key,
           "txn": format!("tm-{key}"), "delayMs": delay.as_millis() as u64, "payload": "e30="})
}

async fn schedule(r: &GroupRouter, ops: Vec<Value>) {
    let req = TimersReq {
        ops,
        producer_sub: None,
    };
    let out = until_answered(ctx(), |cx| r.timers_apply(cx, req.clone())).await;
    out.expect("the timers are set");
}

/// Until `gone` says so of the store of node `n`, within a minute.
async fn until(n: &Node, what: &str, gone: impl Fn(&Node) -> bool) {
    let end = Instant::now() + PATIENCE;
    while !gone(n) {
        assert!(Instant::now() < end, "{what}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Whether timer `key` of `queue` waits in the store of node `n`.
fn waits(n: &Node, queue: &str, key: &str) -> bool {
    n.data
        .with_store_for_test(|r| Ok(r.timer(TENANT, queue, key)?.is_some()))
}

/// Sub-cluster 1 is lost for good right after `billing` moved there. A person
/// takes the namespace back, and sub-cluster 0 serves it from the copy it kept:
/// what was pushed before the move is there, what was pushed since is lost.
/// Until 2026-12-23 no command did it: an undo needs the target alive.
///
/// While the target answers, the call is refused, for an undo loses nothing.
/// And nothing changes before the person has read what is lost and accepts it.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_namespace_is_taken_back_from_a_sub_cluster_that_is_lost() {
    let (root, mut nodes) = two_sub_clusters("taken-back").await;
    short_silence(&nodes);
    billing_at_home(&nodes).await;
    takes(&nodes[0].router, ORDERS, 1).await;
    let id = billing_moved(&nodes).await;
    takes(&nodes[0].router, ORDERS, 2).await;
    let there = owner_row(&group_through(&nodes, 1), "billing").await;
    let there = there.expect("the target's row").version;
    let kept = owner_row(&group_through(&nodes, 0), "billing").await;

    let (s, b) = take_back(&nodes[0].router, &id, accepted()).await;
    assert_eq!((s, &b["code"]), (409, &json!("target_answers")), "{b}");
    let says = b["error"].as_str().unwrap_or_default();
    assert!(says.contains(&format!("{id}/undo")), "{b}");

    close(nodes.split_off(3)).await;
    let (s, b) = take_back(&nodes[0].router, &id, Value::Null).await;
    assert_eq!((s, &b["code"]), (400, &json!("loss_not_accepted")), "{b}");
    assert!(b["givenAwayAt"].is_string(), "{b}");
    let row = owner_row(&group_through(&nodes, 0), "billing").await;
    assert_eq!(row, kept, "nothing is changed");

    let (s, b) = take_back(&nodes[1].router, &id, accepted()).await;
    assert_eq!((s, &b["done"]), (202, &json!(false)), "{b}");
    goes_on(&nodes, &id).await;
    let (s, b) = take_back(&nodes[2].router, &id, accepted()).await;
    assert_eq!((s, &b["done"]), (200, &json!(true)), "{b}");
    let row = owner_row(&group_through(&nodes, 0), "billing").await;
    let row = row.expect("the source's row");
    assert!(!row.guarded() && row.group == 0, "{row:?}");
    assert!(row.version > there, "above the target's {there}: {row:?}");

    for (n, order) in nodes.iter().zip(3..) {
        takes(&n.router, ORDERS, order).await;
    }
    for n in &nodes {
        let got = read(&n.router, ORDERS, &format!("audit-{}", n.id)).await;
        assert_eq!(got, ["o-1", "o-3", "o-4", "o-5"], "node {}", n.id);
    }
    let path = format!("/api/v1/cluster/moves/{id}");
    let (s, b) = api(&*nodes[0].router, "GET", &path, Value::Null).await;
    assert_eq!((s, &b["step"]), (200, &json!("done")), "{b}");
    assert!(b["takeBack"]["doneAt"].is_string(), "{b}");
    close(nodes).await;
    let _ = std::fs::remove_dir_all(&root);
}

/// The copy that a move left stays past its keep time for as long as the target
/// does not say that it serves the namespace, and can be taken back then. The
/// move's row says that it stays. Until 2026-12-23 only a line of the log did:
/// the row read `keeping`, as it did when the copy was gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_copy_outlives_its_keep_time_while_its_target_is_silent() {
    let (root, mut nodes) = two_sub_clusters("taken-back-late").await;
    short_silence(&nodes);
    billing_at_home(&nodes).await;
    takes(&nodes[0].router, ORDERS, 1).await;
    let id = billing_moved(&nodes).await;
    close(nodes.split_off(3)).await;
    time_passes(&nodes, &id).await;
    let end = Instant::now() + PATIENCE;
    let mut looks = 0;
    let row = loop {
        for n in &nodes {
            n.router.watch_moves().await;
            n.router.note_kept_copies().await;
        }
        looks += 1;
        let row = move_row(&nodes, &id, |_| true).await;
        if row.unconfirmed_us.is_some() && looks >= 3 {
            break row;
        }
        assert!(Instant::now() < end, "the row says why it stays: {row:?}");
    };
    assert_eq!(row.step, "keeping", "{row:?}");
    let kept = owner_row(&group_through(&nodes, 0), "billing").await;
    let kept = kept.expect("the source's row");
    assert!(kept.guarded() && !kept.cleaning, "{kept:?}");
    let path = format!("/api/v1/cluster/moves/{id}");
    let (_, b) = api(&*nodes[0].router, "GET", &path, Value::Null).await;
    assert!(b["waitsForTargetSince"].is_string(), "{b}");

    taken_back(&nodes, &id).await;
    let got = read(&nodes[0].router, ORDERS, "audit").await;
    assert_eq!(got, ["o-1"], "the copy was whole");
    close(nodes).await;
    let _ = std::fs::remove_dir_all(&root);
}

/// A sub-cluster that was taken for lost comes back with its disks. It serves
/// nothing of what was taken back from it: not before it has heard from the
/// catalog, and not after. Its nodes send the calls to the sub-cluster that
/// serves, and its own copy goes.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_lost_sub_cluster_that_comes_back_does_not_serve_what_was_taken_back() {
    let root = scratch("taken-back-returns");
    let ports = node_ports();
    let mut nodes = open_nodes(&root, &ports, SUB0, 0, SUB0).await;
    nodes.extend(open_nodes(&root, &ports, SUB1, 1, SUB1).await);
    ready(&nodes.iter().collect::<Vec<_>>()).await;
    all_report(&nodes).await;
    short_silence(&nodes);
    billing_at_home(&nodes).await;
    takes(&nodes[0].router, ORDERS, 1).await;
    let id = billing_moved(&nodes).await;
    takes(&nodes[0].router, ORDERS, 2).await;
    close(nodes.split_off(3)).await;
    taken_back(&nodes, &id).await;
    takes(&nodes[0].router, ORDERS, 3).await;

    nodes.extend(open_nodes(&root, &ports, SUB1, 1, SUB1).await);
    let back: Vec<&Node> = nodes[3..].iter().collect();
    ready(&back).await;
    // What each of its nodes answers when a client reaches its group itself.
    let serves = |n: &Node| {
        let g = n.data.clone();
        async move {
            let soon = || ReqCtx::new(TENANT, Deadline::after(Duration::from_secs(2)));
            let raw = json!({ "items": order(9) }).to_string().into_bytes();
            let pushed = g.push(soon(), PushReq { raw }).await;
            let popped = g.pop_wildcard(soon(), pop_all(ORDERS, "lost")).await;
            pushed.is_ok_and(|o| o.body.contains("queued"))
                || popped.is_ok_and(|o| !ids_of(&o.body).is_empty())
        }
    };
    for n in &back {
        assert!(!serves(n).await, "node {}, before it has reported", n.id);
    }
    let lost = group_through(&nodes, 1);
    let end = Instant::now() + PATIENCE;
    loop {
        report_all(&back).await;
        let row = owner_row(&lost, "billing").await;
        if row.as_ref().is_none_or(|r| r.group == 0) {
            break;
        }
        assert!(Instant::now() < end, "it gives the namespace up: {row:?}");
    }
    for n in &back {
        assert!(!serves(n).await, "node {}, after its report", n.id);
        takes(&n.router, ORDERS, n.id).await;
    }
    for n in &nodes {
        let got = read(&n.router, ORDERS, &format!("audit-{}", n.id)).await;
        assert_eq!(got, ["o-1", "o-3", "o-4", "o-5", "o-6"], "node {}", n.id);
    }
    // Its copy goes, once sub-cluster 0 says that it serves the namespace.
    let end = Instant::now() + PATIENCE;
    let left = |n: &&Node| {
        n.data
            .with_store_for_test(|r| Ok(r.queue(TENANT, ORDERS)?.is_some()))
    };
    while back.iter().any(left) {
        assert!(Instant::now() < end, "the copy in sub-cluster 1 goes");
        for n in &back {
            n.router.watch_moves().await;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    close(nodes).await;
    let _ = std::fs::remove_dir_all(&root);
}

/// What waits for a time in the copy comes once the copy is taken back. The
/// give-away takes the timers, the KV rows that expire and the leases out of
/// the source's indexes, and leaves the rows. A copy that served without them
/// had timers that never fired and KV rows that never went.
///
/// A timer that came due during the outage fires, once, and one that is due
/// later does not fire before its time. A message that a worker had leased comes
/// back after the lease, and a group that never read takes what waits.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn what_waits_for_a_time_in_a_copy_comes_once_it_is_taken_back() {
    let (root, mut nodes) = two_sub_clusters("taken-back-times").await;
    short_silence(&nodes);
    billing_at_home(&nodes).await;
    takes(&nodes[0].router, ORDERS, 1).await;
    takes(&nodes[0].router, ORDERS, 2).await;
    let mut one = pop_all(ORDERS, "workers");
    one.batch = 1;
    one.options.lease_seconds = 12;
    let r = &nodes[0].router;
    let out = until_answered(ctx(), |cx| r.pop_wildcard(cx, one.clone())).await;
    assert_eq!(ids_of(&out.expect("a pop").body), ["o-1"]);
    let quote = json!([
        {"op": "put", "ns": "billing", "key": "quote", "value": 1, "ttlSeconds": 12},
        {"op": "put", "ns": "billing", "key": "rate", "value": 2, "forever": true},
    ]);
    let ops = quote.as_array().expect("ops").clone();
    // A new request each time: one that sets a ttl is not answered again.
    let put = |_| r.kv(ctx(), KvReq { ops: ops.clone() });
    until_answered(ctx(), put).await.expect("KV rows");
    let (soon, late) = (Duration::from_secs(12), Duration::from_secs(30));
    let not_before = Instant::now() + late;
    let ops = vec![timer(ORDERS, "soon", soon), timer(ORDERS, "late", late)];
    schedule(r, ops).await;
    let all_due = Instant::now() + soon + Duration::from_secs(1);

    let id = billing_moved(&nodes).await;
    close(nodes.split_off(3)).await;
    tokio::time::sleep_until(all_due.into()).await;
    taken_back(&nodes, &id).await;

    let n = &nodes[0];
    let fired = |key: &'static str| move |n: &Node| !waits(n, ORDERS, key);
    until(n, "the timer of the outage fires", fired("soon")).await;
    let has = |key: &'static str| {
        move |n: &Node| {
            n.data
                .with_store_for_test(|r| Ok(r.kv(TENANT, "billing", key)?.is_some()))
        }
    };
    until(n, "the KV row goes at its time", |n| !has("quote")(n)).await;
    assert!(has("rate")(n), "the one without a time stays");
    let again = read(&n.router, ORDERS, "workers").await;
    assert_eq!(again.first().map(String::as_str), Some("o-1"), "{again:?}");
    until(n, "the later timer fires", fired("late")).await;
    // The clock that plans it and this one can differ a little.
    let at = Instant::now() + Duration::from_secs(1);
    assert!(at >= not_before, "it fired before its time");
    let got = read(&n.router, ORDERS, "audit").await;
    assert_eq!(got, ["o-1", "o-2", "tm-soon", "tm-late"], "each once");
    close(nodes).await;
    let _ = std::fs::remove_dir_all(&root);
}

/// The indexes of a copy are built again a page at a time, and the driver stops
/// in the middle. The namespace is not served then, and nothing fires from the
/// part that is there. The next driver begins again: the index is whole, and
/// each timer that is due fires once.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_take_back_goes_on_after_its_driver_stopped_between_two_pages() {
    const EACH: u64 = 20;
    let (root, mut nodes) = two_sub_clusters("taken-back-pages").await;
    short_silence(&nodes);
    billing_at_home(&nodes).await;
    let (soon, hour) = (Duration::from_secs(12), Duration::from_secs(3600));
    let mut ops = Vec::new();
    for n in 0..EACH {
        ops.push(timer(ORDERS, &format!("late-{n:02}"), hour));
        ops.push(timer(ORDERS, &format!("soon-{n:02}"), soon));
    }
    schedule(&nodes[0].router, ops).await;
    let all_due = Instant::now() + soon + Duration::from_secs(1);
    let id = billing_moved(&nodes).await;
    close(nodes.split_off(3)).await;
    tokio::time::sleep_until(all_due.into()).await;

    let source = leading(&nodes).await;
    // The timers in the store, and how many of them the index has.
    let timers = || {
        source.data.with_store_for_test(|r| {
            let all = r.count(Keyspace::Timers)?;
            Ok((all, r.count(Keyspace::TimersDue)?))
        })
    };
    let (all, indexed) = timers();
    assert_eq!(indexed, 0, "the give-away took the index away");
    // Every page has one row.
    let dies_after = |pages: usize| {
        for n in &nodes {
            let view = n.router.cluster_view().expect("a view");
            view.take_back_page_bytes.store(1, Ordering::Relaxed);
            view.take_back_dies_after.store(pages, Ordering::Relaxed);
        }
    };
    let mut pages = 10;
    dies_after(pages);
    let (s, b) = take_back(&nodes[0].router, &id, accepted()).await;
    assert_eq!(s, 202, "{b}");
    let end = Instant::now() + PATIENCE;
    loop {
        look(&nodes).await;
        let (left, indexed) = timers();
        assert_eq!(left, all, "nothing fires yet");
        if indexed > 0 {
            assert!(indexed < all, "the driver stopped in the middle");
            break;
        }
        assert!(Instant::now() < end, "the driver comes to the timers");
        pages += 5;
        dies_after(pages);
    }
    let row = owner_row(&group_through(&nodes, 0), "billing").await;
    assert!(row.as_ref().is_some_and(|r| r.comes_back()), "{row:?}");

    dies_after(0);
    goes_on(&nodes, &id).await;
    let n = &nodes[0];
    let soon_is_over = |n: &Node| (0..EACH).all(|i| !waits(n, ORDERS, &format!("soon-{i:02}")));
    until(n, "the timers that are due fire", soon_is_over).await;
    let mut got = read(&n.router, ORDERS, "audit").await;
    got.sort();
    let want: Vec<String> = (0..EACH).map(|i| format!("tm-soon-{i:02}")).collect();
    assert_eq!(got, want, "each once");
    let end = Instant::now() + PATIENCE;
    while timers() != (EACH, EACH) {
        assert!(Instant::now() < end, "the others wait: {:?}", timers());
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    close(nodes).await;
    let _ = std::fs::remove_dir_all(&root);
}

/// A tenant's home is lost with the sub-cluster it had moved to, and so is a
/// namespace that a move of its own took there after it. The home is taken back
/// first: its directory says where the others live. Then both serve what they
/// had. A timer of a queue that does not exist yet has no queue row to be found
/// by, and fires too.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_tenants_home_is_taken_back_before_its_other_namespaces() {
    let (root, mut nodes) = two_sub_clusters("taken-back-home").await;
    short_silence(&nodes);
    // `billing` is a part of the home, `shipping` has a place of its own.
    billing_at_home(&nodes).await;
    takes(&nodes[0].router, ORDERS, 1).await;
    let r = &*nodes[0].router;
    let place = json!({"subCluster": 0});
    let (s, b) = api(r, "PUT", "/api/v1/namespaces/shipping", place).await;
    assert!(s < 300, "place: {s} {b}");
    let queue = json!({"queue": PARCELS, "namespace": "shipping"});
    let (s, b) = api(r, "POST", "/api/v1/configure", queue).await;
    assert!(s < 300, "configure: {s} {b}");
    takes(r, PARCELS, 1).await;
    schedule(r, vec![timer("nightly", "n", Duration::from_secs(30))]).await;

    let mv = json!({"tenant": TENANT, "to": 1});
    let (s, b) = api(r, "POST", "/api/v1/cluster/homes/move", mv).await;
    assert_eq!(s, 201, "{b}");
    let home = b["id"].as_str().expect("an id").to_string();
    took(&nodes, &home).await;
    let mv = json!({"tenant": TENANT, "namespaces": ["shipping"], "to": 1});
    let (s, b) = api(r, "POST", "/api/v1/cluster/moves", mv).await;
    assert_eq!(s, 201, "{b}");
    let shipping = b["id"].as_str().expect("an id").to_string();
    took(&nodes, &shipping).await;
    close(nodes.split_off(3)).await;

    let (s, b) = take_back(&nodes[0].router, &shipping, accepted()).await;
    assert_eq!((s, &b["code"]), (409, &json!("home_lost")), "{b}");
    assert_eq!(
        b["homeMove"],
        json!(home),
        "it names the call to send first"
    );
    taken_back(&nodes, &home).await;
    let (row, _) = catalog_row(&nodes, &cat::home_key(TENANT))
        .await
        .expect("the tenant's home");
    assert_eq!(row["subCluster"], 0, "{row}");
    taken_back(&nodes, &shipping).await;

    for (n, order) in nodes.iter().zip(2..) {
        takes(&n.router, ORDERS, order).await;
        takes(&n.router, PARCELS, order).await;
    }
    for queue in [ORDERS, PARCELS] {
        let got = read(&nodes[1].router, queue, "audit").await;
        assert_eq!(got, ["o-1", "o-2", "o-3", "o-4"], "{queue}");
    }
    let fired = |n: &Node| !waits(n, "nightly", "n");
    until(&nodes[0], "the timer without a queue fires", fired).await;
    assert_eq!(read(&nodes[2].router, "nightly", "audit").await, ["tm-n"]);
    close(nodes).await;
    let _ = std::fs::remove_dir_all(&root);
}

/// Group `g` carries out command `op` of a move.
async fn carries_out(g: &dyn Rsm, op: MoveOp) {
    let req = MoveReq::Write(op);
    let out = until_answered(ctx(), |cx| g.moving(cx, req.clone())).await;
    assert!(out.is_ok(), "{req:?}: {out:?}");
}

/// A tenant's home is held in a sub-cluster that came back from a backup: it
/// moved there after the backup, and serves nothing until a person releases it.
/// What the backup has of a namespace that lives elsewhere goes meanwhile: the
/// copy that a move out left behind, or that of a move in that was called off.
/// The row that says where the namespace lives is the home's as well, and stays.
/// Until 2026-12-23 it went with the copy: the home, once released, took the
/// namespace for a part of its own, and served it beside its owner.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_held_home_keeps_the_name_of_a_namespace_whose_copy_goes() {
    let (root, nodes) = two_sub_clusters("name-stays").await;
    billing_at_home(&nodes).await;
    takes(&nodes[0].router, ORDERS, 1).await;
    let id = billing_moved(&nodes).await;
    time_passes(&nodes, &id).await;
    let (here, there) = (group_through(&nodes, 0), group_through(&nodes, 1));
    let to_here = |id: &str, namespace: &str, version: u64| MoveSpec {
        id: id.into(),
        tenant: TENANT.into(),
        namespace: namespace.into(),
        from: 1,
        to: 0,
        version,
    };
    let home = to_here("m-home", "", 0);
    for copy in ["left behind", "called off"] {
        if copy == "called off" {
            let spec = to_here("m-back", "billing", 3);
            let arrive = MoveOp::Arrive {
                spec: spec.clone(),
                aliases: Vec::new(),
            };
            carries_out(&here, arrive).await;
            // Its source calls it off.
            carries_out(&there, MoveOp::Thaw { spec }).await;
        }
        // As the check after the restore leaves the home.
        let spec = home.clone();
        carries_out(&here, MoveOp::RestoredHold { spec }).await;
        let end = Instant::now() + PATIENCE;
        let row = loop {
            let row = owner_row(&here, "billing").await;
            if !row.as_ref().is_some_and(|r| r.guarded()) {
                break row;
            }
            assert!(Instant::now() < end, "{copy}: the copy goes: {row:?}");
            for n in &nodes[..3] {
                n.router.watch_moves().await;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        };
        assert_eq!(row.map(|r| r.group), Some(1), "{copy}: it names its owner");
        let held = owner_row(&here, "").await;
        assert!(held.is_some_and(|r| r.guarded()), "{copy}: still held");
        // A person releases the home (`/moves/<id>/release`).
        let spec = home.clone();
        carries_out(&here, MoveOp::Thaw { spec }).await;
    }
    for (n, order) in nodes.iter().zip(2..) {
        takes(&n.router, ORDERS, order).await;
    }
    let got = read(&nodes[0].router, ORDERS, "audit").await;
    assert_eq!(got, ["o-1", "o-2", "o-3", "o-4", "o-5", "o-6", "o-7"]);
    let n = leading(&nodes[..3]).await;
    let made = n
        .data
        .with_store_for_test(|r| Ok(r.queue(TENANT, ORDERS)?.is_some()));
    assert!(!made, "the home made no queue of that name");
    close(nodes).await;
    let _ = std::fs::remove_dir_all(&root);
}

/// A sub-cluster came back from a backup, and a tenant's home had moved to it
/// after that: the home is held until a person releases it. Since the backup a
/// namespace was placed in the other sub-cluster, and a queue was made in it.
/// The home names both before it serves again, as the other sub-cluster says
/// them. While that one is silent, the release is refused, and the home stays
/// held.
///
/// Until 2026-12-23 the home was released with the directory of the backup. It
/// took the namespace for a part of its own, and a push that named the queue
/// made a second one there.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_released_home_names_what_was_placed_elsewhere_since_its_backup() {
    let root = scratch("released-home");
    let ports = node_ports();
    let mut nodes = open_nodes(&root, &ports, SUB0, 0, SUB0).await;
    nodes.extend(open_nodes(&root, &ports, SUB1, 1, SUB1).await);
    ready(&nodes.iter().collect::<Vec<_>>()).await;
    // Sub-cluster 1 alone knows them: the home is as the backup has it.
    let (here, there) = (group_through(&nodes, 0), group_through(&nodes, 1));
    let place = CatalogOp::Place {
        namespace: "billing".into(),
        group: 1,
    };
    let placed = until_answered(ctx(), |cx| there.catalog_change(cx, place.clone())).await;
    placed.expect("placed");
    let queue = json!({"queue": ORDERS, "namespace": "billing"});
    let (s, b) = api(&there, "POST", "/api/v1/configure", queue).await;
    assert!(s < 300, "configure: {s} {b}");
    // The home came by this move, and the check after the restore holds it.
    let home = cat::MoveRow {
        namespace: String::new(),
        from: 1,
        to: 0,
        home: true,
        ..to_the_lost_one("m-home", 1, "done")
    };
    write_move(&nodes, &home, 0).await;
    all_report(&nodes).await;
    let spec = MoveSpec {
        id: home.id,
        tenant: TENANT.into(),
        namespace: String::new(),
        from: 1,
        to: 0,
        version: 0,
    };
    carries_out(&here, MoveOp::RestoredHold { spec }).await;

    close(nodes.split_off(3)).await;
    let release = "/api/v1/cluster/moves/m-home/release";
    let req = ApiReq {
        method: "POST".into(),
        path: release.into(),
        query: None,
        body: Vec::new(),
    };
    // Sent once: here a 503 is the answer.
    let r = &nodes[0].router;
    let out = until_answered(ctx(), |_| r.api(ctx(), req.clone())).await;
    let out = out.expect("an answer");
    assert_eq!(out.status, 503, "{}", out.body);
    assert!(out.body.contains("sub-cluster 1 "), "{}", out.body);
    let held = owner_row(&here, "").await.expect("the home's row");
    assert!(held.held_after_restore(), "{held:?}");
    assert_eq!(
        owner_row(&here, "billing").await,
        None,
        "nothing is changed"
    );

    nodes.extend(open_nodes(&root, &ports, SUB1, 1, SUB1).await);
    ready(&nodes[3..].iter().collect::<Vec<_>>()).await;
    all_report(&nodes).await;
    let (s, b) = api(&*nodes[0].router, "POST", release, Value::Null).await;
    assert_eq!((s, &b["released"]), (200, &json!(true)), "{b}");
    let row = owner_row(&here, "billing").await;
    assert_eq!(row.map(|r| r.group), Some(1), "it names the owner");
    let named = |n: &Node| {
        n.data.with_store_for_test(|r| {
            let row = r.kv(TENANT, "queen-catalog", "q/billing.orders")?;
            Ok(row.is_some())
        })
    };
    until(&nodes[0], "the queue is in the home's list", named).await;
    for (n, order) in nodes.iter().zip(1..) {
        takes(&n.router, ORDERS, order).await;
    }
    let got = read(&nodes[0].router, ORDERS, "audit").await;
    assert_eq!(got, ["o-1", "o-2", "o-3", "o-4", "o-5", "o-6"]);
    let made = |n: &Node| {
        n.data
            .with_store_for_test(|r| Ok(r.queue(TENANT, ORDERS)?.is_some()))
    };
    assert!(!nodes[..3].iter().any(made), "the home made a second queue");
    close(nodes).await;
    let _ = std::fs::remove_dir_all(&root);
}

/// The catalog came back from a backup that is older than a take-back: it says
/// that the source still keeps its copy. The lost sub-cluster came back too, and
/// serves what it had, for nothing tells it otherwise. The source's own row says
/// that it took the namespace back. Its leader writes the take-back again, and
/// the lost sub-cluster gives the namespace up.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_take_back_that_the_catalog_lost_is_written_again() {
    let (root, nodes) = two_sub_clusters("taken-back-forgotten").await;
    billing_at_home(&nodes).await;
    let id = billing_moved(&nodes).await;
    // As a take-back leaves the source.
    let by = cat::TakeBackRow::id_of(&id);
    let taken = json!({"group": 0, "version": 1 << 20, "move": by});
    let source = leading(&nodes[..3]).await;
    set_owner_row(&source.data, "billing", |_| Some(taken.clone())).await;
    let lost = group_through(&nodes, 1);
    let row = owner_row(&lost, "billing").await.expect("a row");
    assert!(!row.guarded() && row.group == 1, "both serve it: {row:?}");

    let end = Instant::now() + PATIENCE;
    let key = cat::take_back_key(&id);
    while catalog_row(&nodes, &key).await.is_none() {
        assert!(Instant::now() < end, "the catalog has it again");
        for n in &nodes[..3] {
            n.router.note_kept_copies().await;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    goes_on(&nodes, &id).await;
    let row = move_row(&nodes, &id, |m| m.step == "done").await;
    assert_eq!(row.step, "done", "{row:?}");
    let end = Instant::now() + PATIENCE;
    loop {
        let row = owner_row(&lost, "billing").await;
        if row.as_ref().is_some_and(|r| r.guarded() && r.group == 0) {
            break;
        }
        assert!(Instant::now() < end, "it gives the namespace up: {row:?}");
        all_report(&nodes).await;
    }
    for (n, order) in nodes.iter().zip(1..) {
        takes(&n.router, ORDERS, order).await;
    }
    let got = read(&nodes[4].router, ORDERS, "audit").await;
    assert_eq!(got, ["o-1", "o-2", "o-3", "o-4", "o-5", "o-6"]);
    close(nodes).await;
    let _ = std::fs::remove_dir_all(&root);
}

/// A move of `billing` from sub-cluster 0 to sub-cluster 1, at step `step`.
fn to_the_lost_one(id: &str, started_us: i64, step: &str) -> cat::MoveRow {
    let row = json!({"id": id, "tenant": TENANT, "namespace": "billing", "from": 0, "to": 1,
                     "step": step, "startedUs": started_us, "updatedUs": started_us});
    serde_json::from_value(row).expect("a move's row")
}

/// A node that starts again asks the catalog first about what a sub-cluster may
/// have taken back while it was down, and serves all else at once. By the copy
/// of the catalog that it saved, that is what came by a move whose source keeps
/// its copy, or by a move that this copy does not know.
#[test]
fn only_what_may_be_taken_back_waits_for_the_catalog_at_a_start() {
    let by = |id: &str, version: u64| OwnerRow {
        move_id: Some(id.to_string()),
        ..OwnerRow::active(1, version)
    };
    let mut copy = cat::CatalogCopy::default();
    let waits =
        |copy: &cat::CatalogCopy, row: &OwnerRow| copy.may_be_taken_back(1, TENANT, "billing", row);
    assert!(!waits(&copy, &OwnerRow::active(1, 1)), "it never moved");
    assert!(waits(&copy, &by("m-1", 2)), "a move the copy does not know");
    for (step, want) in [("copyingRows", true), ("keeping", true), ("done", false)] {
        let row = to_the_lost_one("m-1", 1, step);
        copy.moves.insert("m-1".into(), row);
        assert_eq!(waits(&copy, &by("m-1", 2)), want, "{step}");
    }

    let back = cat::TakeBackRow {
        move_id: "m-1".into(),
        tenant: TENANT.into(),
        namespace: "billing".into(),
        from: 1,
        to: 0,
        version: 9,
        at_us: 5,
        done_us: Some(6),
    };
    copy.take_backs.insert("m-1".into(), back);
    assert!(waits(&copy, &by("m-1", 2)), "taken back, and still here");
    assert!(!waits(&copy, &OwnerRow::active(0, 9)), "it was given up");
    // A later move brought it here again, and its source keeps nothing.
    let row = to_the_lost_one("m-2", 10, "done");
    copy.moves.insert("m-2".into(), row);
    assert!(!waits(&copy, &by("m-2", 3)), "it lives here again");
}

/// A node that is upgraded reads the copy of the catalog that the older release
/// saved, which has no take-backs. A report brings only what is above the
/// copy's version, so a take-back below it would never come: the first report
/// asks for every row.
#[test]
fn a_saved_catalog_without_take_backs_is_read_anew() {
    let root = scratch("taken-back-saved");
    let path = root.join("catalog-copy.json");
    let copy = cat::CatalogCopy {
        version: 7,
        ..Default::default()
    };
    copy.save(&path).expect("saved");
    let version = || cat::CatalogCopy::load(&path).expect("a copy").version;
    assert_eq!(version(), 7);
    let bytes = std::fs::read(&path).expect("the file");
    let mut file: Value = serde_json::from_slice(&bytes).expect("json");
    let fields = file.as_object_mut().expect("an object");
    fields.remove("take_backs").expect("the take-backs");
    std::fs::write(&path, file.to_string()).expect("written");
    assert_eq!(version(), 0);
    let _ = std::fs::remove_dir_all(&root);
}
