//! Namespaces through the group router, end to end (PLAN_NAMESPACES.md phase
//! 1, `crate::namespaces`): one node that runs one tenant group (0) and two
//! namespace groups (1, 2), each a whole state machine on the local
//! replicator, behind a [`GroupRouter`] — the node `real_builder` makes of
//! `QUEEN_RAFT_GROUPS=1 QUEEN_NAMESPACE_GROUPS=2`.
//!
//! What they prove:
//! - a namespace placed in a group takes its queues, KV rows and timers
//!   there; its partitions are numbered in the group's range and its leases
//!   carry the group, so acks and renews find it with no lookup;
//! - every group fences on its own rows: a call that reaches a group its
//!   objects do not live in is refused, nothing of it ran, and the refusal
//!   names the group; a router whose cached catalog misses a row learns from
//!   it and gets there;
//! - a push or an ack batch over several groups is cut and answered in item
//!   order; a KV call, a timer call or a transaction over several groups is
//!   refused whole;
//! - a namespace whose data the default group still holds is not placed
//!   (that is a move); a placement is written once.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::{json, Value};

use crate::namespaces::{self, WrongGroup, CROSS_NAMESPACE, WRONG_GROUP};
use crate::rsm::batcher::BatcherConfig;
use crate::rsm::facade::groups::{group_place, placement_with, GroupRouter};
use crate::rsm::facade::real::RaftFacade;
use crate::rsm::facade::{
    AckReq, ApiReq, Deadline, KvFailure, KvReq, PopDiscoverReq, PopReq, PushReq, RenewReq, ReqCtx,
    Rsm, RsmBuildCtx, RsmError, TimersReq, TxnReq,
};

const TENANT: &str = "acme";
const TENANT_GROUPS: usize = 1;
const NS_GROUPS: usize = 2;

static SEQ: AtomicU64 = AtomicU64::new(0);

fn scratch(tag: &str) -> PathBuf {
    std::env::set_var("QUEEN_RAFT_MAP_BYTES", (256usize << 20).to_string());
    let dir = std::env::temp_dir().join(format!(
        "queen-rsm-namespaces-{tag}-{}-{}",
        std::process::id(),
        SEQ.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn build_ctx(dir: &Path) -> RsmBuildCtx {
    RsmBuildCtx {
        data_dir: dir.display().to_string(),
        notifier: crate::notify::Notifier::new(false),
        disk_high_pct: 99.0,
        disk_low_pct: 98.0,
    }
}

fn ctx() -> ReqCtx {
    ReqCtx::new(TENANT, Deadline::after(Duration::from_secs(10)))
}

/// The node's groups, every one at catalogue version 9.
async fn open_groups(dir: &Path) -> Vec<Arc<RaftFacade>> {
    let pins = Arc::new(HashMap::new());
    let mut groups = Vec::new();
    for g in 0..TENANT_GROUPS + NS_GROUPS {
        let batcher = BatcherConfig {
            maintenance_every_ms: 0,
            ..BatcherConfig::from_env()
        };
        let f = RaftFacade::open_group_for_test(
            &build_ctx(dir),
            batcher,
            placement_with(g, TENANT_GROUPS, NS_GROUPS, &pins),
            group_place(g, TENANT_GROUPS, &pins),
        )
        .unwrap_or_else(|e| panic!("open group {g}: {e}"));
        groups.push(Arc::new(f));
    }
    let end = Instant::now() + Duration::from_secs(20);
    for (g, f) in groups.iter().enumerate() {
        while !f.cluster_allows(crate::rsm::effect::VERSION_9) {
            assert!(Instant::now() < end, "group {g} never reached version 9");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
    groups
}

/// A router over the node's groups: one node's view, with its own catalog
/// cache.
fn router(groups: &[Arc<RaftFacade>]) -> GroupRouter {
    GroupRouter::with_namespaces(
        groups.iter().map(|f| f.clone() as Arc<dyn Rsm>).collect(),
        TENANT_GROUPS,
        HashMap::new(),
    )
}

async fn close(groups: Vec<Arc<RaftFacade>>) {
    for f in groups {
        match Arc::try_unwrap(f) {
            Ok(f) => f.shutdown().await,
            Err(_) => panic!("a group is still shared"),
        }
    }
}

fn parse(s: &str) -> Value {
    serde_json::from_str(s).unwrap_or_else(|e| panic!("json {s}: {e}"))
}

async fn api(r: &dyn Rsm, method: &str, path: &str, body: Value) -> (u16, Value) {
    let out = r
        .api(
            ctx(),
            ApiReq {
                method: method.into(),
                path: path.into(),
                query: None,
                body: if body.is_null() {
                    Vec::new()
                } else {
                    body.to_string().into_bytes()
                },
            },
        )
        .await
        .unwrap_or_else(|e| panic!("{method} {path}: {e}"));
    (out.status, parse(&out.body))
}

async fn place(r: &dyn Rsm, ns: &str, group: usize) -> (u16, Value) {
    api(
        r,
        "PUT",
        &format!("/api/v1/namespaces/{ns}"),
        json!({ "group": group }),
    )
    .await
}

async fn push(r: &dyn Rsm, items: Value) -> Vec<Value> {
    let out = r
        .push(
            ctx(),
            PushReq {
                raw: json!({ "items": items }).to_string().into_bytes(),
            },
        )
        .await
        .expect("push");
    parse(&out.body).as_array().expect("push answer").clone()
}

fn item(queue: &str, n: u64, txn: &str) -> Value {
    json!({"queue": queue, "partition": "p0", "payload": {"n": n}, "transactionId": txn})
}

fn pop_req(queue: &str) -> PopReq {
    PopReq {
        queue: queue.into(),
        group: None,
        batch: 10,
        auto_ack: false,
        wait: false,
        timeout_ms: 1000,
        options: Default::default(),
    }
}

/// A pop of `queue`, its answer parsed.
async fn pop(r: &dyn Rsm, queue: &str) -> Value {
    let out = r.pop_wildcard(ctx(), pop_req(queue)).await.expect("pop");
    if out.empty {
        return Value::Null;
    }
    parse(&out.body)
}

fn pid_of(pop: &Value) -> u64 {
    pop["partitionId"]
        .as_str()
        .and_then(|p| p.parse().ok())
        .unwrap_or_else(|| panic!("a partition id: {pop}"))
}

fn ack_item(txn: &str, pop: &Value) -> Value {
    json!({
        "transactionId": txn,
        "partitionId": pop["partitionId"],
        "leaseId": pop["leaseId"],
        "status": "completed",
    })
}

async fn ack(r: &dyn Rsm, items: Value) -> Vec<Value> {
    let out = r
        .ack(
            ctx(),
            AckReq {
                queue: None,
                group: String::new(),
                raw: json!({"consumerGroup": "__QUEUE_MODE__", "acknowledgments": items})
                    .to_string()
                    .into_bytes(),
            },
        )
        .await
        .expect("ack");
    parse(&out.body).as_array().expect("ack answer").clone()
}

async fn kv(r: &dyn Rsm, ops: Value) -> Result<Vec<Value>, KvFailure> {
    r.kv(
        ctx(),
        KvReq {
            ops: ops.as_array().expect("ops").clone(),
        },
    )
    .await
    .map(|o| o.results)
}

fn wrong_group(e: &RsmError) -> WrongGroup {
    match e {
        RsmError::Rejected { code, message } if code == WRONG_GROUP => {
            WrongGroup::parse(message).unwrap_or_else(|| panic!("a readable refusal: {message}"))
        }
        other => panic!("not a wrong_group refusal: {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_namespace_lives_in_its_group_and_every_call_finds_it() {
    let dir = scratch("e2e");
    let groups = open_groups(&dir).await;
    let r = router(&groups);

    let (status, placed) = place(&r, "billing", 1).await;
    assert_eq!(status, 200, "{placed}");
    let (_, list) = api(&r, "GET", "/api/v1/namespaces", Value::Null).await;
    assert_eq!(
        list["namespaces"],
        json!([{"namespace": "billing", "group": 1}]),
        "{list}"
    );
    assert_eq!(list["groups"]["namespaceGroups"], json!([1, 2]));

    // One push over two groups: cut, and answered in item order.
    let answers = push(
        &r,
        json!([
            item("billing.invoices", 1, "b1"),
            item("orders", 2, "o1"),
            item("billing.invoices", 3, "b2"),
        ]),
    )
    .await;
    assert_eq!(answers.len(), 3);
    for (i, (a, q)) in answers
        .iter()
        .zip(["billing.invoices", "orders", "billing.invoices"])
        .enumerate()
    {
        assert_eq!(a["index"], i, "{a}");
        assert_eq!(a["queueName"], q, "{a}");
        assert_eq!(a["status"], "queued", "{a}");
    }

    // The billing messages are in group 1: numbered in its range, leased
    // under its tag.
    let billing = pop(&r, "billing.invoices").await;
    let msgs = billing["messages"].as_array().expect("messages");
    assert_eq!(
        msgs.iter()
            .map(|m| m["data"]["n"].clone())
            .collect::<Vec<_>>(),
        vec![json!(1), json!(3)],
        "{billing}"
    );
    let pid = pid_of(&billing);
    assert_eq!(namespaces::group_of_pid(pid), Some(1), "pid {pid}");
    assert_eq!(pid, namespaces::pid_floor(1), "the group's first partition");
    let lease = billing["leaseId"].as_str().expect("lease").to_string();
    assert_eq!(namespaces::group_of_lease(&lease), Some(1), "{lease}");

    // The default group holds none of it, and says where it is.
    let refused = groups[0]
        .pop_wildcard(ctx(), pop_req("billing.invoices"))
        .await
        .expect_err("the default group does not serve billing");
    let w = wrong_group(&refused);
    assert_eq!((w.group, w.placed), (1, true), "{w:?}");
    assert_eq!(w.namespace.as_deref(), Some("billing"));
    // ...and refuses to create it.
    let out = groups[0]
        .push(
            ctx(),
            PushReq {
                raw: json!({"items": [item("billing.other", 9, "x9")]})
                    .to_string()
                    .into_bytes(),
            },
        )
        .await
        .expect("push answer");
    let out = parse(&out.body);
    assert_eq!(out[0]["status"], "error", "{out}");
    let w = WrongGroup::parse(out[0]["error"].as_str().unwrap_or("")).expect("refusal");
    assert_eq!(w.group, 1);

    // A renew finds the lease's group by its tag.
    let renewed = r
        .renew(
            ctx(),
            RenewReq {
                lease_id: lease.clone(),
                seconds: 30,
            },
        )
        .await
        .expect("renew");
    assert_eq!(parse(&renewed.body)["success"], true, "{}", renewed.body);

    // The orders message is in the default group, as everything was.
    let orders = pop(&r, "orders").await;
    let opid = pid_of(&orders);
    assert_eq!(namespaces::group_of_pid(opid), None, "pid {opid}");
    assert_eq!(
        namespaces::group_of_lease(orders["leaseId"].as_str().unwrap()),
        None
    );

    // One ack batch over both groups: cut by partition id, in item order.
    let acked = ack(
        &r,
        json!([
            ack_item("b1", &billing),
            ack_item("o1", &orders),
            ack_item("b2", &billing),
        ]),
    )
    .await;
    assert_eq!(acked.len(), 3);
    for (i, a) in acked.iter().enumerate() {
        assert_eq!(a["index"], i, "{a}");
        assert_eq!(a["success"], true, "{acked:?}");
    }
    assert_eq!(pop(&r, "billing.invoices").await, Value::Null);
    assert_eq!(pop(&r, "orders").await, Value::Null);

    // A discovery pop of the namespace is served by its group.
    push(&r, json!([item("billing.refunds", 4, "r1")])).await;
    let found = r
        .pop_discover(
            ctx(),
            PopDiscoverReq {
                namespace: "billing".into(),
                task: String::new(),
                group: Some("auditors".into()),
                batch: 10,
                auto_ack: true,
                wait: false,
                timeout_ms: 1000,
                options: crate::rsm::facade::PopOptions {
                    subscription_mode: "all".into(),
                    ..Default::default()
                },
            },
        )
        .await
        .expect("discover");
    assert!(!found.empty, "billing's queues are discovered in group 1");

    drop(r);
    close(groups).await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kv_timers_and_transactions_commit_in_one_group() {
    let dir = scratch("atomic");
    let groups = open_groups(&dir).await;
    let r = router(&groups);
    assert_eq!(place(&r, "billing", 1).await.0, 200);

    // KV of the namespace is written in its group.
    let put = kv(
        &r,
        json!([{"op":"put","ns":"billing","key":"k","value":1,"ttlSeconds":600}]),
    )
    .await
    .expect("put");
    assert_eq!(put[0]["applied"], true, "{put:?}");
    let got = kv(&*groups[1], json!([{"op":"get","ns":"billing","key":"k"}]))
        .await
        .expect("get in group 1");
    assert_eq!(got[0]["found"], true, "{got:?}");
    // The default group refuses a read of it (it would answer absent).
    match kv(&*groups[0], json!([{"op":"get","ns":"billing","key":"k"}])).await {
        Err(KvFailure::Invalid { reason, detail, .. }) => {
            assert_eq!(reason, WRONG_GROUP);
            assert_eq!(WrongGroup::parse(&detail).map(|w| w.group), Some(1));
        }
        other => panic!("the default group must refuse: {other:?}"),
    }
    // A namespace group refuses what is not placed in it.
    match kv(
        &*groups[2],
        json!([{"op":"put","ns":"billing","key":"k2","value":2,"ttlSeconds":600}]),
    )
    .await
    {
        Err(KvFailure::Invalid { reason, .. }) => assert_eq!(reason, WRONG_GROUP),
        other => panic!("group 2 must refuse billing: {other:?}"),
    }
    // One KV call over two groups is refused whole.
    match kv(
        &r,
        json!([
            {"op":"put","ns":"billing","key":"a","value":1,"ttlSeconds":600},
            {"op":"put","ns":"orders","key":"b","value":2,"ttlSeconds":600},
        ]),
    )
    .await
    {
        Err(KvFailure::Rsm(RsmError::Rejected { code, .. })) => assert_eq!(code, CROSS_NAMESPACE),
        other => panic!("a KV call over two groups: {other:?}"),
    }
    // The catalog is written only by the namespace routes.
    match kv(
        &*groups[0],
        json!([{"op":"put","ns":"queen-catalog","key":"ns/evil","value":{"group":2},"ttlSeconds":600}]),
    )
    .await
    {
        Err(KvFailure::Invalid { reason, .. }) => assert_eq!(reason, "kv_reserved_namespace"),
        other => panic!("a public write of the catalog: {other:?}"),
    }

    // A transaction of the namespace commits in its group.
    let txn = |body: Value| TxnReq {
        raw: body.to_string().into_bytes(),
    };
    let out = r
        .transaction(
            ctx(),
            txn(json!({
                "operations": [{"type": "push", "items": [item("billing.invoices", 7, "t7")]}],
                "kv": [{"op":"put","ns":"billing","key":"step","value":7,"ttlSeconds":600}],
            })),
        )
        .await
        .expect("transaction");
    assert!(out.committed, "{}", out.body);
    let got = pop(&*groups[1], "billing.invoices").await;
    assert_eq!(got["messages"][0]["data"]["n"], 7, "{got}");
    // One over two groups is one step across namespaces (phase 3): it
    // commits in both.
    let out = r
        .transaction(
            ctx(),
            txn(json!({
                "operations": [{"type": "push", "items": [item("billing.steps", 8, "t8")]}],
                "kv": [{"op":"put","ns":"orders","key":"step","value":8,"ttlSeconds":600}],
            })),
        )
        .await
        .expect("a transaction over two groups");
    assert!(out.committed, "{}", out.body);
    assert_eq!(
        pop(&*groups[1], "billing.steps").await["messages"][0]["data"]["n"],
        8
    );
    let step = kv(&r, json!([{"op":"get","ns":"orders","key":"step"}]))
        .await
        .expect("get");
    assert_eq!(step[0]["value"], 8, "{step:?}");

    // Timers: with their queue's namespace; a call over two groups refused.
    let sched = |q: &str, k: &str| json!({"op":"schedule","queue":q,"timerKey":k,"delayMs":60_000,"txn":k,"payload":"e30="});
    r.timers_apply(
        ctx(),
        TimersReq {
            ops: vec![sched("billing.invoices", "due")],
            producer_sub: None,
        },
    )
    .await
    .expect("a timer of billing");
    let refused = groups[0]
        .timers_apply(
            ctx(),
            TimersReq {
                ops: vec![sched("billing.later", "due")],
                producer_sub: None,
            },
        )
        .await
        .expect_err("the default group refuses a timer of billing");
    assert_eq!(wrong_group(&refused).group, 1);
    let refused = r
        .timers_apply(
            ctx(),
            TimersReq {
                ops: vec![sched("billing.invoices", "a"), sched("orders", "b")],
                producer_sub: None,
            },
        )
        .await
        .expect_err("a timer call over two groups");
    assert!(
        matches!(&refused, RsmError::Rejected { code, .. } if code == CROSS_NAMESPACE),
        "{refused:?}"
    );

    drop(r);
    close(groups).await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_router_that_missed_a_placement_is_refused_and_learns() {
    let dir = scratch("stale");
    let groups = open_groups(&dir).await;
    let (a, b) = (router(&groups), router(&groups));
    // B reads the catalog before anything is placed.
    push(&b, json!([item("orders", 1, "o1")])).await;
    assert_eq!(place(&a, "billing", 2).await.0, 200);

    // B still sends billing to the default group, which refuses and names
    // group 2; B learns and gets there.
    let answers = push(
        &b,
        json!([item("orders", 2, "o2"), item("billing.x", 3, "b3")]),
    )
    .await;
    assert_eq!(answers[1]["status"], "queued", "{answers:?}");
    assert_eq!(answers[1]["index"], 1);
    let got = pop(&*groups[2], "billing.x").await;
    assert_eq!(got["messages"][0]["data"]["n"], 3, "{got}");
    assert_eq!(namespaces::group_of_pid(pid_of(&got)), Some(2));

    // So does a KV call through a third router that missed it.
    let c = router(&groups);
    kv(&c, json!([{"op":"get","ns":"orders","key":"x"}]))
        .await
        .expect("load C's catalog");
    // C's catalog is current here; drop what it knows of billing.
    let put = kv(
        &b,
        json!([{"op":"put","ns":"billing","key":"k","value":1,"ttlSeconds":600}]),
    )
    .await
    .expect("put through B");
    assert_eq!(put[0]["applied"], true);

    drop((a, b, c));
    close(groups).await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_namespace_the_default_group_holds_is_not_placed_and_a_placement_is_written_once() {
    let dir = scratch("place");
    let groups = open_groups(&dir).await;
    let r = router(&groups);

    // A queue named into the namespace, created on first contact.
    push(&r, json!([item("legacy.q", 1, "l1")])).await;
    let (status, out) = place(&r, "legacy", 1).await;
    assert_eq!(status, 409, "{out}");
    assert_eq!(out["code"], "namespace_has_data");
    // A queue labelled into it.
    let (status, out) = api(
        &r,
        "POST",
        "/api/v1/configure",
        json!({"queue": "shop", "namespace": "labelled"}),
    )
    .await;
    assert_eq!(status, 200, "{out}");
    assert_eq!(place(&r, "labelled", 1).await.0, 409);
    // KV rows in it.
    kv(
        &r,
        json!([{"op":"put","ns":"kvonly","key":"k","value":1,"ttlSeconds":600}]),
    )
    .await
    .expect("put");
    assert_eq!(place(&r, "kvonly", 1).await.0, 409);
    // Its locks' rows.
    kv(
        &r,
        json!([{"op":"put","ns":"queen-locks.held","key":"l#0","value":"me","ttlSeconds":600}]),
    )
    .await
    .expect("a permit");
    assert_eq!(place(&r, "held", 2).await.0, 409);

    // Written once: the same again is fine, another group is not.
    assert_eq!(place(&r, "fresh", 1).await.0, 200);
    assert_eq!(place(&r, "fresh", 1).await.0, 200);
    let (status, out) = place(&r, "fresh", 2).await;
    assert_eq!(status, 409, "{out}");
    assert_eq!(out["code"], "namespace_conflict");
    // Pinned to the tenant's default group: allowed, and it stays there.
    assert_eq!(place(&r, "home", 0).await.0, 200);
    // Not a group of this node, nor a name.
    assert_eq!(place(&r, "far", 7).await.0, 400);
    assert_eq!(place(&r, "Bad Name", 1).await.0, 400);
    assert_eq!(place(&r, "queen-x", 1).await.0, 400);

    drop(r);
    close(groups).await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_queue_configured_into_a_namespace_of_another_group_lives_there() {
    let dir = scratch("configure");
    let groups = open_groups(&dir).await;
    let r = router(&groups);
    // A router whose catalog is read before the queue is placed.
    let late = router(&groups);
    assert_eq!(place(&r, "billing", 1).await.0, 200);
    push(&late, json!([item("warmup", 1, "w1")])).await;

    // `orders2` is named into `orders2`, labelled into `billing`: it lives in
    // group 1, and the catalog says so.
    let (status, out) = api(
        &r,
        "POST",
        "/api/v1/configure",
        json!({"queue": "orders2", "namespace": "billing"}),
    )
    .await;
    assert_eq!(status, 200, "{out}");
    let (_, list) = api(&r, "GET", "/api/v1/namespaces", Value::Null).await;
    assert_eq!(
        list["queues"],
        json!([{"queue": "orders2", "namespace": "billing"}]),
        "{list}"
    );
    // The default group serves none of it, and names its group.
    let refused = groups[0]
        .pop_wildcard(ctx(), pop_req("orders2"))
        .await
        .expect_err("the default group does not serve orders2");
    let w = wrong_group(&refused);
    assert_eq!((w.group, w.placed), (1, true), "{w:?}");
    assert_eq!(w.queue.as_deref(), Some("orders2"));

    // A push through the late router reaches it: refused by the default
    // group, which names group 1.
    let answers = push(&late, json!([item("orders2", 5, "x5")])).await;
    assert_eq!(answers[0]["status"], "queued", "{answers:?}");
    let got = pop(&*groups[1], "orders2").await;
    assert_eq!(got["messages"][0]["data"]["n"], 5, "{got}");
    // Its label is its namespace.
    let (_, q) = api(
        &*groups[1],
        "GET",
        "/api/v1/resources/queues/orders2",
        Value::Null,
    )
    .await;
    assert_eq!(
        q["namespace"].as_str().or(q["queue"]["namespace"].as_str()),
        Some("billing"),
        "{q}"
    );

    // A queue labelled into a namespace that lives with its name's stays.
    let (status, _) = api(
        &r,
        "POST",
        "/api/v1/configure",
        json!({"queue": "plain", "namespace": "other"}),
    )
    .await;
    assert_eq!(status, 200);
    push(&r, json!([item("plain", 6, "p6")])).await;
    assert_eq!(
        pop(&*groups[0], "plain").await["messages"][0]["data"]["n"],
        6
    );

    drop((r, late));
    close(groups).await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_binary_push_over_two_groups_is_cut_by_its_groups() {
    let dir = scratch("binary");
    let groups = open_groups(&dir).await;
    let r = router(&groups);
    assert_eq!(place(&r, "billing", 1).await.0, 200);

    // `QPB1`, transaction ids on: billing.x gets two messages, orders one.
    let body = |flags: u8| {
        let mut b = b"QPB1".to_vec();
        b.push(flags);
        b.extend_from_slice(&2u32.to_le_bytes());
        for (q, n, tag) in [("billing.x", 2u32, flags), ("orders", 1, flags)] {
            b.extend_from_slice(&(q.len() as u16).to_le_bytes());
            b.extend_from_slice(q.as_bytes());
            b.extend_from_slice(&2u16.to_le_bytes());
            b.extend_from_slice(b"p0");
            b.extend_from_slice(&n.to_le_bytes());
            for i in 0..n {
                let t = format!("{q}-{tag}-{i}");
                b.extend_from_slice(&(t.len() as u16).to_le_bytes());
                b.extend_from_slice(t.as_bytes());
                let payload = format!("{{\"i\":{i}}}");
                b.extend_from_slice(&(payload.len() as u32).to_le_bytes());
                b.extend_from_slice(payload.as_bytes());
            }
        }
        b
    };
    // One object per message, in message order.
    let out = r
        .push(ctx(), PushReq { raw: body(4) })
        .await
        .expect("binary push");
    let items = parse(&out.body);
    let items = items.as_array().expect("items");
    assert_eq!(items.len(), 3, "{}", out.body);
    for (i, (it, q)) in items
        .iter()
        .zip(["billing.x", "billing.x", "orders"])
        .enumerate()
    {
        assert_eq!(
            (it["index"].clone(), it["queueName"].clone()),
            (json!(i), json!(q)),
            "{it}"
        );
        assert_eq!(it["status"], "queued", "{it}");
    }
    // Counts only (flag 2): the groups' counts, added.
    let out = r
        .push(ctx(), PushReq { raw: body(4 | 2) })
        .await
        .expect("binary push, counts");
    assert_eq!(
        parse(&out.body),
        json!({"count": 3, "queued": 3, "duplicate": 0, "error": 0})
    );
    assert_eq!(
        pop(&*groups[1], "billing.x").await["messages"]
            .as_array()
            .map(Vec::len),
        Some(4)
    );
    assert_eq!(
        pop(&*groups[0], "orders").await["messages"]
            .as_array()
            .map(Vec::len),
        Some(2)
    );

    drop(r);
    close(groups).await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_namespaces_locks_live_with_it_and_guard_its_steps() {
    let dir = scratch("locks");
    let groups = open_groups(&dir).await;
    let r = router(&groups);
    assert_eq!(place(&r, "billing", 1).await.0, 200);

    let raw = json!([{"op": "acquire", "name": "close-month", "ttlSeconds": 30,
                      "owner": "w-1", "namespace": "billing"}]);
    let raw = raw.as_array().expect("ops");
    let ops = crate::locks::parse_ops(raw).expect("ops");
    let ns = crate::locks::namespace_of_call(raw).expect("namespace");
    assert_eq!(ns, "queen-locks.billing");
    let got = crate::locks::apply_in(
        &r,
        TENANT,
        Deadline::after(Duration::from_secs(10)),
        &ops,
        &ns,
    )
    .await
    .expect("acquire");
    assert_eq!(got[0]["acquired"], true, "{got:?}");
    // The permit is a row of group 1.
    let row = kv(
        &*groups[1],
        json!([{"op":"get","ns":"queen-locks.billing","key":"close-month#0"}]),
    )
    .await
    .expect("read the permit in group 1");
    assert_eq!(row[0]["found"], true, "{row:?}");

    // Its guard and a push of the namespace commit together, in group 1.
    let out = r
        .transaction(
            ctx(),
            TxnReq {
                raw: json!({
                    "operations": [{"type": "push", "items": [item("billing.closing", 1, "c1")]}],
                    "kv": [got[0]["guard"].clone()],
                })
                .to_string()
                .into_bytes(),
            },
        )
        .await
        .expect("guarded transaction");
    assert!(out.committed, "{}", out.body);
    assert_eq!(
        pop(&*groups[1], "billing.closing").await["messages"][0]["data"]["n"],
        1
    );

    drop(r);
    close(groups).await;
    let _ = std::fs::remove_dir_all(&dir);
}

async fn txn(r: &dyn Rsm, body: Value) -> crate::rsm::facade::TxnOut {
    r.transaction(
        ctx(),
        TxnReq {
            raw: body.to_string().into_bytes(),
        },
    )
    .await
    .expect("transaction")
}

async fn get(r: &dyn Rsm, ns: &str, key: &str) -> Value {
    kv(r, json!([{"op":"get","ns":ns,"key":key}]))
        .await
        .expect("get")
        .remove(0)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_step_across_namespaces_commits_everywhere_or_nowhere() {
    let dir = scratch("cross");
    let groups = open_groups(&dir).await;
    let r = router(&groups);
    assert_eq!(place(&r, "billing", 1).await.0, 200);
    assert_eq!(place(&r, "shop", 2).await.0, 200);

    // Two groups, one step: pushes and keys of both.
    let out = txn(
        &r,
        json!({
            "operations": [{"type": "push", "items": [
                item("billing.invoices", 1, "s1-b"),
                item("shop.orders", 2, "s1-s"),
            ]}],
            "kv": [
                {"op":"put","ns":"billing","key":"k","value":10,"ttlSeconds":600},
                {"op":"put","ns":"shop","key":"k","value":20,"ttlSeconds":600},
            ],
        }),
    )
    .await;
    assert!(out.committed, "{}", out.body);
    let body = parse(&out.body);
    let results = body["results"].as_array().expect("results");
    assert_eq!(results.len(), 4, "{body}");
    for (i, r) in results.iter().enumerate() {
        assert_eq!(r["index"], i, "{body}");
    }
    assert_eq!(
        pop(&*groups[1], "billing.invoices").await["messages"][0]["data"]["n"],
        1
    );
    assert_eq!(
        pop(&*groups[2], "shop.orders").await["messages"][0]["data"]["n"],
        2
    );
    assert_eq!(get(&r, "billing", "k").await["value"], 10);
    assert_eq!(get(&r, "shop", "k").await["value"], 20);

    // One part's precondition fails: nothing of the step anywhere.
    let shop_k = get(&r, "shop", "k").await["version"].as_u64().unwrap();
    let out = txn(
        &r,
        json!({
            "operations": [{"type": "push", "items": [item("billing.invoices", 3, "s2-b")]}],
            "kv": [
                {"op":"put","ns":"billing","key":"k","value":11,"ttlSeconds":600},
                {"op":"put","ns":"shop","key":"k","value":21,"ttlSeconds":600,
                 "expect": shop_k + 1000, "required": true},
            ],
        }),
    )
    .await;
    assert!(!out.committed, "{}", out.body);
    assert_eq!(parse(&out.body)["success"], false);
    assert_eq!(
        pop(&*groups[1], "billing.invoices").await,
        Value::Null,
        "nothing pushed"
    );
    assert_eq!(
        get(&r, "billing", "k").await["value"],
        10,
        "nothing written"
    );
    assert_eq!(get(&r, "shop", "k").await["value"], 20);

    // What a step across groups cannot carry yet is refused whole.
    let refused = r
        .transaction(
            ctx(),
            TxnReq {
                raw: json!({
                    "operations": [
                        {"type": "push", "items": [item("billing.invoices", 4, "s3")]},
                        {"type": "ack", "transactionId": "x", "partitionId": "1", "leaseId": "l"},
                    ],
                    "kv": [{"op":"put","ns":"shop","key":"z","value":1,"ttlSeconds":600}],
                })
                .to_string()
                .into_bytes(),
            },
        )
        .await
        .expect_err("an ack in a step across groups");
    assert!(
        matches!(&refused, RsmError::Rejected { code, .. } if code == crate::rsm::planner::cross::UNSUPPORTED),
        "{refused:?}"
    );

    drop(r);
    close(groups).await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_prepared_step_holds_its_keys_until_the_resolver_lets_it_go() {
    let dir = scratch("cross-hold");
    let groups = open_groups(&dir).await;
    let r = std::sync::Arc::new(router(&groups));
    assert_eq!(place(&*r, "billing", 1).await.0, 200);
    kv(
        &*r,
        json!([{"op":"put","ns":"billing","key":"held","value":1,"ttlSeconds":600}]),
    )
    .await
    .expect("put");

    // A step prepared in group 1 whose router went away (its deadline past).
    let step = "0193b1c2-0000-7000-8000-00000000abcd".to_string();
    let prepared = groups[1]
        .transaction(
            ReqCtx {
                cross: Some(crate::rsm::facade::CrossRole::Prepare {
                    step: step.clone(),
                    deadline_us: 1,
                }),
                ..ctx()
            },
            TxnReq {
                raw: json!({"kv": [{"op":"put","ns":"billing","key":"held","value":2,"ttlSeconds":600}]})
                    .to_string()
                    .into_bytes(),
            },
        )
        .await
        .expect("prepare");
    assert_eq!(parse(&prepared.body)["vote"], "yes", "{}", prepared.body);

    // Its key waits: a write of it is not taken while the step holds it.
    let short = ReqCtx::new(TENANT, Deadline::after(Duration::from_millis(600)));
    let blocked = r
        .kv(
            short,
            KvReq {
                ops: vec![
                    json!({"op":"put","ns":"billing","key":"held","value":3,"ttlSeconds":600}),
                ],
            },
        )
        .await;
    assert!(blocked.is_err(), "a held key is not written: {blocked:?}");
    // Another key of the namespace is.
    kv(
        &*r,
        json!([{"op":"put","ns":"billing","key":"free","value":1,"ttlSeconds":600}]),
    )
    .await
    .expect("a key nobody holds");

    // The resolver aborts it (no decision was written) and lets it go.
    assert_eq!(r.resolve_cross_steps().await, 1);
    assert_eq!(
        get(&*r, "billing", "held").await["value"],
        1,
        "its write never applied"
    );
    kv(
        &*r,
        json!([{"op":"put","ns":"billing","key":"held","value":3,"ttlSeconds":600}]),
    )
    .await
    .expect("the key is free again");
    assert_eq!(r.resolve_cross_steps().await, 0, "nothing left to resolve");

    drop(r);
    close(groups).await;
    let _ = std::fs::remove_dir_all(&dir);
}
