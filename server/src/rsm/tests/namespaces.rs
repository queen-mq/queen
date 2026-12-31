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

use queen_protocol::scope::{layer, Grant, Scope};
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
        let mut f = f;
        let end = Instant::now() + Duration::from_secs(10);
        let f = loop {
            match Arc::try_unwrap(f) {
                Ok(f) => break f,
                // A step's forget runs after its answer
                // (`GroupRouter::forget_step_later`) and holds its group a
                // moment longer.
                Err(back) => {
                    assert!(Instant::now() < end, "a group is still shared");
                    f = back;
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            }
        };
        f.shutdown().await;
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

/// Configure `queue` into namespace `ns` (`.namespace()`): the only way a
/// queue is in a namespace.
async fn configure(r: &dyn Rsm, queue: &str, ns: &str) {
    let (status, body) = api(
        r,
        "POST",
        "/api/v1/configure",
        json!({"queue": queue, "namespace": ns}),
    )
    .await;
    assert!(status < 300, "configure {queue} into {ns}: {status} {body}");
}

/// Now, in µs since the epoch, plus `ms`.
fn wall_us_plus(ms: i64) -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_micros() as i64
        + ms * 1000
}

/// `YYYY-MM-DDTHH:MM:SS[.f]+00:00` as seconds since the epoch.
fn utc_seconds(t: &str) -> Option<i64> {
    let (date, time) = t.split_once('T')?;
    let mut d = date.split('-').map(|x| x.parse::<i64>().ok());
    let (y, m, day) = (d.next()??, d.next()??, d.next()??);
    let mut h = time.get(..8)?.split(':').map(|x| x.parse::<i64>().ok());
    let (hh, mm, ss) = (h.next()??, h.next()??, h.next()??);
    // Days from the civil date (H. Hinnant's algorithm).
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let mp = (m + 9) % 12;
    let doy = (153 * mp + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;
    Some(days * 86_400 + hh * 3600 + mm * 60 + ss)
}

/// A row of the steps' KV namespace in group `g` (the tenant's), or null.
async fn step_row(g: &dyn Rsm, key: &str) -> Value {
    let out = g
        .kv(
            ctx(),
            KvReq {
                ops: vec![json!({"op": "get", "ns": crate::namespaces::CROSS_KV_NS, "key": key})],
            },
        )
        .await
        .expect("read a step row");
    out.results.first().cloned().unwrap_or(Value::Null)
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
    // In its namespace by its configure (`.namespace()`), not by its name.
    configure(&r, "billing.invoices", "billing").await;
    configure(&r, "billing.other", "billing").await;
    configure(&r, "billing.refunds", "billing").await;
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
    // In its namespace by its configure (`.namespace()`), not by its name.
    configure(&r, "billing.invoices", "billing").await;
    configure(&r, "billing.steps", "billing").await;
    configure(&r, "billing.later", "billing").await;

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
    // In its namespace by its configure (`.namespace()`), not by its name.
    configure(&a, "billing.x", "billing").await;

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
    // And so it is once the namespace has queues: an app that places its
    // namespace at every start is answered the same every time.
    configure(&r, "fresh.q", "fresh").await;
    push(&r, json!([item("fresh.q", 1, "f1")])).await;
    let (status, out) = place(&r, "fresh", 1).await;
    assert_eq!(status, 200, "{out}");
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

/// A JSON fetch, or a read of offsets, whose entries name queues of two
/// groups: each group answers its own entries, the answer keeps the order
/// asked. The router used to send the whole call to the first queue's group,
/// and the other queues' entries came back empty with
/// UNKNOWN_TOPIC_OR_PARTITION (Jepsen W1 in namespace mode, 2026-12-18).
/// A call with queues in its body that cannot be cut by entry is refused
/// when they live in two groups, not answered by one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fetch_naming_queues_of_two_groups_reads_each_in_its_group() {
    let dir = scratch("fetch-two-groups");
    let groups = open_groups(&dir).await;
    let r = router(&groups);
    assert_eq!(place(&r, "billing", 1).await.0, 200);
    configure(&r, "bills", "billing").await;
    push(
        &r,
        json!([item("orders", 1, "o1"), item("orders", 2, "o2")]),
    )
    .await;
    push(&r, json!([item("bills", 3, "b3")])).await;

    let entry = |q: &str, offset: u64| json!({"queue": q, "partition": "p0", "offset": offset});
    let (status, out) = api(
        &r,
        "POST",
        "/api/v1/fetch",
        json!({"entries": [entry("bills", 0), entry("orders", 0), entry("orders", 1)],
               "maxWaitMs": 0}),
    )
    .await;
    assert_eq!(status, 200, "{out}");
    let entries = out["entries"].as_array().expect("entries");
    assert_eq!(entries.len(), 3, "{out}");
    let first_n = |e: &Value| e["records"][0]["payload"]["n"].as_u64();
    assert_eq!(
        (entries[0]["queue"].as_str(), first_n(&entries[0])),
        (Some("bills"), Some(3)),
        "{out}"
    );
    assert_eq!(
        (entries[1]["queue"].as_str(), first_n(&entries[1])),
        (Some("orders"), Some(1)),
        "{out}"
    );
    assert_eq!(first_n(&entries[2]), Some(2), "{out}");
    assert!(
        entries.iter().all(|e| e.get("error").is_none()),
        "no entry answered as unknown: {out}"
    );

    let (status, out) = api(
        &r,
        "POST",
        "/api/v1/fetch/offsets",
        json!({"entries": [{"queue": "orders", "partition": "p0", "timestamp": 0},
                           {"queue": "bills", "partition": "p0", "timestamp": 0}]}),
    )
    .await;
    assert_eq!(status, 200, "{out}");
    let marks: Vec<_> = out["entries"]
        .as_array()
        .expect("entries")
        .iter()
        .map(|e| {
            (
                e["queue"].as_str().map(str::to_string),
                e["highWatermark"].as_u64(),
            )
        })
        .collect();
    assert_eq!(
        marks,
        vec![
            (Some("orders".to_string()), Some(2)),
            (Some("bills".to_string()), Some(1))
        ],
        "{out}"
    );

    let refused = r
        .api(
            ctx(),
            ApiReq {
                method: "POST".into(),
                path: "/api/v1/partitions/changed".into(),
                query: None,
                body: json!({"queues": [{"queue": "orders"}, {"queue": "bills"}]})
                    .to_string()
                    .into_bytes(),
            },
        )
        .await;
    match refused {
        Err(RsmError::Rejected { code, .. }) => assert_eq!(code, "cross_namespace"),
        other => panic!("refused as cross_namespace, not answered by one group: {other:?}"),
    }

    drop(r);
    close(groups).await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_binary_push_over_two_groups_is_cut_by_its_groups() {
    let dir = scratch("binary");
    let groups = open_groups(&dir).await;
    let r = router(&groups);
    assert_eq!(place(&r, "billing", 1).await.0, 200);
    // In its namespace by its configure (`.namespace()`), not by its name.
    configure(&r, "billing.x", "billing").await;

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

/// A binary push of no message, in every form, is answered as one raft group
/// answers it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_binary_push_of_nothing_is_answered_with_several_groups_too() {
    let dir = scratch("binary-empty");
    let groups = open_groups(&dir).await;
    let r = router(&groups);
    assert_eq!(place(&r, "billing", 1).await.0, 200);
    for flags in [0u8, 2, 4, 8, 8 | 2] {
        let raw = [b"QPB1", &[flags][..], &0u32.to_le_bytes()].concat();
        let alone = groups[0].push(ctx(), PushReq { raw: raw.clone() }).await;
        let routed = r.push(ctx(), PushReq { raw }).await;
        assert_eq!(alone.expect("one group").body, "[]", "flags {flags}");
        assert_eq!(routed.expect("the router").body, "[]", "flags {flags}");
    }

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
    // In its namespace by its configure (`.namespace()`), not by its name.
    configure(&r, "billing.closing", "billing").await;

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
    // In its namespace by its configure (`.namespace()`), not by its name.
    configure(&r, "billing.invoices", "billing").await;
    configure(&r, "shop.orders", "shop").await;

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

    // What a step across groups cannot carry yet is refused whole: a
    // position that forgets a group's place.
    let refused = r
        .transaction(
            ctx(),
            TxnReq {
                raw: json!({
                    "operations": [
                        {"type": "push", "items": [item("billing.invoices", 4, "s3")]},
                    ],
                    "kv": [{"op":"put","ns":"shop","key":"z","value":1,"ttlSeconds":600}],
                    "positions": [{"queue": "shop.orders", "partition": "p0",
                                   "consumerGroup": "g", "offset": null}],
                })
                .to_string()
                .into_bytes(),
            },
        )
        .await
        .expect_err("a forgotten position in a step across groups");
    assert!(
        matches!(&refused, RsmError::Rejected { code, .. } if code == crate::rsm::planner::cross::UNSUPPORTED),
        "{refused:?}"
    );

    drop(r);
    close(groups).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A condition without `required` decides its own op, never the step: the same
/// ops answer the same in a step over two groups as in one group, each at its
/// place, and change the same keys. Until 2026-12-29 the step wrote over a
/// value the condition did not match, and answered `applied: true`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_condition_that_is_not_required_holds_in_a_step_as_in_one_group() {
    let dir = scratch("cross-conditions");
    let groups = open_groups(&dir).await;
    let r = router(&groups);
    assert_eq!(place(&r, "billing", 1).await.0, 200);
    assert_eq!(place(&r, "shop", 2).await.0, 200);
    let mut answers = Vec::new();
    for kind in ["one", "step"] {
        let at = |key: &str| format!("{kind}-{key}");
        let mut seen = std::collections::HashMap::new();
        for (key, v) in [
            ("a", 1),
            ("b", 2),
            ("c", 3),
            ("d", 4),
            ("e", 5),
            ("g", 6),
            ("l", 7),
        ] {
            let put = kv(&r, json!([put_kv("billing", &at(key), v)]));
            let put = put.await.expect("seed").remove(0);
            seen.insert(key, put["version"].as_u64().expect("version"));
        }
        let mut ops = vec![
            json!({"op":"check","ns":"billing","key":at("l"),"expect":seen["l"],"required":true}),
            json!({"op":"put","ns":"billing","key":at("a"),"value":100,"ttlSeconds":600,"expect":777_777}),
            json!({"op":"putIfAbsent","ns":"billing","key":at("b"),"value":100,"ttlSeconds":600}),
            json!({"op":"delete","ns":"billing","key":at("c"),"expect":777_777}),
            json!({"op":"incr","ns":"billing","key":at("d"),"delta":100,"max":50,"ttlSeconds":600}),
            json!({"op":"check","ns":"billing","key":at("g"),"expect":0}),
            json!({"op":"put","ns":"billing","key":at("e"),"value":100,"ttlSeconds":600,"expect":seen["e"]}),
            json!({"op":"putIfAbsent","ns":"billing","key":at("f"),"value":100,"ttlSeconds":600}),
        ];
        if kind == "step" {
            ops.push(put_kv("shop", "other-group", 1));
        }
        let out = txn(&r, json!({ "kv": ops })).await;
        assert!(out.committed, "{}", out.body);
        let body = parse(&out.body);
        assert_eq!(
            body["groups"],
            if kind == "step" {
                json!(2)
            } else {
                Value::Null
            }
        );
        let results = body["results"].as_array().expect("results");
        let said: Vec<Value> = results[..8]
            .iter()
            .map(|r| json!([r["op"], r["applied"], r["reason"], r["value"]]))
            .collect();
        let mut left = Vec::new();
        for key in ["a", "b", "c", "d", "e", "f"] {
            left.push(get(&r, "billing", &at(key)).await["value"].clone());
        }
        assert_eq!(left, [1, 2, 3, 4, 100, 100], "{kind}: {body}");
        answers.push(said);
    }
    assert_eq!(answers[0], answers[1], "one group, then the step");
    let applied: Vec<&Value> = answers[1].iter().map(|r| &r[1]).collect();
    assert_eq!(
        applied,
        [true, false, false, false, false, false, true, true]
    );

    drop(r);
    close(groups).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// The same transactions are sent twice. In the run `one` both of their
/// namespaces, `one-a` and `one-b`, are in sub-cluster 1. In the run `two`,
/// `two-b` is in sub-cluster 2, and each transaction is a step.
const RUNS: [&str; 2] = ["one", "two"];

/// Both runs' namespaces, with a queue `<namespace>.in` in each.
async fn place_runs(r: &dyn Rsm) {
    for (ns, group) in [("one-a", 1), ("one-b", 1), ("two-a", 1), ("two-b", 2)] {
        assert_eq!(place(r, ns, group).await.0, 200, "{ns}");
        configure(r, &format!("{ns}.in"), ns).await;
    }
}

/// What a client of HTTP reads of the transaction `body` makes for each run:
/// the status, and the body without the id of the transaction. Both runs must
/// be told the same. Their names are compared as one, the ids in `alike` too,
/// and `version` as the one of the row at `row`, a namespace and a key: each
/// sub-cluster counts its own.
async fn told(
    r: &dyn Rsm,
    case: &str,
    row: Option<(&str, &str)>,
    alike: [&str; 2],
    body: impl Fn(&str) -> Value,
) -> (u16, Value) {
    let mut answers = Vec::new();
    for (run, id) in RUNS.into_iter().zip(alike) {
        let out = txn(r, body(run)).await;
        assert!(!out.committed, "{case}, {run}: {}", out.body);
        let mut text = out.body.replace(&format!("{run}-"), "run-");
        if !id.is_empty() {
            text = text.replace(id, "its-id");
        }
        let mut said = parse(&text);
        let step = said.as_object_mut().expect("an object");
        assert!(step.remove("transactionId").is_some_and(|t| t.is_string()));
        if let Some((ns, key)) = row {
            let is = get(r, &format!("{run}-{ns}"), key).await["version"].take();
            assert!(is.is_u64(), "{case}, {run}: no row {ns}/{key}");
            assert_eq!(said["version"], is, "{case}, {run}: {said}");
            said["version"] = json!("the row's");
        }
        answers.push((out.status, said));
    }
    let two = answers.pop().expect("two");
    let one = answers.pop().expect("one");
    assert_eq!(two, one, "{case}: over two sub-clusters, then in one");
    two
}

/// A step that cannot commit is answered as the same transaction is in one
/// sub-cluster: with its status, reason, words and fields, and the index of the
/// operation in the client's own transaction. When several parts of it cannot
/// commit, the reason told is the one that one sub-cluster comes to first.
///
/// Until 2026-12-30 the reason was `cross_vote_no` for all of these, with
/// nothing to branch on. Every SDK throws it, where `kv_precondition` is
/// returned: a worker tried a step that was done already until the message was
/// dead-lettered.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_step_that_cannot_commit_answers_as_one_sub_cluster_does() {
    let dir = scratch("cross-answers");
    let groups = open_groups(&dir).await;
    let r = router(&groups);
    place_runs(&r).await;
    let big = "v".repeat(5_000);
    let (mut leased, mut run_out) = (HashMap::new(), HashMap::new());
    for run in RUNS {
        let (a, b) = (format!("{run}-a"), format!("{run}-b"));
        configure_leased(&r, &format!("{b}.short"), &b, 1).await;
        let reads = json!({"queue": format!("{b}.reads"), "namespace": b,
                           "options": {"from": format!("{b}.in")}});
        let (status, made) = api(&r, "POST", "/api/v1/configure", reads).await;
        assert!(status < 300, "a reading queue: {status} {made}");
        push(
            &r,
            json!([
                item(&format!("{a}.in"), 1, "a-1"),
                item(&format!("{b}.in"), 1, "b-1"),
                item(&format!("{b}.short"), 1, "s-1"),
            ]),
        )
        .await;
        leased.insert(run, pop(&r, &format!("{a}.in")).await);
        run_out.insert(run, pop(&r, &format!("{b}.short")).await);
        kv(&r, json!([put_kv(&a, "seen", 1)])).await.expect("seed");
        kv(
            &r,
            json!([
                put_kv(&b, "there", 7),
                put_kv(&b, "left", 5),
                {"op":"put","ns":b,"key":"lock","value":{"owner":"w2"},"ttlSeconds":600},
                {"op":"put","ns":b,"key":"big","value":big,"ttlSeconds":600},
            ]),
        )
        .await
        .expect("seed");
    }
    // The lease of `s-1` runs out.
    tokio::time::sleep(Duration::from_millis(1_600)).await;
    let pushes = |items: Value| json!({"type": "push", "items": items});
    let a_in = |run: &str, txn: &str| item(&format!("{run}-a.in"), 2, txn);
    let b_in = |run: &str, txn: &str| item(&format!("{run}-b.in"), 2, txn);
    // A write that no row has the version of.
    let lost = |ns: String, key: &str| {
        json!({"op":"put","ns":ns,"key":key,"value":0,"ttlSeconds":600,
               "expect":777_777,"required":true})
    };
    let no = ["", ""];

    let (status, said) = told(
        &r,
        "a message pushed before",
        None,
        no,
        |run| json!({"operations": [pushes(json!([a_in(run, "n-1"), b_in(run, "b-1")]))]}),
    )
    .await;
    assert_eq!((status, &said["reason"]), (200, &json!("duplicate")));

    let (status, said) = told(&r, "a push to a reading queue", None, no, |run| {
        let reads = item(&format!("{run}-b.reads"), 2, "n-2");
        json!({"operations": [pushes(json!([a_in(run, "n-1"), reads]))]})
    })
    .await;
    assert_eq!((status, &said["reason"]), (200, &json!("reading_queue")));

    // Three messages, an ack and two writes stand before it in the client's
    // transaction, and one of each before it in its part.
    let at = Some(("b", "there"));
    let (status, said) = told(&r, "a lost condition", at, no, |run| {
        json!({
            "operations": [
                pushes(json!([a_in(run, "n-1"), b_in(run, "n-2"), a_in(run, "n-3")])),
                ack_op("a-1", &leased[run]),
            ],
            "kv": [
                put_kv(&format!("{run}-a"), "new", 1),
                put_kv(&format!("{run}-b"), "new", 1),
                lost(format!("{run}-b"), "there"),
            ],
        })
    })
    .await;
    assert_eq!((status, &said["reason"]), (200, &json!("kv_precondition")));
    assert_eq!(
        (&said["failedIndex"], &said["kvReason"], &said["value"]),
        (&json!(6), &json!("version"), &json!(7)),
        "{said}"
    );

    let (_, said) = told(&r, "a key that is there", at, no, |run| {
        json!({
            "operations": [pushes(json!([a_in(run, "n-1")]))],
            "kv": [{"op":"putIfAbsent","ns":format!("{run}-b"),"key":"there",
                    "value":0,"ttlSeconds":600,"required":true}],
        })
    })
    .await;
    assert_eq!(
        (&said["failedIndex"], &said["kvReason"], &said["value"]),
        (&json!(1), &json!("exists"), &json!(7)),
        "{said}"
    );

    // What `.guard(lock)` puts on a transaction: its caller reads who has it.
    let at = Some(("b", "lock"));
    let (_, said) = told(&r, "a lock of another worker", at, no, |run| {
        json!({
            "operations": [pushes(json!([a_in(run, "n-1")]))],
            "kv": [{"op":"check","ns":format!("{run}-b"),"key":"lock",
                    "expect":777_777,"required":true}],
        })
    })
    .await;
    assert_eq!(
        (&said["kvReason"], &said["value"]["owner"]),
        (&json!("version"), &json!("w2")),
        "{said}"
    );

    let at = Some(("b", "left"));
    let (_, said) = told(&r, "a counter at its limit", at, no, |run| {
        json!({
            "operations": [pushes(json!([a_in(run, "n-1")]))],
            "kv": [{"op":"incr","ns":format!("{run}-b"),"key":"left","delta":1,"max":5,
                    "ttlSeconds":600,"required":true}],
        })
    })
    .await;
    assert_eq!(
        (&said["kvReason"], &said["value"]),
        (&json!("limit"), &json!(5)),
        "{said}"
    );

    // Too long for the answer: one sub-cluster then says none of the four.
    let (_, said) = told(&r, "a long value", None, no, |run| {
        json!({
            "operations": [pushes(json!([a_in(run, "n-1")]))],
            "kv": [lost(format!("{run}-b"), "big")],
        })
    })
    .await;
    assert_eq!(said["reason"], "kv_precondition", "{said}");
    for field in ["failedIndex", "kvReason", "version", "value"] {
        assert_eq!(said.get(field), None, "{said}");
    }

    let (status, said) = told(&r, "a write without its ttl", None, no, |run| {
        json!({
            "operations": [pushes(json!([a_in(run, "n-1")]))],
            "kv": [{"op":"put","ns":format!("{run}-b"),"key":"new","value":1}],
        })
    })
    .await;
    assert_eq!(
        (status, &said["reason"]),
        (400, &json!("kv_expiry_not_specified")),
        "{said}"
    );

    // Two parts that cannot commit.
    let at = Some(("a", "seen"));
    let (_, said) = told(&r, "two lost conditions", at, no, |run| {
        json!({
            "operations": [pushes(json!([b_in(run, "n-1")]))],
            "kv": [
                lost(format!("{run}-b"), "there"),
                lost(format!("{run}-a"), "seen"),
            ],
        })
    })
    .await;
    assert_eq!(
        (&said["failedIndex"], &said["value"]),
        (&json!(2), &json!(1)),
        "by their namespaces, not by their places: {said}"
    );

    let (_, said) = told(&r, "a lost condition and a duplicate", None, no, |run| {
        json!({
            "operations": [pushes(json!([a_in(run, "n-1"), b_in(run, "b-1")]))],
            "kv": [lost(format!("{run}-a"), "seen")],
        })
    })
    .await;
    assert_eq!(said["reason"], "duplicate", "{said}");

    let id = |run: &str| pid_of(&run_out[run]).to_string();
    let (one, two) = (id("one"), id("two"));
    let ids = [one.as_str(), two.as_str()];
    let (_, said) = told(&r, "a duplicate and a late ack", None, ids, |run| {
        json!({"operations": [
            pushes(json!([a_in(run, "a-1")])),
            ack_op("s-1", &run_out[run]),
        ]})
    })
    .await;
    assert_eq!(said["reason"], "rejected_ack", "{said}");

    // Nothing of any of them is there.
    for run in RUNS {
        for ns in ["a", "b"] {
            let ns = format!("{run}-{ns}");
            assert_eq!(get(&r, &ns, "new").await["found"], false, "{ns}");
        }
        let b = pop(&r, &format!("{run}-b.in")).await;
        assert_eq!(txns_of(&b), ["b-1"], "{b}");
        let a = &leased[run];
        assert_eq!(txns_of(a), ["a-1"], "{a}");
        let acked = ack(&r, json!([ack_item("a-1", a)])).await;
        assert_eq!(acked[0]["success"], true, "still leased: {acked:?}");
        let a = pop(&r, &format!("{run}-a.in")).await;
        assert!(a.is_null(), "{a}");
    }

    drop(r);
    close(groups).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// What a member refuses with an error of its own is that error for a step
/// too, with the status one sub-cluster gives it. Until 2026-12-30 a name that
/// is too long was a 200 over two sub-clusters. A caller with grants was
/// refused for every step, also for one that was decided to commit: the router
/// read the step's decision with the caller's grants, which do not cover it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_step_that_a_member_refuses_fails_as_in_one_sub_cluster() {
    let dir = scratch("cross-refused");
    let groups = open_groups(&dir).await;
    let r = router(&groups);
    place_runs(&r).await;
    let queue = |run: &str, ns: &str| format!("{run}-{ns}.in");
    let body = |run: &str, partition: &str, id: &str| {
        let last = json!({"queue": queue(run, "b"), "partition": partition, "payload": 1,
                          "transactionId": id});
        let items = json!([item(&queue(run, "a"), 1, "n-1"), last]);
        let body = json!({"operations": [{"type": "push", "items": items}]});
        TxnReq {
            raw: body.to_string().into_bytes(),
        }
    };
    let may_push_to = |queues: &[String]| {
        let grant = |q: &String| json!({"queue": q, "ops": ["produce"]});
        let grants = Value::Array(queues.iter().map(grant).collect());
        let grants: Vec<Grant> = serde_json::from_value(grants).expect("grants");
        let mut caller = ctx();
        caller.scope = Some(Arc::new(Scope::new(vec![layer(&grants, None)])));
        caller
    };
    let (long, wide) = ("p".repeat(600), "t".repeat(70_000));
    for (status, partition, id, limited) in [
        (413, long.as_str(), "n-2", false),
        (400, "p0", wide.as_str(), false),
        (403, "p0", "n-2", true),
    ] {
        let mut told = Vec::new();
        for run in RUNS {
            let caller = if limited {
                may_push_to(&[queue(run, "a")])
            } else {
                ctx()
            };
            let Err(e) = r.transaction(caller, body(run, partition, id)).await else {
                panic!("{status}, {run}: answered");
            };
            let words = e.to_string().replace(&format!("{run}-"), "run-");
            let code = e.code();
            let is = crate::handlers::raft::err_response(e).status().as_u16();
            told.push((is, code, words));
        }
        assert_eq!(told[1], told[0], "over two sub-clusters, then in one");
        assert_eq!(told[1].0, status, "{told:?}");
    }

    // Nothing of them is there, or these would be duplicates.
    for run in RUNS {
        let caller = may_push_to(&[queue(run, "a"), queue(run, "b")]);
        let out = r.transaction(caller, body(run, "p0", "n-2")).await;
        let out = out.unwrap_or_else(|e| panic!("{run}: its grants cover it: {e}"));
        assert!(out.committed, "{run}: {}", out.body);
        assert_eq!(txns_of(&pop(&r, &queue(run, "a")).await), ["n-1"]);
        assert_eq!(txns_of(&pop(&r, &queue(run, "b")).await), ["n-2"]);
    }

    drop(r);
    close(groups).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A router of an older release reads the `vote`, the `reason`, the `error` and
/// the `code` of a member's vote, and they are what they always were. The
/// answer of one sub-cluster stands beside them, its index the part's.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_members_no_reads_as_before_to_an_older_router() {
    let dir = scratch("cross-vote");
    let groups = open_groups(&dir).await;
    let r = router(&groups);
    assert_eq!(place(&r, "billing", 1).await.0, 200);
    configure(&r, "billing.invoices", "billing").await;
    push(&r, json!([item("billing.invoices", 1, "m-1")])).await;
    kv(&r, json!([put_kv("billing", "seen", 1)]))
        .await
        .expect("seed");
    let member: &dyn Rsm = &*groups[1];
    let step = |n: u64| format!("01a29300-0000-7000-8000-{n:012}");
    let part = |txn: &str, expect: Value| {
        json!({
            "operations": [{"type": "push", "items": [item("billing.invoices", 2, txn)]}],
            "kv": [{"op":"put","ns":"billing","key":"seen","value":2,"ttlSeconds":600,
                    "expect":expect,"required":true}],
        })
    };
    let version = get(&r, "billing", "seen").await["version"].take();

    let pushed = part("m-1", version.clone());
    let mut no = vote_in(member, &step(1), vec![1, 2], 60_000, pushed).await;
    let answer = no["answer"].take();
    assert_eq!(answer["reason"], "duplicate", "{answer}");
    let words = answer["error"].as_str().expect("words");
    assert!(words.starts_with("QDUP a pushed message"), "{words}");
    let before = json!({"vote": "no", "reason": "cross_vote_no",
                        "error": format!("duplicate: {words}"), "answer": null});
    assert_eq!(no, before);

    let lost = part("m-2", json!(777_777));
    let mut no = vote_in(member, &step(2), vec![1, 2], 60_000, lost).await;
    let answer = no["answer"].take();
    assert_eq!(answer["reason"], "kv_precondition", "{answer}");
    assert_eq!(answer["failedIndex"], 1, "{answer}");
    let words = "kv_precondition: a required KV precondition does not hold";
    let before = json!({"vote": "no", "reason": "cross_vote_no", "error": words,
                        "answer": null, "kvKey": ["billing", "seen"]});
    assert_eq!(no, before);

    // The key is another step's: nothing is known of what it will hold.
    let holds = part("m-3", version.clone());
    prepare_in(member, &step(3), vec![1, 2], 60_000, holds.clone()).await;
    let second = part("m-4", version);
    let mut no = vote_in(member, &step(4), vec![1, 2], 60_000, second).await;
    assert!(no["error"].take().is_string(), "{no}");
    let before = json!({"vote": "no", "reason": "cross_vote_busy", "error": null});
    assert_eq!(no, before);
    finish_in(member, &step(3), false, holds).await;

    drop(r);
    close(groups).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A transaction sent again after it committed (its answer was lost) is told
/// that it is done, with the reason one sub-cluster gives, and writes nothing a
/// second time.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_step_sent_again_after_it_committed_answers_as_one_sub_cluster_does() {
    let dir = scratch("cross-again");
    let groups = open_groups(&dir).await;
    let r = router(&groups);
    place_runs(&r).await;
    let mut leased = HashMap::new();
    for run in RUNS {
        let input = format!("{run}-a.in");
        push(&r, json!([item(&input, 1, "in")])).await;
        leased.insert(run, pop(&r, &input).await);
    }
    let once = |ns: String, key: &str, by: &str| {
        json!({"op":"putIfAbsent","ns":ns,"key":key,"value":{"by":by},
               "ttlSeconds":600,"required":true})
    };
    let pushes =
        |queue: String, txn: &str| json!({"type": "push", "items": [item(&queue, 2, txn)]});
    // A worker's step: its input, what it makes of it, and its marker.
    let worked = |run: &str| {
        json!({
            "operations": [ack_op("in", &leased[run]), pushes(format!("{run}-b.in"), "out")],
            "kv": [once(format!("{run}-b"), "worked", "w1")],
        })
    };
    // A message with an id of its own, and the marker elsewhere.
    let sent = |run: &str| {
        json!({
            "operations": [pushes(format!("{run}-a.in"), "sent")],
            "kv": [once(format!("{run}-b"), "sent", "w1")],
        })
    };
    // The marker alone says it: the message has a new id each time.
    let marked = |run: &str, by: &str| {
        json!({
            "operations": [pushes(format!("{run}-b.in"), &format!("by-{by}"))],
            "kv": [once(format!("{run}-a"), "marked", by)],
        })
    };
    for run in RUNS {
        for body in [worked(run), sent(run), marked(run, "w1")] {
            let out = txn(&r, body).await;
            assert!(out.committed, "{run}: {}", out.body);
            let groups = parse(&out.body)["groups"].take();
            assert_eq!(groups == 2, run == "two", "{run}: {}", out.body);
        }
    }

    let id = |run: &str| pid_of(&leased[run]).to_string();
    let (one, two) = (id("one"), id("two"));
    let ids = [one.as_str(), two.as_str()];
    let (_, said) = told(&r, "its input is acked", None, ids, worked).await;
    assert_eq!(said["reason"], "rejected_ack", "{said}");
    let (_, said) = told(&r, "its message is there", None, ["", ""], sent).await;
    assert_eq!(said["reason"], "duplicate", "{said}");
    let at = Some(("a", "marked"));
    let (_, said) = told(&r, "its marker is there", at, ["", ""], |run| {
        marked(run, "w2")
    })
    .await;
    assert_eq!(
        (&said["reason"], &said["kvReason"], &said["value"]["by"]),
        (&json!("kv_precondition"), &json!("exists"), &json!("w1")),
        "{said}"
    );
    assert_eq!(said["failedIndex"], 1, "{said}");

    for run in RUNS {
        let b = pop(&r, &format!("{run}-b.in")).await;
        assert_eq!(txns_of(&b), ["out", "by-w1"], "{b}");
        let a = pop(&r, &format!("{run}-a.in")).await;
        assert_eq!(txns_of(&a), ["sent"], "{a}");
    }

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

    // A step prepared in group 1 whose router goes away (its deadline near).
    let step = "0193b1c2-0000-7000-8000-00000000abcd".to_string();
    let prepared = groups[1]
        .transaction(
            ReqCtx {
                cross: Some(crate::rsm::facade::CrossRole::Prepare {
                    step: step.clone(),
                    deadline_us: wall_us_plus(300),
                    groups: vec![1],
                    decider: None,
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

    // Past its deadline, the resolver aborts it (no decision was written)
    // and lets it go. The abort stays, for a router that comes to decide only
    // now (`cross_sim`: a step let go before all its parts arrived).
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(r.resolve_cross_steps().await, 1);
    // (Decided in its decision group: group 1, its only one.)
    assert_eq!(
        step_row(&*groups[1], &namespaces::cross_decision_key(&step)).await["value"],
        json!({"commit": false}),
        "the step's router still finds the abort"
    );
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

/// The resolver reads every prepared step of a group, a page at a time: with
/// pages of 2, a third stuck step is resolved too and lets its key go
/// (2026-12-17: one page only left the steps past it unresolved, keys held).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_resolver_reads_every_prepared_step_past_its_first_page() {
    let dir = scratch("cross-pages");
    let groups = open_groups(&dir).await;
    let r = std::sync::Arc::new(router(&groups));
    assert_eq!(place(&*r, "billing", 1).await.0, 200);
    for i in 0..3 {
        let prepared = groups[1]
            .transaction(
                ReqCtx {
                    cross: Some(crate::rsm::facade::CrossRole::Prepare {
                        step: format!("0193b1c2-0000-7000-8000-00000000000{i}"),
                        deadline_us: wall_us_plus(300),
                        groups: vec![1],
                        decider: None,
                    }),
                    ..ctx()
                },
                TxnReq {
                    raw: json!({"kv": [{"op":"put","ns":"billing","key":format!("k{i}"),"value":i,"ttlSeconds":600}]})
                        .to_string()
                        .into_bytes(),
                },
            )
            .await
            .expect("prepare");
        assert_eq!(parse(&prepared.body)["vote"], "yes", "{}", prepared.body);
    }
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(
        r.resolve_cross_steps_paged(2).await,
        3,
        "all three, over two pages"
    );
    // The last one's key is free again: its hold went with it.
    kv(
        &*r,
        json!([{"op":"put","ns":"billing","key":"k2","value":9,"ttlSeconds":600}]),
    )
    .await
    .expect("the key past the first page is free");
    assert_eq!(r.resolve_cross_steps_paged(2).await, 0, "nothing left");

    drop(r);
    close(groups).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A queue is in a namespace only by its configure (`.namespace()`): its name
/// says nothing (2026-12-17). A first contact makes a queue in the default
/// group; a namespace group never makes one that way.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_queue_is_in_a_namespace_only_by_its_configure() {
    let dir = scratch("by-configure");
    let groups = open_groups(&dir).await;
    let r = router(&groups);
    assert_eq!(place(&r, "billing", 1).await.0, 200);

    // Pushed without a configure: the default group's, whatever its name.
    let answers = push(&r, json!([item("billing.unplaced", 1, "u1")])).await;
    assert_eq!(answers[0]["status"], "queued", "{answers:?}");
    let got = pop(&*groups[0], "billing.unplaced").await;
    assert_eq!(got["messages"][0]["data"]["n"], 1, "{got}");
    assert!(
        pid_of(&got) < namespaces::pid_floor(1),
        "a default-group partition: {got}"
    );

    // A namespace group refuses a first contact of a queue it does not hold.
    let out = groups[1]
        .push(
            ctx(),
            PushReq {
                raw: json!({"items": [item("billing.nobody", 2, "n2")]})
                    .to_string()
                    .into_bytes(),
            },
        )
        .await
        .expect("push answer");
    let out = parse(&out.body);
    assert_eq!(out[0]["status"], "error", "{out}");
    assert!(
        out[0]["error"]
            .as_str()
            .unwrap_or("")
            .contains("queue_not_configured"),
        "{out}"
    );

    // Configured into billing: group 1's, and the default group will not
    // make it (its row came first).
    configure(&r, "billing.invoices", "billing").await;
    push(&r, json!([item("billing.invoices", 3, "i3")])).await;
    let got = pop(&*groups[1], "billing.invoices").await;
    assert_eq!(got["messages"][0]["data"]["n"], 3, "{got}");
    let refused = groups[0]
        .pop_wildcard(ctx(), pop_req("billing.invoices"))
        .await
        .expect_err("the default group does not make a configured queue");
    assert_eq!(wrong_group(&refused).group, 1);

    drop(r);
    close(groups).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A deleted queue's catalog row goes with it, so its name is free again in
/// any namespace; a row left behind (its removal failed) is taken away by the
/// next configure of the name (2026-12-17: rows were never deleted, and a
/// name once configured into a namespace could never move).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_deleted_queue_frees_its_name_for_another_namespace() {
    let dir = scratch("unassign");
    let groups = open_groups(&dir).await;
    let r = router(&groups);
    assert_eq!(place(&r, "billing", 1).await.0, 200);
    assert_eq!(place(&r, "shop", 2).await.0, 200);

    configure(&r, "jobs.a", "billing").await;
    let (status, body) = api(&r, "DELETE", "/api/v1/resources/queues/jobs.a", Value::Null).await;
    assert!(status < 300, "delete: {status} {body}");
    let (_, list) = api(&r, "GET", "/api/v1/namespaces", Value::Null).await;
    assert_eq!(
        list["queues"],
        json!([]),
        "the row went with the queue: {list}"
    );
    configure(&r, "jobs.a", "shop").await;
    push(&r, json!([item("jobs.a", 1, "a1")])).await;
    let got = pop(&*groups[2], "jobs.a").await;
    assert_eq!(got["messages"][0]["data"]["n"], 1, "{got}");

    // A row left behind: the queue deleted in its group, not through a
    // router, so its row stays.
    configure(&r, "jobs.b", "billing").await;
    let gone = groups[1]
        .api(
            ctx(),
            ApiReq {
                method: "DELETE".into(),
                path: "/api/v1/resources/queues/jobs.b".into(),
                query: None,
                body: Vec::new(),
            },
        )
        .await
        .expect("delete in group 1");
    assert!(gone.status < 300, "{}", gone.body);
    let (_, list) = api(&r, "GET", "/api/v1/namespaces", Value::Null).await;
    assert!(
        list["queues"]
            .as_array()
            .is_some_and(|q| q.contains(&json!({"queue": "jobs.b", "namespace": "billing"}))),
        "the row stays: {list}"
    );
    configure(&r, "jobs.b", "shop").await;
    push(&r, json!([item("jobs.b", 2, "b2")])).await;
    let got = pop(&*groups[2], "jobs.b").await;
    assert_eq!(got["messages"][0]["data"]["n"], 2, "{got}");

    drop(r);
    close(groups).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A step's rows do not outlive it: its decision goes once every group
/// finished, and its finished marks live for the request-id window, not 7
/// days (2026-12-17: both stayed a week, in RAM on every member). A prepare
/// that comes after its deadline votes no.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_steps_rows_go_once_it_finished_everywhere() {
    let dir = scratch("cross-rows");
    let groups = open_groups(&dir).await;
    let r = router(&groups);
    assert_eq!(place(&r, "billing", 1).await.0, 200);
    assert_eq!(place(&r, "shop", 2).await.0, 200);
    let out = txn(
        &r,
        json!({"kv": [
            {"op":"put","ns":"billing","key":"a","value":1,"ttlSeconds":600},
            {"op":"put","ns":"shop","key":"b","value":2,"ttlSeconds":600}
        ]}),
    )
    .await;
    assert!(out.committed, "{}", out.body);
    let step = parse(&out.body)["transactionId"]
        .as_str()
        .expect("the step's id")
        .to_string();
    // Decided in group 1 or 2 (`step_decider`), and forgotten after the
    // answer (`forget_step_later`): soon, in both.
    let end = Instant::now() + Duration::from_secs(10);
    for g in [1, 2] {
        while !step_row(&*groups[g], &namespaces::cross_decision_key(&step)).await["value"]
            .is_null()
        {
            assert!(
                Instant::now() < end,
                "a decision left in group {g}: {}",
                out.body
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
    for g in [1, 2] {
        let done = step_row(&*groups[g], &namespaces::cross_done_key(&step)).await;
        assert_eq!(done["value"]["commit"], true, "group {g}: {done}");
        let at = |k: &str| {
            utc_seconds(done[k].as_str().unwrap_or(""))
                .unwrap_or_else(|| panic!("group {g}: {k}: {done}"))
        };
        let kept = at("expiresAt") - at("updatedAt");
        assert!(
            (1..=60).contains(&kept),
            "group {g}: kept for the request-id window, not a week ({kept} s): {done}"
        );
    }

    // A late copy of a prepare: its deadline passed, it votes no.
    let late = groups[1]
        .transaction(
            ReqCtx {
                cross: Some(crate::rsm::facade::CrossRole::Prepare {
                    step: "0193b1c2-0000-7000-8000-0000000000ff".into(),
                    deadline_us: 1,
                    groups: vec![1, 2],
                    decider: None,
                }),
                ..ctx()
            },
            TxnReq {
                raw: json!({"kv": [{"op":"put","ns":"billing","key":"late","value":1,"ttlSeconds":600}]})
                    .to_string()
                    .into_bytes(),
            },
        )
        .await
        .expect("prepare answer");
    assert_eq!(parse(&late.body)["vote"], "no", "{}", late.body);

    drop(r);
    close(groups).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A step reads (2026-12-17: refused before): a part's read is answered at
/// its finish, and the keys it reads are held from its prepare, so no other
/// write reaches them meanwhile. A read by prefix, and a read of a key the
/// part also writes, are refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_step_reads_keys_held_since_its_prepare() {
    let dir = scratch("cross-reads");
    let groups = open_groups(&dir).await;
    let r = router(&groups);
    assert_eq!(place(&r, "billing", 1).await.0, 200);
    assert_eq!(place(&r, "shop", 2).await.0, 200);
    kv(
        &r,
        json!([{"op":"put","ns":"billing","key":"rate","value":7,"ttlSeconds":600}]),
    )
    .await
    .expect("seed");

    // Read in billing, write in shop: one step, the read in its answer.
    let out = txn(
        &r,
        json!({"kv": [
            {"op":"get","ns":"billing","key":"rate"},
            {"op":"put","ns":"shop","key":"price","value":70,"ttlSeconds":600}
        ]}),
    )
    .await;
    assert!(out.committed, "{}", out.body);
    let results = parse(&out.body)["results"].clone();
    assert_eq!(results[0]["value"], 7, "the read, in its place: {results}");
    assert_eq!(get(&r, "shop", "price").await["value"], 70);

    // A part prepared, its read key held: a write of it waits.
    let step = "0193b1c2-0000-7000-8000-0000000000aa".to_string();
    let prepared = groups[1]
        .transaction(
            ReqCtx {
                cross: Some(crate::rsm::facade::CrossRole::Prepare {
                    step: step.clone(),
                    deadline_us: wall_us_plus(300),
                    groups: vec![1, 2],
                    decider: None,
                }),
                ..ctx()
            },
            TxnReq {
                raw: json!({"kv": [{"op":"get","ns":"billing","key":"rate"}]})
                    .to_string()
                    .into_bytes(),
            },
        )
        .await
        .expect("prepare");
    assert_eq!(parse(&prepared.body)["vote"], "yes", "{}", prepared.body);
    let short = ReqCtx::new(TENANT, Deadline::after(Duration::from_millis(600)));
    let blocked = r
        .kv(
            short,
            KvReq {
                ops: vec![
                    json!({"op":"put","ns":"billing","key":"rate","value":8,"ttlSeconds":600}),
                ],
            },
        )
        .await;
    assert!(blocked.is_err(), "a key a step read is held: {blocked:?}");
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(r.resolve_cross_steps().await, 1);

    // Refused: a read of a key the part also writes (a read by prefix no
    // transaction takes at all).
    for kvs in [json!([{"op":"get","ns":"billing","key":"rate"},
               {"op":"put","ns":"billing","key":"rate","value":9,"ttlSeconds":600},
               {"op":"put","ns":"shop","key":"x","value":1,"ttlSeconds":600}])]
    {
        let refused = r
            .transaction(
                ctx(),
                TxnReq {
                    raw: json!({ "kv": kvs }).to_string().into_bytes(),
                },
            )
            .await;
        let body = match &refused {
            Ok(o) => o.body.clone(),
            Err(e) => e.to_string(),
        };
        assert!(body.contains("a KV read of a key it also writes"), "{body}");
        assert!(!refused.as_ref().is_ok_and(|o| o.committed), "{body}");
    }

    drop(r);
    close(groups).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A step's part carries at most `QUEEN_CROSS_STEP_PART_MAX_BYTES` (1 MiB by
/// default): a prepared part is kept whole, payloads included, in RAM on every
/// member until its finish. A bigger one votes no, and the step is aborted.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_steps_part_above_the_size_cap_is_refused() {
    let dir = scratch("cross-cap");
    let groups = open_groups(&dir).await;
    let r = router(&groups);
    assert_eq!(place(&r, "billing", 1).await.0, 200);
    configure(&r, "billing.big", "billing").await;
    let blob = "x".repeat(200 * 1024);
    let items: Vec<Value> = (0..6)
        .map(|i| json!({"queue": "billing.big", "partition": "p0", "payload": {"b": blob, "i": i}}))
        .collect();
    let out = txn(
        &r,
        json!({
            "operations": [{"type": "push", "items": items}],
            "kv": [{"op":"put","ns":"shop","key":"k","value":1,"ttlSeconds":600}]
        }),
    )
    .await;
    assert!(!out.committed, "{}", out.body);
    assert_eq!(
        parse(&out.body)["reason"],
        "cross_step_too_large",
        "{}",
        out.body
    );
    assert!(out.body.contains("cross_step_too_large"), "{}", out.body);
    let left = pop(&*groups[1], "billing.big").await;
    assert!(left.is_null(), "nothing of it was pushed: {left}");

    drop(r);
    close(groups).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// The step metrics: steps by the pair of namespaces they joined, and the
/// prepared steps waiting (a step prepared and left: the resolver's pass sees
/// it waiting, with its age).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_step_metrics_name_pairs_and_waiting_steps() {
    let dir = scratch("cross-metrics");
    let groups = open_groups(&dir).await;
    let r = router(&groups);
    assert_eq!(place(&r, "billing", 1).await.0, 200);
    assert_eq!(place(&r, "shop", 2).await.0, 200);
    let out = txn(
        &r,
        json!({"kv": [
            {"op":"put","ns":"billing","key":"a","value":1,"ttlSeconds":600},
            {"op":"put","ns":"shop","key":"b","value":2,"ttlSeconds":600}
        ]}),
    )
    .await;
    assert!(out.committed, "{}", out.body);
    let text = r.prometheus();
    assert!(
        text.contains("queen_cross_step_pairs_total{namespaces=\"billing,shop\"} 1"),
        "{text}"
    );

    // A prepared part left 6 s (QUEEN_CROSS_STEP_WAIT_S is 5): waiting.
    let prepared = groups[1]
        .transaction(
            ReqCtx {
                cross: Some(crate::rsm::facade::CrossRole::Prepare {
                    step: "0193b1c2-0000-7000-8000-0000000000bb".into(),
                    deadline_us: wall_us_plus(60_000),
                    groups: vec![1, 2],
                    decider: None,
                }),
                ..ctx()
            },
            TxnReq {
                raw: json!({"kv": [{"op":"put","ns":"billing","key":"w","value":1,"ttlSeconds":600}]})
                    .to_string()
                    .into_bytes(),
            },
        )
        .await
        .expect("prepare");
    assert_eq!(parse(&prepared.body)["vote"], "yes", "{}", prepared.body);
    r.resolve_cross_steps().await;
    assert!(
        r.prometheus().contains("queen_cross_steps_waiting 0\n"),
        "not yet"
    );
    tokio::time::sleep(Duration::from_millis(5_600)).await;
    assert_eq!(r.resolve_cross_steps().await, 0, "its deadline is ahead");
    let text = r.prometheus();
    assert!(text.contains("queen_cross_steps_waiting 1\n"), "{text}");
    assert!(
        text.lines()
            .find_map(|l| l.strip_prefix("queen_cross_step_oldest_seconds "))
            .and_then(|v| v.trim().parse::<u64>().ok())
            .is_some_and(|s| (5..60).contains(&s)),
        "{text}"
    );

    drop(r);
    close(groups).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// Configure `queue` into namespace `ns` with leases of `lease_s` seconds.
async fn configure_leased(r: &dyn Rsm, queue: &str, ns: &str, lease_s: u64) {
    let (status, body) = api(
        r,
        "POST",
        "/api/v1/configure",
        json!({"queue": queue, "namespace": ns, "options": {"leaseTime": lease_s}}),
    )
    .await;
    assert!(status < 300, "configure {queue} into {ns}: {status} {body}");
}

/// The ack of `txn`, leased by `pop`, as a transaction's operation.
fn ack_op(txn: &str, pop: &Value) -> Value {
    json!({
        "type": "ack",
        "transactionId": txn,
        "partitionId": pop["partitionId"],
        "leaseId": pop["leaseId"],
        "status": "completed",
    })
}

/// The transaction ids of a pop's messages.
fn txns_of(pop: &Value) -> Vec<String> {
    pop["messages"]
        .as_array()
        .map(|m| {
            m.iter()
                .filter_map(|x| x["transactionId"].as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default()
}

/// A step acks a message in one namespace and pushes its result in another
/// (2026-12-17: acks were refused in a step): committed, the message is gone
/// for good; aborted, nothing of it applied and the partition is free again;
/// an ack whose lease ran out votes no.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_step_acks_in_one_namespace_and_pushes_in_another() {
    let dir = scratch("cross-acks");
    let groups = open_groups(&dir).await;
    let r = router(&groups);
    assert_eq!(place(&r, "billing", 1).await.0, 200);
    assert_eq!(place(&r, "shop", 2).await.0, 200);
    configure_leased(&r, "billing.in", "billing", 1).await;
    configure(&r, "shop.out", "shop").await;

    // Committed: the ack and the push.
    push(&r, json!([item("billing.in", 1, "in-1")])).await;
    let p1 = pop(&r, "billing.in").await;
    assert_eq!(txns_of(&p1), ["in-1"], "{p1}");
    let out = txn(
        &r,
        json!({"operations": [
            ack_op("in-1", &p1),
            {"type": "push", "items": [item("shop.out", 1, "out-1")]},
        ]}),
    )
    .await;
    assert!(out.committed, "{}", out.body);
    let body = parse(&out.body);
    assert_eq!(body["groups"], 2, "{body}");
    let results = body["results"].as_array().expect("results");
    assert_eq!(results.len(), 2, "{body}");
    assert_eq!(results[0]["type"], "ack", "{body}");
    assert_eq!(results[0]["success"], true, "{body}");
    assert_eq!(results[1]["type"], "push", "{body}");
    assert_eq!(results[1]["success"], true, "{body}");
    // In the store too, not only in its leader's memory: the finish wrote the
    // cursor its prepare computed.
    let depth = r
        .depth(
            ctx(),
            crate::rsm::facade::DepthReq {
                queue: "billing.in".into(),
                group: Some("__QUEUE_MODE__".into()),
            },
        )
        .await
        .expect("depth");
    assert_eq!(depth.pending, 0, "the stored cursor is past in-1");

    // Aborted (a precondition of the shop part fails): nothing of it.
    push(&r, json!([item("billing.in", 2, "in-2")])).await;
    let p2 = pop(&r, "billing.in").await;
    assert_eq!(txns_of(&p2), ["in-2"], "in-1 was acked: {p2}");
    let out = txn(
        &r,
        json!({
            "operations": [
                ack_op("in-2", &p2),
                {"type": "push", "items": [item("shop.out", 2, "out-2")]},
            ],
            "kv": [{"op":"put","ns":"shop","key":"k","value":1,"ttlSeconds":600,
                    "expect": 12345, "required": true}],
        }),
    )
    .await;
    assert!(!out.committed, "{}", out.body);

    // Its lease runs out: in-2 comes again (its ack never applied, and the
    // step let the partition go); in-1 never does.
    tokio::time::sleep(Duration::from_millis(1600)).await;
    let p3 = pop(&r, "billing.in").await;
    assert_eq!(txns_of(&p3), ["in-2"], "{p3}");

    // An ack whose lease ran out votes no: the step rolls back.
    tokio::time::sleep(Duration::from_millis(1600)).await;
    let out = txn(
        &r,
        json!({"operations": [
            ack_op("in-2", &p3),
            {"type": "push", "items": [item("shop.out", 3, "out-3")]},
        ]}),
    )
    .await;
    assert!(!out.committed, "{}", out.body);
    assert_eq!(parse(&out.body)["reason"], "rejected_ack", "{}", out.body);

    // The shop got the committed step's push only.
    let shop = pop(&r, "shop.out").await;
    assert_eq!(txns_of(&shop), ["out-1"], "{shop}");

    drop(r);
    close(groups).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A prepared step's ack holds its partition until the step finishes: no
/// pop takes the message once its lease runs out, no ack outside the step
/// is taken; the resolver aborts the step past its deadline, and the
/// message comes again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_prepared_steps_ack_holds_its_partition_until_the_step_finishes() {
    let dir = scratch("cross-ack-hold");
    let groups = open_groups(&dir).await;
    let r = std::sync::Arc::new(router(&groups));
    assert_eq!(place(&*r, "billing", 1).await.0, 200);
    configure_leased(&*r, "billing.in", "billing", 1).await;
    push(&*r, json!([item("billing.in", 1, "in-1")])).await;
    let p1 = pop(&*r, "billing.in").await;
    assert_eq!(txns_of(&p1), ["in-1"], "{p1}");

    // A step prepared in group 1 whose router goes away.
    let step = "0193b1c2-0000-7000-8000-00000000ac01".to_string();
    let prepared = groups[1]
        .transaction(
            ReqCtx {
                cross: Some(crate::rsm::facade::CrossRole::Prepare {
                    step: step.clone(),
                    deadline_us: wall_us_plus(2500),
                    groups: vec![1],
                    decider: None,
                }),
                ..ctx()
            },
            TxnReq {
                raw: json!({"operations": [ack_op("in-1", &p1)]})
                    .to_string()
                    .into_bytes(),
            },
        )
        .await
        .expect("prepare");
    assert_eq!(parse(&prepared.body)["vote"], "yes", "{}", prepared.body);
    let pin = step_row_in(
        &*groups[1],
        &namespaces::cross_pin_key(pid_of(&p1), "__QUEUE_MODE__"),
    )
    .await;
    assert_eq!(
        pin["value"]["step"],
        step.as_str(),
        "its cursor is pinned: {pin}"
    );

    // An ack outside the step is not taken while the step holds the cursor.
    let short = ReqCtx::new(TENANT, Deadline::after(Duration::from_millis(600)));
    let outside = r
        .ack(
            short,
            AckReq {
                queue: None,
                group: String::new(),
                raw: json!({"consumerGroup": "__QUEUE_MODE__",
                            "acknowledgments": [ack_item("in-1", &p1)]})
                .to_string()
                .into_bytes(),
            },
        )
        .await;
    let taken = outside.as_ref().is_ok_and(|o| {
        parse(&o.body)
            .as_array()
            .is_some_and(|a| a.iter().all(|i| i["success"] == true))
    });
    assert!(!taken, "an ack outside the step: {outside:?}");
    // Its lease ran out, and still no pop takes it.
    tokio::time::sleep(Duration::from_millis(1600)).await;
    assert_eq!(
        pop(&*r, "billing.in").await,
        Value::Null,
        "the step holds it"
    );

    // Past its deadline the resolver aborts it: the message comes again.
    tokio::time::sleep(Duration::from_millis(1200)).await;
    assert_eq!(r.resolve_cross_steps().await, 1);
    assert!(
        step_row_in(
            &*groups[1],
            &namespaces::cross_pin_key(pid_of(&p1), "__QUEUE_MODE__")
        )
        .await["value"]
            .is_null(),
        "its pin goes"
    );
    let again = pop(&*r, "billing.in").await;
    assert_eq!(txns_of(&again), ["in-1"], "{again}");

    drop(r);
    close(groups).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A row of the steps' index tenant in group `g` (pins, index lines), or null.
async fn step_row_in(g: &dyn Rsm, key: &str) -> Value {
    let out = g
        .kv(
            ReqCtx::new(
                namespaces::CROSS_INDEX_TENANT,
                Deadline::after(Duration::from_secs(10)),
            ),
            KvReq {
                ops: vec![json!({"op": "get", "ns": namespaces::CROSS_KV_NS, "key": key})],
            },
        )
        .await
        .expect("read a step index row");
    out.results.first().cloned().unwrap_or(Value::Null)
}

/// A step sets a consumer group's position in one namespace and pushes in
/// another (2026-12-17: positions were refused in a step).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_step_sets_a_position_in_one_namespace_and_pushes_in_another() {
    let dir = scratch("cross-position");
    let groups = open_groups(&dir).await;
    let r = router(&groups);
    assert_eq!(place(&r, "billing", 1).await.0, 200);
    assert_eq!(place(&r, "shop", 2).await.0, 200);
    configure(&r, "billing.in", "billing").await;
    configure(&r, "shop.out", "shop").await;
    push(
        &r,
        json!([item("billing.in", 1, "in-a"), item("billing.in", 2, "in-b")]),
    )
    .await;

    let out = txn(
        &r,
        json!({
            "operations": [{"type": "push", "items": [item("shop.out", 1, "out-1")]}],
            "positions": [{"queue": "billing.in", "partition": "p0",
                           "consumerGroup": "g1", "offset": 1}],
        }),
    )
    .await;
    assert!(out.committed, "{}", out.body);
    let body = parse(&out.body);
    let results = body["results"].as_array().expect("results");
    assert_eq!(results.len(), 2, "{body}");
    assert_eq!(results[1]["type"], "position", "{body}");
    // In the store, not only in its leader's memory.
    let depth = r
        .depth(
            ctx(),
            crate::rsm::facade::DepthReq {
                queue: "billing.in".into(),
                group: Some("g1".into()),
            },
        )
        .await
        .expect("depth");
    assert_eq!(depth.pending, 1, "the stored cursor of g1 is past in-a");

    // Group g1 reads from offset 1: in-b only.
    let mut req = pop_req("billing.in");
    req.group = Some("g1".into());
    let got = r.pop_wildcard(ctx(), req).await.expect("pop");
    assert!(!got.empty, "g1 has in-b");
    assert_eq!(txns_of(&parse(&got.body)), ["in-b"], "{}", got.body);
    assert_eq!(txns_of(&pop(&r, "shop.out").await), ["out-1"]);

    drop(r);
    close(groups).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A part of step `step` prepared in group `g` (its router's call, sent
/// straight to the group): `groups` the step's groups, `body` its share.
async fn prepare_in(g: &dyn Rsm, step: &str, groups: Vec<u32>, deadline_ms: i64, body: Value) {
    let vote = vote_in(g, step, groups, deadline_ms, body).await;
    assert_eq!(vote["vote"], "yes", "{vote}");
}

/// What group `g` votes on its part of step `step`.
async fn vote_in(
    g: &dyn Rsm,
    step: &str,
    groups: Vec<u32>,
    deadline_ms: i64,
    body: Value,
) -> Value {
    let out = g
        .transaction(
            ReqCtx {
                cross: Some(crate::rsm::facade::CrossRole::Prepare {
                    step: step.to_string(),
                    deadline_us: wall_us_plus(deadline_ms),
                    groups,
                    decider: None,
                }),
                ..ctx()
            },
            TxnReq {
                raw: body.to_string().into_bytes(),
            },
        )
        .await
        .expect("prepare");
    parse(&out.body)
}

/// The finish of step `step` in group `g`, as decided.
async fn finish_in(g: &dyn Rsm, step: &str, commit: bool, body: Value) {
    g.transaction(
        ReqCtx {
            cross: Some(crate::rsm::facade::CrossRole::Finish {
                step: step.to_string(),
                commit,
            }),
            ..ctx()
        },
        TxnReq {
            raw: body.to_string().into_bytes(),
        },
    )
    .await
    .expect("finish");
}

fn short(ms: u64) -> ReqCtx {
    ReqCtx::new(TENANT, Deadline::after(Duration::from_millis(ms)))
}

fn put_kv(ns: &str, key: &str, v: u64) -> Value {
    json!({"op":"put","ns":ns,"key":key,"value":v,"ttlSeconds":600})
}

async fn list(r: &dyn Rsm, cx: ReqCtx, ns: &str, prefix: &str) -> Result<String, KvFailure> {
    r.kv_list(
        cx,
        crate::rsm::facade::KvListReq {
            namespace: ns.into(),
            prefix: prefix.into(),
            after: None,
            limit: None,
            keys_only: false,
            include_expired: false,
        },
    )
    .await
}

/// Not answered, to be sent again: a read-only call that waited out its
/// deadline (`Timeout`), or a call the planner kept refusing until then
/// (`Retry`, as a write of a held key ends).
fn timed_out<T: std::fmt::Debug>(r: &Result<T, KvFailure>) -> bool {
    matches!(
        r,
        Err(KvFailure::Rsm(RsmError::Timeout | RsmError::Retry { .. }))
    )
}

/// A read of a key a step holds waits until the step finished in the key's
/// group (2026-12-17: it was answered the value before the step). Between
/// the finishes of a step's groups, a reader that saw one group's new value
/// never reads another group's old one; keys nobody holds read at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_read_of_a_held_key_waits_until_its_step_finished_there() {
    let dir = scratch("cross-read");
    let groups = open_groups(&dir).await;
    let r = std::sync::Arc::new(router(&groups));
    assert_eq!(place(&*r, "billing", 1).await.0, 200);
    assert_eq!(place(&*r, "shop", 2).await.0, 200);
    kv(&*r, json!([put_kv("billing", "a", 1)]))
        .await
        .expect("put");
    kv(
        &*r,
        json!([
            put_kv("shop", "k-b", 1),
            put_kv("shop", "k-c", 1),
            put_kv("shop", "k-d", 1)
        ]),
    )
    .await
    .expect("put");

    // A step that writes billing/a and shop/k-b and shop/k-z, decided commit in
    // group 1 (its decision group); group 1 finished, group 2 not yet.
    let step = "0193b1c2-0000-7000-8000-0000000eead1";
    let a = json!({"kv": [put_kv("billing", "a", 2)]});
    let bz = json!({"kv": [put_kv("shop", "k-b", 2), put_kv("shop", "k-z", 2)]});
    prepare_in(&*groups[1], step, vec![1, 2], 20_000, a.clone()).await;
    prepare_in(&*groups[2], step, vec![1, 2], 20_000, bz.clone()).await;
    groups[1]
        .catalog_change(
            ctx(),
            crate::rsm::planner::catalog::CatalogOp::CrossDecide {
                step: step.into(),
                commit: true,
            },
        )
        .await
        .expect("decided");
    finish_in(&*groups[1], step, true, a).await;
    assert_eq!(
        get(&*r, "billing", "a").await["value"],
        2,
        "group 1 finished"
    );

    // shop/k-b is not read while group 2 holds it: its value now is the one
    // before the step, which a reader of billing/a already saw past.
    let get_b = r
        .kv(
            short(400),
            KvReq {
                ops: vec![json!({"op":"get","ns":"shop","key":"k-b"})],
            },
        )
        .await;
    assert!(timed_out(&get_b), "{get_b:?}");
    let many = r
        .kv(
            short(400),
            KvReq {
                ops: vec![json!({"op":"getMany","ns":"shop","keys":["k-c","k-b"]})],
            },
        )
        .await;
    assert!(timed_out(&many), "{many:?}");
    let by_prefix = r
        .kv(
            short(400),
            KvReq {
                ops: vec![json!({"op":"getPrefix","ns":"shop","prefix":"k-"})],
            },
        )
        .await;
    assert!(timed_out(&by_prefix), "{by_prefix:?}");
    let page = list(&*r, short(400), "shop", "").await;
    assert!(timed_out(&page), "{page:?}");
    // Nor by a call that also writes (answered at its place in the log).
    let with_write = r
        .kv(
            short(400),
            KvReq {
                ops: vec![
                    put_kv("shop", "k-w", 1),
                    json!({"op":"get","ns":"shop","key":"k-b"}),
                ],
            },
        )
        .await;
    assert!(timed_out(&with_write), "{with_write:?}");
    // Nor by a transaction of the group (its KV rider read at its place).
    let in_txn = r
        .transaction(
            short(400),
            TxnReq {
                raw: json!({"kv": [{"op":"get","ns":"shop","key":"k-b"}]})
                    .to_string()
                    .into_bytes(),
            },
        )
        .await;
    // (Refused to be sent again: a facade that does not forward sends it
    // back at once, `unavailable`, as it does a write of a held key; a
    // cluster's facade sends it again until its deadline.)
    let refused = match &in_txn {
        Ok(out) => !out.committed && parse(&out.body)["reason"] == "unavailable",
        Err(e) => matches!(e, RsmError::Timeout | RsmError::Retry { .. }),
    };
    assert!(refused, "{in_txn:?}");

    // What nobody holds reads at once: another key, a prefix that does not
    // reach a held key, a page that ends before one.
    let started = Instant::now();
    let c = r
        .kv(
            short(300),
            KvReq {
                ops: vec![json!({"op":"get","ns":"shop","key":"k-c"})],
            },
        )
        .await
        .expect("an unheld key");
    assert_eq!(c.results[0]["value"], 1);
    r.kv(
        short(300),
        KvReq {
            ops: vec![json!({"op":"getPrefix","ns":"shop","prefix":"k-c"})],
        },
    )
    .await
    .expect("a prefix with no held key");
    r.kv(
        short(300),
        KvReq {
            ops: vec![json!({"op":"getPrefix","ns":"shop","prefix":"k-","after":"k-b","limit":1})],
        },
    )
    .await
    .expect("a page that ends before the held k-z");
    list(&*r, short(300), "shop", "k-c")
        .await
        .expect("a list with no held key");
    assert!(
        started.elapsed() < Duration::from_millis(900),
        "{:?}",
        started.elapsed()
    );

    // A read that waits reads the step's value once group 2 finishes.
    let r2 = r.clone();
    let waiting = tokio::spawn(async move {
        r2.kv(
            ReqCtx::new(TENANT, Deadline::after(Duration::from_secs(5))),
            KvReq {
                ops: vec![json!({"op":"get","ns":"shop","key":"k-b"})],
            },
        )
        .await
    });
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!waiting.is_finished(), "it waits for the step");
    finish_in(&*groups[2], step, true, bz).await;
    let got = waiting.await.expect("join").expect("read once finished");
    assert_eq!(got.results[0]["value"], 2, "{:?}", got.results);

    drop(r);
    close(groups).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A step let go without committing frees the keys it held: a read that
/// waited on one reads the value before the step.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_read_waiting_on_an_aborted_steps_key_reads_the_old_value() {
    let dir = scratch("cross-read-abort");
    let groups = open_groups(&dir).await;
    let r = std::sync::Arc::new(router(&groups));
    assert_eq!(place(&*r, "shop", 2).await.0, 200);
    kv(&*r, json!([put_kv("shop", "b", 1)])).await.expect("put");
    // Prepared in group 2, its router gone; its deadline near.
    let step = "0193b1c2-0000-7000-8000-0000000eead2";
    prepare_in(
        &*groups[2],
        step,
        vec![2],
        600,
        json!({"kv": [put_kv("shop", "b", 9)]}),
    )
    .await;
    let r2 = r.clone();
    let waiting = tokio::spawn(async move {
        r2.kv(
            ReqCtx::new(TENANT, Deadline::after(Duration::from_secs(5))),
            KvReq {
                ops: vec![json!({"op":"get","ns":"shop","key":"b"})],
            },
        )
        .await
    });
    tokio::time::sleep(Duration::from_millis(800)).await;
    assert!(!waiting.is_finished(), "it waits for the step");
    // Past its deadline the resolver aborts it: the key is free, unchanged.
    assert_eq!(r.resolve_cross_steps().await, 1);
    let got = waiting.await.expect("join").expect("read once let go");
    assert_eq!(got.results[0]["value"], 1, "{:?}", got.results);

    drop(r);
    close(groups).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A read by prefix waits for a key a step INSERTS (2026-12-17 review): the
/// key is in no row yet, only in the step's hold, and a page read without it
/// after another group of the step finished would miss half the step.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_prefix_read_waits_for_a_key_a_step_inserts() {
    let dir = scratch("cross-read-insert");
    let groups = open_groups(&dir).await;
    let r = std::sync::Arc::new(router(&groups));
    assert_eq!(place(&*r, "shop", 2).await.0, 200);
    kv(
        &*r,
        json!([put_kv("shop", "n-1", 1), put_kv("shop", "n-3", 3)]),
    )
    .await
    .expect("put");
    // A step inserts shop/n-2, which no row holds yet.
    let step = "0193b1c2-0000-7000-8000-0000000eead3";
    let body = json!({"kv": [put_kv("shop", "n-2", 2)]});
    prepare_in(&*groups[2], step, vec![2], 20_000, body.clone()).await;
    let prefix = |after: Option<&str>, limit: Option<u64>| {
        let mut op = json!({"op":"getPrefix","ns":"shop","prefix":"n-"});
        if let Some(a) = after {
            op["after"] = json!(a);
        }
        if let Some(l) = limit {
            op["limit"] = json!(l);
        }
        KvReq { ops: vec![op] }
    };
    // The whole prefix reaches it: it waits.
    let whole = r.kv(short(400), prefix(None, None)).await;
    assert!(timed_out(&whole), "{whole:?}");
    let page = list(&*r, short(400), "shop", "n-").await;
    assert!(timed_out(&page), "{page:?}");
    // A page that ends before it reads at once; the page after it waits.
    let first = r
        .kv(short(300), prefix(None, Some(1)))
        .await
        .expect("the page [n-1] ends before n-2");
    assert_eq!(first.results[0]["truncated"], true, "{:?}", first.results);
    let next = r.kv(short(400), prefix(Some("n-1"), Some(1))).await;
    assert!(timed_out(&next), "the page after n-1 reaches n-2: {next:?}");
    // Once the step finished, the page holds the key it inserted.
    groups[2]
        .catalog_change(
            ctx(),
            crate::rsm::planner::catalog::CatalogOp::CrossDecide {
                step: step.into(),
                commit: true,
            },
        )
        .await
        .expect("decided");
    finish_in(&*groups[2], step, true, body).await;
    let all = r.kv(short(2000), prefix(None, None)).await.expect("read");
    let keys: Vec<&str> = all.results[0]["rows"]
        .as_array()
        .or_else(|| all.results[0]["items"].as_array())
        .map(|a| a.iter().filter_map(|x| x["key"].as_str()).collect())
        .unwrap_or_default();
    assert_eq!(keys, ["n-1", "n-2", "n-3"], "{:?}", all.results);

    drop(r);
    close(groups).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A decided commit is not forgotten while a group of the step has not
/// finished (2026-12-17 review): the resolver forgets a decision only once no
/// group holds a part. Forgotten early, a lagging group's resolver would find
/// no decision and abort its part of a committed step.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_decided_commit_stays_until_every_group_finished() {
    let dir = scratch("cross-forget");
    let groups = open_groups(&dir).await;
    let r = std::sync::Arc::new(router(&groups));
    assert_eq!(place(&*r, "billing", 1).await.0, 200);
    assert_eq!(place(&*r, "shop", 2).await.0, 200);
    kv(&*r, json!([put_kv("billing", "a", 1)]))
        .await
        .expect("put");
    kv(&*r, json!([put_kv("shop", "b", 1)])).await.expect("put");
    // Its part in group 1 is past its deadline soon, its part in group 2
    // later: the resolver finishes group 1 first, group 2 lags.
    let step = "0193b1c2-0000-7000-8000-0000000eead4";
    prepare_in(
        &*groups[1],
        step,
        vec![1, 2],
        400,
        json!({"kv": [put_kv("billing", "a", 2)]}),
    )
    .await;
    prepare_in(
        &*groups[2],
        step,
        vec![1, 2],
        2_000,
        json!({"kv": [put_kv("shop", "b", 2)]}),
    )
    .await;
    groups[1]
        .catalog_change(
            ctx(),
            crate::rsm::planner::catalog::CatalogOp::CrossDecide {
                step: step.into(),
                commit: true,
            },
        )
        .await
        .expect("decided");
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert_eq!(r.resolve_cross_steps().await, 1, "group 1's part only");
    assert_eq!(get(&*r, "billing", "a").await["value"], 2);
    let decision = step_row(&*groups[1], &namespaces::cross_decision_key(step)).await;
    assert_eq!(
        decision["value"]["commit"], true,
        "kept while group 2 holds its part: {decision}"
    );
    // Group 2 finishes as decided, and only then the decision goes.
    tokio::time::sleep(Duration::from_millis(1600)).await;
    assert_eq!(r.resolve_cross_steps().await, 1, "group 2's part");
    assert_eq!(
        get(&*r, "shop", "b").await["value"],
        2,
        "committed, not aborted"
    );
    assert!(
        step_row(&*groups[1], &namespaces::cross_decision_key(step)).await["value"].is_null(),
        "forgotten once no group holds a part"
    );

    drop(r);
    close(groups).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// The routing call (`GET /api/v1/namespaces`, PLAN_NAMESPACES.md "Clients
/// that route by namespace"): every placed namespace and its group, every
/// queue configured into a namespace of another group (and only those: a
/// queue's name says nothing), the tenant's default group, every group's
/// route, and a version that is the same for the same map, from any router,
/// and another as soon as a placement or a queue row changes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_routing_call_maps_namespaces_queues_and_groups_under_one_version() {
    let dir = scratch("routes");
    let groups = open_groups(&dir).await;
    let r = router(&groups);
    let routing = |r: GroupRouter| async move {
        let (status, map) = api(&r, "GET", "/api/v1/namespaces", Value::Null).await;
        assert_eq!(status, 200, "{map}");
        map
    };
    let version = |m: &Value| -> String {
        let v = m["version"]
            .as_str()
            .unwrap_or_else(|| panic!("a version: {m}"));
        assert_eq!(v.len(), 16, "{m}");
        v.to_string()
    };

    // Nothing placed: the default group, a route for every group.
    let empty = routing(router(&groups)).await;
    assert_eq!(empty["groups"]["default"], 0, "{empty}");
    assert_eq!(empty["namespaces"], json!([]), "{empty}");
    let routes = empty["routes"].as_array().expect("routes").clone();
    assert_eq!(routes.len(), TENANT_GROUPS + NS_GROUPS, "{empty}");
    for (g, route) in routes.iter().enumerate() {
        assert_eq!(route["group"], g, "{route}");
        assert!(route["nodes"].is_array(), "{route}");
    }
    let v0 = version(&empty);

    assert_eq!(place(&r, "billing", 1).await.0, 200);
    assert_eq!(place(&r, "shop", 2).await.0, 200);
    let placed = routing(router(&groups)).await;
    assert_eq!(
        placed["namespaces"],
        json!([{"namespace": "billing", "group": 1}, {"namespace": "shop", "group": 2}]),
        "{placed}"
    );
    let v1 = version(&placed);
    assert_ne!(v1, v0, "a placement is a new map");

    // Queues: one configured into billing has its row; one configured into
    // no namespace, and one a push made, have none, whatever their names.
    configure(&r, "invoices", "billing").await;
    let (status, body) = api(
        &r,
        "POST",
        "/api/v1/configure",
        json!({"queue": "shop.carts", "options": {"leaseTime": 30}}),
    )
    .await;
    assert!(status < 300, "{status} {body}");
    push(&r, json!([item("billing.x", 1, "x1")])).await;
    let rows = routing(router(&groups)).await;
    assert_eq!(
        rows["queues"],
        json!([{"queue": "invoices", "namespace": "billing"}]),
        "{rows}"
    );
    let v2 = version(&rows);
    assert_ne!(v2, v1, "a queue's row is a new map");

    // The same map from another node's router (a cache of its own): the
    // same version, asked twice.
    assert_eq!(version(&routing(router(&groups)).await), v2);
    assert_eq!(version(&routing(r).await), v2);

    // The queue deleted, its row goes: the map of before, its version again.
    let r = router(&groups);
    let (status, body) = api(
        &r,
        "DELETE",
        "/api/v1/resources/queues/invoices",
        Value::Null,
    )
    .await;
    assert!(status < 300, "delete: {status} {body}");
    let back = routing(router(&groups)).await;
    assert_eq!(back["queues"], json!([]), "{back}");
    assert_eq!(version(&back), v1, "{back}");

    drop(r);
    close(groups).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A router of tenant groups only (`QUEEN_RAFT_GROUPS=2`, no namespace
/// groups) answers the routing call too — every queue of a tenant is in its
/// group — and names the group that served each of its answers
/// (`groups::served`), so a routing client sends a tenant's calls to its
/// group's leader.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_router_of_tenant_groups_answers_the_routing_call_and_names_its_group() {
    use crate::rsm::facade::groups::{group_of, served};

    let dir = scratch("tenant-routes");
    let pins = Arc::new(HashMap::new());
    let mut groups = Vec::new();
    for g in 0..2 {
        let f = RaftFacade::open_group_for_test(
            &build_ctx(&dir),
            BatcherConfig {
                maintenance_every_ms: 0,
                ..BatcherConfig::from_env()
            },
            placement_with(g, 2, 0, &pins),
            group_place(g, 2, &pins),
        )
        .unwrap_or_else(|e| panic!("open group {g}: {e}"));
        groups.push(Arc::new(f));
    }
    let r = GroupRouter::new(
        groups.iter().map(|f| f.clone() as Arc<dyn Rsm>).collect(),
        HashMap::new(),
    );
    let home = group_of(TENANT, 2, &HashMap::new());

    let (status, map) = api(&r, "GET", "/api/v1/namespaces", Value::Null).await;
    assert_eq!(status, 200, "{map}");
    assert_eq!(map["groups"]["default"], home, "{map}");
    assert_eq!(map["groups"]["namespaceGroups"], json!([]), "{map}");
    assert_eq!(map["routes"].as_array().map(Vec::len), Some(2), "{map}");
    assert!(map["version"].is_string(), "{map}");

    // The tenant's calls: its group, led by this node (node 1).
    let (answers, by) = served::scope(push(&r, json!([item("orders", 1, "o1")]))).await;
    assert_eq!(answers[0]["status"], "queued", "{answers:?}");
    assert_eq!(by, Some((home, Some(1))));
    let (got, by) = served::scope(pop(&r, "orders")).await;
    assert_eq!(got["messages"][0]["data"]["n"], 1, "{got}");
    assert_eq!(by, Some((home, Some(1))));

    drop(r);
    close(groups).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A push a router first sends to the wrong group (its cached catalog lacks
/// the queue's row, written by another node's router) is refused there and
/// sent on: its answer names the group that took it, not both
/// A push sent whole to one group (the router's catalog put all its queues
/// there) that took some items and refused the others as living elsewhere:
/// the router sends the body on by group, and the group that took items
/// answers them from its request-id record, so an item without a transaction
/// id is written once, not twice (the routing work of 12-17 suspected a double
/// write here; this did not reproduce it).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_push_refused_in_part_sends_on_only_the_refused_items() {
    let dir = scratch("astray-part");
    let groups = open_groups(&dir).await;
    let (a, b) = (router(&groups), router(&groups));
    assert_eq!(place(&a, "billing", 1).await.0, 200);
    // Router b reads its catalog before `invoices` moves into billing: to it,
    // both queues live in the default group.
    let (status, _) = api(&b, "GET", "/api/v1/namespaces", Value::Null).await;
    assert_eq!(status, 200);
    configure(&a, "invoices", "billing").await;
    // The body as a client writes it (its own key order and spacing), not as
    // the router would write it again.
    let raw = br#"{ "items": [
        { "payload": {"n": 1}, "queue": "plain", "partition": "p0" },
        { "payload": {"n": 2}, "queue": "invoices", "partition": "p0" } ] }"#;
    let out = b
        .push(ctx(), PushReq { raw: raw.to_vec() })
        .await
        .expect("push");
    let answers = parse(&out.body).as_array().expect("push answer").clone();
    assert_eq!(answers.len(), 2, "{answers:?}");
    for a in &answers {
        assert_eq!(a["status"], "queued", "{answers:?}");
    }
    let plain = pop(&*groups[0], "plain").await;
    assert_eq!(
        plain["messages"].as_array().map(Vec::len),
        Some(1),
        "the item the first group took, once: {plain}"
    );
    let invoices = pop(&*groups[1], "invoices").await;
    assert_eq!(
        invoices["messages"].as_array().map(Vec::len),
        Some(1),
        "{invoices}"
    );
    drop((a, b));
    close(groups).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// (`groups::served`: a group that refused every item of its part served
/// none of the answer).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_push_sent_on_after_a_refusal_names_the_group_that_took_it() {
    use crate::rsm::facade::groups::served;

    let dir = scratch("astray-headers");
    let groups = open_groups(&dir).await;
    let (a, b) = (router(&groups), router(&groups));
    assert_eq!(place(&a, "billing", 1).await.0, 200);
    // Router b reads its catalog now, before the queue's row exists.
    let (status, _) = api(&b, "GET", "/api/v1/namespaces", Value::Null).await;
    assert_eq!(status, 200);
    configure(&a, "invoices", "billing").await;

    // A JSON push: one object per message.
    let (answers, by) = served::scope(push(&b, json!([item("invoices", 1, "i1")]))).await;
    assert_eq!(answers[0]["status"], "queued", "{answers:?}");
    assert_eq!(by, Some((1, Some(1))), "the group that took it");
    let got = pop(&*groups[1], "invoices").await;
    assert_eq!(got["messages"][0]["data"]["n"], 1, "{got}");

    // A binary push answered with counts (`QPB1`, flags 4 | 2: transaction
    // ids, counts only), through a third router that missed the row too.
    let c = router(&groups);
    let (status, _) = api(&c, "GET", "/api/v1/namespaces", Value::Null).await;
    assert_eq!(status, 200);
    configure(&a, "receipts", "billing").await;
    let mut body = b"QPB1".to_vec();
    body.push(4 | 2);
    body.extend_from_slice(&1u32.to_le_bytes());
    body.extend_from_slice(&8u16.to_le_bytes());
    body.extend_from_slice(b"receipts");
    body.extend_from_slice(&2u16.to_le_bytes());
    body.extend_from_slice(b"p0");
    body.extend_from_slice(&1u32.to_le_bytes());
    body.extend_from_slice(&2u16.to_le_bytes());
    body.extend_from_slice(b"r1");
    body.extend_from_slice(&7u32.to_le_bytes());
    body.extend_from_slice(b"{\"n\":2}");
    let (out, by) = served::scope(c.push(ctx(), PushReq { raw: body })).await;
    let out = out.expect("binary push");
    assert_eq!(
        parse(&out.body),
        json!({"count": 1, "queued": 1, "duplicate": 0, "error": 0})
    );
    assert_eq!(by, Some((1, Some(1))), "the group that took it");

    drop((a, b, c));
    close(groups).await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn binary_transaction_qtb1_routes_single_and_cross_group() {
    fn qtb1_group(queue: &str, partition: &str, msgs: &[(&str, Value)]) -> Vec<u8> {
        let mut raw = Vec::new();
        for (txn, val) in msgs {
            let payload = val.to_string();
            let id = crate::util::uuidv7_bytes();
            raw.extend_from_slice(&crate::frames::pack_frames(&[crate::frames::FrameIn {
                message_id: id,
                txn,
                trace_id: None,
                producer_sub: None,
                payload: payload.as_bytes(),
                encrypted: false,
                headers: None,
                link: None,
            }]));
        }
        let z = zstd::bulk::compress(&raw, 1).expect("zstd");
        let mut g = Vec::new();
        g.extend_from_slice(&(queue.len() as u16).to_le_bytes());
        g.extend_from_slice(queue.as_bytes());
        g.extend_from_slice(&(partition.len() as u16).to_le_bytes());
        g.extend_from_slice(partition.as_bytes());
        g.extend_from_slice(&(msgs.len() as u32).to_le_bytes());
        g.extend_from_slice(&(z.len() as u32).to_le_bytes());
        g.extend_from_slice(&z);
        g
    }
    fn qtb1(flags: u8, head: &Value, groups: &[Vec<u8>]) -> Vec<u8> {
        let head = head.to_string();
        let mut b = b"QTB1".to_vec();
        b.push(flags);
        b.extend_from_slice(&(head.len() as u32).to_le_bytes());
        b.extend_from_slice(head.as_bytes());
        b.extend_from_slice(&(groups.len() as u32).to_le_bytes());
        for g in groups {
            b.extend_from_slice(g);
        }
        b
    }

    let dir = scratch("qtb1-cross");
    let groups = open_groups(&dir).await;
    let r = router(&groups);
    place(&r, "billing", 1).await;
    configure(&r, "bill-in", "billing").await;
    configure(&r, "bill-out", "billing").await;
    configure(&r, "core-out", "").await;

    // 1. Single-group QTB1 targeting Group 1 (billing) routes directly to Group 1.
    let single_raw = qtb1(
        0,
        &json!({}),
        &[
            qtb1_group("bill-in", "p0", &[("s1", json!({"n": 1}))]),
            qtb1_group("bill-in", "p1", &[("s2", json!({"n": 2}))]),
        ],
    );
    let out = r
        .transaction(ctx(), TxnReq { raw: single_raw })
        .await
        .expect("single-group qtb1");
    assert!(out.committed, "single-group qtb1: {}", out.body);
    let got = pop(&*groups[1], "bill-in").await;
    let m0 = &got["messages"][0];
    assert_eq!(m0["transactionId"], "s1", "{got}");

    // 2. Two-group QTB1 (flags = 0, full results): ack in Group 1 + binary push
    // to Group 0 and Group 1 + KV in both namespaces.
    let full_raw = qtb1(
        0,
        &json!({
            "operations": [{
                "type": "ack",
                "transactionId": "s1",
                "partitionId": got["partitionId"],
                "leaseId": got["leaseId"],
                "status": "completed",
            }],
            "kv": [
                {"op": "put", "ns": "core", "key": "k0", "value": 10, "ttlSeconds": 3600},
                {"op": "put", "ns": "billing", "key": "k1", "value": 20, "ttlSeconds": 3600},
            ],
        }),
        &[
            qtb1_group("core-out", "p0", &[("c1", json!({"n": 10}))]),
            qtb1_group("bill-out", "p0", &[("b1", json!({"n": 20}))]),
        ],
    );
    let out = r
        .transaction(ctx(), TxnReq { raw: full_raw })
        .await
        .expect("cross qtb1 full");
    assert!(out.committed, "cross qtb1 full: {}", out.body);
    let v = parse(&out.body);
    assert_eq!(v["groups"], 2, "{v}");
    let res = v["results"].as_array().expect("results array");
    // Flat order: [0]=ack(s1), [1]=push(core-out/c1), [2]=push(bill-out/b1), [3]=kv(core/k0), [4]=kv(billing/k1)
    assert_eq!(res.len(), 5, "{v}");
    assert_eq!(res[0]["type"], "ack");
    assert_eq!(res[0]["index"], 0);
    assert_eq!(res[1]["type"], "push");
    assert_eq!(res[1]["queueName"], "core-out");
    assert_eq!(res[1]["index"], 1);
    assert_eq!(res[2]["type"], "push");
    assert_eq!(res[2]["queueName"], "bill-out");
    assert_eq!(res[2]["index"], 2);
    assert_eq!(res[3]["type"], "kv");
    assert_eq!(res[3]["index"], 3);
    assert_eq!(res[3]["opIndex"], 0);
    assert_eq!(res[4]["type"], "kv");
    assert_eq!(res[4]["index"], 4);
    assert_eq!(res[4]["opIndex"], 1);
    assert_eq!(
        pop(&*groups[0], "core-out").await["messages"][0]["transactionId"],
        "c1"
    );
    assert_eq!(
        pop(&*groups[1], "bill-out").await["messages"][0]["transactionId"],
        "b1"
    );

    // 3. Two-group QTB1 answered with counts (flags = 2, counts only + riders).
    let got2 = pop(&*groups[1], "bill-in").await;
    assert_eq!(got2["messages"][0]["transactionId"], "s2", "{got2}");
    let short_raw = qtb1(
        2,
        &json!({
            "operations": [{
                "type": "ack",
                "transactionId": "s2",
                "partitionId": got2["partitionId"],
                "leaseId": got2["leaseId"],
                "status": "completed",
            }],
            "kv": [
                {"op": "put", "ns": "core", "key": "k2", "value": 30, "ttlSeconds": 3600},
                {"op": "put", "ns": "billing", "key": "k3", "value": 40, "ttlSeconds": 3600},
            ],
        }),
        &[
            qtb1_group(
                "core-out",
                "p1",
                &[("c2", json!({"n": 30})), ("c3", json!({"n": 31}))],
            ),
            qtb1_group("bill-out", "p1", &[("b2", json!({"n": 40}))]),
        ],
    );
    let out = r
        .transaction(ctx(), TxnReq { raw: short_raw })
        .await
        .expect("cross qtb1 short");
    assert!(out.committed, "cross qtb1 short: {}", out.body);
    let v = parse(&out.body);
    assert_eq!(v["pushed"], 3, "{v}");
    assert_eq!(v["duplicate"], 0, "{v}");
    assert_eq!(v["acked"], 1, "{v}");
    assert_eq!(v["groups"], 2, "{v}");
    let riders = v["results"].as_array().expect("riders");
    assert_eq!(riders.len(), 2, "{v}");
    assert_eq!(riders[0]["key"], "k2");
    assert_eq!(riders[0]["opIndex"], 0);
    assert_eq!(riders[1]["key"], "k3");
    assert_eq!(riders[1]["opIndex"], 1);

    // 4. Two-group QTB1 rollback: lost required KV precondition in Group 1
    // rolls back the binary push in Group 0.
    let abort_raw = qtb1(
        0,
        &json!({
            "kv": [{
                "op": "put", "ns": "billing", "key": "k1", "value": 999,
                "expect": 0, "required": true, "ttlSeconds": 3600,
            }],
        }),
        &[qtb1_group(
            "core-out",
            "p2",
            &[("aborted-c", json!({"n": 999}))],
        )],
    );
    let out = r
        .transaction(ctx(), TxnReq { raw: abort_raw })
        .await
        .expect("cross qtb1 abort");
    assert!(!out.committed, "expected rollback: {}", out.body);
    let empty = groups[0]
        .pop_wildcard(
            ctx(),
            PopReq {
                queue: "core-out".into(),
                group: None,
                batch: 10,
                auto_ack: true,
                wait: false,
                timeout_ms: 50,
                options: Default::default(),
            },
        )
        .await
        .expect("pop core-out");
    // Only p1's c2/c3 should remain (never `aborted-c`).
    assert!(
        !empty.body.contains("aborted-c"),
        "aborted binary push leaked: {}",
        empty.body
    );

    // 5. Resolver recovery of a binary QTB1 cross-step whose router died after
    //    `CrossDecide { commit: true }`: `CrossPrepare` must store the binary
    //    body losslessly (`"b64:..."`), not corrupted via `from_utf8_lossy`, so
    //    `resolve_cross_steps` finishes both groups intact and cleans up `p/`
    //    and `d/`.
    let step = "qtb1-resolve-1";
    let short_deadline_us = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_micros() as i64
        + 150_000;
    for (g, q, t, k, ns, v) in [
        (0usize, "core-out", "res-c", "res-k0", "core", 333),
        (1usize, "bill-out", "res-b", "res-k1", "billing", 444),
    ] {
        let raw = qtb1(
            0,
            &json!({"kv": [{"op": "put", "ns": ns, "key": k, "value": v, "ttlSeconds": 3600}]}),
            &[qtb1_group(q, "p-res", &[(t, json!({"n": v}))])],
        );
        // Confirm the zstd-compressed QTB1 payload actually contains non-UTF-8
        // bytes (what `String::from_utf8_lossy` used to corrupt with U+FFFD).
        assert!(
            std::str::from_utf8(&raw).is_err(),
            "QTB1 body for g{g} must contain non-UTF-8 bytes"
        );
        let prep_ctx = ReqCtx {
            cross: Some(crate::rsm::facade::CrossRole::Prepare {
                step: step.to_string(),
                deadline_us: short_deadline_us,
                groups: vec![0, 1],
                decider: None,
            }),
            ..ctx()
        };
        let voted = groups[g]
            .transaction(prep_ctx, TxnReq { raw })
            .await
            .expect("prepare binary part");
        assert_eq!(parse(&voted.body)["vote"], "yes", "g{g}: {}", voted.body);
    }
    let stored = kv(
        &*groups[0],
        json!([{"op": "get", "ns": crate::namespaces::CROSS_KV_NS, "key": format!("p/{step}")}]),
    )
    .await
    .expect("read p/step");
    let stored_body = stored[0]["value"]["body"].as_str().expect("body str");
    assert!(
        stored_body.starts_with("b64:"),
        "binary QTB1 body must be stored losslessly: {stored_body}"
    );
    groups[0]
        .catalog_change(
            ctx(),
            crate::rsm::planner::catalog::CatalogOp::CrossDecide {
                step: step.to_string(),
                commit: true,
            },
        )
        .await
        .expect("decide commit");
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert_eq!(
        r.resolve_cross_steps().await,
        2,
        "resolver must finish both binary QTB1 parts"
    );
    assert_eq!(
        r.resolve_cross_steps().await,
        0,
        "no expired binary parts left"
    );
    let k0 = kv(&r, json!([{"op": "get", "ns": "core", "key": "res-k0"}]))
        .await
        .expect("k0");
    let k1 = kv(&r, json!([{"op": "get", "ns": "billing", "key": "res-k1"}]))
        .await
        .expect("k1");
    assert_eq!(k0[0]["value"], 333, "{k0:?}");
    assert_eq!(k1[0]["value"], 444, "{k1:?}");
    let (_, fetched0) = api(
        &r,
        "POST",
        "/api/v1/fetch",
        json!({"entries": [{"queue": "core-out", "partition": "p-res", "offset": 0}]}),
    )
    .await;
    let (_, fetched1) = api(
        &r,
        "POST",
        "/api/v1/fetch",
        json!({"entries": [{"queue": "bill-out", "partition": "p-res", "offset": 0}]}),
    )
    .await;
    assert_eq!(
        fetched0["entries"][0]["records"][0]["transactionId"], "res-c",
        "{fetched0}"
    );
    assert_eq!(
        fetched1["entries"][0]["records"][0]["transactionId"], "res-b",
        "{fetched1}"
    );
    let dec = kv(
        &*groups[0],
        json!([{"op": "get", "ns": crate::namespaces::CROSS_KV_NS, "key": format!("d/{step}")}]),
    )
    .await
    .expect("d/step");
    assert_eq!(dec[0]["found"], false, "d/step cleaned up: {dec:?}");

    drop(r);
    close(groups).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A route spelled with an escaped letter is that route also for what decides
/// which sub-clusters a call is for: the delete of a group reaches its queues in
/// each of them. Until 2026-12-30 it answered 200, and the group stayed on every
/// queue outside the tenant's home.
#[cfg(feature = "server")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_route_with_an_escaped_letter_reaches_every_sub_cluster() {
    let dir = scratch("spelled");
    let groups = open_groups(&dir).await;
    let app = http_of(&groups, &dir);
    let call = |method, path: String, body| asked(&app, method, path, body);
    let ns = "/api/v1/namespaces/billing".to_string();
    assert_eq!(call("PUT", ns, json!({"group": 1})).await.0, 200);
    for (queue, ns) in [("orders", ""), ("invoices", "billing")] {
        let configure = json!({"queue": queue, "namespace": ns});
        let (status, said) = call("POST", "/api/v1/configure".into(), configure).await;
        assert!(status < 300, "{status} {said}");
        let items = json!({"items": [{"queue": queue, "partition": "p", "payload": 1}]});
        let (status, said) = call("POST", "/api/v1/push".into(), items).await;
        assert_eq!(status, 201, "{said}");
        let pop =
            format!("/api/v1/pop/queue/{queue}?consumerGroup=g1&subscriptionMode=all&autoAck=true");
        let (_, got) = call("GET", pop, Value::Null).await;
        assert_eq!(got["messages"].as_array().map(Vec::len), Some(1), "{got}");
    }
    let group = || call("GET", "/api/v1/consumer-groups/g1".into(), Value::Null);
    let (status, reads) = group().await;
    let of = |queue: &str| reads.get(queue).is_some();
    assert!(status == 200 && of("orders") && of("invoices"), "{reads}");

    let spelled = "/api/v1/consumer-group%73/g1".to_string();
    let (status, deleted) = call("DELETE", spelled, Value::Null).await;
    assert_eq!(status, 200, "{deleted}");
    let (status, left) = group().await;
    assert_eq!(status, 404, "{deleted}, and it still reads {left}");
    // The router holds the groups: they end with it, as a node's do.
    drop(app);
    drop(groups);
    let _ = std::fs::remove_dir_all(&dir);
}

/// The delete of an ephemeral queue is for the queue it names, also when the name
/// holds a slash or a percent sign. Until 2026-12-31 the delete of `trail/`
/// deleted `trail`, that of `rooms/7` deleted nothing, and both answered 200.
#[cfg(feature = "server")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_delete_of_an_ephemeral_queue_is_for_the_name_as_it_is() {
    let dir = scratch("eph-names");
    let groups = open_groups(&dir).await;
    let app = http_of(&groups, &dir);
    let call = |method, path: String, body| asked(&app, method, path, body);
    let ns = "/api/v1/namespaces/billing".to_string();
    assert_eq!(call("PUT", ns, json!({"group": 1})).await.0, 200);
    let mut names = Vec::new();
    for (ns, first) in [("", ""), ("billing", "b")] {
        for name in [
            "trail", "trail/", "/trail", "rooms/7", "a%2Fb", "a/b", "50%", "a b+c",
        ] {
            let name = format!("{first}{name}");
            let declare = json!({"queue": name, "namespace": ns, "options": {}});
            let (status, said) = call("POST", "/api/v1/ephemeral/configure".into(), declare).await;
            assert_eq!(status, 201, "{name}: {said}");
            names.push(name);
        }
    }
    let listed = || async {
        let (status, said) = call("GET", "/api/v1/ephemeral/queues".into(), Value::Null).await;
        assert_eq!(status, 200, "{said}");
        let queues = said["queues"].as_array().expect("queues").clone();
        let name = |q: &Value| q["queue"].as_str().or(q["name"].as_str()).map(String::from);
        let mut all: Vec<String> = queues.iter().filter_map(name).collect();
        all.sort();
        all
    };
    let mut left = names.clone();
    left.sort();
    assert_eq!(listed().await, left);
    for name in &names {
        let path = format!("/api/v1/ephemeral/queue/{}", percent_all(name));
        let (status, said) = call("DELETE", path, Value::Null).await;
        assert_eq!(
            (status, &said["declared"]),
            (200, &json!(true)),
            "{name}: {said}"
        );
        left.retain(|q| q != name);
        assert_eq!(listed().await, left, "after the delete of {name}");
    }
    drop(app);
    drop(groups);
    let _ = std::fs::remove_dir_all(&dir);
}

/// `name` for a path, every byte of it escaped.
#[cfg(feature = "server")]
fn percent_all(name: &str) -> String {
    name.bytes().map(|b| format!("%{b:02X}")).collect()
}

/// The routes a node of these groups serves.
#[cfg(feature = "server")]
fn http_of(groups: &[Arc<RaftFacade>], dir: &Path) -> axum::Router {
    std::env::set_var("QUEEN_RAFT_DIR", dir.join("cfg").display().to_string());
    let cfg = crate::config::load();
    let rsm: Arc<dyn Rsm> = Arc::new(router(groups));
    let state = crate::handlers::raft::build_raft_state_with(&cfg, Some(rsm)).expect("state");
    crate::handlers::raft::build_raft_router(state, super::scope::auth_off(), false)
}

/// One call to `app`: the status and the answer.
#[cfg(feature = "server")]
async fn asked(app: &axum::Router, method: &str, path: String, body: Value) -> (u16, Value) {
    use axum::body::Body;
    use tower::ServiceExt;
    let req = axum::http::Request::builder()
        .method(method)
        .uri(&path)
        .header("content-type", "application/json");
    let body = match body {
        Value::Null => Body::empty(),
        body => Body::from(body.to_string()),
    };
    let resp = app.clone().oneshot(req.body(body).expect("request")).await;
    let resp = resp.expect("answer");
    let status = resp.status().as_u16();
    let bytes = axum::body::to_bytes(resp.into_body(), 1 << 20).await;
    let body = serde_json::from_slice(&bytes.expect("body")).unwrap_or(Value::Null);
    (status, body)
}
