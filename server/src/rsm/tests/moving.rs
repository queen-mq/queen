//! Moves of a namespace between groups, end to end (PLAN_GROUPS_AND_MOVES.md,
//! parts 3 and 4): one node runs three groups (the tenant's default group 0
//! and two more), each a whole state machine; the driver moves a namespace
//! through their [`Rsm`] handles as it would across sub-clusters.
//!
//! What they prove:
//! - a namespace moves with its messages, partitions, consumer positions,
//!   dead letters, KV rows, timers and dedup window, and is served by its new
//!   group only: the old one refuses and names the new one;
//! - a key's next version after a move is above every version it had
//!   (the fencing contract);
//! - a frozen namespace takes no write, no pop, no timer fire, no expiry;
//! - a move called off before its give-away changes nothing;
//! - the old group's kept rows go with the cleanup, and the namespace can
//!   come back.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::{json, Value};

use crate::namespaces::{WrongGroup, WRONG_GROUP};
use crate::rsm::batcher::BatcherConfig;
use crate::rsm::facade::groups::mover::{self, MoveGroups, MoveOptions};
use crate::rsm::facade::groups::{group_place, placement_with};
use crate::rsm::facade::real::RaftFacade;
use crate::rsm::facade::{
    AckReq, ApiReq, Deadline, KvReq, PopReq, PushReq, ReqCtx, Rsm, RsmBuildCtx, RsmError,
};
use crate::rsm::moving::{MoveOp, MoveOut, MoveReq, MoveSpec};
use crate::rsm::owner::{for_each_row, NsKey};

const TENANT: &str = "acme";
const TENANT_GROUPS: usize = 1;
const NS_GROUPS: usize = 2;

static SEQ: AtomicU64 = AtomicU64::new(0);

fn scratch(tag: &str) -> PathBuf {
    std::env::set_var("QUEEN_RAFT_MAP_BYTES", (256usize << 20).to_string());
    let dir = std::env::temp_dir().join(format!(
        "queen-rsm-moving-{tag}-{}-{}",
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

async fn open_groups(dir: &Path, timer_tick_ms: u64) -> Vec<Arc<RaftFacade>> {
    open_groups_with(dir, timer_tick_ms, &|_| {}).await
}

/// [`open_groups`] with each group's batcher set by `set` first.
async fn open_groups_with(
    dir: &Path,
    timer_tick_ms: u64,
    set: &dyn Fn(&mut BatcherConfig),
) -> Vec<Arc<RaftFacade>> {
    let pins = Arc::new(HashMap::new());
    let mut groups = Vec::new();
    for g in 0..TENANT_GROUPS + NS_GROUPS {
        let mut batcher = BatcherConfig {
            maintenance_every_ms: 50,
            ..BatcherConfig::from_env()
        };
        batcher.timer_tick_ms = timer_tick_ms;
        batcher.kv_sweep_every_ms = 50;
        set(&mut batcher);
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
        while !f.cluster_allows(crate::rsm::effect::VERSION_10) {
            assert!(Instant::now() < end, "group {g} never reached version 10");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
    groups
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
    let (path, query) = match path.split_once('?') {
        Some((p, q)) => (p, Some(q.to_string())),
        None => (path, None),
    };
    let out = r
        .api(
            ctx(),
            ApiReq {
                method: method.into(),
                path: path.into(),
                query,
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

async fn push(r: &dyn Rsm, items: Value) -> Result<Vec<Value>, RsmError> {
    let out = r
        .push(
            ctx(),
            PushReq {
                raw: json!({ "items": items }).to_string().into_bytes(),
            },
        )
        .await?;
    Ok(parse(&out.body).as_array().expect("push answer").clone())
}

fn item(queue: &str, partition: &str, n: u64) -> Value {
    json!({"queue": queue, "partition": partition, "payload": {"n": n},
           "transactionId": format!("t-{queue}-{partition}-{n}")})
}

fn pop_req(queue: &str, group: Option<&str>, batch: u32) -> PopReq {
    PopReq {
        queue: queue.into(),
        group: group.map(str::to_string),
        batch,
        auto_ack: false,
        wait: false,
        timeout_ms: 1000,
        options: Default::default(),
    }
}

async fn pop(r: &dyn Rsm, queue: &str, group: Option<&str>, batch: u32) -> Result<Value, RsmError> {
    let out = r.pop_wildcard(ctx(), pop_req(queue, group, batch)).await?;
    if out.empty {
        return Ok(Value::Null);
    }
    Ok(parse(&out.body))
}

async fn ack_all(r: &dyn Rsm, popped: &Value, group: &str, status: &str) {
    let mut items = Vec::new();
    for m in popped["messages"].as_array().cloned().unwrap_or_default() {
        items.push(json!({
            "transactionId": m["transactionId"],
            "partitionId": popped["partitionId"],
            "leaseId": popped["leaseId"],
            "status": status,
            "error": "boom",
        }));
    }
    r.ack(
        ctx(),
        AckReq {
            queue: None,
            group: String::new(),
            raw: json!({"consumerGroup": group, "acknowledgments": items})
                .to_string()
                .into_bytes(),
        },
    )
    .await
    .expect("ack");
}

async fn kv(r: &dyn Rsm, ops: Value) -> Result<Vec<Value>, crate::rsm::facade::KvFailure> {
    r.kv(
        ctx(),
        KvReq {
            ops: ops.as_array().expect("ops").clone(),
        },
    )
    .await
    .map(|o| o.results)
}

/// A namespace's rows in a group, counted by keyspace.
fn rows_of(f: &RaftFacade, ns: &str) -> HashMap<String, u64> {
    let k = NsKey::new(TENANT, ns);
    f.with_store_for_test(|r| {
        let mut out: HashMap<String, u64> = HashMap::new();
        for_each_row(r, &k, &[], &mut |ks, _k, _v| {
            *out.entry(format!("{ks:?}")).or_default() += 1;
            true
        })?;
        Ok(out)
    })
}

/// Whether timer `key` of `queue` is in group `f`'s store.
fn timer_exists(f: &RaftFacade, queue: &str, key: &str) -> bool {
    use crate::rsm::store::TypedReads;
    f.with_store_for_test(|r| Ok(r.timer(TENANT, queue, key)?.is_some()))
}

fn wrong_group(e: &RsmError) -> WrongGroup {
    match e {
        RsmError::Rejected { code, message } if code == WRONG_GROUP => {
            WrongGroup::parse(message).unwrap_or_else(|| panic!("a readable refusal: {message}"))
        }
        other => panic!("not a wrong_group refusal: {other:?}"),
    }
}

fn spec(id: &str, ns: &str, from: usize, to: usize) -> MoveSpec {
    MoveSpec {
        id: id.into(),
        tenant: TENANT.into(),
        namespace: ns.into(),
        from,
        to,
        version: 0,
    }
}

fn groups_of(gs: &[Arc<RaftFacade>], from: usize, to: usize) -> MoveGroups {
    MoveGroups {
        source: gs[from].clone(),
        target: gs[to].clone(),
        home: gs[0].clone(),
    }
}

/// The workload of namespace `billing` in group 0: two queues, messages in
/// three partitions, a consumer group, a dead letter, KV rows with and
/// without an expiry, a timer.
async fn billing_workload(g0: &dyn Rsm) -> u64 {
    for q in ["billing.orders", "billing.invoices"] {
        let (s, b) = api(
            g0,
            "POST",
            "/api/v1/configure",
            json!({"queue": q, "namespace": "billing",
                   "options": {"retryLimit": 0, "dlqAfterMaxRetries": true}}),
        )
        .await;
        assert!(s < 300, "configure {q}: {s} {b}");
    }
    let mut items = Vec::new();
    for n in 0..20 {
        items.push(item("billing.orders", "p0", n));
        items.push(item("billing.orders", "p1", n));
        items.push(item("billing.invoices", "p0", n));
    }
    let out = push(g0, Value::Array(items)).await.expect("push");
    assert!(out.iter().all(|a| a["status"] == "queued"), "{out:?}");
    // Queue mode reads some and acks them; one batch fails into the DLQ.
    let popped = pop(g0, "billing.orders", None, 5).await.expect("pop");
    ack_all(g0, &popped, "__QUEUE_MODE__", "completed").await;
    let popped = pop(g0, "billing.orders", None, 2).await.expect("pop");
    ack_all(g0, &popped, "__QUEUE_MODE__", "failed").await;
    // A consumer group reads too.
    let popped = pop(g0, "billing.invoices", Some("ledger"), 3)
        .await
        .expect("pop");
    ack_all(g0, &popped, "ledger", "completed").await;
    // KV: one forever, one with an expiry; versions of the key move.
    kv(
        g0,
        json!([{"op": "put", "ns": "billing", "key": "rate", "value": {"v": 1}, "forever": true},
               {"op": "put", "ns": "billing", "key": "session", "value": {"s": 1}, "ttlSeconds": 3600}]),
    )
    .await
    .expect("kv");
    let r = kv(
        g0,
        json!([{"op": "put", "ns": "billing", "key": "rate", "value": {"v": 2}, "forever": true}]),
    )
    .await
    .expect("kv");
    let version = r[0]["version"].as_u64().expect("a version");
    // A timer due in ten minutes.
    g0.timers_apply(
        ctx(),
        crate::rsm::facade::TimersReq {
            ops: vec![
                json!({"op": "schedule", "queue": "billing.orders", "timerKey": "remind",
                             "delayMs": 600_000, "txn": "tm-remind", "payload": "aGk="}),
            ],
            producer_sub: None,
        },
    )
    .await
    .expect("timer");
    version
}

/// Gemini's review (12-18), point 5: a give-away takes the indexes of the
/// namespace's rows in one apply step, and walked every row of it to find
/// them. The walk it uses visits exactly the rows that carry an index — the
/// same ones the whole walk finds, none missed — and none of the others.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_give_away_walks_only_the_rows_that_carry_an_index() {
    let dir = scratch("indexed");
    let gs = open_groups(&dir, 50).await;
    billing_workload(&*gs[0]).await;
    let k = NsKey::new(TENANT, "billing");
    let (all, indexed) = gs[0].with_store_for_test(|r| {
        let mut all: Vec<(String, Vec<u8>)> = Vec::new();
        for_each_row(r, &k, &[], &mut |ks, key, _| {
            all.push((format!("{ks:?}"), key.to_vec()));
            true
        })?;
        let mut indexed: Vec<(String, Vec<u8>)> = Vec::new();
        crate::rsm::owner::for_each_indexed_row(r, &k, &mut |ks, key, _| {
            indexed.push((format!("{ks:?}"), key.to_vec()));
            true
        })?;
        Ok((all, indexed))
    });
    let carry = ["Pending", "Timers", "Cursors", "Kv"];
    let want: std::collections::HashSet<_> = all
        .iter()
        .filter(|(ks, _)| carry.contains(&ks.as_str()))
        .cloned()
        .collect();
    let got: std::collections::HashSet<_> = indexed.iter().cloned().collect();
    assert_eq!(got.len(), indexed.len(), "each row once");
    assert_eq!(got, want, "every row that carries an index, and only those");
    for ks in ["Timers", "Kv", "Cursors"] {
        assert!(
            indexed.iter().any(|(k, _)| k == ks),
            "{ks} rows were walked"
        );
    }
    assert!(
        all.iter().any(|(ks, _)| ks == "Dedup"),
        "the rows it skips are there to skip"
    );
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// Gemini's review (12-18), point 6: apply's backstop skipped the effects
/// that write a whole tenant (a purge, a discovery group's delete), which the
/// planner's guard refuses while a namespace of the tenant is not active, and
/// judged an imported delete by nothing. With billing frozen: each is refused,
/// and the same effects of another tenant or another namespace are not.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_backstop_refuses_tenant_effects_and_deletes_of_a_frozen_namespace() {
    use crate::rsm::apply::backstop_judge;
    use crate::rsm::effect::{Effect, ImportedRow};
    use crate::rsm::moving::{OwnerState, OwnerStates};
    use crate::rsm::owner::StoreOwner;
    use crate::rsm::store::{keys, Keyspace};
    let dir = scratch("backstop");
    let gs = open_groups(&dir, 50).await;
    let g0: &dyn Rsm = &*gs[0];
    billing_workload(g0).await;
    kv(
        g0,
        json!([{"op": "put", "ns": "audit-kv", "key": "a", "value": 1, "forever": true}]),
    )
    .await
    .expect("kv");
    let owners = OwnerStates::new();
    owners.set_applied(vec![(NsKey::new(TENANT, "billing"), OwnerState::Frozen)]);
    let delete_of = |ns: &str, key: &str| Effect::ImportRows {
        rows: vec![ImportedRow {
            ks: Keyspace::Kv.slot() as u8,
            key: keys::kv(TENANT, ns, key),
            value: None,
        }],
    };
    let cases: Vec<(&str, Effect, bool)> = vec![
        (
            "a purge of its tenant",
            Effect::TenantPurge {
                tenant: TENANT.into(),
            },
            true,
        ),
        (
            "a purge of another tenant",
            Effect::TenantPurge {
                tenant: "someone-else".into(),
            },
            false,
        ),
        (
            "a discovery group's delete",
            Effect::GroupDelete {
                tenant: TENANT.into(),
                queue: String::new(),
                group: "g".into(),
            },
            true,
        ),
        (
            "an imported delete of its row",
            delete_of("billing", "rate"),
            true,
        ),
        (
            "an imported delete of another's row",
            delete_of("audit-kv", "a"),
            false,
        ),
    ];
    gs[0].with_store_for_test(|r| {
        for (what, e, refused) in &cases {
            let got = backstop_judge(&owners, &StoreOwner(r), e);
            assert_eq!(got.is_some(), *refused, "{what}: {got:?}");
        }
        Ok(())
    });
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

// ---------------------------------------------------------------------------
// A move that copies only what consumers still need (`skipConsumed`)
// ---------------------------------------------------------------------------

async fn configure_q(g: &dyn Rsm, queue: &str, options: Value) {
    let (s, b) = api(
        g,
        "POST",
        "/api/v1/configure",
        json!({"queue": queue, "namespace": "billing", "options": options}),
    )
    .await;
    assert!(s < 300, "configure {queue}: {s} {b}");
}

/// `n` messages pushed one at a time to partition `partition`: one frame
/// each, so a cut can fall between any two.
async fn push_frames(g: &dyn Rsm, queue: &str, partition: &str, n: u64) {
    for i in 0..n {
        let out = push(g, json!([item(queue, partition, i)]))
            .await
            .expect("push");
        assert_eq!(out[0]["status"], "queued", "{out:?}");
    }
}

/// Group `group` pops (from every message on) and handles up to `most`
/// messages of `queue`: each at `failed_at` failed, the others completed.
/// The offsets it handled.
async fn handle(
    g: &dyn Rsm,
    queue: &str,
    group: &str,
    most: usize,
    failed_at: Option<u64>,
) -> Vec<u64> {
    let mut seen = Vec::new();
    while seen.len() < most {
        let out = g
            .pop_wildcard(
                ctx(),
                PopReq {
                    queue: queue.into(),
                    group: Some(group.into()),
                    batch: (most - seen.len()) as u32,
                    auto_ack: false,
                    wait: false,
                    timeout_ms: 1000,
                    options: crate::rsm::facade::PopOptions {
                        subscription_mode: "all".into(),
                        ..Default::default()
                    },
                },
            )
            .await
            .expect("pop");
        if out.empty {
            break;
        }
        let popped = parse(&out.body);
        let mut items = Vec::new();
        for m in popped["messages"].as_array().cloned().unwrap_or_default() {
            let off = m["offset"].as_u64().expect("an offset");
            let status = if Some(off) == failed_at {
                "failed"
            } else {
                "completed"
            };
            items.push(
                json!({"transactionId": m["transactionId"], "partitionId": popped["partitionId"],
                              "leaseId": popped["leaseId"], "status": status, "error": "boom"}),
            );
            seen.push(off);
        }
        g.ack(
            ctx(),
            AckReq {
                queue: None,
                group: String::new(),
                raw: json!({"consumerGroup": group, "acknowledgments": items})
                    .to_string()
                    .into_bytes(),
            },
        )
        .await
        .expect("ack");
    }
    seen
}

fn pid_of(f: &RaftFacade, queue: &str, partition: &str) -> u64 {
    use crate::rsm::store::TypedReads;
    f.with_store_for_test(|r| {
        let mut found = None;
        r.scan_queue_partitions(TENANT, queue, None, usize::MAX, &mut |pid| {
            found = Some(pid);
            true
        })?;
        let pid = found.expect("a partition");
        assert_eq!(r.partition(pid)?.expect("row").partition, partition);
        Ok(pid)
    })
}

fn part_row(f: &RaftFacade, pid: u64) -> crate::rsm::store::rows::PartitionRow {
    use crate::rsm::store::TypedReads;
    f.with_store_for_test(|r| Ok(r.partition(pid)?.expect("a partition row")))
}

fn retained(f: &RaftFacade, pid: u64) -> i64 {
    use crate::rsm::store::TypedReads;
    f.with_store_for_test(|r| {
        r.partition_counter(pid, crate::rsm::store::keys::Counter::RetainedBytes)
    })
}

/// The per-message rows below `upto` left the dedup window.
async fn rows_left(f: &RaftFacade, pid: u64, upto: u64) {
    let end = Instant::now() + Duration::from_secs(15);
    while part_row(f, pid).rows_start.max(part_row(f, pid).txns_start) < upto {
        assert!(
            Instant::now() < end,
            "the rows below {upto} leave the window: {:?}",
            part_row(f, pid)
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// The rows window follows a queue's dedup window down to a second (the
/// node's floor, 900 s by default, would keep every row of a test).
fn short_rows(b: &mut BatcherConfig) {
    b.maintenance.txn_window_min_s = 0;
}

fn skipping() -> MoveOptions {
    MoveOptions {
        skip_consumed: true,
        ..MoveOptions::default()
    }
}

/// Option B: the target starts a partition at its group's next message, as
/// retention would leave it, and the group goes on there; the retained bytes
/// leave out what stayed behind; the copy compares equal.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_move_that_skips_consumed_history_starts_each_partition_at_its_floor() {
    let dir = scratch("skip");
    let gs = open_groups_with(&dir, 50, &short_rows).await;
    let g0: &dyn Rsm = &*gs[0];
    configure_q(g0, "billing.log", json!({"dedupWindowSeconds": 1})).await;
    push_frames(g0, "billing.log", "p0", 30).await;
    assert_eq!(handle(g0, "billing.log", "g", 20, None).await.len(), 20);
    let pid = pid_of(&gs[0], "billing.log", "p0");
    rows_left(&gs[0], pid, 20).await;
    let (src, src_bytes) = (part_row(&gs[0], pid), retained(&gs[0], pid));
    assert_eq!(src.log_start, 0);
    mover::run(
        &groups_of(&gs, 0, 1),
        spec("m-skip", "billing", 0, 1),
        skipping(),
        &|_p| {},
    )
    .await
    .unwrap_or_else(|e| panic!("move: {} {}", e.code, e.message));
    let dst = part_row(&gs[1], pid);
    assert_eq!(
        dst.log_start, 20,
        "the target starts at the group's next message: {dst:?}"
    );
    assert_eq!(dst.txns_start, 20, "{dst:?}");
    assert_eq!(dst.last_offset, src.last_offset);
    let dst_bytes = retained(&gs[1], pid);
    assert!(
        dst_bytes > 0 && dst_bytes < src_bytes,
        "retained {dst_bytes} of {src_bytes}"
    );
    let rest = handle(&*gs[1], "billing.log", "g", 100, None).await;
    assert_eq!(
        rest,
        (20..30).collect::<Vec<u64>>(),
        "the group goes on where it was"
    );
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// Guard 1: the cut never passes the dedup window. Everything consumed but
/// still in the window moves, and a retry of it after the move is a
/// duplicate.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_skipping_move_keeps_the_dedup_window() {
    let dir = scratch("skip-window");
    let gs = open_groups(&dir, 50).await;
    let g0: &dyn Rsm = &*gs[0];
    configure_q(g0, "billing.win", json!({"dedupWindowSeconds": 3600})).await;
    push_frames(g0, "billing.win", "p0", 10).await;
    assert_eq!(handle(g0, "billing.win", "g", 10, None).await.len(), 10);
    let pid = pid_of(&gs[0], "billing.win", "p0");
    mover::run(
        &groups_of(&gs, 0, 1),
        spec("m-win", "billing", 0, 1),
        skipping(),
        &|_p| {},
    )
    .await
    .unwrap_or_else(|e| panic!("move: {} {}", e.code, e.message));
    assert_eq!(
        part_row(&gs[1], pid).log_start,
        0,
        "all of it is in the window"
    );
    let again = push(&*gs[1], json!([item("billing.win", "p0", 3)]))
        .await
        .expect("push");
    assert_eq!(again[0]["status"], "duplicate", "{again:?}");
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// Guard 2: a queue other queues hold addresses into (a reading queue
/// reads it) is not cut, however far its own groups are.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_skipping_move_keeps_a_queue_that_others_read() {
    let dir = scratch("skip-read");
    let gs = open_groups_with(&dir, 50, &short_rows).await;
    let g0: &dyn Rsm = &*gs[0];
    configure_q(g0, "billing.src", json!({"dedupWindowSeconds": 1})).await;
    configure_q(g0, "billing.view", json!({"from": "billing.src"})).await;
    push_frames(g0, "billing.src", "p0", 30).await;
    assert_eq!(handle(g0, "billing.src", "g", 20, None).await.len(), 20);
    let pid = pid_of(&gs[0], "billing.src", "p0");
    rows_left(&gs[0], pid, 20).await;
    mover::run(
        &groups_of(&gs, 0, 1),
        spec("m-read", "billing", 0, 1),
        skipping(),
        &|_p| {},
    )
    .await
    .unwrap_or_else(|e| panic!("move: {} {}", e.code, e.message));
    assert_eq!(
        part_row(&gs[1], pid).log_start,
        0,
        "a queue another reads keeps everything"
    );
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// Guard 3: a group sent back below the copy while it ran (a seek) calls
/// the move off at the freeze, and the source goes on serving.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_seek_below_a_skipping_copy_calls_the_move_off() {
    let dir = scratch("skip-seek");
    let gs = open_groups_with(&dir, 50, &short_rows).await;
    let g0: &dyn Rsm = &*gs[0];
    configure_q(g0, "billing.rw", json!({"dedupWindowSeconds": 1})).await;
    push_frames(g0, "billing.rw", "p0", 30).await;
    assert_eq!(handle(g0, "billing.rw", "g", 20, None).await.len(), 20);
    let pid = pid_of(&gs[0], "billing.rw", "p0");
    rows_left(&gs[0], pid, 20).await;
    let hook = Arc::new((tokio::sync::Notify::new(), tokio::sync::Notify::new()));
    let opts = MoveOptions {
        before_freeze: Some(hook.clone()),
        ..skipping()
    };
    let groups = groups_of(&gs, 0, 1);
    let mv = tokio::spawn(async move {
        mover::run(&groups, spec("m-seek", "billing", 0, 1), opts, &|_p| {}).await
    });
    hook.0.notified().await;
    let (s, b) = api(
        g0,
        "POST",
        "/api/v1/consumer-groups/g/queues/billing.rw/seek",
        json!({"timestamp": crate::rsm::planner::timers::iso_us(0)}),
    )
    .await;
    assert!(s < 300, "seek: {s} {b}");
    hook.1.notify_one();
    let e = mv.await.expect("join").expect_err("the move is called off");
    assert_eq!(e.code, "consumer_below_copy", "{}", e.message);
    let ok = push(g0, json!([item("billing.rw", "p0", 99)]))
        .await
        .expect("push");
    assert_eq!(
        ok[0]["status"], "queued",
        "the source serves it again: {ok:?}"
    );
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A transaction's position on a partition that does not exist yet makes the
/// partition (the engine leaves it to the planner). In a frozen namespace it
/// waits like a push; before, it passed the guard and apply's backstop
/// stopped every member of the sub-cluster on its entry.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_frozen_namespace_takes_no_position_that_makes_a_partition() {
    let dir = scratch("frozen-pos");
    let gs = open_groups(&dir, 50).await;
    let g0: &dyn Rsm = &*gs[0];
    billing_workload(g0).await;
    let (s, _) = api(g0, "POST", "/api/v1/configure", json!({"queue": "other.q"})).await;
    assert!(s < 300);
    let frozen = MoveSpec {
        version: 2,
        ..spec("m-fp", "billing", 0, 1)
    };
    write(
        g0,
        MoveOp::Freeze {
            spec: frozen,
            max_ms: 60_000,
        },
    )
    .await
    .expect("freeze");
    let body = json!({"positions": [{"queue": "billing.orders", "partition": "p-new",
        "consumerGroup": "g-new", "offset": 0, "metadata": ""}]});
    let out = g0
        .transaction(
            short_ctx(600),
            crate::rsm::facade::TxnReq {
                raw: body.to_string().into_bytes(),
            },
        )
        .await;
    assert!(
        out.as_ref()
            .map_or(true, |o| parse(&o.body)["success"] != true),
        "a frozen namespace makes no partition for a position: {out:?}"
    );
    let ok = push(g0, json!([item("other.q", "p0", 1)]))
        .await
        .expect("the sub-cluster still serves");
    assert_eq!(ok[0]["status"], "queued", "{ok:?}");
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A part of step `step` sent straight to group `g`, as its router sends it:
/// its vote, or the call's error.
async fn prepare_part(
    g: &dyn Rsm,
    cx: ReqCtx,
    step: &str,
    body: &Value,
) -> Result<Value, RsmError> {
    let deadline_us = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_micros() as i64
        + 20_000_000;
    let out = g
        .transaction(
            ReqCtx {
                cross: Some(crate::rsm::facade::CrossRole::Prepare {
                    step: step.into(),
                    deadline_us,
                    groups: vec![0],
                    decider: None,
                }),
                ..cx
            },
            crate::rsm::facade::TxnReq {
                raw: body.to_string().into_bytes(),
            },
        )
        .await?;
    Ok(parse(&out.body))
}

/// The finish of step `step` in group `g`, as decided.
async fn finish_part(g: &dyn Rsm, step: &str, commit: bool, body: &Value) {
    g.transaction(
        ReqCtx {
            cross: Some(crate::rsm::facade::CrossRole::Finish {
                step: step.into(),
                commit,
            }),
            ..ctx()
        },
        crate::rsm::facade::TxnReq {
            raw: body.to_string().into_bytes(),
        },
    )
    .await
    .expect("finish");
}

fn short_ctx(ms: u64) -> ReqCtx {
    ReqCtx::new(TENANT, Deadline::after(Duration::from_millis(ms)))
}

/// A step's part that writes KV key `key` of namespace `billing`.
fn billing_part(key: &str) -> Value {
    json!({"kv": [{"op": "put", "ns": "billing", "key": key, "value": 1, "forever": true}]})
}

fn not_a_yes(vote: &Result<Value, RsmError>) -> bool {
    vote.as_ref().map_or(true, |v| v["vote"] != "yes")
}

/// Jepsen W32 of 12-19, the prepare's half: a part of a step across
/// namespaces is judged by the namespace guard at its prepare. Frozen, it is
/// not prepared: it waits until the move is done or called off. Before, it
/// was, and its finish wrote into the frozen namespace: apply's backstop
/// stopped every member of the sub-cluster on that entry, at every restart.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_step_is_not_prepared_into_a_frozen_namespace() {
    let dir = scratch("step-frozen");
    let gs = open_groups(&dir, 50).await;
    let g0: &dyn Rsm = &*gs[0];
    billing_workload(g0).await;
    let s = MoveSpec {
        version: 2,
        ..spec("m-sf", "billing", 0, 1)
    };
    write(
        g0,
        MoveOp::Freeze {
            spec: s,
            max_ms: 60_000,
        },
    )
    .await
    .expect("freeze");
    let vote = prepare_part(
        g0,
        short_ctx(600),
        "0193b1c2-0000-7000-8000-00000000f001",
        &billing_part("step-a"),
    )
    .await;
    assert!(
        not_a_yes(&vote),
        "a frozen namespace prepares no part: {vote:?}"
    );
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// After the move, a part sent to the group its namespace left is a NO
/// naming the group it went to: the router makes the step again there. The
/// prepare's dry run refused it before the guard did too; this keeps the NO
/// naming the group.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_step_sent_where_its_namespace_was_is_told_where_it_went() {
    let dir = scratch("step-moved");
    let gs = open_groups(&dir, 50).await;
    let g0: &dyn Rsm = &*gs[0];
    billing_workload(g0).await;
    mover::run(
        &groups_of(&gs, 0, 1),
        spec("m-sm", "billing", 0, 1),
        MoveOptions::default(),
        &|_p| {},
    )
    .await
    .expect("move");
    let vote = prepare_part(
        g0,
        ctx(),
        "0193b1c2-0000-7000-8000-00000000f002",
        &billing_part("step-a"),
    )
    .await
    .expect("an answer");
    assert_eq!(vote["vote"], "no", "{vote}");
    let w = WrongGroup::parse(vote["error"].as_str().unwrap_or("")).expect("a wrong-group NO");
    assert_eq!(w.group, 1, "{vote}");
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// Jepsen W32 of 12-19, the freeze's half: a part prepared before the freeze
/// finishes into the namespace, so the freeze waits for the parts open on
/// it, and holds new ones back meanwhile. The part's write then moves with
/// the namespace.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_freeze_waits_for_the_steps_open_on_its_namespace() {
    let dir = scratch("step-open");
    let gs = open_groups(&dir, 50).await;
    let g0: &dyn Rsm = &*gs[0];
    billing_workload(g0).await;
    let step = "0193b1c2-0000-7000-8000-00000000f003";
    let body = billing_part("step-a");
    let vote = prepare_part(g0, ctx(), step, &body).await.expect("prepare");
    assert_eq!(vote["vote"], "yes", "{vote}");
    let hook = Arc::new((tokio::sync::Notify::new(), tokio::sync::Notify::new()));
    let opts = MoveOptions {
        before_freeze: Some(hook.clone()),
        ..MoveOptions::default()
    };
    let groups = groups_of(&gs, 0, 1);
    let mv = tokio::spawn(async move {
        mover::run(&groups, spec("m-so", "billing", 0, 1), opts, &|_p| {}).await
    });
    hook.0.notified().await;
    hook.1.notify_one();
    tokio::time::sleep(Duration::from_millis(300)).await;
    let ok = push(g0, json!([item("billing.orders", "p0", 900)]))
        .await
        .expect("push");
    assert_eq!(
        ok[0]["status"], "queued",
        "not frozen while a step is open on it: {ok:?}"
    );
    let late = prepare_part(
        g0,
        short_ctx(500),
        "0193b1c2-0000-7000-8000-00000000f004",
        &billing_part("step-b"),
    )
    .await;
    assert!(
        not_a_yes(&late),
        "no new part while the freeze waits: {late:?}"
    );
    finish_part(g0, step, true, &body).await;
    let done = mv.await.expect("join");
    assert!(
        done.is_ok(),
        "the move goes on once the step finished: {:?}",
        done.err().map(|e| e.message)
    );
    let got = kv(
        &*gs[1],
        json!([{"op": "get", "ns": "billing", "key": "step-a"}]),
    )
    .await
    .expect("get");
    assert_eq!(got[0]["value"], json!(1), "the step's write moved: {got:?}");
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A step that does not finish does not hold the move for ever: past its
/// wait the move is called off with nothing frozen, the step finishes where
/// it was prepared, and once the move stops asking the namespace takes new
/// steps again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_freeze_that_waits_too_long_for_steps_calls_the_move_off() {
    let dir = scratch("step-wait");
    let gs = open_groups(&dir, 50).await;
    let g0: &dyn Rsm = &*gs[0];
    billing_workload(g0).await;
    let step = "0193b1c2-0000-7000-8000-00000000f005";
    let body = billing_part("step-a");
    let vote = prepare_part(g0, ctx(), step, &body).await.expect("prepare");
    assert_eq!(vote["vote"], "yes", "{vote}");
    let opts = MoveOptions {
        steps_wait_ms: 300,
        ..MoveOptions::default()
    };
    let groups = groups_of(&gs, 0, 1);
    let run = mover::run(&groups, spec("m-sw", "billing", 0, 1), opts, &|_p| {});
    let e = tokio::time::timeout(Duration::from_secs(20), run)
        .await
        .expect("the move stops waiting")
        .expect_err("the move is called off");
    drop(groups);
    assert_eq!(
        e.code,
        crate::rsm::planner::moving::STEPS_OPEN,
        "{}",
        e.message
    );
    let ok = push(g0, json!([item("billing.orders", "p0", 901)]))
        .await
        .expect("push");
    assert_eq!(ok[0]["status"], "queued", "never frozen: {ok:?}");
    finish_part(g0, step, true, &body).await;
    let got = kv(g0, json!([{"op": "get", "ns": "billing", "key": "step-a"}]))
        .await
        .expect("get");
    assert_eq!(got[0]["value"], json!(1), "the step finished here: {got:?}");
    tokio::time::sleep(Duration::from_micros(
        crate::rsm::planner::moving::SEAL_US as u64 + 200_000,
    ))
    .await;
    let again = prepare_part(
        g0,
        short_ctx(2_000),
        "0193b1c2-0000-7000-8000-00000000f006",
        &billing_part("step-c"),
    )
    .await;
    assert!(
        again.as_ref().is_ok_and(|v| v["vote"] == "yes"),
        "new steps again once the move stopped asking: {again:?}"
    );
    finish_part(
        g0,
        "0193b1c2-0000-7000-8000-00000000f006",
        false,
        &billing_part("step-c"),
    )
    .await;
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// Guard 5: the cut never passes a dead letter, which the target's
/// retention would take with its message.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_skipping_move_keeps_every_dead_letter() {
    let dir = scratch("skip-dlq");
    let gs = open_groups_with(&dir, 50, &short_rows).await;
    let g0: &dyn Rsm = &*gs[0];
    configure_q(
        g0,
        "billing.dl",
        json!({"dedupWindowSeconds": 1, "retryLimit": 0, "dlqAfterMaxRetries": true}),
    )
    .await;
    push_frames(g0, "billing.dl", "p0", 30).await;
    assert_eq!(handle(g0, "billing.dl", "g", 20, Some(5)).await.len(), 20);
    let pid = pid_of(&gs[0], "billing.dl", "p0");
    rows_left(&gs[0], pid, 20).await;
    mover::run(
        &groups_of(&gs, 0, 1),
        spec("m-dlq", "billing", 0, 1),
        skipping(),
        &|_p| {},
    )
    .await
    .unwrap_or_else(|e| panic!("move: {} {}", e.code, e.message));
    assert_eq!(
        part_row(&gs[1], pid).log_start,
        5,
        "the cut stops at the dead letter"
    );
    let (s, dlq) = api(&*gs[1], "GET", "/api/v1/dlq?queue=billing.dl", Value::Null).await;
    assert!(
        s < 300 && dlq.to_string().contains("t-billing.dl-p0-5"),
        "{s} {dlq}"
    );
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A fetch reads a namespace where it lives: the group it left refuses the
/// fetch with the group it went to, and a router whose catalog is from
/// before the move follows the refusal there. Until 2026-12-21 the group the
/// namespace left answered from the copy the move kept, and the router went
/// nowhere else (Jepsen mv-dedup-part, 2026-12-20: the final reads through
/// one node missed three of four partitions).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fetch_after_a_move_reads_where_the_namespace_went() {
    use crate::rsm::facade::RecordFetch;
    let dir = scratch("fetch-move");
    let gs = open_groups(&dir, 50).await;
    let g0: &dyn Rsm = &*gs[0];
    let (s, b) = api(
        g0,
        "POST",
        "/api/v1/configure",
        json!({"queue": "billing.orders", "namespace": "billing"}),
    )
    .await;
    assert!(s < 300, "configure: {s} {b}");
    push(
        g0,
        json!([
            item("billing.orders", "p0", 1),
            item("billing.orders", "p0", 2)
        ]),
    )
    .await
    .expect("push");
    let entries = || {
        vec![RecordFetch {
            queue: "billing.orders".into(),
            partition: "p0".into(),
            offset: 0,
            max_bytes: 1 << 20,
        }]
    };
    let router = crate::rsm::facade::groups::GroupRouter::with_namespaces(
        gs.iter().map(|f| f.clone() as Arc<dyn Rsm>).collect(),
        TENANT_GROUPS,
        HashMap::new(),
    );
    // The router reads once before the move: its catalog places the
    // namespace in group 0 (and keeps that copy for CATALOG_TTL).
    let before = router
        .fetch_records(ctx(), entries(), 0, 0)
        .await
        .expect("a fetch before the move");
    assert_eq!(before.entries[0].records.len(), 2, "both records");
    mover::run(
        &groups_of(&gs, 0, 1),
        spec("m-fetch", "billing", 0, 1),
        MoveOptions::default(),
        &|_p| {},
    )
    .await
    .unwrap_or_else(|e| panic!("move: {} {}", e.code, e.message));
    push(&*gs[1], json!([item("billing.orders", "p0", 3)]))
        .await
        .expect("a push where the namespace went");
    // The group it left refuses, naming where it went.
    let refused = g0
        .fetch_records(ctx(), entries(), 0, 0)
        .await
        .map(|r| r.entries[0].records.len());
    match &refused {
        Err(e) => {
            let w = match e {
                RsmError::Rejected { code, message } if code == WRONG_GROUP => {
                    WrongGroup::parse(message)
                }
                _ => None,
            }
            .unwrap_or_else(|| panic!("a wrong-group refusal: {e:?}"));
            assert_eq!(w.group, 1, "{w:?}");
        }
        Ok(n) => panic!("the group the namespace left answered {n} records from its copy"),
    }
    // The router follows the refusal and reads all three records.
    let after = router
        .fetch_records(ctx(), entries(), 0, 0)
        .await
        .expect("a fetch after the move");
    assert_eq!(
        after.entries[0].records.len(),
        3,
        "the records where the namespace lives"
    );
    let log = router
        .fetch_log(ctx(), entries(), 0, 0)
        .await
        .expect("a log fetch after the move");
    assert_eq!(log[0].records.len(), 3);
}

/// A lease taken just before its namespace moved is acked after the move, in
/// a transaction and alone: the group the namespace left answers where it
/// went, and the router sends the ack there, where the move brought the
/// cursor and its lease. Until 2026-12-20 the old group judged the ack on its
/// kept copy: the transaction was rolled back (`wrong_group`, and a step was
/// made again in the same place until the router gave up), the plain ack was
/// refused, and the message came back once the lease ran out.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lease_taken_before_a_move_is_acked_after_it() {
    let dir = scratch("lease-move");
    let gs = open_groups(&dir, 50).await;
    let g0: &dyn Rsm = &*gs[0];
    for q in ["billing.orders", "billing.out"] {
        let (s, b) = api(
            g0,
            "POST",
            "/api/v1/configure",
            json!({"queue": q, "namespace": "billing"}),
        )
        .await;
        assert!(s < 300, "configure {q}: {s} {b}");
    }
    push(
        g0,
        json!([
            item("billing.orders", "p0", 1),
            item("billing.orders", "p1", 2)
        ]),
    )
    .await
    .expect("push");
    // One lease on each partition, taken in group 0.
    let a = pop(g0, "billing.orders", Some("w"), 1).await.expect("pop");
    let b = pop(g0, "billing.orders", Some("w"), 1).await.expect("pop");
    assert_ne!(a["partitionId"], b["partitionId"], "{a} {b}");
    mover::run(
        &groups_of(&gs, 0, 1),
        spec("m-lease", "billing", 0, 1),
        MoveOptions::default(),
        &|_p| {},
    )
    .await
    .unwrap_or_else(|e| panic!("move: {} {}", e.code, e.message));
    let router = crate::rsm::facade::groups::GroupRouter::with_namespaces(
        gs.iter().map(|f| f.clone() as Arc<dyn Rsm>).collect(),
        TENANT_GROUPS,
        HashMap::new(),
    );
    let txn = json!({"operations": [
        {"type": "ack", "transactionId": a["messages"][0]["transactionId"],
         "partitionId": a["partitionId"], "leaseId": a["leaseId"], "consumerGroup": "w"},
        {"type": "push", "items": [{"queue": "billing.out", "partition": "o", "payload": 1,
                                    "transactionId": "out-1"}]},
    ]});
    let out = router
        .transaction(
            ctx(),
            crate::rsm::facade::TxnReq {
                raw: txn.to_string().into_bytes(),
            },
        )
        .await
        .expect("a transaction");
    assert!(out.committed, "the transaction commits: {}", out.body);
    let ack = json!({"transactionId": b["messages"][0]["transactionId"],
                     "partitionId": b["partitionId"], "leaseId": b["leaseId"],
                     "consumerGroup": "w", "status": "completed"});
    let out = router
        .ack(
            ctx(),
            AckReq {
                queue: None,
                group: "w".into(),
                raw: ack.to_string().into_bytes(),
            },
        )
        .await
        .map(|o| o.body)
        .unwrap_or_else(|e| format!("{e:?}"));
    assert!(parse(&out)[0]["success"] == true, "the ack is taken: {out}");
    // Both messages are done in group 1: nothing comes back there.
    let again = pop(&*gs[1], "billing.orders", Some("w"), 10)
        .await
        .expect("pop");
    assert!(again.is_null(), "nothing comes back: {again}");
    drop(router);
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_namespace_moves_with_everything_and_only_its_new_group_serves_it() {
    let dir = scratch("move");
    let gs = open_groups(&dir, 50).await;
    let g0: &dyn Rsm = &*gs[0];
    let g1: &dyn Rsm = &*gs[1];
    let old_version = billing_workload(g0).await;
    // Something of another namespace stays where it is.
    let (s, _) = api(g0, "POST", "/api/v1/configure", json!({"queue": "other.q"})).await;
    assert!(s < 300);
    push(g0, json!([item("other.q", "p0", 1)]))
        .await
        .expect("push");
    let before = rows_of(&gs[0], "billing");
    assert!(
        before.get("Partitions").copied().unwrap_or(0) == 3,
        "{before:?}"
    );

    let moved = mover::run(
        &groups_of(&gs, 0, 1),
        spec("m-1", "billing", 0, 1),
        MoveOptions::default(),
        &|_p| {},
    )
    .await
    .unwrap_or_else(|e| panic!("move: {} {}", e.code, e.message));
    assert!(moved.paused < Duration::from_secs(10), "{moved:?}");

    // Every row arrived.
    let after = rows_of(&gs[1], "billing");
    assert_eq!(before, after, "the target holds the same rows");

    // The old group refuses and names the new one.
    let e = push(g0, json!([item("billing.orders", "p0", 99)]))
        .await
        .map(|v| v[0].clone());
    match e {
        Ok(v) => assert!(
            v["error"].as_str().unwrap_or("").contains(WRONG_GROUP) || v["status"] == "error",
            "the old group takes no push: {v}"
        ),
        Err(e) => assert_eq!(wrong_group(&e).group, 1),
    }
    match kv(g0, json!([{"op": "get", "ns": "billing", "key": "rate"}])).await {
        Err(crate::rsm::facade::KvFailure::Invalid { reason, detail, .. }) => {
            assert_eq!(reason, WRONG_GROUP, "{detail}");
            assert_eq!(
                WrongGroup::parse(&detail).map(|w| w.group),
                Some(1),
                "{detail}"
            );
        }
        other => panic!("the old group answers no read of the moved KV: {other:?}"),
    }
    // Lists joined from every group show the namespace once: the old group's
    // kept copy is not listed.
    let (_, listed) = api(g0, "GET", "/api/v1/resources/queues", Value::Null).await;
    assert!(
        !listed.to_string().contains("billing."),
        "the kept copy is not listed: {listed}"
    );
    let (_, listed) = api(g1, "GET", "/api/v1/resources/queues", Value::Null).await;
    assert!(listed.to_string().contains("billing.orders"), "{listed}");

    // The new group serves it: the messages left, the dedup window, the KV
    // rows, the timer, the dead letter.
    let dup = push(g1, json!([item("billing.orders", "p0", 3)]))
        .await
        .expect("push");
    assert_eq!(
        dup[0]["status"], "duplicate",
        "the dedup window moved: {dup:?}"
    );
    let fresh = push(g1, json!([item("billing.orders", "p0", 100)]))
        .await
        .expect("push");
    assert_eq!(fresh[0]["status"], "queued", "{fresh:?}");
    let got = kv(g1, json!([{"op": "get", "ns": "billing", "key": "rate"}]))
        .await
        .expect("kv get");
    assert_eq!(got[0]["value"], json!({"v": 2}), "{got:?}");
    assert_eq!(
        got[0]["version"].as_u64(),
        Some(old_version),
        "the version came along"
    );
    let r = kv(
        g1,
        json!([{"op": "put", "ns": "billing", "key": "rate", "value": {"v": 3}, "forever": true}]),
    )
    .await
    .expect("kv put");
    let new_version = r[0]["version"].as_u64().expect("a version");
    assert!(
        new_version > old_version,
        "a key's next version is above every earlier one: {new_version} after {old_version}"
    );
    assert!(
        timer_exists(&gs[1], "billing.orders", "remind"),
        "the timer moved"
    );
    let (s, dlq) = api(g1, "GET", "/api/v1/dlq?queue=billing.orders", Value::Null).await;
    assert_eq!(s, 200, "{dlq}");
    assert!(
        dlq.to_string().contains("billing.orders"),
        "the dead letter moved: {dlq}"
    );
    // The consumer group carries on from its position: the 17 it had not
    // read, plus the one pushed after the move.
    let mut left = 0usize;
    loop {
        let p = pop(g1, "billing.invoices", Some("ledger"), 100)
            .await
            .expect("pop");
        if p.is_null() {
            break;
        }
        left += p["messages"].as_array().map_or(0, Vec::len);
        ack_all(g1, &p, "ledger", "completed").await;
    }
    assert_eq!(left, 17, "the group's position moved");
    // The other namespace stayed.
    assert!(
        rows_of(&gs[1], "").get("Queues").is_none(),
        "nothing of the default moved"
    );

    // An undo: the kept copy goes, then the namespace comes back.
    let s1 = MoveSpec {
        version: 2,
        ..spec("m-1", "billing", 0, 1)
    };
    mover::undo(
        &groups_of(&gs, 0, 1),
        &s1,
        "m-2",
        MoveOptions::default(),
        &|_p| {},
    )
    .await
    .unwrap_or_else(|e| panic!("undo: {} {}", e.code, e.message));
    let back = rows_of(&gs[0], "billing");
    assert!(back.get("Partitions").copied() == Some(3), "{back:?}");
    let got = kv(g0, json!([{"op": "get", "ns": "billing", "key": "rate"}]))
        .await
        .expect("kv get");
    assert_eq!(got[0]["value"], json!({"v": 3}), "{got:?}");
    let r = kv(
        g0,
        json!([{"op": "put", "ns": "billing", "key": "rate", "value": {"v": 4}, "forever": true}]),
    )
    .await
    .expect("kv put");
    assert!(
        r[0]["version"].as_u64().unwrap_or(0) > new_version,
        "versions still rise: {r:?}"
    );

    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

async fn write(g: &dyn Rsm, op: MoveOp) -> Result<MoveOut, RsmError> {
    g.moving(ctx(), MoveReq::Write(op)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_frozen_namespace_takes_no_write_no_pop_and_fires_nothing() {
    let dir = scratch("frozen");
    let gs = open_groups(&dir, 50).await;
    let g0: &dyn Rsm = &*gs[0];
    billing_workload(g0).await;
    // A timer due at once, and a key that expires at once.
    g0.timers_apply(
        ctx(),
        crate::rsm::facade::TimersReq {
            ops: vec![
                json!({"op": "schedule", "queue": "billing.orders", "timerKey": "now",
                             "delayMs": 1, "txn": "tm-now", "payload": "aGk="}),
            ],
            producer_sub: None,
        },
    )
    .await
    .expect("timer");
    let s = MoveSpec {
        version: 2,
        ..spec("m-f", "billing", 0, 1)
    };
    // Freeze it before the timer's tick.
    write(
        g0,
        MoveOp::Freeze {
            spec: s.clone(),
            max_ms: 60_000,
        },
    )
    .await
    .expect("freeze");
    let before = rows_of(&gs[0], "billing");
    // No push, no KV write, no pop.
    let p = push(g0, json!([item("billing.orders", "p0", 500)])).await;
    assert!(
        p.is_err() || p.as_ref().is_ok_and(|v| v[0]["status"] != "queued"),
        "a frozen namespace takes no push: {p:?}"
    );
    let k = kv(
        g0,
        json!([{"op": "put", "ns": "billing", "key": "rate", "value": {"v": 9}, "forever": true}]),
    )
    .await;
    assert!(k.is_err(), "a frozen namespace takes no KV write: {k:?}");
    let got = pop(g0, "billing.orders", None, 10).await;
    assert!(
        got.is_err() || got.as_ref().is_ok_and(Value::is_null),
        "a frozen namespace serves no pop: {got:?}"
    );
    // Other namespaces carry on.
    let (st, _) = api(g0, "POST", "/api/v1/configure", json!({"queue": "other.q"})).await;
    assert!(st < 300);
    let ok = push(g0, json!([item("other.q", "p0", 1)]))
        .await
        .expect("push");
    assert_eq!(ok[0]["status"], "queued");
    // A second of ticks: the due timer does not fire.
    tokio::time::sleep(Duration::from_millis(1000)).await;
    assert_eq!(
        before,
        rows_of(&gs[0], "billing"),
        "nothing of it changed while frozen"
    );
    // Thaw: it serves again, and the timer fires.
    write(g0, MoveOp::Thaw { spec: s.clone() })
        .await
        .expect("thaw");
    let ok = push(g0, json!([item("billing.orders", "p0", 501)]))
        .await
        .expect("push");
    assert_eq!(ok[0]["status"], "queued", "{ok:?}");
    let end = Instant::now() + Duration::from_secs(10);
    while timer_exists(&gs[0], "billing.orders", "now") {
        assert!(Instant::now() < end, "the timer fires once thawed");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// Seen on a local cluster of sub-clusters: a push planned after the freeze
/// reached apply, whose backstop stopped the group. Each kind of push of a
/// frozen namespace is refused, and the group goes on serving the others.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_frozen_namespace_takes_no_new_partition_by_any_kind_of_push() {
    let dir = scratch("frozen-new-part");
    let gs = open_groups(&dir, 50).await;
    let g0: &dyn Rsm = &*gs[0];
    billing_workload(g0).await;
    let (st, _) = api(g0, "POST", "/api/v1/configure", json!({"queue": "other.q"})).await;
    assert!(st < 300);
    // A queue its first push made, its namespace from its name.
    let made = push(g0, json!([item("billing.created", "c-0", 1)]))
        .await
        .expect("first push");
    assert_eq!(made[0]["status"], "queued", "{made:?}");
    // Its counters reach the store at the next flush, after its rows (seen
    // on Linux: they landed during the freeze): the baseline below waits for
    // them, so it holds everything written before the freeze.
    let end = Instant::now() + Duration::from_secs(10);
    while gs[0].with_store_for_test(|r| {
        use crate::rsm::store::TypedReads;
        r.queue_counter(
            TENANT,
            "billing.created",
            crate::rsm::store::keys::Counter::Pushed,
        )
    }) < 1
    {
        assert!(
            Instant::now() < end,
            "the first push's counters are written"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let s = MoveSpec {
        version: 2,
        ..spec("m-np", "billing", 0, 1)
    };
    write(
        g0,
        MoveOp::Freeze {
            spec: s.clone(),
            max_ms: 60_000,
        },
    )
    .await
    .expect("freeze");
    let refused = |p: &Result<Vec<Value>, RsmError>| {
        p.is_err() || p.as_ref().is_ok_and(|v| v[0]["status"] != "queued")
    };
    let before = rows_of(&gs[0], "billing");
    for (what, items) in [
        (
            "a new partition",
            json!([item("billing.orders", "fresh-1", 1)]),
        ),
        (
            "a new partition of a queue a push made",
            json!([item("billing.created", "c-1", 2)]),
        ),
        (
            "beside an item of another namespace",
            json!([item("billing.created", "c-2", 3), item("other.q", "p0", 4)]),
        ),
    ] {
        let p = push(g0, items).await;
        assert!(refused(&p), "{what}: {p:?}");
        // The group did not stop on it.
        let ok = push(g0, json!([item("other.q", "after", 6)]))
            .await
            .unwrap_or_else(|e| panic!("after {what}, the group serves: {e:?}"));
        assert_ne!(ok[0]["status"], "error", "after {what}: {ok:?}");
    }
    // A transaction whose pushes name many partitions (planned in shares, one
    // per home of its partitions): refused while one of them is frozen.
    let many: Vec<Value> = (0..16)
        .map(|i| {
            item(
                if i % 2 == 0 {
                    "billing.created"
                } else {
                    "other.q"
                },
                &format!("tx-{i}"),
                9,
            )
        })
        .collect();
    let t = g0
        .transaction(
            ctx(),
            crate::rsm::facade::TxnReq {
                raw: json!({"operations": [{"type": "push", "items": many}]})
                    .to_string()
                    .into_bytes(),
            },
        )
        .await;
    assert!(
        t.as_ref().map_or(true, |o| !o.committed),
        "a transaction into a frozen namespace is refused: {t:?}"
    );
    let ok = push(g0, json!([item("other.q", "after-txn", 10)]))
        .await
        .expect("after the transaction, the group serves");
    assert_ne!(ok[0]["status"], "error", "{ok:?}");
    // A queue a first push would make: never in a namespace that is not
    // active here (`first_contact_label`), so it is made outside it.
    let _ = push(
        g0,
        json!([item("billing.new", "n-0", 5), item("other.q", "p1", 7)]),
    )
    .await;
    let ok = push(g0, json!([item("other.q", "last", 8)]))
        .await
        .expect("the group serves");
    assert_ne!(ok[0]["status"], "error", "{ok:?}");
    assert_eq!(
        before,
        rows_of(&gs[0], "billing"),
        "nothing wrote the frozen namespace"
    );
    write(g0, MoveOp::Thaw { spec: s }).await.expect("thaw");
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// Gemini's review (12-18), point 3: rows are read live, but counter deltas
/// wait in apply's cache until a commit. A move's last passes and its digest
/// read the namespace live after the freeze, so the pushes just before it
/// could be missing from the counters copied (the digest then differs, or
/// the target keeps them low). Setting a namespace's owner flag writes the
/// caches: one entry, a push then the freeze, no commit after it.
#[test]
fn a_freeze_writes_the_counters_of_what_came_before_it() {
    use crate::rsm::apply::{Applier, Committed as ApplyCommitted, NoNotify};
    use crate::rsm::effect::Effect;
    use crate::rsm::moving::{moving_flag, moving_flag_value, OwnerState};
    use crate::rsm::store::keys::Counter;
    use crate::rsm::store::{Store, TypedReads};
    use crate::rsm::tests::apply::{cfg, seg_opts};
    use crate::rsm::tests::planner_harness as h;

    let cell = h::Cell::new("freeze-counters");
    let mut qc = h::qcfg();
    qc.namespace = Some("billing".into());
    let k = NsKey::new(h::TENANT, "billing");
    let entry = cell
        .plan_entry(
            &[
                h::push_cfg(1, "billing.q", "p0", &["a", "b"], qc),
                h::effects(
                    2,
                    vec![Effect::FlagSet {
                        key: moving_flag(&k),
                        value: moving_flag_value(Some(OwnerState::Frozen)),
                    }],
                ),
            ],
            None,
        )
        .expect("an entry");
    let (mut a, _) = Applier::open(
        cell.node.store(),
        &cell.node.seg_dir(),
        seg_opts(),
        cfg(),
        Arc::new(NoNotify),
    )
    .expect("open applier");
    a.apply(&ApplyCommitted {
        index: 1,
        term: 1,
        entry: entry.into(),
    })
    .expect("apply");
    // No commit: what a reader sees now is what apply wrote so far.
    let (queue, pushed) = cell
        .node
        .store()
        .read(|r| {
            Ok((
                r.queue(h::TENANT, "billing.q")?.is_some(),
                r.queue_counter(h::TENANT, "billing.q", Counter::Pushed)?,
            ))
        })
        .expect("read");
    assert!(queue, "rows are read live: the push's queue is there");
    assert_eq!(pushed, 2, "and so are its counters, once the flag is set");
}

/// Gemini's review (12-18), point 1: an arrive with aliases folded its owner
/// row into the cycle's overlay but not its alias puts, so the next command
/// of the cycle drew the KV versions those puts hold (I18: apply stops the
/// group on a version handed out twice). Two arrives in one cycle: every KV
/// version once.
#[test]
fn an_arrive_with_aliases_leaves_the_next_command_fresh_kv_versions() {
    use crate::namespaces::GroupPlace;
    use crate::rsm::dedup::DedupFront;
    use crate::rsm::effect::Effect;
    use crate::rsm::planner::catalog::{CatalogCommand, CatalogOp};
    use crate::rsm::planner::{Overlay, Plan, PlanConfig, Planner};
    use crate::rsm::state::Committed;
    use crate::rsm::store::{Store, TypedReads};
    use crate::rsm::tests::planner_harness as h;

    let cell = h::Cell::new("arrive-aliases");
    let versions: Vec<u64> = cell
        .node
        .store()
        .read(|r| {
            let committed = Committed::new(r);
            let now = committed.plan_now(cell.now())?;
            let mut ov = Overlay::new(r.next_pid()?, r.kv_version_next()?);
            ov.mark_cycle_start();
            let front = DedupFront::disabled();
            let cfg = PlanConfig {
                // Group 1 of a tenant whose home is group 0: a target.
                place: GroupPlace {
                    group: 1,
                    tenant_groups: 1,
                    pins: Default::default(),
                },
                cycle_cluster_version: Some(u32::from(crate::rsm::effect::VERSION_10)),
                ..PlanConfig::default()
            };
            let p = Planner::new(committed, now, cfg, &front, None);
            let mut versions = Vec::new();
            for (n, (id, ns, alias)) in [("m-a", "billing", "rates"), ("m-b", "ledger", "fx")]
                .into_iter()
                .enumerate()
            {
                let c = CatalogCommand {
                    request_id: h::rid(n as u64 + 1),
                    tenant: TENANT.into(),
                    op: CatalogOp::Move(MoveOp::Arrive {
                        spec: spec(id, ns, 0, 1),
                        aliases: vec![(crate::namespaces::ALIAS_KV.into(), alias.into())],
                    }),
                };
                match p.plan_catalog(&mut ov, &c) {
                    Ok(Plan::Logged { effects, .. }) => {
                        versions.extend(effects.iter().filter_map(|e| match e {
                            Effect::KvPut { version, .. } => Some(*version),
                            _ => None,
                        }))
                    }
                    other => panic!("arrive {id}: {other:?}"),
                }
            }
            Ok(versions)
        })
        .expect("plan");
    assert_eq!(
        versions.len(),
        4,
        "an owner row and an alias each: {versions:?}"
    );
    let mut once = versions.clone();
    once.sort_unstable();
    once.dedup();
    assert_eq!(
        once.len(),
        versions.len(),
        "every KV version once: {versions:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_move_past_its_freeze_deadline_is_called_off_and_changes_nothing() {
    let dir = scratch("off");
    let gs = open_groups(&dir, 0).await;
    let g0: &dyn Rsm = &*gs[0];
    billing_workload(g0).await;
    let before = rows_of(&gs[0], "billing");
    // A last pass slower than the freeze allows: the give-away comes too late.
    let opts = MoveOptions {
        freeze_max_ms: 300,
        stall_after_freeze: Some(Duration::from_millis(500)),
        ..MoveOptions::default()
    };
    let e = mover::run(
        &groups_of(&gs, 0, 1),
        spec("m-x", "billing", 0, 1),
        opts,
        &|_p| {},
    )
    .await
    .expect_err("the move is called off");
    assert!(!e.given_away, "{} {}", e.code, e.message);
    assert_eq!(e.code, "move_deadline", "{}", e.message);
    assert_eq!(
        rows_of(&gs[0], "billing"),
        before,
        "the source holds what it held"
    );
    assert!(
        rows_of(&gs[1], "billing").is_empty(),
        "the target dropped what it copied"
    );
    // The source serves it.
    let ok = push(g0, json!([item("billing.orders", "p0", 700)]))
        .await
        .expect("push");
    assert_eq!(ok[0]["status"], "queued", "{ok:?}");
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// One look of the move watcher in group `g`.
async fn watch(gs: &[Arc<RaftFacade>], g: usize) -> mover::Watched {
    let handles: Vec<Arc<dyn Rsm>> = gs.iter().map(|f| f.clone() as Arc<dyn Rsm>).collect();
    let group = move |n: usize| handles.get(n).cloned();
    mover::watch(g, &*gs[g], &group, 1000)
        .await
        .unwrap_or_else(|e| panic!("watch {g}: {} {}", e.code, e.message))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_driver_that_dies_after_the_give_away_leaves_the_target_to_take_it() {
    let dir = scratch("died-given");
    let gs = open_groups(&dir, 50).await;
    let g0: &dyn Rsm = &*gs[0];
    let old_version = billing_workload(g0).await;
    let before = rows_of(&gs[0], "billing");
    let opts = MoveOptions {
        die_after: Some("givenAway"),
        ..MoveOptions::default()
    };
    let e = mover::run(
        &groups_of(&gs, 0, 1),
        spec("m-d", "billing", 0, 1),
        opts,
        &|_p| {},
    )
    .await
    .expect_err("the driver died");
    assert_eq!(e.code, mover::DRIVER_DIED, "{}", e.message);
    // Nobody serves it yet: the source gave it away, the target has not
    // taken it.
    let k = kv(
        g0,
        json!([{"op": "put", "ns": "billing", "key": "rate", "value": {"v": 7}, "forever": true}]),
    )
    .await;
    assert!(
        k.is_err(),
        "the source takes no write once it gave it away: {k:?}"
    );
    // The target's watcher asks the source, and takes it.
    let w = watch(&gs, 1).await;
    assert_eq!(w.taken, 1, "{w:?}");
    assert_eq!(rows_of(&gs[1], "billing"), before, "every row arrived");
    let r = kv(
        &*gs[1],
        json!([{"op": "put", "ns": "billing", "key": "rate", "value": {"v": 8}, "forever": true}]),
    )
    .await
    .expect("the target serves it");
    assert!(
        r[0]["version"].as_u64().unwrap_or(0) > old_version,
        "versions rise across a take the watcher made: {r:?}"
    );
    // Nothing more to do in either group.
    assert_eq!(watch(&gs, 1).await, mover::Watched::default());
    assert_eq!(watch(&gs, 0).await, mover::Watched::default());
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_driver_that_dies_after_the_freeze_leaves_the_source_to_thaw_and_the_target_to_drop() {
    let dir = scratch("died-frozen");
    let gs = open_groups(&dir, 50).await;
    let g0: &dyn Rsm = &*gs[0];
    billing_workload(g0).await;
    let before = rows_of(&gs[0], "billing");
    let opts = MoveOptions {
        die_after: Some("frozen"),
        freeze_max_ms: 500,
        ..MoveOptions::default()
    };
    let e = mover::run(
        &groups_of(&gs, 0, 1),
        spec("m-f", "billing", 0, 1),
        opts,
        &|_p| {},
    )
    .await
    .expect_err("the driver died");
    assert_eq!(e.code, mover::DRIVER_DIED, "{}", e.message);
    // Before the deadline: the source holds it frozen, the target waits.
    assert_eq!(
        watch(&gs, 1).await,
        mover::Watched::default(),
        "the target waits"
    );
    let p = push(g0, json!([item("billing.orders", "p0", 900)])).await;
    assert!(
        p.is_err() || p.as_ref().is_ok_and(|v| v[0]["status"] != "queued"),
        "frozen: {p:?}"
    );
    assert_eq!(
        watch(&gs, 0).await,
        mover::Watched::default(),
        "the source keeps it frozen until its deadline"
    );
    // Past it: the source gives it back to itself, the target drops its copy.
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert_eq!(watch(&gs, 0).await.thawed, 1);
    let end = Instant::now() + Duration::from_secs(20);
    loop {
        let w = watch(&gs, 1).await;
        if w.dropped == 0 && rows_of(&gs[1], "billing").is_empty() {
            break;
        }
        assert!(
            Instant::now() < end,
            "the target drops what it copied: {:?}",
            rows_of(&gs[1], "billing")
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(
        rows_of(&gs[0], "billing"),
        before,
        "the source holds what it held"
    );
    let ok = push(g0, json!([item("billing.orders", "p0", 901)]))
        .await
        .expect("push");
    assert_eq!(
        ok[0]["status"], "queued",
        "the source serves it again: {ok:?}"
    );
    // The copy is gone and nothing is left to watch.
    assert_eq!(watch(&gs, 1).await, mover::Watched::default());
    // A new move of it runs from the start.
    mover::run(
        &groups_of(&gs, 0, 1),
        spec("m-f2", "billing", 0, 1),
        MoveOptions::default(),
        &|_p| {},
    )
    .await
    .unwrap_or_else(|e| panic!("move again: {} {}", e.code, e.message));
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A writer of namespace `billing` in group `g` until `stop`: KV puts of
/// `w-<i>`, every third one deleted again, and pushes. What it saw land:
/// (key, value or `None` when deleted) and the pushes queued.
async fn writer(
    g: Arc<RaftFacade>,
    stop: Arc<std::sync::atomic::AtomicBool>,
) -> (HashMap<String, Option<u64>>, u64) {
    let mut kvs: HashMap<String, Option<u64>> = HashMap::new();
    let mut pushed = 0u64;
    let mut i = 0u64;
    while !stop.load(Ordering::Relaxed) {
        i += 1;
        let key = format!("w-{}", i % 40);
        let put = kv(
            &*g,
            json!([{"op": "put", "ns": "billing", "key": key, "value": {"i": i}, "forever": true}]),
        )
        .await;
        if put.is_ok() {
            kvs.insert(key.clone(), Some(i));
            if i % 3 == 0 {
                let del = kv(&*g, json!([{"op": "delete", "ns": "billing", "key": key}])).await;
                if del.is_ok() {
                    kvs.insert(key, None);
                }
            }
        }
        if let Ok(out) = push(&*g, json!([item("billing.orders", "p9", 10_000 + i)])).await {
            pushed += out.iter().filter(|a| a["status"] == "queued").count() as u64;
        }
        // Moved or frozen: the source refuses; a short wait, as a client's.
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    (kvs, pushed)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rows_written_during_the_copy_arrive_and_the_pause_is_the_last_pass() {
    let dir = scratch("live");
    let gs = open_groups(&dir, 50).await;
    let g0: &dyn Rsm = &*gs[0];
    billing_workload(g0).await;
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let w = tokio::spawn(writer(gs[0].clone(), stop.clone()));
    // Let it write for a while first.
    tokio::time::sleep(Duration::from_millis(300)).await;
    let moved = mover::run(
        &groups_of(&gs, 0, 1),
        spec("m-live", "billing", 0, 1),
        MoveOptions::default(),
        &|_p| {},
    )
    .await
    .unwrap_or_else(|e| panic!("move: {} {}", e.code, e.message));
    stop.store(true, Ordering::Relaxed);
    let (kvs, pushed) = w.await.expect("writer");
    assert!(moved.passes >= 2, "a whole copy, then changes: {moved:?}");
    assert!(
        moved.paused < Duration::from_secs(2),
        "the pause is the last pass: {moved:?}"
    );
    assert!(
        pushed > 0 && !kvs.is_empty(),
        "the writer wrote: {pushed} {}",
        kvs.len()
    );
    // Every write the source answered is in the target: the value it last
    // took, or no key when it was deleted last.
    for (key, want) in &kvs {
        let got = kv(&*gs[1], json!([{"op": "get", "ns": "billing", "key": key}]))
            .await
            .unwrap_or_else(|e| panic!("get {key}: {e:?}"));
        match want {
            Some(i) => assert_eq!(got[0]["value"], json!({"i": i}), "{key}: {got:?}"),
            None => assert!(
                got[0]["value"].is_null() && got[0]["found"] != true,
                "{key} was deleted last: {got:?}"
            ),
        }
    }
    // Every message pushed to p9 before the freeze is there: pop them all.
    let mut seen = 0u64;
    loop {
        let p = pop(&*gs[1], "billing.orders", Some("count"), 1000)
            .await
            .expect("pop");
        if p.is_null() {
            break;
        }
        if p["partition"] == "p9" || p["partitionName"] == "p9" {
            seen += p["messages"].as_array().map_or(0, |m| m.len() as u64);
        } else {
            seen += p["messages"].as_array().map_or(0, |m| {
                m.iter()
                    .filter(|x| {
                        x["transactionId"]
                            .as_str()
                            .is_some_and(|t| t.contains("-p9-"))
                    })
                    .count() as u64
            });
        }
        ack_all(&*gs[1], &p, "count", "completed").await;
    }
    assert_eq!(seen, pushed, "every message the source queued moved");
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn changes_the_source_lost_start_the_row_copy_again() {
    let dir = scratch("lost");
    let gs = open_groups(&dir, 50).await;
    let g0: &dyn Rsm = &*gs[0];
    billing_workload(g0).await;
    let before = rows_of(&gs[0], "billing");
    let opts = MoveOptions {
        lose_changes_once: true,
        ..MoveOptions::default()
    };
    let moved = mover::run(
        &groups_of(&gs, 0, 1),
        spec("m-lost", "billing", 0, 1),
        opts,
        &|_p| {},
    )
    .await
    .unwrap_or_else(|e| panic!("move: {} {}", e.code, e.message));
    assert_eq!(moved.restarts, 1, "{moved:?}");
    assert_eq!(rows_of(&gs[1], "billing"), before, "every row arrived");
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_driver_dead_at_any_step_leaves_one_owner_once_settled() {
    let points = [
        ("registered", false),
        ("copyingMessages", false),
        ("copyingRows", false),
        ("following", false),
        ("frozen", false),
        ("givenAway", true),
        ("taken", true),
    ];
    for (point, moved) in points {
        let dir = scratch("settle");
        let gs = open_groups(&dir, 50).await;
        let g0: &dyn Rsm = &*gs[0];
        billing_workload(g0).await;
        let before = rows_of(&gs[0], "billing");
        let s = spec(&format!("m-{point}"), "billing", 0, 1);
        let opts = MoveOptions {
            die_after: Some(point),
            ..MoveOptions::default()
        };
        let e = mover::run(&groups_of(&gs, 0, 1), s.clone(), opts, &|_p| {})
            .await
            .expect_err("the driver died");
        assert_eq!(e.code, mover::DRIVER_DIED, "{point}: {}", e.message);
        let end = Instant::now() + Duration::from_secs(20);
        let settled = loop {
            let out = mover::settle(&groups_of(&gs, 0, 1), &s, 1000)
                .await
                .unwrap_or_else(|e| panic!("{point}: settle: {} {}", e.code, e.message));
            if out != mover::Settled::Pending {
                break out;
            }
            assert!(Instant::now() < end, "{point}: the copy is dropped");
            tokio::time::sleep(Duration::from_millis(20)).await;
        };
        let pushed = |g: usize, n: u64| {
            let g = gs[g].clone();
            async move {
                push(&*g, json!([item("billing.orders", "p0", n)]))
                    .await
                    .map(|v| v[0]["status"] == "queued")
                    .unwrap_or(false)
            }
        };
        if moved {
            assert_eq!(settled, mover::Settled::Moved, "{point}");
            assert_eq!(
                rows_of(&gs[1], "billing"),
                before,
                "{point}: the target holds every row"
            );
            assert!(pushed(1, 800).await, "{point}: the target serves it");
            assert!(!pushed(0, 801).await, "{point}: the source does not");
        } else {
            assert_eq!(settled, mover::Settled::CalledOff, "{point}");
            assert_eq!(
                rows_of(&gs[0], "billing"),
                before,
                "{point}: the source holds what it held"
            );
            assert!(
                rows_of(&gs[1], "billing").is_empty(),
                "{point}: the copy is gone"
            );
            assert!(
                pushed(0, 802).await,
                "{point}: the source serves it at once"
            );
        }
        // Settling again changes nothing.
        let again = mover::settle(&groups_of(&gs, 0, 1), &s, 1000)
            .await
            .expect("settle");
        assert_eq!(again, settled, "{point}: settled once and for all");
        close(gs).await;
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// Copy directory `from` to `to`, leaving out `skip` at its top.
fn copy_dir(from: &Path, to: &Path, skip: &[&str]) {
    std::fs::create_dir_all(to).expect("mkdir");
    for e in std::fs::read_dir(from).expect("read dir") {
        let e = e.expect("entry");
        let name = e.file_name();
        if skip.iter().any(|s| name == *s) {
            continue;
        }
        let (src, dst) = (e.path(), to.join(&name));
        if e.file_type().expect("type").is_dir() {
            copy_dir(&src, &dst, &[]);
        } else {
            std::fs::copy(&src, &dst).expect("copy");
        }
    }
}

/// Put directory `snap` back as `dir`, leaving `keep` at its top alone.
fn restore_dir(snap: &Path, dir: &Path, keep: &[&str]) {
    for e in std::fs::read_dir(dir).expect("read dir") {
        let e = e.expect("entry");
        if keep.iter().any(|k| e.file_name() == *k) {
            continue;
        }
        if e.file_type().expect("type").is_dir() {
            std::fs::remove_dir_all(e.path()).expect("rm");
        } else {
            std::fs::remove_file(e.path()).expect("rm");
        }
    }
    copy_dir(snap, dir, &[]);
}

fn given_away(id: &str, from: usize, to: usize) -> crate::rsm::catalog::MoveRow {
    let step = |s: &str| crate::rsm::catalog::StepAt {
        step: s.into(),
        at_us: 1,
    };
    crate::rsm::catalog::MoveRow {
        id: id.into(),
        tenant: TENANT.into(),
        namespace: "billing".into(),
        from,
        to,
        step: "keeping".into(),
        started_us: 1,
        updated_us: 2,
        steps: vec![
            step("registered"),
            step("frozen"),
            step("givenAway"),
            step("keeping"),
        ],
        error: None,
        bytes_copied: 0,
        rows_copied: 0,
        rows_total: 0,
        passes: 1,
        estimated_pause_ms: None,
        paused_ms: None,
        keep_until_us: None,
        undoes: None,
        skip_consumed: false,
        home: false,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_group_restored_from_before_a_move_serves_nothing_until_checked() {
    for restored in [0usize, 1] {
        let dir = scratch("restore");
        let snap = scratch("restore-snap");
        let gs = open_groups(&dir, 50).await;
        billing_workload(&*gs[0]).await;
        let (s, _) = api(
            &*gs[0],
            "POST",
            "/api/v1/configure",
            json!({"queue": "other.q"}),
        )
        .await;
        assert!(s < 300);
        close(gs).await;
        // The copy a restore will bring back: the group as it was before the move.
        let gdir = |g: usize| {
            if g == 0 {
                dir.clone()
            } else {
                dir.join("groups").join(format!("g{g}"))
            }
        };
        let skip: &[&str] = if restored == 0 { &["groups"] } else { &[] };
        copy_dir(&gdir(restored), &snap, skip);
        let gs = open_groups(&dir, 50).await;
        mover::run(
            &groups_of(&gs, 0, 1),
            spec("m-r", "billing", 0, 1),
            MoveOptions::default(),
            &|_p| {},
        )
        .await
        .unwrap_or_else(|e| panic!("move: {} {}", e.code, e.message));
        close(gs).await;
        restore_dir(&snap, &gdir(restored), skip);
        let gs = open_groups(&dir, 50).await;
        gs[restored].hold_for_restore();
        let g: &dyn Rsm = &*gs[restored];
        // Held: nothing is served, not even another namespace or a read.
        let p = push(g, json!([item("other.q", "p0", 1)])).await;
        assert!(
            p.is_err() || p.as_ref().is_ok_and(|v| v[0]["status"] != "queued"),
            "{restored}: held: {p:?}"
        );
        assert!(
            kv(g, json!([{"op": "get", "ns": "billing", "key": "rate"}]))
                .await
                .is_err(),
            "{restored}: no read while held"
        );
        let checked = mover::check_after_restore(g, g, restored, &[given_away("m-r", 0, 1)])
            .await
            .unwrap_or_else(|e| panic!("check: {} {}", e.code, e.message));
        let billing_here = push(g, json!([item("billing.orders", "p0", 900)]))
            .await
            .map(|v| v[0]["status"] == "queued")
            .unwrap_or(false);
        if restored == 0 {
            assert_eq!(checked.away, vec!["billing".to_string()], "{checked:?}");
            assert!(
                !billing_here,
                "the restored source gives billing to its owner"
            );
            let ok = push(g, json!([item("other.q", "p0", 2)]))
                .await
                .expect("push");
            assert_eq!(ok[0]["status"], "queued", "the rest is served again");
            let at_owner = push(&*gs[1], json!([item("billing.orders", "p0", 901)]))
                .await
                .expect("push");
            assert_eq!(at_owner[0]["status"], "queued", "billing lives in group 1");
        } else {
            assert_eq!(checked.held, vec!["billing".to_string()], "{checked:?}");
            assert!(
                !billing_here,
                "the restored target holds an old copy of billing: it stays frozen"
            );
            // A person's release (`/moves/<id>/release`): served from what the
            // restore brought back.
            let release = MoveSpec {
                from: 1,
                to: 1,
                ..spec("m-r", "billing", 1, 1)
            };
            write(g, MoveOp::Thaw { spec: release })
                .await
                .expect("release");
            // What it holds is from before the move: no queue of billing yet.
            let (s, b) = api(
                g,
                "POST",
                "/api/v1/configure",
                json!({"queue": "billing.orders", "namespace": "billing"}),
            )
            .await;
            assert!(s < 300, "released, it takes billing's writes: {s} {b}");
            let ok = push(g, json!([item("billing.orders", "p0", 902)]))
                .await
                .expect("push");
            assert_eq!(ok[0]["status"], "queued", "released: {ok:?}");
        }
        close(gs).await;
        let _ = std::fs::remove_dir_all(&dir);
        let _ = std::fs::remove_dir_all(&snap);
    }
}

/// Gemini's review (12-18), point 2: the move's watch judged a written row
/// without the aliases, so a write to an aliased KV namespace or lock during
/// the copy was never copied again (the digest then calls the move off).
/// Written all through the move, each arrives with the value it last took.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn aliased_rows_written_during_the_copy_arrive() {
    use crate::rsm::planner::catalog::CatalogOp;
    let dir = scratch("alias-live");
    let gs = open_groups(&dir, 50).await;
    let g0: &dyn Rsm = &*gs[0];
    billing_workload(g0).await;
    for (kind, name) in [("kv", "rates"), ("lock", "invoice-run")] {
        g0.catalog_change(
            ctx(),
            CatalogOp::Alias {
                kind: kind.into(),
                name: name.into(),
                namespace: "billing".into(),
            },
        )
        .await
        .unwrap_or_else(|e| panic!("alias {kind}/{name}: {e}"));
    }
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let w = {
        let (g, stop) = (gs[0].clone(), stop.clone());
        tokio::spawn(async move {
            let mut last: HashMap<(&'static str, String), u64> = HashMap::new();
            let mut i = 0u64;
            while !stop.load(Ordering::Relaxed) {
                i += 1;
                let (ns, key) = if i % 2 == 0 {
                    ("rates", format!("r-{}", i % 20))
                } else {
                    ("queen-locks", format!("invoice-run#{}", i % 5))
                };
                let put = json!([{"op": "put", "ns": ns, "key": key, "value": {"i": i}, "forever": true}]);
                if kv(&*g, put).await.is_ok() {
                    last.insert((ns, key), i);
                }
                // Frozen or moved: the source refuses; a client waits.
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
            last
        })
    };
    tokio::time::sleep(Duration::from_millis(300)).await;
    let moved = mover::run(
        &groups_of(&gs, 0, 1),
        spec("m-alias-live", "billing", 0, 1),
        MoveOptions::default(),
        &|_p| {},
    )
    .await
    .unwrap_or_else(|e| panic!("move: {} {}", e.code, e.message));
    stop.store(true, Ordering::Relaxed);
    let last = w.await.expect("writer");
    assert!(moved.passes >= 2, "a whole copy, then changes: {moved:?}");
    assert!(last.len() > 10, "the writer wrote: {}", last.len());
    for ((ns, key), i) in &last {
        let got = kv(&*gs[1], json!([{"op": "get", "ns": ns, "key": key}]))
            .await
            .unwrap_or_else(|e| panic!("get {ns}/{key}: {e:?}"));
        assert_eq!(got[0]["value"], json!({"i": i}), "{ns}/{key}: {got:?}");
    }
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn aliased_kv_namespaces_and_locks_move_with_their_namespace() {
    use crate::rsm::planner::catalog::CatalogOp;
    let dir = scratch("alias");
    let gs = open_groups(&dir, 50).await;
    let g0: &dyn Rsm = &*gs[0];
    billing_workload(g0).await;
    // An app that never named a namespace: its KV namespace and its lock.
    kv(
        g0,
        json!([{"op": "put", "ns": "rates", "key": "eur", "value": {"r": 1.1}, "forever": true},
               {"op": "put", "ns": "queen-locks", "key": "invoice-run#0", "value": {"owner": "w1"}, "forever": true},
               {"op": "put", "ns": "queen-locks", "key": "other-run#0", "value": {"owner": "w2"}, "forever": true},
               {"op": "put", "ns": "audit-kv", "key": "a", "value": 1, "forever": true}]),
    )
    .await
    .expect("kv");
    for (kind, name) in [("kv", "rates"), ("lock", "invoice-run")] {
        g0.catalog_change(
            ctx(),
            CatalogOp::Alias {
                kind: kind.into(),
                name: name.into(),
                namespace: "billing".into(),
            },
        )
        .await
        .unwrap_or_else(|e| panic!("alias {kind}/{name}: {e}"));
    }
    let before = rows_of(&gs[0], "billing");
    mover::run(
        &groups_of(&gs, 0, 1),
        spec("m-a", "billing", 0, 1),
        MoveOptions::default(),
        &|_p| {},
    )
    .await
    .unwrap_or_else(|e| panic!("move: {} {}", e.code, e.message));
    assert_eq!(
        rows_of(&gs[1], "billing"),
        before,
        "every row arrived, aliased ones too"
    );
    let get = |g: usize, ns: &'static str, key: &'static str| {
        let g = gs[g].clone();
        async move { kv(&*g, json!([{"op": "get", "ns": ns, "key": key}])).await }
    };
    let here = get(1, "rates", "eur").await.expect("get at the owner");
    assert_eq!(here[0]["value"], json!({"r": 1.1}), "{here:?}");
    assert!(
        get(0, "rates", "eur").await.is_err(),
        "the old group refuses the aliased KV"
    );
    let lock = get(1, "queen-locks", "invoice-run#0")
        .await
        .expect("lock at the owner");
    assert_eq!(lock[0]["value"], json!({"owner": "w1"}), "{lock:?}");
    assert!(
        get(0, "queen-locks", "invoice-run#0").await.is_err(),
        "the old group refuses the aliased lock"
    );
    // What no alias names stays: another lock, another KV namespace.
    let other = get(0, "queen-locks", "other-run#0")
        .await
        .expect("other lock");
    assert_eq!(other[0]["value"], json!({"owner": "w2"}), "{other:?}");
    let audit = get(0, "audit-kv", "a").await.expect("audit");
    assert_eq!(audit[0]["value"], json!(1), "{audit:?}");
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

// ---------------------------------------------------------------------------
// The kept copy and the retention of the source (12-19)
// ---------------------------------------------------------------------------

/// The seconds `billing.kept` keeps its messages and their rows: long enough
/// for the move to end inside them, so they come due while the namespace is
/// Moved at the source. The pushes and the move end in about a second on a
/// Mac; 5 s leaves room for a loaded CI runner.
const KEPT_WINDOW_S: u64 = 5;

/// A move leaves the source its copy for the undo window (`keepUntil`, one
/// hour), Moved. On 12-19 (a local demo, 6 nodes in 2 sub-clusters) the
/// copy's messages reached their retention there an hour after the move: the
/// background retention scan planned their watermark without the guard,
/// apply's backstop refused it ("a watermark effect writes namespace
/// \"channel\" ..., which is Moved here"), and every node of the source
/// stopped on that entry, a restart included. Retention plans nothing for a
/// namespace that is not active here: the copy keeps its rows until the
/// move's cleanup drops them, and the source goes on applying.
///
/// `scan`: the background scanner (`QUEEN_RAFT_RETENTION_SCAN`, the default);
/// otherwise the walk on the planner thread.
async fn kept_copy_past_its_retention(tag: &str, scan: bool) {
    use crate::rsm::moving::OwnerState;
    use crate::rsm::replicator::Replicator;
    let dir = scratch(tag);
    let gs = open_groups_with(&dir, 50, &|b: &mut BatcherConfig| {
        short_rows(b);
        b.retention_scan = scan.then_some(crate::rsm::retention_scan::ScanConfig {
            per_s: 50_000,
            slice: 2_048,
        });
    })
    .await;
    let g0: &dyn Rsm = &*gs[0];
    configure_q(
        g0,
        "billing.kept",
        json!({"retentionEnabled": true, "retentionSeconds": KEPT_WINDOW_S,
               "dedupWindowSeconds": KEPT_WINDOW_S}),
    )
    .await;
    // A queue of another namespace, which stays at the source.
    let (s, b) = api(g0, "POST", "/api/v1/configure", json!({"queue": "other.q"})).await;
    assert!(s < 300, "configure other.q: {s} {b}");
    let pushed = Instant::now();
    push_frames(g0, "billing.kept", "p0", 10).await;
    let pid = pid_of(&gs[0], "billing.kept", "p0");
    mover::run(
        &groups_of(&gs, 0, 1),
        spec("m-kept", "billing", 0, 1),
        MoveOptions::default(),
        &|_p| {},
    )
    .await
    .unwrap_or_else(|e| panic!("move: {} {}", e.code, e.message));
    assert!(
        pushed.elapsed() < Duration::from_secs(KEPT_WINDOW_S),
        "the move ended {:?} after the pushes, past their retention: this test needs a longer \
         KEPT_WINDOW_S",
        pushed.elapsed()
    );
    let billing = NsKey::new(TENANT, "billing");
    let moved_here = |f: &RaftFacade| {
        let engine = f.engine_for_test();
        let state = engine.owners().applied_state(&billing);
        state
    };
    assert_eq!(
        moved_here(&gs[0]),
        Some(OwnerState::Moved),
        "the source keeps a copy"
    );
    let marks =
        |p: &crate::rsm::store::rows::PartitionRow| (p.log_start, p.txns_start, p.rows_start);
    let kept = part_row(&gs[0], pid);
    assert_eq!(
        marks(&kept),
        (0, 0, 0),
        "the kept copy before its retention: {kept:?}"
    );

    // The target, where the namespace is active, retires the messages once
    // they are due: their retention came while the source held its copy.
    let end = Instant::now() + Duration::from_secs(KEPT_WINDOW_S + 15);
    while part_row(&gs[1], pid).log_start == 0 {
        assert!(
            Instant::now() < end,
            "the target's retention: {:?}",
            part_row(&gs[1], pid)
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    // Twenty maintenance intervals more: the source judged its copy past due
    // many times over.
    tokio::time::sleep(Duration::from_secs(1)).await;

    let metrics = || gs[0].repl_for_test().metrics();
    let m = metrics();
    assert!(m.is_leader, "the source stopped applying: {m:?}");
    let ok = push(g0, json!([item("other.q", "p0", 1)]))
        .await
        .expect("the source takes a push of what stayed");
    assert_eq!(ok[0]["status"], "queued", "{ok:?}");
    let after = metrics();
    assert!(
        after.is_leader && after.applied_index > m.last_log_index,
        "the source goes on applying: {m:?}, then {after:?}"
    );
    let kept_now = part_row(&gs[0], pid);
    assert_eq!(
        marks(&kept_now),
        marks(&kept),
        "the kept copy took no watermark: {kept_now:?}"
    );
    assert_eq!(
        moved_here(&gs[0]),
        Some(OwnerState::Moved),
        "still in its keep window"
    );
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_kept_copy_past_its_retention_takes_no_watermark_from_the_scan() {
    kept_copy_past_its_retention("kept-scan", true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_kept_copy_past_its_retention_takes_no_watermark_from_the_walk() {
    kept_copy_past_its_retention("kept-walk", false).await;
}

/// The fire step takes its due timers from the store, where the guard judges
/// each one, and from the cycle's overlay: a timer scheduled earlier in the
/// same cycle, or in an entry still in flight. Those were not judged: a timer
/// due at once (`delayMs: 0`), scheduled in the cycle that froze its
/// namespace or just before it, fired into the frozen namespace, and apply's
/// backstop would stop the whole group on that entry. Planned as the batcher
/// plans a cycle (`plan_cycle_blocking`): its commands, then the fire step,
/// over one overlay; a timer of another namespace fires as before.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_timer_due_in_the_cycle_that_freezes_its_namespace_does_not_fire() {
    use crate::rsm::effect::Effect;
    use crate::rsm::moving::OwnerStates;
    use crate::rsm::planner::timers::{parse_timer_ops, TimerFireConfig, TimersCommand};
    use crate::rsm::planner::{Overlay, PlanConfig, Planner};
    use crate::rsm::state::Committed;
    use crate::rsm::store::TypedReads;
    let dir = scratch("fire-frozen");
    let gs = open_groups(&dir, 50).await;
    let g0: &dyn Rsm = &*gs[0];
    configure_q(g0, "billing.orders", json!({})).await;
    let (s, b) = api(g0, "POST", "/api/v1/configure", json!({"queue": "other.q"})).await;
    assert!(s < 300, "configure other.q: {s} {b}");
    let front = gs[0].dedup_front_for_test();
    let pins = Arc::new(HashMap::new());
    let fired = gs[0].with_store_for_test(|r| {
        let cfg = PlanConfig {
            place: group_place(0, TENANT_GROUPS, &pins),
            owners: Arc::new(OwnerStates::new()),
            ..PlanConfig::default()
        };
        let now = r.last_now_us()? + 1_000_000;
        let planner = Planner::new(Committed::new(r), now, cfg, &front, None);
        let mut ov = Overlay::new(r.next_pid()?, r.kv_version_next()?);
        let ops = parse_timer_ops(
            &[
                json!({"op": "schedule", "queue": "billing.orders", "timerKey": "now",
                       "delayMs": 0, "txn": "tm-billing", "payload": "aGk="}),
                json!({"op": "schedule", "queue": "other.q", "timerKey": "now",
                       "delayMs": 0, "txn": "tm-other", "payload": "aGk="}),
            ],
            None,
        )
        .expect("timer ops");
        planner
            .plan_timers(
                &mut ov,
                &TimersCommand {
                    request_id: [7; 16],
                    tenant: TENANT.into(),
                    ops,
                },
            )
            .expect("schedule");
        let freeze = MoveOp::Freeze {
            spec: MoveSpec {
                version: 2,
                ..spec("m-fire", "billing", 0, 1)
            },
            max_ms: 60_000,
        };
        planner
            .plan_move(&mut ov, TENANT, &freeze)
            .expect("the freeze");
        let (effects, _) = planner
            .plan_timer_fire(&mut ov, &TimerFireConfig::default())
            .expect("the fire step");
        Ok(effects)
    });
    let deleted: Vec<&str> = fired
        .iter()
        .filter_map(|e| match e {
            Effect::TimerDelete { queue, .. } => Some(queue.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(
        deleted,
        vec!["other.q"],
        "only the active namespace's timer fires: {fired:?}"
    );
    assert!(
        !fired.iter().any(
            |e| matches!(e, Effect::PartitionCreate { queue, .. } if queue == "billing.orders")
        ),
        "nothing is pushed into the frozen namespace: {fired:?}"
    );
    drop(front);
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// Regression for the Jepsen W32/W5/W18 I18 halt + serial-planner `cuts_entry`
/// + `skip_marker_of`:
/// 1. With `threads == 1` (`plan_commands_serial`), a `MoveOp::Take` raising
///    `kv_version_next` cuts the entry so a KV write in the same batch is
///    deferred rather than stamped with a mismatched KV version.
/// 2. Planning the deferred KV write in the very next cycle while `Take` is
///    still in flight (both `KEEP_OVERLAY` advancing and `KEEP_OVERLAY` off /
///    rebuilding) stamps `kv_version_base == raised`, and both entries apply
///    without tripping `I18`.
/// 3. `apply::skip_marker_of` on the `Take` entry advances `kv_version_base`
///    to the raised counter.
#[test]
fn take_raising_kv_version_pipelined_and_serial_apply_without_i18() {
    use crate::namespaces::GroupPlace;
    use crate::rsm::apply::{skip_marker_of, Applier, Committed as ApplyCommitted, NoNotify};
    use crate::rsm::batcher::{plan_cycle_blocking, Command, KeepCfg, PlannerState, Slot};
    use crate::rsm::dedup::DedupFront;
    use crate::rsm::planner::catalog::{CatalogCommand, CatalogOp};
    use crate::rsm::planner::kv::{KvCommand, KvExpiry, KvOp};
    use crate::rsm::planner::PlanConfig;
    use crate::rsm::tests::apply::{cfg as apply_cfg, seg_opts};
    use crate::rsm::tests::planner_harness as h;

    const RAISED: u64 = 50_000;
    let cell = h::Cell::new("take-i18");
    {
        use crate::rsm::store::{meta, Store, TypedWrites, Writes};
        let mut w = cell.node.store().write().expect("write");
        w.set_meta_u32(
            meta::CLUSTER_VERSION,
            u32::from(crate::rsm::effect::VERSION_10),
        )
        .expect("cluster version");
        w.commit().expect("commit");
    }
    let apply_one = |index: u64, entry: Arc<crate::rsm::entry::Entry>| {
        let (mut a, _) = Applier::open(
            cell.node.store(),
            &cell.node.seg_dir(),
            seg_opts(),
            apply_cfg(),
            Arc::new(NoNotify),
        )
        .expect("open applier");
        a.apply(&ApplyCommitted {
            index,
            term: 1,
            entry,
        })
        .expect("apply entry");
        a.durable_point().expect("durable point");
    };
    let front = Arc::new(DedupFront::disabled());
    let cfg = PlanConfig {
        place: GroupPlace {
            group: 1,
            tenant_groups: 1,
            pins: Default::default(),
        },
        cycle_cluster_version: Some(u32::from(crate::rsm::effect::VERSION_10)),
        ..PlanConfig::default()
    };

    // 1. Arrive so Take is accepted on group 1.
    let arrive = Command::Catalog(CatalogCommand {
        request_id: h::rid(1),
        tenant: TENANT.into(),
        op: CatalogOp::Move(MoveOp::Arrive {
            spec: spec("m-i18", "billing", 0, 1),
            aliases: Vec::new(),
        }),
    });
    let mut state = PlannerState::default();
    let keep = KeepCfg {
        enabled: true,
        epoch: 1,
        verify: true,
        reset_every: 0,
    };
    let out = plan_cycle_blocking(
        cell.node.store_arc(),
        &front,
        &mut state,
        keep,
        1,
        None,
        None,
        Vec::new(),
        vec![arrive],
        cfg.clone(),
        cell.now(),
        None,
        None,
        None,
        None,
        None,
    )
    .expect("plan arrive");
    let arrive_entry = out.entry.expect("arrive entry");
    apply_one(1, arrive_entry);

    // 2. Same batch on 1 planner thread (`plan_commands_serial`): Take raising
    //    KV version to RAISED, followed by a KV write. Take must cut the entry.
    let take_cmd = Command::Catalog(CatalogCommand {
        request_id: h::rid(2),
        tenant: TENANT.into(),
        op: CatalogOp::Move(MoveOp::Take {
            spec: spec("m-i18", "billing", 0, 1),
            kv_next: RAISED,
        }),
    });
    let kv_cmd = Command::Kv(KvCommand {
        request_id: h::rid(3),
        tenant: TENANT.into(),
        ops: vec![KvOp::Put {
            ns: "billing".into(),
            key: "k1".into(),
            value: b"v1".to_vec(),
            expiry: KvExpiry::Forever,
            expect: None,
            required: true,
            if_absent: false,
        }],
    });
    let out1 = plan_cycle_blocking(
        cell.node.store_arc(),
        &front,
        &mut state,
        keep,
        1,
        None,
        None,
        Vec::new(),
        vec![take_cmd, kv_cmd],
        cfg.clone(),
        cell.now(),
        None,
        None,
        None,
        None,
        None,
    )
    .expect("plan take + deferred kv");
    let take_entry = out1.entry.expect("take entry");
    take_entry.validate().expect("take entry validates");
    assert_eq!(
        skip_marker_of(&take_entry).kv_version_base,
        RAISED,
        "skip_marker_of must include CountersRaise"
    );
    let deferred = match out1.slots.into_iter().nth(1).expect("second slot") {
        Slot::Deferred(cmd) => *cmd,
        _ => panic!("KV put after Take must be deferred on 1-thread serial path"),
    };

    // 3. Plan the deferred KV put while Take is STILL IN FLIGHT (index 2 not
    //    applied yet): `keep.verify = true` exercises BOTH `KeptOverlay::advance`
    //    and `KeptOverlay::rebuild` and asserts they agree.
    let out2 = plan_cycle_blocking(
        cell.node.store_arc(),
        &front,
        &mut state,
        keep,
        1,
        None,
        None,
        vec![(2, take_entry.clone())],
        vec![deferred],
        cfg,
        cell.now(),
        None,
        None,
        None,
        None,
        None,
    )
    .expect("plan pipelined kv");
    assert!(
        state.stats.mismatches.is_empty(),
        "kept vs rebuild must match: {:?}",
        state.stats.mismatches
    );
    let kv_entry = out2.entry.expect("kv entry");
    assert_eq!(
        kv_entry.kv_version_base, RAISED,
        "pipelined entry after Take must start at raised kv_version_base"
    );

    // 4. Apply both entries in order: no I18 failure.
    apply_one(2, take_entry);
    apply_one(3, kv_entry);
}

/// A queue relabel or new alias moves rows from `old_ns` to `new_ns`. While a
/// prepared cross-step is open on `old_ns`, both must wait (`unavailable`) so
/// `new_ns` cannot freeze with zero open parts and take that step's finish into
/// a frozen namespace. And a new alias cannot target a frozen namespace.
#[test]
fn relabel_and_alias_wait_for_open_cross_steps_and_respect_freeze() {
    use crate::namespaces::{GroupPlace, ALIAS_KV, ALIAS_LOCK};
    use crate::rsm::apply::{Applier, Committed as ApplyCommitted, NoNotify};
    use crate::rsm::dedup::DedupFront;
    use crate::rsm::effect::{Effect, QueueConfig};
    use crate::rsm::moving::OwnerStates;
    use crate::rsm::planner::catalog::{CatalogCommand, CatalogOp};
    use crate::rsm::planner::kv::{KvExpiry, KvOp};
    use crate::rsm::planner::{EffectsCommand, Overlay, Plan, PlanConfig, Planner};
    use crate::rsm::state::Committed;
    use crate::rsm::store::{Store, TypedReads};
    use crate::rsm::tests::apply::{cfg as apply_cfg, seg_opts};
    use crate::rsm::tests::planner_harness as h;

    let cell = h::Cell::new("relabel-alias-open-step");
    let owners = Arc::new(OwnerStates::new());
    let cfg = PlanConfig {
        place: GroupPlace {
            group: 0,
            tenant_groups: 1,
            pins: Default::default(),
        },
        owners: owners.clone(),
        cycle_cluster_version: Some(u32::from(crate::rsm::effect::VERSION_10)),
        ..PlanConfig::default()
    };
    let front = DedupFront::disabled();

    // Create queue `orders` in the default namespace `""`.
    let q_cfg = QueueConfig {
        namespace: None,
        ..h::qcfg()
    };
    let make_q = EffectsCommand {
        request_id: h::rid(1),
        tenant: TENANT.into(),
        effects: vec![Effect::QueueUpsert {
            tenant: TENANT.into(),
            queue: "orders".into(),
            cfg: q_cfg.clone(),
        }],
    };
    let e1 = cell
        .node
        .store()
        .read(|r| {
            let mut ov = Overlay::new(r.next_pid()?, r.kv_version_next()?);
            ov.mark_cycle_start();
            let p = Planner::new(Committed::new(r), cell.now(), cfg.clone(), &front, None);
            let Plan::Logged { effects, outcome } =
                p.plan_effects(&mut ov, &make_q).expect("make q")
            else {
                panic!("expected logged");
            };
            let mut e =
                crate::rsm::entry::Entry::new(cell.now(), ov.cycle_pid_base(), ov.cycle_kv_base());
            e.add_command(make_q.request_id, outcome, effects)
                .expect("add");
            Ok(e)
        })
        .expect("plan make_q");
    {
        let (mut a, _) = Applier::open(
            cell.node.store(),
            &cell.node.seg_dir(),
            seg_opts(),
            apply_cfg(),
            Arc::new(NoNotify),
        )
        .expect("open applier");
        a.apply(&ApplyCommitted {
            index: 1,
            term: 1,
            entry: Arc::new(e1),
        })
        .expect("apply make_q");
        a.durable_point().expect("durable point");
    }

    // Prepare a cross-step touching both default-namespace KV (`""`) and KV
    // namespace `"legacy"`, so `o/""` and `o/"legacy"` are both open.
    let mut part = h::txn(2);
    part.tenant = TENANT.into();
    part.kv = vec![
        KvOp::Put {
            ns: "".into(),
            key: "d".into(),
            value: b"0".to_vec(),
            expiry: KvExpiry::Forever,
            expect: None,
            required: true,
            if_absent: false,
        },
        KvOp::Put {
            ns: "legacy".into(),
            key: "k".into(),
            value: b"1".to_vec(),
            expiry: KvExpiry::Forever,
            expect: None,
            required: true,
            if_absent: false,
        },
    ];
    let cmd_bytes = postcard::to_allocvec(&part).expect("encode part");

    cell.node
        .store()
        .read(|r| {
            let now = cell.now();
            let mut ov = Overlay::new(r.next_pid()?, r.kv_version_next()?);
            ov.mark_cycle_start();
            let p = Planner::new(Committed::new(r), now, cfg.clone(), &front, None);

            // Prepare step `s1` on default namespace `""`.
            let prep = CatalogCommand {
                request_id: h::rid(3),
                tenant: TENANT.into(),
                op: CatalogOp::CrossPrepare {
                    step: "s1".into(),
                    body: "{}".into(),
                    cmd: cmd_bytes.clone(),
                    deadline_us: now + 30_000_000,
                    groups: vec![0, 1],
                    decider: None,
                },
            };
            assert!(
                matches!(p.plan_catalog(&mut ov, &prep), Ok(Plan::Logged { .. })),
                "prepare must succeed"
            );

            // Relabeling `orders` from `""` -> `"billing"` must wait.
            let relabel = EffectsCommand {
                request_id: h::rid(4),
                tenant: TENANT.into(),
                effects: vec![Effect::QueueUpsert {
                    tenant: TENANT.into(),
                    queue: "orders".into(),
                    cfg: QueueConfig {
                        namespace: Some("billing".into()),
                        ..q_cfg.clone()
                    },
                }],
            };
            let err = p
                .plan_effects(&mut ov, &relabel)
                .expect_err("relabel must refuse while cross-step is open on old_ns");
            assert_eq!(err.code, "unavailable");
            assert!(err.retryable);

            // Creating a KV alias `legacy -> billing` or lock alias `inv -> billing` must wait.
            for (rid, kind, name) in [(5, ALIAS_KV, "legacy"), (6, ALIAS_LOCK, "inv")] {
                let alias = CatalogCommand {
                    request_id: h::rid(rid),
                    tenant: TENANT.into(),
                    op: CatalogOp::Alias {
                        kind: kind.into(),
                        name: name.into(),
                        namespace: "billing".into(),
                    },
                };
                let err = p
                    .plan_catalog(&mut ov, &alias)
                    .expect_err("alias must refuse while cross-step is open on old_ns");
                assert_eq!(err.code, "unavailable");
                assert!(err.retryable);
            }

            // Finish the cross-step (abort): open_parts drops back to 0.
            let fin = CatalogCommand {
                request_id: h::rid(7),
                tenant: TENANT.into(),
                op: CatalogOp::CrossFinish {
                    step: "s1".into(),
                    commit: false,
                    cmd: Vec::new(),
                },
            };
            assert!(
                matches!(p.plan_catalog(&mut ov, &fin), Ok(Plan::Logged { .. })),
                "finish must succeed"
            );

            // Now relabeling `orders` -> `"billing"` succeeds.
            assert!(
                matches!(p.plan_effects(&mut ov, &relabel), Ok(Plan::Logged { .. })),
                "relabel succeeds once open_parts is 0"
            );

            // Freeze `"billing"`: adding an alias targeting `"billing"` must be refused.
            let freeze = MoveOp::Freeze {
                spec: MoveSpec {
                    version: 2,
                    ..spec("m-alias", "billing", 0, 1)
                },
                max_ms: 60_000,
            };
            p.plan_move(&mut ov, TENANT, &freeze).expect("freeze");
            let alias_frozen = CatalogCommand {
                request_id: h::rid(8),
                tenant: TENANT.into(),
                op: CatalogOp::Alias {
                    kind: ALIAS_KV.into(),
                    name: "legacy".into(),
                    namespace: "billing".into(),
                },
            };
            let err = p
                .plan_catalog(&mut ov, &alias_frozen)
                .expect_err("alias into frozen namespace must refuse");
            assert_eq!(err.code, "unavailable");
            assert!(err.retryable);
            Ok(())
        })
        .expect("read");
}

#[test]
fn cut_row_clamps_retained_bytes_counter_at_zero() {
    use crate::rsm::moving::Cut;
    use crate::rsm::store::{keys, rows, Keyspace, Store, TypedWrites, Writes};
    use crate::rsm::tests::planner_harness as h;

    let cell = h::Cell::new("cut-clamp");
    let pid = 1u64;
    let mut w = cell.node.store().write().expect("write");
    w.create_partition(
        pid,
        &rows::PartitionRow {
            tenant: TENANT.into(),
            queue: "q".into(),
            partition: "0".into(),
            last_offset: 9,
            log_start: 0,
            txns_start: 10,
            rows_start: 10,
            unrowed_bytes: 1_000,
            uuid: [0; 16],
            created_at_us: 1,
            last_created_at_us: 1,
            last_write_at_us: 1,
            oldest_live_at_us: None,
        },
    )
    .expect("create partition");
    w.commit().expect("commit");

    let key = keys::counter_partition(pid, keys::Counter::RetainedBytes);
    let cut = cell
        .node
        .store()
        .read(|r| Cut::new(r, &[(pid, 10)]))
        .expect("cut");
    // Even if the stored counter drifted below `unrowed_bytes`, the cut clamps
    // at 0 instead of writing a negative byte count.
    let small = rows::i64_encode(400);
    let out = cut.row(Keyspace::Counters, &key, &small);
    assert_eq!(rows::i64_decode(&out).expect("decode"), 0);
}

/// Regression for Jepsen `txnelle`: a queue configured into a namespace while
/// that namespace lives at home (group 0) has no `q/<queue>` catalog row yet.
/// When the namespace moves away from home and `MoveOp::Cleanup` deletes its
/// kept `Keyspace::Queues` rows on home, `plan_give_away` must have persisted
/// `q/<queue>` in `queen-catalog` so a freshly-loaded router keeps routing
/// pushes, transactions, and fetches to the new owner instead of silently
/// creating a duplicate queue in the default namespace on home.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_queue_configured_at_home_keeps_its_catalog_row_after_move_and_cleanup() {
    use crate::rsm::facade::groups::GroupRouter;
    use crate::rsm::facade::TxnReq;

    let dir = scratch("home-queue-catalog");
    let gs = open_groups(&dir, 50).await;
    let make_router = |gs: &[Arc<RaftFacade>]| -> GroupRouter {
        let handles: Vec<Arc<dyn Rsm>> = gs.iter().map(|g| g.clone() as Arc<dyn Rsm>).collect();
        GroupRouter::with_namespaces(handles, TENANT_GROUPS, HashMap::new())
    };

    let r1 = make_router(&gs);
    // Configure `orders` into `jns2` while `jns2` still lives on home (group 0).
    let (s, b) = api(
        &r1,
        "POST",
        "/api/v1/configure",
        json!({"queue": "orders", "namespace": "jns2"}),
    )
    .await;
    assert_eq!(s, 200, "configure at home: {s} {b}");
    push(
        &r1,
        json!([item("orders", "m0", 1), item("orders", "m0", 2)]),
    )
    .await
    .expect("push at home");

    // Move `jns2` from home (0) -> 1.
    let mg = MoveGroups {
        source: gs[0].clone(),
        target: gs[1].clone(),
        home: gs[0].clone(),
    };
    let sp = spec("m-home-q", "jns2", 0, 1);
    mover::run(&mg, sp.clone(), MoveOptions::default(), &|_| {})
        .await
        .expect("move jns2 0 -> 1");

    // `q/orders` must now exist on home (group 0) naming `jns2`.
    let q_row = kv(
        &*gs[0],
        json!([{"op": "get", "ns": crate::namespaces::CATALOG_KV_NS, "key": "q/orders"}]),
    )
    .await
    .expect("read q/orders");
    assert_eq!(q_row[0]["found"], true, "q/orders missing: {q_row:?}");
    assert_eq!(q_row[0]["value"]["namespace"], "jns2", "{q_row:?}");

    // Re-configuring `orders` while the kept copy still sits on home must not
    // fail with `namespace_has_data`.
    let (s, b) = api(
        &r1,
        "POST",
        "/api/v1/configure",
        json!({"queue": "orders", "namespace": "jns2"}),
    )
    .await;
    assert_eq!(s, 200, "re-configure during keep: {s} {b}");

    // Clean up the kept copy on home (deletes `Keyspace::Queues("orders")` on group 0).
    let cleaned = mover::cleanup(&*gs[0], &sp, 1000)
        .await
        .expect("cleanup kept copy on home");
    assert!(cleaned, "cleanup must finish");

    // A brand-new router (simulating `CATALOG_TTL` refresh after cleanup) must
    // still route pushes and transactions on `orders` to group 1, never making
    // a duplicate `orders` in `""` on group 0.
    let r2 = make_router(&gs);
    push(&r2, json!([item("orders", "m0", 3)]))
        .await
        .expect("push after cleanup");
    let txn = r2
        .transaction(
            ctx(),
            TxnReq {
                raw: json!({
                    "operations": [{
                        "type": "push",
                        "items": [item("orders", "m0", 4)],
                    }],
                    "kv": [
                        {"op": "put", "ns": "core", "key": "k0", "value": 42, "ttlSeconds": 600},
                    ],
                })
                .to_string()
                .into_bytes(),
            },
        )
        .await
        .expect("cross-txn after cleanup");
    assert!(txn.committed, "txn must commit: {}", txn.body);

    // Home (group 0) must still hold NO `orders` queue.
    let home_has_orders = gs[0].with_store_for_test(|r| {
        use crate::rsm::store::TypedReads;
        Ok(r.queue(TENANT, "orders")?.is_some())
    });
    assert!(
        !home_has_orders,
        "home must not create a duplicate `orders` queue after cleanup"
    );

    // Fetching `orders/m0` through the fresh router returns all 4 records at offsets 0..=3.
    let (s, fetched) = api(
        &r2,
        "POST",
        "/api/v1/fetch",
        json!({"entries": [{"queue": "orders", "partition": "m0", "offset": 0}]}),
    )
    .await;
    assert_eq!(s, 200, "fetch: {s} {fetched}");
    let recs = fetched["entries"][0]["records"]
        .as_array()
        .expect("records");
    let ns: Vec<u64> = recs
        .iter()
        .map(|r| r["payload"]["n"].as_u64().unwrap())
        .collect();
    assert_eq!(
        ns,
        vec![1, 2, 3, 4],
        "all 4 messages must survive: {recs:?}"
    );

    // Move `jns2` back home (1 -> 0) and relabel `orders` to the default
    // namespace `""`: `q/orders` must be removed atomically so a later move of
    // `jns2` does not misroute `orders`.
    let mg_back = MoveGroups {
        source: gs[1].clone(),
        target: gs[0].clone(),
        home: gs[0].clone(),
    };
    mover::run(
        &mg_back,
        spec("m-home-back", "jns2", 1, 0),
        MoveOptions::default(),
        &|_| {},
    )
    .await
    .expect("move jns2 1 -> 0");
    let (s, b) = api(
        &r2,
        "POST",
        "/api/v1/configure",
        json!({"queue": "orders", "namespace": ""}),
    )
    .await;
    assert_eq!(s, 200, "relabel to default on home: {s} {b}");
    let q_after = kv(
        &*gs[0],
        json!([{"op": "get", "ns": crate::namespaces::CATALOG_KV_NS, "key": "q/orders"}]),
    )
    .await
    .expect("read q/orders after relabel");
    assert_eq!(
        q_after[0]["found"], false,
        "relabeling to default namespace must remove stale q/orders: {q_after:?}"
    );

    drop((r1, r2, mg, mg_back));
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// Regression for Jepsen `pipeline` (apply backstop halt on arriving copy):
/// `Overlay::fold_effect` must fold `Effect::ImportRows` (queues, partitions,
/// groups, KV) and `KeptOverlay::unfold_catalog` must take them back out on
/// landing, so a push or admin `Effects` write planned in the same cycle or in
/// a pipelined cycle while `MoveOp::Import` is in flight sees the arriving
/// queue's namespace (`jns2`) and is refused by the guard instead of tripping
/// apply's backstop.
#[test]
fn import_rows_in_flight_is_seen_by_the_guard_and_matches_kept_overlay_rebuild() {
    use crate::namespaces::GroupPlace;
    use crate::rsm::apply::{Applier, Committed as ApplyCommitted, NoNotify};
    use crate::rsm::batcher::{plan_cycle_blocking, Command, KeepCfg, PlannerState, Slot};
    use crate::rsm::dedup::DedupFront;
    use crate::rsm::effect::{Effect, GroupMeta, QueueConfig, SubscriptionMode};
    use crate::rsm::moving::{OwnerStates, WireRow};
    use crate::rsm::planner::catalog::{CatalogCommand, CatalogOp};
    use crate::rsm::planner::kept::KeptOverlay;
    use crate::rsm::planner::{EffectsCommand, PlanConfig, PushCommand, PushItem};
    use crate::rsm::store::{keys, meta, rows, Keyspace, Store, TypedWrites, Writes};
    use crate::rsm::tests::apply::{cfg as apply_cfg, seg_opts};
    use crate::rsm::tests::planner_harness as h;

    let cell = h::Cell::new("import-overlay");
    {
        let mut w = cell.node.store().write().expect("write");
        w.set_meta_u32(
            meta::CLUSTER_VERSION,
            u32::from(crate::rsm::effect::VERSION_10),
        )
        .expect("cluster version");
        // Seed `ns/jns2 -> group 1 (v2)` on home (group 0) as left after an
        // earlier move `0 -> 1` and cleanup, before `undo` (`1 -> 0`) arrives.
        let owner_val = serde_json::to_vec(&crate::rsm::moving::OwnerRow::active(1, 2).to_json())
            .expect("owner json");
        w.put_kv(
            TENANT,
            crate::namespaces::CATALOG_KV_NS,
            &crate::namespaces::namespace_key("jns2"),
            &rows::KvRow {
                value: owner_val,
                version: 1,
                expires_at_us: None,
                created_at_us: 1,
                updated_at_us: 1,
            },
        )
        .expect("seed ns/jns2");
        w.set_meta_u64(meta::KV_VERSION_NEXT, 2).expect("kv next");
        w.commit().expect("commit");
    }
    let owners = Arc::new(OwnerStates::new());
    let front = Arc::new(DedupFront::disabled());
    let mut state = PlannerState::default();
    let cfg = PlanConfig {
        place: GroupPlace {
            group: 0,
            tenant_groups: 1,
            pins: Arc::new(HashMap::new()),
        },
        owners: owners.clone(),
        cycle_cluster_version: Some(u32::from(crate::rsm::effect::VERSION_10)),
        ..PlanConfig::default()
    };
    let keep = KeepCfg {
        enabled: true,
        epoch: 1,
        verify: true,
        reset_every: 0,
    };
    let sp = MoveSpec {
        id: "m-pipe".into(),
        tenant: TENANT.into(),
        namespace: "jns2".into(),
        from: 1,
        to: 0,
        version: 3,
    };
    let qcfg = QueueConfig {
        namespace: Some("jns2".into()),
        ..h::qcfg()
    };
    let part = rows::PartitionRow {
        tenant: TENANT.into(),
        queue: "jepsen-1".into(),
        partition: "o0".into(),
        last_offset: -1,
        log_start: 0,
        txns_start: 0,
        rows_start: 0,
        unrowed_bytes: 0,
        uuid: [3; 16],
        created_at_us: 100,
        last_created_at_us: 99,
        last_write_at_us: 100,
        oldest_live_at_us: None,
    };
    let imported_pid = (1u64 << 40) | 7;
    let import_cmd = Command::Catalog(CatalogCommand {
        request_id: h::rid(2),
        tenant: TENANT.into(),
        op: CatalogOp::Move(MoveOp::Import {
            spec: sp.clone(),
            rows: vec![
                WireRow {
                    ks: Keyspace::Queues.slot() as u8,
                    key: keys::queues(TENANT, "jepsen-1"),
                    value: Some(serde_bytes::ByteBuf::from(rows::queue_encode(&qcfg))),
                },
                WireRow {
                    ks: Keyspace::Partitions.slot() as u8,
                    key: keys::pid_key(imported_pid).to_vec(),
                    value: Some(serde_bytes::ByteBuf::from(rows::partition_encode(&part))),
                },
            ],
            appends: Vec::new(),
        }),
    });
    let group_meta = || GroupMeta {
        id: [0; 16],
        partition_name: String::new(),
        namespace: String::new(),
        task: String::new(),
        mode: SubscriptionMode::All,
        subscription_timestamp_us: 0,
        conflation: false,
        seeded: false,
        registered_at_us: 0,
    };
    let admin_group_upsert = |id: u8| {
        Command::Effects(EffectsCommand {
            request_id: h::rid(u64::from(id)),
            tenant: TENANT.into(),
            effects: vec![Effect::GroupUpsert {
                tenant: TENANT.into(),
                queue: "jepsen-1".into(),
                group: "w5".into(),
                meta: group_meta(),
            }],
        })
    };
    let implicit_push = |id: u8| {
        Command::Push(PushCommand {
            request_id: h::rid(u64::from(id)),
            tenant: TENANT.into(),
            queue: "jepsen-1".into(),
            partition: "o0".into(),
            items: vec![PushItem {
                hash: [id; 16],
                frame: bytes::Bytes::from_static(b"hello"),
            }],
            create_cfg: QueueConfig {
                namespace: None,
                ..h::qcfg()
            },
            links: Default::default(),
        })
    };

    // Cycle 1: Arrive `jns2` + Import `Queues("jepsen-1", ns="jns2")` + same-cycle
    // admin GroupUpsert + same-cycle Push to `jepsen-1`. Both client writes MUST
    // be refused with WRONG_GROUP (never logged after ImportRows).
    let arrive_cmd = Command::Catalog(CatalogCommand {
        request_id: h::rid(1),
        tenant: TENANT.into(),
        op: CatalogOp::Move(MoveOp::Arrive {
            spec: sp.clone(),
            aliases: Vec::new(),
        }),
    });
    let out1 = plan_cycle_blocking(
        cell.node.store_arc(),
        &front,
        &mut state,
        keep,
        1,
        None,
        None,
        Vec::new(),
        vec![
            arrive_cmd,
            import_cmd,
            admin_group_upsert(3),
            implicit_push(4),
        ],
        cfg.clone(),
        1_000_000,
        None,
        None,
        None,
        None,
        None,
    )
    .expect("cycle 1");
    assert!(matches!(out1.slots[0], Slot::Logged(_)), "arrive logged");
    assert!(matches!(out1.slots[1], Slot::Logged(_)), "import logged");
    for (idx, name) in [(2, "same-cycle GroupUpsert"), (3, "same-cycle Push")] {
        match &out1.slots[idx] {
            Slot::Immediate(crate::rsm::batcher::Reply::Refused(r)) => {
                assert!(
                    r.code == WRONG_GROUP || r.code == "unavailable",
                    "{name} expected wrong_group/unavailable: {r:?}"
                );
            }
            _ => panic!("{name} must be refused"),
        }
    }
    let e1 = out1.entry.expect("entry 1");

    // Cycle 2: while entry 1 (carrying ImportRows) is STILL in flight (not yet
    // applied), another admin write and push to `jepsen-1` must STILL be refused.
    let out2 = plan_cycle_blocking(
        cell.node.store_arc(),
        &front,
        &mut state,
        keep,
        1,
        None,
        None,
        vec![(1, e1.clone())],
        vec![admin_group_upsert(5), implicit_push(6)],
        cfg.clone(),
        1_100_000,
        None,
        None,
        None,
        None,
        None,
    )
    .expect("cycle 2");
    assert!(
        out2.entry.is_none(),
        "no client write may log while arriving"
    );
    for (idx, name) in [(0, "pipelined GroupUpsert"), (1, "pipelined Push")] {
        match &out2.slots[idx] {
            Slot::Immediate(crate::rsm::batcher::Reply::Refused(r)) => {
                assert!(
                    r.code == WRONG_GROUP || r.code == "unavailable",
                    "{name} expected wrong_group/unavailable: {r:?}"
                );
            }
            _ => panic!("{name} must be refused"),
        }
    }
    assert!(
        state.stats.mismatches.is_empty(),
        "kept overlay must match rebuild while ImportRows is in flight: {:?}",
        state.stats.mismatches
    );

    // Apply entry 1 and verify KeptOverlay cleanly unfolds ImportRows on landing.
    let before_hits = crate::rsm::moving::backstop_hits();
    let (mut applier, _) = Applier::open(
        cell.node.store(),
        &cell.node.seg_dir(),
        seg_opts(),
        apply_cfg(),
        Arc::new(NoNotify),
    )
    .expect("open applier");
    applier
        .apply(&ApplyCommitted {
            index: 1,
            term: 1,
            entry: e1.clone(),
        })
        .expect("apply entry 1 cleanly");
    applier.durable_point().expect("durable point");
    assert_eq!(
        crate::rsm::moving::backstop_hits(),
        before_hits,
        "apply backstop must not fire"
    );

    // Advance kept overlay past entry 1 and compare against a clean rebuild.
    let (base_pid, base_kv) = cell
        .node
        .store()
        .read(|r| {
            use crate::rsm::store::TypedReads;
            Ok((r.next_pid()?, r.kv_version_next()?))
        })
        .expect("bases");
    let folded = vec![(1u64, e1)];
    let mut kept = KeptOverlay::rebuild(&folded, 0, base_pid, base_kv);
    kept = kept
        .advance(&folded, 1, base_pid, base_kv)
        .expect("unfold landed ImportRows");
    let rebuilt = KeptOverlay::rebuild(&folded, 1, base_pid, base_kv);
    assert_eq!(
        kept.diff(&rebuilt),
        None,
        "unfold_catalog of ImportRows must match fresh rebuild"
    );
}

/// A move's import whose records do not follow what their partition holds in
/// the target is refused before it writes, and the group applies on. Until
/// 2026-12-21 the planner put an import's appends in the entry unchecked:
/// one whose partition row had not arrived stopped every node of the target
/// group on apply (Jepsen mv-locks-part, 2026-12-20: entry 1589, "Append: no
/// partition row for pid 1099511627777", sub-cluster 0 down until a person
/// skipped it). An import sent again adds nothing; one with a gap is refused.
#[test]
fn an_import_out_of_order_is_refused_and_the_group_applies_on() {
    use crate::namespaces::GroupPlace;
    use crate::rsm::apply::{Applier, Committed as ApplyCommitted, NoNotify};
    use crate::rsm::batcher::{plan_cycle_blocking, Command, KeepCfg, PlannerState, Reply, Slot};
    use crate::rsm::dedup::DedupFront;
    use crate::rsm::effect::{Effect, QueueConfig};
    use crate::rsm::moving::{ImportAppend, OwnerStates, WireRow};
    use crate::rsm::planner::catalog::{CatalogCommand, CatalogOp};
    use crate::rsm::planner::moving::MOVE_IMPORT_GAP;
    use crate::rsm::planner::PlanConfig;
    use crate::rsm::store::{keys, meta, rows, Keyspace, Store, TypedReads, TypedWrites, Writes};
    use crate::rsm::tests::apply::{cfg as apply_cfg, seg_opts};
    use crate::rsm::tests::planner_harness as h;

    // Two records the way a source holds them: a push's append.
    let src = h::Cell::new("import-gap-src");
    let pushed = src
        .plan_entry(&[h::push(1, "jepsen-1", "o0", &["m1", "m2"])], None)
        .expect("the source's push");
    let (count, created_at_us, hashes, blob) = pushed
        .effects
        .iter()
        .find_map(|e| match e {
            Effect::Append {
                count,
                created_at_us,
                hashes,
                blob,
                ..
            } => Some((*count, *created_at_us, hashes.clone(), blob.clone())),
            _ => None,
        })
        .expect("an append");
    assert_eq!(count, 2);

    let cell = h::Cell::new("import-gap");
    {
        let mut w = cell.node.store().write().expect("write");
        w.set_meta_u32(
            meta::CLUSTER_VERSION,
            u32::from(crate::rsm::effect::VERSION_10),
        )
        .expect("cluster version");
        let owner_val = serde_json::to_vec(&crate::rsm::moving::OwnerRow::active(1, 2).to_json())
            .expect("owner json");
        w.put_kv(
            TENANT,
            crate::namespaces::CATALOG_KV_NS,
            &crate::namespaces::namespace_key("jns2"),
            &rows::KvRow {
                value: owner_val,
                version: 1,
                expires_at_us: None,
                created_at_us: 1,
                updated_at_us: 1,
            },
        )
        .expect("seed ns/jns2");
        w.set_meta_u64(meta::KV_VERSION_NEXT, 2).expect("kv next");
        w.commit().expect("commit");
    }
    let front = Arc::new(DedupFront::disabled());
    let mut state = PlannerState::default();
    let cfg = PlanConfig {
        place: GroupPlace {
            group: 0,
            tenant_groups: 1,
            pins: Arc::new(HashMap::new()),
        },
        owners: Arc::new(OwnerStates::new()),
        cycle_cluster_version: Some(u32::from(crate::rsm::effect::VERSION_10)),
        ..PlanConfig::default()
    };
    let keep = KeepCfg {
        enabled: true,
        epoch: 1,
        verify: true,
        reset_every: 0,
    };
    let sp = MoveSpec {
        id: "m-gap".into(),
        tenant: TENANT.into(),
        namespace: "jns2".into(),
        from: 1,
        to: 0,
        version: 3,
    };
    let pid = (1u64 << 40) | 7;
    let records = |base: u64| ImportAppend {
        pid,
        bucket: crate::rsm::planner::bucket_of(TENANT, "jepsen-1", "o0"),
        base_offset: base,
        count,
        created_at_us,
        hashes: hashes.clone(),
        blob: blob.clone(),
    };
    let import = |id: u64, rows: Vec<WireRow>, appends: Vec<ImportAppend>| {
        Command::Catalog(CatalogCommand {
            request_id: h::rid(id),
            tenant: TENANT.into(),
            op: CatalogOp::Move(MoveOp::Import {
                spec: sp.clone(),
                rows,
                appends,
            }),
        })
    };
    let qcfg = QueueConfig {
        namespace: Some("jns2".into()),
        ..h::qcfg()
    };
    let part = rows::PartitionRow {
        tenant: TENANT.into(),
        queue: "jepsen-1".into(),
        partition: "o0".into(),
        last_offset: -1,
        log_start: 0,
        txns_start: 0,
        rows_start: 0,
        unrowed_bytes: 0,
        uuid: [3; 16],
        created_at_us: 100,
        last_created_at_us: 99,
        last_write_at_us: 100,
        oldest_live_at_us: None,
    };
    let first_rows = vec![
        WireRow {
            ks: Keyspace::Queues.slot() as u8,
            key: keys::queues(TENANT, "jepsen-1"),
            value: Some(serde_bytes::ByteBuf::from(rows::queue_encode(&qcfg))),
        },
        WireRow {
            ks: Keyspace::Partitions.slot() as u8,
            key: keys::pid_key(pid).to_vec(),
            value: Some(serde_bytes::ByteBuf::from(rows::partition_encode(&part))),
        },
    ];

    // One cycle, planned over committed state and applied (as a node does
    // once it commits): its slots, and whether it logged an entry.
    let mut index = 0u64;
    let mut wall = 1_000_000i64;
    let mut cycle = |state: &mut PlannerState, cmds: Vec<Command>| -> (Vec<Slot>, bool) {
        wall += 100_000;
        let out = plan_cycle_blocking(
            cell.node.store_arc(),
            &front,
            state,
            keep,
            1,
            None,
            None,
            Vec::new(),
            cmds,
            cfg.clone(),
            wall,
            None,
            None,
            None,
            None,
            None,
        )
        .expect("cycle");
        let logged = out.entry.is_some();
        if let Some(entry) = out.entry {
            index += 1;
            let (mut a, _) = Applier::open(
                cell.node.store(),
                &cell.node.seg_dir(),
                seg_opts(),
                apply_cfg(),
                Arc::new(NoNotify),
            )
            .expect("open applier");
            a.apply(&ApplyCommitted {
                index,
                term: 1,
                entry,
            })
            .expect("every logged entry applies");
            a.durable_point().expect("durable point");
        }
        (out.slots, logged)
    };
    let refused = |slot: &Slot| match slot {
        Slot::Immediate(Reply::Refused(r)) => Some(r.code.clone()),
        _ => None,
    };

    // The namespace arrives; an import of records whose partition row never
    // came is refused, and nothing of it is written.
    let arrive = Command::Catalog(CatalogCommand {
        request_id: h::rid(1),
        tenant: TENANT.into(),
        op: CatalogOp::Move(MoveOp::Arrive {
            spec: sp.clone(),
            aliases: Vec::new(),
        }),
    });
    let (slots, logged) = cycle(
        &mut state,
        vec![arrive, import(2, Vec::new(), vec![records(0)])],
    );
    assert!(logged, "the arrival is logged");
    assert!(matches!(slots[0], Slot::Logged(_)), "arrive logged");
    assert_eq!(
        refused(&slots[1]).as_deref(),
        Some(MOVE_IMPORT_GAP),
        "records without their partition row are refused"
    );
    let has_row = |pid: u64| {
        cell.node
            .store()
            .read(|r| r.partition(pid))
            .expect("read")
            .map(|p| p.last_offset)
    };
    assert_eq!(
        has_row(pid),
        None,
        "nothing of the refused import was written"
    );

    // The partition's first records with its row: imported.
    let (slots, logged) = cycle(
        &mut state,
        vec![import(3, first_rows.clone(), vec![records(0)])],
    );
    assert!(
        logged && matches!(slots[0], Slot::Logged(_)),
        "the first chunk is imported"
    );
    assert_eq!(has_row(pid), Some(1));

    // The same records sent again (a driver's call answered too late): they
    // are there already, so the import adds nothing.
    let (slots, logged) = cycle(&mut state, vec![import(4, Vec::new(), vec![records(0)])]);
    assert!(
        !logged,
        "an import sent again writes nothing: {:?}",
        refused(&slots[0])
    );
    assert_eq!(refused(&slots[0]), None, "and is not refused");
    assert_eq!(has_row(pid), Some(1));

    // Records past a gap: refused.
    let (slots, logged) = cycle(&mut state, vec![import(5, Vec::new(), vec![records(5)])]);
    assert!(!logged);
    assert_eq!(
        refused(&slots[0]).as_deref(),
        Some(MOVE_IMPORT_GAP),
        "a gap is refused"
    );
    assert_eq!(has_row(pid), Some(1));

    // The next records, where the partition stands: imported.
    let (slots, logged) = cycle(&mut state, vec![import(6, Vec::new(), vec![records(2)])]);
    assert!(
        logged && matches!(slots[0], Slot::Logged(_)),
        "the next chunk is imported"
    );
    assert_eq!(has_row(pid), Some(3));
}

/// Regression for Jepsen `pipeline` (pre-import guard via `q/<queue>` +
/// pre-propose backstop):
/// 1. When `q/jepsen-1 = "jns2"` exists on home and `jns2` is `Arriving`,
///    even BEFORE `MoveOp::Import` writes `Keyspace::Queues("jepsen-1")`,
///    `guard_queue`, `guard_effects`, and `plan_cross_prepare` all recognize
///    `jepsen-1` as belonging to `jns2` and refuse writes.
/// 2. `Planner::pre_propose_backstop` catches an unguarded `QueueUpsert` or
///    `PartitionCreate` against an arriving namespace (both committed and
///    in-flight), and allows writes once `MoveOp::Take` transitions it to
///    `Active` in flight.
#[test]
fn guard_and_pre_propose_backstop_stop_writes_before_import_lands() {
    use crate::namespaces::{GroupPlace, QueueRow, CATALOG_KV_NS};
    use crate::rsm::dedup::DedupFront;
    use crate::rsm::effect::{Effect, GroupMeta, QueueConfig, SubscriptionMode};
    use crate::rsm::moving::OwnerStates;
    use crate::rsm::planner::catalog::{CatalogCommand, CatalogOp};
    use crate::rsm::planner::cross::{VOTE_BUSY, VOTE_NO};
    use crate::rsm::planner::txn::TxnCommand;
    use crate::rsm::planner::{Overlay, PlanConfig, Planner, PushCommand, PushItem};
    use crate::rsm::state::Committed;
    use crate::rsm::store::{meta, rows, Store, TypedReads, TypedWrites, Writes};
    use crate::rsm::tests::planner_harness as h;

    let cell = h::Cell::new("pre-propose-backstop");
    {
        let mut w = cell.node.store().write().expect("write");
        w.set_meta_u32(
            meta::CLUSTER_VERSION,
            u32::from(crate::rsm::effect::VERSION_10),
        )
        .expect("cluster version");
        // Seed `ns/jns2 -> group 1 (v2)` and `q/jepsen-1 = {"namespace": "jns2"}`
        // on home (group 0), exactly as `plan_give_away` + `MoveOp::Cleanup`
        // leaves home before `undo` (`1 -> 0`) arrives.
        let owner_val = serde_json::to_vec(&crate::rsm::moving::OwnerRow::active(1, 2).to_json())
            .expect("owner json");
        w.put_kv(
            TENANT,
            CATALOG_KV_NS,
            &crate::namespaces::namespace_key("jns2"),
            &rows::KvRow {
                value: owner_val,
                version: 1,
                expires_at_us: None,
                created_at_us: 1,
                updated_at_us: 1,
            },
        )
        .expect("seed ns/jns2");
        let q_val = serde_json::to_vec(
            &QueueRow {
                namespace: "jns2".into(),
            }
            .to_json(),
        )
        .expect("q json");
        w.put_kv(
            TENANT,
            CATALOG_KV_NS,
            &crate::namespaces::queue_key("jepsen-1"),
            &rows::KvRow {
                value: q_val,
                version: 2,
                expires_at_us: None,
                created_at_us: 1,
                updated_at_us: 1,
            },
        )
        .expect("seed q/jepsen-1");
        w.set_meta_u64(meta::KV_VERSION_NEXT, 3).expect("kv next");
        w.commit().expect("commit");
    }
    let owners = Arc::new(OwnerStates::new());
    let front = DedupFront::disabled();
    let cfg = PlanConfig {
        place: GroupPlace {
            group: 0,
            tenant_groups: 1,
            pins: Arc::new(HashMap::new()),
        },
        owners: owners.clone(),
        cycle_cluster_version: Some(u32::from(crate::rsm::effect::VERSION_10)),
        ..PlanConfig::default()
    };
    cell.node
        .store()
        .read(|r| {
            let p = Planner::new(Committed::new(r), 1_000_000, cfg, &front, None);
            let mut ov = Overlay::new(r.next_pid()?, r.kv_version_next()?);

            // Mark `jns2` Arriving on home (undo 1 -> 0, before ImportRows arrives).
            let sp = MoveSpec {
                id: "m-undo".into(),
                tenant: TENANT.into(),
                namespace: "jns2".into(),
                from: 1,
                to: 0,
                version: 3,
            };
            p.plan_move(
                &mut ov,
                TENANT,
                &MoveOp::Arrive {
                    spec: sp.clone(),
                    aliases: Vec::new(),
                },
            )
            .expect("arrive");

            // 1. Before ImportRows runs: guard_queue, guard_effects, and
            //    CrossPrepare must all refuse writes to `jepsen-1`.
            let err = p
                .guard_queue(&ov, TENANT, "jepsen-1", None)
                .expect_err("guard_queue must see q/jepsen-1");
            assert_eq!(err.code, "unavailable", "unsettled catalog row: {err:?}");

            let grp_eff = Effect::GroupUpsert {
                tenant: TENANT.into(),
                queue: "jepsen-1".into(),
                group: "w5".into(),
                meta: GroupMeta {
                    id: [0; 16],
                    partition_name: String::new(),
                    namespace: String::new(),
                    task: String::new(),
                    mode: SubscriptionMode::All,
                    subscription_timestamp_us: 0,
                    conflation: false,
                    seeded: false,
                    registered_at_us: 0,
                },
            };
            let err = p
                .guard_effects(&ov, std::slice::from_ref(&grp_eff))
                .expect_err("guard_effects must see q/jepsen-1");
            assert_eq!(err.code, "unavailable", "{err:?}");

            let txn = TxnCommand {
                request_id: h::rid(2),
                tenant: TENANT.into(),
                pushes: vec![PushCommand {
                    request_id: h::rid(3),
                    tenant: TENANT.into(),
                    queue: "jepsen-1".into(),
                    partition: "o0".into(),
                    items: vec![PushItem {
                        hash: [9; 16],
                        frame: bytes::Bytes::from_static(b"x"),
                    }],
                    create_cfg: QueueConfig {
                        namespace: None,
                        ..h::qcfg()
                    },
                    links: Default::default(),
                }],
                acks: Vec::new(),
                positional_acks: Vec::new(),
                kv: Vec::new(),
                timers: Vec::new(),
                positions: Vec::new(),
                extra_effects: Vec::new(),
                engine_acks: Default::default(),
                allow_duplicate: false,
            };
            let prep = CatalogCommand {
                request_id: h::rid(4),
                tenant: TENANT.into(),
                op: CatalogOp::CrossPrepare {
                    step: "step-undo".into(),
                    body: "{}".into(),
                    cmd: postcard::to_allocvec(&txn).unwrap(),
                    deadline_us: 2_000_000,
                    groups: vec![0, 1],
                    decider: None,
                },
            };
            let err = p
                .plan_catalog(&mut ov, &prep)
                .expect_err("CrossPrepare must not prepare into arriving queue");
            assert!(
                err.code == "unavailable" || err.code == VOTE_BUSY || err.code == VOTE_NO,
                "unexpected CrossPrepare refusal: {err:?}"
            );

            // 2. Pre-propose backstop catches raw unguarded effects while `jns2`
            //    is Arriving in flight...
            let saved = ov.save();
            let raw_upsert = Effect::QueueUpsert {
                tenant: TENANT.into(),
                queue: "jepsen-1".into(),
                cfg: QueueConfig {
                    namespace: None,
                    ..h::qcfg()
                },
            };
            assert!(
                p.pre_propose_backstop(&ov, &saved, std::slice::from_ref(&raw_upsert))
                    .is_some(),
                "pre_propose_backstop must catch QueueUpsert on arriving queue"
            );
            assert!(
                p.pre_propose_backstop(&ov, &saved, std::slice::from_ref(&grp_eff))
                    .is_some(),
                "pre_propose_backstop must catch GroupUpsert on arriving queue"
            );
            ov.restore(saved);

            // 3. ...and once `MoveOp::Take` transitions `jns2` to Active in flight,
            //    the pre-propose backstop allows writes to `jns2` (no false hit).
            p.plan_move(
                &mut ov,
                TENANT,
                &MoveOp::Take {
                    spec: sp,
                    kv_next: 100,
                },
            )
            .expect("take");
            let saved2 = ov.save();
            assert_eq!(
                p.pre_propose_backstop(&ov, &saved2, std::slice::from_ref(&grp_eff)),
                None,
                "pre_propose_backstop must allow writes once Take is folded in flight"
            );
            ov.restore(saved2);
            Ok(())
        })
        .expect("read");
}

/// `queen-pg.<ns>` and `queen-feed.<ns>` follow the same prefix rule as
/// `queen-locks.<ns>`: they block `Place` while home holds rows, cannot be
/// aliased away, commit in one sub-cluster with `<ns>`'s queues, move
/// atomically with `<ns>` (and clean up on the old sub-cluster), and
/// `POST /api/v1/feed` with `namespace: <ns>` routes straight to `<ns>`'s
/// sub-cluster.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queen_pg_and_queen_feed_live_with_their_namespace_and_move_with_it() {
    let dir = scratch("pg-feed-ns");
    let gs = open_groups(&dir, 50).await;
    let g0: &dyn Rsm = &*gs[0];

    // 1. Live rows in `queen-pg.<ns>` or `queen-feed.<ns>` on home refuse `Place`
    //    via `check_namespace_empty_here`.
    for (ns, kv_ns) in [
        ("pgonly", "queen-pg.pgonly"),
        ("feedonly", "queen-feed.feedonly"),
    ] {
        kv(
            g0,
            json!([{"op": "put", "ns": kv_ns, "key": "k", "value": {"v": 1}, "forever": true}]),
        )
        .await
        .expect("seed kv");
        let err = gs[0]
            .catalog_change(
                ctx(),
                crate::rsm::planner::catalog::CatalogOp::Place {
                    namespace: ns.into(),
                    group: 1,
                },
            )
            .await
            .unwrap_err();
        match err {
            RsmError::Rejected { code, .. } => {
                assert_eq!(
                    code,
                    crate::rsm::planner::catalog::NAMESPACE_HAS_DATA,
                    "{ns}"
                )
            }
            other => panic!("expected namespace_has_data for {ns}, got {other:?}"),
        }
    }

    // 2. `queen-pg`, `queen-pg.*`, `queen-feed`, `queen-feed.*` are reserved
    //    against `ALIAS_KV`.
    for reserved in [
        "queen-pg",
        "queen-pg.billing",
        "queen-feed",
        "queen-feed.billing",
    ] {
        let err = gs[0]
            .catalog_change(
                ctx(),
                crate::rsm::planner::catalog::CatalogOp::Alias {
                    kind: crate::namespaces::ALIAS_KV.into(),
                    name: reserved.into(),
                    namespace: "billing".into(),
                },
            )
            .await
            .unwrap_err();
        assert!(
            matches!(err, RsmError::Rejected { .. }),
            "alias on {reserved} must be refused, got {err:?}"
        );
    }

    // 3. Configure queue `invoices` in `billing` and commit a single-group
    //    transaction combining pushes with `queen-pg.billing`, `queen-feed.billing`
    //    and `queen-locks.billing`.
    let (s, b) = api(
        g0,
        "POST",
        "/api/v1/configure",
        json!({"queue": "invoices", "namespace": "billing"}),
    )
    .await;
    assert!(s < 300, "configure: {s} {b}");
    let txn = g0
        .transaction(
            ctx(),
            crate::rsm::facade::TxnReq {
                raw: json!({
                    "operations": [{"type": "push", "items": [item("invoices", "p0", 1)]}],
                    "kv": [
                        {"op": "put", "ns": "queen-pg.billing", "key": "src:b:pointer",
                         "value": {"lsn": "0/10"}, "forever": true},
                        {"op": "put", "ns": "queen-pg.billing", "key": "src:b:lease",
                         "value": {"node": "n1"}, "ttlSeconds": 3600},
                        {"op": "put", "ns": "queen-feed.billing", "key": "q1",
                         "value": {"position": 1}, "forever": true},
                        {"op": "put", "ns": "queen-locks.billing", "key": "queen-feed/q1#0",
                         "value": {"owner": "w1"}, "ttlSeconds": 3600},
                    ]
                })
                .to_string()
                .into_bytes(),
            },
        )
        .await
        .expect("txn");
    let tv = parse(&txn.body);
    assert_eq!(tv["success"], true, "{tv}");

    // 4. Move `billing` from group 0 to group 1 and verify every prefixed KV
    //    row moved, group 0 refuses with `wrong_group`, and `POST /api/v1/feed`
    //    with `namespace: "billing"` routes through GroupRouter to group 1.
    let sp = spec("m-pg-feed", "billing", 0, 1);
    mover::run(
        &groups_of(&gs, 0, 1),
        sp.clone(),
        MoveOptions::default(),
        &|_p| {},
    )
    .await
    .unwrap_or_else(|e| panic!("move: {} {}", e.code, e.message));

    let router = crate::rsm::facade::groups::GroupRouter::with_namespaces(
        gs.iter().map(|f| f.clone() as Arc<dyn Rsm>).collect(),
        TENANT_GROUPS,
        HashMap::new(),
    );
    for (kv_ns, key, field, want) in [
        ("queen-pg.billing", "src:b:pointer", "lsn", json!("0/10")),
        ("queen-pg.billing", "src:b:lease", "node", json!("n1")),
        ("queen-feed.billing", "q1", "position", json!(1)),
        (
            "queen-locks.billing",
            "queen-feed/q1#0",
            "owner",
            json!("w1"),
        ),
    ] {
        // Group 0 refuses writes to the moved namespace's prefixed KV.
        match kv(
            g0,
            json!([{"op": "put", "ns": kv_ns, "key": key, "value": {"x": 1}, "forever": true}]),
        )
        .await
        {
            Err(crate::rsm::facade::KvFailure::Invalid { reason, detail, .. }) => {
                assert_eq!(reason, WRONG_GROUP, "{kv_ns}/{key}: {detail}");
                assert_eq!(
                    WrongGroup::parse(&detail)
                        .expect("wrong_group detail")
                        .group,
                    1,
                    "{kv_ns}/{key}: {detail}"
                );
            }
            other => panic!("{kv_ns}/{key} should be wrong_group -> 1 on g0, got {other:?}"),
        }
        // Group 1 serves the moved row through the router.
        let r = kv(&router, json!([{"op": "get", "ns": kv_ns, "key": key}]))
            .await
            .expect("get moved row");
        assert_eq!(r[0]["found"], true, "{kv_ns}/{key}: {r:?}");
        assert_eq!(r[0]["value"][field], want, "{kv_ns}/{key}: {r:?}");
    }

    // `POST /api/v1/feed` with `namespace: "billing"` routes through GroupRouter
    // to group 1 and reads the moved `invoices` message.
    let (fs, fb) = api(
        &router,
        "POST",
        "/api/v1/feed",
        json!({"from": "earliest", "namespace": "billing"}),
    )
    .await;
    assert_eq!(fs, 200, "{fb}");
    let entries = fb["entries"].as_array().expect("entries");
    assert_eq!(entries.len(), 1, "{fb}");
    assert_eq!(entries[0]["queue"], "invoices", "{fb}");

    // 5. Cleanup on group 0 deletes every `queen-pg.billing` and
    //    `queen-feed.billing` row from group 0.
    mover::cleanup(&*gs[0], &sp, 1000).await.expect("cleanup");
    assert!(
        rows_of(&gs[0], "billing").is_empty(),
        "g0 must hold no billing rows after cleanup: {:?}",
        rows_of(&gs[0], "billing")
    );

    drop(router);
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// Ephemeral queue declarations (`Keyspace::EphConfig`) and per-namespace Kafka
/// topic records (`queen-kafka.<ns>`) move with their namespace, while Kafka
/// group presence in `queen-kafka` (sub-cluster 0) enriches console reads of
/// groups reading topics on sub-cluster 1, and multi-sub-cluster Kafka pushes,
/// positions reads, and waiting fetches work cleanly across groups.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ephemeral_config_and_kafka_topic_records_move_with_their_namespace() {
    let dir = scratch("eph-kafka-move");
    let gs = open_groups(&dir, 50).await;
    let g0: &dyn Rsm = &*gs[0];

    // 1. Place `billing` on group 0 and configure both an ephemeral queue and a
    //    Kafka-backed durable queue in `billing`, plus a default-ns queue on g0.
    g0.catalog_change(
        ctx(),
        crate::rsm::planner::catalog::CatalogOp::Place {
            namespace: "billing".into(),
            group: 0,
        },
    )
    .await
    .expect("place billing on g0");

    let (s, b) = api(
        g0,
        "POST",
        "/api/v1/ephemeral/configure",
        json!({
            "queue": "eph-billing",
            "namespace": "billing",
            "options": {"maxLength": 500, "ttlSeconds": 120}
        }),
    )
    .await;
    assert_eq!(s, 201, "eph configure: {s} {b}");
    assert_eq!(b["namespace"], "billing", "{b}");
    assert!(
        g0.ephemeral_control()
            .expect("eph ctl")
            .configs
            .iter()
            .any(|(_, q, _)| q == "eph-billing"),
        "g0 exposes eph-billing before move"
    );

    let (s, b) = api(
        g0,
        "POST",
        "/api/v1/configure",
        json!({"queue": "k-billing", "namespace": "billing"}),
    )
    .await;
    assert!(s < 300, "configure k-billing: {s} {b}");
    let (s, b) = api(
        g0,
        "POST",
        "/api/v1/configure",
        json!({"queue": "k-default"}),
    )
    .await;
    assert!(s < 300, "configure k-default: {s} {b}");

    // Topic record for `k-billing` in `queen-kafka.billing` (moves with billing),
    // and Kafka group index + fresh presence for `cg-billing` in `queen-kafka`
    // (stays on group 0).
    kv(
        g0,
        json!([
            {"op": "put", "ns": "queen-kafka.billing", "key": "qk:topiccfg:k-billing",
             "value": {"partitions": 6}, "forever": true},
            {"op": "put", "ns": "queen-kafka", "key": "qk:groups:cg-billing",
             "value": {"at": 1}, "forever": true},
            {"op": "put", "ns": "queen-kafka", "key": "qk:live:cg-billing",
             "value": {"v": 1, "members": 2, "topics": {"k-billing": 2}, "freshMs": 60000},
             "forever": true},
        ]),
    )
    .await
    .expect("seed kafka kv");

    // Push a message on both queues first, then commit positions for `cg-billing`.
    push(
        g0,
        json!([item("k-billing", "0", 1), item("k-default", "0", 2)]),
    )
    .await
    .expect("seed push");
    let txn = g0
        .transaction(
            ctx(),
            crate::rsm::facade::TxnReq {
                raw: json!({
                    "positions": [
                        {"consumerGroup": "cg-billing", "queue": "k-billing", "partition": "0", "offset": 1, "metadata": "m1"},
                        {"consumerGroup": "cg-billing", "queue": "k-default", "partition": "0", "offset": 1, "metadata": "m0"},
                    ]
                })
                .to_string()
                .into_bytes(),
            },
        )
        .await
        .expect("seed positions");
    assert_eq!(parse(&txn.body)["success"], true, "{}", txn.body);

    // 2. Move `billing` from group 0 to group 1.
    let sp = spec("m-eph-kafka", "billing", 0, 1);
    mover::run(
        &groups_of(&gs, 0, 1),
        sp.clone(),
        MoveOptions::default(),
        &|_p| {},
    )
    .await
    .unwrap_or_else(|e| panic!("move: {} {}", e.code, e.message));

    // Ephemeral config moved: g0 hides sleeping billing, g1 exposes eph-billing.
    assert!(
        !g0.ephemeral_control()
            .expect("g0 ctl")
            .configs
            .iter()
            .any(|(_, q, _)| q == "eph-billing"),
        "g0 must not expose sleeping eph-billing"
    );
    let g1_eph = gs[1].ephemeral_control().expect("g1 ctl");
    let moved_eph = g1_eph
        .configs
        .iter()
        .find(|(_, q, _)| q == "eph-billing")
        .expect("g1 exposes moved eph-billing");
    assert_eq!(moved_eph.2["maxLength"], 500);

    let router = crate::rsm::facade::groups::GroupRouter::with_namespaces(
        gs.iter().map(|f| f.clone() as Arc<dyn Rsm>).collect(),
        TENANT_GROUPS,
        HashMap::new(),
    );

    // 3. Console queue list marks `k-billing` on group 1 as `kafkaTopic: true`,
    //    and `stats=lanes` exposes `namespace`, `subCluster`, and `kafkaWidth`.
    let (qs, qb) = api(&router, "GET", "/api/v1/resources/queues", Value::Null).await;
    assert_eq!(qs, 200, "{qb}");
    let kb_row = qb["queues"]
        .as_array()
        .unwrap()
        .iter()
        .find(|q| q["name"] == "k-billing")
        .expect("k-billing row");
    assert_eq!(kb_row["kafkaTopic"], true, "{kb_row}");

    let (ls, lb) = api(
        &router,
        "GET",
        "/api/v1/resources/queues?stats=lanes",
        Value::Null,
    )
    .await;
    assert_eq!(ls, 200, "{lb}");
    let kb_lane = lb["queues"]
        .as_array()
        .unwrap()
        .iter()
        .find(|q| q["name"] == "k-billing")
        .expect("k-billing lane row");
    assert_eq!(kb_lane["namespace"], "billing", "{kb_lane}");
    assert_eq!(kb_lane["subCluster"], 1, "{kb_lane}");
    assert_eq!(kb_lane["kafkaWidth"], 6, "{kb_lane}");

    // 4. Console consumer-groups read enriches `cg-billing` on `k-billing`
    //    (group 1) with Kafka presence from `queen-kafka` on group 0.
    let (gs_code, gs_body) = api(&router, "GET", "/api/v1/consumer-groups", Value::Null).await;
    assert_eq!(gs_code, 200, "{gs_body}");
    let cg_row = gs_body
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["name"] == "cg-billing" && r["queueName"] == "k-billing")
        .expect("cg-billing row for k-billing");
    assert_eq!(cg_row["kind"], "kafka", "{cg_row}");
    assert_eq!(cg_row["liveMembers"], 2, "{cg_row}");
    assert_eq!(cg_row["state"], "Stable", "{cg_row}");

    // 5. Cross-group `POST /api/v1/consumer-groups/positions` (both per-entry
    //    and empty-entries full fan-out).
    let (ps, pb) = api(
        &router,
        "POST",
        "/api/v1/consumer-groups/positions",
        json!({
            "consumerGroup": "cg-billing",
            "entries": [
                {"queue": "k-billing", "partition": "0"},
                {"queue": "k-default", "partition": "0"},
            ]
        }),
    )
    .await;
    assert_eq!(ps, 200, "{pb}");
    let pos_entries = pb["entries"].as_array().unwrap();
    assert_eq!(pos_entries.len(), 2, "{pb}");
    assert_eq!(pos_entries[0]["queue"], "k-billing");
    assert_eq!(pos_entries[0]["offset"], 1);
    assert_eq!(pos_entries[1]["queue"], "k-default");
    assert_eq!(pos_entries[1]["offset"], 1);

    let (ps2, pb2) = api(
        &router,
        "POST",
        "/api/v1/consumer-groups/positions",
        json!({"consumerGroup": "cg-billing"}),
    )
    .await;
    assert_eq!(ps2, 200, "{pb2}");
    let all_entries = pb2["entries"].as_array().unwrap();
    assert!(
        all_entries
            .iter()
            .any(|e| e["queue"] == "k-billing" && e["offset"] == 1),
        "fan-out positions missing k-billing: {pb2}"
    );
    assert!(
        all_entries
            .iter()
            .any(|e| e["queue"] == "k-default" && e["offset"] == 1),
        "fan-out positions missing k-default: {pb2}"
    );

    // 6. Cross-group ordered `push_records` succeeds (settles `in_log = false`
    //    rather than refusing with `cross_namespace`).
    let (ordered, in_log) = crate::rsm::facade::OrderedPush::new();
    let mut octx = ctx();
    octx.ordered = Some(ordered);
    let pushed = router
        .push_records(
            octx,
            vec![
                crate::rsm::facade::RecordPush {
                    queue: "k-default".into(),
                    partition: "0".into(),
                    payload: b"{\"v\":\"d\"}".to_vec(),
                    txn: Some("ord-d-1".into()),
                    headers: Vec::new(),
                },
                crate::rsm::facade::RecordPush {
                    queue: "k-billing".into(),
                    partition: "0".into(),
                    payload: b"{\"v\":\"b\"}".to_vec(),
                    txn: Some("ord-b-1".into()),
                    headers: Vec::new(),
                },
            ],
        )
        .await
        .expect("cross-group ordered push_records");
    assert_eq!(pushed.len(), 2);
    assert_eq!(pushed[0].status, "queued");
    assert_eq!(pushed[1].status, "queued");
    assert!(!in_log.await.unwrap_or(true));

    // 7. Cross-group waiting `fetch_records` does NOT stall on an idle group
    //    when another group already has records.
    let t0 = std::time::Instant::now();
    let fetched = router
        .fetch_records(
            ctx(),
            vec![
                crate::rsm::facade::RecordFetch {
                    queue: "k-default".into(),
                    partition: "0".into(),
                    offset: 99,
                    max_bytes: 65_536,
                },
                crate::rsm::facade::RecordFetch {
                    queue: "k-billing".into(),
                    partition: "0".into(),
                    offset: 0,
                    max_bytes: 65_536,
                },
            ],
            5_000,
            1,
        )
        .await
        .expect("cross-group fetch_records");
    assert!(
        t0.elapsed() < std::time::Duration::from_secs(2),
        "cross-group fetch stalled on idle group: {:?}",
        t0.elapsed()
    );
    assert!(!fetched.entries[1].records.is_empty());

    // 8. Cleanup on group 0 deletes moved `EphConfig` and `queen-kafka.billing`.
    mover::cleanup(&*gs[0], &sp, 1000).await.expect("cleanup");
    assert!(
        rows_of(&gs[0], "billing").is_empty(),
        "g0 must hold no billing rows after cleanup: {:?}",
        rows_of(&gs[0], "billing")
    );

    // 9. Deleting the ephemeral queue through the router removes it from group 1.
    let (ds, db) = api(
        &router,
        "DELETE",
        "/api/v1/ephemeral/queue/eph-billing",
        Value::Null,
    )
    .await;
    assert_eq!(ds, 200, "{db}");
    assert!(
        !gs[1]
            .ephemeral_control()
            .expect("g1 ctl after delete")
            .configs
            .iter()
            .any(|(_, q, _)| q == "eph-billing"),
        "eph-billing removed from g1"
    );

    drop(router);
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}
