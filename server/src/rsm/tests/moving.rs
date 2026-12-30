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
use crate::rsm::batcher::{BatcherConfig, Reply};
use crate::rsm::facade::groups::mover::{self, MoveGroups, MoveOptions};
use crate::rsm::facade::groups::{group_place, placement_with};
use crate::rsm::facade::real::RaftFacade;
use crate::rsm::facade::{
    AckReq, ApiReq, Deadline, KvReq, PopReq, PushReq, ReqCtx, Rsm, RsmBuildCtx, RsmError,
};
use crate::rsm::moving::{MoveOp, MoveOut, MoveReq, MoveSpec};
use crate::rsm::owner::{for_each_row, NsKey};

use super::retry::until_answered;

mod dropped_everywhere;
mod feeds;
pub(super) mod given_names;
mod home_timers;
mod kept_copy_goes;
mod listed;
mod restarted_target;
mod restored_placed;
mod restored_queues;
mod seeks;
mod source_writes;
mod stream_comes_back;
mod timer_payload;
mod unplaced;
mod unread_catalog;
mod usage;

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
    let groups: Vec<_> = (0..TENANT_GROUPS + NS_GROUPS)
        .map(|g| open_group(dir, g, timer_tick_ms, set))
        .collect();
    for (g, f) in groups.iter().enumerate() {
        reaches_version_10(g, f).await;
    }
    groups
}

/// Group `g` of them, as it opens: [`reaches_version_10`] waits until a move
/// can start.
fn open_group(
    dir: &Path,
    g: usize,
    timer_tick_ms: u64,
    set: &dyn Fn(&mut BatcherConfig),
) -> Arc<RaftFacade> {
    let pins = Arc::new(HashMap::new());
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
    Arc::new(f)
}

async fn reaches_version_10(g: usize, f: &RaftFacade) {
    let end = Instant::now() + Duration::from_secs(20);
    while !f.cluster_allows(crate::rsm::effect::VERSION_10) {
        assert!(Instant::now() < end, "group {g} never reached version 10");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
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

/// A namespace's rows in a group, counted by keyspace, its counters included.
pub(super) fn rows_of(f: &RaftFacade, ns: &str) -> HashMap<String, u64> {
    f.counters_written_for_test();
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
                             "delayMs": 600_000, "txn": "tm-remind", "payload": "e30="}),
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
pub(super) async fn prepare_part(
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
pub(super) async fn finish_part(g: &dyn Rsm, step: &str, commit: bool, body: &Value) {
    let cx = ReqCtx {
        cross: Some(crate::rsm::facade::CrossRole::Finish {
            step: step.into(),
            commit,
        }),
        ..ctx()
    };
    let req = crate::rsm::facade::TxnReq {
        raw: body.to_string().into_bytes(),
    };
    until_answered(cx, |cx| g.transaction(cx, req.clone()))
        .await
        .expect("finish");
}

fn short_ctx(ms: u64) -> ReqCtx {
    ReqCtx::new(TENANT, Deadline::after(Duration::from_millis(ms)))
}

/// A step's part that writes KV key `key` of namespace `billing`.
pub(super) fn billing_part(key: &str) -> Value {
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
    // It can pass where the namespace is now: no reason that a caller is told.
    assert_eq!(vote["vote"], "no", "{vote}");
    assert_eq!(vote["reason"], "cross_vote_busy", "{vote}");
    assert_eq!(vote.get("answer"), None, "{vote}");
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

/// A router over `gs`, as a node with an empty catalog cache has it.
fn router_of(gs: &[Arc<RaftFacade>]) -> crate::rsm::facade::groups::GroupRouter {
    crate::rsm::facade::groups::GroupRouter::with_namespaces(
        gs.iter().map(|f| f.clone() as Arc<dyn Rsm>).collect(),
        TENANT_GROUPS,
        HashMap::new(),
    )
}

/// A stream as a client runs it: the numbers of its source queue added up by
/// partition, each new sum sent to its sink.
struct Sums {
    id: String,
    source: &'static str,
    sink: &'static str,
}

/// The consumer group of [`Sums`].
const SUMS: &str = "streams.sums";

/// Ask `r` to register [`Sums`] from `source` to `sink`.
async fn sums_registered(r: &dyn Rsm, source: &str, sink: &str) -> Result<Value, String> {
    let body = json!({"name": "sums", "source_queue": source, "sink_queue": sink,
                      "config_hash": "h1"});
    asked(r, "POST", "/streams/v1/queries", &body).await
}

impl Sums {
    async fn of(r: &dyn Rsm, source: &'static str, sink: &'static str) -> Sums {
        let out = sums_registered(r, source, sink).await.expect("registered");
        let id = out["query_id"].as_str().expect("an id").to_string();
        Sums { id, source, sink }
    }

    /// The sum of partition `pid`, as its state says.
    async fn state(&self, r: &dyn Rsm, pid: &str) -> Result<u64, String> {
        let body = json!({"query_id": self.id, "partition_id": pid, "keys": ["sum"]});
        let out = asked(r, "POST", "/streams/v1/state/get", &body).await?;
        Ok(out["rows"][0]["value"]["n"].as_u64().unwrap_or(0))
    }

    /// One cycle under `lease`: `count` messages of `pid` acked, the new sum
    /// written and sent on.
    async fn cycle(
        &self,
        r: &dyn Rsm,
        (pid, lease): (&str, &str),
        count: usize,
        sum: u64,
    ) -> Result<Value, String> {
        let body = json!({"query_id": self.id, "partition_id": pid, "consumer_group": SUMS,
            "state_ops": [{"type": "upsert", "key": "sum", "value": {"n": sum}}],
            "push_items": [{"queue": self.sink, "partition": "p0", "payload": {"n": sum}}],
            "ack": {"leaseId": lease, "status": "completed", "count": count}});
        asked(r, "POST", "/streams/v1/cycle", &body).await
    }

    /// Read through `r` what waits and commit its sum: the partition's id and
    /// the sum.
    async fn step(&self, r: &dyn Rsm) -> Result<(String, u64), String> {
        let popped = pop(r, self.source, Some(SUMS), 100).await;
        let popped = popped.map_err(|e| format!("pop: {e:?}"))?;
        let text = |k: &str| popped[k].as_str().ok_or("nothing to read");
        let (pid, lease) = (text("partitionId")?, text("leaseId")?);
        let news: Vec<u64> = popped["messages"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|m| m["data"]["n"].as_u64().expect("a number"))
            .collect();
        let sum = self.state(r, pid).await? + news.iter().sum::<u64>();
        let out = self.cycle(r, (pid, lease), news.len(), sum).await?;
        match out["success"] == true {
            true => Ok((pid.to_string(), sum)),
            false => Err(format!("cycle: {out}")),
        }
    }

    /// Close a quiet partition as a runner does: claim it, then one cycle that
    /// reads nothing.
    async fn close_quiet(&self, r: &dyn Rsm, pid: &str, sum: u64) -> Result<(), String> {
        let body = json!({"query_id": self.id, "partition_ids": [pid], "consumer_group": SUMS});
        let out = asked(r, "POST", "/streams/v1/claim", &body).await?;
        if out["partitions"][0]["status"] != "claimed" {
            return Err(format!("claim: {out}"));
        }
        let lease = out["lease_id"].as_str().expect("a lease").to_string();
        let out = self.cycle(r, (pid, &lease), 0, sum).await?;
        match out["success"] == true {
            true => Ok(()),
            false => Err(format!("cycle of a claim: {out}")),
        }
    }

    /// The partitions with state, and every stream `r` lists, by its id and
    /// the partitions its state has.
    async fn seen(&self, r: &dyn Rsm) -> (Value, Vec<(String, u64)>) {
        let body = json!({"query_id": self.id});
        let parts = asked(r, "POST", "/streams/v1/state/partitions", &body).await;
        let list = asked(r, "GET", "/streams/v1/queries", &Value::Null).await;
        let list = list.expect("the list");
        let rows = list["queries"].as_array().expect("queries").iter();
        let listed = rows.map(|q| {
            let id = q["query_id"].as_str().expect("an id").to_string();
            (id, q["state"]["partitions"].as_u64().expect("a count"))
        });
        let parts = parts.expect("the partitions");
        (
            parts["partitions"][0]["partition_id"].clone(),
            listed.collect(),
        )
    }
}

/// `TENANT` may run streams, in each of `gs`.
async fn grant_streams(gs: &[Arc<RaftFacade>]) {
    for g in gs {
        let body = json!({"tenant": TENANT, "kind": "streams", "enabled": true});
        let (st, out) = api(&**g, "POST", "/api/v1/resources/quota", body).await;
        assert!(st < 300, "a grant: {st} {out}");
    }
}

/// A stream runs where its source queue lives: registered, read, committed,
/// claimed and listed there, and after a move where the queue went, through a
/// node that knew it, one that did not, and with the copy left behind whole or
/// gone. Until 2026-12-23 each of its calls went to the tenant's home: the
/// stream was registered, and its first cycle answered 404.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stream_runs_where_its_source_queue_lives() {
    let dir = scratch("stream-placed");
    let gs = open_groups(&dir, 50).await;
    grant_streams(&gs).await;
    let r = router_of(&gs);
    super::cross_sim::place(&r, "billing", 1).await;
    for q in ["billing.orders", "billing.sums"] {
        super::cross_sim::configure(&r, q, "billing").await;
    }
    let two = |a: u64| {
        json!([
            item("billing.orders", "p0", a),
            item("billing.orders", "p0", a + 1)
        ])
    };
    push(&r, two(1)).await.expect("push");
    let s = Sums::of(&r, "billing.orders", "billing.sums").await;
    let (pid, sum) = s.step(&r).await.expect("the first cycle");
    assert_eq!(sum, 3);
    s.close_quiet(&r, &pid, sum)
        .await
        .expect("a quiet partition");
    let all = (json!(pid), vec![(s.id.clone(), 1)]);
    assert_eq!(s.seen(&r).await, all);

    let mut sum = sum;
    let mut next = 10;
    for (i, (from, to)) in [(1, 2), (2, 0), (0, 1)].into_iter().enumerate() {
        moves(&gs, &format!("m-stream-{i}"), from, to).await;
        // A claim that was on its way to the group it left: no lease there.
        let claim = crate::rsm::consume::IdleClaimCommand {
            tenant: TENANT.into(),
            queue: "billing.orders".into(),
            group: SUMS.into(),
            pids: vec![pid.parse().expect("a partition id")],
            worker: "late".into(),
            lease_seconds: 30,
        };
        let now = crate::util::now_epoch_ms() * 1_000;
        let late = gs[from].engine_for_test().claim_idle(&claim, now);
        let (claimed, served) = late.unwrap_or_else(|r| panic!("{r:?}"));
        assert_eq!(claimed, [], "{from} to {to}");
        match served {
            crate::rsm::consume::Served::Now(Reply::Refused(r)) => {
                assert_eq!(r.code, WRONG_GROUP, "{r:?}")
            }
            _ => panic!("{from} to {to}: a claim of a namespace that left"),
        }
        for (what, gone) in [("whole", false), ("gone", true)] {
            if gone {
                keep_time_over(&gs[from], "billing").await;
                copy_goes(&gs, from, "billing").await;
            }
            // One that ran the stream before, and one that has read nothing.
            for node in [&r, &router_of(&gs)] {
                let n = next;
                next += 2;
                let at = format!("{from} to {to}, the copy {what}, node {n}");
                push(node, two(n)).await.expect("push");
                sum += 2 * n + 1;
                let got = s.step(node).await.unwrap_or_else(|e| panic!("{at}: {e}"));
                assert_eq!(got, (pid.clone(), sum), "{at}");
                let closed = s.close_quiet(node, &pid, sum).await;
                closed.unwrap_or_else(|e| panic!("{at}: {e}"));
                assert_eq!(s.seen(node).await, all, "{at}");
            }
        }
    }
    drop(r);
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A cycle commits in one group, so a stream whose source and sink live in two
/// is refused when it is registered, with the reason; a move that would part
/// them is refused too, whichever of the two namespaces it moves; and a cycle
/// that names another group's queue is refused whole.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stream_has_its_source_and_its_sink_in_one_group() {
    let dir = scratch("stream-parted");
    let gs = open_groups(&dir, 50).await;
    grant_streams(&gs).await;
    let r = router_of(&gs);
    for (ns, g) in [("billing", 1), ("reports", 1), ("far", 2)] {
        super::cross_sim::place(&r, ns, g).await;
    }
    // Read before the queues are made: what it knows of them is old.
    let old = router_of(&gs);
    let other = json!([item("other", "p0", 1)]);
    push(&old, other).await.expect("push");
    super::cross_sim::configure(&r, "billing.orders", "billing").await;
    super::cross_sim::configure(&r, "reports.sums", "reports").await;
    super::cross_sim::configure(&r, "far.sums", "far").await;

    for sink in ["far.sums", "never.made"] {
        let refused = sums_registered(&r, "billing.orders", sink).await;
        let refused = refused.expect_err("two groups");
        for word in ["cross_namespace", "billing.orders", sink] {
            assert!(refused.contains(word), "{word} in {refused}");
        }
    }
    // Two namespaces of one group, through the node that did not know them.
    let s = Sums::of(&old, "billing.orders", "reports.sums").await;
    let order = |n| json!([item("billing.orders", "p0", n)]);
    push(&r, order(1)).await.expect("push");
    s.step(&r).await.expect("a cycle over two namespaces");

    for (ns, names) in [("billing", "reports.sums"), ("reports", "billing.orders")] {
        let sp = spec(&format!("m-{ns}"), ns, 1, 2);
        let refused = mover::run(&groups_of(&gs, 1, 2), sp, MoveOptions::default(), &|_| {}).await;
        let refused = refused.expect_err("it would part the stream");
        assert_eq!(refused.code, "splits_a_route", "{ns}: {refused:?}");
        assert!(refused.message.contains(names), "{ns}: {refused:?}");
    }

    // A runner that sends to a queue of its own choice, from a stream of a
    // namespace group and from one of the home: which knows where that queue is.
    let home = Sums::of(&r, "other", "others").await;
    push(&r, order(2)).await.expect("push");
    for (s, why) in [(&s, "queue_not_configured"), (&home, "cross_namespace")] {
        let popped = pop(&r, s.source, Some(SUMS), 10).await.expect("pop");
        let text = |k: &str| popped[k].as_str().expect("a batch").to_string();
        let (pid, lease) = (text("partitionId"), text("leaseId"));
        let at = (pid.as_str(), lease.as_str());
        let was = s.state(&r, &pid).await;
        let far = Sums {
            id: s.id.clone(),
            source: s.source,
            sink: "far.sums",
        };
        let out = far.cycle(&r, at, 1, 99).await.expect("an answer");
        assert_eq!(out["success"], false, "{out}");
        assert_eq!(out["reason"], why, "{out}");
        assert!(
            out["error"]
                .as_str()
                .is_some_and(|e| e.contains("far.sums")),
            "{out}"
        );
        assert_eq!(s.state(&r, &pid).await, was, "nothing of it was written");
        let out = s
            .cycle(&r, at, 1, 3)
            .await
            .expect("the same batch, to its sink");
        assert_eq!(out["success"], true, "{out}");
    }
    drop((r, old));
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// `n` nodes whose catalog is from now: each has read it, for one call each
/// after a move (what one call learns must not help the next).
async fn nodes_that_know(
    gs: &[Arc<RaftFacade>],
    n: usize,
) -> std::vec::IntoIter<crate::rsm::facade::groups::GroupRouter> {
    let mut nodes = Vec::new();
    for _ in 0..n {
        let r = router_of(gs);
        let path = "/api/v1/resources/queues/billing.orders";
        let (s, b) = api(&r, "GET", path, Value::Null).await;
        assert_eq!(s, 200, "before the move: {b}");
        nodes.push(r);
    }
    nodes.into_iter()
}

/// [`api`], with a refusal as its text, and without what differs between two
/// reads of the same rows.
async fn asked(r: &dyn Rsm, method: &str, path: &str, body: &Value) -> Result<Value, String> {
    let (path, query) = match path.split_once('?') {
        Some((p, q)) => (p, Some(q.to_string())),
        None => (path, None),
    };
    let body = match body {
        Value::Null => Vec::new(),
        b => b.to_string().into_bytes(),
    };
    let req = ApiReq {
        method: method.into(),
        path: path.into(),
        query,
        body,
    };
    match r.api(ctx(), req).await {
        Ok(out) if out.status < 300 => Ok(without_clocks(parse(&out.body))),
        Ok(out) => Err(format!("{} {}", out.status, out.body)),
        Err(e) => Err(format!("{e:?}")),
    }
}

fn without_clocks(mut v: Value) -> Value {
    match &mut v {
        Value::Object(o) => {
            for k in [
                "statsAge",
                "safeTime",
                "lagSeconds",
                "lag",
                "next",
                "resume",
                "resolvedTs",
                "applied",
            ] {
                o.remove(k);
            }
            for x in o.values_mut() {
                *x = without_clocks(x.take());
            }
        }
        Value::Array(a) => {
            for x in a.iter_mut() {
                *x = without_clocks(x.take());
            }
        }
        _ => {}
    }
    v
}

/// One read that names queue `billing.orders`, or its partition p0.
#[derive(Clone, Debug)]
enum Read {
    Api(&'static str, String, Value),
    Fetch,
    FetchLog,
    Changed,
    Depth,
    TimerPeek,
    TimersList,
    TimersCount,
}

impl Read {
    async fn of(&self, r: &dyn Rsm) -> Result<Value, String> {
        use crate::rsm::facade as f;
        let queue = || "billing.orders".to_string();
        let p0 = || {
            vec![f::RecordFetch {
                queue: queue(),
                partition: "p0".into(),
                offset: 0,
                max_bytes: 1 << 20,
            }]
        };
        let e = |e: RsmError| format!("{e:?}");
        let text = |t: String| Value::String(t);
        match self {
            Read::Api(method, path, body) => asked(r, method, path, body).await,
            Read::Fetch => {
                let got = r.fetch_records(ctx(), p0(), 0, 0).await.map_err(e)?;
                Ok(text(format!("{:?}", got.entries)))
            }
            Read::FetchLog => {
                let got = r.fetch_log(ctx(), p0(), 0, 0).await.map_err(e)?;
                Ok(text(format!("{got:?}")))
            }
            Read::Changed => {
                let ask = f::ChangedAsk {
                    queue: queue(),
                    since_us: None,
                    after: None,
                    limit: 100,
                };
                let got = r.partitions_changed(ctx(), vec![ask]).await.map_err(e)?;
                Ok(text(format!("{:?}", got.entries)))
            }
            Read::Depth => {
                let req = f::DepthReq {
                    queue: queue(),
                    group: Some("g".into()),
                };
                Ok(json!(r.depth(ctx(), req).await.map_err(e)?.pending))
            }
            Read::TimerPeek => {
                let req = f::TimerPeekReq {
                    queue: queue(),
                    timer_key: "later".into(),
                };
                Ok(parse(&r.timer_peek(ctx(), req).await.map_err(e)?.body))
            }
            Read::TimersList => {
                let req = f::TimersListReq {
                    queue: queue(),
                    after: None,
                    limit: 100,
                };
                Ok(parse(&r.timers_list(ctx(), req).await.map_err(e)?.body))
            }
            Read::TimersCount => {
                let req = f::TimersCountReq {
                    queue: queue(),
                    prefix: "l".into(),
                };
                Ok(parse(&r.timers_count(ctx(), req).await.map_err(e)?.body))
            }
        }
    }

    /// Every read that names a queue of `billing`, or one of its partitions:
    /// in the path, in the query, in the body, in a typed call.
    fn every(pid: u64, uuid: &str) -> Vec<Read> {
        let q = "billing.orders";
        let entry = |more: Value| {
            let mut e = more;
            e["queue"] = json!(q);
            json!({ "entries": [e] })
        };
        let mut positions = entry(json!({"partition": "p0"}));
        positions["consumerGroup"] = json!("g");
        let post = |path: &str, body: Value| Read::Api("POST", path.into(), body);
        let get = |path: String| Read::Api("GET", path, Value::Null);
        vec![
            post(
                "/api/v1/fetch",
                entry(json!({"partition": "p0", "offset": 0})),
            ),
            post(
                "/api/v1/fetch/offsets",
                entry(json!({"partition": "p0", "timestamp": 0})),
            ),
            post("/api/v1/partitions/changed", entry(json!({}))),
            post("/api/v1/consumer-groups/positions", positions),
            post("/api/v1/feed", json!({"queues": [q], "from": "earliest"})),
            post(
                "/api/v1/feed",
                json!({"namespace": "billing", "from": "earliest"}),
            ),
            get(format!("/api/v1/messages?queue={q}&limit=1000")),
            get(format!("/api/v1/dlq?queue={q}")),
            get(format!("/api/v1/resources/partitions?queue={q}")),
            get(format!("/api/v1/resources/queues/{q}")),
            get(format!("/api/v1/resources/queues/{q}/depth?group=g")),
            get(format!("/api/v1/resources/queues/{q}/sizes")),
            get(format!("/api/v1/status/queues/{q}")),
            get(format!("/api/v1/messages/{pid}/t-{q}-p0-0")),
            get(format!("/api/v1/messages/{uuid}/t-{q}-p0-0")),
            Read::Fetch,
            Read::FetchLog,
            Read::Changed,
            Read::Depth,
            Read::TimerPeek,
            Read::TimersList,
            Read::TimersCount,
        ]
    }
}

/// `billing.orders` in group `at`: twenty messages in each of two
/// partitions, some of p0 consumed by group `g`, one of them a dead letter,
/// and a timer.
async fn orders_in(gs: &[Arc<RaftFacade>], at: usize) {
    let r = router_of(gs);
    if at != 0 {
        let (s, b) = api(
            &r,
            "PUT",
            "/api/v1/namespaces/billing",
            json!({ "group": at }),
        )
        .await;
        assert!(s < 300, "place billing in {at}: {s} {b}");
    }
    let (s, b) = api(
        &r,
        "POST",
        "/api/v1/configure",
        json!({"queue": "billing.orders", "namespace": "billing",
               "options": {"retryLimit": 0, "dlqAfterMaxRetries": true}}),
    )
    .await;
    assert!(s < 300, "configure: {s} {b}");
    for p in ["p0", "p1"] {
        let items = (0..20).map(|n| item("billing.orders", p, n)).collect();
        push(&r, Value::Array(items)).await.expect("push");
    }
    more_orders(gs, at, &[]).await;
}

/// What goes on in `billing.orders` where it lives: `ns` pushed to p0, the
/// timer `later` set again, then group `g` acks three messages and fails one,
/// which is dead-lettered.
async fn more_orders(gs: &[Arc<RaftFacade>], at: usize, ns: &[u64]) {
    let g = &*gs[at];
    if !ns.is_empty() {
        let items = ns.iter().map(|n| item("billing.orders", "p0", *n));
        push(g, Value::Array(items.collect())).await.expect("push");
    }
    let timer = |key: &str| {
        json!({"op": "schedule", "queue": "billing.orders", "timerKey": key,
               "delayMs": 600_000, "txn": format!("tm-{key}-{at}"), "payload": "e30="})
    };
    let timers = crate::rsm::facade::TimersReq {
        ops: vec![timer("later"), timer(&format!("later-{at}"))],
        producer_sub: None,
    };
    g.timers_apply(ctx(), timers).await.expect("timers");
    for (batch, status) in [(3, "completed"), (1, "failed")] {
        let took = handle_as(g, "g", batch, status).await;
        assert_eq!(took.len(), batch as usize, "{took:?}");
    }
}

/// Group `group` takes `batch` messages of p0 of `billing.orders` through `g`
/// and acks them as `status`: what it took.
async fn handle_as(g: &dyn Rsm, group: &str, batch: u32, status: &str) -> Vec<Value> {
    let popped = pop_p0(g, group, batch).await;
    ack_all(g, &popped, group, status).await;
    popped["messages"].as_array().cloned().unwrap_or_default()
}

/// What group `group` takes of p0 of `billing.orders`, from its first message
/// on; `null` for nothing.
async fn pop_p0(g: &dyn Rsm, group: &str, batch: u32) -> Value {
    let out = g
        .pop_pinned(
            ctx(),
            crate::rsm::facade::PopPinnedReq {
                queue: "billing.orders".into(),
                partition: "p0".into(),
                group: Some(group.into()),
                batch,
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
        return Value::Null;
    }
    parse(&out.body)
}

/// How far the copy a move left is deleted.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LeftCopy {
    Whole,
    /// Its partitions are gone, its queue is still listed.
    NoPartitions,
    Gone,
}

const LEFT_COPIES: [LeftCopy; 3] = [LeftCopy::Whole, LeftCopy::NoPartitions, LeftCopy::Gone];

/// Delete the copy move `sp` left in its source until it is as `state`.
async fn left_as(gs: &[Arc<RaftFacade>], sp: &MoveSpec, state: LeftCopy) {
    let source = &gs[sp.from];
    match state {
        LeftCopy::Whole => {}
        LeftCopy::NoPartitions => {
            let there = || {
                use crate::rsm::store::TypedReads;
                source.with_store_for_test(|r| {
                    let mut parts = 0;
                    r.scan_queue_partitions(
                        TENANT,
                        "billing.orders",
                        None,
                        usize::MAX,
                        &mut |_| {
                            parts += 1;
                            true
                        },
                    )?;
                    Ok((parts, r.queue(TENANT, "billing.orders")?.is_some()))
                })
            };
            let end = Instant::now() + Duration::from_secs(20);
            while there().0 > 0 {
                assert!(Instant::now() < end, "partitions still in the source");
                let op = MoveOp::Cleanup {
                    spec: sp.clone(),
                    limit: 1,
                };
                let _ = write(&**source, op).await;
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            assert_eq!(there(), (0, true), "half deleted");
        }
        LeftCopy::Gone => {
            let done = mover::cleanup(&**source, sp, 1000).await;
            assert!(done.expect("cleanup"), "the copy goes");
        }
    }
}

/// The start of an answer: enough to tell two apart.
fn cut(r: &impl std::fmt::Debug) -> String {
    format!("{r:?}").chars().take(300).collect()
}

/// Every read that names a queue is answered where the queue's namespace
/// lives, by a node whose catalog is from before the move, however much of
/// the copy the move left is deleted already. Until 2026-12-22 only the typed
/// fetch asked where the namespace is: every other read was answered from
/// that copy (Jepsen mv-txnmix-kill, 2026-12-22: the first two reads through
/// one node found two partitions empty, 3,060 records that were all there).
async fn reads_after_a_move(ns: &str, from: usize, to: usize) {
    use crate::rsm::store::TypedReads;
    let dir = scratch("moved-reads");
    let gs = open_groups(&dir, 50).await;
    orders_in(&gs, from).await;
    let pid = gs[from]
        .with_store_for_test(|r| r.pid_of(TENANT, "billing.orders", "p0"))
        .expect("p0");
    let uuid = gs[from]
        .with_store_for_test(|r| Ok(r.partition(pid)?.map(|p| p.uuid)))
        .map(|uuid| crate::frames::uuid_bytes_to_string(&uuid))
        .expect("p0's uuid");
    let reads = Read::every(pid, &uuid);
    let mut nodes = nodes_that_know(&gs, LEFT_COPIES.len() * reads.len()).await;
    let sp = moves_of(&gs, "m-reads", ns, from, to).await;
    more_orders(&gs, to, &[100, 101, 102, 103, 104]).await;
    let mut wrong = Vec::new();
    for state in LEFT_COPIES {
        left_as(&gs, &sp, state).await;
        for read in &reads {
            let node = nodes.next().expect("a node a call");
            let mut want = read.of(&*gs[to]).await;
            assert!(want.is_ok(), "{read:?} where it lives: {want:?}");
            // This one asks every group, and says that all of them answered.
            if let (Read::Api("GET", path, _), Ok(want)) = (read, &mut want) {
                if path.starts_with("/api/v1/resources/partitions?") {
                    want["incomplete"] = false.into();
                }
            }
            let got = read.of(&node).await;
            if got != want {
                wrong.push(format!(
                    "{state:?} {read:?}\n    answered {}\n    lives at {}",
                    cut(&got),
                    cut(&want)
                ));
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "{} of {} reads were not answered where the namespace lives:\n{}",
        wrong.len(),
        LEFT_COPIES.len() * reads.len(),
        wrong.join("\n")
    );
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_read_follows_a_namespace_that_left_the_default_group() {
    reads_after_a_move("billing", 0, 1).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_read_follows_a_namespace_that_left_another_group() {
    reads_after_a_move("billing", 1, 2).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_read_follows_a_tenants_home() {
    reads_after_a_move("", 0, 1).await;
}

/// A consumer is told "nothing" only by the group that has the queue: pops
/// through a node whose catalog is from before the move take the messages
/// where the namespace went, also once the copy it left is gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pop_through_an_old_catalog_finds_the_messages() {
    for (ns, from, to) in [("billing", 0, 1), ("billing", 1, 2), ("", 0, 1)] {
        let dir = scratch("moved-pops");
        let gs = open_groups(&dir, 50).await;
        orders_in(&gs, from).await;
        let mut nodes = nodes_that_know(&gs, 2 * LEFT_COPIES.len()).await;
        let sp = moves_of(&gs, "m-pops", ns, from, to).await;
        for (i, state) in LEFT_COPIES.into_iter().enumerate() {
            left_as(&gs, &sp, state).await;
            let node = nodes.next().expect("a node");
            let got = pop_p0(&node, &format!("pinned-{i}"), 100).await;
            let n = got["messages"].as_array().map_or(0, Vec::len);
            assert_eq!(
                n, 20,
                "{ns:?} {from} to {to}, {state:?}: a pinned pop: {got}"
            );
            let node = nodes.next().expect("a node");
            let mut req = pop_req("billing.orders", Some(&format!("any-{i}")), 100);
            req.options.subscription_mode = "all".into();
            req.options.max_parts = 2;
            let out = node.pop_wildcard(ctx(), req).await.expect("pop");
            assert!(
                !out.empty,
                "{ns:?} {from} to {to}, {state:?}: a pop of the queue"
            );
        }
        close(gs).await;
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// The dead letters of `billing.orders` in group `at`: their ids, and the
/// partition id and transaction id of each.
async fn dead_in(gs: &[Arc<RaftFacade>], at: usize) -> Vec<(String, String, String)> {
    let path = "/api/v1/dlq?queue=billing.orders";
    let (s, b) = api(&*gs[at], "GET", path, Value::Null).await;
    assert_eq!(s, 200, "{b}");
    let text = |m: &Value, k: &str| m[k].as_str().unwrap_or_default().to_string();
    b["messages"]
        .as_array()
        .expect("messages")
        .iter()
        .map(|m| {
            (
                text(m, "id"),
                text(m, "partitionId"),
                text(m, "transactionId"),
            )
        })
        .collect()
}

/// Every write of the API that names a queue, a partition or a dead letter
/// has its effect where the namespace lives, through a node whose catalog is
/// from before the move: a purge that answers "deleted: 0", or a replay that
/// answers "wrong_group", did nothing.
async fn writes_after_a_move(ns: &str, from: usize, to: usize) {
    let dir = scratch("moved-writes");
    let gs = open_groups(&dir, 50).await;
    orders_in(&gs, from).await;
    let mut nodes = nodes_that_know(&gs, 6 * LEFT_COPIES.len()).await;
    let sp = moves_of(&gs, "m-writes", ns, from, to).await;
    let q = "billing.orders";
    let position = |g: String| {
        let gs = gs.clone();
        async move {
            let body = json!({"consumerGroup": g, "entries": [{"queue": q, "partition": "p0"}]});
            let path = "/api/v1/consumer-groups/positions";
            let (_, b) = api(&*gs[to], "POST", path, body).await;
            b["entries"][0]["offset"].clone()
        }
    };
    let mut wrong = Vec::new();
    for (i, state) in LEFT_COPIES.into_iter().enumerate() {
        left_as(&gs, &sp, state).await;
        // A consumer group of its own, which fails three messages.
        let group = format!("w-{i}");
        for _ in 0..3 {
            let took = handle_as(&*gs[to], &group, 1, "failed").await;
            assert_eq!(took.len(), 1, "{took:?}");
        }
        let mut check = |what: &str, right: bool, got: String| {
            if !right {
                wrong.push(format!("{state:?} {what}: {got}"));
            }
        };
        // One dead letter is replayed by its id, one sent again by its
        // message, one deleted by its message, the rest purged.
        let dead = dead_in(&gs, to).await;
        assert!(dead.len() >= 3, "{dead:?}");
        let calls = [
            ("POST", format!("/api/v1/dlq/{}/replay", dead[0].0)),
            (
                "POST",
                format!("/api/v1/messages/{}/{}/retry", dead[1].1, dead[1].2),
            ),
            (
                "DELETE",
                format!("/api/v1/messages/{}/{}", dead[2].1, dead[2].2),
            ),
            ("DELETE", format!("/api/v1/dlq?queue={q}")),
        ];
        for (i, (method, path)) in calls.iter().enumerate() {
            let node = nodes.next().expect("a node");
            let got = asked(&node, method, path, &Value::Null).await;
            let left = dead_in(&gs, to).await;
            let right = match i {
                3 => left.is_empty(),
                _ => !left.contains(&dead[i]),
            };
            check(&format!("{method} {path}"), right && got.is_ok(), cut(&got));
        }
        // The group goes to the end, then goes away.
        let node = nodes.next().expect("a node");
        let path = format!("/api/v1/consumer-groups/{group}/queues/{q}/seek");
        let got = asked(&node, "POST", &path, &json!({"toEnd": true})).await;
        let end = position("nobody".into()).await;
        assert_eq!(end, Value::Null, "a group nobody made has no position");
        let at = position(group.clone()).await;
        check(
            &path,
            at.as_u64().is_some_and(|o| o >= 20) && got.is_ok(),
            format!("{} position {at}", cut(&got)),
        );
        let node = nodes.next().expect("a node");
        let path = format!("/api/v1/consumer-groups/{group}/queues/{q}");
        let got = asked(&node, "DELETE", &path, &Value::Null).await;
        let at = position(group.clone()).await;
        check(
            &format!("DELETE {path}"),
            at.is_null() && got.is_ok(),
            format!("{} position {at}", cut(&got)),
        );
    }
    assert!(
        wrong.is_empty(),
        "{} writes had no effect where the namespace lives:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_write_follows_a_namespace_that_left_the_default_group() {
    writes_after_a_move("billing", 0, 1).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_write_follows_a_namespace_that_left_another_group() {
    writes_after_a_move("billing", 1, 2).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_write_follows_a_tenants_home() {
    writes_after_a_move("", 0, 1).await;
}

/// A lease taken before a move is renewed after it, through any node: the
/// move brought the lease, whose id still names the group it was taken in.
/// Until 2026-12-22 the renew was sent there and answered `renewed: 0`, so a
/// worker busy with a long message lost it to another one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lease_taken_before_a_move_is_renewed_after_it() {
    for (ns, from, to) in [("billing", 0, 1), ("billing", 1, 2), ("", 0, 1)] {
        let dir = scratch("moved-renew");
        let gs = open_groups(&dir, 50).await;
        orders_in(&gs, from).await;
        let mut nodes = nodes_that_know(&gs, LEFT_COPIES.len()).await;
        let took = pop_p0(&*gs[from], "slow", 1).await;
        let lease = took["leaseId"].as_str().expect("a lease").to_string();
        let sp = moves_of(&gs, "m-renew", ns, from, to).await;
        let renew = |r: Arc<dyn Rsm>, lease: String| async move {
            let req = crate::rsm::facade::RenewReq {
                lease_id: lease,
                seconds: 60,
            };
            parse(&r.renew(ctx(), req).await.expect("renew").body)["renewed"].clone()
        };
        for state in LEFT_COPIES {
            left_as(&gs, &sp, state).await;
            for node in [nodes.next().expect("a node"), router_of(&gs)] {
                let node: Arc<dyn Rsm> = Arc::new(node);
                let what = format!("{ns:?} {from} to {to}, {state:?}");
                assert_eq!(renew(node.clone(), lease.clone()).await, 1, "{what}");
                let none = renew(node, "0192-no-such-lease".into()).await;
                assert_eq!(none, 0, "{what}: a lease nobody took");
            }
        }
        close(gs).await;
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// A trace that names a partition is kept where the partition is, and found
/// there: after a move, through any node, the traces written before it too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn traces_follow_their_partition() {
    use crate::rsm::store::TypedReads;
    let dir = scratch("moved-traces");
    let gs = open_groups(&dir, 50).await;
    orders_in(&gs, 1).await;
    let pid = gs[1]
        .with_store_for_test(|r| r.pid_of(TENANT, "billing.orders", "p0"))
        .expect("p0");
    let mut nodes = nodes_that_know(&gs, LEFT_COPIES.len() + 1).await;
    let write = |node: crate::rsm::facade::groups::GroupRouter, n: usize| async move {
        let body = json!({"transactionId": "t-traced", "partitionId": pid.to_string(),
                          "traceNames": ["orders"], "data": {"n": n}});
        let (s, b) = api(&node, "POST", "/api/v1/traces", body).await;
        assert!(s < 300, "trace {n}: {s} {b}");
    };
    write(nodes.next().expect("a node"), 0).await;
    let sp = moves(&gs, "m-traces", 1, 2).await;
    for (i, state) in LEFT_COPIES.into_iter().enumerate() {
        left_as(&gs, &sp, state).await;
        write(nodes.next().expect("a node"), i + 1).await;
        let path = format!("/api/v1/traces/{pid}/t-traced");
        let end = Instant::now() + Duration::from_secs(10);
        let ns = loop {
            let (s, b) = api(&router_of(&gs), "GET", &path, Value::Null).await;
            assert_eq!(s, 200, "{b}");
            let traces = b["traces"].as_array().cloned().unwrap_or_default();
            let mut ns: Vec<u64> = traces
                .iter()
                .filter_map(|t| t["data"]["n"].as_u64())
                .collect();
            ns.sort_unstable();
            if ns.len() == i + 2 || Instant::now() > end {
                break ns;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        };
        assert_eq!(ns, (0..=i as u64 + 1).collect::<Vec<_>>(), "{state:?}");
    }
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A configure that names no namespace, through a node whose catalog is from
/// before the move, finds the queue where it went: it does not take the
/// queue's row out of the catalog for a queue its old group no longer has,
/// which would free the name for a second queue.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_configure_through_an_old_catalog_keeps_the_queue_where_it_is() {
    let dir = scratch("moved-configure");
    let gs = open_groups(&dir, 50).await;
    orders_in(&gs, 1).await;
    let mut nodes = nodes_that_know(&gs, LEFT_COPIES.len()).await;
    let sp = moves(&gs, "m-configure", 1, 2).await;
    for state in LEFT_COPIES {
        left_as(&gs, &sp, state).await;
        let node = nodes.next().expect("a node");
        let body = json!({"queue": "billing.orders", "options": {"leaseTime": 77}});
        let got = asked(&node, "POST", "/api/v1/configure", &body).await;
        let row = kv(
            &*gs[0],
            json!([{"op": "get", "ns": "queen-catalog", "key": "q/billing.orders"}]),
        )
        .await
        .expect("the catalog");
        assert_eq!(
            row[0]["value"]["namespace"], "billing",
            "{state:?}: the queue's row after {got:?}: {row:?}"
        );
        let path = "/api/v1/resources/queues/billing.orders";
        let second = asked(&*gs[0], "GET", path, &Value::Null).await;
        assert!(
            second.is_err(),
            "{state:?}: made again in group 0: {second:?}"
        );
        let (s, b) = api(&router_of(&gs), "GET", path, Value::Null).await;
        assert_eq!(s, 200, "{state:?}: {b}");
        assert_eq!(b["partitions"].as_array().map(Vec::len), Some(2), "{b}");
    }
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// One call that names queues of two namespaces, of which one moved, through
/// a node whose catalog is from before the move: every entry is answered
/// where its queue lives, in the order asked.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_read_of_two_namespaces_follows_the_one_that_moved() {
    let dir = scratch("moved-one-of-two");
    let gs = open_groups(&dir, 50).await;
    orders_in(&gs, 1).await;
    let (s, b) = api(
        &*gs[0],
        "POST",
        "/api/v1/configure",
        json!({"queue": "plain"}),
    )
    .await;
    assert!(s < 300, "configure plain: {b}");
    push(
        &*gs[0],
        json!([item("plain", "p0", 0), item("plain", "p0", 1)]),
    )
    .await
    .expect("push");
    // Asked of plain, of billing.orders, and of plain again.
    let entries = |what: &str, asks: [i64; 3]| {
        let of = |q: &str, ask: i64| json!({"queue": q, "partition": "p0", what: ask});
        json!({ "consumerGroup": "g",
                "entries": [of("plain", asks[0]), of("billing.orders", asks[1]),
                            of("plain", asks[2])] })
    };
    let calls = [
        ("/api/v1/fetch", entries("offset", [1, 1, 0])),
        ("/api/v1/fetch/offsets", entries("timestamp", [0, 0, 1])),
        ("/api/v1/consumer-groups/positions", entries("x", [0, 0, 0])),
    ];
    let mut nodes = nodes_that_know(&gs, LEFT_COPIES.len() * (calls.len() + 2)).await;
    let sp = moves(&gs, "m-two", 1, 2).await;
    more_orders(&gs, 2, &[100, 101]).await;
    for state in LEFT_COPIES {
        left_as(&gs, &sp, state).await;
        for (path, body) in &calls {
            let one = |i: usize, g: usize| {
                let mut b = body.clone();
                b["entries"] = json!([body["entries"][i].clone()]);
                let g = gs[g].clone();
                async move { asked(&*g, "POST", path, &b).await.expect("direct")["entries"][0].clone() }
            };
            let want = json!([one(0, 0).await, one(1, 2).await, one(2, 0).await]);
            let node = nodes.next().expect("a node");
            let got = asked(&node, "POST", path, body).await;
            let got = got.map(|v| v["entries"].clone());
            assert_eq!(got, Ok(want), "{state:?} {path}");
        }
        // The same record asked for twice is answered once, as by one group.
        let (path, _) = &calls[0];
        let node = nodes.next().expect("a node");
        let got = asked(&node, "POST", path, &entries("offset", [1, 1, 1])).await;
        let got = got.map(|v| v["entries"].as_array().map(Vec::len));
        assert_eq!(got, Ok(Some(2)), "{state:?}: a repeated entry");
        let ask = |queue: &str| crate::rsm::facade::ChangedAsk {
            queue: queue.into(),
            since_us: None,
            after: None,
            limit: 10,
        };
        let node = nodes.next().expect("a node");
        let asks = vec![ask("plain"), ask("billing.orders")];
        let got = node.partitions_changed(ctx(), asks).await.expect("changed");
        let plain = gs[0].partitions_changed(ctx(), vec![ask("plain")]).await;
        let orders = gs[2]
            .partitions_changed(ctx(), vec![ask("billing.orders")])
            .await;
        let want = vec![
            plain.expect("plain").entries[0].clone(),
            orders.expect("orders").entries[0].clone(),
        ];
        assert_eq!(got.entries, want, "{state:?}: changed partitions");
    }
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A queue that is nowhere is answered as unknown, in the words of each
/// call, wherever the catalog sends the call: a namespace's own group says
/// so only once the tenant's catalog was read again, and does not send the
/// call around until it is given up.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_queue_that_is_nowhere_is_unknown_everywhere() {
    use crate::rsm::store::TypedReads;
    let dir = scratch("nowhere");
    let gs = open_groups(&dir, 50).await;
    orders_in(&gs, 1).await;
    // A queue whose row stayed in the catalog as it was deleted in its group
    // (the row's removal is a call of its own, and may fail).
    let r = router_of(&gs);
    let (s, b) = api(
        &r,
        "POST",
        "/api/v1/configure",
        json!({"queue": "billing.gone", "namespace": "billing"}),
    )
    .await;
    assert!(s < 300, "configure: {b}");
    let path = "/api/v1/resources/queues/billing.gone?force=true";
    let (s, b) = api(&*gs[1], "DELETE", path, Value::Null).await;
    assert!(s < 300, "delete in its group: {b}");
    let end = Instant::now() + Duration::from_secs(10);
    while gs[1].with_store_for_test(|r| Ok(r.queue(TENANT, "billing.gone")?.is_some())) {
        assert!(Instant::now() < end, "the queue is still there");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    for q in ["billing.gone", "never-made"] {
        for (what, r) in [("a node that knows", &r), ("a new node", &router_of(&gs))] {
            for path in [
                format!("/api/v1/resources/queues/{q}"),
                format!("/api/v1/status/queues/{q}"),
                format!("/api/v1/resources/queues/{q}/sizes"),
            ] {
                let (s, b) = api(r, "GET", &path, Value::Null).await;
                assert_eq!(s, 404, "{what}: GET {path}: {b}");
            }
            let entry = json!({"queue": q, "partition": "p0", "offset": 0, "timestamp": 0});
            let body = json!({"consumerGroup": "g", "entries": [entry]});
            for path in ["/api/v1/fetch", "/api/v1/fetch/offsets"] {
                let (s, b) = api(r, "POST", path, body.clone()).await;
                let error = &b["entries"][0]["error"];
                assert_eq!(
                    (s, error.as_str()),
                    (200, Some("UNKNOWN_TOPIC_OR_PARTITION")),
                    "{what}: {path}: {b}"
                );
            }
            let path = "/api/v1/consumer-groups/positions";
            let (s, b) = api(r, "POST", path, body.clone()).await;
            assert_eq!(s, 200, "{what}: {path}: {b}");
            assert_eq!(b["entries"][0]["offset"], Value::Null, "{what}: {b}");
            let path = format!("/api/v1/messages?queue={q}");
            let (s, b) = api(r, "GET", &path, Value::Null).await;
            assert_eq!((s, b["messages"].as_array().map(Vec::len)), (200, Some(0)));
        }
    }
    // And a pop of the deleted one finds nothing, at once.
    assert_eq!(
        pop(&r, "billing.gone", Some("g"), 1).await.expect("pop"),
        Value::Null
    );
    drop(r);
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// What a tenant has is counted once while the copy a move left is kept: the
/// lists and sums joined from every group are what they were before the move.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn what_a_tenant_has_is_counted_once_during_the_keep_time() {
    counted_once("billing").await;
}

/// The same when its home moves, for a queue whose namespace no row places:
/// it goes with the home. Until 2026-12-22 the group it went to counted every
/// message of such a queue twice: as the counters' rows it was given, and as
/// the messages it took in.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn what_a_tenant_has_is_counted_once_when_its_home_moves() {
    counted_once("").await;
}

/// A namespace that leaves the old home while that one still keeps the copy
/// of its tenant's home: the end of the home's keep time takes nothing of it.
/// Until 2026-12-23 it took the namespace's row: nobody could clean up the
/// copy the namespace left, nor bring the namespace back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_old_homes_cleanup_keeps_the_rows_of_the_moves_it_is_a_side_of() {
    let dir = scratch("home-cleanup-beside");
    let gs = open_groups(&dir, 50).await;
    let place = json!({"group": 0});
    let (s, b) = api(&router_of(&gs), "PUT", "/api/v1/namespaces/billing", place).await;
    assert!(s < 300, "billing is placed in the home's group: {s} {b}");
    orders_in(&gs, 0).await;
    let home = moves_of(&gs, "m-home", "", 0, 1).await;
    let new_home = |from: usize, to: usize| MoveGroups {
        home: gs[1].clone(),
        ..groups_of(&gs, from, to)
    };
    let go = |id: &'static str, from: usize, to: usize| {
        let (g, sp) = (new_home(from, to), spec(id, "billing", from, to));
        async move {
            let out = mover::run(&g, sp.clone(), MoveOptions::default(), &|_p| {}).await;
            out.unwrap_or_else(|e| panic!("{id}: {} {}", e.code, e.message));
            sp
        }
    };
    let away = go("m-away", 0, 2).await;
    let kept = owner_row(&*gs[0], "billing").await;
    left_as(&gs, &home, LeftCopy::Gone).await;
    assert_eq!(
        owner_row(&*gs[0], "billing").await,
        kept,
        "the row of the copy billing left"
    );
    left_as(&gs, &away, LeftCopy::Gone).await;
    assert_eq!(
        rows_of(&gs[0], "billing"),
        HashMap::new(),
        "billing's copy is gone"
    );
    go("m-back", 2, 0).await;
    let got = pop_p0(&router_of(&gs), "all", 1_000).await;
    let n = got["messages"].as_array().map_or(0, Vec::len);
    assert_eq!(n, 20, "billing's messages, back where they were");
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A tenant's home moves to where a namespace stayed whose own move was called
/// off. The call-off uses the move's version up where the namespace lives, and
/// the home is not told. Until 2026-12-23 the home's move compared the two
/// versions, and failed (`copy_differs`) each time for good.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_home_moves_to_where_a_called_off_move_left_a_namespace() {
    let dir = scratch("home-after-a-call-off");
    let gs = open_groups(&dir, 50).await;
    orders_in(&gs, 1).await;
    let off = MoveSpec {
        version: 2,
        ..spec("m-off", "billing", 1, 2)
    };
    let freeze = MoveOp::Freeze {
        spec: off.clone(),
        max_ms: 60_000,
    };
    for op in [freeze, MoveOp::Thaw { spec: off }] {
        let out = gs[1].moving(ctx(), MoveReq::Write(op)).await;
        out.expect("a freeze and its call-off");
    }
    let told = owner_row(&*gs[0], "billing").await.expect("a placement");
    let own = owner_row(&*gs[1], "billing").await.expect("its own row");
    assert!(own.version > told.version, "home {told:?}, billing {own:?}");
    moves_of(&gs, "m-home", "", 0, 1).await;
    assert_eq!(owner_row(&*gs[1], "billing").await, Some(own));
    let got = pop_p0(&router_of(&gs), "all", 1_000).await;
    let n = got["messages"].as_array().map_or(0, Vec::len);
    assert_eq!(n, 20, "billing's messages, beside the home now");
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// The copy of a home whose move was called off goes whole, with the rows of a
/// namespace that left for elsewhere while the home was copied. The home's row
/// of where it went came after them, and hid them from the drop for as long as
/// it was here: until 2026-12-23 that was the end of the drop, and neither the
/// home nor the namespace could come here any more (`namespace_has_data`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_called_off_home_leaves_nothing_of_a_namespace_that_went_elsewhere() {
    use crate::rsm::moving::{OwnerRow, WireRow};
    use crate::rsm::store::{keys, rows, Keyspace};
    let dir = scratch("home-off-elsewhere");
    let gs = open_groups(&dir, 50).await;
    let g1: &dyn Rsm = &*gs[1];
    let kv_row = |ns: &str, key: &str, value: Value| WireRow {
        ks: Keyspace::Kv.slot() as u8,
        key: keys::kv(TENANT, ns, key),
        value: Some(serde_bytes::ByteBuf::from(rows::kv_encode(&rows::KvRow {
            value: value.to_string().into_bytes(),
            version: 1,
            expires_at_us: None,
            created_at_us: 1,
            updated_at_us: 1,
        }))),
    };
    let went = OwnerRow::active(2, 2).to_json();
    let sp = spec("m-home", "", 0, 1);
    let write = |op: MoveOp| g1.moving(ctx(), MoveReq::Write(op));
    let arrive = |id: &str| MoveOp::Arrive {
        spec: spec(id, "", 0, 1),
        aliases: Vec::new(),
    };
    write(arrive("m-home")).await.expect("the home arrives");
    for row in [
        kv_row("rates", "eur", json!(1)),
        kv_row(crate::namespaces::CATALOG_KV_NS, "ns/rates", went),
    ] {
        let import = MoveOp::Import {
            spec: sp.clone(),
            rows: vec![row],
            appends: Vec::new(),
        };
        write(import).await.expect("a page of the home");
    }
    assert_eq!(rows_of(&gs[1], "rates").len(), 1, "a row of rates came");
    let end = Instant::now() + Duration::from_secs(20);
    while owner_row(g1, "").await.is_some() {
        assert!(Instant::now() < end, "the drop ends");
        let op = MoveOp::DropArrived {
            spec: sp.clone(),
            limit: 100,
        };
        match write(op).await {
            Ok(_) | Err(RsmError::Retry { .. }) => {}
            Err(e) => panic!("the drop: {e}"),
        }
    }
    assert_eq!(rows_of(&gs[1], "rates"), HashMap::new(), "nothing of rates");
    assert_eq!(owner_row(g1, "rates").await, None, "nor the word of it");
    write(arrive("m-again"))
        .await
        .expect("the home comes again");
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A tenant's home and a namespace of it never come to one sub-cluster at the
/// same time, whichever is first, and with the first one's command still on
/// its way. The home's copy holds the rows of each namespace that no row
/// places at its source: a page of it landed on the namespace's own rows, live
/// there by then (2026-12-23: two nodes started the two moves at once, and 38
/// confirmed increments were gone).
#[test]
fn a_home_and_a_namespace_of_its_tenant_never_come_together() {
    use crate::namespaces::GroupPlace;
    use crate::rsm::dedup::DedupFront;
    use crate::rsm::planner::catalog::{CatalogCommand, CatalogOp};
    use crate::rsm::planner::{Overlay, PlanConfig, Planner};
    use crate::rsm::state::Committed;
    use crate::rsm::store::{meta, Store, TypedReads, TypedWrites, Writes};
    use crate::rsm::tests::planner_harness as h;
    let cell = h::Cell::new("home-and-namespace");
    let version = u32::from(crate::rsm::effect::VERSION_10);
    {
        let mut w = cell.node.store().write().expect("write");
        w.set_meta_u32(meta::CLUSTER_VERSION, version)
            .expect("cluster version");
        w.commit().expect("commit");
    }
    let front = DedupFront::disabled();
    for (first, second) in [("", "rates"), ("rates", "")] {
        let cfg = PlanConfig {
            place: GroupPlace {
                group: 1,
                tenant_groups: 1,
                pins: Arc::new(HashMap::new()),
            },
            owners: Arc::new(crate::rsm::moving::OwnerStates::new()),
            cycle_cluster_version: Some(version),
            ..PlanConfig::default()
        };
        let read = cell.node.store().read(|r| {
            let p = Planner::new(Committed::new(r), 1_000_000, cfg, &front, None);
            let mut ov = Overlay::new(r.next_pid()?, r.kv_version_next()?);
            let arrive = |ov: &mut Overlay, id: &str, ns: &str| {
                let spec = MoveSpec {
                    version: 2,
                    ..spec(id, ns, 0, 1)
                };
                let aliases = Vec::new();
                p.plan_move(ov, TENANT, &MoveOp::Arrive { spec, aliases })
            };
            arrive(&mut ov, "m-first", first).expect("the first arrives");
            let out = arrive(&mut ov, "m-second", second);
            let code = out.err().map(|e| e.code);
            let running = Some("move_running".to_string());
            assert_eq!(code, running, "{second:?} after {first:?}");
            if first.is_empty() {
                let place = CatalogCommand {
                    request_id: h::rid(9),
                    tenant: TENANT.into(),
                    op: CatalogOp::Place {
                        namespace: "rates".into(),
                        group: 1,
                    },
                };
                let out = p.plan_catalog(&mut ov, &place);
                let waits = out.err().is_some_and(|e| e.retryable);
                assert!(waits, "a placement waits for the home");
            }
            Ok(())
        });
        read.expect("read");
    }
}

/// A namespace moves to the sub-cluster its tenant's home has just left, which
/// still keeps the home's copy. The partitions and groups of a queue say whose
/// they are by its row, which comes with them. Until 2026-12-23 they were
/// judged before it was there, as the home's, gone from there: every member of
/// the sub-cluster refused the entry and stopped, again at each start.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_namespace_moves_to_where_its_tenants_home_has_just_left() {
    let dir = scratch("in-after-the-home");
    let gs = open_groups(&dir, 50).await;
    orders_in(&gs, 1).await;
    moves_of(&gs, "m-home", "", 0, 1).await;
    let groups = MoveGroups {
        home: gs[1].clone(),
        ..groups_of(&gs, 1, 0)
    };
    let sp = spec("m-in", "billing", 1, 0);
    let out = mover::run(&groups, sp, MoveOptions::default(), &|_p| {}).await;
    drop(groups);
    let health = gs[0].health().to_json();
    out.unwrap_or_else(|e| panic!("{} {}; the group: {health}", e.code, e.message));
    let got = pop_p0(&router_of(&gs), "all", 1_000).await;
    let n = got["messages"].as_array().map_or(0, Vec::len);
    assert_eq!(n, 20, "billing's messages, where the home was");
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A timer outlives its queue, and makes it again when it fires. In a group
/// that the tenant's home has just left that write is not for the group to
/// make, and it goes on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_timer_of_a_deleted_queue_stops_no_sub_cluster() {
    let dir = scratch("timer-of-a-deleted");
    let gs = open_groups(&dir, 50).await;
    let r = router_of(&gs);
    let (s, b) = api(&r, "PUT", "/api/v1/namespaces/billing", json!({"group": 0})).await;
    assert!(s < 300, "billing is placed in the home's group: {s} {b}");
    orders_in(&gs, 0).await;
    let timer = |key: &str, ms: u64| {
        json!({"op": "schedule", "queue": "billing.orders", "timerKey": key,
               "delayMs": ms, "txn": format!("tm-{key}"), "payload": "e30="})
    };
    let timers = crate::rsm::facade::TimersReq {
        ops: vec![timer("soon", 1_500), timer("cancelled", 600_000)],
        producer_sub: None,
    };
    gs[0].timers_apply(ctx(), timers).await.expect("timers");
    let queue = "/api/v1/resources/queues/billing.orders";
    let (s, b) = api(&r, "DELETE", queue, Value::Null).await;
    assert!(s < 300, "the queue goes: {s} {b}");
    moves_of(&gs, "m-home", "", 0, 1).await;
    let cancel = crate::rsm::facade::TimersReq {
        ops: vec![json!({"op": "cancel", "queue": "billing.orders", "timerKey": "cancelled"})],
        producer_sub: None,
    };
    let cancelled = gs[0].timers_apply(ctx(), cancel).await;
    tokio::time::sleep(Duration::from_millis(3_000)).await;
    let place = crate::rsm::planner::catalog::CatalogOp::Place {
        namespace: "ledger".into(),
        group: 0,
    };
    let next = gs[0].catalog_change(ctx(), place).await;
    let health = gs[0].health().to_json();
    next.unwrap_or_else(|e| panic!("the group goes on: {e}; {health}; {cancelled:?}"));
    drop(r);
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// An import with a row that is not for this group to take now (here of a
/// namespace that left it) is refused before it is proposed: the move fails,
/// and the sub-cluster goes on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_import_of_what_is_not_its_own_stops_no_sub_cluster() {
    let dir = scratch("import-of-another");
    let gs = open_groups(&dir, 50).await;
    orders_in(&gs, 1).await;
    moves_of(&gs, "m-out", "billing", 1, 0).await;
    let sp = spec("m-rates", "rates", 0, 1);
    let g1: &dyn Rsm = &*gs[1];
    let arrive = MoveOp::Arrive {
        spec: sp.clone(),
        aliases: Vec::new(),
    };
    let write = |op: MoveOp| g1.moving(ctx(), MoveReq::Write(op));
    write(arrive).await.expect("rates arrives");
    let foreign = gs[0].with_store_for_test(|r| {
        let key = crate::rsm::store::keys::queues(TENANT, "billing.orders");
        let queues = crate::rsm::store::Keyspace::Queues.slot() as u8;
        crate::rsm::moving::rows_at(r, vec![(queues, key)])
    });
    let import = MoveOp::Import {
        spec: sp,
        rows: foreign,
        appends: Vec::new(),
    };
    let out = write(import).await;
    assert!(
        matches!(out, Err(RsmError::Retry { .. })),
        "a row of billing, which left: {out:?}"
    );
    let place = crate::rsm::planner::catalog::CatalogOp::Place {
        namespace: "ledger".into(),
        group: 1,
    };
    let next = g1.catalog_change(ctx(), place).await;
    let health = g1.health().to_json();
    next.unwrap_or_else(|e| panic!("the group goes on: {e}; {health}"));
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A group accepts a namespace before its tenant's home places it there. One
/// that the home then placed elsewhere (two nodes placed it at once) lives
/// where the home says, also once the home moves to the group that accepted
/// it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_placement_its_home_never_took_is_void_where_the_home_goes() {
    use crate::rsm::planner::catalog::CatalogOp;
    let dir = scratch("home-over-a-claim");
    let gs = open_groups(&dir, 50).await;
    let place = |at: usize, group: u32| {
        let g = gs[at].clone();
        async move {
            let namespace = "rates".to_string();
            let op = CatalogOp::Place { namespace, group };
            g.catalog_change(ctx(), op).await.expect("placed");
        }
    };
    place(1, 1).await;
    place(2, 2).await;
    place(0, 2).await;
    moves_of(&gs, "m-home", "", 0, 1).await;
    let row = owner_row(&*gs[1], "rates").await.expect("a placement");
    assert_eq!((row.group, row.version), (2, 1), "{row:?}");
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A tenant's home takes along what it says of the tenant's other namespaces,
/// and writes it over nobody's own row: a namespace that lives in the group
/// the home goes to is served there all along, while the home is copied, once
/// the move is called off, and after it. Until 2026-12-23 the home's word
/// replaced the owner's row: of a namespace whose own move had left a kept
/// copy at home it said "left", the call-off deleted it, and the namespace was
/// served nowhere.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_home_move_leaves_the_rows_of_those_that_live_where_it_goes() {
    let dir = scratch("home-beside-owners");
    let gs = open_groups(&dir, 50).await;
    orders_in(&gs, 0).await;
    let left = moves_of(&gs, "m-billing", "billing", 0, 1).await;
    let own = owner_row(&*gs[1], "billing").await;
    let mut n = 100;
    let mut wrong = Vec::new();
    for (id, kept, ends) in [
        ("m-home-kept", true, "move_running"),
        ("m-home-cancelled", false, "cancelled"),
        ("m-home", false, ""),
    ] {
        if !kept {
            left_as(&gs, &left, LeftCopy::Gone).await;
        }
        let groups = groups_of(&gs, 0, 1);
        let hook = Arc::new((tokio::sync::Notify::new(), tokio::sync::Notify::new()));
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let asks = stop.clone();
        let opts = MoveOptions {
            before_freeze: Some(hook.clone()),
            cancelled: Some(Arc::new(move || {
                asks.load(std::sync::atomic::Ordering::SeqCst)
            })),
            ..MoveOptions::default()
        };
        let mv = mover::run(&groups, spec(id, "", 0, 1), opts, &|_p| {});
        tokio::pin!(mv);
        tokio::select! {
            r = &mut mv => panic!("{id}: ended before its freeze: {:?}", r.map_err(|e| e.message)),
            _ = hook.0.notified() => {}
        }
        let served = |when: &'static str, n: u64| {
            let gs = gs.clone();
            async move {
                let row = owner_row(&*gs[1], "billing").await;
                let items = json!([item("billing.orders", "p0", n)]);
                let pushed = push(&router_of(&gs), items).await;
                let ok = matches!(&pushed, Ok(r) if r[0]["status"] == "queued");
                (when, row, ok, cut(&pushed))
            }
        };
        let mut seen = vec![served("copied", n).await];
        stop.store(ends == "cancelled", std::sync::atomic::Ordering::SeqCst);
        hook.1.notify_one();
        let out = mv.await;
        let ended = out.as_ref().map_or_else(|e| e.code.as_str(), |_| "");
        assert_eq!(
            ended,
            ends,
            "{id}: {:?}",
            out.as_ref().err().map(|e| &e.message)
        );
        seen.push(served("over", n + 1).await);
        n += 2;
        for (when, row, ok, pushed) in seen {
            if row != own {
                wrong.push(format!("{id}, {when}: its row is {row:?}"));
            }
            if !ok {
                wrong.push(format!("{id}, {when}: a push to it: {pushed}"));
            }
        }
        assert!(
            wrong.is_empty(),
            "billing is {own:?}:\n{}",
            wrong.join("\n")
        );
    }
    let got = pop_p0(&router_of(&gs), "all", 1_000).await;
    let got: Vec<u64> = got["messages"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|m| m["data"]["n"].as_u64())
        .collect();
    let want: Vec<u64> = (0..20).chain(100..n).collect();
    assert_eq!(got, want, "billing's messages, each once and in order");
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A namespace moves to the group of its tenant's home, while the home moves to
/// the group it leaves. Until the namespace is there, its row at home says that
/// it comes, at the version it will have: it still lives where it was, at the
/// version before, and the home tells the other group nothing new. Until
/// 2026-12-23 the home's word went over that group's own row: of a namespace it
/// had given away it said "gone to this very group", and its copy stayed for
/// good.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_home_and_a_namespace_that_cross_keep_the_rows_of_the_group_it_leaves() {
    for dies in ["following", "givenAway"] {
        let dir = scratch("crossing");
        let gs = open_groups(&dir, 50).await;
        billing_in(&gs, 1).await;
        let stops_after = |step| MoveOptions {
            die_after: Some(step),
            ..MoveOptions::default()
        };
        let own = spec("m-billing", "billing", 1, 0);
        let groups = groups_of(&gs, 1, 0);
        let out = mover::run(&groups, own.clone(), stops_after(dies), &|_p| {}).await;
        out.expect_err("its driver dies");
        let before = owner_row(&*gs[1], "billing").await;

        let home = spec("m-home", "", 0, 1);
        let there = groups_of(&gs, 0, 1);
        let out = mover::run(&there, home, stops_after("following"), &|_p| {}).await;
        out.expect_err("its driver dies");
        let row = owner_row(&*gs[1], "billing").await;
        assert_eq!(
            row, before,
            "billing's row in the group it leaves, after {dies}"
        );
        drop((groups, there));
        close(gs).await;
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// `billing.orders` counted before and after namespace `ns` moves from group 0
/// to 1.
async fn counted_once(ns: &str) {
    let dir = scratch("counted-once");
    let gs = open_groups(&dir, 50).await;
    orders_in(&gs, 0).await;
    let paths = [
        "/api/v1/dlq",
        "/api/v1/messages?limit=1000",
        "/api/v1/resources/queues",
        "/api/v1/resources/partitions",
        "/api/v1/resources/namespaces",
        "/api/v1/resources/overview",
        "/api/v1/status/queues",
        "/api/v1/consumer-groups",
        "/api/v1/consumer-groups/g",
        "/api/v1/consumer-groups/lagging?minLagSeconds=0",
        "/api/v1/status",
        "/api/v1/status/analytics",
        "/api/v1/analytics/dlq-signatures",
        "/api/v1/analytics/dlq-signatures?queue=billing.orders",
        "/api/v1/analytics/partition-liveness?queue=billing.orders",
        "/api/v1/analytics/retention",
    ];
    // How many of each thing an answer has: the sizes of its lists, and its
    // counts.
    fn sizes(v: &Value, at: &str, out: &mut std::collections::BTreeMap<String, String>) {
        match v {
            Value::Array(a) => {
                out.insert(format!("{at}[]"), a.len().to_string());
                if let Some(first) = a.first() {
                    sizes(first, &format!("{at}[0]"), out);
                }
            }
            Value::Object(o) => {
                for (k, v) in o {
                    sizes(v, &format!("{at}.{k}"), out);
                }
            }
            Value::Number(n) => {
                out.insert(at.to_string(), n.to_string());
            }
            _ => {}
        }
    }
    let read = || async {
        let mut all = Vec::new();
        for path in paths {
            let mut m = std::collections::BTreeMap::new();
            match asked(&router_of(&gs), "GET", path, &Value::Null).await {
                Ok(v) => sizes(&v, "", &mut m),
                Err(e) => {
                    m.insert("error".into(), e);
                }
            }
            all.push(m);
        }
        all
    };
    // A group lags once what it has not read is a second old.
    tokio::time::sleep(Duration::from_millis(1_100)).await;
    let before = read().await;
    // There is a dead letter to be counted.
    let overview = paths.iter().position(|p| p.ends_with("/overview"));
    let dead = before[overview.expect("asked")].get(".messages.deadLetter");
    assert_eq!(dead.map(String::as_str), Some("1"), "in the overview");
    moves_of(&gs, "m-once", ns, 0, 1).await;
    // The catalog's own rows are new, and a time lag grows.
    let not_the_tenants = |k: &str| {
        let ends = [
            ".kvRows",
            ".kvBytes",
            "maxTimeLag",
            "timeLagSeconds",
            "time_lag_seconds",
        ];
        ends.iter().any(|end| k.ends_with(end))
    };
    // Some figures are sampled: they follow the move a moment later.
    let end = Instant::now() + Duration::from_secs(15);
    let wrong = loop {
        let after = read().await;
        let mut wrong = Vec::new();
        for (i, path) in paths.iter().enumerate() {
            for (k, v) in &before[i] {
                let now = after[i].get(k);
                if now != Some(v) && !not_the_tenants(k) {
                    wrong.push(format!("{path} {k}: {v} before the move, {now:?} after"));
                }
            }
        }
        if wrong.is_empty() || Instant::now() > end {
            break wrong;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    assert!(wrong.is_empty(), "counted twice:\n{}", wrong.join("\n"));
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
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
                             "delayMs": 1, "txn": "tm-now", "payload": "e30="}),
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
    use crate::rsm::tests::apply::cfg;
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
        cell.node.path(),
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
    assert!(!e.open, "{} {}", e.code, e.message);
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
    mover::watch(g, &*gs[g], &group, &|_| 0, &|_| false, 1000)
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

/// The driver sends a call again when no answer comes, and the first one may
/// still be on its way. An import and a clear that arrive once the two sides
/// were compared are refused: until 2026-12-23 the target took them until it
/// took the namespace, and served an older value, or no rows at all.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_copy_takes_nothing_more_once_it_was_compared() {
    let dir = scratch("late-import");
    let gs = open_groups(&dir, 50).await;
    let g0: &dyn Rsm = &*gs[0];
    billing_workload(g0).await;
    // The rows as an early pass of the copy reads them: `rate` is 2.
    let early = g0
        .moving(
            ctx(),
            MoveReq::Rows {
                tenant: TENANT.into(),
                namespace: "billing".into(),
                cursor: Default::default(),
                max_bytes: 4 << 20,
                at_least: 0,
                cut: Vec::new(),
            },
        )
        .await
        .expect("the source's rows");
    let MoveOut::Rows { mut rows, next, .. } = early else {
        panic!("rows answered something else");
    };
    assert!(next.is_none() && !rows.is_empty(), "one page");
    rows.retain(|r| r.ks != crate::rsm::store::Keyspace::Partitions.slot() as u8);
    kv(
        g0,
        json!([{"op": "put", "ns": "billing", "key": "rate", "value": {"v": 3}, "forever": true}]),
    )
    .await
    .expect("kv");
    let before = rows_of(&gs[0], "billing");
    let opts = MoveOptions {
        die_after: Some("givenAway"),
        ..MoveOptions::default()
    };
    let s = spec("m-late", "billing", 0, 1);
    let e = mover::run(&groups_of(&gs, 0, 1), s.clone(), opts, &|_p| {})
        .await
        .expect_err("the driver died");
    assert_eq!(e.code, mover::DRIVER_DIED, "{}", e.message);
    let import = MoveOp::Import {
        spec: s.clone(),
        rows,
        appends: Vec::new(),
    };
    let clear = MoveOp::Clear {
        spec: s,
        limit: 2_000,
        copy: 2,
    };
    let late = [
        write(&*gs[1], import).await.is_err(),
        write(&*gs[1], clear).await.is_err(),
    ];
    assert_eq!(watch(&gs, 1).await.taken, 1);
    let r = kv(
        &*gs[1],
        json!([{"op": "get", "ns": "billing", "key": "rate"}]),
    )
    .await
    .expect("the target serves it");
    assert_eq!(r[0]["value"], json!({"v": 3}), "the last value: {r:?}");
    assert_eq!(rows_of(&gs[1], "billing"), before, "every row is there");
    assert_eq!(late, [true, true], "a late import and a late clear");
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

/// Namespace `ns`'s owner row in group `g`.
pub(super) async fn owner_row(g: &dyn Rsm, ns: &str) -> Option<crate::rsm::moving::OwnerRow> {
    let req = MoveReq::Owner {
        tenant: TENANT.into(),
        namespace: ns.into(),
    };
    match until_answered(ctx(), |cx| g.moving(cx, req.clone())).await {
        Ok(MoveOut::Owner(o)) => o,
        other => panic!("an owner row of {ns:?}, not {other:?}"),
    }
}

/// [`mover::settle`], asked again while it drops a copy.
async fn settle(g: &MoveGroups, s: &MoveSpec) -> mover::Settled {
    let end = Instant::now() + Duration::from_secs(20);
    loop {
        let out = mover::settle(g, s, 1000)
            .await
            .unwrap_or_else(|e| panic!("{}: settle: {} {}", s.id, e.code, e.message));
        if out != mover::Settled::Pending {
            return out;
        }
        assert!(Instant::now() < end, "{}: the copy is dropped", s.id);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// The moves a driver can leave taken by their target, by what their source
/// is: the tenant's default group, another one, one that gives the namespace
/// back to the default group (a move, or an undo), and a tenant's whole home
/// (namespace "").
const TAKEN: [(&str, &str, usize, usize); 5] = [
    ("m-from-home", "billing", 0, 1),
    ("m-between", "billing", 1, 2),
    ("m-to-home", "billing", 1, 0),
    ("m-undo", "billing", 1, 0),
    ("m-home", "", 0, 1),
];

/// Move `(id, ns, from, to)` of [`TAKEN`], from a workload of its own, by a
/// driver that dies once the target took it. Its spec.
async fn dies_once_taken(
    gs: &[Arc<RaftFacade>],
    (id, ns, from, to): (&str, &str, usize, usize),
) -> MoveSpec {
    billing_workload(&*gs[0]).await;
    let there = spec("m-there", ns, 0, from);
    if from != 0 {
        mover::run(
            &groups_of(gs, 0, from),
            there.clone(),
            MoveOptions::default(),
            &|_p| {},
        )
        .await
        .unwrap_or_else(|e| panic!("{id}: move there: {} {}", e.code, e.message));
    }
    let dies = MoveOptions {
        die_after: Some("taken"),
        ..MoveOptions::default()
    };
    let s = spec(id, ns, from, to);
    let out = if id == "m-undo" {
        mover::undo(&groups_of(gs, 0, from), &there, id, dies, &|_p| {}).await
    } else {
        if from != 0 {
            let done = mover::cleanup(&*gs[0], &there, 1000).await;
            assert!(done.is_ok_and(|d| d), "{id}: the first copy goes");
        }
        mover::run(&groups_of(gs, from, to), s.clone(), dies, &|_p| {}).await
    };
    let e = out.expect_err("the driver died");
    assert_eq!(e.code, mover::DRIVER_DIED, "{id}: {}", e.message);
    s
}

/// Seen in Jepsen (mv-dlq-skip-step, 2026-12-21): a move was over, its
/// driver's last row never reached the catalog, and the source had cleaned up
/// its copy (its keep time was 20 s) when the catalog came to settle the move
/// a minute later. Neither the target's row nor the source's named the move
/// any more, and the catalog called it off: "nothing changed for clients".
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_move_its_target_took_is_settled_as_moved_after_the_source_cleaned_up() {
    let mut wrong = Vec::new();
    for case in TAKEN {
        let (id, ns, from, to) = case;
        let dir = scratch("settle-late");
        let gs = open_groups(&dir, 50).await;
        let s = dies_once_taken(&gs, case).await;
        let held = rows_of(&gs[to], ns);
        // The keep time is over: the source's copy goes.
        let done = mover::cleanup(&*gs[from], &s, 1000).await;
        assert!(done.is_ok_and(|d| d), "{id}: the source cleans up");
        let rows = format!(
            "source {:?}, target {:?}",
            owner_row(&*gs[from], ns).await,
            owner_row(&*gs[to], ns).await,
        );
        let g = groups_of(&gs, from, to);
        let said = [settle(&g, &s).await, settle(&g, &s).await];
        drop(g);
        if said != [mover::Settled::Moved; 2] {
            wrong.push(format!("{id}: {said:?} ({rows})"));
        } else {
            assert_eq!(
                rows_of(&gs[to], ns),
                held,
                "{id}: the target keeps its rows"
            );
            assert_eq!(
                owner_row(&*gs[0], ns).await.map(|o| o.group),
                Some(to),
                "{id}: the default group names the new owner"
            );
            let ok = push(&*gs[to], json!([item("billing.orders", "p0", 950)]))
                .await
                .unwrap_or_else(|e| panic!("{id}: push: {e:?}"));
            assert_eq!(ok[0]["status"], "queued", "{id}: the target serves it");
        }
        close(gs).await;
        let _ = std::fs::remove_dir_all(&dir);
    }
    assert!(
        wrong.is_empty(),
        "moved, but settled as:\n{}",
        wrong.join("\n")
    );
}

/// The give-away is decided in the source's log, and stays decided once the
/// source has cleaned up its copy: a target that was down all the keep time
/// (its driver too) takes the namespace when it is back, on its own or asked
/// by the catalog, and its KV versions go on from the source's.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_target_back_after_the_keep_time_takes_what_it_was_given() {
    for ns in ["billing", ""] {
        for alone in [true, false] {
            let what = format!("{ns:?}, on its own: {alone}");
            let dir = scratch("take-late");
            let gs = open_groups(&dir, 50).await;
            billing_workload(&*gs[0]).await;
            // Versions the target has not drawn: its counter is behind.
            for i in 0..50 {
                let op = json!([{"op": "put", "ns": "billing", "key": "drawn", "value": i,
                                 "forever": true}]);
                kv(&*gs[0], op).await.expect("put");
            }
            let get = json!([{"op": "get", "ns": "billing", "key": "drawn"}]);
            let drawn = kv(&*gs[0], get).await.expect("get")[0]["version"]
                .as_u64()
                .expect("a version");
            let s = spec("m-late", ns, 0, 1);
            let dies = MoveOptions {
                die_after: Some("givenAway"),
                ..MoveOptions::default()
            };
            let e = mover::run(&groups_of(&gs, 0, 1), s.clone(), dies, &|_p| {})
                .await
                .expect_err("the driver died");
            assert_eq!(e.code, mover::DRIVER_DIED, "{}", e.message);
            let done = mover::cleanup(&*gs[0], &s, 1000).await;
            assert!(done.is_ok_and(|d| d), "{what}: the source cleans up");
            if alone {
                let seen = watch(&gs, 1).await;
                assert_eq!((seen.taken, seen.dropped), (1, 0), "{what}: {seen:?}");
            }
            assert_eq!(
                settle(&groups_of(&gs, 0, 1), &s).await,
                mover::Settled::Moved,
                "{what}"
            );
            let ok = push(&*gs[1], json!([item("billing.orders", "p0", 950)]))
                .await
                .unwrap_or_else(|e| panic!("{what}: push: {e:?}"));
            assert_eq!(ok[0]["status"], "queued", "{what}: the target serves it");
            let put = json!([{"op": "put", "ns": "billing", "key": "drawn", "value": 99,
                              "expect": drawn, "forever": true}]);
            let put = kv(&*gs[1], put).await.expect("put at the target");
            assert!(
                put[0]["version"].as_u64().is_some_and(|v| v > drawn),
                "{what}: above version {drawn}: {put:?}"
            );
            close(gs).await;
            let _ = std::fs::remove_dir_all(&dir);
        }
    }
}

/// Write namespace `ns`'s owner row in group `g` as `change` makes it, and the
/// flag that goes with it, with no command of a move (`None`: no row).
pub(super) async fn set_owner_row(
    g: &RaftFacade,
    ns: &str,
    change: impl Fn(Value) -> Option<Value>,
) {
    use crate::rsm::store::{keys, rows, Keyspace, TypedReads};
    let key = format!("ns/{ns}");
    let row = g
        .with_store_for_test(|r| r.kv(TENANT, "queen-catalog", &key))
        .expect("an owner row");
    let now = change(serde_json::from_slice(&row.value).expect("json"));
    let state = now
        .as_ref()
        .and_then(crate::rsm::moving::OwnerRow::from_json)
        .and_then(|o| o.guarded().then_some(o.state).flatten());
    let flag = crate::rsm::effect::Effect::FlagSet {
        key: crate::rsm::moving::moving_flag(&crate::rsm::owner::NsKey::new(TENANT, ns)),
        value: crate::rsm::moving::moving_flag_value(state),
    };
    let row = crate::rsm::effect::ImportedRow {
        ks: Keyspace::Kv.slot() as u8,
        key: keys::kv(TENANT, "queen-catalog", &key),
        value: now.map(|v| {
            rows::kv_encode(&rows::KvRow {
                value: serde_json::to_vec(&v).expect("json"),
                ..row
            })
        }),
    };
    let e = crate::rsm::effect::Effect::ImportRows { rows: vec![row] };
    let write = |cx: ReqCtx| {
        let effects = vec![e.clone(), flag.clone()];
        async move { g.submit_effects_for_test(&cx, effects).await }
    };
    until_answered(ctx(), write).await.expect("write");
}

/// Namespace `ns` in group `g` as an older release's node took it: its row
/// does not name the move.
async fn as_an_older_release_took_it(g: &RaftFacade, ns: &str) {
    set_owner_row(g, ns, |mut v| {
        v.as_object_mut().expect("an object").remove("move");
        Some(v)
    })
    .await;
}

/// A namespace an older release's node took has no id on its row. Where the
/// two groups' rows still prove the move, it is settled as moved all the same.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_move_taken_by_an_older_release_is_settled_as_moved() {
    for case in TAKEN {
        let (id, ns, from, to) = case;
        let dir = scratch("settle-older");
        let gs = open_groups(&dir, 50).await;
        let s = dies_once_taken(&gs, case).await;
        as_an_older_release_took_it(&gs[to], ns).await;
        for kept in [true, false] {
            if !kept {
                let done = mover::cleanup(&*gs[from], &s, 1000).await;
                assert!(done.is_ok_and(|d| d), "{id}: the source cleans up");
            }
            assert_eq!(
                settle(&groups_of(&gs, from, to), &s).await,
                mover::Settled::Moved,
                "{id}, its source's copy kept: {kept}"
            );
        }
        close(gs).await;
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// A move that did not happen is called off, whatever its groups' rows still
/// say of an earlier one: the source took the namespace by a move of its own,
/// and the target owned it before.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_move_that_did_not_happen_is_settled_as_called_off() {
    // The namespace's moves, each `(from, to)`: the last one's driver dies.
    let cases: [(&str, &[(usize, usize)]); 4] = [
        ("billing", &[(0, 1)]),
        ("billing", &[(0, 1), (1, 0)]),
        ("billing", &[(0, 1), (1, 2), (2, 1)]),
        ("", &[(0, 1), (1, 0)]),
    ];
    for (ns, moves) in cases {
        let (&(from, to), before) = moves.split_last().expect("a move");
        for step in ["registered", "following", "frozen"] {
            for older in [false, true] {
                let what = format!("{ns:?} {moves:?}, dead at {step}, older: {older}");
                let dir = scratch("settle-off");
                let gs = open_groups(&dir, 50).await;
                billing_workload(&*gs[0]).await;
                for (i, &(a, b)) in before.iter().enumerate() {
                    let there = spec(&format!("m-before-{i}"), ns, a, b);
                    let g = groups_of(&gs, a, b);
                    mover::run(&g, there.clone(), MoveOptions::default(), &|_p| {})
                        .await
                        .unwrap_or_else(|e| panic!("{what}: {} {}", e.code, e.message));
                    let done = mover::cleanup(&*gs[a], &there, 1000).await;
                    assert!(done.is_ok_and(|d| d), "{what}: the first copy goes");
                    if older {
                        as_an_older_release_took_it(&gs[b], ns).await;
                    }
                }
                let held = rows_of(&gs[from], ns);
                let s = spec("m-off", ns, from, to);
                let dies = MoveOptions {
                    die_after: Some(step),
                    ..MoveOptions::default()
                };
                let g = groups_of(&gs, from, to);
                let e = mover::run(&g, s.clone(), dies, &|_p| {})
                    .await
                    .expect_err("the driver died");
                assert_eq!(e.code, mover::DRIVER_DIED, "{what}: {}", e.message);
                for _ in 0..2 {
                    assert_eq!(settle(&g, &s).await, mover::Settled::CalledOff, "{what}");
                }
                drop(g);
                assert_eq!(rows_of(&gs[from], ns), held, "{what}: the source keeps it");
                let ok = push(&*gs[from], json!([item("billing.orders", "p0", 950)]))
                    .await
                    .unwrap_or_else(|e| panic!("{what}: push: {e:?}"));
                assert_eq!(ok[0]["status"], "queued", "{what}: the source serves it");
                close(gs).await;
                let _ = std::fs::remove_dir_all(&dir);
            }
        }
    }
    // The default group restored, with the catalog, from before a move: it
    // has no row of the namespace again, so it owns it, and so does the
    // target. A new move there never got to its first row.
    for older in [false, true] {
        let dir = scratch("settle-two-owners");
        let gs = open_groups(&dir, 50).await;
        billing_workload(&*gs[0]).await;
        let there = spec("m-before", "billing", 0, 1);
        let g = groups_of(&gs, 0, 1);
        mover::run(&g, there, MoveOptions::default(), &|_p| {})
            .await
            .unwrap_or_else(|e| panic!("move: {} {}", e.code, e.message));
        if older {
            as_an_older_release_took_it(&gs[1], "billing").await;
        }
        set_owner_row(&gs[0], "billing", |_| None).await;
        let s = spec("m-off", "billing", 0, 1);
        assert_eq!(
            settle(&g, &s).await,
            mover::Settled::CalledOff,
            "two owners, the target's row an older release's: {older}"
        );
        drop(g);
        close(gs).await;
        let _ = std::fs::remove_dir_all(&dir);
    }
}

// ---------------------------------------------------------------------------
// Two copies while a namespace moves: neither goes before the other group has
// the namespace for good
// ---------------------------------------------------------------------------

type Reached =
    std::pin::Pin<Box<dyn std::future::Future<Output = Result<MoveOut, RsmError>> + Send>>;

/// A group as another sub-cluster reaches it: `way` makes each call of a move
/// to it, and what `way` answers is what the caller hears.
struct Through<G: ?Sized> {
    group: Arc<G>,
    way: Box<dyn Fn(Arc<G>, ReqCtx, MoveReq) -> Reached + Send + Sync>,
}

pub(super) fn through<G: Rsm + ?Sized + 'static>(
    group: &Arc<G>,
    way: impl Fn(Arc<G>, ReqCtx, MoveReq) -> Reached + Send + Sync + 'static,
) -> Arc<dyn Rsm> {
    Arc::new(Through {
        group: group.clone(),
        way: Box::new(way),
    })
}

/// `group`, that nobody reaches.
fn unreachable(group: &Arc<RaftFacade>) -> Arc<dyn Rsm> {
    through(group, |_, _, _| Box::pin(async { Err(RsmError::InDoubt) }))
}

#[async_trait::async_trait]
impl<G: Rsm + ?Sized + 'static> Rsm for Through<G> {
    async fn moving(&self, ctx: ReqCtx, req: MoveReq) -> Result<MoveOut, RsmError> {
        (self.way)(self.group.clone(), ctx, req).await
    }
    fn health(&self) -> crate::rsm::facade::RaftHealth {
        self.group.health()
    }
    async fn push(&self, _: ReqCtx, _: PushReq) -> Result<crate::rsm::facade::PushOut, RsmError> {
        Err(RsmError::Unsupported)
    }
    async fn pop_wildcard(
        &self,
        _: ReqCtx,
        _: PopReq,
    ) -> Result<crate::rsm::facade::PopOut, RsmError> {
        Err(RsmError::Unsupported)
    }
    async fn pop_pinned(
        &self,
        _: ReqCtx,
        _: crate::rsm::facade::PopPinnedReq,
    ) -> Result<crate::rsm::facade::PopOut, RsmError> {
        Err(RsmError::Unsupported)
    }
    async fn pop_discover(
        &self,
        _: ReqCtx,
        _: crate::rsm::facade::PopDiscoverReq,
    ) -> Result<crate::rsm::facade::PopOut, RsmError> {
        Err(RsmError::Unsupported)
    }
    async fn ack(&self, _: ReqCtx, _: AckReq) -> Result<crate::rsm::facade::AckOut, RsmError> {
        Err(RsmError::Unsupported)
    }
    async fn renew(
        &self,
        _: ReqCtx,
        _: crate::rsm::facade::RenewReq,
    ) -> Result<crate::rsm::facade::RenewOut, RsmError> {
        Err(RsmError::Unsupported)
    }
    async fn transaction(
        &self,
        _: ReqCtx,
        _: crate::rsm::facade::TxnReq,
    ) -> Result<crate::rsm::facade::TxnOut, RsmError> {
        Err(RsmError::Unsupported)
    }
    async fn dlq_head(
        &self,
        _: ReqCtx,
        _: crate::rsm::facade::DlqHeadReq,
    ) -> Result<crate::rsm::facade::DlqHeadOut, RsmError> {
        Err(RsmError::Unsupported)
    }
    async fn has_pending(
        &self,
        _: ReqCtx,
        _: crate::rsm::facade::PendingReq,
    ) -> Result<bool, RsmError> {
        Err(RsmError::Unsupported)
    }
    async fn depth(
        &self,
        _: ReqCtx,
        _: crate::rsm::facade::DepthReq,
    ) -> Result<crate::rsm::facade::DepthOut, RsmError> {
        Err(RsmError::Unsupported)
    }
}

/// [`watch`] in group `g`, which does not reach the groups of `silent`.
async fn watch_without(gs: &[Arc<RaftFacade>], g: usize, silent: &[usize]) -> mover::Watched {
    let handles: Vec<Arc<dyn Rsm>> = gs
        .iter()
        .enumerate()
        .map(|(n, f)| match silent.contains(&n) {
            true => unreachable(f),
            false => f.clone() as Arc<dyn Rsm>,
        })
        .collect();
    let group = move |n: usize| handles.get(n).cloned();
    mover::watch(g, &*gs[g], &group, &|_| 0, &|_| false, 1000)
        .await
        .unwrap_or_else(|e| panic!("watch {g}: {} {}", e.code, e.message))
}

/// The keep time of the copy of `ns` in group `g` is over.
async fn keep_time_over(g: &RaftFacade, ns: &str) {
    set_owner_row(g, ns, |mut v| {
        assert_eq!(v["state"], "moved", "a kept copy: {v}");
        v["keepUntilUs"] = json!(1);
        Some(v)
    })
    .await;
}

/// Group `g`'s watcher looks until it holds no row of `ns` and nothing is left
/// to do; it panics after 20 s with the copy still there.
async fn copy_goes(gs: &[Arc<RaftFacade>], g: usize, ns: &str) {
    let end = Instant::now() + Duration::from_secs(20);
    while watch(gs, g).await != mover::Watched::default() || !rows_of(&gs[g], ns).is_empty() {
        assert!(
            Instant::now() < end,
            "group {g} still holds {:?} of {ns:?}, its row {:?}",
            rows_of(&gs[g], ns),
            owner_row(&*gs[g], ns).await
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Move `billing` as `id` from `from` to `to`, whole.
async fn moves(gs: &[Arc<RaftFacade>], id: &str, from: usize, to: usize) -> MoveSpec {
    moves_of(gs, id, "billing", from, to).await
}

/// Move namespace `ns` as `id` from `from` to `to`, whole. `billing`, which
/// no row places while it is in the default group, goes with its tenant's
/// home (namespace "").
async fn moves_of(gs: &[Arc<RaftFacade>], id: &str, ns: &str, from: usize, to: usize) -> MoveSpec {
    let s = spec(id, ns, from, to);
    mover::run(
        &groups_of(gs, from, to),
        s.clone(),
        MoveOptions::default(),
        &|_p| {},
    )
    .await
    .unwrap_or_else(|e| panic!("{id}: {} {}", e.code, e.message));
    s
}

/// The group that group `g` names as the owner of `billing`, by its answer to a
/// push.
async fn sent_to(gs: &[Arc<RaftFacade>], g: usize) -> usize {
    let v = push(&*gs[g], json!([item("billing.orders", "p0", 9_999)]))
        .await
        .unwrap_or_else(|e| panic!("a push to group {g}: {e:?}"));
    let said = v[0]["error"].as_str().unwrap_or_default();
    WrongGroup::parse(said)
        .unwrap_or_else(|| panic!("group {g} sends it elsewhere: {v:?}"))
        .group
}

/// `billing` in group `from`, moved there when that is not the default group.
async fn billing_in(gs: &[Arc<RaftFacade>], from: usize) {
    billing_workload(&*gs[0]).await;
    if from != 0 {
        moves(gs, "m-there", 0, from).await;
        keep_time_over(&gs[0], "billing").await;
        copy_goes(gs, 0, "billing").await;
    }
}

/// Group `g` serves `billing`: it takes a push.
async fn serves(gs: &[Arc<RaftFacade>], g: usize, what: &str) {
    static N: AtomicU64 = AtomicU64::new(10_000);
    let n = N.fetch_add(1, Ordering::Relaxed);
    let ok = push(&*gs[g], json!([item("billing.orders", "p0", n)]))
        .await
        .unwrap_or_else(|e| panic!("{what}: a push to group {g}: {e:?}"));
    assert_eq!(ok[0]["status"], "queued", "{what}: group {g} serves it");
}

/// The keep time is over and the target has not taken the namespace: it was
/// down since the give-away, its driver too. The source keeps its copy until
/// the target says it has the namespace. It deleted it unasked (2026-12-22):
/// a source that is not the tenant's default group then had no row left that
/// says where the namespace went, the move was called off, and the target
/// dropped the only copy there was.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_source_keeps_its_copy_until_the_target_has_the_namespace() {
    for (from, to) in [(1, 2), (0, 1), (1, 0)] {
        let what = format!("{from} to {to}");
        let dir = scratch("keeps-until");
        let gs = open_groups(&dir, 50).await;
        billing_in(&gs, from).await;
        let before = rows_of(&gs[from], "billing");
        let s = spec("m-kept", "billing", from, to);
        let dies = MoveOptions {
            die_after: Some("givenAway"),
            ..MoveOptions::default()
        };
        let e = mover::run(&groups_of(&gs, from, to), s.clone(), dies, &|_p| {})
            .await
            .expect_err("the driver died");
        assert_eq!(e.code, mover::DRIVER_DIED, "{what}: {}", e.message);
        keep_time_over(&gs[from], "billing").await;
        for silent in [&[to][..], &[]] {
            for _ in 0..3 {
                let w = watch_without(&gs, from, silent).await;
                assert_eq!(w.cleaned, 0, "{what}, not reached {silent:?}: {w:?}");
            }
            assert_eq!(
                rows_of(&gs[from], "billing"),
                before,
                "{what}, not reached {silent:?}: the source keeps its copy"
            );
        }
        // The catalog comes to settle the move: it is done, not called off.
        assert_eq!(
            settle(&groups_of(&gs, from, to), &s).await,
            mover::Settled::Moved,
            "{what}"
        );
        assert_eq!(rows_of(&gs[to], "billing"), before, "{what}: every row");
        copy_goes(&gs, from, "billing").await;
        assert_eq!(
            rows_of(&gs[to], "billing"),
            before,
            "{what}: the target's stays"
        );
        serves(&gs, to, &what).await;
        close(gs).await;
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// The source gave the namespace away and its answer was lost: the driver took
/// the move for one that failed, thawed nothing and had the target drop its
/// copy, while the source's own went with its keep time (2026-12-22). The
/// source's row says what happened, so the move goes on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_move_goes_on_when_the_answer_of_its_give_away_is_lost() {
    for (from, to) in [(0, 1), (1, 2)] {
        let what = format!("{from} to {to}");
        let dir = scratch("unheard");
        let gs = open_groups(&dir, 50).await;
        billing_in(&gs, from).await;
        let before = rows_of(&gs[from], "billing");
        let g = MoveGroups {
            source: through(&gs[from], |g, ctx, req| {
                Box::pin(async move {
                    let unheard = matches!(req, MoveReq::Write(MoveOp::GiveAway { .. }));
                    let out = g.moving(ctx, req).await;
                    if unheard {
                        Err(RsmError::InDoubt)
                    } else {
                        out
                    }
                })
            }),
            ..groups_of(&gs, from, to)
        };
        let s = spec("m-unheard", "billing", from, to);
        let out = mover::run(&g, s, MoveOptions::default(), &|_p| {}).await;
        drop(g);
        assert_eq!(
            rows_of(&gs[to], "billing"),
            before,
            "{what}: the target has every row; the driver said {out:?}"
        );
        assert!(out.is_ok(), "{what}: {out:?}");
        serves(&gs, to, &what).await;
        assert_eq!(
            owner_row(&*gs[0], "billing").await.map(|o| o.group),
            Some(to),
            "{what}: the default group names the new owner"
        );
        close(gs).await;
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// The same, and the source is not heard again: whether it gave the namespace
/// away is not known, so the target drops nothing. The catalog settles the
/// move once the source answers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_copy_stays_while_its_source_does_not_say_what_it_decided() {
    // What the source heard last, and how the move ends.
    for (gave_away, ends) in [
        (true, mover::Settled::Moved),
        (false, mover::Settled::CalledOff),
    ] {
        let what = format!("gave it away: {gave_away}");
        let dir = scratch("not-heard");
        let gs = open_groups(&dir, 50).await;
        billing_workload(&*gs[0]).await;
        let before = rows_of(&gs[0], "billing");
        let gone = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let g = MoveGroups {
            source: through(&gs[0], move |g, ctx, req| {
                let gone = gone.clone();
                Box::pin(async move {
                    if matches!(req, MoveReq::Write(MoveOp::GiveAway { .. })) {
                        gone.store(true, Ordering::SeqCst);
                        if gave_away {
                            g.moving(ctx, req).await.expect("the give-away");
                        }
                        return Err(RsmError::InDoubt);
                    }
                    if gone.load(Ordering::SeqCst) {
                        return Err(RsmError::InDoubt);
                    }
                    g.moving(ctx, req).await
                })
            }),
            ..groups_of(&gs, 0, 1)
        };
        let s = spec("m-not-heard", "billing", 0, 1);
        let e = mover::run(&g, s.clone(), MoveOptions::default(), &|_p| {})
            .await
            .expect_err("nobody says how it ended");
        drop(g);
        assert!(e.open, "{what}: not over: {} {}", e.code, e.message);
        assert_eq!(
            rows_of(&gs[1], "billing"),
            before,
            "{what}: the target keeps its copy; the driver said {} {}",
            e.code,
            e.message
        );
        assert_eq!(settle(&groups_of(&gs, 0, 1), &s).await, ends, "{what}");
        let (owner, other) = if gave_away { (1, 0) } else { (0, 1) };
        assert_eq!(rows_of(&gs[owner], "billing"), before, "{what}");
        serves(&gs, owner, &what).await;
        if !gave_away {
            assert!(rows_of(&gs[other], "billing").is_empty(), "{what}");
        }
        close(gs).await;
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// The catalog settles a move whose driver it takes for dead, and the driver
/// lives, cut off from the catalog only. It goes on right after any of the
/// calls the settling makes to the source: it freezes the namespace and gives
/// it away, and only then is the settling answered. One group ends with the
/// namespace, whole.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_move_settled_while_its_driver_goes_on_ends_with_one_owner() {
    use tokio::sync::Notify;
    let mut wrong = Vec::new();
    for (from, to) in [(0, 1), (1, 2)] {
        // What the driver is about to ask when the catalog comes.
        for freezes in [true, false] {
            for after in 1..=4 {
                let asks = if freezes { "to freeze" } else { "to give away" };
                let what = format!("{from} to {to}, about {asks}, goes on after call {after}");
                let dir = scratch("two-hands");
                let gs = open_groups(&dir, 50).await;
                billing_in(&gs, from).await;
                let before = rows_of(&gs[from], "billing");
                let s = spec("m-two", "billing", from, to);
                let (there, go) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
                let over = Arc::new(Notify::new());
                let driver = {
                    let (there, go) = (there.clone(), go.clone());
                    let g = MoveGroups {
                        source: through(&gs[from], move |g, ctx, req| {
                            let (there, go) = (there.clone(), go.clone());
                            Box::pin(async move {
                                let stops = match &req {
                                    MoveReq::Write(MoveOp::Freeze { .. }) => freezes,
                                    MoveReq::Write(MoveOp::GiveAway { .. }) => !freezes,
                                    _ => false,
                                };
                                if stops {
                                    there.notify_one();
                                    go.notified().await;
                                }
                                g.moving(ctx, req).await
                            })
                        }),
                        ..groups_of(&gs, from, to)
                    };
                    let (s, over) = (s.clone(), over.clone());
                    tokio::spawn(async move {
                        let dies = MoveOptions {
                            die_after: Some("givenAway"),
                            ..MoveOptions::default()
                        };
                        let out = mover::run(&g, s, dies, &|_p| {}).await;
                        over.notify_one();
                        out.expect_err("it stops at the give-away at the latest")
                            .code
                    })
                };
                there.notified().await;
                let calls = Arc::new(AtomicU64::new(0));
                let g = {
                    let (go, over) = (go.clone(), over.clone());
                    MoveGroups {
                        source: through(&gs[from], move |g, ctx, req| {
                            let (go, over, calls) = (go.clone(), over.clone(), calls.clone());
                            Box::pin(async move {
                                let n = calls.fetch_add(1, Ordering::SeqCst) + 1;
                                let out = g.moving(ctx, req).await;
                                if n == after {
                                    go.notify_one();
                                    over.notified().await;
                                }
                                out
                            })
                        }),
                        ..groups_of(&gs, from, to)
                    }
                };
                let said = settle(&g, &s).await;
                drop(g);
                go.notify_one();
                let driver = driver.await.expect("the driver");
                // The groups finish alone.
                for _ in 0..3 {
                    for g in [from, to] {
                        watch(&gs, g).await;
                    }
                }
                let owner = match owner_row(&*gs[from], "billing").await {
                    Some(o) if o.here(from) != crate::rsm::moving::Here::Active => to,
                    _ => from,
                };
                let rows = rows_of(&gs[owner], "billing");
                if rows != before {
                    wrong.push(format!(
                        "{what}: settled as {said:?}, the driver {driver}; group {owner} owns it \
                         and holds {rows:?}"
                    ));
                } else {
                    serves(&gs, owner, &what).await;
                }
                close(gs).await;
                let _ = std::fs::remove_dir_all(&dir);
            }
        }
    }
    assert!(wrong.is_empty(), "lost:\n{}", wrong.join("\n"));
}

/// A move that is off stays off: its driver, late or asking again, cannot
/// freeze the namespace any more, whether it had frozen it or not, and not
/// after another move came and went either. Another move can.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_move_called_off_never_freezes_its_namespace_again() {
    for from in [0, 1] {
        for how in ["before its freeze", "after it", "past its deadline"] {
            let what = format!("from {from}, called off {how}");
            let dir = scratch("off-for-good");
            let gs = open_groups(&dir, 50).await;
            billing_in(&gs, from).await;
            let g = &*gs[from];
            // A move takes the version after its source's.
            let start = |id: &'static str| async move {
                let at = owner_row(g, "billing").await.map_or(1, |o| o.version);
                MoveSpec {
                    version: at + 1,
                    ..spec(id, "billing", from, 2)
                }
            };
            let freeze = |s: &MoveSpec, max_ms: u64| MoveOp::Freeze {
                spec: s.clone(),
                max_ms,
            };
            let off = start("m-off").await;
            let thaw = MoveOp::Thaw { spec: off.clone() };
            match how {
                "before its freeze" => {
                    write(g, thaw).await.expect("off");
                }
                "after it" => {
                    write(g, freeze(&off, 10_000)).await.expect("frozen");
                    write(g, thaw).await.expect("off");
                }
                _ => {
                    write(g, freeze(&off, 1)).await.expect("frozen");
                    tokio::time::sleep(Duration::from_millis(20)).await;
                    let expire = MoveOp::Expire { spec: off.clone() };
                    write(g, expire).await.expect("off");
                }
            }
            for (then, next) in [
                ("at once", "m-second"),
                ("after another move came and went", "m-third"),
            ] {
                serves(&gs, from, &what).await;
                let late = write(g, freeze(&off, 10_000)).await;
                assert!(
                    matches!(&late, Err(RsmError::Rejected { code, .. })
                        if code == crate::rsm::planner::moving::MOVE_NOT_HERE),
                    "{what}, {then}: {late:?}"
                );
                serves(&gs, from, &what).await;
                let other = start(next).await;
                write(g, freeze(&other, 10_000))
                    .await
                    .unwrap_or_else(|e| panic!("{what}: another move: {e:?}"));
                write(g, MoveOp::Thaw { spec: other }).await.expect("off");
            }
            close(gs).await;
            let _ = std::fs::remove_dir_all(&dir);
        }
    }
}

/// A namespace that moves on while the copy of its last move is still kept is
/// found where it lives once both copies are gone, in whatever order they go.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_namespace_moved_twice_within_the_keep_time_is_found() {
    let mut lost = Vec::new();
    for order in [[0, 1], [1, 0]] {
        let dir = scratch("moved-twice");
        let gs = open_groups(&dir, 50).await;
        billing_workload(&*gs[0]).await;
        let before = rows_of(&gs[0], "billing");
        moves(&gs, "m-one", 0, 1).await;
        moves(&gs, "m-two", 1, 2).await;
        for g in order {
            keep_time_over(&gs[g], "billing").await;
            copy_goes(&gs, g, "billing").await;
        }
        assert_eq!(rows_of(&gs[2], "billing"), before, "{order:?}: every row");
        serves(&gs, 2, "moved twice").await;
        let named = sent_to(&gs, 0).await;
        if named != 2 {
            lost.push(format!(
                "copies gone in order {order:?}: the default group names {named}"
            ));
        }
        close(gs).await;
        let _ = std::fs::remove_dir_all(&dir);
    }
    assert!(lost.is_empty(), "it lives in group 2:\n{}", lost.join("\n"));
}

/// The tenant's default group did not hear where a namespace went (it had no
/// leader when the move ended). The source's row still says it, so that row
/// stays until the default group knows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_source_forgets_a_namespace_only_once_the_default_group_names_its_owner() {
    let dir = scratch("home-deaf");
    let gs = open_groups(&dir, 50).await;
    billing_in(&gs, 1).await;
    let g = MoveGroups {
        home: unreachable(&gs[0]),
        ..groups_of(&gs, 1, 2)
    };
    let s = spec("m-deaf", "billing", 1, 2);
    mover::run(&g, s, MoveOptions::default(), &|_p| {})
        .await
        .unwrap_or_else(|e| panic!("{} {}", e.code, e.message));
    drop(g);
    keep_time_over(&gs[1], "billing").await;
    for _ in 0..3 {
        watch_without(&gs, 1, &[0]).await;
    }
    assert_eq!(
        owner_row(&*gs[1], "billing").await.map(|o| o.group),
        Some(2),
        "the source still says where it went"
    );
    assert_eq!(sent_to(&gs, 1).await, 2);
    copy_goes(&gs, 1, "billing").await;
    assert_eq!(sent_to(&gs, 0).await, 2, "the default group knows");
    serves(&gs, 2, "the owner").await;
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// An undo deletes the kept copy before it moves the namespace back: only
/// once the owner says it has the namespace. An owner that does not answer, or
/// that holds it after a restore from before it took it, may have lost it, and
/// the kept copy is then the best one there is.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_undo_keeps_the_kept_copy_while_the_owner_may_have_lost_the_namespace() {
    let dir = scratch("undo-asks");
    let gs = open_groups(&dir, 50).await;
    billing_workload(&*gs[0]).await;
    let before = rows_of(&gs[0], "billing");
    let s = moves(&gs, "m-one", 0, 1).await;
    let g = MoveGroups {
        target: unreachable(&gs[1]),
        ..groups_of(&gs, 0, 1)
    };
    let e = mover::undo(&g, &s, "m-back-1", MoveOptions::default(), &|_p| {})
        .await
        .expect_err("nobody answers for it");
    drop(g);
    assert_eq!(
        rows_of(&gs[0], "billing"),
        before,
        "the kept copy stays: {} {}",
        e.code,
        e.message
    );
    write(&*gs[1], MoveOp::RestoredHold { spec: s.clone() })
        .await
        .expect("held");
    let e = mover::undo(
        &groups_of(&gs, 0, 1),
        &s,
        "m-back-2",
        MoveOptions::default(),
        &|_p| {},
    )
    .await
    .expect_err("the owner was restored from before it took it");
    assert_eq!(
        rows_of(&gs[0], "billing"),
        before,
        "the kept copy stays: {} {}",
        e.code,
        e.message
    );
    // The owner has it: the undo runs.
    write(&*gs[1], MoveOp::Thaw { spec: s.clone() })
        .await
        .expect("released");
    mover::undo(
        &groups_of(&gs, 0, 1),
        &s,
        "m-back-3",
        MoveOptions::default(),
        &|_p| {},
    )
    .await
    .unwrap_or_else(|e| panic!("undo: {} {}", e.code, e.message));
    assert_eq!(rows_of(&gs[0], "billing"), before, "it is back");
    serves(&gs, 0, "undone").await;
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A copy is not kept for ever when the group it was given to passed the
/// namespace on and forgot it: the tenant's default group says who has it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_copy_goes_when_its_namespace_moved_on_from_the_target() {
    for (from, on) in [(1, 0), (0, 2)] {
        let via = if from == 1 { 2 } else { 1 };
        let what = format!("{from} to {via} to {on}");
        let dir = scratch("moved-on");
        let gs = open_groups(&dir, 50).await;
        billing_in(&gs, from).await;
        moves(&gs, "m-one", from, via).await;
        moves(&gs, "m-two", via, on).await;
        keep_time_over(&gs[via], "billing").await;
        copy_goes(&gs, via, "billing").await;
        keep_time_over(&gs[from], "billing").await;
        copy_goes(&gs, from, "billing").await;
        serves(&gs, on, &what).await;
        close(gs).await;
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// The tenant's default group restored, by a backup from before a namespace
/// left it, from between its two moves, or from after both. It names the
/// group where the namespace lives now, not the one it went to first.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restored_default_group_names_the_last_owner_of_a_namespace() {
    let mut wrong = Vec::new();
    for backup in ["before", "between", "after"] {
        let dir = scratch("restored-two");
        let gs = open_groups(&dir, 50).await;
        billing_workload(&*gs[0]).await;
        let mut between = None;
        for (id, from, to) in [("m-one", 0, 1), ("m-two", 1, 2)] {
            moves(&gs, id, from, to).await;
            keep_time_over(&gs[from], "billing").await;
            copy_goes(&gs, from, "billing").await;
            if from == 0 {
                between = owner_row(&*gs[0], "billing").await;
            }
        }
        match backup {
            "before" => set_owner_row(&gs[0], "billing", |_| None).await,
            "between" => {
                let row = between.expect("the default group keeps a row").to_json();
                set_owner_row(&gs[0], "billing", |_| Some(row.clone())).await;
            }
            _ => {}
        }
        gs[0].hold_for_restore();
        let mut second = given_away("m-two", 1, 2);
        second.started_us = 10;
        checked(&gs, 0, &[given_away("m-one", 0, 1), second]).await;
        for _ in 0..5 {
            watch(&gs, 0).await;
        }
        let named = sent_to(&gs, 0).await;
        if named != 2 {
            wrong.push(format!("a backup from {backup}: it names group {named}"));
        }
        serves(&gs, 2, "after the restore").await;
        close(gs).await;
        let _ = std::fs::remove_dir_all(&dir);
    }
    assert!(
        wrong.is_empty(),
        "it lives in group 2:\n{}",
        wrong.join("\n")
    );
}

/// A tenant's home restored from a backup that is older than where its
/// namespaces live: `billing` went from one other group to another since, or was
/// placed there at all. No move that names the home's group tells it. Until
/// 2026-12-23 it went on naming the group `billing` had left, which answered
/// "no such queue" for good, or took `billing` for its own and would have made
/// its queues a second time.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restored_home_learns_where_its_namespaces_live_now() {
    for backup in ["before the move", "before the placement"] {
        let dir = scratch("restored-home");
        let gs = open_groups(&dir, 50).await;
        let r = router_of(&gs);
        super::cross_sim::place(&r, "billing", 1).await;
        super::cross_sim::configure(&r, "billing.orders", "billing").await;
        let sent = push(&r, json!([item("billing.orders", "p0", 1)])).await;
        assert_eq!(sent.expect("push")[0]["status"], "queued");
        let placed = owner_row(&*gs[0], "billing").await.expect("placed");
        moves(&gs, "m-two", 1, 2).await;
        keep_time_over(&gs[1], "billing").await;
        copy_goes(&gs, 1, "billing").await;
        let lives = owner_row(&*gs[2], "billing").await.expect("it lives there");
        drop(r);

        let old = (backup == "before the move").then(|| placed.to_json());
        set_owner_row(&gs[0], "billing", |_| old.clone()).await;
        gs[0].hold_for_restore();
        let out = checked(&gs, 0, &[given_away("m-two", 1, 2)]).await;
        assert_eq!(out.elsewhere, ["billing"], "{backup}: {out:?}");
        assert!(!gs[0].restore_held(), "{backup}");
        let told = owner_row(&*gs[0], "billing").await.expect("a row");
        assert_eq!(
            (told.group, told.version),
            (2, lives.version),
            "{backup}: {told:?}"
        );
        // Asked again (each node of the group checks): nothing to do.
        gs[0].hold_for_restore();
        let again = checked(&gs, 0, &[given_away("m-two", 1, 2)]).await;
        assert_eq!(again, mover::RestoreChecked::default(), "{backup}");

        let r = router_of(&gs);
        let sent = push(&r, json!([item("billing.orders", "p0", 2)])).await;
        assert_eq!(sent.expect("push")[0]["status"], "queued", "{backup}");
        let got = pop(&r, "billing.orders", None, 5).await.expect("pop");
        assert_eq!(
            got["messages"].as_array().map(Vec::len),
            Some(2),
            "{backup}: {got}"
        );
        drop(r);
        close(gs).await;
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// While another group does not say what lives there, the restored home does
/// not know: it stays held.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restored_home_waits_for_every_group_to_say_what_lives_there() {
    let dir = scratch("restored-home-waits");
    let gs = open_groups(&dir, 50).await;
    billing_workload(&*gs[0]).await;
    gs[0].hold_for_restore();
    let g: &dyn Rsm = &*gs[0];
    let of = |m: &crate::rsm::catalog::MoveRow| groups_of(&gs, m.from, m.to);
    let mut mute = others(&gs, 0);
    mute[1].1 = unreachable(&gs[2]);
    let out = mover::check_after_restore(g, g, 0, &[], &of, &mute, &|_| true).await;
    assert!(out.is_err() && gs[0].restore_held(), "{out:?}");
    checked(&gs, 0, &[]).await;
    assert!(!gs[0].restore_held());
    serves(&gs, 0, "once all have said").await;
    drop(mute);
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// [`write`], given up after half a second: a held group answers "retry".
async fn write_briefly(g: &dyn Rsm, op: MoveOp) -> Result<MoveOut, RsmError> {
    let ctx = ReqCtx::new(TENANT, Deadline::after(Duration::from_millis(500)));
    g.moving(ctx, MoveReq::Write(op)).await
}

/// A target restored from a backup made while the namespace was being copied
/// to it. The source gave the namespace away since, so by the rows alone it
/// is the target's to take, with the half of the copy the backup has. It
/// takes nothing before it has checked the catalog's moves, and holds the
/// namespace then, also when the catalog's row is behind: its driver died
/// before it wrote more. A move that its source did not make is called off.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restored_target_does_not_take_half_a_copy() {
    for (made, row) in [
        (true, given_away("m-r", 0, 1)),
        (true, open_move("m-r", 0, 1, "following")),
        (false, open_move("m-r", 0, 1, "following")),
    ] {
        let what = format!("made: {made}, the catalog says {}", row.step);
        let dir = scratch("half-copy");
        let gs = open_groups(&dir, 50).await;
        billing_workload(&*gs[0]).await;
        let before = rows_of(&gs[0], "billing");
        let s = spec("m-r", "billing", 0, 1);
        let dies = MoveOptions {
            die_after: Some("copyingMessages"),
            ..MoveOptions::default()
        };
        mover::run(&groups_of(&gs, 0, 1), s.clone(), dies, &|_p| {})
            .await
            .expect_err("the driver died");
        let half = rows_of(&gs[1], "billing");
        assert_ne!(half, before, "a copy that is not done");
        let s = MoveSpec { version: 2, ..s };
        if made {
            let freeze = MoveOp::Freeze {
                spec: s.clone(),
                max_ms: 10_000,
            };
            write(&*gs[0], freeze).await.expect("frozen");
            write(&*gs[0], MoveOp::GiveAway { spec: s.clone() })
                .await
                .expect("given away");
            keep_time_over(&gs[0], "billing").await;
        }
        gs[1].hold_for_restore();
        assert_eq!(watch(&gs, 1).await, mover::Watched::default(), "{what}");
        let take = MoveOp::Take {
            spec: s.clone(),
            kv_next: 1,
            feed: None,
        };
        let took = write_briefly(&*gs[1], take).await;
        assert!(took.is_err(), "{what}: held: {took:?}");
        assert_eq!(watch(&gs, 0).await.cleaned, 0, "{what}: the source's copy");
        if !row.ended() {
            // While the source does not answer nothing is known: still held.
            let g: &dyn Rsm = &*gs[1];
            let mute = |_: &crate::rsm::catalog::MoveRow| MoveGroups {
                source: unreachable(&gs[0]),
                ..groups_of(&gs, 0, 1)
            };
            let moves = std::slice::from_ref(&row);
            let out =
                mover::check_after_restore(g, g, 1, moves, &mute, &others(&gs, 1), &|_| false)
                    .await;
            assert!(out.is_err() && gs[1].restore_held(), "{what}: {out:?}");
        }
        let out = checked(&gs, 1, &[row]).await;
        let held = match made {
            true => vec!["billing".to_string()],
            false => Vec::new(),
        };
        assert_eq!((&out.held, out.away.len()), (&held, 0), "{what}: {out:?}");
        for g in [1, 0, 1, 0] {
            let w = watch(&gs, g).await;
            assert_eq!((w.taken, w.cleaned), (0, 0), "{what}: group {g}: {w:?}");
        }
        assert_eq!(rows_of(&gs[0], "billing"), before, "{what}: the whole copy");
        if !made {
            copy_goes(&gs, 1, "billing").await;
            assert_eq!(owner_row(&*gs[1], "billing").await, None, "{what}");
            serves(&gs, 0, &what).await;
        }
        close(gs).await;
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// A source restored from a backup made while it was frozen, just before it
/// gave the namespace away. By its rows alone the move is past its deadline
/// and off, and the target would drop the only copy that has everything. It
/// calls nothing off before it has checked the catalog's moves.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restored_source_does_not_call_off_a_move_it_made() {
    let dir = scratch("made-it");
    let gs = open_groups(&dir, 50).await;
    billing_workload(&*gs[0]).await;
    let before = rows_of(&gs[0], "billing");
    let s = spec("m-r", "billing", 0, 1);
    let dies = MoveOptions {
        die_after: Some("givenAway"),
        ..MoveOptions::default()
    };
    mover::run(&groups_of(&gs, 0, 1), s.clone(), dies, &|_p| {})
        .await
        .expect_err("the driver died");
    set_owner_row(&gs[0], "billing", |_| Some(frozen_for("m-r"))).await;
    gs[0].hold_for_restore();
    for g in [0, 1, 0, 1] {
        assert_eq!(watch(&gs, g).await, mover::Watched::default(), "group {g}");
    }
    let off = write_briefly(&*gs[0], MoveOp::Thaw { spec: s.clone() }).await;
    assert!(off.is_err(), "held: {off:?}");
    let out = checked(&gs, 0, &[open_move("m-r", 0, 1, "givenAway")]).await;
    assert_eq!(out.away, vec!["billing".to_string()], "{out:?}");
    assert_eq!(
        settle(&groups_of(&gs, 0, 1), &s).await,
        mover::Settled::Moved
    );
    assert_eq!(rows_of(&gs[1], "billing"), before, "every row");
    let at = owner_row(&*gs[1], "billing").await.expect("a row");
    assert_eq!(
        at.version, 2,
        "the move's version, not the backup's: {at:?}"
    );
    serves(&gs, 1, "the target").await;
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// The default group's row of `billing`, frozen for move `id` to group 1 and
/// past its deadline.
fn frozen_for(id: &str) -> Value {
    json!({"group": 0, "version": 1, "state": "frozen", "move": id, "to": 1, "deadlineUs": 1})
}

/// A source restored in the middle of a move whose driver died with it. The
/// catalog's row is up to a second behind what the groups did, and says
/// "givenAway" before the source is asked to. The target knows: one group
/// serves the namespace after the check, whatever the row says.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restored_source_asks_the_target_about_an_open_move() {
    for (dies_at, row_says, backup, owner) in [
        // The target took it, and the row does not say so yet.
        ("taken", "frozen", "before the move", 1),
        // Called off before the give-away that the row announces, and the
        // target dropped its copy.
        ("frozen", "givenAway", "while it was frozen", 0),
        // The same, and the target has its copy still. The source took more
        // since, and the backup has it.
        ("frozen", "givenAway", "after it was called off", 0),
        // Half way through the copy.
        ("copyingMessages", "copyingMessages", "before the move", 0),
    ] {
        let what = format!("{dies_at}, the catalog says {row_says}, a backup from {backup}");
        let dir = scratch("open-move");
        let gs = open_groups(&dir, 50).await;
        billing_workload(&*gs[0]).await;
        let s = spec("m-r", "billing", 0, 1);
        let dies = MoveOptions {
            die_after: Some(dies_at),
            ..MoveOptions::default()
        };
        let g = groups_of(&gs, 0, 1);
        mover::run(&g, s.clone(), dies, &|_p| {})
            .await
            .expect_err("the driver died");
        let row = match backup {
            "before the move" => None,
            "while it was frozen" => {
                assert_eq!(settle(&g, &s).await, mover::Settled::CalledOff, "{what}");
                Some(frozen_for("m-r"))
            }
            _ => {
                let version = owner_row(&*gs[1], "billing").await.expect("a row").version;
                let off = MoveSpec {
                    version,
                    ..s.clone()
                };
                write(&*gs[0], MoveOp::Thaw { spec: off })
                    .await
                    .expect("off");
                serves(&gs, 0, &what).await;
                let row = owner_row(&*gs[0], "billing").await;
                Some(row.expect("a row").to_json())
            }
        };
        let before = rows_of(&gs[0], "billing");
        if owner_row(&*gs[0], "billing").await.is_some() {
            set_owner_row(&gs[0], "billing", |_| row.clone()).await;
        }
        gs[0].hold_for_restore();
        let out = checked(&gs, 0, &[open_move("m-r", 0, 1, row_says)]).await;
        let away = match owner {
            1 => vec!["billing".to_string()],
            _ => Vec::new(),
        };
        assert_eq!((&out.away, out.held.len()), (&away, 0), "{what}: {out:?}");
        for g in [0, 1, 0, 1] {
            watch(&gs, g).await;
        }
        assert_eq!(rows_of(&gs[owner], "billing"), before, "{what}: every row");
        serves(&gs, owner, &what).await;
        if owner == 1 {
            assert_eq!(sent_to(&gs, 0).await, 1, "{what}");
        } else {
            assert_eq!(settle(&g, &s).await, mover::Settled::CalledOff, "{what}");
            assert_eq!(owner_row(&*gs[1], "billing").await, None, "{what}");
        }
        drop(g);
        close(gs).await;
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// The target of a move that was called off was down meanwhile, and the
/// namespace went elsewhere by a later move, whose source keeps no row of it.
/// The tenant's default group names the later owner: the stale copy goes, and
/// the namespace can come here again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stale_copy_goes_when_its_source_has_no_row_any_more() {
    let dir = scratch("stale");
    let gs = open_groups(&dir, 50).await;
    billing_in(&gs, 1).await;
    let s = spec("m-off", "billing", 1, 2);
    let dies = MoveOptions {
        die_after: Some("following"),
        ..MoveOptions::default()
    };
    mover::run(&groups_of(&gs, 1, 2), s.clone(), dies, &|_p| {})
        .await
        .expect_err("the driver died");
    let version = owner_row(&*gs[2], "billing").await.expect("a row").version;
    let off = MoveOp::Thaw {
        spec: MoveSpec { version, ..s },
    };
    write(&*gs[1], off).await.expect("called off");
    moves(&gs, "m-on", 1, 0).await;
    keep_time_over(&gs[1], "billing").await;
    copy_goes(&gs, 1, "billing").await;
    assert_eq!(owner_row(&*gs[1], "billing").await, None);
    let before = rows_of(&gs[0], "billing");
    copy_goes(&gs, 2, "billing").await;
    assert_eq!(owner_row(&*gs[2], "billing").await, None);
    moves(&gs, "m-again", 0, 2).await;
    assert_eq!(rows_of(&gs[2], "billing"), before);
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A release before 2026-12-22 cleaned the source up without asking the
/// target: the target's copy is then the only one. Where the source keeps a
/// row that names the target (the tenant's default group), the target takes
/// the namespace. Where it keeps none, no row says that the move was called
/// off, and the copy stays.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_only_copy_stays_when_an_older_release_cleaned_its_source_up() {
    for from in [0, 1] {
        let dir = scratch("only-copy");
        let gs = open_groups(&dir, 50).await;
        billing_in(&gs, from).await;
        let before = rows_of(&gs[from], "billing");
        let s = spec("m-only", "billing", from, 2);
        let dies = MoveOptions {
            die_after: Some("givenAway"),
            ..MoveOptions::default()
        };
        mover::run(&groups_of(&gs, from, 2), s.clone(), dies, &|_p| {})
            .await
            .expect_err("the driver died");
        let done = mover::cleanup(&*gs[from], &s, 1000).await;
        assert!(done.is_ok_and(|d| d), "the source cleans up, unasked");
        if from == 0 {
            // That release kept no more of the row than this.
            set_owner_row(&gs[0], "billing", |_| {
                Some(json!({"group": 2, "version": 2}))
            })
            .await;
        }
        for _ in 0..3 {
            let w = watch(&gs, 2).await;
            assert_eq!((w.dropped, w.cleaned), (0, 0), "from {from}: {w:?}");
        }
        let out = mover::settle(&groups_of(&gs, from, 2), &s, 1000).await;
        assert_eq!(rows_of(&gs[2], "billing"), before, "from {from}: {out:?}");
        if from == 0 {
            assert!(
                matches!(out, Ok(mover::Settled::Moved)),
                "from {from}: {out:?}"
            );
            serves(&gs, 2, "the target took it").await;
        } else {
            assert!(out.is_err(), "from {from}: not called off: {out:?}");
        }
        close(gs).await;
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// A node of an older release thawed the namespace and left its version as it
/// was: its row, active under the move's id, says all the same that the move
/// is off. The target's copy goes, by its watcher or by the catalog, and the
/// move freezes the namespace no more.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_move_called_off_by_an_older_release_is_over() {
    for (from, by_catalog) in [(0, false), (1, false), (0, true), (1, true)] {
        let what = format!("from {from}, ended by the catalog: {by_catalog}");
        let dir = scratch("older-thaw");
        let gs = open_groups(&dir, 50).await;
        billing_in(&gs, from).await;
        let s = spec("m-older", "billing", from, 2);
        let dies = MoveOptions {
            die_after: Some("frozen"),
            ..MoveOptions::default()
        };
        let g = groups_of(&gs, from, 2);
        mover::run(&g, s.clone(), dies, &|_p| {})
            .await
            .expect_err("the driver died");
        let version = owner_row(&*gs[2], "billing").await.expect("a row").version;
        let thawed = json!({"group": from, "version": version - 1, "move": "m-older"});
        set_owner_row(&gs[from], "billing", |_| Some(thawed.clone())).await;
        if by_catalog {
            assert_eq!(settle(&g, &s).await, mover::Settled::CalledOff, "{what}");
        }
        drop(g);
        copy_goes(&gs, 2, "billing").await;
        assert_eq!(owner_row(&*gs[2], "billing").await, None, "{what}");
        let freeze = MoveOp::Freeze {
            spec: MoveSpec { version, ..s },
            max_ms: 10_000,
        };
        let late = write(&*gs[from], freeze).await;
        assert!(
            matches!(&late, Err(RsmError::Rejected { code, .. })
                if code == crate::rsm::planner::moving::MOVE_NOT_HERE),
            "{what}: {late:?}"
        );
        serves(&gs, from, &what).await;
        close(gs).await;
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// A move that fails before its freeze is off once the target's copy is gone:
/// its driver alone freezes for it. Its source need not answer, and is told
/// nothing: a row would place the namespace, which then stays behind when its
/// tenant's home moves. When the target is silent too, the move stays open and
/// the catalog ends it once they answer: nobody else would drop the copy.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_move_that_never_froze_is_off_though_its_source_is_silent() {
    for silent in [[false, false], [true, false], [true, true]] {
        let what = format!("source and target silent: {silent:?}");
        let dir = scratch("never-froze");
        let gs = open_groups(&dir, 50).await;
        billing_workload(&*gs[0]).await;
        let gone = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let reach = |g: usize| {
            let (gone, silent) = (gone.clone(), silent[g]);
            through(&gs[g], move |g, ctx, req| {
                let gone = gone.clone();
                Box::pin(async move {
                    if matches!(req, MoveReq::Rows { .. }) {
                        gone.store(true, Ordering::SeqCst);
                    }
                    match silent && gone.load(Ordering::SeqCst) {
                        true => Err(RsmError::InDoubt),
                        false => g.moving(ctx, req).await,
                    }
                })
            })
        };
        let whole = groups_of(&gs, 0, 1);
        let g = MoveGroups {
            source: reach(0),
            target: reach(1),
            home: whole.home.clone(),
        };
        // Called off by a person when both answer.
        let cancelled = !silent[0];
        let opts = MoveOptions {
            cancelled: Some(Arc::new(move || cancelled)),
            ..MoveOptions::default()
        };
        let s = spec("m-silent", "billing", 0, 1);
        let e = mover::run(&g, s.clone(), opts, &|_p| {})
            .await
            .expect_err("it fails before the freeze");
        drop(g);
        assert_eq!(e.open, silent[1], "{what}: {} {}", e.code, e.message);
        assert_eq!(owner_row(&*gs[0], "billing").await, None, "{what}");
        if silent[1] {
            assert_eq!(watch(&gs, 1).await, mover::Watched::default(), "{what}");
            assert_eq!(settle(&whole, &s).await, mover::Settled::CalledOff);
        }
        drop(whole);
        assert!(rows_of(&gs[1], "billing").is_empty(), "{what}: the copy");
        assert_eq!(owner_row(&*gs[1], "billing").await, None, "{what}");
        serves(&gs, 0, "the source").await;
        close(gs).await;
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// The target marked the namespace as arriving and its answer was lost, or it
/// does so only after the move is over, ended by its driver or, when the
/// source was silent too, by the catalog: the move is called off there too.
/// It left the mark for good (2026-12-22), and the target refused every later
/// move of the namespace.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_move_whose_arrival_goes_unanswered_leaves_nothing_behind() {
    use tokio::sync::Notify;
    for (late, by_catalog) in [(false, false), (true, false), (true, true)] {
        let what = format!("it arrives after the end: {late}, the catalog's: {by_catalog}");
        let dir = scratch("arrival");
        let gs = open_groups(&dir, 50).await;
        billing_workload(&*gs[0]).await;
        let before = rows_of(&gs[0], "billing");
        let (go, landed) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
        let (word, there) = (go.clone(), landed.clone());
        let asked = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let sent = asked.clone();
        let g = MoveGroups {
            source: through(&gs[0], move |g, ctx, req| {
                let silent = by_catalog && asked.load(Ordering::SeqCst);
                Box::pin(async move {
                    match silent {
                        true => Err(RsmError::InDoubt),
                        false => g.moving(ctx, req).await,
                    }
                })
            }),
            target: through(&gs[1], move |g, ctx, req| {
                let (word, there, sent) = (word.clone(), there.clone(), sent.clone());
                Box::pin(async move {
                    if !matches!(req, MoveReq::Write(MoveOp::Arrive { .. })) {
                        return g.moving(ctx, req).await;
                    }
                    sent.store(true, Ordering::SeqCst);
                    let lands = async move {
                        if late {
                            word.notified().await;
                        }
                        let out = g.moving(ctx, req).await;
                        assert!(out.is_ok(), "it lands: {out:?}");
                        there.notify_one();
                    };
                    match late {
                        true => drop(tokio::spawn(lands)),
                        false => lands.await,
                    }
                    Err(RsmError::InDoubt)
                })
            }),
            ..groups_of(&gs, 0, 1)
        };
        let s = spec("m-arrival", "billing", 0, 1);
        let e = mover::run(&g, s.clone(), MoveOptions::default(), &|_p| {})
            .await
            .expect_err("not heard");
        drop(g);
        assert_eq!(e.open, by_catalog, "{what}: {} {}", e.code, e.message);
        if by_catalog {
            let whole = groups_of(&gs, 0, 1);
            assert_eq!(settle(&whole, &s).await, mover::Settled::CalledOff);
        }
        if late {
            go.notify_one();
            landed.notified().await;
            assert!(owner_row(&*gs[1], "billing").await.is_some(), "{what}");
            copy_goes(&gs, 1, "billing").await;
        }
        assert_eq!(owner_row(&*gs[1], "billing").await, None, "{what}");
        moves(&gs, "m-again", 0, 1).await;
        assert_eq!(rows_of(&gs[1], "billing"), before, "{what}");
        serves(&gs, 1, "moved the second time").await;
        close(gs).await;
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// How a group is reached ([`Through`]).
type Way = Box<dyn Fn(Arc<RaftFacade>, ReqCtx, MoveReq) -> Reached + Send + Sync>;

fn straight() -> Way {
    Box::new(|g, ctx, req| Box::pin(async move { g.moving(ctx, req).await }))
}

/// The namespace moves with its calls to the source and to the target going
/// `source` and `target`, and a row changes right before the freeze: the move
/// goes through, and the target holds what the source did.
async fn a_move_goes_through(dir: &str, source: Way, target: Way) {
    let dir = scratch(dir);
    let gs = open_groups(&dir, 50).await;
    let g0: &dyn Rsm = &*gs[0];
    billing_workload(g0).await;
    let g = MoveGroups {
        source: through(&gs[0], source),
        target: through(&gs[1], target),
        ..groups_of(&gs, 0, 1)
    };
    let hook = Arc::new((tokio::sync::Notify::new(), tokio::sync::Notify::new()));
    let opts = MoveOptions {
        before_freeze: Some(hook.clone()),
        ..MoveOptions::default()
    };
    let mv = tokio::spawn(async move {
        mover::run(&g, spec("m-way", "billing", 0, 1), opts, &|_p| {}).await
    });
    hook.0.notified().await;
    let ops = json!([
        {"op": "put", "ns": "billing", "key": "rate", "value": {"v": 3}, "forever": true},
        {"op": "delete", "ns": "billing", "key": "session"}
    ]);
    kv(g0, ops).await.expect("kv");
    let before = rows_of(&gs[0], "billing");
    hook.1.notify_one();
    let end = mv.await.expect("join");
    let end = end.map(|_| ()).map_err(|e| (e.code, e.message));
    assert_eq!(end, Ok(()), "the move goes through");
    let ask = json!([{"op": "get", "ns": "billing", "key": "rate"}]);
    let r = kv(&*gs[1], ask).await.expect("the target serves it");
    assert_eq!(r[0]["value"], json!({"v": 3}), "the last value: {r:?}");
    assert_eq!(rows_of(&gs[1], "billing"), before, "every row is there");
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// The way to a group on which the first call that `held` names stays: the
/// driver hears nothing, and sends it again. It lands right before the first
/// call that `before` names.
fn first_try_lands_late(
    held: fn(&MoveReq) -> bool,
    before: fn(&MoveReq) -> bool,
    lands: impl Fn(Arc<RaftFacade>) -> Reached + Send + Sync + 'static,
) -> Way {
    let late: Arc<std::sync::Mutex<Option<(ReqCtx, MoveReq)>>> = Default::default();
    let caught = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let lands = Arc::new(lands);
    Box::new(move |g, ctx, req| {
        let (late, caught, lands) = (late.clone(), caught.clone(), lands.clone());
        Box::pin(async move {
            if held(&req) && !caught.swap(true, Ordering::SeqCst) {
                *late.lock().unwrap() = Some((ctx, req));
                return Err(RsmError::Retry { leader_hint: None });
            }
            if before(&req) {
                let sent = late.lock().unwrap().take();
                if let Some((ctx, req)) = sent {
                    let _ = lands(g.clone()).await;
                    let _ = g.moving(ctx, req).await;
                }
            }
            g.moving(ctx, req).await
        })
    })
}

fn nothing_more(_: Arc<RaftFacade>) -> Reached {
    Box::pin(async { Ok(MoveOut::Following) })
}

fn closes(req: &MoveReq) -> bool {
    matches!(req, MoveReq::Write(MoveOp::Close { .. }))
}

/// Jepsen, 2026-12-23: a member cut off from the others held a clear, which
/// landed when they met again, after the rows it was to come before. The
/// target was empty, and the move ended `copy_differs`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_clear_that_lands_after_the_rows_it_comes_before_drops_none() {
    let clear = |r: &MoveReq| matches!(r, MoveReq::Write(MoveOp::Clear { .. }));
    let target = first_try_lands_late(clear, closes, nothing_more);
    a_move_goes_through("late-clear", straight(), target).await;
}

/// A late import put back the rows as they were when it was first sent.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_import_that_lands_after_a_newer_one_puts_nothing_back() {
    let import = |r: &MoveReq| {
        let kv = crate::rsm::store::Keyspace::Kv.slot() as u8;
        matches!(r, MoveReq::Write(MoveOp::Import { rows, .. }) if rows.iter().any(|r| r.ks == kv))
    };
    let target = first_try_lands_late(import, closes, nothing_more);
    a_move_goes_through("late-import", straight(), target).await;
}

/// The source starts to follow the changes once for each whole copy. A call to
/// follow that landed twice made it begin again, and forget what had changed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_follow_that_lands_twice_forgets_no_change() {
    let follow = |r: &MoveReq| matches!(r, MoveReq::Follow { .. });
    let changes = |r: &MoveReq| matches!(r, MoveReq::Changes { .. });
    let source = first_try_lands_late(follow, changes, |g| {
        Box::pin(async move {
            let op =
                json!([{"op": "put", "ns": "billing", "key": "new", "value": 1, "forever": true}]);
            kv(&*g, op).await.expect("kv");
            Ok(MoveOut::Following)
        })
    });
    a_move_goes_through("late-follow", source, straight()).await;
}

/// The source gives the changes it noted, and its answer is lost: it gives
/// them again. They were off its list, and the target never had them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn changes_whose_answer_is_lost_are_given_again() {
    let lost = Arc::new(std::sync::atomic::AtomicU32::new(0));
    let n = lost.clone();
    let source: Way = Box::new(move |g, ctx, req| {
        let n = n.clone();
        Box::pin(async move {
            let out = g.moving(ctx, req).await;
            let some = matches!(&out, Ok(MoveOut::Changes { rows, .. }) if !rows.is_empty());
            match some && n.fetch_add(1, Ordering::SeqCst) == 0 {
                true => Err(RsmError::Retry { leader_hint: None }),
                false => out,
            }
        })
    });
    a_move_goes_through("lost-changes", source, straight()).await;
    assert!(lost.load(Ordering::SeqCst) > 1, "given again");
}

/// Other clients keep both groups busy. A command with nothing to do is then
/// answered at the place in the log of one of theirs, which the driver took
/// for work that it did: it cleared an empty target for good.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_clear_a_drop_and_a_cleanup_end_in_a_busy_group() {
    let dir = scratch("busy");
    let gs = open_groups(&dir, 50).await;
    billing_workload(&*gs[0]).await;
    let there = json!({"group": 1});
    let (s, b) = api(&router_of(&gs), "PUT", "/api/v1/namespaces/busy", there).await;
    assert!(s < 300, "{b}");
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let clients: Vec<_> = (0..32)
        .map(|n| {
            let (g, stop) = (gs[n % 2].clone(), stop.clone());
            let ns = ["core", "busy"][n % 2];
            let op = json!([{"op": "put", "ns": ns, "key": format!("k{n}"), "value": 1,
                             "forever": true}]);
            tokio::spawn(async move {
                while !stop.load(Ordering::SeqCst) {
                    kv(&*g, op.clone()).await.expect("kv");
                }
            })
        })
        .collect();
    let chunks = Arc::new(std::sync::atomic::AtomicU32::new(0));
    let counted = |g: &Arc<RaftFacade>| {
        let chunks = chunks.clone();
        through(g, move |g, ctx, req| {
            if let MoveReq::Write(
                MoveOp::Clear { .. } | MoveOp::DropArrived { .. } | MoveOp::Cleanup { .. },
            ) = req
            {
                chunks.fetch_add(1, Ordering::SeqCst);
            }
            Box::pin(async move { g.moving(ctx, req).await })
        })
    };
    let g = MoveGroups {
        source: counted(&gs[0]),
        target: counted(&gs[1]),
        ..groups_of(&gs, 0, 1)
    };
    // How many chunks it took: a handful, for the few rows there are.
    let few = |what: &str| {
        let n = chunks.swap(0, Ordering::SeqCst);
        assert!((1..=20).contains(&n), "{what}: {n} chunks");
    };
    let within = Duration::from_secs(60);
    let run = |id: &str, opts: MoveOptions| {
        let (g, s) = (&g, spec(id, "billing", 0, 1));
        async move { tokio::time::timeout(within, mover::run(g, s, opts, &|_p| {})).await }
    };
    // Cancelled once it clears: the target drops what came.
    let cleared = chunks.clone();
    let cancelled = MoveOptions {
        cancelled: Some(Arc::new(move || cleared.load(Ordering::SeqCst) > 0)),
        ..MoveOptions::default()
    };
    let out = run("m-off", cancelled).await.expect("it ends");
    let e = out.expect_err("cancelled");
    assert!(!e.open, "{}: {}", e.code, e.message);
    assert_eq!(owner_row(&*gs[1], "billing").await, None);
    few("a clear and a drop");
    let out = run("m-on", MoveOptions::default()).await.expect("it ends");
    out.unwrap_or_else(|e| panic!("{}: {}", e.code, e.message));
    few("a clear");
    let left = spec("m-on", "billing", 0, 1);
    let gone = tokio::time::timeout(within, mover::cleanup(&*g.source, &left, 1000)).await;
    let gone = gone.expect("it ends").map_err(|e| (e.code, e.message));
    assert_eq!(gone, Ok(true), "the source drops its copy");
    few("a cleanup");
    stop.store(true, Ordering::SeqCst);
    for c in clients {
        c.await.expect("a client");
    }
    serves(&gs, 1, "after a move into a busy group").await;
    drop(g);
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A node goes on following a move while its driver asks it for something, and
/// no longer: the driver died, or asks the leader that came after this one.
/// It followed until it was restarted, which showed it every write under a
/// lock, and noted each key that changed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_node_stops_following_a_move_nobody_asks_about() {
    use crate::rsm::moving as mv;
    let dir = scratch("watch-ends");
    let gs = open_groups(&dir, 50).await;
    let g0: &dyn Rsm = &*gs[0];
    billing_workload(g0).await;
    let watches = gs[0].store_for_test().watches().clone();
    let k = NsKey::new(TENANT, "billing");
    mv::follow_for(&watches, "m-gone", 1, k, Duration::from_secs(1));
    let put = |v: i64| {
        let op =
            json!([{"op": "put", "ns": "billing", "key": "rate", "value": v, "forever": true}]);
        async move { kv(g0, op).await.map(|_| ()) }
    };
    let end = Instant::now() + Duration::from_millis(1_500);
    while Instant::now() < end {
        mv::asked(&watches, TENANT);
        put(1).await.expect("kv");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(watches.on(), "its driver asks: it follows");
    tokio::time::sleep(Duration::from_millis(1_100)).await;
    put(2).await.expect("kv");
    assert!(!watches.on(), "nobody asked for a second");
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// The source loses the changes it follows while the namespace is frozen (a
/// new leader): every row is copied again, and one that was deleted since the
/// first copy is not at the target any more.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_source_that_loses_its_changes_in_the_pause_is_copied_whole_again() {
    let dir = scratch("lost-frozen");
    let gs = open_groups(&dir, 50).await;
    let g0: &dyn Rsm = &*gs[0];
    billing_workload(g0).await;
    let frozen = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let lost = Arc::new(std::sync::atomic::AtomicU32::new(0));
    let (is, n) = (frozen.clone(), lost.clone());
    let g = MoveGroups {
        source: through(&gs[0], move |g, ctx, req| {
            if matches!(req, MoveReq::Write(MoveOp::Freeze { .. })) {
                is.store(true, Ordering::SeqCst);
            }
            let gone = matches!(req, MoveReq::Changes { .. }) && is.load(Ordering::SeqCst);
            if gone {
                n.fetch_add(1, Ordering::SeqCst);
            }
            Box::pin(async move {
                match gone {
                    true => Err(RsmError::Rejected {
                        code: crate::rsm::moving::CHANGES_LOST.into(),
                        message: "a new leader".into(),
                    }),
                    false => g.moving(ctx, req).await,
                }
            })
        }),
        ..groups_of(&gs, 0, 1)
    };
    let hook = Arc::new((tokio::sync::Notify::new(), tokio::sync::Notify::new()));
    let opts = MoveOptions {
        before_freeze: Some(hook.clone()),
        ..MoveOptions::default()
    };
    let mv = tokio::spawn(async move {
        mover::run(&g, spec("m-lost", "billing", 0, 1), opts, &|_p| {}).await
    });
    hook.0.notified().await;
    kv(
        g0,
        json!([{"op": "delete", "ns": "billing", "key": "session"}]),
    )
    .await
    .expect("kv");
    let before = rows_of(&gs[0], "billing");
    hook.1.notify_one();
    let end = mv.await.expect("join");
    let end = end.map(|_| ()).map_err(|e| (e.code, e.message));
    assert_eq!(end, Ok(()), "the move goes through");
    assert_eq!(lost.load(Ordering::SeqCst), 1, "the changes were lost once");
    assert_eq!(rows_of(&gs[1], "billing"), before, "the rows it had last");
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A frozen namespace past its deadline is given back at once, though another
/// namespace arrives from a group that does not answer. The watcher went over
/// them in the order of their names, and asked the silent group for 30 s
/// first: the namespace stood still that much longer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_frozen_namespace_is_given_back_though_another_group_is_silent() {
    let dir = scratch("silent-first");
    let gs = open_groups(&dir, 50).await;
    billing_in(&gs, 1).await;
    let (s, b) = api(
        &*gs[0],
        "POST",
        "/api/v1/configure",
        json!({"queue": "archive.pages", "namespace": "archive"}),
    )
    .await;
    assert!(s < 300, "{s} {b}");
    let dies = MoveOptions {
        die_after: Some("following"),
        ..MoveOptions::default()
    };
    mover::run(
        &groups_of(&gs, 0, 1),
        spec("m-archive", "archive", 0, 1),
        dies,
        &|_p| {},
    )
    .await
    .expect_err("the driver died");
    set_owner_row(&gs[1], "billing", |_| {
        Some(
            json!({"group": 1, "version": 2, "state": "frozen", "move": "m-on", "to": 2,
                    "deadlineUs": 1}),
        )
    })
    .await;
    let silent = through(&gs[0], |_, ctx, _| {
        Box::pin(async move {
            tokio::time::sleep(ctx.deadline.remaining()).await;
            Err(RsmError::Timeout)
        })
    });
    let here = gs[1].clone();
    let look = tokio::spawn(async move {
        let group = move |_: usize| Some(silent.clone());
        mover::watch(1, &*here, &group, &|_| 0, &|_| false, 1000).await
    });
    tokio::time::sleep(Duration::from_secs(2)).await;
    let at = owner_row(&*gs[1], "billing").await.expect("a row");
    assert_eq!(at.state, None, "active again within 2 s: {at:?}");
    serves(&gs, 1, "given back").await;
    let w = tokio::time::timeout(Duration::from_secs(10), look)
        .await
        .expect("the look ends soon after")
        .expect("a look")
        .unwrap_or_else(|e| panic!("{} {}", e.code, e.message));
    assert_eq!((w.thawed, w.taken, w.dropped), (1, 0, 0), "{w:?}");
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// Copy directory `from` to `to`, leaving out `skip` at its top.
pub(super) fn copy_dir(from: &Path, to: &Path, skip: &[&str]) {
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

/// Every group but `me`, with its number.
fn others(gs: &[Arc<RaftFacade>], me: usize) -> Vec<(usize, Arc<dyn Rsm>)> {
    let all = gs.iter().map(|g| g.clone() as Arc<dyn Rsm>).enumerate();
    all.filter(|(g, _)| *g != me).collect()
}

/// Group `me`, restored, checks the catalog's `moves`.
async fn checked(
    gs: &[Arc<RaftFacade>],
    me: usize,
    moves: &[crate::rsm::catalog::MoveRow],
) -> mover::RestoreChecked {
    let g: &dyn Rsm = &*gs[me];
    let of = |m: &crate::rsm::catalog::MoveRow| groups_of(gs, m.from, m.to);
    let home = |_: &str| me == 0;
    mover::check_after_restore(g, g, me, moves, &of, &others(gs, me), &home)
        .await
        .unwrap_or_else(|e| panic!("check: {} {}", e.code, e.message))
}

/// The catalog's row of a move whose driver last wrote `step`: not over.
fn open_move(id: &str, from: usize, to: usize, step: &str) -> crate::rsm::catalog::MoveRow {
    let steps = [
        "registered",
        "copyingMessages",
        "following",
        "frozen",
        "givenAway",
    ];
    let upto = steps.iter().position(|s| *s == step).expect("a step") + 1;
    crate::rsm::catalog::MoveRow {
        step: step.into(),
        steps: steps[..upto]
            .iter()
            .map(|s| crate::rsm::catalog::StepAt {
                step: s.to_string(),
                at_us: 1,
            })
            .collect(),
        ..given_away(id, from, to)
    }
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
        unconfirmed_us: None,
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
        let checked = checked(&gs, restored, &[given_away("m-r", 0, 1)]).await;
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

/// The other half of rule 4: a group recovered by force, or restored from
/// after the move, holds the namespace it took itself. Its rows say so, and
/// it serves it once checked. A later move that wanted to take the namespace
/// on from here and was called off changes nothing of that.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_group_restored_from_after_a_move_serves_what_it_took() {
    let mut wrong = Vec::new();
    for later in [false, true] {
        let dir = scratch("restore-after");
        let gs = open_groups(&dir, 50).await;
        billing_workload(&*gs[0]).await;
        mover::run(
            &groups_of(&gs, 0, 1),
            spec("m-in", "billing", 0, 1),
            MoveOptions::default(),
            &|_p| {},
        )
        .await
        .unwrap_or_else(|e| panic!("move: {} {}", e.code, e.message));
        let mut moves = vec![given_away("m-in", 0, 1)];
        if later {
            // Frozen for a move on to group 2, and called off.
            let out = spec("m-out", "billing", 1, 2);
            let dies = MoveOptions {
                die_after: Some("frozen"),
                ..MoveOptions::default()
            };
            let e = mover::run(&groups_of(&gs, 1, 2), out.clone(), dies, &|_p| {})
                .await
                .expect_err("the driver died");
            assert_eq!(e.code, mover::DRIVER_DIED, "{}", e.message);
            assert_eq!(
                settle(&groups_of(&gs, 1, 2), &out).await,
                mover::Settled::CalledOff
            );
            moves.push(crate::rsm::catalog::MoveRow {
                step: "calledOff".into(),
                started_us: 10,
                steps: Vec::new(),
                ..given_away("m-out", 1, 2)
            });
        }
        let g: &dyn Rsm = &*gs[1];
        gs[1].hold_for_restore();
        let checked = checked(&gs, 1, &moves).await;
        let served = push(g, json!([item("billing.orders", "p0", 900)]))
            .await
            .map(|v| v[0]["status"] == "queued")
            .unwrap_or(false);
        if checked != mover::RestoreChecked::default() || !served {
            wrong.push(format!(
                "a later move called off: {later}: {checked:?}, served: {served}"
            ));
        }
        close(gs).await;
        let _ = std::fs::remove_dir_all(&dir);
    }
    assert!(wrong.is_empty(), "it took billing:\n{}", wrong.join("\n"));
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
/// `scan`: the background scanner, every real node's; otherwise the walk on the
/// planner thread, which a node whose scanner did not start keeps.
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
                       "delayMs": 0, "txn": "tm-billing", "payload": "e30="}),
                json!({"op": "schedule", "queue": "other.q", "timerKey": "now",
                       "delayMs": 0, "txn": "tm-other", "payload": "e30="}),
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
/// 1. With `threads == 1` (`plan_on_one_thread`), a `MoveOp::Take` raising
///    `kv_version_next` cuts the entry so a KV write in the same batch is
///    deferred rather than stamped with a mismatched KV version.
/// 2. Planning the deferred KV write in the very next cycle while `Take` is
///    still in flight (the kept overlay advanced, or rebuilt) stamps `kv_version_base == raised`, and both entries apply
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
    use crate::rsm::tests::apply::cfg as apply_cfg;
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
            cell.node.path(),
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

    // 2. Same batch on 1 planner thread (`plan_on_one_thread`): Take raising
    //    KV version to RAISED, followed by a KV write. Take must cut the entry.
    let take_cmd = Command::Catalog(CatalogCommand {
        request_id: h::rid(2),
        tenant: TENANT.into(),
        op: CatalogOp::Move(MoveOp::Take {
            spec: spec("m-i18", "billing", 0, 1),
            kv_next: RAISED,
            feed: None,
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
    use crate::rsm::tests::apply::cfg as apply_cfg;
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
            cell.node.path(),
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
    use crate::rsm::apply::{Applier, Committed as ApplyCommitted};
    use crate::rsm::batcher::{plan_cycle_blocking, Command, KeepCfg, PlannerState, Slot};
    use crate::rsm::dedup::DedupFront;
    use crate::rsm::effect::{Effect, GroupMeta, QueueConfig, SubscriptionMode};
    use crate::rsm::moving::{OwnerStates, WireRow};
    use crate::rsm::planner::catalog::{CatalogCommand, CatalogOp};
    use crate::rsm::planner::kept::KeptOverlay;
    use crate::rsm::planner::{EffectsCommand, PlanConfig, PushCommand, PushItem};
    use crate::rsm::store::{keys, meta, rows, Keyspace, Store, TypedWrites, Writes};
    use crate::rsm::tests::apply::cfg as apply_cfg;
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

    // Apply entry 1 and verify KeptOverlay cleanly unfolds ImportRows on
    // landing. With an engine, as on a running node: its list is what apply's
    // backstop judges by.
    struct WithEngine(Arc<crate::rsm::consume::Engine>);
    impl crate::rsm::apply::Notify for WithEngine {
        fn applied(&self, _: u64, _: u64, _: &[crate::rsm::entry::CommandRecord]) {}
        fn wake(&self, _: &str, _: &str, _: Option<&str>) {}
        fn durable(&self, _: u64) {}
        fn engine(&self) -> Option<Arc<crate::rsm::consume::Engine>> {
            Some(self.0.clone())
        }
    }
    let engine = crate::rsm::consume::Engine::new(cell.node.store_arc().clone());
    let (mut applier, _) = Applier::open(
        cell.node.store(),
        cell.node.path(),
        apply_cfg(),
        Arc::new(WithEngine(engine.clone())),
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
    assert!(engine.owners().any_applied(), "apply judged the import");
    assert_eq!(engine.owners().backstop_hits(), 0, "and refused nothing");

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

/// A call of a move that gave up may still land, and just before the drop of
/// the copy: the drop reads what is committed, and found nothing left while
/// the import's rows were on their way. The target's row went, the rows stayed
/// (2026-12-23), and the group refused the namespace from then on
/// (`namespace_has_data`). The drop closes the copy first, and the row goes
/// once that is committed: nothing of the copy is on its way then.
#[test]
fn a_drop_of_a_copy_takes_what_was_on_its_way() {
    use crate::namespaces::GroupPlace;
    use crate::rsm::apply::{Applier, Committed as ApplyCommitted, NoNotify};
    use crate::rsm::batcher::{plan_cycle_blocking, Command, KeepCfg, PlannerState, Slot};
    use crate::rsm::dedup::DedupFront;
    use crate::rsm::effect::QueueConfig;
    use crate::rsm::moving::{OwnerRow, OwnerStates, WireRow};
    use crate::rsm::planner::catalog::{CatalogCommand, CatalogOp};
    use crate::rsm::planner::PlanConfig;
    use crate::rsm::store::{keys, meta, rows, Keyspace, Store, TypedReads, TypedWrites, Writes};
    use crate::rsm::tests::planner_harness as h;

    // Group 0 is the tenant's default group; the namespace lives in group 1.
    let cell = h::Cell::new("drop-in-flight");
    let v10 = u32::from(crate::rsm::effect::VERSION_10);
    let ns_key = crate::namespaces::namespace_key("jns2");
    let lives = OwnerRow::active(1, 2);
    {
        let mut w = cell.node.store().write().expect("write");
        w.set_meta_u32(meta::CLUSTER_VERSION, v10).expect("version");
        let row = rows::KvRow {
            value: serde_json::to_vec(&lives.to_json()).expect("json"),
            version: 1,
            expires_at_us: None,
            created_at_us: 1,
            updated_at_us: 1,
        };
        w.put_kv(TENANT, crate::namespaces::CATALOG_KV_NS, &ns_key, &row)
            .expect("the namespace's row");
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
        cycle_cluster_version: Some(v10),
        ..PlanConfig::default()
    };
    let keep = KeepCfg {
        epoch: 1,
        verify: true,
        reset_every: 0,
    };
    // One cycle: its commands planned over committed state, each over what the
    // ones before it bring, then applied. Whether it logged anything.
    let mut index = 0u64;
    let mut cycle = |ops: Vec<MoveOp>| -> bool {
        let cmds = ops.into_iter().enumerate().map(|(i, op)| {
            Command::Catalog(CatalogCommand {
                request_id: h::rid(index * 10 + i as u64 + 1),
                tenant: TENANT.into(),
                op: CatalogOp::Move(op),
            })
        });
        let out = plan_cycle_blocking(
            cell.node.store_arc(),
            &front,
            &mut state,
            keep,
            1,
            None,
            Vec::new(),
            cmds.collect(),
            cfg.clone(),
            1_000_000 + index as i64,
            None,
            None,
            None,
            None,
            None,
        )
        .expect("cycle");
        for s in &out.slots {
            assert!(!matches!(s, Slot::Immediate(_)), "refused");
        }
        let Some(entry) = out.entry else { return false };
        index += 1;
        let (mut a, _) = Applier::open(
            cell.node.store(),
            cell.node.path(),
            crate::rsm::tests::apply::cfg(),
            Arc::new(NoNotify),
        )
        .expect("open applier");
        let committed = ApplyCommitted {
            index,
            term: 1,
            entry,
        };
        a.apply(&committed).expect("it applies");
        a.durable_point().expect("durable point");
        true
    };
    let spec = MoveSpec {
        version: 3,
        ..spec("m-late", "jns2", 1, 0)
    };
    let queue = QueueConfig {
        namespace: Some("jns2".into()),
        ..h::qcfg()
    };
    let import = MoveOp::Import {
        spec: spec.clone(),
        rows: vec![WireRow {
            ks: Keyspace::Queues.slot() as u8,
            key: keys::queues(TENANT, "jepsen-1"),
            value: Some(serde_bytes::ByteBuf::from(rows::queue_encode(&queue))),
        }],
        appends: Vec::new(),
    };
    let drop_it = MoveOp::DropArrived {
        spec: spec.clone(),
        limit: 1000,
    };
    assert!(cycle(vec![MoveOp::Arrive {
        spec,
        aliases: Vec::new(),
    }]));
    let mut said = cycle(vec![import, drop_it.clone()]);
    for _ in 0..10 {
        if !said {
            break;
        }
        said = cycle(vec![drop_it.clone()]);
    }
    assert!(!said, "the drop ends");
    let left = cell.node.store().read(|r| {
        let mut left = Vec::new();
        for_each_row(r, &NsKey::new(TENANT, "jns2"), &[], &mut |ks, _k, _v| {
            left.push(ks);
            true
        })?;
        let row = r.kv(TENANT, crate::namespaces::CATALOG_KV_NS, &ns_key)?;
        Ok((left, row.map(|r| r.value)))
    });
    let (left, row) = left.expect("read");
    assert_eq!(left, Vec::new(), "rows of a namespace that is not here");
    let row = serde_json::from_slice(&row.expect("a row")).expect("json");
    assert_eq!(OwnerRow::from_json(&row), Some(lives));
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
    use crate::rsm::batcher::{plan_cycle_blocking, Command, KeepCfg, PlannerState, Slot};
    use crate::rsm::dedup::DedupFront;
    use crate::rsm::effect::{Effect, QueueConfig};
    use crate::rsm::moving::{ImportAppend, OwnerStates, WireRow};
    use crate::rsm::planner::catalog::{CatalogCommand, CatalogOp};
    use crate::rsm::planner::moving::MOVE_IMPORT_GAP;
    use crate::rsm::planner::PlanConfig;
    use crate::rsm::store::{keys, meta, rows, Keyspace, Store, TypedReads, TypedWrites, Writes};
    use crate::rsm::tests::apply::cfg as apply_cfg;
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
                cell.node.path(),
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
                    feed: None,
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
