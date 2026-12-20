//! Layer 2 deterministic barrier & concurrency-interleaving race tests for:
//! 1. The `consume::steps` leader-takeover pin seam (`consume.step_finished.before_resolve`,
//!    `consume.pin_build.before_lock`, `consume.read_pins.err`), and
//! 2. Phase 5 partial RAM-cache tables (`store.settle_cut.after_count`,
//!    `store.upsert.after_lmdb_read`, plus multi-threaded writer/reader/checkpointer/
//!    restore_cut/evictor stress across `Dense`, `Prefixed`, and `Tree` layouts).
//!
//! All process-wide failpoint tests serialize on `HOOK_LOCK` so parallel tests
//! in the same binary never interfere with each other's armed points.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::{json, Value};

use crate::namespaces::{self, CROSS_INDEX_TENANT, CROSS_KV_NS};
use crate::rsm::batcher::BatcherConfig;
use crate::rsm::facade::groups::{group_place, placement_with, GroupRouter};
use crate::rsm::facade::real::RaftFacade;
use crate::rsm::facade::{
    AckReq, ApiReq, CrossRole, Deadline, PopOptions, PopPinnedReq, PopReq, PushReq, ReqCtx, Rsm,
    RsmBuildCtx, TxnReq,
};
use crate::rsm::faults::{self, TestGate};
use crate::rsm::store::{
    keys, CheckpointCut, HeedStore, Keyspace, Reads, Store, StoreMetrics, StoreOpts, TypedWrites,
    Writes,
};

const TENANT: &str = "race";
static SEQ: AtomicU64 = AtomicU64::new(0);
static HOOK_LOCK: Mutex<()> = Mutex::new(());

fn scratch(tag: &str) -> PathBuf {
    std::env::set_var("QUEEN_RAFT_MAP_BYTES", (256usize << 20).to_string());
    let dir = std::env::temp_dir().join(format!(
        "queen-rsm-races-{tag}-{}-{}",
        std::process::id(),
        SEQ.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("scratch dir");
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

fn ctx_ms(ms: u64) -> ReqCtx {
    ReqCtx::new(TENANT, Deadline::after(Duration::from_millis(ms)))
}

fn parse(s: &str) -> Value {
    serde_json::from_str(s).unwrap_or_else(|e| panic!("json {s}: {e}"))
}

async fn open_two_groups(dir: &Path) -> Vec<Arc<RaftFacade>> {
    let pins = Arc::new(HashMap::new());
    let mut groups = Vec::new();
    for g in 0..2 {
        let f = RaftFacade::open_group_for_test(
            &build_ctx(dir),
            BatcherConfig {
                maintenance_every_ms: 0,
                ..BatcherConfig::from_env()
            },
            placement_with(g, 1, 1, &pins),
            group_place(g, 1, &pins),
        )
        .unwrap_or_else(|e| panic!("open group {g}: {e}"));
        groups.push(Arc::new(f));
    }
    let end = Instant::now() + Duration::from_secs(20);
    for (g, f) in groups.iter().enumerate() {
        while !f.cluster_allows(crate::rsm::effect::VERSION_9) {
            assert!(Instant::now() < end, "group {g} never reached v9");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
    groups
}

async fn close_groups(groups: Vec<Arc<RaftFacade>>) {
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
                    assert!(Instant::now() < end, "facade still shared");
                    f = back;
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            }
        };
        f.shutdown().await;
    }
}

async fn setup_billing_queue(r: &GroupRouter) {
    let out = r
        .api(
            ctx(),
            ApiReq {
                method: "PUT".into(),
                path: "/api/v1/namespaces/billing".into(),
                query: None,
                body: json!({"group": 1}).to_string().into_bytes(),
            },
        )
        .await
        .expect("place");
    assert!(out.status < 300, "{}", out.body);
    let out = r
        .api(
            ctx(),
            ApiReq {
                method: "POST".into(),
                path: "/api/v1/configure".into(),
                query: None,
                body: json!({"queue": "billing.q", "namespace": "billing"})
                    .to_string()
                    .into_bytes(),
            },
        )
        .await
        .expect("configure");
    assert!(out.status < 300, "{}", out.body);
}

fn item(txn: &str, n: u64) -> Value {
    json!({"queue": "billing.q", "partition": "p0", "payload": {"n": n}, "transactionId": txn})
}

async fn push(r: &dyn Rsm, items: Value) {
    let _ = r
        .push(
            ctx(),
            PushReq {
                raw: json!({"items": items}).to_string().into_bytes(),
            },
        )
        .await
        .expect("push");
}

async fn pop_one(r: &dyn Rsm, lease_s: i32) -> Value {
    let mut options = PopOptions::default();
    options.lease_seconds = lease_s;
    let out = r
        .pop_wildcard(
            ctx(),
            PopReq {
                queue: "billing.q".into(),
                group: None,
                batch: 1,
                auto_ack: false,
                wait: false,
                timeout_ms: 500,
                options,
            },
        )
        .await
        .expect("pop");
    if out.empty {
        return Value::Null;
    }
    parse(&out.body)
}

async fn pop_pinned_one(r: &dyn Rsm, partition: &str, lease_s: i32) -> Value {
    let mut options = PopOptions::default();
    options.lease_seconds = lease_s;
    let out = r
        .pop_pinned(
            ctx(),
            PopPinnedReq {
                queue: "billing.q".into(),
                partition: partition.into(),
                group: None,
                batch: 1,
                auto_ack: false,
                wait: false,
                timeout_ms: 500,
                options,
            },
        )
        .await
        .expect("pop_pinned");
    if out.empty {
        return Value::Null;
    }
    parse(&out.body)
}

fn wall_us_plus(ms: i64) -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_micros() as i64
        + ms * 1000
}

/// Prepare a cross-step ack of `m0` directly on Group 1, then simulate a
/// leadership transition on Group 1's consumption engine (`on_leader` →
/// `reset` + `read_pins`), returning `(step_uuid_str, step_body_bytes)`.
async fn prepare_and_reopen_leader_on_g1(
    g1: &Arc<RaftFacade>,
    popped: &Value,
    txn_id: &str,
) -> (String, Vec<u8>) {
    let step = crate::frames::uuid_bytes_to_string(&crate::util::uuidv7_bytes());
    let body = json!({
        "operations": [{
            "type": "ack",
            "transactionId": txn_id,
            "partitionId": popped["partitionId"],
            "leaseId": popped["leaseId"],
            "status": "completed",
        }],
    })
    .to_string()
    .into_bytes();
    let prep_ctx = ReqCtx {
        request_id: crate::util::uuidv7_bytes(),
        cross: Some(CrossRole::Prepare {
            step: step.clone(),
            deadline_us: wall_us_plus(60_000),
            groups: vec![0, 1],
            decider: None,
        }),
        ..ctx()
    };
    let out = g1
        .transaction(prep_ctx, TxnReq { raw: body.clone() })
        .await
        .expect("prepare");
    assert_eq!(
        parse(&out.body)["vote"],
        "yes",
        "prepare voted no: {}",
        out.body
    );

    // Simulate a new leader taking over Group 1: clear the volatile engine
    // state and rebuild pins from the committed store (`a/<pid>/<group>`).
    // Mark single-voter lease age 0 so the test doesn't wait out the 5s clock
    // skew pause (`serve_after_us`) before serving pops.
    let applied = g1.health().applied;
    let engine = g1.engine_for_test();
    engine.set_leader_lease(Arc::new(|| Some(Duration::ZERO)));
    engine.on_leader(99, applied);
    let step_id = crate::frames::uuid_string_to_bytes(&step).expect("step uuid");
    assert!(
        engine.step_settled(&step_id),
        "reopened leader did not read pin: {}",
        engine.pins_for_test()
    );
    (step, body)
}

// ---------------------------------------------------------------------------
// Layer 2A: Deterministic consume::steps pin race tests
// ---------------------------------------------------------------------------

/// Park `Engine::step_finished` right AFTER removing `(pid, group)` from
/// `p.by_part` and releasing the shard lock, BEFORE `resolve_txn` runs.
/// Concurrent outside pops and acks arriving in that exact gap MUST still see
/// `part.reserved == Some(step)`, and once released `m0` must never redeliver
/// while `m1` is delivered immediately.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn race_step_finished_gap_blocks_outside_pop_and_ack() {
    let _serial = HOOK_LOCK.lock().unwrap_or_else(|p| p.into_inner());
    let dir = scratch("step-finished-gap");
    let groups = open_two_groups(&dir).await;
    let router = GroupRouter::with_namespaces(
        groups.iter().map(|f| f.clone() as Arc<dyn Rsm>).collect(),
        1,
        HashMap::new(),
    );
    setup_billing_queue(&router).await;

    push(&router, json!([item("m0", 0), item("m1", 1)])).await;
    let got = pop_one(&router, 1).await;
    assert_eq!(got["messages"][0]["transactionId"], "m0");
    // Wait for lease checkpoint so the new leader sees the lease row.
    tokio::time::sleep(Duration::from_millis(200)).await;

    let g1 = groups[1].clone();
    let (step, body) = prepare_and_reopen_leader_on_g1(&g1, &got, "m0").await;

    // Force the part to be built synchronously on the new leader as `Reserved(step)`.
    assert_eq!(
        pop_pinned_one(&*g1, "p0", 10).await,
        Value::Null,
        "pinned partition must not pop while prepared"
    );

    // Arm barrier inside `step_finished` right before `resolve_txn`.
    let gate = TestGate::new();
    let gate_cb = gate.clone();
    let _guard = faults::arm_test_point("consume.step_finished.before_resolve", move || {
        gate_cb.pause(Duration::from_secs(5));
        None
    });

    let g1_fin = g1.clone();
    let step_fin = step.clone();
    let body_fin = body.clone();
    let finish_task = tokio::spawn(async move {
        let fin_ctx = ReqCtx {
            request_id: crate::util::uuidv7_bytes(),
            cross: Some(CrossRole::Finish {
                step: step_fin,
                commit: true,
            }),
            ..ctx()
        };
        g1_fin.transaction(fin_ctx, TxnReq { raw: body_fin }).await
    });

    assert!(
        gate.wait_arrived(Duration::from_secs(5)),
        "apply never hit consume.step_finished.before_resolve"
    );

    // In the gap between `by_part.remove` and `resolve_txn`:
    // 1. A pop MUST still return empty (part is still reserved).
    assert_eq!(
        pop_one(&*g1, 10).await,
        Value::Null,
        "pop slipped through the gap inside step_finished!"
    );
    // 2. An outside ack of `m0` with a short deadline MUST fail (refused/reserved).
    let outside = g1
        .ack(
            ctx_ms(120),
            AckReq {
                raw: json!({
                    "consumerGroup": "__QUEUE_MODE__",
                    "acknowledgments": [{
                        "transactionId": "m0",
                        "partitionId": got["partitionId"],
                        "leaseId": got["leaseId"],
                        "status": "completed",
                    }],
                })
                .to_string()
                .into_bytes(),
                queue: None,
                group: String::new(),
            },
        )
        .await;
    let slipped = matches!(&outside, Ok(o) if parse(&o.body).as_array().is_some_and(|a| {
        a.first().and_then(|x| x.get("processed")).and_then(Value::as_bool) == Some(true)
    }));
    assert!(!slipped, "outside ack slipped through gap: {outside:?}");

    // Release `step_finished` and verify the post-commit state.
    gate.release();
    let fin_out = finish_task.await.expect("join").expect("finish ok");
    assert!(fin_out.committed, "{}", fin_out.body);

    // `m1` MUST be delivered immediately and `m0` MUST NEVER come back.
    let next = pop_one(&*g1, 10).await;
    assert_eq!(
        next["messages"][0]["transactionId"],
        "m1",
        "expected m1 after step finished, got: {next}; engine: {}",
        g1.engine_for_test().part_for_test(
            got["partitionId"].as_str().unwrap().parse().unwrap(),
            "__QUEUE_MODE__"
        )
    );

    drop(_guard);
    drop(g1);
    drop(router);
    close_groups(groups).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// Park `Engine::pin_build` right after reading `self.pinned == true` and
/// BEFORE locking `self.pins` (holding the shard lock), while `apply`'s
/// `CrossFinish` calls `step_row` (locking `self.pins` concurrently!) and then
/// enters `step_finished` waiting on the shard lock. Verifies no deadlock,
/// exact cursor adoption, zero redelivery of `m0`, and immediate delivery of `m1`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn race_pin_build_vs_step_row_and_step_finished() {
    let _serial = HOOK_LOCK.lock().unwrap_or_else(|p| p.into_inner());
    let dir = scratch("pin-build-vs-finish");
    let groups = open_two_groups(&dir).await;
    let router = GroupRouter::with_namespaces(
        groups.iter().map(|f| f.clone() as Arc<dyn Rsm>).collect(),
        1,
        HashMap::new(),
    );
    setup_billing_queue(&router).await;

    push(&router, json!([item("m0", 0), item("m1", 1)])).await;
    let got = pop_one(&router, 1).await;
    assert_eq!(got["messages"][0]["transactionId"], "m0");
    tokio::time::sleep(Duration::from_millis(200)).await;

    let g1 = groups[1].clone();
    let (step, body) = prepare_and_reopen_leader_on_g1(&g1, &got, "m0").await;

    // Part is NOT built yet on the reopened leader. Pause the very first
    // `pin_build` call triggered by a pop.
    let gate = TestGate::new();
    let fired = Arc::new(AtomicBool::new(false));
    let gate_cb = gate.clone();
    let fired_cb = fired.clone();
    let _guard = faults::arm_test_point("consume.pin_build.before_lock", move || {
        if !fired_cb.swap(true, Ordering::AcqRel) {
            gate_cb.pause(Duration::from_secs(5));
        }
        None
    });

    let g1_pop = g1.clone();
    let pop_task = tokio::spawn(async move { pop_pinned_one(&*g1_pop, "p0", 10).await });

    assert!(
        gate.wait_arrived(Duration::from_secs(5)),
        "pop never reached consume.pin_build.before_lock"
    );

    // While `ensure_part` is parked inside `pin_build`, fire `CrossFinish`:
    // `apply` calls `step_row` (locking `self.pins`) concurrently and then
    // waits on the shard lock in `step_finished`.
    let g1_fin = g1.clone();
    let finish_task = tokio::spawn(async move {
        let fin_ctx = ReqCtx {
            request_id: crate::util::uuidv7_bytes(),
            cross: Some(CrossRole::Finish { step, commit: true }),
            ..ctx()
        };
        g1_fin.transaction(fin_ctx, TxnReq { raw: body }).await
    });

    // Give `apply` a moment to apply `CursorSet` (`step_row`) and enter `step_finished`.
    // Use `std::thread::sleep` rather than `tokio::time::sleep` because `pop_task`
    // intentionally blocks its worker synchronously on `TestGate::pause`.
    std::thread::sleep(Duration::from_millis(80));
    gate.release();

    let first_pop = pop_task.await.expect("join pop");
    let fin_out = finish_task.await.expect("join finish").expect("finish ok");
    assert!(fin_out.committed, "{}", fin_out.body);

    // The racing pop must NEVER have seen `m0` (either empty while reserved,
    // or `m1` if it ran after).
    if !first_pop.is_null() {
        assert_eq!(
            first_pop["messages"][0]["transactionId"], "m1",
            "racing pop redelivered acked m0! {first_pop}"
        );
    } else {
        let next = pop_one(&*g1, 10).await;
        assert_eq!(
            next["messages"][0]["transactionId"], "m1",
            "m1 was not delivered after race: {next}"
        );
    }

    drop(_guard);
    drop(g1);
    drop(router);
    close_groups(groups).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// Exercise `Engine::read_pins` on a stale pin (no `p/<step>` row):
/// 1. Under healthy reads, the stale pin is dropped and the partition pops.
/// 2. When `r.kv` fails after `scan_kv` (`consume.read_pins.err`), the error
///    is captured in `pins_read_error_for_test()` and `read_pins` fails closed
///    (retains the scanned pin rather than dropping a live pin on store error).
#[test]
fn race_read_pins_drops_stale_pin_and_fails_closed_on_store_error() {
    let _serial = HOOK_LOCK.lock().unwrap_or_else(|p| p.into_inner());
    let dir = scratch("stale-pin-err");
    let store = Arc::new(HeedStore::open(&dir, &cache_opts(0)).expect("open"));
    let pid: u64 = 42;

    // Plant a stale pin row in `CROSS_INDEX_TENANT / queen-cross` with NO `p/<step>`.
    let stale_step = crate::util::uuidv7_bytes();
    let stale_str = crate::frames::uuid_bytes_to_string(&stale_step);
    {
        let mut w = store.write().expect("write");
        let pin_name = namespaces::cross_pin_key(pid, "__QUEUE_MODE__");
        let row = crate::rsm::store::rows::KvRow {
            value: json!({"step": stale_str, "tenant": TENANT})
                .to_string()
                .into_bytes(),
            version: 1,
            expires_at_us: None,
            created_at_us: 0,
            updated_at_us: 0,
        };
        w.put_kv(CROSS_INDEX_TENANT, CROSS_KV_NS, &pin_name, &row)
            .expect("put stale pin");
        w.commit().expect("commit");
    }

    let engine = crate::rsm::consume::Engine::new(store.clone());

    // 1. Healthy read_pins drops the stale pin.
    engine.read_pins();
    assert!(
        !engine.step_settled(&stale_step),
        "healthy read_pins kept a stale pin: {}",
        engine.pins_for_test()
    );

    // 2. Store error after scan_kv (`consume.read_pins.err`): recorded & fails closed.
    {
        let _guard = faults::arm_test_point("consume.read_pins.err", || {
            Some("injected pin verify io error".to_string())
        });
        engine.read_pins();
    }
    assert!(
        engine
            .pins_read_error_for_test()
            .as_deref()
            .is_some_and(|e| e.contains("injected pin verify io error")),
        "read_pins error not recorded: {:?}",
        engine.pins_read_error_for_test()
    );
    assert!(
        engine.step_settled(&stale_step),
        "read_pins must fail closed when store verify fails: {}",
        engine.pins_for_test()
    );

    // 3. Recovery: a subsequent healthy read_pins drops the stale pin again.
    engine.read_pins();
    assert!(
        !engine.step_settled(&stale_step),
        "recovery read_pins kept stale pin: {}",
        engine.pins_for_test()
    );

    drop(engine);
    drop(store);
    let _ = std::fs::remove_dir_all(&dir);
}

// ---------------------------------------------------------------------------
// Layer 2B: Deterministic Phase 5 partial-cache barrier & stress tests
// ---------------------------------------------------------------------------

const CACHE_KSS: [Keyspace; 3] = [Keyspace::Cursors, Keyspace::QueuePartitions, Keyspace::Kv];

fn sample_key(ks: Keyspace, idx: u64) -> Vec<u8> {
    match ks {
        Keyspace::Cursors => keys::cursors(10 + idx, "g0"),
        Keyspace::QueuePartitions => keys::queue_partitions("t0", "q0", 10 + idx),
        Keyspace::Kv => keys::kv("t0", "ns0", &format!("k{idx:03}")),
        _ => unreachable!(),
    }
}

fn cache_opts(cache_bytes: u64) -> StoreOpts {
    StoreOpts {
        map_bytes: Some(64 << 20),
        cache: true,
        cache_bytes,
        ..Default::default()
    }
}

fn store_get(s: &HeedStore, ks: Keyspace, k: &[u8]) -> Option<Vec<u8>> {
    s.read(|r| Ok(r.get_raw(ks, k)?.map(<[u8]>::to_vec)))
        .expect("read")
}

/// Park `HeedStore::settle_cut` right AFTER `settled.fetch_add(1)` and BEFORE
/// `t.settle()` drops `flying` sets. While paused across all 3 container kinds:
/// - `trim_cache()` MUST NOT evict the still-`flying` `v2` rows,
/// - readers MUST see `v2` (never stale `v1`),
/// - a clean cold key still loads properly from LMDB,
/// - after release, `trim_cache()` evicts `v2` cleanly and LMDB serves `v2`.
#[test]
fn race_settle_cut_after_count_preserves_flying_rows_against_evictor_and_readers() {
    let _serial = HOOK_LOCK.lock().unwrap_or_else(|p| p.into_inner());
    let dir = scratch("settle-cut-barrier");
    let s = Arc::new(HeedStore::open(&dir, &cache_opts(1)).expect("open"));

    // Seed v1 and a clean cold key in every layout, then durable-commit so they evict.
    {
        let mut w = s.write().expect("write");
        for ks in CACHE_KSS {
            w.put_raw(ks, &sample_key(ks, 1), b"v1").expect("put v1");
            w.put_raw(ks, &sample_key(ks, 2), b"cold-clean")
                .expect("put cold");
        }
        w.durable_commit().expect("durable 1");
    }
    for ks in CACHE_KSS {
        assert!(
            s.peek(ks, &sample_key(ks, 1)).is_none(),
            "{}: evicted",
            ks.name()
        );
        assert!(
            s.peek(ks, &sample_key(ks, 2)).is_none(),
            "{}: evicted",
            ks.name()
        );
    }

    // Overwrite key 1 with v2 and take a cut (now v2 is in `flying`).
    let mut cut = {
        let mut w = s.write().expect("write");
        for ks in CACHE_KSS {
            w.put_raw(ks, &sample_key(ks, 1), b"v2").expect("put v2");
        }
        w.take_cut().expect("take_cut").expect("cut")
    };

    let gate = TestGate::new();
    let gate_cb = gate.clone();
    let _guard = faults::arm_test_point("store.settle_cut.after_count", move || {
        gate_cb.pause(Duration::from_secs(5));
        None
    });

    let s_bg = s.clone();
    let ckpt_thread = std::thread::spawn(move || {
        s_bg.write_cut(&mut cut).expect("write_cut");
    });

    assert!(
        gate.wait_arrived(Duration::from_secs(5)),
        "write_cut never reached store.settle_cut.after_count"
    );

    // While `settled` bumped but `flying` is still attached:
    // 1. Eviction must NOT drop `v2` (still in `flying`).
    let _ = s.trim_cache();
    for ks in CACHE_KSS {
        assert_eq!(
            s.peek(ks, &sample_key(ks, 1)).flatten().as_deref(),
            Some(&b"v2"[..]),
            "{}: flying row was evicted before settle!",
            ks.name()
        );
        assert_eq!(
            store_get(&s, ks, &sample_key(ks, 1)).as_deref(),
            Some(&b"v2"[..])
        );
        // 2. Clean cold key still reads from LMDB accurately.
        assert_eq!(
            store_get(&s, ks, &sample_key(ks, 2)).as_deref(),
            Some(&b"cold-clean"[..])
        );
    }

    gate.release();
    ckpt_thread.join().expect("ckpt join");
    drop(_guard);

    // Now that `flying` settled, `trim_cache()` drops `v2` and LMDB serves `v2`.
    let _ = s.trim_cache();
    for ks in CACHE_KSS {
        assert!(
            s.peek(ks, &sample_key(ks, 1)).is_none(),
            "{}: settled row was not evicted",
            ks.name()
        );
        assert_eq!(
            store_get(&s, ks, &sample_key(ks, 1)).as_deref(),
            Some(&b"v2"[..]),
            "{}: LMDB did not hold v2 after settle",
            ks.name()
        );
    }

    drop(s);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Park `HeedStore::ram_upsert` right after reading the cold LMDB base row
/// (`store.upsert.after_lmdb_read`) while a concurrent reader `fill`s the key
/// into RAM (Case A) and while `fill` + `trim_cache()` re-evict it (Case B),
/// across `Dense`, `Prefixed`, and `Tree`.
#[test]
fn race_upsert_after_lmdb_read_against_concurrent_fill_and_evict() {
    let _serial = HOOK_LOCK.lock().unwrap_or_else(|p| p.into_inner());
    for ks in CACHE_KSS {
        let dir = scratch(&format!("upsert-race-{}", ks.name()));
        let s = Arc::new(HeedStore::open(&dir, &cache_opts(1)).expect("open"));
        let k = sample_key(ks, 7);
        {
            let mut w = s.write().expect("write");
            w.put_raw(ks, &k, b"base").expect("put");
            w.durable_commit().expect("durable");
        }
        assert!(s.peek(ks, &k).is_none(), "{}: evicted", ks.name());

        // Case A: concurrent reader fills `k` into RAM between LMDB read and retry.
        {
            let gate = TestGate::new();
            let gate_cb = gate.clone();
            let _guard = faults::arm_test_point("store.upsert.after_lmdb_read", move || {
                gate_cb.pause(Duration::from_secs(5));
                None
            });
            let (s_w, k_w) = (s.clone(), k.clone());
            let writer = std::thread::spawn(move || {
                let mut w = s_w.write().expect("write");
                let existed = w
                    .upsert_raw(ks, &k_w, &mut |cur, out| {
                        assert_eq!(
                            cur,
                            Some(&b"base"[..]),
                            "{}: wrong cur in case A",
                            ks.name()
                        );
                        out.extend_from_slice(cur.unwrap());
                        out.extend_from_slice(b"+A");
                        true
                    })
                    .expect("upsert A");
                assert!(existed, "{}: expected existed=true in case A", ks.name());
                w.durable_commit().expect("durable A");
            });

            assert!(gate.wait_arrived(Duration::from_secs(5)));
            // Fill `k` into RAM from a concurrent reader while writer is parked!
            assert_eq!(store_get(&s, ks, &k).as_deref(), Some(&b"base"[..]));
            assert_eq!(
                s.peek(ks, &k).flatten().as_deref(),
                Some(&b"base"[..]),
                "{}: reader did not fill RAM",
                ks.name()
            );
            gate.release();
            writer.join().expect("writer A join");
        }
        assert_eq!(store_get(&s, ks, &k).as_deref(), Some(&b"base+A"[..]));
        assert!(s.trim_cache().rows > 0 || s.peek(ks, &k).is_none());
        let _ = s.trim_cache();
        assert!(
            s.peek(ks, &k).is_none(),
            "{}: re-evicted before case B",
            ks.name()
        );

        // Case B: concurrent reader fills `k` AND evictor drops `k` before retry.
        {
            let gate = TestGate::new();
            let gate_cb = gate.clone();
            let _guard = faults::arm_test_point("store.upsert.after_lmdb_read", move || {
                gate_cb.pause(Duration::from_secs(5));
                None
            });
            let (s_w, k_w) = (s.clone(), k.clone());
            let writer = std::thread::spawn(move || {
                let mut w = s_w.write().expect("write");
                let existed = w
                    .upsert_raw(ks, &k_w, &mut |cur, out| {
                        assert_eq!(
                            cur,
                            Some(&b"base+A"[..]),
                            "{}: wrong cur in case B",
                            ks.name()
                        );
                        out.extend_from_slice(cur.unwrap());
                        out.extend_from_slice(b"+B");
                        true
                    })
                    .expect("upsert B");
                assert!(existed, "{}: expected existed=true in case B", ks.name());
                w.durable_commit().expect("durable B");
            });

            assert!(gate.wait_arrived(Duration::from_secs(5)));
            assert_eq!(store_get(&s, ks, &k).as_deref(), Some(&b"base+A"[..]));
            let _ = s.trim_cache();
            assert!(
                s.peek(ks, &k).is_none(),
                "{}: evictor did not drop",
                ks.name()
            );
            gate.release();
            writer.join().expect("writer B join");
        }
        assert_eq!(store_get(&s, ks, &k).as_deref(), Some(&b"base+A+B"[..]));

        drop(s);
        let _ = std::fs::remove_dir_all(&dir);
    }
}

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
    fn chance(&mut self, pm: u64) -> bool {
        self.below(1000) < pm
    }
}

/// Adversarial multi-threaded Phase 5 cache stress:
/// 4 readers (point gets + forward/reverse scans) + 1 writer (`put`, `upsert`,
/// `del`, `take_cut`, and periodic simulated checkpoint failures via
/// `restore_cut`) + 1 async checkpointer + 1 dedicated aggressive `trim_cache`
/// evictor thread, across `Dense`, `Prefixed`, and `Tree`.
/// Replayable via `QUEEN_RACE_SEED`.
#[test]
fn stress_phase5_cache_with_restore_cut_upsert_and_dedicated_evictor() {
    let _serial = HOOK_LOCK.lock().unwrap_or_else(|p| p.into_inner());
    let seed: u64 = std::env::var("QUEEN_RACE_SEED")
        .ok()
        .and_then(|s| s.trim().parse().ok())
        .unwrap_or(0xACE5_2026);
    let dir = scratch(&format!("stress-cache-{seed:x}"));
    let s = Arc::new(HeedStore::open(&dir, &cache_opts(256)).expect("open"));

    const SLOTS: u64 = 24;
    let gens: Vec<AtomicU64> = (0..CACHE_KSS.len() * SLOTS as usize)
        .map(|_| AtomicU64::new(0))
        .collect();
    let stop = AtomicBool::new(false);
    let restored = AtomicU64::new(0);

    let mk_key = |ki: usize, slot: u64, gen_v: u64| match CACHE_KSS[ki] {
        Keyspace::Cursors => keys::cursors(1 + slot, &format!("g{gen_v:04}")),
        Keyspace::QueuePartitions => {
            keys::queue_partitions("t0", &format!("q{slot:02}"), 1 + gen_v)
        }
        Keyspace::Kv => keys::kv("t0", &format!("n{slot:02}"), &format!("k{gen_v:04}")),
        _ => unreachable!(),
    };
    let mk_prefix = |ki: usize, slot: u64| match CACHE_KSS[ki] {
        Keyspace::Cursors => keys::cursors_prefix(1 + slot),
        Keyspace::QueuePartitions => keys::queue_partitions_prefix("t0", &format!("q{slot:02}")),
        Keyspace::Kv => keys::kv_ns_prefix("t0", &format!("n{slot:02}")),
        _ => unreachable!(),
    };

    let (tx, rx) = std::sync::mpsc::channel::<(CheckpointCut, bool)>();
    let (dtx, drx) = std::sync::mpsc::channel::<()>();

    let s_ref = &s;
    let stop_ref = &stop;
    let gens_ref = &gens;
    let restored_ref = &restored;
    std::thread::scope(|sc| {
        // Async checkpointer that randomly simulates a failed checkpoint via `restore_cut`.
        sc.spawn(move || {
            for (mut cut, fail_cut) in rx {
                if fail_cut {
                    s_ref.restore_cut(cut);
                    restored_ref.fetch_add(1, Ordering::Relaxed);
                } else {
                    s_ref.write_cut(&mut cut).expect("write_cut");
                }
                let _ = dtx.send(());
            }
        });

        // Dedicated aggressive evictor hammering `trim_cache()` continuously.
        sc.spawn(move || {
            while !stop_ref.load(Ordering::Relaxed) {
                let _ = s_ref.trim_cache();
                std::thread::yield_now();
            }
        });

        // 4 concurrent readers checking strict monotonicity & no resurrected deletes.
        for tid in 0..4u64 {
            sc.spawn(move || {
                let mut r = Rng(seed ^ (tid + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15));
                let mut seen: HashMap<(usize, Vec<u8>), (u64, bool)> = HashMap::new();
                let note = |seen: &mut HashMap<(usize, Vec<u8>), (u64, bool)>,
                            ki: usize,
                            k: &[u8],
                            val: Option<&[u8]>,
                            how: &str| {
                    let e = seen.entry((ki, k.to_vec())).or_insert((0, false));
                    match val {
                        Some(v) => {
                            let ver = u64::from_be_bytes(v[..8].try_into().unwrap());
                            assert!(
                                !e.1,
                                "seed {seed:#x} {how}: deleted key resurrected: {:?} ver={ver}",
                                k
                            );
                            assert!(
                                ver >= e.0,
                                "seed {seed:#x} {how}: version went backwards {ver} < {}",
                                e.0
                            );
                            e.0 = ver;
                        }
                        None => {
                            if e.0 > 0 {
                                e.1 = true;
                            }
                        }
                    }
                };
                while !stop_ref.load(Ordering::Relaxed) {
                    let ki = r.below(CACHE_KSS.len() as u64) as usize;
                    let ks = CACHE_KSS[ki];
                    let slot = r.below(SLOTS);
                    let live =
                        gens_ref[ki * SLOTS as usize + slot as usize].load(Ordering::Acquire);
                    if r.chance(650) {
                        let g = live.saturating_sub(r.below(2));
                        let k = mk_key(ki, slot, g);
                        let got = store_get(s_ref, ks, &k);
                        note(&mut seen, ki, &k, got.as_deref(), "get");
                    } else {
                        let pref = mk_prefix(ki, slot);
                        let rev = r.chance(500);
                        let mut rows = Vec::new();
                        s_ref
                            .read(|rd| {
                                let mut cb = |k: &[u8], v: &[u8]| {
                                    rows.push((k.to_vec(), v.to_vec()));
                                    true
                                };
                                if rev {
                                    rd.scan_rev_raw(ks, &[], &pref, usize::MAX, &mut cb)
                                } else {
                                    rd.scan_raw(ks, &[], &pref, usize::MAX, &mut cb)
                                }
                            })
                            .expect("scan");
                        let mut present = HashSet::new();
                        for (k, v) in &rows {
                            note(&mut seen, ki, k, Some(v), "scan");
                            present.insert(k.clone());
                        }
                        let gone: Vec<Vec<u8>> = seen
                            .iter()
                            .filter(|((sk, k), (ver, dead))| {
                                *sk == ki
                                    && *ver > 0
                                    && !*dead
                                    && k.starts_with(&pref)
                                    && !present.contains(k)
                            })
                            .map(|((_, k), _)| k.clone())
                            .collect();
                        for k in gone {
                            note(&mut seen, ki, &k, None, "scan");
                        }
                    }
                }
            });
        }

        // Writer driving puts, upserts (checking current version!), deletes, and cuts.
        let mut r = Rng(seed ^ 0xD1B5_4A32_D192_ED03);
        let mut w = s.write().expect("write");
        let mut live_vers: HashMap<(usize, Vec<u8>), u64> = HashMap::new();
        let mut deleted: Vec<(usize, Vec<u8>)> = Vec::new();
        let mut in_flight = false;
        let started = Instant::now();
        let mut round = 0u64;
        while started.elapsed() < Duration::from_secs(2) {
            round += 1;
            for _ in 0..48 {
                let ki = r.below(CACHE_KSS.len() as u64) as usize;
                let ks = CACHE_KSS[ki];
                let slot = r.below(SLOTS);
                let g_atom = &gens[ki * SLOTS as usize + slot as usize];
                let gen_v = g_atom.load(Ordering::Relaxed);
                let k = mk_key(ki, slot, gen_v);
                if r.chance(150) && live_vers.contains_key(&(ki, k.clone())) {
                    assert!(w.del_raw(ks, &k).expect("del"));
                    live_vers.remove(&(ki, k.clone()));
                    deleted.push((ki, k));
                    g_atom.store(gen_v + 1, Ordering::Release);
                    continue;
                }
                let prev = live_vers.get(&(ki, k.clone())).copied();
                let next_ver = prev.unwrap_or(0) + 1;
                let mut val = next_ver.to_be_bytes().to_vec();
                val.extend(std::iter::repeat_n(b'p', 16 + r.below(48) as usize));
                if r.chance(400) {
                    let want = val.clone();
                    let existed = w
                        .upsert_raw(ks, &k, &mut |cur, out| {
                            let seen_prev =
                                cur.map(|b| u64::from_be_bytes(b[..8].try_into().unwrap()));
                            assert_eq!(
                                seen_prev,
                                prev,
                                "seed {seed:#x}: upsert saw stale base on {}",
                                ks.name()
                            );
                            out.extend_from_slice(&want);
                            true
                        })
                        .expect("upsert");
                    assert_eq!(existed, prev.is_some());
                } else {
                    w.put_raw(ks, &k, &val).expect("put");
                }
                live_vers.insert((ki, k), next_ver);
            }
            if in_flight && drx.try_recv().is_ok() {
                in_flight = false;
            }
            if !in_flight && round % 2 == 0 {
                if let Some(cut) = w.take_cut().expect("cut") {
                    // Fail 1 in 4 cuts via `restore_cut` to stress flying→dirty handback.
                    let fail_cut = r.chance(250);
                    tx.send((cut, fail_cut)).expect("send cut");
                    in_flight = true;
                }
            }
        }
        if in_flight {
            drx.recv().expect("last cut");
        }
        stop.store(true, Ordering::Relaxed);
        drop(tx);
        // Final durable commit + verify every single live and deleted key.
        w.durable_commit().expect("final durable");
        drop(w);

        for ((ki, k), ver) in &live_vers {
            let got = store_get(&s, CACHE_KSS[*ki], k).expect("live row missing");
            assert_eq!(u64::from_be_bytes(got[..8].try_into().unwrap()), *ver);
        }
        for (ki, k) in &deleted {
            assert!(
                store_get(&s, CACHE_KSS[*ki], k).is_none(),
                "seed {seed:#x}: deleted key came back after final durable commit"
            );
        }
    });

    assert!(
        StoreMetrics::get(&s.metrics().cache_misses) > 0,
        "expected cache misses"
    );
    assert!(
        StoreMetrics::get(&s.metrics().cache_evicted_rows) > 0,
        "expected cache evictions"
    );
    assert!(
        restored.load(Ordering::Relaxed) > 0,
        "expected restore_cut paths exercised"
    );

    drop(s);
    let _ = std::fs::remove_dir_all(&dir);
}
