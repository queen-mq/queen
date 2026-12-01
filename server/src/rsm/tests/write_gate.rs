//! 2.12 W1: the write gate on a node's own paths ([`crate::rsm::facade::gate`]).
//!
//! The memory guard was an HTTP middleware only: the Kafka facade's produce
//! (`push_records`), the connectors and the embedded API reached the store
//! with the node at its hard memory level. Here the node's memory level and
//! disk verdict come from the gate's test probes (the guard's global level is
//! never set from a test: tests share one process).

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicU8, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::{json, Value};

use crate::rsm::facade::real::RaftFacade;
use crate::rsm::facade::{Deadline, RecordPush, ReqCtx, Rsm, RsmBuildCtx, RsmError};

static SEQ: AtomicU64 = AtomicU64::new(0);

fn scratch(tag: &str) -> PathBuf {
    std::env::set_var("QUEEN_RAFT_MAP_BYTES", (256usize << 20).to_string());
    let dir = std::env::temp_dir().join(format!(
        "queen-rsm-write-gate-{tag}-{}-{}",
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
        disk_high_pct: 85.0,
        disk_low_pct: 80.0,
    }
}

async fn records(f: &RaftFacade, id: &str) -> Result<usize, RsmError> {
    let ctx = ReqCtx::new("default", Deadline::after(Duration::from_secs(5)));
    let out = f
        .push_records(
            ctx,
            vec![RecordPush {
                queue: "orders".into(),
                partition: "p1".into(),
                payload: format!("{{\"id\":\"{id}\"}}").into_bytes(),
                txn: Some(id.into()),
                headers: Vec::new(),
            }],
        )
        .await?;
    Ok(out.len())
}

async fn lock(f: &RaftFacade, op: Value) -> Value {
    let ops = crate::locks::parse_ops(json!([op]).as_array().unwrap()).expect("valid");
    crate::locks::apply(f, "default", Deadline::after(Duration::from_secs(5)), &ops)
        .await
        .unwrap_or_else(|e| panic!("the lock call failed: {e:?}"))
        .remove(0)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn an_in_process_write_is_refused_at_the_hard_level_and_on_a_full_disk() {
    let dir = scratch("inproc");
    let f = RaftFacade::open(&build_ctx(&dir)).expect("open facade");
    let end = Instant::now() + Duration::from_secs(10);
    while !f.cluster_allows(crate::rsm::effect::VERSION_5) {
        assert!(Instant::now() < end, "the cluster version never reached 5");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let level = Arc::new(AtomicU8::new(crate::memguard::LEVEL_OK));
    let disk = Arc::new(AtomicBool::new(false));
    let (l, d) = (level.clone(), disk.clone());
    f.write_gate_for_test()
        .set_memory_probe(Arc::new(move || l.load(Ordering::SeqCst)));
    f.write_gate_for_test()
        .set_disk_probe(Arc::new(move || d.load(Ordering::SeqCst)));

    assert_eq!(records(&f, "a").await.expect("room"), 1);
    let a = lock(
        &f,
        json!({"op":"acquire","name":"job","ttlSeconds":30,"owner":"a"}),
    )
    .await;
    assert_eq!(a["acquired"], true, "{a}");
    let t0 = a["token"].as_u64().unwrap();

    // The hard level: the Kafka produce path is refused 429, nothing stored.
    level.store(crate::memguard::LEVEL_HARD, Ordering::SeqCst);
    match records(&f, "b").await {
        Err(RsmError::Overloaded { .. }) => {}
        other => panic!("expected overloaded, got {other:?}"),
    }
    // A new lock is new data; a renewal of a held one is never refused.
    let r = lock(
        &f,
        json!({"op":"renew","name":"job","token":t0,"ttlSeconds":30,"owner":"a"}),
    )
    .await;
    assert_eq!(r["renewed"], true, "{r}");
    let ops = crate::locks::parse_ops(
        json!([{"op":"acquire","name":"other","ttlSeconds":30,"owner":"a"}])
            .as_array()
            .unwrap(),
    )
    .unwrap();
    let refused = crate::locks::apply(&f, "default", Deadline::after(Duration::from_secs(5)), &ops)
        .await
        .is_err();
    assert!(refused, "a new lock at the hard level is refused");

    // The disk gate: 507 for the same push.
    level.store(crate::memguard::LEVEL_OK, Ordering::SeqCst);
    disk.store(true, Ordering::SeqCst);
    match records(&f, "b").await {
        Err(RsmError::StorageFull) => {}
        other => panic!("expected storage_full, got {other:?}"),
    }
    disk.store(false, Ordering::SeqCst);
    assert_eq!(records(&f, "b").await.expect("room again"), 1);

    f.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}
