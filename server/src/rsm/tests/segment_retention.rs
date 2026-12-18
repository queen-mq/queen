//! Retention under `DEDUP_INDEX=segment` (2026-12-18), on a whole node.
//!
//! That mode writes no `txns` row, and retention read every message's age
//! from its row: no partition's watermark ever moved and no queue-log file was
//! reclaimed (VM run 2026-12-18: 1,000 partitions at `log_start` 0 after 31
//! minutes of a 5-minute completed retention). The dedup mode is a process
//! global set at boot, so the node runs in a child process of this test
//! binary with `QUEEN_RAFT_DEDUP_INDEX=segment` (the pattern of
//! `store_sigbus`); without [`CHILD_ENV`] the child test does nothing.
//!
//! What it proves: with no `txns` row at all, completed retention removes the
//! messages a group consumed (their ages read from the queue log), a repeat of
//! a removed message is still answered `duplicate` while it is inside the
//! dedup window (the hash watermark waits for the window, so the queue log
//! keeps its hashes), and the hash watermark follows once the window passed.

use std::process::Command;
use std::time::{Duration, Instant};

use serde_json::{json, Value};

use super::rowless::{all, configure, ctx, drain, open, parse, push, scratch, state, version_six};
use crate::rsm::facade::{PushReq, Rsm};

const CHILD_ENV: &str = "QUEEN_RSM_SEGMENT_RETENTION_CHILD";
const CHILD_TEST: &str = "rsm::tests::segment_retention::segment_retention_child";
const PASSED: &str = "SEGMENT-RETENTION-CHILD-PASSED";

#[test]
fn segment_mode_retention_removes_consumed_messages_and_keeps_dedup_for_its_window() {
    let exe = std::env::current_exe().expect("the test binary");
    let out = Command::new(exe)
        .args(["--exact", CHILD_TEST, "--nocapture", "--test-threads", "1"])
        .env(CHILD_ENV, "1")
        .env("QUEEN_RAFT_DEDUP_INDEX", "segment")
        .output()
        .expect("run the child");
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        out.status.success() && stdout.contains(PASSED),
        "the segment-mode node failed (status {:?}):\n{stdout}\n{stderr}",
        out.status
    );
}

/// The status a push of one message `(q, part, transactionId)` is answered.
async fn push_status(
    facade: &crate::rsm::facade::real::RaftFacade,
    q: &str,
    part: &str,
    id: &str,
) -> String {
    let out = facade
        .push(
            ctx(),
            PushReq {
                raw: serde_json::to_vec(&json!({ "items": [{
                    "queue": q, "partition": part, "payload": { "again": id }, "transactionId": id,
                }]}))
                .unwrap(),
            },
        )
        .await
        .expect("push");
    let body: Value = parse(&out.body);
    body[0]["status"].as_str().unwrap_or("?").to_string()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn segment_retention_child() {
    if std::env::var(CHILD_ENV).is_err() {
        return;
    }
    // What the production boot seam does (`real_builder`); a test that builds
    // the facade directly must do it itself, or apply stays in `rows` mode.
    crate::rsm::dedup::set_record_index_mode(crate::rsm::dedup::IndexMode::from_env());
    let dir = scratch("segment-retention");
    let facade = open(&dir);
    assert_eq!(
        crate::rsm::dedup::record_index_mode(),
        crate::rsm::dedup::IndexMode::Segment,
        "the child must run in segment mode"
    );
    let (q, parts) = ("seg", ["x"]);
    configure(
        &facade,
        q,
        json!({
            "dedupWindowSeconds": 4,
            "retentionEnabled": true,
            "completedRetentionSeconds": 1,
        }),
    )
    .await;
    version_six(&facade).await;
    let pushed = Instant::now();
    // Eight appends of five messages: offsets 0..40.
    for at in (0..40).step_by(5) {
        push(&facade, q, "x", at, 5).await;
    }
    // One group consumes and acks every message.
    let seen = drain(&facade, q, Some("g"), 10, false, &all()).await;
    assert_eq!(seen["x"].len(), 40, "{seen:?}");

    // Completed retention removes them, with not one txns row in the store.
    let mut last = None;
    loop {
        let (rows, ps) = state(&facade, q, &parts);
        assert_eq!(rows, 0, "segment mode writes no txns row");
        if ps[0].log_start == 40 {
            break;
        }
        assert!(
            pushed.elapsed() < Duration::from_secs(3),
            "completed retention never removed the consumed messages: {last:?}"
        );
        last = Some(ps);
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    // Still inside the dedup window: the queue log keeps the hashes, a repeat
    // of a removed message is a duplicate.
    let p = state(&facade, q, &parts).1.remove(0);
    assert!(
        pushed.elapsed() < Duration::from_millis(3_500),
        "too slow to test inside the window"
    );
    assert!(
        p.txns_start < 40,
        "the hashes left with the messages: {p:?}"
    );
    assert_eq!(push_status(&facade, q, "x", "x-3").await, "duplicate");

    // Past the window the hash watermark follows the log.
    let mut last = None;
    loop {
        let p = state(&facade, q, &parts).1.remove(0);
        if p.txns_start >= 40 {
            break;
        }
        assert!(
            pushed.elapsed() < Duration::from_secs(12),
            "the hash watermark never followed the window: {last:?}"
        );
        last = Some(p);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    facade.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
    println!("{PASSED}");
}
