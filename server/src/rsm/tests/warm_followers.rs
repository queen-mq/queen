//! Warm followers (2026-12-18), on a three-node cluster in `segment` mode.
//!
//! Until this date a node that became leader dropped its dedup front and read
//! each partition's window from disk on that partition's first push: after a
//! leader kill at 300k msg/s over 1,000 partitions with a 15-minute window,
//! pushes stalled ~70 s (VM run 2026-12-18). Now apply adds every committed
//! append's ids to the front on every node. The dedup mode is a process
//! global set at boot, so the cluster runs in a child process of this test
//! binary with `QUEEN_RAFT_DEDUP_INDEX=segment` (the pattern of
//! `store_sigbus`); without [`CHILD_ENV`] the child test does nothing.
//!
//! What it proves: after the leader that took a partition's pushes is gone,
//! the new leader answers every repeat of them `duplicate` without reading
//! the partition's window itself (no planner seed), because its front got
//! the ids while it followed.

use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::{json, Value};

use super::leader_lease::{close, cluster_config, leading, open};
use super::ports::free_ports;
use super::rowless::{configure, ctx, parse, push, scratch};
use crate::rsm::facade::real::RaftFacade;
use crate::rsm::facade::{PushReq, Rsm};

const CHILD_ENV: &str = "QUEEN_RSM_WARM_FOLLOWERS_CHILD";
const CHILD_TEST: &str = "rsm::tests::warm_followers::warm_followers_child";
const PASSED: &str = "WARM-FOLLOWERS-CHILD-PASSED";

#[test]
fn a_new_leader_finds_the_old_leaders_ids_without_reading_any_window() {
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
        "the segment-mode cluster failed (status {:?}):\n{stdout}\n{stderr}",
        out.status
    );
}

async fn one_leader(nodes: &[Option<Arc<RaftFacade>>]) -> usize {
    let end = Instant::now() + Duration::from_secs(20);
    loop {
        let l = leading(nodes);
        if l.len() == 1 {
            return l[0];
        }
        assert!(Instant::now() < end, "no single leader: {l:?}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Every item's status of a push of `ids` to `(q, part)`.
async fn statuses(f: &RaftFacade, q: &str, part: &str, ids: &[String]) -> Vec<String> {
    let items: Vec<Value> = ids
        .iter()
        .map(|id| json!({ "queue": q, "partition": part, "payload": { "id": id }, "transactionId": id }))
        .collect();
    let out = f
        .push(
            ctx(),
            PushReq {
                raw: serde_json::to_vec(&json!({ "items": items })).unwrap(),
            },
        )
        .await
        .expect("push");
    parse(&out.body)
        .as_array()
        .expect("push array")
        .iter()
        .map(|it| it["status"].as_str().unwrap_or("?").to_string())
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn warm_followers_child() {
    if std::env::var(CHILD_ENV).is_err() {
        return;
    }
    // What the production boot seam does (`real_builder`).
    crate::rsm::dedup::set_record_index_mode(crate::rsm::dedup::IndexMode::from_env());
    assert_eq!(
        crate::rsm::dedup::record_index_mode(),
        crate::rsm::dedup::IndexMode::Segment
    );
    let dir = scratch("warm-followers");
    let ports = free_ports(3);
    // All three at once: a fresh node asks its peers whether a cluster exists
    // before it initializes one, and waits for them to answer.
    let opened = futures_util::future::join_all((1..=3u64).map(|id| {
        let d = dir.join(format!("n{id}"));
        let c = cluster_config(&ports, id);
        async move { open(&d, c).await }
    }))
    .await;
    let mut nodes: Vec<Option<Arc<RaftFacade>>> = opened.into_iter().map(Some).collect();
    let l = one_leader(&nodes).await;
    let leader = nodes[l].clone().expect("the leader");
    let (q, part) = ("warm", "p");
    configure(&leader, q, json!({ "dedupWindowSeconds": 600 })).await;
    // Three pushes of 100 through the first leader: messages 0..300.
    for at in (0..300).step_by(100) {
        push(&leader, q, part, at, 100).await;
    }
    drop(leader);
    // Every follower's front got the 300 ids from apply.
    let end = Instant::now() + Duration::from_secs(20);
    for (i, n) in nodes.iter().enumerate() {
        if i == l {
            continue;
        }
        let front = n.as_ref().expect("a follower").dedup_front_for_test();
        while front.stats().warm_inserts < 300 {
            assert!(
                Instant::now() < end,
                "node {i} applied too little: {:?}",
                front.stats()
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
    // The leader goes.
    close(nodes[l].take().expect("the leader")).await;
    let m = one_leader(&nodes).await;
    let next = nodes[m].clone().expect("the new leader");
    let front = next.dedup_front_for_test();
    let seeds_before = front.stats().planner_seeds;
    // Every repeat is a duplicate, and the new leader read no window for it.
    let ids: Vec<String> = (0..300).map(|i| format!("{part}-{i}")).collect();
    let got = statuses(&next, q, part, &ids).await;
    assert!(
        got.iter().all(|s| s == "duplicate"),
        "repeats not found after the leader change: {:?}",
        got.iter()
            .filter(|s| *s != "duplicate")
            .take(5)
            .collect::<Vec<_>>()
    );
    assert_eq!(
        front.stats().planner_seeds,
        seeds_before,
        "the new leader read the partition's window itself: {:?}",
        front.stats()
    );
    drop(next);
    for n in nodes.iter_mut() {
        if let Some(f) = n.take() {
            close(f).await;
        }
    }
    let _ = std::fs::remove_dir_all(&dir);
    println!("{PASSED}");
}
