//! A stream's namespace comes back to a sub-cluster it was in before.

use super::super::cross_sim::{configure, place};
use super::*;

/// One cycle of `s` through `r`, over the message that waits: it opens the
/// window `opens` and closes `closes`.
async fn turn(r: &dyn Rsm, s: &Sums, opens: &str, closes: Option<&str>) {
    let popped = pop(r, s.source, Some(SUMS), 1).await.expect("pop");
    let mut ops = vec![json!({"type": "upsert", "key": opens, "value": {"n": 1}})];
    ops.extend(closes.map(|key| json!({"type": "delete", "key": key})));
    let body = json!({"query_id": s.id, "partition_id": popped["partitionId"],
        "consumer_group": SUMS, "state_ops": ops,
        "ack": {"leaseId": popped["leaseId"], "status": "completed", "count": 1}});
    let out = asked(r, "POST", "/streams/v1/cycle", &body).await;
    assert_eq!(out.expect("a cycle")["success"], true);
}

/// The windows of `s` that are open in group `g`, whoever the partition is.
fn windows_in(g: &RaftFacade) -> Vec<String> {
    use crate::rsm::store::{keys, Keyspace, Reads, Store};
    let mut open = Vec::new();
    g.store_for_test()
        .read(|r| {
            r.scan_raw(Keyspace::StreamsState, &[], &[], usize::MAX, &mut |k, _| {
                open.push(keys::streams_state_key_of(k).expect("a key"));
                true
            })
        })
        .expect("read");
    open
}

/// A window that is open when its namespace leaves a sub-cluster is closed in
/// the next one. The first has nothing of it once the copy that was left
/// behind is gone, and the namespace comes back with the windows it has by
/// then. Until 2026-12-25 the first kept the window for good, and each move
/// back called itself off: "the copy differs from the source".
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stream_comes_back_without_the_windows_closed_since() {
    let dir = scratch("stream-back");
    let gs = open_groups(&dir, 50).await;
    grant_streams(&gs).await;
    let r = router_of(&gs);
    place(&r, "billing", 1).await;
    for q in ["billing.orders", "billing.sums"] {
        configure(&r, q, "billing").await;
    }
    let two = json!([
        item("billing.orders", "p0", 1),
        item("billing.orders", "p0", 2)
    ]);
    push(&r, two).await.expect("push");
    let s = Sums::of(&r, "billing.orders", "billing.sums").await;
    turn(&r, &s, "w1", None).await;

    moves(&gs, "m-there", 1, 2).await;
    turn(&r, &s, "w2", Some("w1")).await;
    keep_time_over(&gs[1], "billing").await;
    copy_goes(&gs, 1, "billing").await;
    assert_eq!(windows_in(&gs[1]), [""; 0], "of a namespace that left");

    moves(&gs, "m-back", 2, 1).await;
    assert_eq!(windows_in(&gs[1]), ["w2"]);
    drop(r);
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}
