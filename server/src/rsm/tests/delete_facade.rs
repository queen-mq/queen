//! A queue delete through the real facade (2.12, D4 and D5): a request that
//! reaches its deadline answers `202 deleting` while the leader goes on
//! deleting in the background, a second `DELETE` of the same queue joins the
//! running one, and a push into the queue meanwhile is refused with a retry.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use serde_json::Value;

use crate::rsm::facade::real::RaftFacade;
use crate::rsm::facade::{ApiReq, Deadline, PushReq, ReqCtx, Rsm, RsmBuildCtx};

static SEQ: AtomicU64 = AtomicU64::new(0);

fn scratch(tag: &str) -> PathBuf {
    std::env::set_var("QUEEN_RAFT_MAP_BYTES", (256usize << 20).to_string());
    let dir = std::env::temp_dir().join(format!(
        "queen-rsm-delete-facade-{tag}-{}-{}",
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

fn ctx(budget: Duration) -> ReqCtx {
    ReqCtx::new(crate::config::DEFAULT_TENANT, Deadline::after(budget))
}

async fn delete(facade: &RaftFacade, queue: &str, budget: Duration) -> (u16, Value) {
    let out = facade
        .api(
            ctx(budget),
            ApiReq {
                method: "DELETE".into(),
                path: format!("/api/v1/resources/queues/{queue}"),
                query: None,
                body: Vec::new(),
            },
        )
        .await
        .expect("delete");
    (out.status, serde_json::from_str(&out.body).expect("json"))
}

/// `n` partitions of `queue`, one message each.
async fn partitions(facade: &RaftFacade, queue: &str, n: usize) {
    for start in (0..n).step_by(1_000) {
        let items: Vec<Value> = (start..(start + 1_000).min(n))
            .map(|i| {
                serde_json::json!({
                    "queue": queue,
                    "partition": format!("p{i}"),
                    "payload": {"i": i},
                    "transactionId": format!("t{i}"),
                })
            })
            .collect();
        let raw = serde_json::to_vec(&serde_json::json!({ "items": items })).expect("body");
        facade
            .push(ctx(Duration::from_secs(30)), PushReq { raw })
            .await
            .expect("push");
    }
}

/// T5. The first `DELETE` has no time left: `202` with what is left, and the
/// delete goes on. A push into the queue while it runs is not answered
/// `queued`. A second `DELETE` joins the running one and answers `200
/// deleted` when it ends; after that the queue is gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_delete_past_its_deadline_answers_202_and_finishes_in_the_background() {
    let dir = scratch("bg");
    let facade = RaftFacade::open(&build_ctx(&dir)).expect("open facade");
    partitions(&facade, "big", 12_000).await;

    let (status, body) = delete(&facade, "big", Duration::from_millis(50)).await;
    assert_eq!(status, 202, "{body}");
    assert_eq!(body["deleting"], true, "{body}");
    assert_eq!(body["deleted"], false, "{body}");
    assert!(body["partitionsLeft"].as_u64().is_some(), "{body}");
    let running = facade.deletes_running();
    assert_eq!(running, 1, "the delete runs on after its answer");

    // Once its first page is done the delete holds pushes off the queue.
    let tenant = crate::config::DEFAULT_TENANT;
    let end = std::time::Instant::now() + Duration::from_secs(30);
    while facade
        .delete_left(tenant, "big")
        .is_some_and(|left| left == 0 || left >= 12_000)
    {
        assert!(
            std::time::Instant::now() < end,
            "the delete made no progress"
        );
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    // A push while it runs: refused with a retry (an error, or an item that
    // is not `queued`) — unless the delete ended in between.
    let raw =
        br#"{"items":[{"queue":"big","partition":"p1","payload":{"x":1},"transactionId":"late"}]}"#
            .to_vec();
    let pushed = facade
        .push(ctx(Duration::from_secs(5)), PushReq { raw })
        .await;
    let still = facade.deletes_running() == 1;
    match &pushed {
        Ok(out) => {
            let v: Value = serde_json::from_str(&out.body).expect("json");
            assert!(
                !still || v[0]["status"] != "queued",
                "a push into a queue being deleted was queued: {v}"
            );
        }
        Err(e) => assert_eq!(e.code(), "retry", "refused with a retry: {e:?}"),
    }

    // The same push with a message for another queue in it: told the same.
    // Until 2026-12-22 the message for the queue being deleted was answered
    // `error`, final, instead of "send it again".
    let raw = br#"{"items":[
        {"queue":"big","partition":"p2","payload":{"x":2},"transactionId":"late-2"},
        {"queue":"other","partition":"p","payload":{"x":2},"transactionId":"other-2"}]}"#
        .to_vec();
    let both = facade
        .push(ctx(Duration::from_secs(5)), PushReq { raw })
        .await;
    let still = facade.deletes_running() == 1;
    match &both {
        Ok(out) => assert!(
            !still && !out.body.contains("\"error\""),
            "a push into a queue being deleted and another one: {}",
            out.body
        ),
        Err(e) => assert_eq!(e.code(), "retry", "refused with a retry: {e:?}"),
    }

    let joined = facade.deletes_running() == 1;
    let (status, body) = delete(&facade, "big", Duration::from_secs(60)).await;
    assert_eq!(status, 200, "{body}");
    if joined {
        assert_eq!(body["deleted"], true, "the second DELETE joined: {body}");
    }
    assert_eq!(facade.deletes_running(), 0);
    let (status, body) = delete(&facade, "big", Duration::from_secs(5)).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["existed"], false, "the queue is gone: {body}");
    facade.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}
