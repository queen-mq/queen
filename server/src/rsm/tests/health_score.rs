//! `GET /api/v1/status/health` end to end through the real [`RaftFacade`]:
//! the route answers the score with its fields, reads this node's own facts
//! (its `health` object), and judges a queue of the asking tenant from the
//! same walk the overview reads.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use serde_json::{json, Value};

use crate::rsm::facade::real::RaftFacade;
use crate::rsm::facade::{ApiReq, Deadline, PushReq, ReqCtx, Rsm, RsmBuildCtx};

static SEQ: AtomicU64 = AtomicU64::new(0);

fn scratch(tag: &str) -> PathBuf {
    std::env::set_var("QUEEN_RAFT_MAP_BYTES", (256usize << 20).to_string());
    let dir = std::env::temp_dir().join(format!(
        "queen-rsm-health-score-{tag}-{}-{}",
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

fn ctx() -> ReqCtx {
    ReqCtx::new(
        crate::config::DEFAULT_TENANT,
        Deadline::after(Duration::from_secs(10)),
    )
}

async fn push(f: &RaftFacade, queue: &str, n: usize) {
    let items: Vec<Value> = (0..n)
        .map(|i| json!({"queue": queue, "partition": "0", "payload": {"n": i}}))
        .collect();
    let out = f
        .push(
            ctx(),
            PushReq {
                raw: json!({ "items": items }).to_string().into_bytes(),
            },
        )
        .await
        .expect("push");
    let v: Value = serde_json::from_str(&out.body).expect("push body");
    for it in v.as_array().expect("push array") {
        assert_eq!(it["status"], "queued", "{it}");
    }
}

async fn health(f: &RaftFacade) -> Value {
    let out = f
        .api(
            ctx(),
            ApiReq {
                method: "GET".to_string(),
                path: "/api/v1/status/health".to_string(),
                query: None,
                body: Vec::new(),
            },
        )
        .await
        .expect("api call");
    assert_eq!(out.status, 200, "{}", out.body);
    serde_json::from_str(&out.body).unwrap_or_else(|e| panic!("bad JSON: {e}\n{}", out.body))
}

fn reason<'a>(v: &'a Value, check: &str) -> Option<&'a Value> {
    v["reasons"]
        .as_array()
        .expect("reasons")
        .iter()
        .find(|r| r["check"] == check)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn the_route_answers_the_score_with_its_checks_and_judges_a_queue() {
    let dir = scratch("route");
    let f = RaftFacade::open(&build_ctx(&dir)).expect("open facade");

    let v = health(&f).await;
    let score = v["score"].as_i64().expect("score");
    assert!((0..=100).contains(&score), "{v}");
    assert!(v["band"].is_string(), "{v}");
    for part in ["cluster", "capacity", "apps", "dataAtRisk"] {
        let p = v["parts"][part].as_f64().unwrap_or(-1.0);
        assert!((0.0..=100.0).contains(&p), "{part}: {v}");
    }
    for k in [
        "reasons",
        "checks",
        "notMeasured",
        "nodes",
        "formula",
        "weights",
        "bands",
        "answeredBy",
        "computedAt",
        "ackRowsMissing",
    ] {
        assert!(v.get(k).is_some(), "{k}: {v}");
    }
    assert_eq!(v["tenant"], crate::config::DEFAULT_TENANT);
    // 15 minutes, or what this process has run (60 s at least).
    let w = v["windowSeconds"].as_f64().expect("windowSeconds");
    assert!((60.0..=900.0).contains(&w), "{w}");
    // This node is read, with its own health facts: nothing says otherwise.
    let nodes = v["nodes"].as_array().expect("nodes");
    assert!(nodes.iter().any(|n| n["reachable"] == true), "{v}");
    assert!(
        !v["notMeasured"]
            .as_array()
            .expect("notMeasured")
            .iter()
            .any(|n| n["check"] == "health"),
        "{v}"
    );
    // Its memory and disk are judged; one voter is a setup reason.
    let checks = v["checks"].as_array().expect("checks");
    assert!(checks.iter().any(|c| c["check"] == "disk"), "{v}");
    assert!(checks.iter().any(|c| c["check"] == "memory"), "{v}");
    let setup = reason(&v, "setup").expect("one voter is a reason");
    assert_eq!(setup["impact"], 80.0, "{setup}");
    assert!(reason(&v, "backlog").is_none(), "{v}");

    // 150 messages nobody has acked: a backlog with nothing drained. The
    // dashboard rows are one store per process, which the other tests of
    // this binary write too: a name of its own keeps their acks out.
    let queue = format!(
        "health-score-orders-{}",
        SEQ.fetch_add(1, Ordering::Relaxed)
    );
    push(&f, &queue, 150).await;
    let v = health(&f).await;
    let backlog = reason(&v, "backlog").expect("a backlog reason");
    assert_eq!(backlog["subject"]["queue"], queue.as_str(), "{backlog}");
    assert_eq!(backlog["part"], "apps", "{backlog}");
    assert_eq!(backlog["score"], 20.0, "{backlog}");
    // Apps cost at most their weight: 20 of 100 at 0, 16 at 20.
    assert_eq!(backlog["impact"], 84.0, "{backlog}");
    assert!(v["score"].as_i64().expect("score") <= 80, "{v}");

    drop(f);
    let _ = std::fs::remove_dir_all(&dir);
}
