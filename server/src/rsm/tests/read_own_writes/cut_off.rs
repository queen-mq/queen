//! A node that is cut off from its cluster does not say "not found": what is
//! not in its own copy can have been made since, by the others.

use std::time::Instant;

use super::*;
use crate::config::DEFAULT_TENANT as TENANT;
use crate::rsm::facade::RsmError;
use crate::rsm::store::TypedReads;

/// `call`, a method and a path, through `f`, which has `ms` to answer it.
async fn within(f: &RaftFacade, ms: u64, call: &str, body: &Value) -> Result<u16, RsmError> {
    let (method, path) = call.split_once(' ').expect("a method and a path");
    let req = ApiReq {
        method: method.into(),
        path: path.into(),
        query: None,
        body: match body {
            Value::Null => Vec::new(),
            body => body.to_string().into_bytes(),
        },
    };
    let cx = ReqCtx::new(TENANT, Deadline::after(Duration::from_millis(ms)));
    f.api(cx, req).await.map(|out| out.status)
}

/// Until 2026-12-25 it said it, once it had waited for the rest of its cluster
/// in vain: of a stream's new partition (Jepsen `mv-streams-part`), and of every
/// other thing that has a name. Only what is looked for by its id was not "not
/// found", since 2026-12-23.
///
/// The node applies nothing here while the cluster makes the queue and its
/// partition. A route that does not exist is not there in any case.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_node_that_is_cut_off_does_not_say_not_found() {
    let _one = ONE_AT_A_TIME.lock().await;
    let (nodes, dirs, l) = three_facades("cut-off").await;
    let (leader, node) = (nodes[l].clone(), nodes[(l + 1) % 3].clone());
    let made = |call: &'static str, body: Value| {
        let leader = leader.clone();
        async move {
            let (s, b) = api(&leader, "POST", call.into(), body).await;
            assert!(s < 300, "{call}: {s} {b}");
            b
        }
    };
    let grant = json!({"tenant": TENANT, "kind": "streams", "enabled": true});
    made("/api/v1/resources/quota", grant).await;
    for queue in ["orders", "sums"] {
        made("/api/v1/configure", json!({ "queue": queue })).await;
    }
    let stream = json!({"name": "sums", "source_queue": "orders", "sink_queue": "sums",
                        "config_hash": "h1"});
    let query = made("/streams/v1/queries", stream).await["query_id"].clone();
    // The node has the stream: it is asked only for what is made next.
    let known = json!({"query_id": &query});
    let known = within(&node, 20_000, "POST /streams/v1/state/partitions", &known).await;
    assert!(matches!(known, Ok(200)), "{known:?}");

    let held = ApplyHeld::new(&node);
    made("/api/v1/configure", json!({"queue": "later"})).await;
    push(&leader, "orders", 1).await;
    // A push is answered when it is committed, and applied here after that.
    let end = Instant::now() + Duration::from_secs(30);
    let pid = loop {
        if let Some(pid) = leader.with_store_for_test(|r| r.pid_of(TENANT, "orders", "p")) {
            break pid.to_string();
        }
        assert!(Instant::now() < end, "the leader has no partition");
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    let state = json!({"query_id": &query, "partition_id": &pid, "keys": ["last"]});
    let cycle = json!({"query_id": &query, "partition_id": &pid, "consumer_group": "g",
                       "state_ops": [], "push_items": []});
    let calls = [
        ("GET /api/v1/resources/queues/later", Value::Null),
        ("GET /api/v1/status/queues/later", Value::Null),
        ("POST /streams/v1/state/get", state),
        ("POST /streams/v1/cycle", cycle),
    ];
    let mut wrong = Vec::new();
    for (call, body) in &calls {
        let out = within(&node, 300, call, body).await;
        if !matches!(out, Err(RsmError::Timeout | RsmError::Retry { .. })) {
            wrong.push(format!("{call}: {out:?}"));
        }
    }
    let no_route = within(&node, 300, "GET /api/v1/no-such-route", &Value::Null).await;
    drop(held);
    let mut after = Vec::new();
    for (call, body) in &calls {
        after.push((*call, within(&node, 20_000, call, body).await));
    }
    drop((leader, node));
    close_all(nodes, dirs).await;
    assert!(wrong.is_empty(), "cut off, it says:\n{}", wrong.join("\n"));
    assert!(matches!(no_route, Ok(404)), "{no_route:?}");
    for (call, out) in after {
        assert!(
            !matches!(out, Ok(404) | Err(RsmError::Timeout)),
            "{call}: {out:?}"
        );
    }
}
