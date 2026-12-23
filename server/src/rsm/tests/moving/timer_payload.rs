//! The payload of a timer in a step across namespaces.
//!
//! Each group gets its part of the step as a transaction of its own: a prepare
//! first, and then a finish. A prepare refuses a timer whose payload is not
//! JSON, as every transaction does, and the whole step is rolled back. A finish
//! does not. The step is decided by then, and its prepare may have been taken
//! by a node of an older release, which did not look at the payload.

use super::super::cross_sim::{configure, place};
use super::super::retry::step_until_answered;
use super::*;
use crate::namespaces::{cross_decision_key, CROSS_KV_NS};
use crate::rsm::facade::TxnReq;
use crate::rsm::planner::timers::PAYLOAD_NOT_JSON;

/// `hi`, which is not JSON, and `{}`, in base64.
const HI: &str = "aGk=";
const EMPTY_OBJECT: &str = "e30=";

/// A schedule of timer `k` of `queue`.
fn schedule(queue: &str, delay_ms: u64, payload: &str) -> Value {
    json!({"op": "schedule", "queue": queue, "timerKey": "k", "delayMs": delay_ms,
           "txn": "tm-k", "payload": payload})
}

/// A step over two groups, whose timer has a payload that is not JSON, writes
/// nothing in either. It answers as every step that is rolled back, with the
/// reason that a plain transaction gives. Its decision is forgotten soon after,
/// for each group took the finish, and the same step with JSON commits. Before,
/// the first one committed, and no consumer could read the answer that held its
/// timer's message.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_step_with_a_payload_that_is_not_json_is_rolled_back() {
    let dir = scratch("timer-payload");
    let gs = open_groups(&dir, 50).await;
    let r = router_of(&gs);
    place(&r, "billing", 1).await;
    configure(&r, "billing.orders", "billing").await;
    // A row of group 0, and a timer of group 1.
    let step = |payload: &str| {
        let body = json!({
            "kv": [{"op": "put", "ns": "notes", "key": "n", "value": 1, "forever": true}],
            "timers": [schedule("billing.orders", 600_000, payload)],
        });
        let raw = body.to_string().into_bytes();
        step_until_answered(&r, ctx(), TxnReq { raw })
    };
    let note = || kv(&*gs[0], json!([{"op": "get", "ns": "notes", "key": "n"}]));

    let out = step(HI).await.expect("an answer");
    let says = parse(&out.body);
    assert_eq!((out.status, out.committed), (200, false), "{says}");
    assert_eq!(says["reason"], PAYLOAD_NOT_JSON, "{says}");
    let why = says["error"].as_str().unwrap_or_default();
    assert!(why.contains("the payload of timer `k`"), "{says}");
    let row = note().await.expect("a read");
    assert_eq!(row[0]["found"], false, "{row:?}");
    assert!(!timer_exists(&gs[1], "billing.orders", "k"), "its timer");
    let decision = cross_decision_key(says["transactionId"].as_str().expect("its id"));
    let end = Instant::now() + Duration::from_secs(30);
    for g in &gs[..2] {
        let get = json!([{"op": "get", "ns": CROSS_KV_NS, "key": decision}]);
        while kv(&**g, get.clone()).await.expect("a read")[0]["found"] == true {
            assert!(Instant::now() < end, "its decision is kept");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    let out = step(EMPTY_OBJECT).await.expect("an answer");
    assert!(out.committed, "{}", out.body);
    let row = note().await.expect("a read");
    assert_eq!(row[0]["value"], 1, "{row:?}");
    assert!(timer_exists(&gs[1], "billing.orders", "k"), "no timer");

    drop(r);
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A finish that brings such a payload is carried out, and the timer is
/// delivered as a JSON string. Refused, its part would stay prepared in this
/// group and hold its keys, though the step is committed in the others.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_step_that_an_older_release_prepared_is_finished() {
    let dir = scratch("timer-payload-finish");
    let gs = open_groups(&dir, 50).await;
    let g0: &dyn Rsm = &*gs[0];
    let part = |payload: &str| json!({ "timers": [schedule("reminders", 1, payload)] });
    // The prepare of this release refuses the payload, so it gets another one.
    // A finish brings its whole part again, and that is what is written.
    let step = "0193b1c2-0000-7000-8000-00000000f0a1";
    let vote = prepare_part(g0, ctx(), step, &part(EMPTY_OBJECT)).await;
    let vote = vote.expect("a vote");
    assert_eq!(vote["vote"], "yes", "{vote}");
    finish_part(g0, step, true, &part(HI)).await;

    let end = Instant::now() + Duration::from_secs(30);
    let got = loop {
        let got = pop(g0, "reminders", None, 1).await.expect("a pop");
        if !got.is_null() {
            break got;
        }
        assert!(Instant::now() < end, "its timer never fired");
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    assert_eq!(got["messages"][0]["data"], "hi", "{got}");

    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}
