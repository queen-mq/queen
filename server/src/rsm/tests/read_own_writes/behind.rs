//! A node that fell behind its leader: its apply stands still here while the
//! cluster goes on, as when its disk is slow.
//!
//! A pop goes to the leader, and a follower answers it. Until 2026-12-28 the
//! follower first applied all that the leader had applied, whatever the
//! answer was. For a pop that found nothing there was nothing to read once it
//! had, and a node 0.3 s behind answered every long poll `503 timeout` (prod:
//! PostgreSQL sinks shown as failing for as long as a disk was slow).

use super::*;
use crate::config::DEFAULT_TENANT as TENANT;
use crate::rsm::facade::PopOut;
use crate::rsm::store::TypedReads;

const QUEUE: &str = "behind.q";
const WAIT_MS: u64 = 400;

/// A pop of [`QUEUE`] through `f`, as the HTTP route makes it.
async fn pop(
    f: &RaftFacade,
    group: Option<&str>,
    conflation: Option<bool>,
    wait_ms: u64,
) -> Result<PopOut, String> {
    let req = PopReq {
        queue: QUEUE.into(),
        group: group.map(Into::into),
        batch: 1,
        auto_ack: true,
        wait: wait_ms > 0,
        timeout_ms: wait_ms,
        options: PopOptions {
            subscription_mode: "all".into(),
            conflate: conflation == Some(true) && group.is_some(),
            conflate_requested: conflation,
            ..PopOptions::default()
        },
    };
    let cx = ReqCtx::new(TENANT, Deadline::for_pop(wait_ms));
    f.pop_wildcard(cx, req).await.map_err(|e| format!("{e:?}"))
}

/// What an empty answer says: whether the group conflates, and whether the
/// request asked for something else.
fn says(out: Result<PopOut, String>) -> Result<(bool, bool), String> {
    match out {
        Ok(o) if o.empty => Ok((o.conflation, o.conflation_conflict)),
        Ok(o) => Err(format!("not empty: {}", o.body)),
        Err(e) => Err(e),
    }
}

/// One more message, which the leader has applied when this returns.
async fn leader_goes_on(leader: &RaftFacade, queue: &str) {
    push(leader, queue, 0).await;
    let end = std::time::Instant::now() + Duration::from_secs(30);
    while leader
        .with_store_for_test(|r| r.pid_of(TENANT, queue, "p"))
        .is_none()
    {
        assert!(std::time::Instant::now() < end, "the leader applies");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_node_that_fell_behind_answers_a_pop_that_found_nothing() {
    let _one = ONE_AT_A_TIME.lock().await;
    let (nodes, dirs, l) = three_facades("behind").await;
    let (leader, node) = (nodes[l].clone(), nodes[(l + 1) % 3].clone());
    let queue = json!({ "queue": QUEUE });
    let (made, b) = api(&leader, "POST", "/api/v1/configure".into(), queue).await;
    assert!(made < 300, "{b}");
    // Two groups the node knows: one conflates, one does not. A third it knows
    // too, which conflates until it is made again, while the node is behind.
    for (group, on) in [("each", false), ("latest", true), ("remade", true)] {
        let out = says(pop(&node, Some(group), Some(on), 0).await);
        assert_eq!(out, Ok((on, false)), "{group}");
    }
    let known = |f: &RaftFacade, group: &str| {
        f.with_store_for_test(|r| r.group(TENANT, QUEUE, group))
            .map(|g| g.meta.conflation)
    };
    let end = std::time::Instant::now() + Duration::from_secs(30);
    while known(&node, "remade").is_none() {
        assert!(std::time::Instant::now() < end, "the node applies");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    let held = ApplyHeld::new(&node);
    let path = format!("/api/v1/consumer-groups/remade/queues/{QUEUE}");
    let (gone, b) = api(&leader, "DELETE", path, Value::Null).await;
    assert!(gone < 300, "{b}");
    let out = says(pop(&leader, Some("remade"), Some(false), 0).await);
    assert_eq!(out, Ok((false, false)), "made again");
    leader_goes_on(&leader, "other.q").await;

    // (group, what the request asks for, what the answer says)
    let cases = [
        (None, None, (false, false)),
        (Some("each"), None, (false, false)),
        (Some("each"), Some(true), (false, true)),
        (Some("latest"), Some(true), (true, false)),
        (Some("latest"), Some(false), (true, true)),
        // An SDK that did not ask for conflation stops its consumer when it
        // is told that the group conflates.
        (Some("remade"), None, (false, false)),
        (Some("remade"), Some(false), (false, false)),
        // Made by this very pop.
        (Some("new"), None, (false, false)),
        (Some("new-latest"), Some(true), (true, false)),
    ];
    let mut wrong = Vec::new();
    for (group, asked, right) in cases {
        for wait_ms in [WAIT_MS, 0] {
            let t0 = std::time::Instant::now();
            let got = says(pop(&node, group, asked, wait_ms).await);
            let took = t0.elapsed();
            let (least, most) = (Duration::from_millis(wait_ms), Duration::from_millis(900));
            if got != Ok(right) || !(least..most).contains(&took) {
                wrong.push(format!(
                    "{group:?} asking {asked:?}, waiting {wait_ms} ms: {got:?} after {took:?}"
                ));
            }
        }
    }
    // It answered for a group it does not have yet. A delete of that group
    // through it waits until it does, and then the group is gone.
    let path = format!("/api/v1/consumer-groups/new/queues/{QUEUE}");
    let mut delete = tokio::spawn({
        let node = node.clone();
        async move { api(&node, "DELETE", path, Value::Null).await }
    });
    let early = tokio::time::timeout(Duration::from_millis(120), &mut delete).await;
    let still_old = known(&node, "remade");
    drop(held);
    let deleted = match early {
        Ok(a) => a,
        Err(_) => delete.await,
    };

    // And it catches up: what comes next is delivered through it.
    push(&leader, QUEUE, 7).await;
    let out = pop(&node, Some("each"), None, 5_000).await.expect("a pop");
    let left = (known(&node, "new"), known(&node, "new-latest"));
    drop((leader, node));
    close_all(nodes, dirs).await;
    assert!(wrong.is_empty(), "behind, it says:\n{}", wrong.join("\n"));
    assert_eq!(still_old, Some(true), "the node stood still all along");
    let (status, answer) = deleted.expect("the delete");
    assert!(status < 300, "{answer}");
    assert_eq!(left, (None, Some(true)), "deleted, and one that was not");
    popped(out, 7).expect("the message");
}
