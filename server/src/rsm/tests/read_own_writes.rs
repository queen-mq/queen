//! A read finds what its node has already answered.
//!
//! A push is answered once its entry is committed, a moment before it applies
//! on the node that answered it. A read of that node's state in between knows
//! nothing of it, and used to say so: until 2026-12-22 a pop, a fetch or a
//! lookup right behind the push that created its queue or its partition came
//! back empty, or "unknown", about once in two hundred on the leader. Here
//! the moment is held open (`ApplyHeld`): every read that would say "nothing
//! there" waits it out and looks again.

use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use serde_json::{json, Value};

use super::apply_held::ApplyHeld;
use super::edge::{close_facade, parse, three_facades, ONE_AT_A_TIME};
use crate::rsm::facade::real::RaftFacade;
use crate::rsm::facade::{
    ApiReq, ChangedAsk, Deadline, PopDiscoverReq, PopOptions, PopPinnedReq, PopReq, PushReq,
    RecordFetch, ReqCtx, Rsm, TxnReq,
};

mod behind;
mod changes;
mod cut_off;

async fn close_all(nodes: Vec<Arc<RaftFacade>>, dirs: Vec<PathBuf>) {
    for n in nodes {
        close_facade(n).await;
    }
    for d in dirs {
        let _ = std::fs::remove_dir_all(d);
    }
}

fn ctx() -> ReqCtx {
    ReqCtx::new(
        crate::config::DEFAULT_TENANT,
        Deadline::after(Duration::from_secs(20)),
    )
}

/// One message to partition `p` of `queue`, answered.
async fn push(f: &RaftFacade, queue: &str, n: u64) {
    let items = json!({"items": [{"queue": queue, "partition": "p", "payload": {"n": n}}]});
    let raw = items.to_string().into_bytes();
    let out = f.push(ctx(), PushReq { raw }).await.expect("push");
    assert_eq!(parse(&out.body)[0]["status"], "queued", "{}", out.body);
}

async fn api(f: &RaftFacade, method: &str, path: String, body: Value) -> (u16, Value) {
    let req = ApiReq {
        method: method.into(),
        path,
        query: None,
        body: match body {
            Value::Null => Vec::new(),
            b => b.to_string().into_bytes(),
        },
    };
    let out = f.api(ctx(), req).await.expect("api");
    (out.status, parse(&out.body))
}

/// What a read of queue `.1` finds: `offset` is the message it is after.
type Found = Pin<Box<dyn Future<Output = Result<(), String>> + Send>>;
type Read = fn(Arc<RaftFacade>, String, u64) -> Found;

fn found(ok: bool, answer: impl std::fmt::Debug) -> Result<(), String> {
    match ok {
        true => Ok(()),
        false => Err(format!("{answer:?}")),
    }
}

/// Every message a pop read, acked with it.
fn popped(out: crate::rsm::facade::PopOut, n: u64) -> Result<(), String> {
    let messages = match out.empty {
        true => Value::Null,
        false => parse(&out.body)["messages"].clone(),
    };
    found(
        messages
            .as_array()
            .is_some_and(|m| m.iter().any(|m| m["data"]["n"] == n)),
        out.body,
    )
}

const READS: [(&str, Read); 8] = [
    ("a pop of the queue", |f, queue, n| {
        Box::pin(async move {
            let req = PopReq {
                queue,
                group: None,
                batch: 10,
                auto_ack: true,
                wait: false,
                timeout_ms: 0,
                options: PopOptions::default(),
            };
            popped(f.pop_wildcard(ctx(), req).await.expect("pop"), n)
        })
    }),
    ("a pop of the partition", |f, queue, n| {
        Box::pin(async move {
            let req = PopPinnedReq {
                queue,
                partition: "p".into(),
                group: Some("pinned".into()),
                batch: 10,
                auto_ack: true,
                wait: false,
                timeout_ms: 0,
                options: PopOptions {
                    subscription_mode: "all".into(),
                    ..PopOptions::default()
                },
            };
            popped(f.pop_pinned(ctx(), req).await.expect("pop"), n)
        })
    }),
    ("a discovery pop", |f, queue, n| {
        Box::pin(async move {
            // A queue's label is its name up to the first dot.
            let namespace = queue.split('.').next().expect("a label").to_string();
            let req = PopDiscoverReq {
                namespace,
                task: String::new(),
                group: Some("discover".into()),
                batch: 10,
                auto_ack: true,
                wait: false,
                timeout_ms: 0,
                options: PopOptions {
                    subscription_mode: "all".into(),
                    max_parts: 10,
                    ..PopOptions::default()
                },
            };
            popped(f.pop_discover(ctx(), req).await.expect("pop"), n)
        })
    }),
    ("a fetch", |f, queue, n| {
        Box::pin(async move {
            let ask = RecordFetch {
                queue,
                partition: "p".into(),
                offset: n,
                max_bytes: 1 << 20,
            };
            let read = f.fetch_records(ctx(), vec![ask], 0, 1).await;
            let read = read.expect("fetch").entries.remove(0);
            found(read.records.len() == 1, read.error)
        })
    }),
    ("the partitions changed", |f, queue, n| {
        Box::pin(async move {
            let ask = ChangedAsk {
                queue,
                since_us: None,
                after: None,
                limit: 10,
            };
            let read = f.partitions_changed(ctx(), vec![ask]).await;
            let read = read.expect("changed").entries.remove(0);
            let last = read.partitions.first().map(|p| p.last_offset);
            found(last == Some(n as i64), &read)
        })
    }),
    ("the queue's page", |f, queue, _| {
        Box::pin(async move {
            let path = format!("/api/v1/resources/queues/{queue}");
            let (status, page) = api(&f, "GET", path, Value::Null).await;
            found(status == 200, page)
        })
    }),
    ("a group's seek", |f, queue, n| {
        Box::pin(async move {
            // A group nobody popped with is unknown whoever asks: the pop
            // that makes it is answered at its commit too.
            let req = PopReq {
                queue: queue.clone(),
                group: Some(format!("seek{n}")),
                batch: 1,
                auto_ack: false,
                wait: false,
                timeout_ms: 0,
                options: PopOptions::default(),
            };
            f.pop_wildcard(ctx(), req).await.expect("pop");
            let path = format!("/api/v1/consumer-groups/seek{n}/queues/{queue}/seek");
            let (status, answer) = api(&f, "POST", path, json!({"toEnd": true})).await;
            found(status == 200, answer)
        })
    }),
    ("a transaction that sets a position", |f, queue, n| {
        Box::pin(async move {
            let raw = json!({"positions": [{
                "queue": queue, "partition": "p", "consumerGroup": "t", "offset": n + 1,
            }]});
            let raw = raw.to_string().into_bytes();
            let out = f.transaction(ctx(), TxnReq { raw }).await;
            let out = out.expect("transaction");
            found(out.committed, out.body)
        })
    }),
];

/// Each of [`READS`] on a queue the push before it created, then behind one
/// more push to it: asked of the leader while the push is answered and not
/// applied. (A single node answers after its own apply.)
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_read_right_behind_a_push_finds_it() {
    let _one = ONE_AT_A_TIME.lock().await;
    let (nodes, dirs, l) = three_facades("own").await;
    let f = nodes[l].clone();
    let mut missed = Vec::new();
    for (i, (name, read)) in READS.iter().enumerate() {
        let queue = format!("own{i}.q");
        for n in 0..2 {
            let held = ApplyHeld::new(&f);
            push(&f, &queue, n).await;
            let mut asked = tokio::spawn(read(f.clone(), queue.clone(), n));
            let early = tokio::time::timeout(Duration::from_millis(120), &mut asked).await;
            drop(held);
            let answer = match early {
                Ok(a) => a,
                Err(_) => asked.await,
            };
            if let Err(e) = answer.expect("the read") {
                missed.push(format!("{name}, message {n}: {e}"));
            }
        }
    }
    drop(f);
    close_all(nodes, dirs).await;
    assert!(
        missed.is_empty(),
        "{} of {} reads did not find what was answered:\n{}",
        missed.len(),
        2 * READS.len(),
        missed.join("\n")
    );
}

/// The second look goes on with the pop's wait, it does not start it again: a
/// pop that finds nothing comes back when its time is over, once.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_pop_that_finds_nothing_waits_its_time_once() {
    const TIMEOUT_MS: u64 = 400;
    let _one = ONE_AT_A_TIME.lock().await;
    let (nodes, dirs, l) = three_facades("once").await;
    let f = nodes[l].clone();
    let pop = |f: Arc<RaftFacade>| async move {
        let req = PopReq {
            queue: "once.q".into(),
            group: None,
            batch: 1,
            auto_ack: true,
            wait: true,
            timeout_ms: TIMEOUT_MS,
            options: PopOptions::default(),
        };
        let ctx = ReqCtx::new(crate::config::DEFAULT_TENANT, Deadline::for_pop(TIMEOUT_MS));
        f.pop_wildcard(ctx, req).await.expect("pop")
    };
    push(&f, "once.q", 0).await;
    assert!(!pop(f.clone()).await.empty, "the one message");
    // The quickest of three: a busy machine may be late.
    let mut quickest = Duration::MAX;
    for n in 0..3 {
        let held = ApplyHeld::new(&f);
        push(&f, "other.q", n).await;
        let asked = std::time::Instant::now();
        let waiting = tokio::spawn(pop(f.clone()));
        tokio::time::sleep(Duration::from_millis(50)).await;
        drop(held);
        assert!(waiting.await.expect("the pop").empty);
        quickest = quickest.min(asked.elapsed());
    }
    drop(f);
    close_all(nodes, dirs).await;
    let wait = Duration::from_millis(TIMEOUT_MS);
    assert!(
        (wait..wait + wait / 2).contains(&quickest),
        "back after {quickest:?}"
    );
}

/// The same through a follower: the leader answers the follower's push before
/// it applies it, and then serves the follower's pop.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_followers_pop_finds_what_its_leader_answered() {
    let _one = ONE_AT_A_TIME.lock().await;
    let (nodes, dirs, l) = three_facades("own").await;
    let follower = nodes[(l + 1) % 3].clone();
    let (_, pop) = READS[0];
    for n in 0..2 {
        let held = ApplyHeld::new(&nodes[l]);
        push(&follower, "follower.q", n).await;
        let mut asked = tokio::spawn(pop(follower.clone(), "follower.q".into(), n));
        let early = tokio::time::timeout(Duration::from_millis(120), &mut asked).await;
        drop(held);
        let answer = match early {
            Ok(a) => a,
            Err(_) => asked.await,
        };
        answer.expect("the pop").expect("the message");
    }
    drop(follower);
    close_all(nodes, dirs).await;
}
