//! A seek and a move together.
//!
//! A seek sends a consumer group to the end of a queue, or to the first
//! message at or after a time: forward over what it has not read, or back over
//! what it has. It writes the group's cursor on each partition and ends the
//! leases on it. A move copies the cursors, and each message with the time it
//! was pushed, while clients go on. So a seek lands on the same message before
//! a move, during it and after it, and goes by what the cluster has committed,
//! whichever node it is sent through.

use super::super::apply_held::ApplyHeld;
use super::super::edge::{close_facade, three_facades, ONE_AT_A_TIME};
use super::*;

const ORDERS: &str = "billing.orders";

/// The namespace that moves, and between which groups: `billing` leaves its
/// tenant's home, leaves another group, and goes with the home as a part of
/// it.
const MOVES: [(&str, usize, usize); 3] = [("billing", 0, 1), ("billing", 1, 2), ("", 0, 1)];

fn to_end() -> Value {
    json!({"toEnd": true})
}

fn to_time(us: i64) -> Value {
    json!({ "timestamp": crate::rsm::planner::timers::iso_us(us) })
}

/// An instant after every message pushed before this call, and not after any
/// that is pushed once it is over: a whole millisecond, which is what a seek
/// keeps of a time.
async fn instant_between() -> i64 {
    let now_ms = || {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock")
            .as_millis() as i64
    };
    let next = now_ms() + 1;
    while now_ms() < next {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    next * 1000
}

/// `POST path` through `r`, sent again while no group takes it: the answer,
/// and how often the call was refused before it.
async fn call(r: &dyn Rsm, path: &str, body: &Value) -> (Value, u32) {
    let req = ApiReq {
        method: "POST".into(),
        path: path.into(),
        query: None,
        body: body.to_string().into_bytes(),
    };
    let mut sent = 0;
    let out = until_answered(ctx(), |cx| {
        sent += 1;
        r.api(ReqCtx::new(cx.tenant, cx.deadline), req.clone())
    })
    .await
    .unwrap_or_else(|e| panic!("{path}: {e:?}"));
    assert_eq!(out.status, 200, "{path}: {}", out.body);
    (parse(&out.body), sent - 1)
}

/// Group `g` is sent to `place`, on one partition of `billing.orders` or on
/// all: the answer, and how often the seek was refused before it.
async fn seek(r: &dyn Rsm, partition: Option<&str>, place: &Value) -> (Value, u32) {
    let queue = format!("/api/v1/consumer-groups/g/queues/{ORDERS}");
    let path = match partition {
        Some(p) => format!("{queue}/partitions/{p}/seek"),
        None => format!("{queue}/seek"),
    };
    call(r, &path, place).await
}

/// The offset group `g` reads next in each of `partitions`.
async fn next_in(r: &dyn Rsm, partitions: &[&str]) -> Vec<Option<u64>> {
    let entries: Vec<Value> = partitions
        .iter()
        .map(|p| json!({"queue": ORDERS, "partition": p}))
        .collect();
    let body = json!({"consumerGroup": "g", "entries": entries});
    let (out, _) = call(r, "/api/v1/consumer-groups/positions", &body).await;
    let entries = out["entries"].as_array().expect("entries");
    entries.iter().map(|e| e["offset"].as_u64()).collect()
}

/// One push to `billing.orders`: these messages of each partition, all new.
async fn push_orders(r: &dyn Rsm, to: &[(&str, std::ops::Range<u64>)]) {
    let mut items = Vec::new();
    for (partition, ns) in to {
        items.extend(ns.clone().map(|n| item(ORDERS, partition, n)));
    }
    let raw = json!({ "items": items }).to_string().into_bytes();
    let out = until_answered(ctx(), |cx| r.push(cx, PushReq { raw: raw.clone() }))
        .await
        .expect("push");
    let out = parse(&out.body);
    let answers = out.as_array().expect("an answer an item");
    assert!(answers.iter().all(|a| a["status"] == "queued"), "{out}");
}

/// What group `g` takes of `partition`, `null` for nothing.
async fn take(r: &dyn Rsm, partition: &str, batch: u32) -> Value {
    let req = crate::rsm::facade::PopPinnedReq {
        queue: ORDERS.into(),
        partition: partition.into(),
        group: Some("g".into()),
        batch,
        auto_ack: false,
        wait: false,
        timeout_ms: 1000,
        options: crate::rsm::facade::PopOptions {
            subscription_mode: "all".into(),
            ..Default::default()
        },
    };
    let out = until_answered(ctx(), |cx| r.pop_pinned(cx, req.clone()))
        .await
        .expect("pop");
    match out.empty {
        true => Value::Null,
        false => parse(&out.body),
    }
}

/// The offsets of the messages of `popped`.
fn offsets(popped: &Value) -> Vec<u64> {
    let messages = popped["messages"].as_array().into_iter().flatten();
    messages
        .map(|m| m["offset"].as_u64().expect("an offset"))
        .collect()
}

/// Group `g` acks every message of `popped` as completed: the answers.
async fn ack(r: &dyn Rsm, popped: &Value) -> Vec<Value> {
    let messages = popped["messages"].as_array().expect("messages");
    let items: Vec<Value> = messages
        .iter()
        .map(|m| {
            json!({"transactionId": m["transactionId"], "partitionId": popped["partitionId"],
                   "leaseId": popped["leaseId"], "status": "completed"})
        })
        .collect();
    let raw = json!({"consumerGroup": "g", "acknowledgments": items});
    let req = AckReq {
        queue: None,
        group: String::new(),
        raw: raw.to_string().into_bytes(),
    };
    let out = until_answered(ctx(), |cx| r.ack(cx, req.clone()))
        .await
        .expect("ack");
    let out = parse(&out.body);
    out.as_array().expect("an answer an item").clone()
}

/// Group `g` takes and acks all that is left of `partition`: the offsets.
async fn drain(r: &dyn Rsm, partition: &str) -> Vec<u64> {
    let mut read = Vec::new();
    loop {
        let popped = take(r, partition, 100).await;
        if popped.is_null() {
            return read;
        }
        read.extend(offsets(&popped));
        let acks = ack(r, &popped).await;
        assert!(acks.iter().all(|a| a["success"] == true), "{acks:?}");
    }
}

/// A seek to a time goes by when each message was pushed, and a move copies
/// that time with the message. After the move a group is sent forward over
/// messages it has not read, back over all it has read, and to the first
/// message pushed after the move: to the message the same seek finds before
/// it. Each seek goes through a node whose catalog is from before the move.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_seek_to_a_time_finds_the_messages_a_move_copied() {
    for (ns, from, to) in MOVES {
        let dir = scratch("seek-time");
        let gs = open_groups(&dir, 50).await;
        // Messages 0 to 19 of p0 and of p1, of which the group reads the
        // first four of p0; 20 to 24 of p0; the move; 25 to 29 of p0.
        let start = instant_between().await;
        orders_in(&gs, from).await;
        let middle = instant_between().await;
        push_orders(&*gs[from], &[("p0", 100..105)]).await;
        let last = instant_between().await;
        let mut nodes = nodes_that_know(&gs, 3).await;
        moves_of(&gs, "m-time", ns, from, to).await;
        push_orders(&*gs[to], &[("p0", 200..205)]).await;
        for (time, p0, p1) in [(middle, 20, 20), (start, 0, 0), (last, 25, 20)] {
            let what = format!("{ns:?} from {from} to {to}, to message {p0} of p0");
            let node = nodes.next().expect("a node a seek");
            let (out, _) = seek(&node, None, &to_time(time)).await;
            assert_eq!(out["partitionsUpdated"], 2, "{what}: {out}");
            let next = next_in(&*gs[to], &["p0", "p1"]).await;
            assert_eq!(next, [Some(p0), Some(p1)], "{what}");
            for (partition, first, end) in [("p0", p0, 30), ("p1", p1, 20)] {
                let read = drain(&*gs[to], partition).await;
                let want: Vec<u64> = (first..end).collect();
                assert_eq!(read, want, "{what}: read of {partition}");
            }
        }
        close(gs).await;
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// A seek answered while a move copies the rows is one more change of them,
/// and the last pass brings it. The group goes on where it was sent, p0 at its
/// first message and p1 at its end; and the leases the seek ended stay ended:
/// an ack under one of them is refused and moves nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_seek_answered_while_the_rows_are_copied_goes_with_the_move() {
    for (ns, from, to) in MOVES {
        let what = format!("{ns:?} from {from} to {to}");
        let dir = scratch("seek-copy");
        let gs = open_groups(&dir, 50).await;
        orders_in(&gs, from).await;
        let source: &dyn Rsm = &*gs[from];
        let leased = [take(source, "p0", 2).await, take(source, "p1", 3).await];
        assert_eq!(offsets(&leased[0]), [4, 5], "{what}: a lease on p0");
        assert_eq!(offsets(&leased[1]), [0, 1, 2], "{what}: a lease on p1");
        let hook = Arc::new((tokio::sync::Notify::new(), tokio::sync::Notify::new()));
        let opts = MoveOptions {
            before_freeze: Some(hook.clone()),
            ..MoveOptions::default()
        };
        let groups = groups_of(&gs, from, to);
        let sp = spec("m-copy", ns, from, to);
        let mv = tokio::spawn(async move { mover::run(&groups, sp, opts, &|_p| {}).await });
        tokio::time::timeout(Duration::from_secs(60), hook.0.notified())
            .await
            .expect("the driver copied the rows");
        seek(source, Some("p0"), &to_time(0)).await;
        seek(source, Some("p1"), &to_end()).await;
        hook.1.notify_one();
        mv.await
            .expect("join")
            .unwrap_or_else(|e| panic!("{what}: {} {}", e.code, e.message));

        let target: &dyn Rsm = &*gs[to];
        let sent_to = [Some(0), Some(20)];
        let next = next_in(target, &["p0", "p1"]).await;
        assert_eq!(next, sent_to, "{what}");
        for popped in &leased {
            let answers = ack(target, popped).await;
            assert_eq!(answers.len(), offsets(popped).len(), "{what}: {answers:?}");
            let ended = |a: &Value| a["error"] == "invalid or expired lease";
            assert!(answers.iter().all(ended), "{what}: {answers:?}");
        }
        let next = next_in(target, &["p0", "p1"]).await;
        assert_eq!(next, sent_to, "{what}, after acks under the ended leases");
        let read = drain(target, "p0").await;
        assert_eq!(read, (0..20).collect::<Vec<u64>>(), "{what}: read of p0");
        let read = drain(target, "p1").await;
        assert!(read.is_empty(), "{what}: read of p1: {read:?}");
        close(gs).await;
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// One client sends the group to the end and back to the start, over and over,
/// through one node, while the namespace moves. From the freeze until the
/// target takes the namespace a seek is refused, and the client sends it
/// again; it lands in the group that serves the namespace by then. Every seek
/// that was answered holds: the next read of the group's position says so,
/// before the move, during it and after it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_answered_seek_holds_while_the_namespace_moves() {
    for (ns, from, to) in MOVES {
        let what = format!("{ns:?} from {from} to {to}");
        let dir = scratch("seek-live");
        let gs = open_groups(&dir, 50).await;
        orders_in(&gs, from).await;
        let node = router_of(&gs);
        let opts = MoveOptions {
            stall_after_freeze: Some(Duration::from_millis(500)),
            ..MoveOptions::default()
        };
        let groups = groups_of(&gs, from, to);
        let sp = spec("m-live", ns, from, to);
        let mv = tokio::spawn(async move { mover::run(&groups, sp, opts, &|_p| {}).await });
        let end = Instant::now() + Duration::from_secs(60);
        let places = [(to_end(), 20u64), (to_time(0), 0)];
        let (mut refused, mut after) = (0, 0);
        for (n, (place, want)) in places.iter().cycle().enumerate() {
            let moved = mv.is_finished();
            let (_, times) = seek(&node, None, place).await;
            refused += times;
            let next = next_in(&node, &["p0", "p1"]).await;
            assert_eq!(next, [Some(*want); 2], "{what}: seek {n}, moved: {moved}");
            after += u32::from(moved);
            if after == 4 {
                break;
            }
            assert!(Instant::now() < end, "{what}: the move does not end");
        }
        mv.await
            .expect("join")
            .unwrap_or_else(|e| panic!("{what}: {} {}", e.code, e.message));
        assert!(refused > 0, "{what}: no seek met the frozen namespace");
        // The group the namespace went to has the last of them itself.
        let there = next_in(&*gs[to], &["p0", "p1"]).await;
        let read = next_in(&node, &["p0", "p1"]).await;
        assert_eq!(there, read, "{what}");
        drop(node);
        close(gs).await;
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// A seek goes by what the cluster has committed, not by what its node has
/// applied. A member may be behind (of the group a namespace has just moved
/// to, for one), and the leader answers a push before it applies it. Here a
/// push to p0 and to a new partition is answered while the node the seek goes
/// through applies nothing: the seek to the end passes both, and the group
/// reads nothing more. Until 2026-12-23 it stopped at the old end of p0 and
/// left the new partition out, so the group was given messages whose push was
/// answered before the seek was sent.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_seek_to_the_end_passes_what_its_node_has_not_applied() {
    const PARTITIONS: [&str; 3] = ["p0", "p1", "p2"];
    let _one = ONE_AT_A_TIME.lock().await;
    let (nodes, dirs, l) = three_facades("seek-behind").await;
    let leader: &dyn Rsm = &*nodes[l];
    push_orders(leader, &[("p0", 0..3)]).await;
    let first = take(leader, "p0", 1).await;
    ack(leader, &first).await;
    let mut ends = vec![Some(3)];
    for (who, behind) in [("a follower", (l + 1) % 3), ("the leader", l)] {
        let new = PARTITIONS[ends.len()];
        let n = ends[0].expect("the end of p0");
        let held = ApplyHeld::new(&nodes[behind]);
        push_orders(leader, &[("p0", n..n + 3), (new, 0..1)]).await;
        ends[0] = Some(n + 3);
        ends.push(Some(1));
        let node = nodes[behind].clone();
        let mut asked = tokio::spawn(async move { seek(&*node, None, &to_end()).await });
        let early = tokio::time::timeout(Duration::from_millis(300), &mut asked).await;
        drop(held);
        let answer = match early {
            Ok(a) => a,
            Err(_) => asked.await,
        };
        let (out, _) = answer.expect("the seek");
        assert_eq!(out["partitionsUpdated"], ends.len(), "{who}: {out}");
        let partitions = &PARTITIONS[..ends.len()];
        assert_eq!(next_in(leader, partitions).await, ends, "through {who}");
        for partition in partitions {
            let read = drain(leader, partition).await;
            assert!(read.is_empty(), "{who}: read of {partition}: {read:?}");
        }
    }
    for n in nodes {
        close_facade(n).await;
    }
    for d in dirs {
        let _ = std::fs::remove_dir_all(d);
    }
}
