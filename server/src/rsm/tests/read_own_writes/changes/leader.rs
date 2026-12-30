//! What the leader knows, and the node that sent a call does not.
//!
//! A pop and a push do not wait until their node has applied everything: each
//! of them would pay for it. The leader looks at them instead, when their turn
//! comes in its log. It refuses a pop of a queue that the pop's group filters:
//! the node catches up, and pops the queue that the group reads. It encrypts a
//! payload that came in clear for a queue that encrypts. Until 2026-12-23 it
//! did neither, and until 2026-12-30 it did not for a dead letter.
//!
//! As in the parent, a node applies nothing while a change is made through the
//! leader, and the call is sent through that node. Each case says what came of
//! it before. A pop that waits at the leader while its group begins to filter
//! is in `consume/tests_filters.rs`.

use base64::Engine as _;

use super::super::super::edge::three_facades_with;
use super::super::super::retry::NotNow;
use super::*;
use crate::encryption::Encryption;
use crate::frames::unpack_frames_ref;
use crate::rsm::facade::TimersReq;
use crate::rsm::planner::timers::frame_payload;
use crate::rsm::qlog::set::QLogReader;

/// Milliseconds: a timer that is not due while the test runs.
const TOMORROW: i64 = 86_400_000;

/// The key of every node here.
fn key() -> Arc<Encryption> {
    Encryption::for_test([7; 32])
}

/// A message to `p0` of `queue`, as a push names it.
fn item(queue: &str, txn: &str, kind: &str) -> Value {
    json!({"queue": queue, "partition": "p0", "transactionId": txn, "payload": {"kind": kind}})
}

/// `item`, pushed through `f`.
async fn push_one(f: &RaftFacade, item: Value) {
    let raw = json!({ "items": [item] }).to_string().into_bytes();
    let send = |cx: ReqCtx| f.push(cx, PushReq { raw: raw.clone() });
    let out = until_answered(ctx(), send).await.expect("push");
    assert_eq!(parse(&out.body)[0]["status"], "queued", "{}", out.body);
}

// ---------------------------------------------------------------------------
// A pop of a queue that its group filters
// ---------------------------------------------------------------------------

/// Group `g` begins to filter `queue` through the leader, and pops it through
/// the node, which has not applied that: the kind of the message it got. The
/// filter refuses the first message there, and lets the second one through.
async fn pop_behind_a_filter(c: &Cluster, queue: &str, by_name: bool) -> Result<Value, RsmError> {
    c.push(queue, 0..1).await;
    let filters = async {
        let first = options("new", Some(KIND_B));
        let first = pop(&c.leader, queue, "g", true, first).await;
        first.expect("the first pop");
        push_one(&c.leader, item(queue, "wanted", "b")).await;
    };
    let popped = async {
        let (queue, group) = (queue.to_string(), Some("g".to_string()));
        let options = options("all", None);
        if by_name {
            let req = PopPinnedReq {
                queue,
                partition: "p0".into(),
                group,
                batch: 1,
                auto_ack: true,
                wait: true,
                timeout_ms: 10_000,
                options,
            };
            c.node.pop_pinned(ctx(), req).await
        } else {
            let req = PopReq {
                queue,
                group,
                batch: 1,
                auto_ack: true,
                wait: true,
                timeout_ms: 10_000,
                options,
            };
            c.node.pop_wildcard(ctx(), req).await
        }
    };
    let out = c.behind(filters, popped).await?;
    Ok(match out.empty {
        true => Value::Null,
        false => parse(&out.body)["messages"][0]["data"]["kind"].clone(),
    })
}

/// The pop got the message that the filter refuses. The group's row was on the
/// queue itself from then on, or its cursor, for a pop of a partition by name.
///
/// The pop is sent once: the node itself turns to the queue that the group
/// reads. A machine that is too busy answers a 503 too, so after one the next
/// group tries, on a queue of its own.
async fn a_groups_pop(c: &Cluster, by_name: bool) -> Judged {
    let mut got = Err(RsmError::NoLeader);
    let mut queue = String::new();
    for n in 0..10 {
        queue = format!("filtered-{by_name}-{n}");
        got = pop_behind_a_filter(c, &queue, by_name).await;
        if !matches!(&got, Err(e) if e.not_now()) {
            break;
        }
    }
    let left = c.node.with_store_for_test(|r| {
        let pid = r.pid_of(TENANT, &queue, "p0")?.expect("the partition");
        let row = r.group(TENANT, &queue, "g")?;
        Ok((row.is_some(), r.has_cursor(pid, "g")?))
    });
    let wanted = matches!(&got, Ok(kind) if kind == "b");
    found(wanted && left == (false, false), (got, left))
}

// ---------------------------------------------------------------------------
// A payload for a queue that encrypts
// ---------------------------------------------------------------------------

/// From now on `queue` encrypts: set through the leader.
async fn encrypt(c: &Cluster, queue: &str) {
    let on = json!({"queue": queue, "options": {"encryptionEnabled": true}});
    c.change("POST /api/v1/configure", on).await;
}

/// `call` through the node, which knows `queue` and has not applied that it
/// encrypts.
async fn behind_the_key<T>(c: &Cluster, queue: &str, call: impl Future<Output = T>) -> T {
    let clear = json!({ "queue": queue });
    c.change("POST /api/v1/configure", clear).await;
    c.behind(encrypt(c, queue), call).await
}

/// A stored payload, opened with the key: `null` for one that is in clear.
fn opened(payload: &[u8]) -> Value {
    let open = key().decrypt_payload_bytes(payload);
    open.map_or(Value::Null, |open| {
        serde_json::from_slice(&open).expect("JSON")
    })
}

/// The payloads that the node has stored in `p0` of `queue`, opened.
fn stored(c: &Cluster, queue: &str) -> Vec<Value> {
    let part = c.node.with_store_for_test(|r| {
        let Some(pid) = r.pid_of(TENANT, queue, "p0")? else {
            return Ok(None);
        };
        Ok(r.partition(pid)?.map(|row| (pid, row.last_offset)))
    });
    let Some((pid, last)) = part else {
        return Vec::new();
    };
    let log = c.node.engine_for_test().log_reader().expect("a queue log");
    let id = QLogReader::queue_id_of(TENANT, queue);
    let mut payloads = Vec::new();
    while (payloads.len() as i64) <= last {
        let record = log.read_owned(id, pid, payloads.len() as u64);
        let record = record.expect("a read").expect("a message");
        let frames = unpack_frames_ref(&record.payload).expect("frames");
        payloads.extend(frames.iter().map(|f| opened(f.payload)));
    }
    payloads
}

/// Whether `n` messages come to `queue`, each stored encrypted and read back
/// as it was sent, which is `{"kind": "a"}`.
async fn encrypted(c: &Cluster, queue: &str, n: usize) -> Judged {
    let end = Instant::now() + Duration::from_secs(30);
    let mut payloads = stored(c, queue);
    while payloads.len() < n && Instant::now() < end {
        tokio::time::sleep(Duration::from_millis(10)).await;
        payloads = stored(c, queue);
    }
    let mut read = Vec::new();
    for _ in 0..n {
        let message = c.next(queue, "reader", true).await;
        read.push(message["data"].clone());
    }
    let sent = vec![json!({"kind": "a"}); n];
    found(payloads == sent && read == sent, (payloads, read))
}

/// A push, and the push of a transaction: both messages were stored in clear.
async fn pushes(c: &Cluster) -> Judged {
    let push = push_one(&c.node, item("secret", "pushed", "a"));
    let step = async {
        let push = json!({"type": "push", "items": [item("secret", "step", "a")]});
        let raw = json!({ "operations": [push] }).to_string().into_bytes();
        let send = |cx: ReqCtx| c.node.transaction(cx, TxnReq { raw: raw.clone() });
        let out = until_answered(ctx(), send).await.expect("a transaction");
        assert!(out.committed, "{}", out.body);
    };
    let both = async { tokio::join!(push, step) };
    behind_the_key(c, "secret", both).await;
    encrypted(c, "secret", 2).await
}

/// A timer that sends `{"kind": "a"}` to `p0` of `queue`.
fn timer(queue: &str, name: &str, delay_ms: i64) -> Value {
    let payload = base64::engine::general_purpose::STANDARD.encode(r#"{"kind":"a"}"#);
    json!({"op": "schedule", "queue": queue, "partition": "p0", "timerKey": name, "txn": name,
           "delayMs": delay_ms, "payload": payload})
}

/// `timers`, scheduled through `f`.
async fn schedule(f: &RaftFacade, timers: Vec<Value>) {
    let req = TimersReq {
        ops: timers,
        producer_sub: None,
    };
    let send = |cx: ReqCtx| f.timers_apply(cx, req.clone());
    let said = until_answered(ctx(), send).await.expect("timers").results;
    assert!(said.iter().all(|s| s["ok"] == true), "{said:?}");
}

/// Two timers: the payload of the one that waits was stored in clear, and so
/// was the message of the one that was due.
async fn timers(c: &Cluster) -> Judged {
    let two = vec![
        timer("alarm", "waits", TOMORROW),
        timer("alarm", "due", -1_000),
    ];
    behind_the_key(c, "alarm", schedule(&c.node, two)).await;
    let node = &c.node;
    let row = node.with_store_for_test(|r| r.timer(TENANT, "alarm", "waits"));
    let row = row.expect("the timer that waits");
    let waits = (row.encrypted, opened(&frame_payload(&row.frame)));
    found(waits == (true, json!({"kind": "a"})), waits)?;
    encrypted(c, "alarm", 1).await
}

/// A timer scheduled before its queue encrypted: the message that it sent
/// afterwards was stored in clear. Nobody sends such a timer again. The
/// operator's switch holds it until the queue encrypts.
async fn a_timer_from_before(c: &Cluster) -> Judged {
    let switch = "POST /api/v1/system/kv-timers";
    c.change(switch, json!({"timersFire": false})).await;
    schedule(&c.leader, vec![timer("early", "due", -1_000)]).await;
    encrypt(c, "early").await;
    c.change(switch, json!({"timersFire": true})).await;
    encrypted(c, "early", 1).await
}

/// What a stream sends to its sink: a node packs it in clear, whatever it
/// knows of the queue, and so it was stored.
async fn a_streams_sink(c: &Cluster) -> Judged {
    c.push("source", 0..1).await;
    let source = c.next("source", "stream", true).await;
    encrypt(c, "sink").await;
    let stream = json!({"name": "stream", "source_queue": "source", "sink_queue": "sink",
                        "config_hash": "1"});
    let stream = ask(&c.leader, "POST /streams/v1/queries", stream).await;
    let (_, stream) = stream.expect("a stream");
    let cycle = json!({"query_id": stream["query_id"], "partition_id": source["partitionId"],
                       "consumer_group": "stream", "state_ops": [],
                       "push_items": [item("sink", "sent", "a")]});
    let cycle = ask(&c.leader, "POST /streams/v1/cycle", cycle).await;
    let (_, cycle) = cycle.expect("a cycle");
    assert_eq!(cycle["success"], true, "{cycle}");
    encrypted(c, "sink", 1).await
}

/// A message stored before its queue encrypted, which a group gives up at the
/// node: its dead letter was filed in clear.
async fn a_dead_letter(c: &Cluster) -> Judged {
    c.push("late", 0..1).await;
    let message = c.next("late", "one", false).await;
    let ack = json!({"consumerGroup": "one", "acknowledgments": [{
        "transactionId": message["transactionId"], "partitionId": message["partitionId"],
        "leaseId": message["leaseId"], "status": "dlq", "error": "poison",
    }]});
    let req = AckReq {
        queue: None,
        group: "one".into(),
        raw: ack.to_string().into_bytes(),
    };
    let send = |cx: ReqCtx| c.node.ack(cx, req.clone());
    let out = behind_the_key(c, "late", until_answered(ctx(), send)).await;
    let out = parse(&out.expect("ack").body);
    let rows = c.node.dlq_rows();
    let filed: Vec<Value> = rows.iter().map(|row| opened(&row.payload)).collect();
    let right = out[0]["dlq"] == true && filed == [json!({"kind": "a"})];
    found(right, (out, filed))
}

/// The pops of a group that filters, then every way a payload comes in clear to
/// a queue that encrypts.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn the_leader_sees_to_what_a_node_has_not_applied() {
    let _one = ONE_AT_A_TIME.lock().await;
    let (nodes, dirs, l) = three_facades_with("judged", key()).await;
    let c = Cluster::of(&nodes, l).await;
    let judged = [
        ("a pop of the queue", a_groups_pop(&c, false).await),
        ("a pop of a partition", a_groups_pop(&c, true).await),
        ("two pushes", pushes(&c).await),
        ("two timers", timers(&c).await),
        ("a timer from before", a_timer_from_before(&c).await),
        ("a stream's sink", a_streams_sink(&c).await),
        ("a dead letter", a_dead_letter(&c).await),
    ];
    drop(c);
    close_all(nodes, dirs).await;
    all_right(&judged);
}
