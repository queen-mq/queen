//! A change goes by what the cluster has committed, not by what the node it is
//! sent through has applied.
//!
//! A delete, a purge, a replay or a group's new start reads the store of its
//! node, and writes what follows from it. So do a filtered group's first pop,
//! its catch-up, and a link in a transaction. A node can be behind: a write is
//! answered once it is committed, and another node may have taken it. Until
//! 2026-12-23 such a call went by what its node had applied. It did the part
//! of its work that the node knew of, and most of them answered a success.
//!
//! Here a node applies nothing while a change is made through the leader, and
//! the call is sent through that node. Each case says what came of it before.

use std::ops::Range;
use std::time::Instant;

use super::super::retry::until_answered;
use super::*;
use crate::config::DEFAULT_TENANT as TENANT;
use crate::namespaces::WRONG_GROUP;
use crate::rsm::effect::{Effect, SubscriptionMode, VERSION_10};
use crate::rsm::facade::{AckReq, RsmError};
use crate::rsm::moving::{MoveOp, MoveReq, MoveSpec};
use crate::rsm::route::{self, cond, hidden_queue};
use crate::rsm::store::TypedReads;

mod leader;

/// What a filtered group takes: every message here is `{"kind": "a"}`.
const KIND_A: &str = "data.kind = 'a'";
/// What it takes after a change: none of them.
const KIND_B: &str = "data.kind = 'b'";

type Answer = Result<(u16, Value), RsmError>;

/// `Err` says what a call answered and what it left, when that is wrong.
type Judged = Result<(), String>;

/// `call`, a method and a path with its query, through `f`. It is a new
/// request each time it is sent again, because it reads before it writes.
async fn ask(f: &RaftFacade, call: &str, body: Value) -> Answer {
    let (method, target) = call.split_once(' ').expect("a method and a path");
    let (path, query) = match target.split_once('?') {
        Some((path, query)) => (path, Some(query.to_string())),
        None => (target, None),
    };
    let body = match body {
        Value::Null => Vec::new(),
        body => body.to_string().into_bytes(),
    };
    let req = ApiReq {
        method: method.into(),
        path: path.into(),
        query,
        body,
    };
    let send = |cx: ReqCtx| f.api(ReqCtx::new(cx.tenant, cx.deadline), req.clone());
    let out = until_answered(ctx(), send).await?;
    Ok((out.status, parse(&out.body)))
}

/// Where a group starts, and what it filters with.
fn options(mode: &str, filter: Option<&str>) -> PopOptions {
    PopOptions {
        subscription_mode: mode.into(),
        where_filter: filter.map(str::to_string),
        ..PopOptions::default()
    }
}

/// What `group` gets of `queue` through `f`: one message at most.
async fn pop(
    f: &RaftFacade,
    queue: &str,
    group: &str,
    auto_ack: bool,
    options: PopOptions,
) -> Result<Vec<Value>, RsmError> {
    let req = PopReq {
        queue: queue.into(),
        group: Some(group.into()),
        batch: 1,
        auto_ack,
        wait: false,
        timeout_ms: 0,
        options,
    };
    let out = until_answered(ctx(), |cx| f.pop_wildcard(cx, req.clone())).await?;
    if out.empty {
        return Ok(Vec::new());
    }
    let messages = parse(&out.body)["messages"].as_array().cloned();
    Ok(messages.unwrap_or_default())
}

/// Whether a call was refused with this code.
fn refused<T>(answer: &Result<T, RsmError>, why: &str) -> bool {
    matches!(answer, Err(RsmError::Rejected { code, .. }) if code == why)
}

/// How many partitions `f` has of `queue`.
fn partitions(f: &RaftFacade, queue: &str) -> usize {
    let all = usize::MAX;
    f.with_store_for_test(|r| r.scan_queue_partitions(TENANT, queue, None, all, &mut |_| true))
}

/// A cluster of three: its leader, and the node that is held behind.
struct Cluster {
    leader: Arc<RaftFacade>,
    node: Arc<RaftFacade>,
}

impl Cluster {
    /// These nodes, which `l` leads, once they have all that this release has.
    async fn of(nodes: &[Arc<RaftFacade>], l: usize) -> Cluster {
        let end = Instant::now() + Duration::from_secs(60);
        while !nodes.iter().all(|n| n.cluster_allows(VERSION_10)) {
            assert!(Instant::now() < end, "the cluster never got to version 10");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        Cluster {
            leader: nodes[l].clone(),
            node: nodes[(l + 1) % 3].clone(),
        }
    }

    /// The answer to `call`, sent through the node before it has applied
    /// `change`, which is made through the leader.
    ///
    /// The node applies nothing from before the change until the call has had
    /// 300 ms: a call that does not wait for the node to catch up has read its
    /// store by then. On a machine too busy for that the test can miss such a
    /// call; it never fails one that waits.
    async fn behind<C, T>(
        &self,
        change: impl Future<Output = C>,
        call: impl Future<Output = T>,
    ) -> T {
        self.catch_up().await;
        let mut held = Some(ApplyHeld::new(&self.node));
        let mut change = std::pin::pin!(change);
        let soon = Duration::from_secs(10);
        if tokio::time::timeout(soon, &mut change).await.is_err() {
            // Such a machine can make the node the leader, and a leader that
            // applies nothing answers no change.
            held = None;
            change.await;
        }
        let mut call = std::pin::pin!(call);
        let early = tokio::time::timeout(Duration::from_millis(300), &mut call).await;
        drop(held);
        let answer = match early {
            Ok(answer) => answer,
            Err(_) => call.await,
        };
        self.catch_up().await;
        answer
    }

    /// The node applies all that is committed: a change made through it is
    /// answered once it has applied the change, and so all before it.
    async fn catch_up(&self) {
        let out = self.ask("POST /api/v1/configure", json!({"queue": "any"}));
        let out = out.await;
        assert!(matches!(out, Ok((200, _))), "{out:?}");
    }

    /// `call` through the node.
    async fn ask(&self, call: &str, body: Value) -> Answer {
        ask(&self.node, call, body).await
    }

    /// `call` through the leader, which carries it out.
    async fn change(&self, call: &str, body: Value) {
        let out = ask(&self.leader, call, body).await;
        assert!(matches!(out, Ok((200..=201, _))), "{call}: {out:?}");
    }

    /// One message to each of these partitions of `queue`, `p0` and on,
    /// through the leader. In each its transaction id is `m`.
    async fn push(&self, queue: &str, partitions: Range<usize>) {
        self.push_as(TENANT, queue, partitions).await;
    }

    async fn push_as(&self, tenant: &str, queue: &str, partitions: Range<usize>) {
        let items: Vec<Value> = partitions
            .map(|n| {
                json!({"queue": queue, "partition": format!("p{n}"), "transactionId": "m",
                       "payload": {"kind": "a"}})
            })
            .collect();
        let raw = json!({ "items": items }).to_string().into_bytes();
        let cx = ReqCtx::new(tenant, ctx().deadline);
        let send = |cx: ReqCtx| self.leader.push(cx, PushReq { raw: raw.clone() });
        let out = until_answered(cx, send).await.expect("push");
        let out = parse(&out.body);
        let answers = out.as_array().expect("an answer an item");
        assert!(answers.iter().all(|a| a["status"] == "queued"), "{out}");
    }

    /// The next message of `queue` for `group`, which starts at the first
    /// one, through the leader. `auto_ack`: the pop acks it.
    async fn next(&self, queue: &str, group: &str, auto_ack: bool) -> Value {
        let end = Instant::now() + Duration::from_secs(30);
        loop {
            let got = pop(&self.leader, queue, group, auto_ack, options("all", None)).await;
            if let Some(message) = got.expect("pop").into_iter().next() {
                return message;
            }
            assert!(Instant::now() < end, "{group} gets nothing of {queue}");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// `group` gives up on the next message of `queue`: its partition's id.
    async fn give_up(&self, queue: &str, group: &str) -> String {
        let message = self.next(queue, group, false).await;
        let ack = json!({"consumerGroup": group, "acknowledgments": [{
            "transactionId": message["transactionId"], "partitionId": message["partitionId"],
            "leaseId": message["leaseId"], "status": "dlq", "error": "poison",
        }]});
        let req = AckReq {
            queue: None,
            group: group.into(),
            raw: ack.to_string().into_bytes(),
        };
        let send = |cx: ReqCtx| self.leader.ack(cx, req.clone());
        let out = until_answered(ctx(), send).await.expect("ack");
        assert_eq!(parse(&out.body)[0]["dlq"], true, "{}", out.body);
        let pid = message["partitionId"].as_str();
        pid.expect("a partition id").to_string()
    }

    /// The first pop of `group` through the leader: from now on it takes of
    /// `queue` what [`KIND_A`] says.
    async fn filter(&self, queue: &str, group: &str) {
        let first = options("new", Some(KIND_A));
        let popped = pop(&self.leader, queue, group, true, first).await;
        popped.expect("the first pop");
    }

    /// What `group` filters `queue` with, as the node has it.
    fn filter_of(&self, queue: &str, group: &str) -> Option<String> {
        let hidden = hidden_queue(queue, group);
        let cfg = self
            .node
            .with_store_for_test(|r| r.queue(TENANT, &hidden))?;
        let source = cfg.route()?.sources.first()?;
        Some(cond::to_text(&route::compiled(&source.where_json)))
    }

    /// Whether the node has `queue` of `tenant`.
    fn has(&self, tenant: &str, queue: &str) -> bool {
        let cfg = self.node.with_store_for_test(|r| r.queue(tenant, queue));
        cfg.is_some()
    }

    /// Which of the groups `one` and `two` have a dead letter of the message
    /// in `p0` of `queue`, as the node has it.
    fn dead(&self, queue: &str) -> Vec<&'static str> {
        self.node.with_store_for_test(|r| {
            let pid = r.pid_of(TENANT, queue, "p0")?.expect("the partition");
            let mut dead = Vec::new();
            for group in ["one", "two"] {
                if !r.dlq_ids_at(pid, group, 0)?.is_empty() {
                    dead.push(group);
                }
            }
            Ok(dead)
        })
    }
}

/// The group's cursor on a partition that was new to the node stayed.
async fn a_groups_delete(c: &Cluster) -> Judged {
    c.push("read", 0..1).await;
    c.next("read", "g", true).await;
    let reads_on = async {
        c.push("read", 1..2).await;
        c.next("read", "g", true).await
    };
    let path = "DELETE /api/v1/consumer-groups/g/queues/read";
    let out = c.behind(reads_on, c.ask(path, Value::Null)).await;
    let left = c.node.with_store_for_test(|r| {
        let mut left = Vec::new();
        for partition in ["p0", "p1"] {
            let pid = r.pid_of(TENANT, "read", partition)?;
            if r.has_cursor(pid.expect("a partition"), "g")? {
                left.push(partition);
            }
        }
        Ok(left)
    });
    found(matches!(out, Ok((200, _))) && left.is_empty(), (out, left))
}

/// A group that was new to the node kept its start: no row was updated.
async fn a_groups_new_start(c: &Cluster) -> Judged {
    c.push("started", 0..1).await;
    let path = "POST /api/v1/consumer-groups/started/subscription";
    let start = json!({"subscriptionTimestamp": "2100-01-01T00:00:00Z"});
    let made = c.next("started", "started", true);
    let out = c.behind(made, c.ask(path, start)).await;
    let node = &c.node;
    let row = node.with_store_for_test(|r| r.group(TENANT, "started", "started"));
    let mode = row.map(|row| row.meta.mode);
    found(mode == Some(SubscriptionMode::Timestamp), (out, mode))
}

/// A filtered group that had been deleted came back, with the new `where`.
async fn a_groups_new_where(c: &Cluster) -> Judged {
    c.push("filtered", 0..1).await;
    c.filter("filtered", "g").await;
    let path = "DELETE /api/v1/consumer-groups/g/queues/filtered";
    let deleted = c.change(path, Value::Null);
    let path = "POST /api/v1/consumer-groups/g/subscription";
    let filter = json!({"queue": "filtered", "where": KIND_B});
    let out = c.behind(deleted, c.ask(path, filter)).await;
    let filter = c.filter_of("filtered", "g");
    let refused = matches!(out, Ok((404, _)));
    found(refused && filter.is_none(), (out, filter))
}

/// A dead letter that was new to the node stayed in the purged queue.
async fn a_purge_of_dead_letters(c: &Cluster) -> Judged {
    c.push("purged", 0..1).await;
    c.give_up("purged", "one").await;
    let path = "DELETE /api/v1/dlq?queue=purged";
    let two = c.give_up("purged", "two");
    let out = c.behind(two, c.ask(path, Value::Null)).await;
    let left = c.dead("purged");
    found(matches!(out, Ok((200, _))) && left.is_empty(), (out, left))
}

/// Two groups had given up on a message: the dead letter that was new to the
/// node stayed.
async fn a_dead_messages_delete(c: &Cluster) -> Judged {
    c.push("deleted", 0..1).await;
    let pid = c.give_up("deleted", "one").await;
    let path = format!("DELETE /api/v1/messages/{pid}/m");
    let two = c.give_up("deleted", "two");
    let out = c.behind(two, c.ask(&path, Value::Null)).await;
    let left = c.dead("deleted");
    found(matches!(out, Ok((200, _))) && left.is_empty(), (out, left))
}

/// A dead letter that had been deleted was replayed: its message was pushed
/// once more.
async fn a_replay_of_a_deleted_message(c: &Cluster) -> Judged {
    c.push("replayed", 0..1).await;
    let pid = c.give_up("replayed", "one").await;
    let path = format!("DELETE /api/v1/messages/{pid}/m");
    let deleted = c.change(&path, Value::Null);
    let path = format!("POST /api/v1/messages/{pid}/m/retry");
    let out = c.behind(deleted, c.ask(&path, Value::Null)).await;
    let last = c.node.with_store_for_test(|r| {
        let pid = r.pid_of(TENANT, "replayed", "p0")?.expect("the partition");
        Ok(r.partition(pid)?.map(|p| p.last_offset))
    });
    let gone = matches!(out, Ok((404, _)));
    found(gone && last == Some(0), (out, last))
}

/// An ephemeral queue that was new to the node was answered as not declared,
/// and its settings stayed.
async fn an_ephemeral_queues_delete(c: &Cluster) -> Judged {
    let settings = json!({"queue": "inbox", "options": {}});
    let declared = c.change("POST /api/v1/ephemeral/configure", settings);
    let path = "DELETE /api/v1/ephemeral/queue/inbox";
    let out = c.behind(declared, c.ask(path, Value::Null)).await;
    let node = &c.node;
    let left = node.with_store_for_test(|r| r.eph_config(TENANT, "inbox"));
    found(matches!(out, Ok((200, _))) && left.is_none(), (out, left))
}

/// A queue that a new queue reads was deleted without `force`.
async fn the_delete_of_a_queue_with_a_reader(c: &Cluster) -> Judged {
    c.push("source", 0..1).await;
    let reader = json!({"queue": "reader", "options": {"from": "source"}});
    let reader = c.change("POST /api/v1/configure", reader);
    let path = "DELETE /api/v1/resources/queues/source";
    let out = c.behind(reader, c.ask(path, Value::Null)).await;
    let stays = c.has(TENANT, "source");
    found(matches!(out, Ok((409, _))) && stays, (out, stays))
}

/// A queue that was new to the node was answered as not found, and stayed.
async fn the_delete_of_a_new_queue(c: &Cluster) -> Judged {
    let path = "DELETE /api/v1/resources/queues/new";
    let pushed = c.push("new", 0..1);
    let out = c.behind(pushed, c.ask(path, Value::Null)).await;
    let stays = c.has(TENANT, "new");
    found(matches!(out, Ok((200, _))) && !stays, (out, stays))
}

/// A tenant's queue was new to the node, which left it out. The leader refused
/// the purge for it, and the answer was a 503: stop writing to this tenant.
async fn a_tenants_purge(c: &Cluster) -> Judged {
    let path = "DELETE /api/v1/resources/tenant?tenant=leaves";
    let pushed = c.push_as("leaves", "q", 0..1);
    let out = c.behind(pushed, c.ask(path, Value::Null)).await;
    let stays = c.has("leaves", "q");
    found(matches!(out, Ok((200, _))) && !stays, (out, stays))
}

/// The group had just been made through another node, with another `where`:
/// this one took its place.
async fn a_first_pop_with_another_where(c: &Cluster) -> Judged {
    c.push("claimed", 0..1).await;
    let other = options("new", Some(KIND_B));
    let call = pop(&c.node, "claimed", "g", true, other);
    let out = c.behind(c.filter("claimed", "g"), call).await;
    let refused = refused(&out, "where_mismatch");
    let filter = c.filter_of("claimed", "g");
    found(refused && filter.as_deref() == Some(KIND_A), (out, filter))
}

/// The start of a group had just been set after a message: the group's
/// catch-up linked it the message.
async fn a_catch_up_from_a_new_start(c: &Cluster) -> Judged {
    c.push("dated", 0..1).await;
    c.filter("dated", "dated").await;
    // Its catch-up is not over, as one that ran out of its time leaves it. The
    // planner opens none for a source that was read (`keep_place`), so the
    // queue stops reading, and starts again.
    let hidden = hidden_queue("dated", "dated");
    let cfg = c.leader.queue_config_of(TENANT, &hidden).await;
    let mut cfg = cfg.expect("a read").expect("the group's queue");
    cfg.route_mut().catching_up = true;
    let mut none = cfg.clone();
    none.route_mut().sources.clear();
    let upsert = |cfg| Effect::QueueUpsert {
        tenant: TENANT.into(),
        queue: hidden.clone(),
        cfg,
    };
    let open = vec![upsert(none), upsert(cfg)];
    let leader = &c.leader;
    let send = |cx: ReqCtx| {
        let open = open.clone();
        async move { leader.submit_effects_for_test(&cx, open).await }
    };
    until_answered(ctx(), send).await.expect("catching up");

    let path = "POST /api/v1/consumer-groups/dated/subscription";
    let start = json!({"subscriptionTimestamp": "2100-01-01T00:00:00Z"});
    let same = options("new", Some(KIND_A));
    let call = pop(&c.node, "dated", "dated", true, same);
    let out = c.behind(c.change(path, start), call).await;
    let linked = partitions(&c.node, &hidden);
    found(out.is_ok() && linked == 0, (out, linked))
}

/// The `where` of a group was changed while its catch-up read: the catch-up
/// wrote the old one back at its end. Here no node is held: a catch-up of many
/// partitions takes a while, one push of links after the other.
async fn a_where_set_during_a_catch_up(c: &Cluster) -> Judged {
    c.push("many", 0..200).await;
    let hidden = hidden_queue("many", "g");
    let set = async {
        let end = Instant::now() + Duration::from_secs(60);
        while partitions(&c.leader, &hidden) == 0 {
            assert!(Instant::now() < end, "the catch-up links nothing");
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        let path = "POST /api/v1/consumer-groups/g/subscription";
        let filter = json!({"queue": "many", "where": KIND_B});
        c.change(path, filter).await;
    };
    let all = options("all", Some(KIND_A));
    let first = pop(&c.node, "many", "g", true, all);
    let (popped, ()) = tokio::join!(first, set);
    c.catch_up().await;
    let filter = c.filter_of("many", "g");
    found(filter.as_deref() == Some(KIND_B), (filter, popped))
}

/// The message was new to the node: the bundle was rolled back as
/// `source_gone`, the answer for a message that was deleted.
async fn a_link_to_a_new_message(c: &Cluster) -> Judged {
    let target = json!({"queue": "links"});
    c.change("POST /api/v1/configure", target).await;
    let link = json!({"operations": [{
        "type": "link", "queue": "links", "partition": "p0",
        "from": {"queue": "linked", "partition": "p0", "offset": 0, "transactionId": "m"},
    }]});
    let raw = link.to_string().into_bytes();
    let send = |cx: ReqCtx| c.node.transaction(cx, TxnReq { raw: raw.clone() });
    let pushed = c.push("linked", 0..1);
    let out = c.behind(pushed, until_answered(ctx(), send)).await;
    found(out.as_ref().is_ok_and(|out| out.committed), out)
}

/// The queue's namespace had just left for another sub-cluster: both calls
/// answered that they had deleted all there was, which was nothing. Refused,
/// they are sent on to where the queue lives now.
async fn two_deletes_in_a_namespace_that_left(c: &Cluster) -> Judged {
    c.push("billing.q", 0..1).await;
    let spec = MoveSpec {
        id: "m-left".into(),
        tenant: TENANT.into(),
        namespace: "billing".into(),
        from: 0,
        to: 1,
        version: 2,
    };
    let freeze = MoveOp::Freeze {
        spec: spec.clone(),
        max_ms: 60_000,
    };
    let leaves = async {
        for op in [freeze, MoveOp::GiveAway { spec }] {
            let send = |cx: ReqCtx| c.leader.moving(cx, MoveReq::Write(op.clone()));
            let step = until_answered(ctx(), send).await;
            step.expect("a step of the move");
        }
    };
    let purge = c.ask("DELETE /api/v1/dlq?queue=billing.q", Value::Null);
    let path = "DELETE /api/v1/consumer-groups/g/queues/billing.q";
    let delete = c.ask(path, Value::Null);
    let both = async { tokio::join!(purge, delete) };
    let out = c.behind(leaves, both).await;
    let refused = refused(&out.0, WRONG_GROUP) && refused(&out.1, WRONG_GROUP);
    found(refused, out)
}

/// Every call that reads and then writes, through a node that is behind.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_change_goes_by_what_its_node_has_not_applied() {
    let _one = ONE_AT_A_TIME.lock().await;
    let (nodes, dirs, l) = three_facades("changes").await;
    let c = Cluster::of(&nodes, l).await;
    let judged = [
        ("a group's delete", a_groups_delete(&c).await),
        ("a group's new start", a_groups_new_start(&c).await),
        ("a group's new where", a_groups_new_where(&c).await),
        ("a purge of dead letters", a_purge_of_dead_letters(&c).await),
        ("a message's delete", a_dead_messages_delete(&c).await),
        ("a replay", a_replay_of_a_deleted_message(&c).await),
        (
            "an ephemeral queue's delete",
            an_ephemeral_queues_delete(&c).await,
        ),
        (
            "the delete of a queue that is read",
            the_delete_of_a_queue_with_a_reader(&c).await,
        ),
        (
            "the delete of a new queue",
            the_delete_of_a_new_queue(&c).await,
        ),
        ("a tenant's purge", a_tenants_purge(&c).await),
        (
            "a first pop with a where",
            a_first_pop_with_another_where(&c).await,
        ),
        (
            "a catch-up from a new start",
            a_catch_up_from_a_new_start(&c).await,
        ),
        (
            "a where set during a catch-up",
            a_where_set_during_a_catch_up(&c).await,
        ),
        ("a link", a_link_to_a_new_message(&c).await),
        (
            "two deletes in a namespace that left",
            two_deletes_in_a_namespace_that_left(&c).await,
        ),
    ];
    drop(c);
    close_all(nodes, dirs).await;
    all_right(&judged);
}

/// Fails with every call that was judged wrong.
fn all_right(judged: &[(&str, Judged)]) {
    let wrong: Vec<String> = judged
        .iter()
        .filter_map(|(call, judged)| Some(format!("{call}: {}", judged.as_ref().err()?)))
        .collect();
    assert!(
        wrong.is_empty(),
        "{} of {} calls went by what their node had applied:\n{}",
        wrong.len(),
        judged.len(),
        wrong.join("\n")
    );
}
