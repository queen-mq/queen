//! The operator's switch over the timers: `POST /api/v1/system/kv-timers`
//! with `{"timersFire": false}` (`crate::switches`). While it is off, the
//! leader of a raft group delivers no timer: they wait in its store, and
//! cancels and new schedules work as before. Turned on again, the backlog
//! comes, oldest first, with no call of any client.
//!
//! Until 2026-12-23 the call answered 200, the switch was stored, and nothing
//! read it: every timer below was delivered all the same.

use std::collections::HashMap;
use std::sync::Arc;

use tokio::sync::oneshot;
use tokio::task::JoinHandle;

use super::super::apply::store_opts;
use super::super::leader_lease::{
    close, cluster_config, leading, opts as raft_opts, ONE_AT_A_TIME,
};
use super::super::ports::free_ports;
use super::super::retry::{api_until_answered, until_answered};
use super::*;
use crate::rsm::batcher::{Batcher, Command, CommandTx, Reply, Submission};
use crate::rsm::entry::decode_entry;
use crate::rsm::facade::groups::{group_of, group_place, placement_with, GroupRouter};
use crate::rsm::facade::{ApiOut, ApiReq, TimersDue, TxnReq};
use crate::rsm::moving::{moving_flag, moving_flag_value, OwnerState};
use crate::rsm::owner::NsKey;
use crate::rsm::planner::timers::{fire_flag_on, sets_fire_flag};
use crate::rsm::planner::{EffectsCommand, PlanConfig};
use crate::rsm::replicator::fake::{FakeReplicator, Step};
use crate::rsm::replicator::node::NodeReplicator;
use crate::rsm::replicator::raft::snapshot::PENDING;
use crate::rsm::replicator::raft::RaftOpts;
use crate::rsm::replicator::Replicator;
use crate::rsm::store::HeedStore;
use crate::switches::Switches;

/// The queue the timers go to, all in its one partition.
pub(super) const Q: &str = "reminders";

/// Milliseconds: a timer that is not due while a test runs.
pub(super) const TOMORROW: i64 = 86_400_000;

/// How long a test waits for what has to come. The machines are loaded.
pub(super) const PATIENCE: Duration = Duration::from_secs(60);

// ---------------------------------------------------------------------------
// Calls to a node
// ---------------------------------------------------------------------------

/// A call of the HTTP API that has to work.
pub(super) async fn call(
    f: &RaftFacade,
    method: &str,
    path: &str,
    query: &str,
    body: Value,
) -> Value {
    let req = ApiReq {
        method: method.into(),
        path: path.into(),
        query: Some(query.to_string()),
        body: body.to_string().into_bytes(),
    };
    let ApiOut { status, body, .. } = api_until_answered(f, ctx(), req)
        .await
        .unwrap_or_else(|e| panic!("{method} {path}: {e}"));
    assert!(status < 300, "{method} {path}: {status} {body}");
    serde_json::from_str(&body).expect("a JSON answer")
}

/// Turn the switch as an operator does.
pub(super) async fn set_switch(f: &RaftFacade, on: bool) {
    let path = "/api/v1/system/kv-timers";
    let says = call(f, "POST", path, "", json!({ "timersFire": on })).await;
    assert_eq!(says["timersFireEnabled"], on, "{says}");
}

/// Send timer `ops`: their verdicts.
pub(super) async fn timers(f: &RaftFacade, ops: Vec<Value>) -> Vec<Value> {
    let req = TimersReq {
        ops,
        producer_sub: None,
    };
    until_answered(ctx(), |cx| f.timers_apply(cx, req.clone()))
        .await
        .expect("timers")
        .results
}

/// Whether timer `key` is stored, as this node has applied it.
fn waits(f: &RaftFacade, key: &str) -> bool {
    f.with_store_for_test(|r| r.timer("default", Q, key))
        .is_some()
}

/// The timers of `keys` are due, and still there after a cycle of the leader
/// that takes every due timer it may. That is the cycle of a call that
/// schedules one more: the call is answered once the cycle's entry applied.
async fn holds(f: &RaftFacade, keys: &[&str]) {
    let one_more = sched_op(Q, "tomorrow", TOMORROW, "tx-tomorrow", "{}");
    let said = timers(f, vec![one_more]).await;
    assert_eq!(said[0]["ok"], true, "{said:?}");
    let gone: Vec<_> = keys.iter().filter(|key| !waits(f, key)).collect();
    assert!(gone.is_empty(), "delivered with the switch off: {gone:?}");
}

/// The switch off, and two timers that are due: `a`, then `b`.
async fn hold_two(f: &RaftFacade) {
    set_switch(f, false).await;
    let ops = vec![
        sched_op(Q, "a", -2_000, "tx-a", "{}"),
        sched_op(Q, "b", -1_000, "tx-b", "{}"),
    ];
    timers(f, ops).await;
    holds(f, &["a", "b"]).await;
}

/// The messages in the queue, by their transaction ids, in their order.
async fn came(f: &RaftFacade) -> Vec<String> {
    came_to(f, Q).await
}

/// The messages in `queue`, by their transaction ids, in their order.
async fn came_to(f: &RaftFacade, queue: &str) -> Vec<String> {
    let query = format!("queue={queue}&limit=1000");
    let list = call(f, "GET", "/api/v1/messages", &query, Value::Null).await;
    let mut got: Vec<(u64, String)> = list["messages"]
        .as_array()
        .expect("messages")
        .iter()
        .map(|m| {
            let txn = m["transactionId"].as_str().expect("a transaction id");
            (m["offset"].as_u64().expect("an offset"), txn.to_string())
        })
        .collect();
    got.sort();
    got.into_iter().map(|(_, txn)| txn).collect()
}

/// [`came`], once there are `n`.
pub(super) async fn delivered(f: &RaftFacade, n: usize) -> Vec<String> {
    delivered_to(f, Q, n).await
}

/// [`came_to`], once there are `n`.
pub(super) async fn delivered_to(f: &RaftFacade, queue: &str, n: usize) -> Vec<String> {
    let end = Instant::now() + PATIENCE;
    loop {
        let got = came_to(f, queue).await;
        if got.len() >= n {
            return got;
        }
        assert!(Instant::now() < end, "{} of {n} came", got.len());
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

// ---------------------------------------------------------------------------
// One node
// ---------------------------------------------------------------------------

/// The three ways to a fire, each closed while the switch is off: the tick,
/// the cycle of a call that schedules a timer already due, and the tick after
/// a transaction that does. The node goes on with all else, though it has
/// timers due that it may not deliver, and the metric counts those. Before,
/// each of the three was delivered at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn with_the_switch_off_no_timer_fires_and_the_node_goes_on() {
    let dir = scratch("off");
    let f = RaftFacade::open_with(&build_ctx(&dir), fast_cfg()).expect("open");
    set_switch(&f, false).await;

    // Half a second late is fifty ticks.
    timers(&f, vec![sched_op(Q, "tick", 100, "tx-tick", "{}")]).await;
    let end = Instant::now() + PATIENCE;
    while f.timers_due().oldest_late_ms < 500 {
        assert!(waits(&f, "tick"), "a tick delivered it");
        assert!(Instant::now() < end, "never late: {:?}", f.timers_due());
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    timers(&f, vec![sched_op(Q, "call", -1_000, "tx-call", "{}")]).await;
    let bundle = json!({
        "operations": [{"type": "push", "items": [
            {"queue": "orders", "payload": {"n": 1}, "transactionId": "o-1"}
        ]}],
        "timers": [sched_op(Q, "transaction", -1_000, "tx-transaction", "{}")],
    });
    let raw = bundle.to_string().into_bytes();
    let out = f.transaction(ctx(), TxnReq { raw }).await;
    let out = out.expect("a transaction");
    assert!(out.committed, "{}", out.body);
    holds(&f, &["tick", "call", "transaction"]).await;

    let orders = pop_all(&f, "orders").await;
    assert_eq!(orders.len(), 1, "{orders:?}");
    assert_eq!(orders[0]["transactionId"], "o-1");
    let got = came(&f).await;
    assert!(got.is_empty(), "delivered with the switch off: {got:?}");
    let due = f.timers_due();
    assert_eq!((due.count, due.capped), (3, false), "{due:?}");

    f.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// On again, the whole backlog comes, oldest first, in whatever order it was
/// scheduled, and the metric is back at zero. It is more than one fire step
/// takes (256), so the order holds from one step to the next too. Before, all
/// of it was delivered with the switch off.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn turned_on_again_the_backlog_comes_oldest_first() {
    const N: usize = 300;
    let dir = scratch("on-again");
    let f = RaftFacade::open_with(&build_ctx(&dir), fast_cfg()).expect("open");
    set_switch(&f, false).await;
    // Each late by another number of milliseconds: 7 and 300 share no divisor.
    let ops = (0..N).map(|i| {
        let late = i * 7 % N;
        let txn = format!("tx-{late:03}");
        sched_op(Q, &format!("k{i}"), -1_000 - late as i64, &txn, "{}")
    });
    timers(&f, ops.collect()).await;
    holds(&f, &["k0", "k1", "k299"]).await;
    let due = f.timers_due();
    assert_eq!((due.count, due.capped), (N as i64, false), "{due:?}");
    assert!(due.oldest_late_ms >= 1_000, "{due:?}");

    set_switch(&f, true).await;
    let oldest_first: Vec<String> = (0..N).rev().map(|late| format!("tx-{late:03}")).collect();
    assert_eq!(delivered(&f, N).await, oldest_first);
    // A reader sees an entry's messages a moment before the same entry has
    // deleted their timers.
    let end = Instant::now() + PATIENCE;
    while f.timers_due() != TimersDue::default() {
        assert!(Instant::now() < end, "still due: {:?}", f.timers_due());
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    f.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A timer held back is cancelled, replaced and overtaken like any other, and
/// what comes with the switch on again is what they left. Before, the timers
/// had been delivered by then: the cancel answered `absent`.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_timer_held_back_can_be_cancelled_and_replaced() {
    let dir = scratch("cancel-held");
    let f = RaftFacade::open_with(&build_ctx(&dir), fast_cfg()).expect("open");
    set_switch(&f, false).await;
    let ops = vec![
        sched_op(Q, "a", -180_000, "tx-a", "{}"),
        sched_op(Q, "b", -120_000, "tx-b", "{}"),
        sched_op(Q, "c", -60_000, "tx-c", "{}"),
    ];
    timers(&f, ops).await;

    let said = timers(&f, vec![cancel_op(Q, "a")]).await;
    assert_eq!(said[0]["status"], "cancelled", "{said:?}");
    assert_eq!(said[0]["txn"], "tx-a", "{said:?}");
    let ops = vec![
        sched_op(Q, "b", -1_000, "tx-b2", "{}"),
        sched_op(Q, "d", -600_000, "tx-d", "{}"),
    ];
    let said = timers(&f, ops).await;
    assert_eq!(said[0]["status"], "rescheduled", "{said:?}");
    assert_eq!(said[1]["status"], "scheduled", "{said:?}");

    set_switch(&f, true).await;
    assert_eq!(delivered(&f, 3).await, ["tx-d", "tx-c", "tx-b2"]);

    f.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A node that starts again knows the switch before it leads. Before, it
/// delivered everything at its first tick.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_node_that_starts_again_still_holds_the_timers() {
    let dir = scratch("reopened");
    let f = RaftFacade::open_with(&build_ctx(&dir), fast_cfg()).expect("open");
    hold_two(&f).await;
    let upto = f.repl_for_test().applied_index();
    f.shutdown().await;

    // The stop wrote everything down, so the next start applies no entry of
    // these again: only the store tells it that the switch is off.
    let store = HeedStore::open(&dir.join("store"), &store_opts()).expect("the store");
    let durable = store.read(|r| r.durable_index()).expect("read");
    assert!(durable >= upto, "durable {durable}, applied {upto}");
    store.close();

    let f = RaftFacade::open_with(&build_ctx(&dir), fast_cfg()).expect("reopen");
    holds(&f, &["a", "b"]).await;
    set_switch(&f, true).await;
    assert_eq!(delivered(&f, 2).await, ["tx-a", "tx-b"]);

    f.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// Each raft group of a node goes by its own row: with the switch off in one,
/// the timers of the other are delivered, and the node counts what each of
/// its groups holds back. Before, both groups delivered.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn each_group_of_a_node_goes_by_its_own_switch() {
    let dir = scratch("groups");
    let (none, pins) = (HashMap::new(), Arc::new(HashMap::new()));
    let open = |g: usize| {
        let (placement, place) = (placement_with(g, 2, 0, &pins), group_place(g, 2, &pins));
        RaftFacade::open_group_for_test(&build_ctx(&dir), fast_cfg(), placement, place)
            .unwrap_or_else(|e| panic!("open group {g}: {e}"))
    };
    let groups = [Arc::new(open(0)), Arc::new(open(1))];
    let handles = groups.iter().map(|f| f.clone() as Arc<dyn Rsm>).collect();
    let node = GroupRouter::new(handles, HashMap::new());
    set_switch(&groups[0], false).await;

    // One timer already due for a tenant of each group. It is delivered in
    // the entry that schedules it, or not at all.
    let mut left = Vec::new();
    for (g, f) in groups.iter().enumerate() {
        let tenant = (0..)
            .map(|i| format!("tenant-{i}"))
            .find(|t| group_of(t, 2, &none) == g)
            .expect("a tenant of the group");
        let cx = ReqCtx::new(&tenant, Deadline::after(Duration::from_secs(5)));
        let req = TimersReq {
            ops: vec![sched_op(Q, "due", -1_000, "tx-due", "{}")],
            producer_sub: None,
        };
        node.timers_apply(cx, req).await.expect("timers");
        let row = f.with_store_for_test(|r| r.timer(&tenant, Q, "due"));
        left.push(row.is_some());
    }
    assert_eq!(left, [true, false], "the timer waits, by group");
    let due = node.timers_due();
    assert_eq!((due.count, due.capped), (1, false), "{due:?}");
    assert_eq!(groups[1].timers_due(), TimersDue::default());

    drop(node);
    for f in groups {
        close(f).await;
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// The copy that a move leaves in its source for a while is not counted
/// there: its timers are the new owner's to deliver, and to count.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn the_copy_a_move_left_is_not_counted_as_held_back() {
    let dir = scratch("moved-copy");
    let f = RaftFacade::open_with(&build_ctx(&dir), fast_cfg()).expect("open");
    set_switch(&f, false).await;
    let labelled = json!({"queue": "invoices", "namespace": "billing"});
    call(&f, "POST", "/api/v1/configure", "", labelled).await;
    let ops = vec![
        sched_op("invoices", "i", -5_000, "tx-i", "{}"),
        sched_op(Q, "a", -1_000, "tx-a", "{}"),
    ];
    timers(&f, ops).await;
    assert_eq!(f.timers_due().count, 2);

    // What a group writes when it has given the namespace away.
    let gave_away = Effect::FlagSet {
        key: moving_flag(&NsKey::new("default", "billing")),
        value: moving_flag_value(Some(OwnerState::Moved)),
    };
    f.submit_effects_for_test(&ctx(), vec![gave_away])
        .await
        .expect("the flag");
    assert_eq!(f.timers_due().count, 1);

    f.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// Only an operator stops the timers: a row that cannot be read leaves them
/// on, as no row does.
#[test]
fn only_a_row_that_says_off_stops_the_timers() {
    assert!(!fire_flag_on(br#"{"enabled":false}"#));
    for row in [r#"{"enabled":true}"#, r#"{"enabled":"no"}"#, "{}", "off"] {
        assert!(fire_flag_on(row.as_bytes()), "{row:?}");
    }
}

// ---------------------------------------------------------------------------
// Three nodes
// ---------------------------------------------------------------------------

/// Three whole nodes, each with its log purged as soon as the others allow.
pub(super) struct Cluster {
    dirs: Vec<PathBuf>,
    ports: Vec<u16>,
    /// How long a member that is away holds back the purge of the log.
    purge_hold: Duration,
    nodes: Vec<Option<Arc<RaftFacade>>>,
    /// How many received snapshots a start had to load.
    snapshots: usize,
}

impl Cluster {
    /// All three at once: each waits for a leader, which needs a quorum.
    pub(super) async fn open(tag: &str, purge_hold: Duration) -> Cluster {
        let mut c = Cluster {
            dirs: (0..3).map(|i| scratch(&format!("{tag}-{i}"))).collect(),
            ports: free_ports(3),
            purge_hold,
            nodes: vec![None; 3],
            snapshots: 0,
        };
        let opening: Vec<_> = (0..3).map(|i| c.opening(i)).collect();
        for (i, node) in opening.into_iter().enumerate() {
            let f = node.await.expect("the task that opens it").expect("open");
            c.nodes[i] = Some(Arc::new(f));
        }
        c
    }

    /// Node `i` opens, on a thread that may block.
    fn opening(&self, i: usize) -> JoinHandle<Result<RaftFacade, String>> {
        let dir = self.dirs[i].clone();
        let cluster = cluster_config(&self.ports, i as u64 + 1);
        let batcher = BatcherConfig {
            maintenance_every_ms: 0,
            ..fast_cfg()
        };
        let opts = RaftOpts {
            purge_hold: self.purge_hold,
            log_keep: 0,
            purge_batch: 1,
            ..raft_opts()
        };
        tokio::task::spawn_blocking(move || {
            RaftFacade::open_cluster_node_for_test(&build_ctx(&dir), batcher, cluster, opts)
        })
    }

    /// Open node `i` again. One that is sent a snapshot stops, and its next
    /// start loads it: sent one while it still opened, it fails to open.
    async fn start(&mut self, i: usize) {
        let end = Instant::now() + PATIENCE;
        loop {
            self.snapshots += usize::from(self.dirs[i].join(PENDING).exists());
            match self.opening(i).await.expect("the task that opens it") {
                Ok(f) => {
                    self.nodes[i] = Some(Arc::new(f));
                    return;
                }
                Err(e) => assert!(Instant::now() < end, "open node {}: {e}", i + 1),
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    async fn stop(&mut self, i: usize) {
        close(self.nodes[i].take().expect("an open node")).await;
    }

    pub(super) fn node(&self, i: usize) -> &RaftFacade {
        self.nodes[i].as_deref().expect("an open node")
    }

    /// The node that leads, once one does.
    pub(super) async fn leader(&self) -> usize {
        let end = Instant::now() + PATIENCE;
        loop {
            if let [l] = leading(&self.nodes)[..] {
                return l;
            }
            assert!(Instant::now() < end, "no node leads");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// Node `to` leads, and holds the timers of `keys` back while it does.
    pub(super) async fn leads_and_holds(&self, to: usize, keys: &[&str]) {
        let end = Instant::now() + PATIENCE;
        loop {
            let from = self.leader().await;
            if from == to {
                holds(self.node(to), keys).await;
                // It led before and after: that cycle was its own.
                if leading(&self.nodes) == [to] {
                    return;
                }
            } else {
                let repl = self.node(from).repl_for_test();
                let by = Instant::now() + Duration::from_secs(5);
                // Asked again if this one leads no more, or the other did not
                // take over.
                let _ = repl.transfer_leadership(Some(to as u64 + 1), by).await;
            }
            assert!(Instant::now() < end, "node {} never led", to + 1);
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// The last entry that node `i` has purged from its log.
    fn purged(&self, i: usize) -> u64 {
        match &*self.node(i).repl_for_test() {
            NodeReplicator::Raft(r) => r.purged_index(),
            NodeReplicator::Local(_) => 0,
        }
    }

    /// Node `i` has applied all that the leader had, started again for each
    /// snapshot it is sent on the way.
    async fn catches_up(&mut self, i: usize) {
        let l = self.leader().await;
        let upto = self.node(l).repl_for_test().applied_index();
        let end = Instant::now() + PATIENCE;
        loop {
            let repl = self.node(i).repl_for_test();
            if repl.applied_index() >= upto {
                return;
            }
            assert!(Instant::now() < end, "node {} is behind {upto}", i + 1);
            let stopped = match &*repl {
                NodeReplicator::Raft(r) => r.restart_requested().is_some(),
                NodeReplicator::Local(_) => false,
            };
            drop(repl);
            if stopped {
                self.stop(i).await;
                self.start(i).await;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    pub(super) async fn close(mut self) {
        for i in 0..self.nodes.len() {
            self.stop(i).await;
        }
        for dir in &self.dirs {
            let _ = std::fs::remove_dir_all(dir);
        }
    }
}

/// Every member keeps the switch as it applies it, so whoever leads next
/// holds the timers too. Before, the next leader delivered them as the first
/// one had.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn the_next_leader_holds_the_timers_too() {
    let _one = ONE_AT_A_TIME.lock().await;
    let c = Cluster::open("next-leader", Duration::from_secs(600)).await;
    let first = c.leader().await;
    hold_two(c.node(first)).await;

    let next = (first + 1) % 3;
    c.leads_and_holds(next, &["a", "b"]).await;
    set_switch(c.node(next), true).await;
    assert_eq!(delivered(c.node(next), 2).await, ["tx-a", "tx-b"]);
    c.close().await;
}

/// A member that lost its data is built again from a snapshot, and has the
/// switch from there: no node's log holds the entry that turned it any more.
/// Before, the timers were delivered long before that.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn a_member_built_from_a_snapshot_holds_the_timers_too() {
    let _one = ONE_AT_A_TIME.lock().await;
    let mut c = Cluster::open("snapshot", Duration::from_secs(2)).await;
    let l = c.leader().await;
    hold_two(c.node(l)).await;
    let upto = c.node(l).repl_for_test().applied_index();

    let (lost, other) = ((l + 1) % 3, (l + 2) % 3);
    c.stop(lost).await;
    std::fs::remove_dir_all(&c.dirs[lost]).expect("its data goes");
    // A node purges its log up to the entry before its last durable point, and
    // only once a snapshot covers that, one it asked for at an earlier step.
    // So it takes an entry more to go past the ones above, and then a while
    // without one: while entries keep coming, the durable point is ahead of
    // every snapshot, and nothing is purged. A durable point (250 ms), a step
    // that asks for the snapshot and one that purges (500 ms each) have three
    // seconds after each push.
    let end = Instant::now() + PATIENCE;
    let (mut n, mut next_push) = (0, Instant::now());
    loop {
        let purged = (c.purged(l), c.purged(other));
        if purged.0.min(purged.1) >= upto {
            break;
        }
        assert!(Instant::now() < end, "purged {purged:?}, not {upto}");
        if Instant::now() >= next_push {
            let item = json!({"queue": "other", "payload": n, "transactionId": format!("o-{n}")});
            let raw = json!({ "items": [item] }).to_string().into_bytes();
            let req = PushReq { raw };
            until_answered(ctx(), |cx| c.node(l).push(cx, req.clone()))
                .await
                .expect("push");
            n += 1;
            next_push = Instant::now() + Duration::from_secs(3);
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    c.start(lost).await;
    c.catches_up(lost).await;
    assert!(c.snapshots > 0, "it was built from the log");
    c.leads_and_holds(lost, &["a", "b"]).await;
    set_switch(c.node(lost), true).await;
    assert_eq!(delivered(c.node(lost), 2).await, ["tx-a", "tx-b"]);
    c.close().await;
}

// ---------------------------------------------------------------------------
// The leader's driver, over a log whose entries apply when the test says so
// ---------------------------------------------------------------------------

struct Driver {
    log: Arc<FakeReplicator>,
    tx: CommandTx,
    task: JoinHandle<()>,
    answers: Vec<oneshot::Receiver<Reply>>,
    dir: PathBuf,
}

impl Driver {
    fn open(planner_threads: u64, batch_max_cmds: usize) -> Driver {
        let dir = scratch("driver");
        let store = HeedStore::open(&dir.join("store"), &store_opts()).expect("store");
        let log = Arc::new(FakeReplicator::new(1));
        // Logged, and not applied before `set_applied`.
        log.set_default(Step::Timeout);
        let cfg = BatcherConfig {
            pipeline: 3,
            planner_threads,
            batch_max_cmds,
            propose_ms: 600_000,
            request_expire_every_ms: 3_600_000,
            timer_tick_ms: 10,
            // A slow machine does not cut a cycle in two.
            plan: PlanConfig {
                plan_budget_ms: 600_000,
                ..PlanConfig::default()
            },
            ..BatcherConfig::default()
        };
        let (tx, task) = Batcher::new(Arc::new(store), log.clone(), cfg).spawn();
        Driver {
            log,
            tx,
            task,
            answers: Vec::new(),
            dir,
        }
    }

    async fn send(&mut self, command: Command) {
        let (sub, answer) = Submission::new(command);
        self.tx.send(sub).await.expect("the driver runs");
        self.answers.push(answer);
    }

    async fn schedule(&mut self, id: u64, key: &str, delay_ms: i64) {
        let op = sched_op(Q, key, delay_ms, &format!("tx-{key}"), "{}");
        let command = TimersCommand {
            request_id: rid(id),
            tenant: TENANT.to_string(),
            ops: parse_timer_ops(&[op], None).expect("valid ops"),
        };
        self.send(Command::Timers(command)).await;
    }

    /// The effects of each entry logged so far.
    fn entries(&self) -> Vec<Vec<Effect>> {
        let logged = self.log.proposals();
        let entries = logged.iter().map(|b| decode_entry(b).expect("an entry"));
        entries.map(|e| e.effects).collect()
    }

    /// The place in the log, from 0, of the first entry with an effect that
    /// `is` so, once there is one.
    async fn entry_with(&self, what: &str, is: impl Fn(&Effect) -> bool) -> usize {
        let end = Instant::now() + PATIENCE;
        loop {
            if let Some(at) = self.entries().iter().position(|e| e.iter().any(&is)) {
                return at;
            }
            assert!(Instant::now() < end, "no entry {what}");
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    }

    /// The place of the entry that stores timer `key`.
    async fn scheduled(&self, key: &str) -> usize {
        let stores = |e: &Effect| matches!(e, Effect::TimerUpsert { key: k, .. } if k == key);
        self.entry_with(&format!("stores {key}"), stores).await
    }

    /// Everything applies, every command is answered, and the driver stops.
    async fn close(self) {
        self.log.set_applied(self.log.proposals().len() as u64);
        for answer in self.answers {
            let reply = tokio::time::timeout(PATIENCE, answer).await;
            let reply = reply.expect("an answer in time").expect("an answer");
            assert!(matches!(reply, Reply::Done { .. }), "{reply:?}");
        }
        drop(self.tx);
        let stopped = tokio::time::timeout(PATIENCE, self.task).await;
        stopped.expect("the driver stops").expect("the driver");
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// Entries land in the order they are planned, several in flight at once. So
/// no timer fires in the entry that turns the switch, nor in one planned
/// before that entry has applied: it would land after the operator was
/// answered that the timers stopped. One command a cycle: the driver may plan
/// the next cycle before it has even logged this one's entry. Before, the
/// timer fired in the entry that scheduled it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn no_timer_fires_until_the_entry_that_turns_the_switch_has_applied() {
    for (planner_threads, batch_max_cmds) in [(1, 1), (1, 16), (8, 1), (8, 16)] {
        let case = format!("{planner_threads} threads, {batch_max_cmds} commands a cycle");
        let mut d = Driver::open(planner_threads, batch_max_cmds);
        // Three entries fill the pipeline, so the two commands after them are
        // both there when the driver plans again.
        for (id, key) in [(1, "x"), (2, "y"), (3, "z")] {
            d.schedule(id, key, TOMORROW).await;
            d.scheduled(key).await;
        }
        let off = Effect::FlagSet {
            key: Switches::KEY_TIMERS_FIRE.to_string(),
            value: br#"{"enabled":false}"#.to_vec(),
        };
        d.send(Command::Effects(EffectsCommand {
            request_id: rid(4),
            tenant: TENANT.to_string(),
            effects: vec![off],
        }))
        .await;
        d.schedule(5, "due", -1_000).await;
        d.log.set_applied(3);
        let turns = d.entry_with("turns the switch", sets_fire_flag).await;
        let due = d.scheduled("due").await;
        let apart = usize::from(batch_max_cmds == 1);
        assert_eq!((turns, due), (3, 3 + apart), "{case}");

        // The cycle of one more command would take the due timer with it.
        d.schedule(6, "w", TOMORROW).await;
        d.scheduled("w").await;
        for effects in d.entries() {
            let fires = !appends(&effects).is_empty() || !deletes(&effects).is_empty();
            assert!(!fires, "{case}: {effects:?}");
        }

        // The switch's entry applies. This driver has no engine that knows
        // the switch is off, so the timer now comes at the next tick: nothing
        // but that entry held it back.
        d.log.set_applied(turns as u64 + 1);
        let fires = |e: &Effect| matches!(e, Effect::TimerDelete { key, .. } if key == "due");
        d.entry_with("delivers the due timer", fires).await;
        d.close().await;
    }
}
