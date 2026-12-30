//! WP-1.6b — the cycle driver ([`crate::rsm::batcher`]).
//!
//! Two halves:
//!
//! - **the [`FakeReplicator`] branches** — the §7.1 error semantics a single
//!   real node never produces: a delayed commit, a fatal commit failure,
//!   `NotLeader`, a `Timeout` that keeps the entry in flight and later commits
//!   (I3: no duplicate offsets), a step-down with four entries in flight (the
//!   log they built applies to a consistent state), and a request-id replay
//!   across cycles (I6).
//! - **the real path** — an end-to-end push and cursor checkpoint through the
//!   batcher over the [`LocalReplicator`] and WP-1.4's apply thread, a restart,
//!   and recovery; and an `#[ignore]` throughput smoke of four in flight
//!   against one (laptop numbers, §0.3, smoke only).
//! - **the WP-1.11 F-1 submission-order guards** — that the log index follows
//!   plan order under the pipeline (I5). The pure fake-number reorder the old
//!   spawn-per-propose form allowed is a scheduler race that does not reproduce
//!   on a laptop, so the DETERMINISTIC guard
//!   ([`every_propose_submits_on_the_one_driver_task_in_plan_order`]) witnesses
//!   the driver task the submission runs on — one id on the fix, N distinct ids
//!   on the old form — while the fake and real-log ordering tests are positive
//!   PASSES of the fixed path.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::rsm::apply::{
    self, state_digest, Applier, Committed as ApplyCommitted, NoNotify, SystemClock,
};
use crate::rsm::batcher::{
    self, plan_cycle_blocking, quiesce_hook, Batcher, BatcherConfig, Command, CommandTx, KeepCfg,
    LinkBoot, PlannerState, Reply, Submission,
};
use crate::rsm::dedup::DedupFront;
use crate::rsm::effect::Effect;
use crate::rsm::entry::{
    decode_entry, KvOpOutcome, KvPrecondition, KvReason, Outcome, PushVerdict,
};
use crate::rsm::planner::catalog::{CatalogCommand, CatalogOp};
use crate::rsm::planner::cross::VOTE_NO;
use crate::rsm::planner::kv::parse_ops;
use crate::rsm::planner::txn::TxnCommand;
use crate::rsm::planner::{EffectsCommand, NoCause, PlanConfig, PushCommand};
use crate::rsm::qlog::{Fsync, QLogOptions};
use crate::rsm::replicator::fake::{FakeReplicator, Step};
use crate::rsm::replicator::local::{LocalReplicator, NoWaker, OpenConfig};
use crate::rsm::replicator::raft::QuiesceHook;
use crate::rsm::replicator::{
    AppliedAt, Membership, MembershipChange, NodeId, ProposeError, ReplError, ReplMetrics,
    Replicator, Role,
};
use crate::rsm::store::{meta, HeedStore, Store, TypedReads, TypedWrites, Writes};

use async_trait::async_trait;
use bytes::Bytes;
use serde_json::json;
use tokio::sync::{oneshot, watch};

use super::apply::{cfg, store_opts};
use super::planner_harness::{cursor_row, item, qcfg, rid, txn, TENANT};
use super::stale_leader::{claim, until};

static SEQ: AtomicU64 = AtomicU64::new(0);

fn scratch(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "queen-rsm-batcher-{tag}-{}-{}",
        std::process::id(),
        SEQ.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("scratch dir");
    dir
}

// ---------------------------------------------------------------------------
// Command builders (the phase-1 subset the planner already covers)
// ---------------------------------------------------------------------------

fn push(id: u64, queue: &str, partition: &str, txns: &[&str]) -> Command {
    Command::Push(PushCommand {
        request_id: rid(id),
        tenant: TENANT.to_string(),
        queue: queue.to_string(),
        partition: partition.to_string(),
        items: txns.iter().map(|t| item(t)).collect(),
        create_cfg: qcfg(),
        links: Default::default(),
    })
}

/// A consumption-engine checkpoint: `group` has acked each `(pid, committed)`.
fn checkpoint(id: u64, group: &str, cursors: &[(u64, i64)]) -> Command {
    Command::Effects(EffectsCommand {
        request_id: rid(id),
        tenant: TENANT.to_string(),
        effects: cursors
            .iter()
            .map(|(pid, committed)| Effect::CursorSet {
                pid: *pid,
                group: group.to_string(),
                row: cursor_row(*committed),
            })
            .collect(),
    })
}

// ---------------------------------------------------------------------------
// Reply helpers
// ---------------------------------------------------------------------------

async fn submit(tx: &CommandTx, command: Command) -> Reply {
    let (sub, rx) = Submission::new(command);
    tx.send(sub).await.expect("send command");
    rx.await.expect("await reply")
}

fn done(reply: &Reply) -> (&Outcome, Option<u64>) {
    match reply {
        Reply::Done { outcome, at } => (outcome, at.map(|a| a.index)),
        other => panic!("expected Done, got {other:?}"),
    }
}

/// Wait until an independent read of the store sees `index` applied (the reply
/// is sent on apply; the store commit follows on its cadence).
async fn settle(store: &HeedStore, index: u64) {
    let end = Instant::now() + Duration::from_secs(10);
    while store.read(|r| r.applied_index()).expect("read applied") < index {
        assert!(
            Instant::now() < end,
            "the store never reached index {index}"
        );
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

/// Take the replicator back after the driver joined. A completion the driver
/// no longer waits for can hold its clone a moment longer, so wait for it.
async fn sole_replicator<R>(repl: Arc<R>) -> R {
    let end = Instant::now() + Duration::from_secs(10);
    let mut repl = repl;
    loop {
        match Arc::try_unwrap(repl) {
            Ok(r) => return r,
            Err(still) => {
                assert!(
                    Instant::now() < end,
                    "replicator still shared after the driver stopped"
                );
                repl = still;
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
    }
}

/// The `(pid, offset)` of the first item of a push outcome, which must be a
/// `Created` verdict.
fn push_created(reply: &Reply) -> (u64, u64) {
    match done(reply).0 {
        Outcome::Push(p) => match &p.items[0] {
            PushVerdict::Created { pid, offset, .. } => (*pid, *offset),
            other => panic!("expected Created, got {other:?}"),
        },
        other => panic!("expected Push outcome, got {other:?}"),
    }
}

// ---------------------------------------------------------------------------
// The fake fixture: a real (frozen) store, a scripted replicator, the batcher.
// ---------------------------------------------------------------------------

type FakeBatcher = Batcher<HeedStore, FakeReplicator>;

struct FakeFixture {
    tx: CommandTx,
    handle: tokio::task::JoinHandle<()>,
    fake: Arc<FakeReplicator>,
    dir: PathBuf,
    // Kept so the store env is not the batcher's only reference.
    _store: Arc<HeedStore>,
}

impl FakeFixture {
    fn open(tag: &str, cfg: BatcherConfig) -> FakeFixture {
        FakeFixture::open_on(tag, cfg, FakeReplicator::new(1))
    }

    fn open_on(tag: &str, cfg: BatcherConfig, fake: FakeReplicator) -> FakeFixture {
        FakeFixture::open_with(tag, cfg, fake, |b| b)
    }

    /// A driver that a membership change can pause, and the hook it does that
    /// with.
    fn open_pausing(tag: &str, cfg: BatcherConfig) -> (FakeFixture, QuiesceHook) {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        let fx = FakeFixture::open_with(tag, cfg, FakeReplicator::new(1), |b| b.with_quiesce(rx));
        (fx, quiesce_hook(tx))
    }

    fn open_with(
        tag: &str,
        cfg: BatcherConfig,
        fake: FakeReplicator,
        with: impl FnOnce(FakeBatcher) -> FakeBatcher,
    ) -> FakeFixture {
        let dir = scratch(tag);
        let store = Arc::new(HeedStore::open(&dir.join("store"), &store_opts()).expect("store"));
        let fake = Arc::new(fake);
        let batcher = with(Batcher::new(store.clone(), fake.clone(), cfg));
        let (tx, handle) = batcher.spawn();
        FakeFixture {
            tx,
            handle,
            fake,
            dir,
            _store: store,
        }
    }

    /// Drop the command sender and wait for the driver to finish.
    async fn close(self) {
        drop(self.tx);
        let _ = self.handle.await;
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn small_pipeline(pipeline: usize, propose_ms: u64) -> BatcherConfig {
    BatcherConfig {
        pipeline,
        batch_max_cmds: 1,
        propose_ms,
        // The tests drive the expiry step explicitly where they want it.
        request_expire_every_ms: 3_600_000,
        ..BatcherConfig::default()
    }
}

// ---------------------------------------------------------------------------
// FakeReplicator branches
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_delayed_commit_is_answered_when_it_lands() {
    let fx = FakeFixture::open("delayed", small_pipeline(4, 5_000));
    // A slow but healthy commit.
    fx.fake.set_default(Step::After(Duration::from_millis(20)));

    let started = Instant::now();
    let reply = submit(&fx.tx, push(1, "q", "p0", &["a"])).await;
    assert!(
        started.elapsed() >= Duration::from_millis(15),
        "waited for the delayed commit"
    );
    let (_pid, offset) = push_created(&reply);
    assert_eq!(offset, 0, "fresh partition, first offset");
    assert_eq!(done(&reply).1, Some(1), "answered with the commit index");

    fx.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fatal_commit_failure_retries_the_waiter_and_stops_the_driver() {
    let fx = FakeFixture::open("fatal", small_pipeline(4, 5_000));
    fx.fake
        .push_step(Step::Fail(ProposeError::Fatal("disk is gone".into())));

    let reply = submit(&fx.tx, push(1, "q", "p0", &["a"])).await;
    assert!(
        matches!(reply, Reply::Retry { .. }),
        "a fatal failure retries the waiter, got {reply:?}"
    );
    // The driver stopped itself; the join completes on its own.
    let _ = fx.handle.await;
    let _ = std::fs::remove_dir_all(&fx.dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn not_leader_retries_the_waiter_with_the_hint() {
    let fx = FakeFixture::open("notleader", small_pipeline(4, 5_000));
    fx.fake
        .push_step(Step::Fail(ProposeError::NotLeader { hint: Some(9) }));

    let reply = submit(&fx.tx, push(1, "q", "p0", &["a"])).await;
    match reply {
        Reply::Retry { hint } => assert_eq!(hint, Some(9), "the leader hint is carried"),
        other => panic!("expected Retry, got {other:?}"),
    }
    fx.close().await;
}

/// A reply, or a panic saying the driver never answered `what`.
async fn within(what: &str, limit: Duration, tx: &CommandTx, command: Command) -> Reply {
    tokio::time::timeout(limit, submit(tx, command))
        .await
        .unwrap_or_else(|_| panic!("{what}: no answer within {limit:?}: the driver plans nothing"))
}

/// The log takes no entry and the node goes on leading (openraft, on a leader
/// whose quorum lease ran out): the waiter retries, and the retry is planned,
/// with no change of role in between. The driver that took the refusal for a
/// lost leadership waited for the role watch to change, which it never did:
/// the node led on and answered nothing (Jepsen `p11-w2-slow-lz-kill` and W12
/// `fo-crash-part`, 2026-10-08).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_write_the_log_refused_while_this_node_leads_is_planned_again() {
    let fx = FakeFixture::open("unwritable", small_pipeline(4, 5_000));
    fx.fake.push_step(Step::Fail(ProposeError::Unwritable));

    let first = submit(&fx.tx, push(1, "q", "p0", &["a"])).await;
    assert!(
        matches!(first, Reply::Retry { hint: None }),
        "the refused entry's waiter retries, got {first:?}"
    );
    assert_eq!(
        fx.fake.pipelines_dropped(),
        1,
        "the replicator is told the pipeline is gone"
    );
    assert!(fx.fake.role().is_leader(), "the role never changed");

    let started = Instant::now();
    let retry = within(
        "the retry",
        Duration::from_secs(10),
        &fx.tx,
        push(1, "q", "p0", &["a"]),
    )
    .await;
    assert_eq!(
        done(&retry).1,
        Some(1),
        "planned at the log's end: {retry:?}"
    );
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "restarted at once, not by the stranded driver's wait: {:?}",
        started.elapsed()
    );
    fx.close().await;
}

/// The same with entries in flight: the pipeline restarts only once
/// everything logged has applied, from the index after it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_write_restarts_the_pipeline_after_what_was_logged() {
    let fx = FakeFixture::open("unwritable-mid", small_pipeline(4, 5_000));
    fx.fake.push_steps([
        Step::After(Duration::from_millis(300)),
        Step::After(Duration::from_millis(300)),
        Step::Fail(ProposeError::Unwritable),
    ]);
    let mut rxs = Vec::new();
    for i in 0..3u64 {
        let (sub, rx) = Submission::new(push(2_000 + i, "q", &format!("p{i}"), &["a"]));
        fx.tx.send(sub).await.expect("send");
        rxs.push(rx);
    }
    for (i, rx) in rxs.into_iter().enumerate() {
        let reply = rx.await.expect("reply");
        assert!(
            matches!(reply, Reply::Retry { hint: None }),
            "push {i}: the whole pipeline goes with the refused entry, got {reply:?}"
        );
    }
    // The two entries that were logged commit 300 ms after their propose; a
    // command sent before that waits for them, and lands after them.
    let next = within(
        "the next command",
        Duration::from_secs(10),
        &fx.tx,
        push(2_100, "q", "p9", &["a"]),
    )
    .await;
    assert_eq!(
        done(&next).1,
        Some(3),
        "planned after the two entries the log holds: {next:?}"
    );
    assert_eq!(fx.fake.proposals().len(), 3, "two logged before, one after");
    fx.close().await;
}

/// An entry handed over before the refusal can reach the log after it. The
/// pipeline restarts once that one has applied too: the next plan would be made
/// without what it wrote, and predict the index it stands at.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pipeline_restarts_after_what_was_logged_since_the_refusal() {
    let fx = FakeFixture::open("unwritable-late", small_pipeline(4, 5_000));
    fx.fake.push_steps([
        Step::LogAfter(Duration::from_millis(400)),
        Step::Fail(ProposeError::Unwritable),
    ]);
    let started = Instant::now();
    for reply in both(&fx.tx, "a", "b").await {
        assert!(matches!(reply, Reply::Retry { hint: None }), "{reply:?}");
    }
    assert!(fx.fake.proposals().is_empty(), "the first is on its way");

    let next = within(
        "the next push",
        Duration::from_secs(10),
        &fx.tx,
        push(3, "q", "p0", &["c"]),
    )
    .await;
    assert_eq!(done(&next).1, Some(2), "right after the late one: {next:?}");
    assert!(
        started.elapsed() >= Duration::from_millis(400),
        "planned before the late one had applied: {:?}",
        started.elapsed()
    );
    fx.close().await;
}

/// Two pushes to one partition, the second planned on the first.
async fn both(tx: &CommandTx, first: &str, second: &str) -> [Reply; 2] {
    let (a, first) = Submission::new(push(1, "q", "p0", &[first]));
    let (b, second) = Submission::new(push(2, "q", "p0", &[second]));
    tx.send(a).await.expect("send");
    tx.send(b).await.expect("send");
    [first.await.expect("reply"), second.await.expect("reply")]
}

/// The pipeline restarts at the log's end, which the metrics do not show yet:
/// the first of the two entries is in the log, and the second was refused.
/// Started from the metrics, the driver plans the next push at the first one's
/// index, and the log refuses it. But the driver answers a push once its index
/// has applied in its term, and there the first one has: the caller hears
/// `Done` for a push that is nowhere.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pipeline_restarts_from_the_logs_end_and_not_from_the_metrics() {
    let fx = FakeFixture::open("unwritable-lag", small_pipeline(4, 5_000));
    fx.fake.metrics_behind(1);
    fx.fake.refuse_after(Duration::from_millis(800));
    fx.fake.push_steps([
        Step::After(Duration::from_millis(400)),
        Step::Fail(ProposeError::Unwritable),
    ]);
    for reply in both(&fx.tx, "a", "b").await {
        assert!(matches!(reply, Reply::Retry { hint: None }), "{reply:?}");
    }

    let next = within(
        "the next push",
        Duration::from_secs(10),
        &fx.tx,
        push(3, "q", "p0", &["c"]),
    )
    .await;
    let (_, at) = done(&next);
    let logged: Vec<_> = fx
        .fake
        .proposals()
        .iter()
        .map(|e| decode_entry(e).expect("decode").commands[0].request_id)
        .collect();
    assert_eq!(logged, [rid(1), rid(3)], "answered {next:?}");
    assert_eq!(at, Some(2), "{next:?}");
    fx.close().await;
}

/// Nothing is planned before the replicator has said where the log ends: not
/// by a driver that starts while this node leads, and not when it leads again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn nothing_is_planned_before_the_logs_end_is_known() {
    let fake = FakeReplicator::new(1);
    fake.hold_ends();
    let fx = FakeFixture::open_on("end-unknown", small_pipeline(4, 5_000), fake);
    for (id, term) in [(1, 1), (2, 2)] {
        if term > 1 {
            fx.fake.step_down(None);
            until("the driver to see the loss", || {
                fx.fake.pipelines_dropped() == 1
            })
            .await;
            fx.fake.hold_ends();
            fx.fake.set_role(Role::Leader { term });
        }
        let (sub, reply) = Submission::new(push(id, "q", "p0", &["a"]));
        fx.tx.send(sub).await.expect("send");
        until("the driver to ask", || fx.fake.ends_waiting() == 1).await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(fx.fake.proposal_count(), id - 1, "planned in term {term}");

        // An entry that was on its way gets there first.
        let end = fx.fake.log_another();
        fx.fake.set_applied(end);
        fx.fake.answer_ends();
        let reply = tokio::time::timeout(Duration::from_secs(10), reply)
            .await
            .expect("the driver plans once it knows")
            .expect("reply");
        assert_eq!(done(&reply).1, Some(end + 1), "{reply:?}");
    }
    fx.close().await;
}

/// A membership change keeps the driver paused until it has ended, also when
/// this node loses its leadership meanwhile and leads again: the change goes on
/// on a task of its own, and openraft may take its second step in the new term.
/// A driver that plans by then has an entry that is not its own at an index it
/// predicted.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_membership_change_keeps_the_driver_paused_over_a_lost_leadership() {
    let (fx, pause) = FakeFixture::open_pausing("paused-over-a-loss", small_pipeline(4, 5_000));
    let first = submit(&fx.tx, push(1, "q", "p0", &["a"])).await;
    assert_eq!(done(&first).1, Some(1), "{first:?}");

    let change = pause().await.expect("the driver pauses for the change");
    fx.fake.step_down(Some(2));
    // Answered with the new leader: the driver has seen the loss.
    let bounced = submit(&fx.tx, push(2, "q", "p0", &["b"])).await;
    assert!(
        matches!(bounced, Reply::Retry { hint: Some(2) }),
        "{bounced:?}"
    );
    fx.fake.set_role(Role::Leader { term: 2 });

    let (sub, next) = Submission::new(push(3, "q", "p0", &["c"]));
    fx.tx.send(sub).await.expect("send");
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        fx.fake.proposal_count(),
        1,
        "nothing is planned before the change has ended"
    );

    // The change's second step, then its end.
    assert_eq!(fx.fake.log_another(), 2);
    fx.fake.set_applied(2);
    drop(change);
    let next = tokio::time::timeout(Duration::from_secs(10), next)
        .await
        .expect("the driver plans again once the change has ended")
        .expect("reply");
    assert_eq!(
        done(&next).1,
        Some(3),
        "planned after the change's: {next:?}"
    );
    fx.close().await;
}

/// The same when the log refuses a write while the change waits for the driver
/// to stop: the pipeline is gone, and the pause is not.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_membership_change_keeps_the_driver_paused_over_a_refused_write() {
    let (fx, pause) = FakeFixture::open_pausing("paused-over-a-refusal", small_pipeline(4, 5_000));
    fx.fake.push_step(Step::FailAfter(
        Duration::from_millis(300),
        ProposeError::Unwritable,
    ));
    let (sub, refused) = Submission::new(push(1, "q", "p0", &["a"]));
    fx.tx.send(sub).await.expect("send");
    until("the entry to be proposed", || fx.fake.proposal_count() == 1).await;

    let change = pause().await.expect("the driver pauses for the change");
    let refused = refused.await.expect("reply");
    assert!(
        matches!(refused, Reply::Retry { hint: None }),
        "{refused:?}"
    );
    let (sub, next) = Submission::new(push(1, "q", "p0", &["a"]));
    fx.tx.send(sub).await.expect("send");
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        fx.fake.proposal_count(),
        1,
        "nothing is planned before the change has ended"
    );

    assert_eq!(fx.fake.log_another(), 1);
    fx.fake.set_applied(1);
    drop(change);
    let next = tokio::time::timeout(Duration::from_secs(10), next)
        .await
        .expect("the driver plans again once the change has ended")
        .expect("reply");
    assert_eq!(done(&next).1, Some(2), "after the change's: {next:?}");
    fx.close().await;
}

/// With nothing in flight an entry can still be on its way to the log: one of
/// a pipeline the driver has dropped. A change that starts now could write an
/// entry where the one before it was to be, and it would be logged behind that
/// one. So the change waits until the replicator has said where the log ends.
/// One that stops instead says nothing, and the change is not made.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_membership_change_waits_for_what_is_still_on_its_way_to_the_log() {
    let (fx, pause) = FakeFixture::open_pausing("paused-behind-all", small_pipeline(4, 5_000));
    fx.fake
        .push_step(Step::Fail(ProposeError::NotLeader { hint: None }));
    let lost = submit(&fx.tx, push(1, "q", "p0", &["a"])).await;
    assert!(matches!(lost, Reply::Retry { hint: None }), "{lost:?}");

    fx.fake.hold_ends();
    let mut change = pause();
    assert!(
        tokio::time::timeout(Duration::from_millis(300), &mut change)
            .await
            .is_err(),
        "the change starts with an entry on its way"
    );
    fx.fake.answer_ends();
    let change = tokio::time::timeout(Duration::from_secs(10), change)
        .await
        .expect("the driver pauses once nothing is on its way");
    drop(change.expect("a driver that pauses"));

    fx.fake.hold_ends();
    let change = pause();
    let stops = async {
        until("the driver to ask", || fx.fake.ends_waiting() > 0).await;
        fx.fake.drop_ends();
    };
    let (change, ()) = tokio::join!(change, stops);
    assert!(change.is_none(), "nobody said the log is quiet");
    fx.close().await;
}

/// Two changes, the second right behind the first, and it gives up before the
/// driver has stopped for it. The driver may hear of the second before it
/// hears that the first is over. It plans from the log's end all the same: the
/// first one's entries are in it.
///
/// On one thread: the driver runs only once both wait for it.
#[tokio::test]
async fn a_change_that_gives_up_right_behind_another_hides_nothing_of_it() {
    let (fx, pause) = FakeFixture::open_pausing("back-to-back", small_pipeline(4, 5_000));
    let first = submit(&fx.tx, push(1, "q", "p0", &["a"])).await;
    assert_eq!(done(&first).1, Some(1), "{first:?}");

    let change = pause().await.expect("the driver pauses");
    assert_eq!(fx.fake.log_another(), 2);
    fx.fake.set_applied(2);
    fx.fake.hold_ends();
    drop(change);
    assert!(
        tokio::time::timeout(Duration::from_millis(100), pause())
            .await
            .is_err(),
        "the second change gives up"
    );
    fx.fake.answer_ends();

    let next = within(
        "the push after both",
        Duration::from_secs(10),
        &fx.tx,
        push(2, "q", "p0", &["b"]),
    )
    .await;
    assert_eq!(done(&next).1, Some(3), "after the first change's: {next:?}");
    fx.close().await;
}

/// A membership change that gives up while it waits for the pipeline to drain
/// wrote nothing: the entries in flight stay where they were planned, and the
/// next one is planned right after them. The log's end says less, because it
/// does not show an entry the replicator still holds back.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_change_that_gave_up_leaves_the_pipeline_where_it_was() {
    let (fx, pause) = FakeFixture::open_pausing("gave-up", small_pipeline(4, 5_000));
    fx.fake.push_steps([
        Step::LogAfter(Duration::from_millis(400)),
        Step::LogAfter(Duration::from_millis(800)),
    ]);
    let (sub, first) = Submission::new(push(1, "q", "p0", &["a"]));
    fx.tx.send(sub).await.expect("send");
    let end = Instant::now() + Duration::from_secs(10);
    while fx.fake.proposal_count() < 1 {
        assert!(Instant::now() < end, "the entry was never proposed");
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    assert!(
        tokio::time::timeout(Duration::from_millis(100), pause())
            .await
            .is_err(),
        "the entry in flight does not drain in time"
    );

    let second = within(
        "the push after the change gave up",
        Duration::from_secs(10),
        &fx.tx,
        push(2, "q", "p1", &["b"]),
    )
    .await;
    let first = first.await.expect("reply");
    assert_eq!(done(&first).1, Some(1), "{first:?}");
    assert_eq!(done(&second).1, Some(2), "{second:?}");
    assert_eq!(fx.fake.pipelines_dropped(), 0, "no pipeline was dropped");
    fx.close().await;
}

/// An entry can time out for its caller and be refused after that: nobody hears
/// it, and nothing ever applies at its index. The driver, which holds its
/// pipeline until that index has applied, asks where the log ends behind the
/// entry, and plans again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_entry_that_timed_out_and_was_never_logged_holds_nothing() {
    let fx = FakeFixture::open("timeout-unlogged", small_pipeline(4, 100));
    fx.fake.push_step(Step::TimeoutUnlogged);
    let first = submit(&fx.tx, push(1, "q", "p0", &["a"])).await;
    assert!(matches!(first, Reply::Retry { hint: None }), "{first:?}");

    let retry = within(
        "the retry",
        Duration::from_secs(10),
        &fx.tx,
        push(1, "q", "p0", &["a"]),
    )
    .await;
    assert_eq!(done(&retry).1, Some(1), "{retry:?}");
    fx.close().await;
}

/// The prepare of a step's part that writes `jepsen/<key>` only when no row is
/// there.
fn prepare_claim(id: u64, key: &str) -> Command {
    let ops = json!([{
        "op": "put", "ns": "jepsen", "key": key, "value": "second",
        "forever": true, "expect": 0, "required": true
    }]);
    let max = crate::rsm::planner::kv::MAX_VALUE_BYTES_DEFAULT;
    let ops = parse_ops(ops.as_array().expect("ops"), TENANT, true, 511, max);
    let part = TxnCommand {
        kv: ops.expect("valid ops"),
        ..txn(id)
    };
    let hour = Duration::from_secs(3_600);
    let deadline = std::time::SystemTime::now() + hour;
    let deadline = deadline.duration_since(std::time::UNIX_EPOCH);
    Command::Catalog(CatalogCommand {
        request_id: rid(id),
        tenant: TENANT.into(),
        op: CatalogOp::CrossPrepare {
            step: "01a29300-0000-7000-8000-000000000001".into(),
            body: "{}".into(),
            cmd: postcard::to_allocvec(&part).expect("a part"),
            deadline_us: deadline.expect("clock").as_micros() as i64,
            groups: vec![0, 1],
            decider: None,
        },
    })
}

/// A step's part that cannot commit because of a write in flight is told so
/// once that write is committed. When the entry of the write fails, or nobody
/// knows what became of it, the part is to be judged again: its caller reads
/// "the row exists" as "this is done", and acks the message it works on.
/// Until 2026-12-30 the refusal went out at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_steps_no_waits_for_the_entry_it_was_judged_on() {
    let slow = Duration::from_millis(300);
    let lost = ProposeError::NotLeader { hint: None };
    // In one entry with the write, or planned while that entry is in flight.
    for together in [true, false] {
        for (what, entry) in [
            ("committed", Step::After(slow)),
            ("lost", Step::FailAfter(slow, lost.clone())),
            ("timed out", Step::Timeout),
        ] {
            let at = format!("{what}, together: {together}");
            let mut cfg = small_pipeline(4, 400);
            if together {
                (cfg.pipeline, cfg.batch_max_cmds) = (1, 8);
            }
            let fx = FakeFixture::open("no-waits", cfg);
            {
                let mut w = fx._store.write().expect("write");
                let version = u32::from(crate::rsm::effect::VERSION_10);
                w.set_meta_u32(meta::CLUSTER_VERSION, version).expect("set");
                w.commit().expect("commit");
            }

            let (claim, mut first) = Submission::new(claim(1, "done", "first"));
            let (part, mut no) = Submission::new(prepare_claim(2, "done"));
            if together {
                // The one place in the pipeline is taken: both wait, and the
                // next cycle takes both.
                fx.fake.push_step(Step::After(Duration::from_millis(100)));
                let (ahead, _) = Submission::new(push(3, "q", "p0", &["a"]));
                fx.tx.send(ahead).await.expect("send");
                until("the entry ahead", || fx.fake.proposal_count() == 1).await;
                fx.fake.push_step(entry);
                fx.tx.send(claim).await.expect("send");
                fx.tx.send(part).await.expect("send");
                until("the claim's entry", || fx.fake.proposal_count() == 2).await;
            } else {
                fx.fake.push_step(entry);
                fx.tx.send(claim).await.expect("send");
                until("the claim's entry", || fx.fake.proposal_count() == 1).await;
                fx.tx.send(part).await.expect("send");
            }
            let early = tokio::time::timeout(Duration::from_millis(100), &mut no).await;
            assert!(early.is_err(), "{at}: before its entry: {early:?}");
            assert!(first.try_recv().is_err(), "{at}: the entry is in flight");

            let limit = Duration::from_secs(10);
            let first = tokio::time::timeout(limit, first).await;
            let first = first.expect("answered").expect("reply");
            let no = tokio::time::timeout(limit, no).await;
            let Reply::Refused(no) = no.expect("answered").expect("reply") else {
                panic!("{at}: not refused");
            };
            if what == "committed" {
                let Outcome::Kv(claimed) = done(&first).0 else {
                    panic!("{at}: {first:?}");
                };
                let KvOpOutcome::Write(row) = &claimed.results[0] else {
                    panic!("{at}: {claimed:?}");
                };
                let exists = NoCause::Lost(KvPrecondition {
                    index: 0,
                    reason: KvReason::Exists,
                    version: row.version,
                    value: Some(b"\"first\"".to_vec()),
                });
                assert_eq!((no.code.as_str(), no.retryable), (VOTE_NO, false), "{at}");
                assert_eq!(no.cause.as_deref(), Some(&exists), "{at}");
            } else {
                assert!(matches!(first, Reply::Retry { .. }), "{at}: {first:?}");
                let told = (no.code.as_str(), no.retryable, no.cause);
                assert_eq!(told, ("unavailable", true, None), "{at}");
            }
            fx.close().await;
        }
    }
}

/// A driver that dropped its pipeline on `NotLeader` waits for the role watch
/// to change. When the watch goes on naming this node the leader of the term
/// it planned in, nothing else resumes it: after `STRANDED_AFTER` (5 s) it
/// starts again by itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_driver_paused_with_no_change_of_role_to_come_starts_again() {
    let fx = FakeFixture::open("stranded", small_pipeline(4, 5_000));
    fx.fake
        .push_step(Step::Fail(ProposeError::NotLeader { hint: None }));

    let first = submit(&fx.tx, push(1, "q", "p0", &["a"])).await;
    assert!(matches!(first, Reply::Retry { hint: None }), "{first:?}");

    let started = Instant::now();
    let retry = within(
        "the retry",
        Duration::from_secs(15),
        &fx.tx,
        push(1, "q", "p0", &["a"]),
    )
    .await;
    assert_eq!(done(&retry).1, Some(1), "{retry:?}");
    assert!(
        started.elapsed() >= Duration::from_secs(4),
        "it waited for the change of role first: {:?}",
        started.elapsed()
    );
    fx.close().await;
}

/// An entry's own answer can come long after the loss that dropped it (it
/// waited for the replicator to say so). By then this node may lead again, in
/// a new term, with a new pipeline: the late answer is not that pipeline's,
/// and drops nothing. Taken for a lost leadership it paused the driver with
/// no change of role left to come.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_late_answer_for_a_dropped_entry_leaves_the_new_pipeline_alone() {
    let fx = FakeFixture::open("late-answer", small_pipeline(4, 5_000));
    fx.fake.push_step(Step::FailAfter(
        Duration::from_millis(400),
        ProposeError::OutcomeUnknown,
    ));

    let (sub, old) = Submission::new(push(1, "q", "p0", &["a"]));
    fx.tx.send(sub).await.expect("send");
    let end = Instant::now() + Duration::from_secs(10);
    while fx.fake.proposal_count() < 1 {
        assert!(Instant::now() < end, "the entry was never proposed");
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    // Another node leads, then this one again, in term 2.
    fx.fake.step_down(Some(2));
    let reply = old.await.expect("reply");
    assert!(matches!(reply, Reply::Retry { hint: Some(2) }), "{reply:?}");
    fx.fake.set_role(Role::Leader { term: 2 });

    let second = within(
        "the first command of term 2",
        Duration::from_secs(10),
        &fx.tx,
        push(2, "q", "p0", &["b"]),
    )
    .await;
    assert_eq!(done(&second).1, Some(1), "{second:?}");
    let dropped = fx.fake.pipelines_dropped();

    // The dropped entry's answer arrives now.
    tokio::time::sleep(Duration::from_millis(600)).await;
    let started = Instant::now();
    let third = within(
        "a command after the late answer",
        Duration::from_secs(10),
        &fx.tx,
        push(3, "q", "p0", &["c"]),
    )
    .await;
    assert_eq!(done(&third).1, Some(2), "{third:?}");
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "the pipeline was never dropped: {:?}",
        started.elapsed()
    );
    assert_eq!(
        fx.fake.pipelines_dropped(),
        dropped,
        "the late answer dropped no pipeline"
    );
    fx.close().await;
}

/// §7.1 / I13, the D4 "drop every overlay together on any propose error" path,
/// reached by a per-entry `Poll::Ready(Err)` ARRIVING MID-PIPELINE — not by a
/// role-watch step-down. A depth-4 pipeline of healthy, slow-committing entries
/// is left concurrently in flight (already handed to the log — the fake has
/// appended them and consumed their indexes), then ONE later `propose` resolves
/// `NotLeader`. That single error must drop the WHOLE overlay: every waiter,
/// including the three entries that were already in flight, is answered `Retry`
/// with the hint, and the driver pauses (a retryable loss, not a Fatal stop).
///
/// Covers the residual gap the WP-1.11 refuters named: the other error tests
/// fail on the FIRST propose (nothing else in flight), and the depth-4 drop was
/// otherwise exercised only via `step_down`, never via a per-entry error landing
/// while a full pipeline of other entries is live.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_propose_error_mid_pipeline_drops_the_whole_depth_four_overlay() {
    let fx = FakeFixture::open("err-mid-pipeline", small_pipeline(4, 5_000));
    // Three healthy-but-slow commits stay in flight for the whole test (the
    // fake caps the sleep at the propose deadline, so they never resolve before
    // the error drops them), then the fourth propose refuses `NotLeader`.
    fx.fake.push_steps([
        Step::After(Duration::from_secs(30)),
        Step::After(Duration::from_secs(30)),
        Step::After(Duration::from_secs(30)),
        Step::Fail(ProposeError::NotLeader { hint: Some(7) }),
    ]);

    // Submit all four before awaiting, so three proposes are genuinely in flight
    // (in-order, one entry each) when the fourth's error lands.
    let mut rxs = Vec::with_capacity(4);
    for i in 0..4u64 {
        let (sub, rx) = Submission::new(push(1_000 + i, "q", "p0", &[&format!("t{i}")]));
        fx.tx.send(sub).await.expect("send");
        rxs.push(rx);
    }

    // Every waiter — the three that were in flight AND the one that erred — is
    // answered Retry with the hint: the overlay was dropped as a group.
    for (i, rx) in rxs.into_iter().enumerate() {
        let reply = rx.await.expect("reply");
        match reply {
            Reply::Retry { hint } => assert_eq!(
                hint,
                Some(7),
                "push {i}: the whole overlay drops to Retry with the NotLeader hint"
            ),
            other => panic!("push {i}: expected Retry (overlay dropped), got {other:?}"),
        }
    }

    // All four proposes reached the replicator; the three healthy ones had
    // already been appended to the log (indexes consumed) before the error
    // dropped them — the point of the D4 path.
    assert_eq!(fx.fake.proposal_count(), 4, "all four proposes ran");
    assert_eq!(
        fx.fake.proposals().len(),
        3,
        "the three in-flight entries were appended before the NotLeader dropped the overlay"
    );

    // A NotLeader is a retryable loss: the driver paused, it did not stop as a
    // Fatal would. Closing drains cleanly with nothing left in flight.
    fx.close().await;
}

/// I3: a `Timeout` keeps the entry in flight, so a later command does not
/// reuse its offset, and the timed-out entry still commits.
///
/// This pins the pure propose-future timeout path, the one a backend that
/// offers no applied-index wake takes. There the driver learns the outcome only
/// from the propose future, which the fake parks to the deadline and answers
/// `Timeout`, so the waiter retries even though the entry commits late. With
/// the wake that same entry is answered `Done` at apply time (see
/// [`a_timeout_then_commit_is_answered_done_off_the_applied_wake`]); the offset
/// safety this test's second push proves holds on both paths.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_timeout_keeps_the_entry_in_flight_without_duplicate_offsets() {
    let fx = FakeFixture::open_on(
        "timeout",
        small_pipeline(2, 60),
        FakeReplicator::new(1).without_applied_wake(),
    );
    // Entry 1: the caller sees Timeout, but the fake commits it late (I3).
    fx.fake
        .push_step(Step::TimeoutThenCommit(Duration::from_millis(15)));
    // Everything after commits at once.
    fx.fake.set_default(Step::Now);

    // The first push times out and is answered Retry.
    let first = submit(&fx.tx, push(1, "q", "p0", &["a"])).await;
    assert!(
        matches!(first, Reply::Retry { .. }),
        "a timeout answers Retry, got {first:?}"
    );

    // The second push (a different transaction to the SAME partition) must not
    // reuse offset 0: the timed-out entry is still folded into the overlay.
    let second = submit(&fx.tx, push(2, "q", "p0", &["b"])).await;
    let (_pid, offset) = push_created(&second);
    assert_eq!(
        offset, 1,
        "the second push allocated the offset after the entry kept in flight"
    );

    fx.close().await;
}

/// A command that is not a push does not wait behind the pushes queued before
/// it: each cycle drains its lane first. With one queue for both, pops waited
/// behind a push backlog past their deadline while pushes kept landing
/// (2026-09-23).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_queued_command_that_is_not_a_push_goes_before_the_queued_pushes() {
    let fx = FakeFixture::open("lane-first", small_pipeline(1, 10_000));
    // The first push holds the only place in the pipeline while the rest queue.
    fx.fake.push_step(Step::After(Duration::from_millis(300)));
    fx.fake.set_default(Step::Now);
    let mut replies = Vec::new();
    for cmd in [
        push(1, "q", "p0", &["a"]),
        push(2, "q", "p1", &["b"]),
        push(3, "q", "p2", &["c"]),
        claim(4, "k", "v"),
    ] {
        let (sub, rx) = Submission::new(cmd);
        fx.tx.send(sub).await.expect("send");
        replies.push(rx);
        until("the first push is proposed", || {
            !fx.fake.proposals().is_empty()
        })
        .await;
    }
    for rx in replies {
        let reply = rx.await.expect("reply");
        assert!(done(&reply).1.is_some(), "each is logged: {reply:?}");
    }
    let order: Vec<_> = fx
        .fake
        .proposals()
        .iter()
        .map(|b| decode_entry(b).expect("decode").commands[0].request_id)
        .collect();
    assert_eq!(order, [rid(1), rid(4), rid(2), rid(3)]);
    fx.close().await;
}

/// A node that stops while it leads with an entry that will never commit still
/// stops: the last node of a cluster to go down has lost its quorum, and an
/// entry it logged a moment before never applies. The entry's waiter is
/// answered `Retry` when the propose times out; the driver then holds the
/// pipeline on it (I3) so that nothing is planned over it — and a closing
/// driver plans nothing more, so it leaves, and what waited behind the entry
/// is answered `Retry` on the way out. It used to wait for the entry to apply:
/// for ever, spinning on its closed command channel.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_closing_driver_does_not_wait_for_an_entry_that_never_commits() {
    // Closed after the entry timed out.
    let fx = FakeFixture::open("close-held", small_pipeline(2, 60));
    fx.fake.set_default(Step::Timeout);
    let first = submit(&fx.tx, push(1, "q", "p0", &["a"])).await;
    assert!(
        matches!(first, Reply::Retry { .. }),
        "a timeout answers Retry, got {first:?}"
    );
    // Queued behind the held pipeline: never planned.
    let (sub, behind) = Submission::new(push(2, "q", "p0", &["b"]));
    fx.tx.send(sub).await.expect("send");
    let FakeFixture {
        tx, handle, dir, ..
    } = fx;
    drop(tx);
    tokio::time::timeout(Duration::from_secs(10), handle)
        .await
        .expect("the driver left with an entry it holds on")
        .expect("the driver task");
    let behind = behind.await.expect("reply");
    assert!(
        matches!(behind, Reply::Retry { .. }),
        "what waited behind the entry retries, got {behind:?}"
    );
    let _ = std::fs::remove_dir_all(&dir);

    // Closed while the entry is still within its deadline: its waiter gets
    // its answer first (the timeout's `Retry`), then the driver leaves.
    let fx = FakeFixture::open("close-inflight", small_pipeline(2, 300));
    fx.fake.set_default(Step::Timeout);
    let (sub, waiting) = Submission::new(push(1, "q", "p0", &["a"]));
    fx.tx.send(sub).await.expect("send");
    let end = Instant::now() + Duration::from_secs(10);
    while fx.fake.proposal_count() == 0 {
        assert!(Instant::now() < end, "the entry was never proposed");
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    let FakeFixture {
        tx, handle, dir, ..
    } = fx;
    drop(tx);
    tokio::time::timeout(Duration::from_secs(10), handle)
        .await
        .expect("the driver left once the entry timed out")
        .expect("the driver task");
    let waiting = waiting.await.expect("reply");
    assert!(
        matches!(waiting, Reply::Retry { .. }),
        "the entry's waiter retries, got {waiting:?}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// PERF-G: when the applied index
/// advances past an in-flight entry the driver answers its waiter `Done` off
/// the applied-index wake, WITHOUT waiting for the propose future — so an entry
/// that commits + applies well inside the deadline is answered the real
/// outcome at apply time, not `Retry` at the deadline. The pipeline-safety I3
/// cares about (no reused offset) still holds: the second push to the same
/// partition allocates the next offset.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_timeout_then_commit_is_answered_done_off_the_applied_wake() {
    // The fake offers the applied-index wake.
    let fx = FakeFixture::open("driver-notify", small_pipeline(2, 5_000));
    // The fake parks its propose future to the deadline (would answer Timeout),
    // but commits + advances applied at 15 ms and pulses the applied wake.
    fx.fake
        .push_step(Step::TimeoutThenCommit(Duration::from_millis(15)));
    fx.fake.set_default(Step::Now);

    // The applied-index wake resolves it Done at apply time, not Retry at the
    // 5 s deadline (the await would have blocked far longer than 15 ms).
    let first = submit(&fx.tx, push(1, "q", "p0", &["a"])).await;
    let (_pid, offset) = push_created(&first);
    assert_eq!(offset, 0, "the entry is answered its real outcome, Done");

    // Offset safety still holds: the next push takes the following offset.
    let second = submit(&fx.tx, push(2, "q", "p0", &["b"])).await;
    let (_pid, offset) = push_created(&second);
    assert_eq!(offset, 1, "no reused offset under the applied-index wake");

    fx.close().await;
}

/// I3: four entries in flight, then a step-down. Every waiter retries, and the
/// log the batcher built applies to a consistent, gapless state.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn step_down_with_four_in_flight_leaves_committed_state_equal_to_the_log() {
    let fx = FakeFixture::open("stepdown", small_pipeline(4, 60_000));
    // Every propose appends at once but does not commit until well after the
    // step-down, so four stay in flight.
    fx.fake.set_default(Step::After(Duration::from_secs(30)));

    // Four pushes to ONE partition, distinct transactions: the log entries must
    // chain offsets 0..3 through the overlay.
    let mut rxs = Vec::new();
    for (i, txn) in ["a", "b", "c", "d"].iter().enumerate() {
        let (sub, rx) = Submission::new(push(100 + i as u64, "q", "p0", &[txn]));
        fx.tx.send(sub).await.expect("send");
        rxs.push(rx);
    }

    // Wait until all four have been proposed (in flight).
    let end = Instant::now() + Duration::from_secs(5);
    while fx.fake.proposal_count() < 4 && Instant::now() < end {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(fx.fake.proposal_count(), 4, "four entries in flight");

    // Step down: every overlay is dropped together and every waiter retries.
    fx.fake.step_down(Some(2));
    for rx in rxs {
        let reply = rx.await.expect("reply");
        assert!(
            matches!(reply, Reply::Retry { hint: Some(2) }),
            "a step-down retries each waiter with the hint, got {reply:?}"
        );
    }

    // The log the batcher built (the four proposed entries) applies to a
    // consistent state: partition p0 with a gapless tail at offset 3.
    let proposals = fx.fake.proposals();
    assert_eq!(proposals.len(), 4);
    let apply_dir = scratch("stepdown-apply");
    {
        let store = HeedStore::open(&apply_dir.join("store"), &store_opts()).expect("store");
        let (mut a, _rec) =
            Applier::open(&store, &apply_dir, cfg(), Arc::new(NoNotify)).expect("open applier");
        for (i, bytes) in proposals.iter().enumerate() {
            let entry = decode_entry(bytes).expect("decode");
            a.apply(&ApplyCommitted {
                index: i as u64 + 1,
                term: 1,
                entry: entry.into(),
            })
            .expect("apply");
        }
        a.durable_point().expect("durable");
        drop(a);
        let last = store
            .read(|r| r.partition(1u64))
            .expect("read")
            .expect("partition p0 exists");
        assert_eq!(
            last.last_offset, 3,
            "four single-message pushes chained to a gapless offset 3"
        );
        store.close();
    }
    let _ = std::fs::remove_dir_all(&apply_dir);

    fx.close().await;
}

/// A command that arrives while no leader is known waits for the election:
/// this node may win it, and plans it then. A node that wins a STANDBY's
/// election plans the link's entries and nothing else, so what waited is
/// answered as any client command is on a standby, and is never planned.
///
/// It used to be planned, by the cycle a link cycle launches early
/// (`RunState::can_prefetch` did not look at the link): the standby then held
/// an entry of its own, stamped with its own clock, that its source never
/// logged. Every node refused the next entry it replayed (I5: its clock was
/// behind) and stopped for good, 67 s before anyone asked for a promotion
/// (Jepsen `fo-crash-lz-kill` and `fo-repro-primaries-1`, 2026-10-08: the
/// standby's leader died, its clients kept retrying, another node won).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_command_that_waited_out_an_election_is_refused_by_the_standby_that_wins() {
    let dir = scratch("standby-queued");
    let store = Arc::new(HeedStore::open(&dir.join("store"), &store_opts()).expect("store"));
    let fake = Arc::new(FakeReplicator::new(1));
    // No leader known: an election.
    fake.step_down(None);
    let (link, link_rx) = tokio::sync::mpsc::channel(8);
    let (tx, handle) = Batcher::new(store.clone(), fake.clone(), small_pipeline(4, 1_000))
        .with_link(link_rx, Some(LinkBoot::empty("test://source")))
        .spawn();

    // A client's push arrives and waits for the election's outcome.
    let (sub, mut rx) = Submission::new(push(1, "q", "p0", &["a"]));
    tx.send(sub).await.expect("send");
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        rx.try_recv().is_err(),
        "the push waits while no leader is known"
    );

    // This node wins, and the cluster it leads is a standby.
    fake.set_role(Role::Leader { term: 2 });
    let reply = tokio::time::timeout(Duration::from_secs(5), &mut rx)
        .await
        .expect("the push is answered once the node leads")
        .expect("reply");
    match reply {
        Reply::Refused(r) => {
            assert_eq!(r.code, crate::rsm::link::STANDBY_CODE, "{r:?}");
            assert!(r.retryable, "{r:?}");
        }
        other => panic!("a standby planned or kept a client's push: {other:?}"),
    }

    // What the standby logged is the entry that makes it one: nothing of the
    // client's, then or a moment later.
    tokio::time::sleep(Duration::from_millis(200)).await;
    let proposals = fake.proposals();
    assert!(!proposals.is_empty(), "the standby entry was logged");
    for bytes in &proposals {
        let entry = decode_entry(bytes).expect("decode");
        assert!(
            !entry
                .effects
                .iter()
                .any(|e| matches!(e, Effect::Append { .. })),
            "a standby logged a client's push: {entry:?}"
        );
    }

    drop(tx);
    drop(link);
    let _ = handle.await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// I6: a retry with the same request id returns the recorded outcome and plans
/// nothing (here across cycles via the in-flight overlay, §5.4).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_request_id_replay_returns_the_recorded_outcome_and_plans_nothing() {
    let fx = FakeFixture::open("replay", small_pipeline(4, 5_000));
    fx.fake.set_default(Step::Now);

    let first = submit(&fx.tx, push(7, "q", "p0", &["a"])).await;
    let (_pid, offset0) = push_created(&first);
    assert_eq!(offset0, 0);
    assert_eq!(fx.fake.proposal_count(), 1);

    // The SAME request id (a forwarding retry): it is found in the entry still
    // in flight and answered from its outcome; nothing new is proposed.
    let replay = submit(&fx.tx, push(7, "q", "p0", &["a"])).await;
    let (_pid, offset1) = push_created(&replay);
    assert_eq!(offset1, 0, "the replay returns the original offset");
    assert_eq!(
        fx.fake.proposal_count(),
        1,
        "the replay planned and proposed nothing"
    );

    fx.close().await;
}

/// An entry is made with room for every command that waits, and keeps only what
/// it uses: here one of a thousand is logged, and the others are sent-again
/// copies of it. A leader has an entry in memory until every node has it, and
/// the raft log's cache does not count empty room against its cap. Until
/// 2026-12-25 each entry kept it: 3.5 MB while 4,096 commands waited, however
/// few of them it carried.
#[test]
fn an_entry_keeps_no_room_for_the_commands_it_does_not_carry() {
    let dir = scratch("room");
    let store = Arc::new(HeedStore::open(&dir.join("store"), &store_opts()).expect("store"));
    for threads in [1, 4] {
        let batch = vec![push(7, "q", "p0", &["a"]); 1_000];
        let out = plan_cycle_blocking(
            &store,
            &Arc::new(DedupFront::disabled()),
            &mut PlannerState::default(),
            KeepCfg {
                epoch: 0,
                verify: true,
                reset_every: 0,
            },
            threads,
            None,
            Vec::new(),
            batch,
            PlanConfig::default(),
            1_700_000_000_000_000,
            None,
            None,
            None,
            None,
            None,
        );
        let entry = out.expect("a cycle").entry.expect("an entry");
        assert_eq!(entry.commands.len(), 1, "{threads} planning threads");
        let room = (entry.commands.capacity(), entry.effects.capacity());
        let used = (entry.commands.len(), entry.effects.len());
        assert_eq!(room, used, "{threads} planning threads");
    }
    drop(store);
    let _ = std::fs::remove_dir_all(&dir);
}

/// §10.1: the driver proposes a `RequestIdsExpire` step on its own cadence,
/// with no client command behind it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_driver_proposes_a_request_id_expiry_step_on_its_cadence() {
    let cfg = BatcherConfig {
        pipeline: 4,
        request_expire_every_ms: 25,
        ..BatcherConfig::default()
    };
    let fx = FakeFixture::open("expire", cfg);
    fx.fake.set_default(Step::Now);

    // No commands are sent: wait for the cadence to fire.
    let end = Instant::now() + Duration::from_secs(2);
    while fx.fake.proposal_count() == 0 && Instant::now() < end {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(
        fx.fake.proposal_count() >= 1,
        "the expiry step was proposed with no client command"
    );

    // The proposed entry carries exactly one RequestIdsExpire effect.
    let first = fx.fake.proposals().remove(0);
    let entry = decode_entry(&first).expect("decode");
    assert_eq!(entry.effects.len(), 1);
    assert!(
        matches!(
            entry.effects[0],
            crate::rsm::effect::Effect::RequestIdsExpire { .. }
        ),
        "the step is a RequestIdsExpire, got {:?}",
        entry.effects[0]
    );

    fx.close().await;
}

// ---------------------------------------------------------------------------
// The real path: LocalReplicator + the apply thread
// ---------------------------------------------------------------------------

fn open_repl(dir: &Path, store: Arc<HeedStore>) -> LocalReplicator<HeedStore> {
    LocalReplicator::open(
        store,
        OpenConfig {
            node_id: 1,
            data_dir: dir.to_path_buf(),
            qopts: QLogOptions::testing_durable(8 << 10, Fsync::Data),
            apply_cfg: cfg(),
            apply_channel_capacity: 64,
            replay_deadline: Duration::from_secs(30),
        },
        Arc::new(NoWaker),
        Arc::new(SystemClock),
    )
    .expect("open replicator")
}

/// Read the replicated digest of a store, then close it (heed refuses a second
/// open in one process).
fn digest_and_close(store: Arc<HeedStore>) -> apply::StateDigest {
    let store = Arc::try_unwrap(store).unwrap_or_else(|_| panic!("store still shared"));
    let d = store
        .read(|r| Ok(state_digest(r).expect("digest")))
        .expect("read");
    store.close();
    d
}

/// The request-id expiry keeps up with a backlog. One step retires at most
/// `REQUEST_EXPIRE_LIMIT` outcomes, and it used to run once per tick: at
/// ~5,900 commands/s against ~410 retired/s the table grew without bound
/// (measured 2026-09-23). A step that finds a full limit's worth past the
/// cutoff now runs again in the next cycle, so a backlog of 2.5 limits clears
/// after ONE tick, before the next.
///
/// Two drivers run over the one store, one after the other. The first never
/// ticks: it only logs the backlog, and takes the time the machine needs. The
/// second is the driver under test, started once the store holds every
/// outcome, so its tick clock starts with the backlog whole. One driver doing
/// both raced its own first tick, which the pushes had to beat: on a loaded
/// runner they took 3.5 s of a 3 s tick.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_request_id_expiry_backlog_clears_after_one_tick() {
    let dir = scratch("expire-backlog");
    let store = Arc::new(HeedStore::open(&dir.join("store"), &store_opts()).expect("store"));
    let repl = Arc::new(open_repl(&dir, store.clone()));
    let tick = Duration::from_secs(3);
    let bcfg = BatcherConfig {
        pipeline: 4,
        propose_ms: 5_000,
        // Every logged outcome is past the cutoff as soon as it is logged.
        request_id_window_s: 0,
        request_expire_every_ms: tick.as_millis() as u64,
        ..BatcherConfig::default()
    };

    // The backlog, logged by a driver whose expiry never ticks. Its pushes are
    // only the setup: on a starved disk one of them can wait past the usual
    // propose deadline, which would answer it `Retry`.
    let quiet = BatcherConfig {
        propose_ms: 60_000,
        request_expire_every_ms: 3_600_000,
        ..bcfg.clone()
    };
    let pushing = Instant::now();
    let (tx, handle) = Batcher::new(store.clone(), repl.clone(), quiet).spawn();
    let limit = apply::REQUEST_EXPIRE_LIMIT;
    let n = limit * 5 / 2;
    let mut replies = Vec::with_capacity(n);
    for i in 0..n {
        let txn = format!("m{i}");
        let (sub, rx) = Submission::new(push(10_000 + i as u64, "q", "p0", &[txn.as_str()]));
        tx.send(sub).await.expect("send command");
        replies.push(rx);
    }
    for rx in replies {
        let reply = rx.await.expect("await reply");
        let _ = done(&reply);
    }
    drop(tx);
    handle.await.expect("the first driver stops");
    settle(&store, repl.applied_index()).await;
    let logged = |store: &HeedStore| {
        store
            .read(|r| {
                let mut c = 0usize;
                r.scan_request_expiry(usize::MAX, &mut |_, _| {
                    c += 1;
                    true
                })?;
                Ok(c)
            })
            .expect("read")
    };
    let mut left = logged(&store);
    assert!(left >= n, "every push logged its outcome");
    println!("backlog: {n} outcomes logged in {:?}", pushing.elapsed());

    // The driver under test. It arms its tick as it starts, and a tick is
    // never early: the first comes a whole period after `armed` or later, the
    // second a whole period after the first.
    let armed = Instant::now();
    let (tx, handle) = Batcher::new(store.clone(), repl.clone(), bcfg).spawn();
    let second_tick = armed + tick * 2;

    // A count read before `second_tick` is therefore the work of one tick at
    // most, and there one step per tick would still hold n - limit = 1.5
    // limits. Nothing moves before the first tick.
    tokio::time::sleep(tick).await;
    loop {
        let count = logged(&store);
        let read = Instant::now();
        assert!(
            read < second_tick,
            "{left} outcomes left before the second tick: the expiry did not keep up"
        );
        left = count;
        if left < limit {
            println!(
                "backlog: {left} outcomes left {:?} after the first tick",
                read.saturating_duration_since(armed + tick)
            );
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    drop(tx);
    let _ = handle.await;
    drop(repl);
    let _ = std::fs::remove_dir_all(&dir);
}

/// The look between two ticks does not feed itself. An expiry step is an
/// entry, and its own minted id is an outcome that leaves the window later:
/// asked for as soon as ONE outcome had left, a step bought the next one for
/// good, and an idle staging cluster with 5 commands a second wrote 37 entries
/// a second (2026-10-13). The look waits for `REQUEST_EXPIRE_FAST_MIN`
/// outcomes: a handful stay for the tick, and the driver is quiet again after
/// the step that many bring.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn the_expiry_look_between_ticks_does_not_feed_itself() {
    let dir = scratch("expire-look");
    let store = Arc::new(HeedStore::open(&dir.join("store"), &store_opts()).expect("store"));
    let repl = Arc::new(open_repl(&dir, store.clone()));
    let bcfg = BatcherConfig {
        pipeline: 4,
        propose_ms: 60_000,
        // Every logged outcome is past the cutoff as soon as it is logged, and
        // the tick never comes: only the look can ask for a step.
        request_id_window_s: 0,
        request_expire_every_ms: 3_600_000,
        request_expire_fast_ms: 5,
        ..BatcherConfig::default()
    };
    let (tx, handle) = Batcher::new(store.clone(), repl.clone(), bcfg).spawn();
    let logged = |store: &HeedStore| {
        store
            .read(|r| {
                let mut c = 0usize;
                r.scan_request_expiry(usize::MAX, &mut |_, _| {
                    c += 1;
                    true
                })?;
                Ok(c)
            })
            .expect("read")
    };
    let min = batcher::REQUEST_EXPIRE_FAST_MIN;
    let sixty_looks = Duration::from_millis(300);

    // A handful of outcomes, all past the window: no look asks for a step.
    let few = 8;
    for i in 0..few {
        let txn = format!("f{i}");
        let reply = submit(&tx, push(20_000 + i as u64, "q", "p0", &[txn.as_str()])).await;
        let _ = done(&reply);
    }
    settle(&store, repl.applied_index()).await;
    let (index, count) = (repl.applied_index(), logged(&store));
    assert!(count >= few, "every push logged its outcome");
    tokio::time::sleep(sixty_looks).await;
    assert_eq!(
        (repl.applied_index(), logged(&store)),
        (index, count),
        "a step ran for fewer than {min} outcomes"
    );

    // Enough of them: the look asks for the step, without a tick.
    let mut replies = Vec::with_capacity(min);
    for i in 0..min {
        let txn = format!("m{i}");
        let (sub, rx) = Submission::new(push(30_000 + i as u64, "q", "p0", &[txn.as_str()]));
        tx.send(sub).await.expect("send command");
        replies.push(rx);
    }
    for rx in replies {
        let reply = rx.await.expect("await reply");
        let _ = done(&reply);
    }
    let end = Instant::now() + Duration::from_secs(10);
    while logged(&store) >= min {
        assert!(
            Instant::now() < end,
            "{min} outcomes past the window and no step"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    // Steps asked for while the first was in flight land first: a pipeline's
    // worth at most, one write of the log after the other. On a busy disk such
    // a write can take more than 100 ms, so it has to be quiet for a second.
    let mut index = repl.applied_index();
    let end = Instant::now() + Duration::from_secs(20);
    loop {
        tokio::time::sleep(Duration::from_secs(1)).await;
        let now = repl.applied_index();
        if now == index || Instant::now() >= end {
            break;
        }
        index = now;
    }

    // And a step's own outcome, past the window too, buys no other.
    settle(&store, repl.applied_index()).await;
    let (index, count) = (repl.applied_index(), logged(&store));
    assert!(count >= 1, "the step logged its own outcome");
    tokio::time::sleep(sixty_looks).await;
    assert_eq!(
        (repl.applied_index(), logged(&store)),
        (index, count),
        "a step's own outcome bought another step"
    );

    drop(tx);
    let _ = handle.await;
    drop(repl);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn end_to_end_push_and_checkpoint_then_restart_and_recover() {
    let dir = scratch("e2e");

    let (digest1, applied1) = {
        let store = Arc::new(HeedStore::open(&dir.join("store"), &store_opts()).expect("store"));
        let repl = Arc::new(open_repl(&dir, store.clone()));
        let batcher = Batcher::new(store.clone(), repl.clone(), small_pipeline(4, 5_000));
        let (tx, handle) = batcher.spawn();

        // Push three messages.
        let p = submit(&tx, push(1, "q", "p0", &["a", "b", "c"])).await;
        let (pid, first_offset) = push_created(&p);
        assert_eq!(first_offset, 0, "gapless from 0");

        // The consumption engine checkpoints a group that consumed all three.
        let acked = submit(&tx, checkpoint(2, "g", &[(pid, 2)])).await;
        let at = done(&acked).1.expect("the checkpoint was logged");
        settle(&store, at).await;
        let cursor = store.read(|r| r.cursor(pid, "g")).expect("read");
        assert_eq!(
            cursor.map(|c| c.committed),
            Some(2),
            "the checkpointed cursor is committed and applied"
        );

        // Drain the driver, then reclaim the replicator and shut it down.
        drop(tx);
        handle.await.expect("driver join");
        let repl = sole_replicator(repl).await;
        let applied1 = repl.applied_index();
        let (_stats, store2) = repl.shutdown().expect("shutdown");
        drop(store); // the test's clone, so the returned Arc is sole
        (digest_and_close(store2), applied1)
    };

    // Run 2: reopen the SAME data directory and recover.
    {
        let store = Arc::new(HeedStore::open(&dir.join("store"), &store_opts()).expect("reopen"));
        let repl = open_repl(&dir, store.clone());
        assert_eq!(
            repl.applied_index(),
            applied1,
            "recovery reopened at the same applied index"
        );
        let (_s, store2) = repl.shutdown().expect("shutdown");
        drop(store);
        let digest2 = digest_and_close(store2);
        assert_eq!(
            digest2.whole,
            digest1.whole,
            "the recovered state matches, first difference at {:?}",
            digest2.first_difference(&digest1),
        );
    }

    let _ = std::fs::remove_dir_all(&dir);
}

// ---------------------------------------------------------------------------
// Throughput smoke: four in flight vs one (laptop, §0.3 — not a quotable number)
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "laptop throughput smoke; the numbers to quote come from the VM (§0.3)"]
async fn throughput_four_in_flight_vs_one() {
    async fn run(pipeline: usize, n: u64) -> (f64, u128) {
        let dir = scratch(&format!("smoke-p{pipeline}"));
        let store = Arc::new(HeedStore::open(&dir.join("store"), &store_opts()).expect("store"));
        let repl = Arc::new(open_repl(&dir, store.clone()));
        let cfg = BatcherConfig {
            pipeline,
            batch_max_cmds: 1,
            request_expire_every_ms: 3_600_000,
            ..BatcherConfig::default()
        };
        let batcher = Batcher::new(store.clone(), repl.clone(), cfg);
        let (tx, handle) = batcher.spawn();

        let started = Instant::now();
        // Submit everything, then await every reply, so several proposes are in
        // flight at once when the pipeline allows it.
        let mut rxs = Vec::with_capacity(n as usize);
        for i in 0..n {
            let (sub, rx) = Submission::new(push(1000 + i, "q", "p0", &[&format!("t{i}")]));
            tx.send(sub).await.expect("send");
            rxs.push(rx);
        }
        let mut lat: Vec<u128> = Vec::with_capacity(n as usize);
        for rx in rxs {
            let t = Instant::now();
            let reply = rx.await.expect("reply");
            // WP-1.11 F-1: a reorder under the pipeline poisons the node (I5),
            // and every later reply comes back `Retry`. Assert `Done` so a
            // poison FAILS this smoke instead of passing silently.
            assert!(
                matches!(reply, Reply::Done { .. }),
                "pipeline={pipeline}: every reply must be Done (a poison/Retry means I5 \
                 was violated, WP-1.11 F-1), got {reply:?}"
            );
            lat.push(t.elapsed().as_micros());
        }
        let elapsed = started.elapsed();
        let eps = n as f64 / elapsed.as_secs_f64();

        drop(tx);
        handle.await.expect("join");
        let repl = Arc::try_unwrap(repl).unwrap_or_else(|_| panic!("shared"));
        let (_s, store2) = repl.shutdown().expect("shutdown");
        drop(store);
        drop(store2);
        let _ = std::fs::remove_dir_all(&dir);

        lat.sort_unstable();
        let p50 = lat[lat.len() / 2];
        (eps, p50)
    }

    const N: u64 = 400;
    let (eps1, p50_1) = run(1, N).await;
    let (eps4, p50_4) = run(4, N).await;
    eprintln!(
        "throughput smoke (laptop, N={N}): 1-in-flight {eps1:.0} entries/s p50 {p50_1} µs; \
         4-in-flight {eps4:.0} entries/s p50 {p50_4} µs"
    );
}

// ---------------------------------------------------------------------------
// WP-1.11 F-1 regression: the log index must follow plan order (I5)
// ---------------------------------------------------------------------------

/// The submission-order contract (§7.1, I5). The batcher stamps `now_us`
/// monotone in plan order; whatever order the entries reach the replicator's
/// `propose` — and thus the order the log assigns their index — must be that
/// same plan order, or apply sees `now_us` go backwards with the index and
/// refuses (WP-1.11 F-1).
///
/// This drives a real (frozen) store and a [`FakeReplicator`] whose `propose`
/// records each entry's bytes in submission order (`proposals()`), with a small
/// commit delay so the pipeline actually holds several in flight at once. The
/// fix submits proposes inline on the one driver task, in plan order, so the
/// recorded order is strictly increasing in `now_us`.
///
/// HONEST SCOPE: this is a deterministic PASS of the fix, NOT a repro of the old
/// bug. Before the fix — one `tokio::spawn` per propose — the recorded order
/// COULD diverge under a multi-worker runtime, but that reorder is a pure
/// scheduler race that does not reproduce on a laptop (verified: this test and
/// the real-log one below stay green on the reverted spawn form over 250+ runs).
/// The DETERMINISTIC guard that fails on the old form is
/// [`every_propose_submits_on_the_one_driver_task_in_plan_order`], which
/// witnesses the task the submission runs on rather than racing for a reorder.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_batcher_submits_proposes_to_the_replicator_in_plan_order() {
    const N: u64 = 64;
    let fx = FakeFixture::open("plan-order", small_pipeline(4, 5_000));
    // A slow-but-healthy commit, so up to `pipeline` proposes are in flight
    // together and their submissions can race if they are spawned.
    fx.fake.set_default(Step::After(Duration::from_millis(3)));

    // Submit everything before awaiting, so several proposes are live at once.
    let mut rxs = Vec::with_capacity(N as usize);
    for i in 0..N {
        let (sub, rx) = Submission::new(push(1_000 + i, "q", "p0", &[&format!("t{i}")]));
        fx.tx.send(sub).await.expect("send");
        rxs.push(rx);
    }
    for rx in rxs {
        let reply = rx.await.expect("reply");
        assert!(
            matches!(reply, Reply::Done { .. }),
            "every push must commit (a Retry would mean the node poisoned), got {reply:?}"
        );
    }

    // The order the entries reached the replicator == the order their `now_us`
    // was stamped: strictly increasing.
    let proposals = fx.fake.proposals();
    assert_eq!(proposals.len(), N as usize, "one entry per push");
    let mut last = i64::MIN;
    for (k, bytes) in proposals.iter().enumerate() {
        let entry = decode_entry(bytes).expect("decode proposed entry");
        assert!(
            entry.now_us > last,
            "submission {k}: now_us {} is not above the previous {last} — the log index \
             diverged from plan order (WP-1.11 F-1, I5)",
            entry.now_us,
        );
        last = entry.now_us;
    }

    fx.close().await;
}

/// The same property end to end, over the REAL `LocalReplicator` and WP-1.4's
/// apply thread at the ratified pipeline depth (D4). Under concurrent load the
/// apply I5 gate is live: a reorder poisons the node and every later reply is
/// `Retry`. Asserting every reply `Done`, that the node never stopped, and that
/// it applied every entry proves the message path is I5-correct at
/// `QUEEN_RAFT_PIPELINE=4` (the config the O14 comparison assumes).
///
/// HONEST SCOPE: this is a positive test of the fixed path, NOT the CI guard
/// that discriminates the bug. It stays green on the reverted spawn form too
/// (the F-1 reorder is a scheduler race that does not reproduce on a laptop —
/// verified over 40 runs on the old form), so on its own it could not have
/// caught F-1. The deterministic guard is
/// [`every_propose_submits_on_the_one_driver_task_in_plan_order`]; this test's
/// job is to exercise the real log + apply gate at pipeline=4 and confirm the
/// gate turns any residual reorder into a loud poison, never silent corruption.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pipeline_four_over_the_real_log_stays_i5_correct_under_load() {
    const N: u64 = 1_500;
    let dir = scratch("i5-load");
    let store = Arc::new(HeedStore::open(&dir.join("store"), &store_opts()).expect("store"));
    let repl = Arc::new(open_repl(&dir, store.clone()));
    let cfg = BatcherConfig {
        pipeline: 4,
        batch_max_cmds: 1, // one command per cycle == one entry per propose: the
        // most distinct in-flight proposes, the worst case for a reorder.
        request_expire_every_ms: 3_600_000,
        ..BatcherConfig::default()
    };
    let batcher = Batcher::new(store.clone(), repl.clone(), cfg);
    let (tx, handle) = batcher.spawn();

    // Spread across a few partitions so pushes really run concurrently through
    // the planner, not all serialised on one partition's ring.
    let mut rxs = Vec::with_capacity(N as usize);
    for i in 0..N {
        let part = format!("p{}", i % 8);
        let (sub, rx) = Submission::new(push(10_000 + i, "q", &part, &[&format!("t{i}")]));
        tx.send(sub).await.expect("send");
        rxs.push(rx);
    }
    for (i, rx) in rxs.into_iter().enumerate() {
        let reply = rx.await.expect("reply");
        assert!(
            matches!(reply, Reply::Done { .. }),
            "push {i}: every reply must be Done at pipeline=4; a Retry means the apply \
             I5 gate refused a reordered log and the node poisoned (WP-1.11 F-1), got {reply:?}"
        );
    }

    // The node is still a leader (never poisoned) and applied every entry.
    assert!(
        repl.role().is_leader(),
        "the node must still be leader; a poison would have stopped it"
    );
    assert!(
        repl.applied_index() >= N,
        "every entry applied (I5 held for all {N}); applied_index={}",
        repl.applied_index()
    );

    drop(tx);
    handle.await.expect("driver join");
    let repl = sole_replicator(repl).await;
    let (_stats, store2) = repl.shutdown().expect("shutdown");
    drop(store);
    drop(store2);
    let _ = std::fs::remove_dir_all(&dir);
}

// ---------------------------------------------------------------------------
// WP-1.11 F-1 deterministic guard: the submission runs on the ONE driver task
// ---------------------------------------------------------------------------

/// One recorded `propose` submission: the tokio task it ran on, the entry's
/// `now_us` stamp, and the log index it was assigned — everything the
/// first-poll synchronous prefix produces (§7.1, mod.rs `propose` contract).
#[derive(Clone, Copy, Debug)]
struct SubmitWitness {
    task: Option<tokio::task::Id>,
    now_us: i64,
    index: u64,
}

/// A [`Replicator`] whose `propose` does its whole submission — record the
/// driver task, read the stamp, assign the index — in the first-poll
/// synchronous prefix (before its only `.await`), exactly where
/// [`LocalReplicator`] sends on its writer channel. It then commits after a
/// small delay so up to `pipeline` proposes are in flight together.
///
/// This is the DETERMINISTIC witness of the WP-1.11 F-1 fix, and it needs no
/// scheduler race. The fix drives every propose's first poll INLINE on the one
/// driver task (`RunState::propose`), so every submission runs on THAT task —
/// `task` is identical across all of them. The old spawn-per-propose form ran
/// each `repl.propose()` on its own freshly-spawned task, so the submissions
/// would carry N DISTINCT task ids. Asserting one id therefore fails on the old
/// form and passes on the fix, on any machine (the fake-number reorder the pure
/// race would need does not reproduce on a laptop; the task identity does).
struct TaskWitnessReplicator {
    role_rx: watch::Receiver<Role>,
    // Kept so the watch channel stays open for the batcher's `watch_role`.
    _role_tx: watch::Sender<Role>,
    next_index: AtomicU64,
    applied: AtomicU64,
    submissions: std::sync::Mutex<Vec<SubmitWitness>>,
}

impl TaskWitnessReplicator {
    fn new() -> TaskWitnessReplicator {
        let (tx, rx) = watch::channel(Role::Leader { term: 1 });
        TaskWitnessReplicator {
            role_rx: rx,
            _role_tx: tx,
            next_index: AtomicU64::new(1),
            applied: AtomicU64::new(0),
            submissions: std::sync::Mutex::new(Vec::new()),
        }
    }

    fn submissions(&self) -> Vec<SubmitWitness> {
        self.submissions.lock().expect("witness").clone()
    }
}

#[async_trait]
impl Replicator for TaskWitnessReplicator {
    async fn propose(&self, entry: Bytes, deadline: Instant) -> Result<AppliedAt, ProposeError> {
        // --- submission: the first-poll synchronous prefix (before any .await) ---
        let task = tokio::task::try_id();
        let now_us = decode_entry(&entry).expect("decode proposed entry").now_us;
        let index = self.next_index.fetch_add(1, Ordering::AcqRel);
        self.submissions
            .lock()
            .expect("witness")
            .push(SubmitWitness {
                task,
                now_us,
                index,
            });
        // --- the only suspension: a slow-but-healthy commit ---
        let until = Instant::now() + Duration::from_millis(3);
        tokio::time::sleep_until(tokio::time::Instant::from_std(until.min(deadline))).await;
        self.applied.fetch_max(index, Ordering::AcqRel);
        Ok(AppliedAt { index, term: 1 })
    }

    fn log_end(&self) -> oneshot::Receiver<AppliedAt> {
        crate::rsm::replicator::known_end(self.next_index.load(Ordering::Acquire) - 1, 1)
    }

    fn role(&self) -> Role {
        *self.role_rx.borrow()
    }

    fn watch_role(&self) -> watch::Receiver<Role> {
        self.role_rx.clone()
    }

    async fn read_barrier(&self, _deadline: Instant) -> Result<u64, ProposeError> {
        Ok(self.applied.load(Ordering::Acquire))
    }

    fn applied_index(&self) -> u64 {
        self.applied.load(Ordering::Acquire)
    }

    async fn transfer_leadership(
        &self,
        _to: Option<NodeId>,
        _deadline: Instant,
    ) -> Result<(), ReplError> {
        Ok(())
    }

    async fn membership(&self) -> Membership {
        Membership::single(1)
    }

    async fn change_membership(
        &self,
        _change: MembershipChange,
        _deadline: Instant,
    ) -> Result<(), ReplError> {
        Err(ReplError::Unsupported("task-witness replicator".into()))
    }

    fn metrics(&self) -> ReplMetrics {
        ReplMetrics {
            term: 1,
            leader: Some(1),
            is_leader: true,
            last_log_index: self.applied.load(Ordering::Acquire),
            committed_index: self.applied.load(Ordering::Acquire),
            applied_index: self.applied.load(Ordering::Acquire),
            durable_index: self.applied.load(Ordering::Acquire),
            inflight: 0,
            proposals: self.submissions.lock().expect("witness").len() as u64,
            log_files: 1,
            log_bytes: 0,
        }
    }
}

/// WP-1.11 F-1, the deterministic regression guard the reviewer required. The
/// fix's guarantee is that the log submission of every entry runs INLINE on the
/// one driver task, in plan order (`RunState::propose` drives the first poll
/// itself, §7.1 Threads). The old `tokio::spawn(repl.propose(..))` form ran
/// each submission on its own task, which let the writer assign the log index
/// out of `now_us` order and poison apply (I5) under load.
///
/// A pure fake-number reorder cannot be forced on a laptop (the reviewers and
/// this WP both confirmed it: 250+ runs of the ordering tests never reordered
/// on the old form). This test instead witnesses the STRUCTURAL property the
/// fix establishes and the old form violated — the task the submission runs on:
///
/// * every submission ran on ONE task (the driver) — false on the spawn form,
///   where each runs on a distinct spawned task;
/// * the submissions are in plan order, strictly increasing in `now_us` and in
///   the index the replicator assigned.
///
/// It is deterministic: no sleep-race, no scheduler dependence.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_propose_submits_on_the_one_driver_task_in_plan_order() {
    const N: u64 = 64;
    let dir = scratch("task-witness");
    let store = Arc::new(HeedStore::open(&dir.join("store"), &store_opts()).expect("store"));
    let repl = Arc::new(TaskWitnessReplicator::new());
    let batcher = Batcher::new(store.clone(), repl.clone(), small_pipeline(4, 5_000));
    let (tx, handle) = batcher.spawn();

    // Submit everything before awaiting, so up to `pipeline` proposes are live
    // at once: on the old spawn form these would be N separate tasks.
    let mut rxs = Vec::with_capacity(N as usize);
    for i in 0..N {
        let (sub, rx) = Submission::new(push(2_000 + i, "q", "p0", &[&format!("t{i}")]));
        tx.send(sub).await.expect("send");
        rxs.push(rx);
    }
    for rx in rxs {
        let reply = rx.await.expect("reply");
        assert!(
            matches!(reply, Reply::Done { .. }),
            "every push must commit, got {reply:?}"
        );
    }

    let subs = repl.submissions();
    assert_eq!(subs.len(), N as usize, "one submission per push");

    // (1) Every submission ran on the SAME tokio task — the one driver task.
    // The old spawn-per-propose form fails here: N distinct spawned tasks.
    let first_task = subs[0].task;
    assert!(
        first_task.is_some(),
        "the submission ran inside a tokio task"
    );
    let distinct = subs
        .iter()
        .map(|s| s.task)
        .collect::<std::collections::HashSet<_>>();
    assert_eq!(
        distinct.len(),
        1,
        "every propose must submit on the ONE driver task (WP-1.11 F-1: the fix \
         drives the first poll inline; the old form spawned each propose on its \
         own task). Saw {} distinct submission tasks across {N} proposes.",
        distinct.len(),
    );

    // (2) Submission order == plan order: strictly increasing now_us AND index.
    let mut last_now = i64::MIN;
    let mut last_index = 0u64;
    for (k, s) in subs.iter().enumerate() {
        assert!(
            s.now_us > last_now,
            "submission {k}: now_us {} not above previous {last_now} (I5)",
            s.now_us
        );
        assert!(
            s.index > last_index,
            "submission {k}: index {} not above previous {last_index}",
            s.index
        );
        last_now = s.now_us;
        last_index = s.index;
    }

    drop(tx);
    handle.await.expect("driver join");
    let _ = std::fs::remove_dir_all(&dir);
}

// ---------------------------------------------------------------------------
// PERF-K / I3: the pipeline bounds UNAPPLIED entries at `pipeline`
// ---------------------------------------------------------------------------
//
// D4/I3 (PLAN_RAFT.md:319): "At most QUEEN_RAFT_PIPELINE (4) entries in flight
// on the leader ... queen_raft_inflight ≤ 4." An entry leaves the pipeline only
// when it APPLIES locally (or leadership is lost); a commit does NOT free a
// propose slot. `queen_raft_inflight` is `last_log_index - applied_index`, so a
// propose-ahead that let committed-but-unapplied entries pile up past `pipeline`
// breaks the invariant. PERF-K's `continuous` shape did exactly that (it freed a
// propose slot at COMMIT and proposed ahead to a `max_inflight` cap of unapplied
// entries); the round-4 refutation showed that violated the ratified I3 bound
// (and its own A/B showed it a regression), so the shape was removed. This guard
// fails if any such commit-frees-the-slot propose-ahead is reintroduced.
//
// The `FakeReplicator` commits an entry the instant it is appended and applies
// it only after the scripted delay, so `Step::After(long)` is exactly "commit
// is instant, apply is stalled": if the batcher freed a slot at commit it would
// propose far past `pipeline`; bound to APPLY it holds at `pipeline`.

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_pipeline_holds_at_pipeline_unapplied_entries_when_apply_stalls() {
    const PIPELINE: usize = 2;
    let cfg = BatcherConfig {
        pipeline: PIPELINE,
        batch_max_cmds: 1,
        request_expire_every_ms: 3_600_000,
        ..BatcherConfig::default()
    };
    let fx = FakeFixture::open("i3-pipeline-bound", cfg);
    // Commit is instant (append); apply is stalled well past the observation
    // window, so nothing frees a slot by APPLYING during the measurement.
    fx.fake.set_default(Step::After(Duration::from_millis(400)));

    // Submit many more than `pipeline` without awaiting.
    let mut rxs = Vec::with_capacity(12);
    for i in 0..12u64 {
        let (sub, rx) = Submission::new(push(2000 + i, "q", &format!("p{i}"), &[&format!("t{i}")]));
        fx.tx.send(sub).await.expect("send");
        rxs.push(rx);
    }
    // Let the driver drain the queue and propose as far as I3 allows.
    tokio::time::sleep(Duration::from_millis(40)).await;
    let proposed = fx.fake.proposal_count();

    assert_eq!(
        proposed, PIPELINE as u64,
        "I3: at most `pipeline` UNAPPLIED entries in flight — a slot frees only on \
         apply (stalled here), never on commit (queen_raft_inflight ≤ pipeline). \
         A commit-frees-the-slot propose-ahead (the removed continuous shape) would \
         propose past `pipeline` here."
    );

    // Do not wait 400 ms per in-flight entry: abort the driver and clean up.
    fx.handle.abort();
    let _ = std::fs::remove_dir_all(&fx.dir);
}

// ---------------------------------------------------------------------------
// LANES (`QUEEN_LANES` > 1)
// ---------------------------------------------------------------------------

/// A real node whose batcher plans on `lanes` lanes.
struct LanesNode {
    tx: CommandTx,
    handle: tokio::task::JoinHandle<()>,
    repl: Arc<LocalReplicator<HeedStore>>,
    store: Arc<HeedStore>,
    dir: PathBuf,
    next: u64,
}

impl LanesNode {
    fn open(tag: &str, lanes: u64) -> LanesNode {
        let dir = scratch(tag);
        let store = Arc::new(HeedStore::open(&dir.join("store"), &store_opts()).expect("store"));
        let repl = Arc::new(open_repl(&dir, store.clone()));
        let cfg = BatcherConfig {
            planner_threads: lanes,
            ..small_pipeline(4, 5_000)
        };
        let (tx, handle) = Batcher::new(store.clone(), repl.clone(), cfg).spawn();
        LanesNode {
            tx,
            handle,
            repl,
            store,
            dir,
            next: 50_000,
        }
    }

    fn id(&mut self) -> u64 {
        self.next += 1;
        self.next
    }

    async fn push(&mut self, queue: &str, partition: &str, txn: &str) -> Reply {
        let id = self.id();
        let reply = submit(&self.tx, push(id, queue, partition, &[txn])).await;
        let _ = done(&reply);
        reply
    }

    async fn close(self) {
        drop(self.tx);
        let _ = self.handle.await;
        drop(self.repl);
        drop(self.store);
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// LANES: pushes that create their partition, many in one cycle, are planned
/// by the creation step: their partitions take dense ids from the cycle's base
/// (an entry whose creates are not dense would not validate), two pushes to one
/// new partition in the same batch share it, and a push to a partition an
/// entry in flight created goes to that partition's lane.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn lanes_pushes_that_create_partitions_in_one_cycle_take_dense_ids() {
    const LANES: u64 = 8;
    let node = LanesNode::open("lanes-create", LANES);
    let tx = node.tx.clone();
    // 24 new partitions, "p0" twice: submitted together, so the batcher drains
    // them into as few cycles as it can.
    let mut calls = Vec::new();
    for i in 0..24u64 {
        let tx = tx.clone();
        calls.push(tokio::spawn(async move {
            submit(
                &tx,
                push(60_000 + i, "fresh", &format!("p{i}"), &[&format!("t{i}")]),
            )
            .await
        }));
    }
    let tx2 = tx.clone();
    calls.push(tokio::spawn(async move {
        submit(&tx2, push(60_100, "fresh", "p0", &["t0-again"])).await
    }));
    let mut pids: std::collections::BTreeMap<String, u64> = std::collections::BTreeMap::new();
    for (i, call) in calls.into_iter().enumerate() {
        let reply = call.await.expect("join");
        let (pid, _) = push_created(&reply);
        let name = if i < 24 {
            format!("p{i}")
        } else {
            "p0".to_string()
        };
        let prev = pids.insert(name.clone(), pid);
        assert!(
            prev.is_none_or(|p| p == pid),
            "{name}: one partition, one pid ({prev:?} then {pid})"
        );
    }
    let mut all: Vec<u64> = pids.values().copied().collect();
    all.sort_unstable();
    all.dedup();
    assert_eq!(all.len(), 24, "24 partitions, 24 pids: {pids:?}");
    // The batcher stops when its last sender goes.
    drop(tx);
    node.close().await;
}

/// LANES: the consumption engine's checkpoints — cursor rows of one lane's
/// partitions, planned by that lane, and rows across lanes, planned by
/// control — commit and apply like any command, and a checkpoint naming a
/// partition that does not exist is refused, retryably.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn lanes_checkpoints_commit_their_cursor_rows_from_a_lane_and_from_control() {
    const LANES: u64 = 8;
    let mut node = LanesNode::open("lanes-checkpoint", LANES);
    let (pa, _) = push_created(&node.push("cq", "a", "a-0").await);
    let (pb, _) = push_created(&node.push("cq", "b", "b-0").await);
    assert_ne!(pa % LANES, pb % LANES, "two lanes");
    let one_lane = node.id();
    let reply = submit(&node.tx, checkpoint(one_lane, "g", &[(pa, 0)])).await;
    assert!(done(&reply).1.is_some(), "a one-lane checkpoint is logged");
    let across = node.id();
    let reply = submit(&node.tx, checkpoint(across, "g", &[(pa, 0), (pb, 0)])).await;
    let at = done(&reply).1.expect("a checkpoint across lanes is logged");
    let unknown = node.id();
    match submit(&node.tx, checkpoint(unknown, "g", &[(pb + 1_000, 0)])).await {
        Reply::Refused(r) => assert!(r.retryable, "a retryable refusal, got {r:?}"),
        other => panic!("a cursor row on no partition was {other:?}"),
    }
    settle(&node.store, at).await;
    let rows = node
        .store
        .read(|r| Ok((r.cursor(pa, "g")?, r.cursor(pb, "g")?)))
        .expect("read");
    assert_eq!(rows.0.map(|c| c.committed), Some(0));
    assert_eq!(rows.1.map(|c| c.committed), Some(0));
    node.close().await;
}

/// D20: the leader never proposes an entry above the committed cluster
/// version. A writer that did not consult `effect::cluster_allows` — here a
/// checkpoint carrying a released lease (catalogue version 3) on a cluster at
/// version 2 — has its commands refused, as an entry that cannot encode would,
/// and nothing reaches the log; the same row admitted to the version goes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_entry_above_the_cluster_version_is_refused_and_never_proposed() {
    use crate::rsm::effect::{CursorRow, ReleasedLease};
    use crate::rsm::store::rows::PartitionRow;
    use crate::rsm::store::{TypedWrites, Writes};

    // The single planner and the lanes read the version each.
    for lanes in [1, 8] {
        let dir = scratch("cluster-version");
        let store = Arc::new(HeedStore::open(&dir.join("store"), &store_opts()).expect("store"));
        {
            let mut w = store.write().expect("write");
            w.put_partition(7, &PartitionRow::new([7; 16], TENANT, "q", "p", 1))
                .expect("partition");
            w.set_meta_u32(crate::rsm::store::meta::CLUSTER_VERSION, 2)
                .expect("meta");
            w.commit().expect("commit");
        }
        let fake = Arc::new(FakeReplicator::new(1));
        let cfg = BatcherConfig {
            planner_threads: lanes,
            ..small_pipeline(4, 5_000)
        };
        let (tx, handle) = Batcher::new(store.clone(), fake.clone(), cfg).spawn();
        let row_set = |id: u64, row: CursorRow| {
            Command::Effects(EffectsCommand {
                request_id: rid(id),
                tenant: TENANT.to_string(),
                effects: vec![Effect::CursorSet {
                    pid: 7,
                    group: "g".to_string(),
                    row,
                }],
            })
        };
        let mut v3 = cursor_row(0);
        v3.released = Some(ReleasedLease {
            worker: "w1".into(),
            lo: 0,
            hi: 0,
        });
        match submit(&tx, row_set(1, v3.clone())).await {
            Reply::Refused(r) => assert_eq!(r.code, "entry_encode_failed", "{r:?}"),
            other => panic!("expected the entry refused, got {other:?}"),
        }
        assert_eq!(fake.proposal_count(), 0, "nothing reached the log");

        let mut admitted = v3;
        admitted.admit(2);
        assert_eq!(admitted.released, None);
        done(&submit(&tx, row_set(2, admitted)).await);
        let proposals = fake.proposals();
        assert_eq!(proposals.len(), 1);
        let entry = decode_entry(&proposals[0]).expect("decode");
        assert!(entry.kinds_version <= 2, "{}", entry.kinds_version);

        drop(tx);
        let _ = handle.await;
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// Traces on disk in a mixed cluster (`PLAN_TRACES_ON_DISK.md`): while a
/// member reads only catalogue version 3, the cluster version stays 3 and a
/// `TraceRecord` (version 4) is never proposed — its command is refused, and
/// the version-1 `TraceAppend` goes as before. Once the cluster version is 4
/// the record goes too, and so does the bounded trim. A trace whose key would
/// pass the store's limit is refused by the planner either way, as a client
/// error, instead of reaching apply as `KeyTooLong`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_trace_record_waits_for_cluster_version_four() {
    use crate::rsm::effect::TraceEvent;
    use crate::rsm::store::{TypedWrites, Writes};

    let dir = scratch("trace-version");
    let store = Arc::new(HeedStore::open(&dir.join("store"), &store_opts()).expect("store"));
    let fake = Arc::new(FakeReplicator::new(1));
    let (tx, handle) = Batcher::new(store.clone(), fake.clone(), small_pipeline(4, 5_000)).spawn();
    let event = |txn: &str| TraceEvent {
        trace_id: [9; 16],
        tenant: TENANT.into(),
        pid: None,
        message_id: None,
        txn: txn.into(),
        consumer_group: None,
        event_type: "info".into(),
        data: b"{}".to_vec(),
        worker: None,
        names: vec!["n".into()],
        created_at_us: 1,
    };
    let effects = |id: u64, effects: Vec<Effect>| {
        Command::Effects(EffectsCommand {
            request_id: rid(id),
            tenant: TENANT.to_string(),
            effects,
        })
    };

    // The baseline (3): the record is refused, nothing reaches the log; the
    // old kind goes.
    match submit(
        &tx,
        effects(1, vec![Effect::TraceRecord { event: event("a") }]),
    )
    .await
    {
        Reply::Refused(r) => assert_eq!(r.code, "entry_encode_failed", "{r:?}"),
        other => panic!("expected the entry refused, got {other:?}"),
    }
    assert_eq!(fake.proposal_count(), 0, "nothing reached the log");
    done(
        &submit(
            &tx,
            effects(2, vec![Effect::TraceAppend { event: event("a") }]),
        )
        .await,
    );
    assert_eq!(fake.proposal_count(), 1);
    // Too long a key: a client refusal from the planner, for either kind.
    let long = "x".repeat(600);
    for (id, e) in [
        (
            3,
            Effect::TraceAppend {
                event: event(&long),
            },
        ),
        (
            4,
            Effect::TraceRecord {
                event: event(&long),
            },
        ),
    ] {
        match submit(&tx, effects(id, vec![e])).await {
            Reply::Refused(r) => {
                assert_eq!(r.code, "name_too_long", "{r:?}");
                assert!(!r.retryable);
            }
            other => panic!("expected a refusal, got {other:?}"),
        }
    }
    assert_eq!(fake.proposal_count(), 1);

    // Every member reads 4: the record and the trim go.
    {
        let mut w = store.write().expect("write");
        w.set_meta_u32(crate::rsm::store::meta::CLUSTER_VERSION, 4)
            .expect("meta");
        w.commit().expect("commit");
    }
    done(
        &submit(
            &tx,
            effects(5, vec![Effect::TraceRecord { event: event("b") }]),
        )
        .await,
    );
    done(
        &submit(
            &tx,
            effects(
                6,
                vec![Effect::TraceTrim {
                    cutoff_us: 0,
                    limit: 8,
                }],
            ),
        )
        .await,
    );
    let proposals = fake.proposals();
    assert_eq!(proposals.len(), 3);
    for p in &proposals[1..] {
        let entry = decode_entry(p).expect("decode");
        assert_eq!(entry.kinds_version, 4);
    }

    drop(tx);
    let _ = handle.await;
    let _ = std::fs::remove_dir_all(&dir);
}
