//! `FakeReplicator`: a scriptable [`Replicator`] with no log, no store and no
//! apply thread, for the tests that must drive the seam's every branch —
//! above all WP-1.6b's batcher, which has to keep an entry in flight on a
//! `Timeout` (I3), drop the overlay on `NotLeader` / `OutcomeUnknown`, and
//! retry after leadership loss (§7.1). A real `LocalReplicator` on a single
//! node never produces most of those, so they cannot be tested against it.
//!
//! Each `propose` consumes one [`Step`] step from a queue (or the default
//! when the queue is empty). The current role gates first: a `propose` while
//! not leader is `NotLeader` before the script is even read, exactly as the
//! planner expects. Then the place: an entry planned anywhere but at the end
//! of the log is refused, as openraft refuses it, and takes no step
//! ([`Replicator::propose_entry`]).

use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bytes::Bytes;
use tokio::sync::{oneshot, watch, Notify};

use super::{
    AppliedAt, Membership, MembershipChange, NodeId, PlannedAt, ProposeError, ReplError,
    ReplMetrics, Replicator, Role,
};

/// What one scripted `propose` does.
#[derive(Clone, Debug)]
pub enum Step {
    /// Append at the next index and resolve `Ok` at once.
    Now,
    /// Resolve `Ok` after a delay (a slow but healthy commit).
    After(Duration),
    /// Append only after this delay, and resolve `Ok` then: an entry the
    /// replicator holds back. Its place is taken, and the log does not show it
    /// yet.
    LogAfter(Duration),
    /// Resolve with this error before appending (`NotLeader`, `Refused`, …).
    Fail(ProposeError),
    /// Resolve with this error after a delay, with nothing appended: an
    /// answer that reaches a driver which has dropped the entry since.
    FailAfter(Duration, ProposeError),
    /// Never resolve inside the caller's deadline: the caller sees `Timeout`.
    /// The entry is "appended" (an index is consumed) but never committed —
    /// the pure timeout of a stalled disk.
    Timeout,
    /// The I3 case: the caller sees `Timeout`, and after `delay` the entry
    /// commits and `applied_index` advances anyway, so the planner that kept
    /// it in flight sees it land.
    TimeoutThenCommit(Duration),
    /// The caller sees `Timeout`, and the entry never reaches the log: one
    /// refused after its caller's deadline, with nobody left to hear it.
    TimeoutUnlogged,
}

struct Shared {
    node_id: NodeId,
    term: AtomicU64,
    applied: AtomicU64,
    committed: AtomicU64,
    next_index: AtomicU64,
    proposals: AtomicU64,
    /// How many times the driver dropped its pipeline
    /// ([`Replicator::drop_unlogged`]).
    dropped: AtomicU64,
    /// The questions about the log's end that wait for their answer, while
    /// answers are held back ([`FakeReplicator::hold_ends`]).
    ends: Mutex<Option<Vec<oneshot::Sender<AppliedAt>>>>,
    /// How many of the newest entries the metrics do not show yet
    /// ([`FakeReplicator::metrics_behind`]).
    metrics_behind: AtomicU64,
    /// How long the refusal of an entry planned for another place takes
    /// ([`FakeReplicator::refuse_after`]).
    refuse_after: Mutex<Duration>,
    /// Every proposed entry's bytes, in order, for a test to inspect.
    log: Mutex<Vec<Bytes>>,
    script: Mutex<VecDeque<Step>>,
    default: Mutex<Step>,
    /// PERF-G: pulsed whenever `applied` advances, so the driver resolves the
    /// entry off this signal (mirrors `LocalReplicator`, so the batcher tests
    /// exercise the same path the shipped binary takes).
    applied_notify: Arc<Notify>,
}

impl Shared {
    /// Move `applied`/`committed` up to `index` and wake any driver-notify
    /// waiter. Every place that advances `applied` goes through here so the
    /// notify is never missed.
    fn advance_applied(&self, index: u64) {
        self.applied.fetch_max(index, Ordering::AcqRel);
        self.committed.fetch_max(index, Ordering::AcqRel);
        self.applied_notify.notify_one();
    }
}

/// A `Replicator` a test drives step by step.
pub struct FakeReplicator {
    shared: Arc<Shared>,
    /// Whether the driver is offered the applied-index wake
    /// ([`FakeReplicator::without_applied_wake`]).
    offers_wake: bool,
    role_tx: watch::Sender<Role>,
    role_rx: watch::Receiver<Role>,
}

impl FakeReplicator {
    /// A leader at term 1 that commits every proposal at once.
    pub fn new(node_id: NodeId) -> FakeReplicator {
        let (role_tx, role_rx) = watch::channel(Role::Leader { term: 1 });
        FakeReplicator {
            shared: Arc::new(Shared {
                node_id,
                term: AtomicU64::new(1),
                applied: AtomicU64::new(0),
                committed: AtomicU64::new(0),
                next_index: AtomicU64::new(1),
                proposals: AtomicU64::new(0),
                dropped: AtomicU64::new(0),
                ends: Mutex::new(None),
                metrics_behind: AtomicU64::new(0),
                refuse_after: Mutex::new(Duration::ZERO),
                log: Mutex::new(Vec::new()),
                script: Mutex::new(VecDeque::new()),
                default: Mutex::new(Step::Now),
                applied_notify: Arc::new(Notify::new()),
            }),
            offers_wake: true,
            role_tx,
            role_rx,
        }
    }

    /// A backend that does not offer the applied-index wake
    /// ([`Replicator::applied_notify`]): the driver learns every outcome from
    /// the propose future alone.
    pub fn without_applied_wake(mut self) -> FakeReplicator {
        self.offers_wake = false;
        self
    }

    /// What a `propose` does when the script queue is empty.
    pub fn set_default(&self, step: Step) {
        *self.shared.default.lock().expect("default") = step;
    }

    /// Queue one step, consumed by the next `propose` (FIFO).
    pub fn push_step(&self, step: Step) {
        self.shared.script.lock().expect("script").push_back(step);
    }

    /// Queue several steps.
    pub fn push_steps<I: IntoIterator<Item = Step>>(&self, steps: I) {
        let mut g = self.shared.script.lock().expect("script");
        g.extend(steps);
    }

    /// Set the role and publish it on the role watch. `Follower`/`Learner`/
    /// `Candidate`/`Stopped` make the next `propose` refuse with `NotLeader`.
    pub fn set_role(&self, role: Role) {
        if let Role::Leader { term } = role {
            self.shared.term.store(term, Ordering::Release);
        }
        let _ = self.role_tx.send(role);
    }

    /// Step down to a follower that knows `leader`.
    pub fn step_down(&self, leader: Option<NodeId>) {
        self.set_role(Role::Follower { leader });
    }

    /// The proposed entries, in order.
    pub fn proposals(&self) -> Vec<Bytes> {
        self.shared.log.lock().expect("log").clone()
    }

    pub fn proposal_count(&self) -> u64 {
        self.shared.proposals.load(Ordering::Acquire)
    }

    pub fn committed_index(&self) -> u64 {
        self.shared.committed.load(Ordering::Acquire)
    }

    /// How many pipelines the driver has dropped.
    pub fn pipelines_dropped(&self) -> u64 {
        self.shared.dropped.load(Ordering::Acquire)
    }

    /// From now on nobody is told where the log ends, as while an entry that
    /// was handed over before the question is still on its way there. Until
    /// [`Self::answer_ends`] or [`Self::drop_ends`].
    pub fn hold_ends(&self) {
        self.ends().get_or_insert_default();
    }

    /// Answer who asked where the log ends, and whoever asks from now on.
    pub fn answer_ends(&self) {
        let waiting = self.ends().take();
        for tx in waiting.into_iter().flatten() {
            let _ = tx.send(self.end());
        }
    }

    /// Leave who asked where the log ends without an answer, as a replicator
    /// that stops does.
    pub fn drop_ends(&self) {
        self.ends().take();
    }

    /// How many questions about the log's end wait for their answer.
    pub fn ends_waiting(&self) -> usize {
        self.ends().as_ref().map_or(0, Vec::len)
    }

    fn ends(&self) -> std::sync::MutexGuard<'_, Option<Vec<oneshot::Sender<AppliedAt>>>> {
        self.shared.ends.lock().expect("ends")
    }

    fn end(&self) -> AppliedAt {
        AppliedAt {
            index: self.shared.next_index.load(Ordering::Acquire) - 1,
            term: self.term(),
        }
    }

    /// From now on the metrics leave the log's newest `n` entries out, as
    /// openraft's do between an append and their next refresh.
    pub fn metrics_behind(&self, n: u64) {
        self.shared.metrics_behind.store(n, Ordering::Release);
    }

    /// From now on an entry planned for another place than the log's end is
    /// refused after `d` only: the real one waits its turn first.
    pub fn refuse_after(&self, d: Duration) {
        *self.shared.refuse_after.lock().expect("refuse") = d;
    }

    /// One more entry reaches the log, and is not applied yet
    /// ([`Self::set_applied`]): one handed over before the driver gave its
    /// pipeline up, or one of the replicator's own. Its index.
    pub fn log_another(&self) -> u64 {
        let index = self.take_place();
        self.shared.committed.fetch_max(index, Ordering::AcqRel);
        index
    }

    /// Force the applied index forward (a test committing an entry the caller
    /// left in flight after a `Timeout`).
    pub fn set_applied(&self, index: u64) {
        self.shared.advance_applied(index);
    }

    fn take_step(&self) -> Step {
        if let Some(s) = self.shared.script.lock().expect("script").pop_front() {
            s
        } else {
            self.shared.default.lock().expect("default").clone()
        }
    }

    fn append(&self, entry: &Bytes) -> u64 {
        let index = self.take_place();
        self.show(index, entry);
        index
    }

    fn take_place(&self) -> u64 {
        self.shared.next_index.fetch_add(1, Ordering::AcqRel)
    }

    fn show(&self, index: u64, entry: &Bytes) {
        self.shared.committed.fetch_max(index, Ordering::AcqRel);
        self.shared.log.lock().expect("log").push(entry.clone());
    }

    fn commit(&self, index: u64) {
        self.shared.advance_applied(index);
    }

    fn term(&self) -> u64 {
        self.shared.term.load(Ordering::Acquire)
    }
}

#[async_trait]
impl Replicator for FakeReplicator {
    async fn propose(&self, entry: Bytes, deadline: Instant) -> Result<AppliedAt, ProposeError> {
        self.shared.proposals.fetch_add(1, Ordering::AcqRel);

        // Role gate first, like the real planner path.
        if let Role::Leader { .. } = *self.role_rx.borrow() {
        } else {
            let hint = self.role_rx.borrow().leader_hint();
            return Err(ProposeError::NotLeader { hint });
        }

        match self.take_step() {
            Step::Fail(e) => Err(e),
            Step::FailAfter(d, e) => {
                sleep_until(deadline, d).await;
                Err(e)
            }
            Step::Now => {
                let index = self.append(&entry);
                self.commit(index);
                Ok(AppliedAt {
                    index,
                    term: self.term(),
                })
            }
            Step::After(d) => {
                let index = self.append(&entry);
                sleep_until(deadline, d).await;
                self.commit(index);
                Ok(AppliedAt {
                    index,
                    term: self.term(),
                })
            }
            Step::LogAfter(d) => {
                let index = self.take_place();
                sleep_until(deadline, d).await;
                self.show(index, &entry);
                self.commit(index);
                Ok(AppliedAt {
                    index,
                    term: self.term(),
                })
            }
            Step::Timeout => {
                // The entry is appended (in flight) but never committed.
                let _index = self.append(&entry);
                park_until(deadline).await;
                Err(ProposeError::Timeout)
            }
            Step::TimeoutUnlogged => {
                park_until(deadline).await;
                Err(ProposeError::Timeout)
            }
            Step::TimeoutThenCommit(d) => {
                let index = self.append(&entry);
                // Commit it in the background, after `d`.
                let shared = self.shared.clone();
                tokio::spawn(async move {
                    tokio::time::sleep(d).await;
                    shared.advance_applied(index);
                });
                park_until(deadline).await;
                Err(ProposeError::Timeout)
            }
        }
    }

    /// An entry goes to the place it was planned for, or nowhere.
    async fn propose_entry(
        &self,
        entry: Bytes,
        _planned: Arc<crate::rsm::entry::Entry>,
        at: Option<PlannedAt>,
        deadline: Instant,
    ) -> Result<AppliedAt, ProposeError> {
        let end = self.end();
        let here = PlannedAt {
            index: end.index + 1,
            term: end.term,
        };
        if self.role_rx.borrow().is_leader() && at.is_some_and(|at| at != here) {
            self.shared.proposals.fetch_add(1, Ordering::AcqRel);
            let late = *self.shared.refuse_after.lock().expect("refuse");
            if !late.is_zero() {
                sleep_until(deadline, late).await;
            }
            return Err(ProposeError::Unwritable);
        }
        self.propose(entry, deadline).await
    }

    /// An entry takes its place in the propose itself, so the end is known at
    /// once.
    fn log_end(&self) -> oneshot::Receiver<AppliedAt> {
        let (tx, rx) = oneshot::channel();
        match self.ends().as_mut() {
            Some(waiting) => waiting.push(tx),
            None => {
                let _ = tx.send(self.end());
            }
        }
        rx
    }

    fn role(&self) -> Role {
        *self.role_rx.borrow()
    }

    fn watch_role(&self) -> watch::Receiver<Role> {
        self.role_rx.clone()
    }

    fn applied_notify(&self) -> Option<Arc<Notify>> {
        self.offers_wake.then(|| self.shared.applied_notify.clone())
    }

    async fn read_barrier(&self, _deadline: Instant) -> Result<u64, ProposeError> {
        if let Role::Leader { .. } = *self.role_rx.borrow() {
            Ok(self.shared.applied.load(Ordering::Acquire))
        } else {
            Err(ProposeError::NotLeader {
                hint: self.role_rx.borrow().leader_hint(),
            })
        }
    }

    fn applied_index(&self) -> u64 {
        self.shared.applied.load(Ordering::Acquire)
    }

    /// The fake never truncates: what applied is of the current term.
    fn applied_term_at(&self, index: u64) -> Option<u64> {
        (index <= self.shared.applied.load(Ordering::Acquire)).then(|| self.term())
    }

    /// The fake appends in the propose itself: nothing waits to be logged.
    /// It counts the calls, for a test to see the driver made them.
    fn drop_unlogged(&self) {
        self.shared.dropped.fetch_add(1, Ordering::AcqRel);
    }

    async fn transfer_leadership(
        &self,
        to: Option<NodeId>,
        _deadline: Instant,
    ) -> Result<(), ReplError> {
        self.step_down(to);
        Ok(())
    }

    async fn membership(&self) -> Membership {
        Membership::single(self.shared.node_id)
    }

    async fn change_membership(
        &self,
        _change: MembershipChange,
        _deadline: Instant,
    ) -> Result<(), ReplError> {
        Err(ReplError::Unsupported("fake replicator".into()))
    }

    fn metrics(&self) -> ReplMetrics {
        let applied = self.shared.applied.load(Ordering::Acquire);
        let committed = self.shared.committed.load(Ordering::Acquire);
        ReplMetrics {
            term: self.term(),
            leader: Some(self.shared.node_id),
            is_leader: self.role_rx.borrow().is_leader(),
            last_log_index: committed
                .saturating_sub(self.shared.metrics_behind.load(Ordering::Acquire)),
            committed_index: committed,
            applied_index: applied,
            durable_index: applied,
            inflight: committed.saturating_sub(applied),
            proposals: self.shared.proposals.load(Ordering::Acquire),
            log_files: 1,
            log_bytes: 0,
        }
    }
}

/// Sleep for `d`, but never past `deadline` (so a healthy-but-slow commit
/// still lands before the caller's timeout fires when the test set it to).
async fn sleep_until(deadline: Instant, d: Duration) {
    let until = Instant::now() + d;
    let at = until.min(deadline);
    tokio::time::sleep_until(tokio::time::Instant::from_std(at)).await;
}

/// Park until the caller's deadline, so `propose` returns `Timeout` exactly
/// when the caller's `timeout_at` would have fired.
async fn park_until(deadline: Instant) {
    tokio::time::sleep_until(tokio::time::Instant::from_std(deadline)).await;
}
