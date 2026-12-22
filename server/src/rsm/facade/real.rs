//! `rsm/facade/real.rs` — the real state machine behind the [`Rsm`] seam
//! (PLAN_RAFT.md WP-1.7c).
//!
//! WP-1.7a routed the message path to the [`super::NotReady`] stub through a
//! builder hook ([`super::set_builder`]); this module fills that hook. One
//! [`RaftFacade`] owns the whole single-node RSM through phase 2:
//!
//! - a [`HeedStore`] (D9), opened at `<data_dir>/store`;
//! - a [`LocalReplicator`] (§12.2) over `<data_dir>/log` and `<data_dir>/seg`,
//!   which spawns WP-1.4's apply thread (the only writer, I1) and publishes the
//!   segment [`segments::Reader`] the payload reads use (§7.5, D7);
//! - a [`Batcher`] (§7.1), spawned as one tokio task, that drains commands,
//!   plans, proposes and answers each receiver once its entry is committed AND
//!   applied on this node (I4);
//! - the consumption engine ([`crate::rsm::consume`]), which serves every pop,
//!   ack, nack, renew, DLQ head and positional ack from the leader's memory
//!   and checkpoints the cursors and leases through the batcher; the leader's
//!   intake ([`super::intake`]) sends consumption there and the rest to the
//!   batcher, for this node's clients and its followers' alike.
//!
//! # What the facade does, and where the line to the planner is
//!
//! The facade is the RECEIVER of §9.1: it does the pre-work — parse the wire body, mint
//! message ids, hash transaction ids (`xxh3_128`), pack one frame per message
//! (O20, the survivors' frames are concatenated by the planner, never
//! repacked), build the typed [`Command`], submit it, and render the wire answer
//! from the [`Outcome`] the batcher or the engine returns. It never plans and
//! never writes committed state; the planner (`rsm/planner`), the engine and
//! apply (`rsm/apply`) own that. A pop's payload bytes are read from THIS
//! node's own files once this node has applied what the claim covers (D7).
//!
//! Phase 2 adds transactions, KV, timers, streams, administration, dashboard
//! reads, retention, metrics and compaction to that same committed-state seam.
//! Producer subjects come only from validated auth, queue-configured payloads
//! are encrypted before they reach either payload log and decrypted at reads,
//! and forced-DLQ rows carry the original message id and payload snapshot.
//!
//! One wire representation remains intentionally Raft-native:
//!
//! - **`partitionId` is the numeric pid** (decimal), not a uuid: the RSM has no
//!   uuid→pid index, and the ack must map the wire `partitionId` back to a pid
//!   AND to a queue, both of which the pid gives directly (`partition(pid)`).
//!   Every SDK treats `partitionId` as an opaque string (the C1/C-SQS notes in
//!   `handlers/data.rs`), so this is behaviourally transparent within a raft
//!   deployment. Read/admin endpoints accept both this decimal form and the
//!   UUID exposed by resource views.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use queen_protocol::scope::{Ask, Keys};
use serde::Deserialize;
use serde_json::value::RawValue;

use crate::frames::{
    pack_frames, unpack_frames_ref, uuid_bytes_to_string, uuid_string_to_bytes, FrameIn,
};
use crate::notify::Notifier;
use crate::obs::panic_policy::RwLockExt;
use crate::rsm::apply::SystemClock;
use crate::rsm::batcher::{
    Batcher, BatcherConfig, Command, CommandTx, MultiPushCommand, Reply, Submission,
};
use crate::rsm::effect::{Pid, QueueConfig};
use crate::rsm::entry::{Outcome, PopClaim, PushVerdict, RequestId};
use crate::rsm::link::wire::Placement;
use crate::rsm::planner::timers::{
    list_limit, list_row_json, parse_timer_ops, peek_json, timers_results, TimerOp, TimersCommand,
};
use crate::rsm::planner::{
    bucket_of, AckCommand, AckItem, AckStatus, AckTarget, DlqSnapshot, Links, PopCommand,
    PushCommand, PushItem, RenewCommand, SubIntent,
};
use crate::rsm::qlog::set::QLogReader;
use crate::rsm::replicator::local::{OpenConfig, Waker};
use crate::rsm::replicator::node::{NodeReplicator, ReplicatorKind};
use crate::rsm::replicator::Replicator;
use crate::rsm::segments;
use crate::rsm::store::{rows, HeedStore, Reads, Store, StoreOpts, TypedReads};
use crate::util::{txn_hash128, unix_ms, uuidv7_bytes, uuidv7_bytes_at};

use super::{
    AckOut, AckReq, ApiOut, ApiReq, DepthOut, DepthReq, DlqHeadOut, DlqHeadReq, KvFailure,
    KvListReq, KvOut, KvReq, PendingReq, PopDiscoverReq, PopOptions, PopOut, PopPinnedReq, PopReq,
    PushOut, PushReq, RaftHealth, RenewOut, RenewReq, ReqCtx, Rsm, RsmBuildCtx, RsmError,
    TimerPeekReq, TimerReadOut, TimersAllReq, TimersCountReq, TimersListReq, TimersOut, TimersReq,
};

/// The catalog group's calls (PLAN_GROUPS_AND_MOVES.md, part 1).
mod cluster;
pub use cluster::single_node_cross_steps;
#[cfg(test)]
pub use cluster::{NODE_CHANGED_SUB_CLUSTER, SUB_CLUSTER_RETIRED};
/// The KV receiver (WP-2.2): 024's pass 1 here, the writes through the planner,
/// the reads off this node's applied state. A child module so it shares the
/// facade's private plumbing (`submit`, the store handle).
mod kv;
/// A namespace move's calls to this group (`crate::rsm::moving`).
mod moving;
pub(in crate::rsm::facade) use phase2::{iso_ms, kafka_groups};
mod phase2;
#[cfg(test)]
mod pop_pieces_tests;
mod route;
#[cfg(test)]
mod state_sizes_tests;

/// The single-node node id of raft1 / embedded (D2). Membership and identity
/// are WP-4.3's; phase 1 is one voter.
const NODE_ID: u64 = 1;

/// The default consumer group of "queue mode" (`handlers/data.rs`): a pop with
/// no `consumerGroup`. The SQL hard-pins it to seed `all`.
const QUEUE_MODE_GROUP: &str = "__QUEUE_MODE__";

// ---------------------------------------------------------------------------
// The waker: apply-thread wakes → the receiver's long-poll notifier (§9.5)
// ---------------------------------------------------------------------------

/// Bridges [`Waker`] (called on the apply thread after an `Append` or a lease
/// release) to the process [`Notifier`] parked pops wait on (§9.5). It replaces
/// the mesh `MESSAGE_AVAILABLE` frame: a wake for `(tenant, queue, group)` wakes
/// every pop parked on that queue's gate on this node. It also hands apply this
/// facade's consumption engine ([`Waker::engine`]).
struct NotifierWaker {
    notifier: Arc<Notifier>,
    gates: Arc<WaitGates>,
    engine: Arc<crate::rsm::consume::Engine>,
    /// The batcher's dedup front, which apply feeds too (warm followers).
    front: Arc<crate::rsm::dedup::DedupFront>,
}

impl Waker for NotifierWaker {
    fn wake(&self, tenant: &str, queue: &str, group: Option<&str>) {
        // New data on the queue as a whole: only the pinned pops parked here
        // need it (every registered group has its own wake below).
        if group.is_none() {
            self.gates.wake_pinned(tenant, queue);
            return;
        }
        // Raft pops park on the per-group gates (P2.2): one wake = one partition
        // became claimable = one parked pop. The queue-wide notifier still fires
        // for any other waiter on this node (it is a no-op when nobody parked).
        self.gates.wake_one(tenant, queue, group);
        let qkey = crate::handlers::tenant_queue_key(tenant, queue);
        self.notifier.wake_local_hint(&qkey, "");
    }

    fn engine(&self) -> Option<Arc<crate::rsm::consume::Engine>> {
        Some(self.engine.clone())
    }

    fn dedup_front(&self) -> Option<Arc<crate::rsm::dedup::DedupFront>> {
        Some(self.front.clone())
    }

    fn wants_append_wakes(&self) -> bool {
        self.gates
            .pinned_total
            .load(std::sync::atomic::Ordering::Relaxed)
            > 0
    }

    fn wants_appended(&self) -> bool {
        self.notifier.watches_partitions()
    }

    fn appended(&self, tenant: &str, queue: &str, partition: &str) {
        let qkey = crate::handlers::tenant_queue_key(tenant, queue);
        self.notifier.wake_partition(&qkey, partition);
    }

    fn appended_any(&self) {
        self.notifier.wake_all_partitions();
    }
}

/// PLAN_RAFT_DRAIN_FIX P2.2: long-poll gates per `(tenant, queue, group)`.
/// Apply knows exactly which group's partition became claimable, so each wake
/// releases ONE parked pop of that group (`notify_one`) instead of every pop of
/// the queue — the O(parked) re-plan storm (18.6 re-plans per wake, measured)
/// dies. `notify_one` banks a single permit when nobody is parked, which only
/// makes the next parker re-poll once.
#[derive(Default)]
struct WaitGates {
    map: std::sync::RwLock<
        std::collections::HashMap<(String, String, String), Arc<tokio::sync::Notify>>,
    >,
    /// Pinned pops parked per (tenant, queue) → group → count. A pinned pop
    /// never registers its group (004's registrar), so apply's per-group wakes
    /// cannot reach it; these ride the queue-wide append wake instead.
    pinned: std::sync::RwLock<
        std::collections::HashMap<(String, String), std::collections::HashMap<String, usize>>,
    >,
    pinned_total: std::sync::atomic::AtomicUsize,
}

/// A pinned pop's registration while it is parked (see [`WaitGates::pinned`]).
struct PinnedPark<'a> {
    gates: &'a WaitGates,
    key: (String, String, String),
}

impl Drop for PinnedPark<'_> {
    fn drop(&mut self) {
        let (t, q, g) = &self.key;
        let mut map = self.gates.pinned.write_unpoisoned();
        let tq = (t.clone(), q.clone());
        if let Some(groups) = map.get_mut(&tq) {
            if let Some(n) = groups.get_mut(g) {
                *n -= 1;
                if *n == 0 {
                    groups.remove(g);
                }
            }
            if groups.is_empty() {
                map.remove(&tq);
            }
        }
        self.gates
            .pinned_total
            .fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
    }
}

impl WaitGates {
    fn gate(&self, key: &(String, String, String)) -> Arc<tokio::sync::Notify> {
        if let Some(g) = self.map.read_unpoisoned().get(key) {
            return g.clone();
        }
        self.map
            .write_unpoisoned()
            .entry(key.clone())
            .or_insert_with(|| Arc::new(tokio::sync::Notify::new()))
            .clone()
    }

    /// Park until woken or `dur` elapses; true on a wake.
    async fn wait(&self, key: &(String, String, String), dur: Duration) -> bool {
        let gate = self.gate(key);
        let notified = gate.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        tokio::time::timeout(dur, notified).await.is_ok()
    }

    fn park_pinned(&self, key: &(String, String, String)) -> PinnedPark<'_> {
        let (t, q, g) = key;
        *self
            .pinned
            .write_unpoisoned()
            .entry((t.clone(), q.clone()))
            .or_default()
            .entry(g.clone())
            .or_default() += 1;
        self.pinned_total
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        PinnedPark {
            gates: self,
            key: key.clone(),
        }
    }

    /// An append on (tenant, queue): one parked pinned pop per group.
    fn wake_pinned(&self, tenant: &str, queue: &str) {
        let groups: Vec<String> = match self
            .pinned
            .read_unpoisoned()
            .get(&(tenant.to_string(), queue.to_string()))
        {
            Some(g) => g.keys().cloned().collect(),
            None => return,
        };
        for g in groups {
            self.wake_one(tenant, queue, Some(&g));
        }
    }

    fn wake_one(&self, tenant: &str, queue: &str, group: Option<&str>) {
        let map = self.map.read_unpoisoned();
        // The engine holds every long-poll it takes; a gate here is rare (a
        // pop it answered early), and apply wakes a group per append.
        if map.is_empty() {
            return;
        }
        match group {
            Some(g) => {
                let key = (tenant.to_string(), queue.to_string(), g.to_string());
                if let Some(gate) = map.get(&key) {
                    gate.notify_one();
                }
            }
            // No group named: one pop of every group of the queue.
            None => {
                for ((t, q, _), gate) in map.iter() {
                    if t == tenant && q == queue {
                        gate.notify_one();
                    }
                }
            }
        }
    }
}

/// How long a long-poll the engine did not hold (it answered empty early: a
/// queue that does not exist yet, a group it just dropped) waits here before
/// it asks again, unless the engine wakes its gate first.
const UNHELD_REPOLL: Duration = Duration::from_millis(250);

/// P1.1: the least deadline a long-poll RE-poll must still have to be submitted
/// (`QUEEN_RAFT_POP_SUBMIT_MIN_MS`, default 100 ms). Below it the pop answers
/// empty: submitting would claim for a waiter that is about to time out.
static POP_SUBMIT_MIN: std::sync::LazyLock<Duration> = std::sync::LazyLock::new(|| {
    Duration::from_millis(
        std::env::var("QUEEN_RAFT_POP_SUBMIT_MIN_MS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(100),
    )
});

// ---------------------------------------------------------------------------
// The facade
// ---------------------------------------------------------------------------

/// The real single-node [`Rsm`] through phase 2.
pub struct RaftFacade {
    /// The ordered store (D9), shared with the batcher's planning reads and the
    /// apply thread's writes.
    store: Arc<HeedStore>,
    /// The single-node consensus + apply thread (§12.2). Held for `role`,
    /// `metrics` and `applied_index`; also the sole owner of the apply/writer
    /// threads, joined when the facade drops.
    repl: Arc<NodeReplicator<HeedStore>>,
    /// The segment reader for pop payloads (§7.5), off the live file set.
    reader: segments::Reader,
    /// The per-queue-log reader for pop payloads (Phase A2, `QUEEN_RAFT_QLOG`),
    /// `Some` only when the knob is on. When present the pop render reads the
    /// payload from the queue log instead of the segments; the segments are still
    /// written (removed in A3), so off-vs-on is byte-identical.
    qlog_reader: Option<QLogReader>,
    /// Persistent node-local metrics/history (`<data_dir>/local.db`, D17).
    local_metrics: Arc<crate::rsm::local_metrics::LocalMetrics>,
    /// The trace environment (`<data_dir>/traces`, `rsm/traces.rs`): the
    /// traces of catalogue version 4, read by the `/traces` routes. Apply is
    /// its writer; this is the same instance.
    traces: Arc<crate::rsm::traces::TraceStore>,
    /// At-rest payload cipher shared by push, transaction, timers, pop, and
    /// management reads. Queue policy remains replicated in `QueueConfig`;
    /// only key material is node-local configuration.
    encryption: Arc<crate::encryption::Encryption>,
    /// The command channel the batcher drains (§7.1). Bounded; back-pressure
    /// reaches the receiver.
    cmd_tx: CommandTx,
    /// The long-poll notifier (§9.5), shared with the receiver and driven by
    /// [`NotifierWaker`].
    notifier: Arc<Notifier>,
    /// P2.2: the per-group long-poll gates raft pops park on.
    gates: Arc<WaitGates>,
    /// The batcher task handle, kept so [`RaftFacade::shutdown`] can join it.
    batcher_join: tokio::task::JoinHandle<()>,
    /// `QUEEN_RAFT_POP_PARK_RECHECK_MS` (default 5000): how long a parked
    /// long-poll waits for a wake before it re-checks on its own. Wakes are
    /// event-driven (an append or a lease release applied here), so the re-check
    /// is only the safety net for work that becomes claimable by the clock (an
    /// expired lease, a delayed message) — it was 500 ms, which cost ~2 store
    /// reads per second per parked consumer with nothing happening (6.4 cores
    /// for 50,000 idle consumers).
    pop_park_recheck: Duration,
    /// The pop autopilot's per-lane state (`autopilot=true`, wildcard pops).
    autopilot: super::autopilot::Autopilot,
    /// This facade's consumption engine ([`crate::rsm::consume`]): every pop,
    /// ack, nack, renew, DLQ head and positional ack, and a transaction's
    /// consumption half, is its to serve while this node leads.
    engine: Arc<crate::rsm::consume::Engine>,
    /// This node's dedup front: the batcher's planner and apply both feed it
    /// (warm followers, 2026-12-18).
    front: Arc<crate::rsm::dedup::DedupFront>,
    /// Push admission budget ([`crate::rsm::admit`], one per process);
    /// `None` when disabled.
    admit: Option<&'static crate::rsm::admit::AdmitGate>,
    /// A cluster node serving its own clients (`QUEEN_RAFT_CLIENT_OFFLOAD`):
    /// while another node leads, [`RaftFacade::submit`] sends the prepared
    /// command there and waits for its own apply ([`super::remote`]).
    offload: bool,
    /// This raft group's place among the node's groups (`crate::namespaces`):
    /// a namespace group tags the lease ids it hands out with its number, so
    /// a renew finds its group by the id alone.
    place: crate::namespaces::GroupPlace,
    /// The applied index this node must reach before it sends the leader
    /// another pop: the highest a pop's answer waited for in vain
    /// ([`RaftFacade::pop_gate_open`]).
    pop_floor: std::sync::atomic::AtomicU64,
    data_dir: PathBuf,
    /// The disk gate and the memory check of new data ([`super::gate`]),
    /// shared with the leader's handler of forwarded commands.
    gate: Arc<super::gate::WriteGate>,
    /// What this node last heard of the leader's commit index (a follower:
    /// `/health`'s catch-up lag, [`RaftFacade::catch_up_lag_ms`]).
    leader_commit: Arc<LeaderCommit>,
    /// The cluster link ([`crate::rsm::link`]): the follower of this node's
    /// source, when one is configured (it acts only where the node leads a
    /// standby), and where that source is.
    link_follower: Option<Arc<crate::rsm::link::driver::Follower>>,
    link_source: Option<crate::rsm::link::driver::LinkConfig>,
    /// The queue deletes running on this node (`phase2/delete.rs`).
    deletes: Arc<phase2::delete::DeleteJobs>,
    /// When this is the catalog group: the node reports it holds (part 1).
    reports: Arc<crate::rsm::catalog::Reports>,
}

/// How many source entries a standby's follower may have handed to the
/// batcher and not yet seen planned: the follower waits past it, so a source
/// read faster than the standby commits holds no more than this in memory.
const LINK_QUEUE_DEPTH: usize = 64;

/// The leader's commit index as a follower last read it, every second
/// ([`spawn_leader_commit_probe`]).
#[derive(Default)]
struct LeaderCommit {
    index: std::sync::atomic::AtomicU64,
    /// When `index` was read (wall ms); 0 = never.
    at_ms: std::sync::atomic::AtomicI64,
}

/// `QUEEN_RAFT_READY_LAG_ENTRIES` (default 1000): how many entries behind the
/// leader's commit a follower may be and still count as caught up for
/// `/health` (the slack of ordinary replication and a sampled commit index).
fn ready_lag_entries() -> u64 {
    static N: std::sync::LazyLock<u64> = std::sync::LazyLock::new(|| {
        std::env::var("QUEEN_RAFT_READY_LAG_ENTRIES")
            .ok()
            .and_then(|v| v.trim().parse::<u64>().ok())
            .unwrap_or(1000)
    });
    *N
}

/// Every second, on a node that does not lead: ask the leader its commit
/// index (the read-index call reads already use, half a second at most). A
/// node that lost its way to the leader keeps the last answer, which ages
/// out of [`RaftFacade::catch_up_lag_ms`].
fn spawn_leader_commit_probe(repl: &Arc<NodeReplicator<HeedStore>>, lc: Arc<LeaderCommit>) {
    if !matches!(&**repl, NodeReplicator::Raft(_)) {
        return;
    }
    let weak = Arc::downgrade(repl);
    tokio::spawn(async move {
        let mut every = tokio::time::interval(Duration::from_secs(1));
        every.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            every.tick().await;
            let Some(repl) = weak.upgrade() else {
                break;
            };
            let NodeReplicator::Raft(r) = &*repl else {
                break;
            };
            if repl.role().is_leader() {
                continue;
            }
            if let Ok(i) = r.leader_read_index(Duration::from_millis(500)).await {
                lc.index.store(i, std::sync::atomic::Ordering::Relaxed);
                lc.at_ms
                    .store(wall_micros() / 1000, std::sync::atomic::Ordering::Relaxed);
            }
        }
    });
}

impl RaftFacade {
    /// This node's dedup front (tests: warm followers).
    #[cfg(test)]
    pub(crate) fn dedup_front_for_test(&self) -> Arc<crate::rsm::dedup::DedupFront> {
        self.front.clone()
    }

    /// `/health`'s lag (ms): how far behind the leader this node's apply is,
    /// as the age of the last entry it applied — but only while it is more
    /// than [`ready_lag_entries`] behind the leader's commit index (read in
    /// the last 5 s). A node that restarted tens of thousands of entries
    /// behind answers its clients only once it has applied what the leader
    /// had (read-your-writes), so it reports `settling` until it caught up:
    /// a readiness probe keeps clients off it, and a rolling restart waits
    /// for it before it stops the next node. A node that came back empty has
    /// applied nothing and reports the age of the epoch. The leader, a single
    /// node, a node that cannot reach the leader (`quorum_ack_ms` is what
    /// says so) and an idle cluster report 0.
    ///
    /// The commit index is the leader's own answer when there is a recent
    /// one, and otherwise the commit point of the view the leader puts on its
    /// appends ([`commit_reading`]). A voter that came back empty under its id
    /// gets no answer (it does not know the membership it would ask through)
    /// while the leader's appends still reach it: without the view it reported
    /// 0 with nothing applied, and passed for healthy (F1, F2 in
    /// `test/recovery`).
    fn catch_up_lag_ms(&self, applied: u64, role: &crate::rsm::replicator::Role) -> u64 {
        use std::sync::atomic::Ordering::Relaxed;
        if matches!(role, crate::rsm::replicator::Role::Leader { .. }) {
            return 0;
        }
        let last_now_us = || {
            use crate::rsm::store::{Store, TypedReads};
            self.store.read(|r| r.last_now_us()).unwrap_or(0)
        };
        let now_us = wall_micros();
        let (leader_index, at_ms) = commit_reading(
            (
                self.leader_commit.index.load(Relaxed),
                self.leader_commit.at_ms.load(Relaxed),
            ),
            || self.repl.members().commit_seen(),
            now_us / 1000,
        );
        catch_up_lag(
            leader_index,
            at_ms,
            applied,
            ready_lag_entries(),
            now_us,
            last_now_us,
        )
    }
}

/// How old a reading of the leader's commit index may be and still be one.
const COMMIT_READING_MAX_AGE_MS: i64 = 5_000;

/// The leader's commit index and when it was read (wall ms, 0 = never): what
/// the leader `answered` this node's own question while that is recent, else
/// what the view on the leader's appends shows (`seen`: the index and the
/// view's age, read only when needed).
fn commit_reading(
    answered: (u64, i64),
    seen: impl FnOnce() -> Option<(u64, Duration)>,
    now_ms: i64,
) -> (u64, i64) {
    let (_, at_ms) = answered;
    if at_ms != 0 && now_ms - at_ms <= COMMIT_READING_MAX_AGE_MS {
        return answered;
    }
    match seen() {
        Some((index, age)) => (index, now_ms - age.as_millis() as i64),
        None => answered,
    }
}

/// [`RaftFacade::catch_up_lag_ms`] on its inputs: the leader's commit index
/// and when it was read (wall ms, 0 = never), this node's applied index, the
/// entries of slack, the wall clock (µs) and the applied entry's stamp (µs,
/// read only when needed).
fn catch_up_lag(
    leader_index: u64,
    at_ms: i64,
    applied: u64,
    slack: u64,
    now_us: i64,
    last_now_us: impl FnOnce() -> i64,
) -> u64 {
    if at_ms == 0 || now_us / 1000 - at_ms > COMMIT_READING_MAX_AGE_MS {
        return 0;
    }
    if leader_index.saturating_sub(applied) <= slack {
        return 0;
    }
    // A node that applied nothing has no entry to take the age of: the age
    // is counted from the epoch, which no ready threshold lets through.
    let last = last_now_us().max(0);
    ((now_us - last) / 1000).max(1) as u64
}

#[cfg(test)]
mod catch_up_lag_tests {
    use super::{catch_up_lag, commit_reading};
    use std::time::Duration;

    const NOW: i64 = 1_790_820_000_000_000;

    #[test]
    fn a_node_far_behind_the_leader_reports_the_age_of_what_it_applied() {
        // 50,000 entries behind, its last applied entry 40 s old.
        let lag = catch_up_lag(1_050_000, NOW / 1000 - 300, 1_000_000, 1000, NOW, || {
            NOW - 40_000_000
        });
        assert_eq!(lag, 40_000);
    }

    #[test]
    fn a_node_within_the_slack_or_without_news_of_the_leader_reports_none() {
        let old = || NOW - 40_000_000;
        assert_eq!(
            catch_up_lag(1_000_500, NOW / 1000, 1_000_000, 1000, NOW, old),
            0
        );
        // Never heard from the leader, or not for over 5 s: no claim either way.
        assert_eq!(catch_up_lag(2_000_000, 0, 1_000_000, 1000, NOW, old), 0);
        assert_eq!(
            catch_up_lag(2_000_000, NOW / 1000 - 6_000, 1_000_000, 1000, NOW, old),
            0
        );
        // An idle cluster: caught up, its last entry long ago.
        assert_eq!(
            catch_up_lag(1_000_000, NOW / 1000, 1_000_000, 1000, NOW, old),
            0
        );
    }

    /// A voter that came back empty under its old id (F1, F2): thousands of
    /// entries behind with nothing applied, it must not pass for caught up.
    #[test]
    fn a_node_behind_that_applied_nothing_is_never_ready() {
        let lag = catch_up_lag(50_000, NOW / 1000, 0, 1000, NOW, || 0);
        assert_eq!(lag, (NOW / 1000) as u64);
        // A fresh cluster, where the leader holds little too: within the slack.
        assert_eq!(catch_up_lag(40, NOW / 1000, 0, 1000, NOW, || 0), 0);
    }

    /// The leader's own answer wins while it is recent. Without one, the view
    /// on the leader's appends says where the commit point is, as of its age:
    /// that is the only reading a voter that came back empty ever gets.
    #[test]
    fn the_view_on_the_appends_stands_in_for_an_answer_the_leader_never_gave() {
        let now_ms = NOW / 1000;
        let seen = || Some((9_000, Duration::from_millis(120)));
        // A recent answer: the view is not even read.
        assert_eq!(
            commit_reading((7_000, now_ms - 900), || panic!("not read"), now_ms),
            (7_000, now_ms - 900)
        );
        // Never answered, or not for over 5 s: the view, as old as it is.
        assert_eq!(commit_reading((0, 0), seen, now_ms), (9_000, now_ms - 120));
        assert_eq!(
            commit_reading((7_000, now_ms - 5_001), seen, now_ms),
            (9_000, now_ms - 120)
        );
        // Neither: what there was, which `catch_up_lag` takes for no reading.
        assert_eq!(commit_reading((0, 0), || None, now_ms), (0, 0));
        // An empty voter the leader's appends still reach is never ready.
        let (index, at_ms) = commit_reading((0, 0), seen, now_ms);
        assert_eq!(
            catch_up_lag(index, at_ms, 0, 1000, NOW, || 0),
            now_ms as u64
        );
        // A view that stopped arriving ages out like an answer does.
        let (index, at_ms) =
            commit_reading((0, 0), || Some((9_000, Duration::from_secs(6))), now_ms);
        assert_eq!(catch_up_lag(index, at_ms, 0, 1000, NOW, || 0), 0);
    }
}

/// Wall micros: the clock the consumption engine serves on (pop deadlines,
/// lease expiries) and the facade's own timestamps.
fn wall_micros() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_micros() as i64)
        .unwrap_or(0)
}

impl RaftFacade {
    /// The committed cluster version on this node (§12.8, D20): the highest
    /// effect catalogue version the leader writes, a node sends in a forwarded
    /// shape, and every member reads. The baseline if the store cannot answer
    /// (it never rose above it then, as far as this node can tell).
    pub(crate) fn cluster_version(&self) -> u32 {
        self.store
            .read(|r| r.cluster_version())
            .unwrap_or(crate::rsm::effect::BASELINE_KINDS_VERSION)
    }

    /// Whether this node may send (or, leading, write) a shape minted at
    /// catalogue `version`: the cluster version admits it, so every member
    /// decodes it ([`crate::rsm::effect::cluster_allows`]; the rule is in
    /// `effect.rs`'s header). Every forwarded shape today is at the baseline;
    /// the next one asks this before it goes.
    pub(crate) fn cluster_allows(&self, version: u16) -> bool {
        crate::rsm::effect::cluster_allows(self.cluster_version(), version)
    }

    /// The node's replicator, for a test that drives leadership directly.
    /// Drop it before [`RaftFacade::shutdown`], which takes the last reference.
    #[cfg(test)]
    pub(crate) fn repl_for_test(&self) -> Arc<NodeReplicator<HeedStore>> {
        self.repl.clone()
    }

    /// The node's store, for a test that compares what two nodes hold. Drop
    /// it before [`RaftFacade::shutdown`], which takes the last reference.
    #[cfg(test)]
    pub(crate) fn store_for_test(&self) -> Arc<HeedStore> {
        self.store.clone()
    }

    /// The node's consumption engine, for a test that holds a cursor the way
    /// a transaction in flight does (`Engine::txn_prepare`, then
    /// `Engine::txn_resolve`).
    #[cfg(test)]
    pub(crate) fn engine_for_test(&self) -> Arc<crate::rsm::consume::Engine> {
        self.engine.clone()
    }

    /// `(meta.last_now_us, meta.max_created_at_us)` as this node has applied
    /// them: what `safeTime` is built from, read straight from the store.
    #[cfg(test)]
    pub(crate) fn applied_stamps_for_test(&self) -> (i64, i64) {
        self.store
            .read(|r| Ok((r.last_now_us()?, r.max_created_at_us()?)))
            .expect("read the applied stamps")
    }

    /// The retention cutoffs of `(tenant, queue)` at `now_us` as the retention
    /// walk computes them ([`crate::rsm::maintenance::queue_cutoffs`], default
    /// knobs) from this node's state — the S3 sink's retention hold included.
    /// `None` for an unknown queue.
    #[cfg(test)]
    pub(crate) fn retention_cutoffs_for_test(
        &self,
        tenant: &str,
        queue: &str,
        now_us: i64,
    ) -> Option<crate::rsm::maintenance::Cutoffs> {
        self.store
            .read(|r| {
                let Some(q) = r.queue(tenant, queue)? else {
                    return Ok(None);
                };
                Ok(Some(crate::rsm::maintenance::queue_cutoffs(
                    r,
                    now_us,
                    &crate::rsm::maintenance::Config::default(),
                    tenant,
                    queue,
                    &q,
                )))
            })
            .expect("read the retention cutoffs")
    }

    /// How many claims the consumption engine served from the queue log,
    /// their index rows gone from the store.
    #[cfg(test)]
    pub(crate) fn cold_claims_for_test(&self) -> u64 {
        self.engine.engine_stats().cold_claims_total
    }

    /// As if a pop's answer had waited in vain for this node to apply `index`.
    #[cfg(test)]
    pub(crate) fn hold_pops_until_for_test(&self, index: u64) {
        self.pop_floor
            .fetch_max(index, std::sync::atomic::Ordering::AcqRel);
    }

    #[cfg(test)]
    pub(crate) fn set_encryption_for_test(
        &mut self,
        encryption: Arc<crate::encryption::Encryption>,
    ) {
        self.encryption = encryption;
    }

    /// This node's write gate, for a test that sets its probes.
    #[cfg(test)]
    pub(crate) fn write_gate_for_test(&self) -> &super::gate::WriteGate {
        &self.gate
    }

    /// Open the whole RSM at `ctx.data_dir` (§11.1). Blocking boot I/O; called
    /// once, from the storage seam (`build_raft_state`) inside the runtime.
    pub fn open(ctx: &RsmBuildCtx) -> Result<RaftFacade, String> {
        let mut batcher = BatcherConfig::from_env();
        if cfg!(test) {
            // Unit tests create many independent facades in parallel. Their
            // subject is command semantics, not the real-node background loop;
            // keep host disk fullness and concurrent local GC out of them.
            batcher.maintenance_every_ms = 0;
        }
        RaftFacade::open_inner(
            ctx,
            batcher,
            !cfg!(test),
            Placement::single(),
            crate::namespaces::GroupPlace::single(),
            None,
            None,
        )
    }

    /// The raft group `placement` names, of several in this process
    /// (`QUEEN_RAFT_GROUPS`, [`super::groups`]): its own data directory
    /// (`<dir>/groups/g<group>`; group 0 keeps `<dir>`), its own Raft
    /// addresses ([`crate::rsm::replicator::raft::ClusterConfig::for_group`])
    /// and, on a standby, its own source: the source's group of the same
    /// number ([`crate::rsm::link::driver::LinkConfig::for_group`]).
    ///
    /// `place`: what the group's namespace fence judges by — its number, the
    /// tenant groups and the pins (`crate::namespaces::GroupPlace`).
    pub fn open_group(
        ctx: &RsmBuildCtx,
        placement: Placement,
        place: crate::namespaces::GroupPlace,
    ) -> Result<RaftFacade, String> {
        RaftFacade::open_inner(
            ctx,
            BatcherConfig::from_env(),
            true,
            placement,
            place,
            None,
            None,
        )
    }

    /// A raft group that runs on some of the cluster's nodes only
    /// (`QUEEN_GROUP_MEMBERS`, PLAN_NAMESPACES.md phase 2): `cluster` is the
    /// group's own configuration, its members only
    /// ([`crate::rsm::replicator::raft::ClusterConfig::for_group_members`]).
    pub fn open_group_on(
        ctx: &RsmBuildCtx,
        placement: Placement,
        place: crate::namespaces::GroupPlace,
        cluster: crate::rsm::replicator::raft::ClusterConfig,
    ) -> Result<RaftFacade, String> {
        RaftFacade::open_group_on_with_link(ctx, placement, place, cluster, None)
    }

    /// [`RaftFacade::open_group_on`] with an explicit [`LinkSetup`] instead of
    /// reading `QUEEN_LINK_*` from the environment (used by `sub_cluster_builder`
    /// so the standby's data sub-cluster runs over shared ports while the
    /// catalog group stays a writable primary).
    pub fn open_group_on_with_link(
        ctx: &RsmBuildCtx,
        placement: Placement,
        place: crate::namespaces::GroupPlace,
        cluster: crate::rsm::replicator::raft::ClusterConfig,
        link: Option<crate::rsm::link::driver::LinkSetup>,
    ) -> Result<RaftFacade, String> {
        let opts =
            crate::rsm::replicator::raft::RaftOpts::from_env(true).map_err(|e| e.to_string())?;
        RaftFacade::open_inner(
            ctx,
            BatcherConfig::from_env(),
            true,
            placement,
            place,
            Some((cluster, opts)),
            link,
        )
    }

    /// Answer the calls of this group that nodes which do not run it send to
    /// this node's Raft port for it (`/raft/v1/call`,
    /// [`super::groups::remote`]), on `clients` (the runtime that serves the
    /// node's own clients: the Raft RPC runtime carries votes and appends).
    pub fn serve_group_calls(self: &Arc<Self>, clients: tokio::runtime::Handle) {
        let weak = Arc::downgrade(self);
        self.repl
            .set_call_handler(Arc::new(move |body: bytes::Bytes| {
                let weak = weak.clone();
                let clients = clients.clone();
                Box::pin(async move {
                    let task = clients.spawn(async move {
                        let Some(f) = weak.upgrade() else {
                            return Err("this group is stopping".to_string());
                        };
                        super::groups::remote::serve(&*f, &body).await
                    });
                    match task.await {
                        Ok(answer) => answer.map(bytes::Bytes::from),
                        Err(e) => Err(format!("call task: {e}")),
                    }
                })
            }));
    }

    /// A node with its part in a cluster link given instead of read from the
    /// environment, and optionally an openraft cluster node's configuration:
    /// the link tests' seam.
    #[cfg(test)]
    pub(crate) fn open_link_node_for_test(
        ctx: &RsmBuildCtx,
        batcher_cfg: BatcherConfig,
        node: Option<(
            crate::rsm::replicator::raft::ClusterConfig,
            crate::rsm::replicator::raft::RaftOpts,
        )>,
        link: crate::rsm::link::driver::LinkSetup,
    ) -> Result<RaftFacade, String> {
        RaftFacade::open_inner(
            ctx,
            batcher_cfg,
            false,
            Placement::single(),
            crate::namespaces::GroupPlace::single(),
            node,
            Some(link),
        )
    }

    /// [`RaftFacade::open_link_node_for_test`] for one raft group of a node
    /// that runs several: `node` is the group's own cluster configuration
    /// (its Raft addresses already the group's), `link` names the source's
    /// group 0 as `QUEEN_LINK_SOURCE` does.
    #[cfg(test)]
    pub(crate) fn open_link_group_for_test(
        ctx: &RsmBuildCtx,
        batcher_cfg: BatcherConfig,
        node: (
            crate::rsm::replicator::raft::ClusterConfig,
            crate::rsm::replicator::raft::RaftOpts,
        ),
        link: crate::rsm::link::driver::LinkSetup,
        placement: Placement,
        place: crate::namespaces::GroupPlace,
    ) -> Result<RaftFacade, String> {
        RaftFacade::open_inner(
            ctx,
            batcher_cfg,
            false,
            placement,
            place,
            Some(node),
            Some(link),
        )
    }

    /// One raft group of a node that runs several, on the local replicator:
    /// the namespace tests' seam (`rsm/tests/namespaces.rs`).
    #[cfg(test)]
    pub(crate) fn open_group_for_test(
        ctx: &RsmBuildCtx,
        batcher_cfg: BatcherConfig,
        placement: Placement,
        place: crate::namespaces::GroupPlace,
    ) -> Result<RaftFacade, String> {
        RaftFacade::open_inner(ctx, batcher_cfg, false, placement, place, None, None)
    }

    /// A node of an openraft cluster, with the cluster configuration and the
    /// replicator options given instead of read from the environment (which
    /// the tests of one process share): the membership tests' seam.
    #[cfg(test)]
    pub(crate) fn open_cluster_node_for_test(
        ctx: &RsmBuildCtx,
        batcher_cfg: BatcherConfig,
        cluster: crate::rsm::replicator::raft::ClusterConfig,
        opts: crate::rsm::replicator::raft::RaftOpts,
    ) -> Result<RaftFacade, String> {
        RaftFacade::open_inner(
            ctx,
            batcher_cfg,
            false,
            Placement::single(),
            crate::namespaces::GroupPlace::single(),
            Some((cluster, opts)),
            None,
        )
    }

    /// [`RaftFacade::open`] with an explicit batcher configuration instead of
    /// the environment's — the tests' seam (a fast timer tick, the injected
    /// fire failure), never the boot path's.
    pub fn open_with(ctx: &RsmBuildCtx, batcher_cfg: BatcherConfig) -> Result<RaftFacade, String> {
        RaftFacade::open_inner(
            ctx,
            batcher_cfg,
            false,
            Placement::single(),
            crate::namespaces::GroupPlace::single(),
            None,
            None,
        )
    }

    /// `placement`: which raft group of this process the facade is. One of
    /// several (`QUEEN_RAFT_GROUPS` > 1) takes its Raft addresses and its
    /// PREFERRED leader from
    /// [`crate::rsm::replicator::raft::ClusterConfig::for_group`], which
    /// spreads the groups' leaders over the nodes. A single group has no
    /// preferred leader: one would only add a leadership transfer after every
    /// heal (every node led by the same member again), for nothing to spread.
    /// `node`: the openraft cluster node to run instead of what the
    /// environment says (a test's, [`RaftFacade::open_cluster_node_for_test`]).
    /// `link`: the node's part in a cluster link instead of what the
    /// environment says (a test's, [`RaftFacade::open_link_node_for_test`]).
    fn open_inner(
        ctx: &RsmBuildCtx,
        mut batcher_cfg: BatcherConfig,
        storage_pressure_enabled: bool,
        placement: Placement,
        place: crate::namespaces::GroupPlace,
        node: Option<(
            crate::rsm::replicator::raft::ClusterConfig,
            crate::rsm::replicator::raft::RaftOpts,
        )>,
        link: Option<crate::rsm::link::driver::LinkSetup>,
    ) -> Result<RaftFacade, String> {
        if ctx.data_dir.trim().is_empty() {
            return Err("QUEEN_RAFT_DIR is required in raft mode (§11.1)".into());
        }
        let (group, multi_group) = (placement.group, placement.groups > 1);
        // The cluster link (`crate::rsm::link`): the source this cluster
        // follows while it is a standby, and whether an empty one starts as a
        // standby. A standby replays one log per raft group: this group's
        // source is the source's group of the same number, and what is
        // configured names the source's group 0.
        let mut link = match link {
            Some(l) => l,
            None => crate::rsm::link::driver::LinkSetup::from_env()?,
        };
        if let Some(source) = &link.source {
            link.source = Some(source.for_group(&placement)?);
        }
        let dir = match group {
            0 => PathBuf::from(&ctx.data_dir),
            g => PathBuf::from(&ctx.data_dir)
                .join("groups")
                .join(format!("g{g}")),
        };
        std::fs::create_dir_all(&dir)
            .map_err(|e| format!("create raft data dir {}: {e}", dir.display()))?;
        // Start the uptime clock at boot, not at the first read of it.
        crate::rsm::dashboard::started();
        // What /api/v1/raft/{status,members} report about this node's disk.
        crate::rsm::dashboard::set_disk_gate(crate::rsm::dashboard::DiskGate {
            dir: dir.clone(),
            high_pct: ctx.disk_high_pct,
            low_pct: ctx.disk_low_pct,
            enabled: storage_pressure_enabled,
        });

        // `QUEEN_RAFT_REPLICATOR`: the local replicator (default) or openraft;
        // `QUEEN_RAFT_PEERS`: a cluster (openraft only).
        let (kind, cluster, raft_opts) = match node {
            Some((c, o)) => (ReplicatorKind::Raft, Some(c), Some(o)),
            None => (
                ReplicatorKind::from_env()?,
                crate::rsm::replicator::raft::ClusterConfig::from_env()?
                    .map(|c| {
                        if multi_group {
                            c.for_group(group)
                        } else {
                            Ok(c)
                        }
                    })
                    .transpose()?,
                None,
            ),
        };
        // What a standby's group must state to read this group's log: its
        // own number, and this cluster's way of placing tenants.
        let cluster = cluster.map(|mut c| {
            c.link_placement = placement.clone();
            c
        });
        let node_id = cluster.as_ref().map_or(NODE_ID, |c| c.node_id);
        let ocfg = OpenConfig::new(node_id, dir.clone());
        #[cfg(test)]
        let ocfg = {
            let mut o = ocfg;
            if let Some(bytes) = TEST_SEGMENT_BYTES.with(|c| c.get()) {
                o.seg_opts.segment_bytes = bytes;
            }
            o
        };
        // A standby is a cluster, of one node or more: how its nodes get what
        // its leader replays, its seed, and everything the link was tested
        // with are the openraft replicator's. (A source is one by
        // construction: the link is served on the Raft RPC port.)
        if link.source.is_some() && kind != ReplicatorKind::Raft {
            return Err(
                "QUEEN_LINK_SOURCE needs QUEEN_RAFT_REPLICATOR=openraft: a standby runs the \
                 cluster replicator, with QUEEN_RAFT_PEERS naming its one node or its several"
                    .into(),
            );
        }
        // A standby's seed (`crate::rsm::link::seed`). The node it names
        // takes the source's snapshot as its first state — once, while its
        // directory holds no data and no node of its cluster holds any: a
        // node emptied under a cluster that lives on joins that cluster, it
        // never seeds itself into a second one. Every other node, while it is
        // fresh, waits to be added to the seeded one instead of founding a
        // cluster from `QUEEN_RAFT_PEERS`.
        let mut raft_opts = raft_opts;
        if let (Some(seed_node), Some(source)) = (link.seed, &link.source) {
            let seeds = seed_node == node_id
                && cluster
                    .as_ref()
                    .and_then(crate::rsm::replicator::raft::peer_holding_state)
                    .is_none();
            if seeds {
                let me = cluster
                    .as_ref()
                    .and_then(|c| c.members.get(&node_id).cloned())
                    .unwrap_or_default();
                // Taken now, or not for a reason the seed has logged (it was
                // taken before; the directory holds data): either way the
                // node boots with what its directory holds.
                let _taken = crate::rsm::link::seed::take_blocking(&dir, node_id, me, source)
                    .map_err(|e| format!("seed {}: {e}", dir.display()))?;
            } else {
                let mut o = match raft_opts.take() {
                    Some(o) => o,
                    None => {
                        crate::rsm::replicator::raft::RaftOpts::from_env(storage_pressure_enabled)
                            .map_err(|e| e.to_string())?
                    }
                };
                o.join = true;
                raft_opts = Some(o);
            }
        }
        if kind == ReplicatorKind::Raft {
            // A snapshot received before the last exit replaces the store and
            // the queue logs now, before either is opened.
            crate::rsm::replicator::raft::snapshot::apply_pending(
                &dir,
                crate::rsm::replicator::raft::qlog_options(&ocfg),
            )
            .map_err(|e| format!("install the received snapshot in {}: {e}", dir.display()))?;
        }

        // A namespace group numbers its partitions in its own range from its
        // birth (`crate::namespaces::pid_floor`).
        let mut store_opts = store_opts_from_env();
        if place.is_namespace_group() {
            store_opts.pid_floor = crate::namespaces::pid_floor(place.group);
        }
        let store = Arc::new(
            HeedStore::open(&dir.join("store"), &store_opts)
                .map_err(|e| format!("open store at {}/store: {e}", dir.display()))?,
        );
        // On every node: the damage it looks for is this node's own.
        crate::rsm::scrub::spawn(&store, crate::rsm::scrub::Config::from_env());
        // On every node, when asked: the memory it gives back is this node's.
        crate::rsm::repack::spawn(&store, crate::rsm::repack::Config::from_env());

        // What makes this cluster a standby the first time one of its nodes
        // leads: a seed taken here (read now, before anything writes to the
        // seeded store), else `QUEEN_LINK_STANDBY` on an empty cluster.
        let link_boot = match crate::rsm::link::seed::boot(&dir, &*store)
            .map_err(|e| format!("read the seed of {}: {e}", dir.display()))?
        {
            Some(boot) => Some(boot),
            None => link.boot(),
        };

        // The consumption engine: one per facade (a node runs one per raft
        // group, and the tests many per process). Apply reaches it through the
        // waker; it serves only while this node leads.
        let engine = crate::rsm::consume::Engine::new(store.clone());
        // The namespace fences (`crate::namespaces`): the engine's on pops,
        // the planner's on every write.
        engine.set_place(place.clone());
        batcher_cfg.plan.place = place.clone();
        // The guard's list (PLAN_GROUPS_AND_MOVES.md): one per group, shared
        // by the engine, the planner and apply; what the store's flags list
        // at its durable point, and every flag the replay applies after it.
        {
            use crate::rsm::store::Store;
            let listed = store
                .read(|r| crate::rsm::moving::listed_in(r))
                .map_err(|e| format!("read the moving flags: {e}"))?;
            engine.owners().set_applied(listed);
        }
        // Rule 4: a data group of a sub-cluster started from a restore or a
        // forced recovery serves no namespace until its node has checked the
        // catalog's moves that name it (`groups/cluster.rs`).
        if place.group != crate::rsm::catalog::GROUP && restore_hold_from_env() {
            tracing::warn!(target: "rsm", group = place.group, "raft: restored or recovered: every namespace is held until the catalog's moves are checked");
            engine.owners().hold();
        }
        batcher_cfg.plan.owners = engine.owners().clone();
        let gates = Arc::new(WaitGates::default());
        // The dedup front: the batcher's planner probes and feeds it, and
        // apply feeds it on every node (warm followers, 2026-12-18), so a node
        // that becomes leader holds every partition's ids.
        let front = Arc::new(crate::rsm::dedup::DedupFront::from_env());
        crate::rsm::dedup::DedupFront::spawn_sweeper(&front);
        let waker: Arc<dyn Waker> = Arc::new(NotifierWaker {
            notifier: ctx.notifier.clone(),
            gates: gates.clone(),
            engine: engine.clone(),
            front: front.clone(),
        });
        let repl = Arc::new(
            NodeReplicator::open_with_opts(
                kind,
                store.clone(),
                ocfg,
                cluster,
                waker,
                Arc::new(SystemClock),
                // The binary exits to load a received snapshot; tests reopen.
                storage_pressure_enabled,
                raft_opts,
            )
            .map_err(|e| {
                format!(
                    "open the {} replicator at {}: {e}",
                    kind.name(),
                    dir.display()
                )
            })?,
        );
        let reader = repl.reader();
        // Phase A2: the per-queue-log reader (or `None` when `QUEEN_RAFT_QLOG` is
        // off), published by the apply thread alongside the segment reader.
        let qlog_reader = repl.qlog_reader();
        let local_metrics = crate::rsm::local_metrics::open(dir.join("local.db"))
            .map_err(|e| format!("open local metrics at {}/local.db: {e}", dir.display()))?;
        // The trace environment the apply thread opened (or opens) under the
        // same directory: one instance per process. The leader's maintenance
        // finds it by its directory.
        let traces_dir = dir.join(crate::rsm::traces::DIR);
        let traces =
            crate::rsm::traces::open(&traces_dir, crate::rsm::traces::TraceOpts::from_env())
                .map_err(|e| format!("open the trace store at {}: {e}", traces_dir.display()))?;
        batcher_cfg.maintenance.traces_dir = Some(traces_dir);
        // The health score's sampler (health_score.rs): this process's CPU
        // and refusals over the last 15 minutes, one per process.
        crate::health_score::spawn_sampler_once();
        // The node's dashboard rows (D17): one store and one collector per
        // process, whichever group opens first. Weak: the facade's shutdown
        // takes the replicator back by value.
        match crate::rsm::dashboard::store::open_global(&dir.join("dash.db")) {
            Ok(dash) => {
                let repl_w = Arc::downgrade(&repl);
                let store_w = Arc::downgrade(&store);
                let gauges: crate::rsm::dashboard::collector::RaftGauges = Arc::new(move || {
                    let (repl, store) = (repl_w.upgrade()?, store_w.upgrade()?);
                    let m = repl.metrics();
                    Some([
                        m.inflight as f64,
                        m.committed_index.saturating_sub(m.applied_index) as f64,
                        m.log_bytes as f64,
                        m.log_files as f64,
                        store.map_usage().pct(),
                    ])
                });
                let node_id = repl.cluster_view().map(|v| v.node_id).unwrap_or(1);
                crate::rsm::dashboard::collector::spawn_once(dash, node_id, gauges);
                // This group's commits, summed with the other groups' into
                // the minute's commits a second.
                let repl_c = Arc::downgrade(&repl);
                crate::rsm::dashboard::collector::register_commit_reader(Arc::new(move || {
                    Some(repl_c.upgrade()?.metrics().committed_index)
                }));
                // The backlog chart's samples: this group's tenants, read by
                // its leader only (a follower holds the same state).
                let (repl_b, store_b) = (Arc::downgrade(&repl), Arc::downgrade(&store));
                crate::rsm::dashboard::collector::register_backlog_sampler(Arc::new(
                    move |now_us| {
                        let (repl, store) = (repl_b.upgrade()?, store_b.upgrade()?);
                        if !repl.role().is_leader() {
                            return None;
                        }
                        // Budgeted: past the exact budget the figures of the
                        // paced background walk (`phase2::stats`), never a
                        // walk of every partition on the collector thread.
                        match phase2::tenant_backlogs_of(&store, now_us) {
                            Ok(v) => Some(v),
                            Err(e) => {
                                tracing::warn!(target: "metrics", error = %e, "backlog sample unreadable");
                                None
                            }
                        }
                    },
                ));
                // Each consumer group's lag, for /metrics/prometheus: the
                // leader's walk of every cursor, within the collector's budget.
                let (repl_g, store_g) = (Arc::downgrade(&repl), Arc::downgrade(&store));
                let (reader_g, qlog_g) = (reader.clone(), qlog_reader.clone());
                crate::rsm::dashboard::collector::register_group_lag_sampler(Arc::new(
                    move |now_us, budget| {
                        let (repl, store) = (repl_g.upgrade()?, store_g.upgrade()?);
                        if !repl.role().is_leader() {
                            return None;
                        }
                        let walked = phase2::group_lags_of(
                            &store,
                            qlog_g.as_ref(),
                            &reader_g,
                            now_us,
                            budget,
                        );
                        let counted = phase2::group_pending_counters_of(&store);
                        match walked.and_then(|(read, n)| Ok((read, counted?, n))) {
                            Ok(v) => Some(v),
                            Err(e) => {
                                tracing::warn!(target: "metrics", error = %e, "group lag sample unreadable");
                                None
                            }
                        }
                    },
                ));
            }
            Err(e) => tracing::warn!(
                target: "rsm",
                error = %e,
                "dashboard rows unavailable ({}/dash.db)",
                dir.display()
            ),
        }

        // PERF-E `DEDUP_INDEX=segment`: the planner serves the committed dedup
        // authority from the segments, so hand the batcher a cloned segment
        // reader (the default modes never read it). Phase A2: also hand it the
        // qlog reader, so with the knob on the planner reads that authority from
        // the queue log instead.
        // A membership change pauses the batcher around openraft's own config
        // entries (batcher::QuiesceReq).
        let (quiesce_tx, quiesce_rx) = tokio::sync::mpsc::unbounded_channel();
        // The engine's leader lease: how long ago a quorum last acknowledged
        // this node as leader (weak: the facade's shutdown takes the
        // replicator back by value).
        {
            let repl_w = Arc::downgrade(&repl);
            engine.set_leader_lease(Arc::new(move || {
                repl_w.upgrade().and_then(|r| r.quorum_ack_age())
            }));
        }
        // The segment-authority readers (`QUEEN_RAFT_DEDUP_INDEX=segment`): the
        // engine resolves claims and acks through the frames there.
        engine.set_segment_readers(reader.clone(), qlog_reader.clone());
        // A pop the engine did not hold parks here on its group's gate: the
        // engine wakes it when a partition of the group becomes claimable.
        {
            let g = gates.clone();
            engine.set_waker(Arc::new(move |tenant: &str, queue: &str, group: &str| {
                g.wake_one(tenant, queue, Some(group))
            }));
        }
        // The cluster link's channel: every driver has one, so a cluster that
        // is a standby by its own state can be promoted whatever this node's
        // configuration says today.
        let (link_tx, link_rx) = tokio::sync::mpsc::channel(LINK_QUEUE_DEPTH);
        // Warm followers (2026-12-18): a partition this node's front does not
        // hold when apply meets one of its appends is loaded in the background,
        // from this node's store (its watermarks and its queue's window) and
        // queue log (its committed ids from `txns_start`, below which they are
        // gone).
        if let Some(reader) = qlog_reader.clone() {
            // Weak: the front outlives the facade's own store handle in a
            // shutdown, which closes the store only once every handle is gone.
            let store = Arc::downgrade(&store);
            let src: crate::rsm::dedup::SeedSource = Arc::new(move |pid| {
                let store = store.upgrade()?;
                let (part, window_s) = store
                    .read(|r| {
                        let Some(part) = r.partition(pid)? else {
                            return Ok(None);
                        };
                        let w = r
                            .queue(&part.tenant, &part.queue)?
                            .map_or(0, |q| q.dedup_window_seconds);
                        Ok(Some((part, w)))
                    })
                    .ok()??;
                if window_s <= 0 {
                    return None;
                }
                let now_us = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map_or(0, |d| d.as_micros() as i64);
                let floor_us = now_us.saturating_sub(i64::from(window_s) * 1_000_000);
                let end = (part.last_offset + 1).max(0) as u64;
                let queue_id = QLogReader::queue_id_of(&part.tenant, &part.queue);
                let mut appends: Vec<(u64, i64, Vec<u8>)> = Vec::new();
                reader
                    .claim_frames(
                        queue_id,
                        pid,
                        part.txns_start,
                        end,
                        true,
                        &mut |base, _end, created_us, hashes| {
                            if created_us >= floor_us {
                                if let Some(h) = hashes {
                                    appends.push((base, created_us, h));
                                }
                            }
                            true
                        },
                    )
                    .ok()?;
                Some(crate::rsm::dedup::SeedRead {
                    appends,
                    end,
                    floor_us,
                })
            });
            front.set_seed_source(src);
        }
        let batcher = Batcher::new(store.clone(), repl.clone(), batcher_cfg)
            .with_front(front.clone())
            .with_reader(reader.clone())
            .with_qlog_reader(qlog_reader.clone())
            .with_quiesce(quiesce_rx)
            .with_engine(engine.clone())
            .with_link(link_rx, link_boot);
        let (cmd_tx, batcher_join) = batcher.spawn();
        // The engine's checkpoints and clock (every node: only a leader's
        // engine has anything to checkpoint).
        super::intake::spawn_ticker(engine.clone(), &cmd_tx);
        // The follower of this cluster's source (every node of a cluster with
        // one: it acts only where the node leads a standby). Weak on the
        // store: the facade's shutdown takes it back by value.
        let link_follower = link.source.clone().map(|cfg| {
            let fetch = link.fetch.clone().unwrap_or_else(|| {
                crate::rsm::link::driver::http_fetch_with_shared(
                    cfg.token.clone(),
                    cfg.placement.clone(),
                    cfg.shared_port,
                )
            });
            crate::rsm::link::driver::spawn(
                cfg,
                Arc::downgrade(&store),
                repl.watch_role(),
                link_tx.clone(),
                fetch,
            )
        });
        drop(link_tx);
        if let NodeReplicator::Raft(r) = &*repl {
            r.set_quiesce_hook(crate::rsm::batcher::quiesce_hook(quiesce_tx));
        }
        let admit = crate::rsm::admit::global();
        let gate = Arc::new(super::gate::WriteGate::for_node(
            super::gate::DiskCfg {
                enabled: storage_pressure_enabled,
                interval_us: std::env::var("QUEEN_RAFT_DISK_CHECK_MS")
                    .ok()
                    .and_then(|v| v.parse::<i64>().ok())
                    .unwrap_or(100)
                    .clamp(10, 60_000)
                    .saturating_mul(1_000),
                high_pct: ctx.disk_high_pct,
                low_pct: ctx.disk_low_pct,
            },
            dir.clone(),
            store.clone(),
            traces.clone(),
        ));
        // Clients served from every node: whichever node leads plans the
        // prepared commands its followers send it (every cluster node installs
        // the handler; a follower's batcher answers `Retry`).
        let offload = repl.offloads_clients();
        if offload {
            // Weak: the replicator holds the handler, and the facade's
            // shutdown takes the replicator back by value.
            let weak = Arc::downgrade(&repl);
            let applied: Arc<dyn Fn() -> u64 + Send + Sync> =
                Arc::new(move || weak.upgrade().map_or(0, |r| r.applied_index()));
            repl.set_remote_handler(super::remote::handler(
                engine.clone(),
                &cmd_tx,
                admit,
                Some(gate.clone()),
                applied,
            ));
        }
        // A peer's dashboard read gathers this node's own data (D17). Weak, for
        // the same reason as the remote handler above.
        {
            let repl_w = Arc::downgrade(&repl);
            let store_w = Arc::downgrade(&store);
            repl.set_local_handler(Arc::new(move |body: bytes::Bytes| {
                let repl_w = repl_w.clone();
                let store_w = store_w.clone();
                // W1: a peer's dashboard read, served on the `queen-raft`
                // runtime (core by thread name) — explicitly NOT core, so a
                // panic in it fails this RPC instead of aborting the node.
                Box::pin(crate::obs::panic_policy::non_core(async move {
                    let (Some(repl), Some(store)) = (repl_w.upgrade(), store_w.upgrade()) else {
                        return Err("this node is stopping".to_string());
                    };
                    // Off the Raft RPC runtime's workers: a wide rows gather
                    // serializes megabytes, and votes and appends share them.
                    tokio::task::spawn_blocking(move || {
                        crate::obs::panic_policy::non_core_scope(|| {
                            phase2::local_gather(&repl, &store, &body)
                        })
                    })
                    .await
                    .map_err(|e| format!("gather task: {e}"))?
                }))
            }));
        }

        let leader_commit = Arc::new(LeaderCommit::default());
        spawn_leader_commit_probe(&repl, leader_commit.clone());
        // While this node leads: its voters' storage health, for the write
        // gate's quorum verdict (2.12, `rsm/replicator/raft/health.rs`).
        super::gate::spawn_member_health(&repl, gate.clone());

        tracing::info!(
            target: "rsm",
            dir = %dir.display(),
            applied = repl.applied_index(),
            replicator = repl.kind().name(),
            offload,
            "raft facade open (WP-1.7c)",
        );

        Ok(RaftFacade {
            store,
            repl,
            reader,
            qlog_reader,
            local_metrics,
            traces,
            encryption: crate::encryption::Encryption::from_env(),
            cmd_tx,
            notifier: ctx.notifier.clone(),
            gates,
            batcher_join,
            pop_park_recheck: Duration::from_millis(
                std::env::var("QUEEN_RAFT_POP_PARK_RECHECK_MS")
                    .ok()
                    .and_then(|v| v.trim().parse::<u64>().ok())
                    .unwrap_or(5_000)
                    .clamp(10, 60_000),
            ),
            autopilot: super::autopilot::Autopilot::from_env(),
            engine,
            front,
            admit,
            offload,
            place,
            pop_floor: std::sync::atomic::AtomicU64::new(0),
            data_dir: dir,
            gate,
            leader_commit,
            link_follower,
            link_source: link.source,
            deletes: Default::default(),
            reports: Default::default(),
        })
    }

    /// Clean teardown (tests, embedded restart): drop the command channel so the
    /// batcher drains and exits, join it, then join the apply and writer threads
    /// and close the store env, so the SAME data directory can be reopened in
    /// this process (heed refuses two opens of one path). The server never calls
    /// this — its facade lives for the process and the OS reclaims on exit.
    pub async fn shutdown(self) {
        let RaftFacade {
            store,
            repl,
            reader,
            qlog_reader,
            local_metrics: _,
            traces,
            encryption: _,
            cmd_tx,
            notifier: _,
            gates: _,
            batcher_join,
            pop_park_recheck: _,
            autopilot: _,
            engine,
            front,
            admit: _,
            data_dir: _,
            gate: _,
            offload: _,
            place: _,
            pop_floor: _,
            leader_commit: _,
            link_follower,
            link_source: _,
            deletes,
            reports: _,
        } = self;
        // The source's follower first: it feeds the batcher's link channel.
        if let Some(f) = link_follower {
            f.stop();
        }
        // The background deletes hold the batcher's channel and the store.
        deletes.stop_all().await;
        drop(cmd_tx); // the batcher sees a closed channel, drains, and exits
        let _ = batcher_join.await; // its Arc<repl>/Arc<store> drop here
                                    // The dedup front's background loader reads the queue logs: the
                                    // facade's share goes now, apply's when its thread is joined below.
        drop(front);
        drop(engine); // it holds the store too (its ticker's and the replicator's go with them)
        drop(reader); // the segment Shared reference the facade held
        drop(qlog_reader); // the qlog Shared reference the facade held

        // A stray reference can outlive the batcher by a moment: a propose
        // forwarding task still owns its `repl` clone after the driver already
        // answered its entry off the applied notify (PERF-G), and a blocking
        // read may still hold a `store` clone. Give them a BOUNDED moment to
        // finish, so a clean shutdown really closes the environment and the
        // SAME directory reopens in this process — under a loaded test run the
        // immediate `try_unwrap` lost that race and the reopen found the store
        // "already open".
        let grace = std::time::Instant::now() + Duration::from_secs(5);
        let mut repl = repl;
        let r = loop {
            match Arc::try_unwrap(repl) {
                Ok(r) => break Some(r),
                Err(still) if std::time::Instant::now() < grace => {
                    repl = still;
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
                Err(still) => {
                    // Still shared: drop what we can and let it wind down on
                    // its own.
                    drop(still);
                    break None;
                }
            }
        };
        let Some(r) = r else {
            drop(store);
            drop(traces);
            return;
        };
        // Joins the apply and writer threads; returns the sole store Arc.
        let joined = r.shutdown();
        // The applier's trace handle went with its thread: this is the last
        // one, and dropping it closes the trace environment, so the SAME
        // directory reopens in this process.
        drop(traces);
        match joined {
            Ok((_stats, store2)) => {
                drop(store); // the facade's own clone
                let mut store2 = store2;
                loop {
                    match Arc::try_unwrap(store2) {
                        Ok(s) => {
                            s.close();
                            break;
                        }
                        Err(still) if std::time::Instant::now() < grace => {
                            store2 = still;
                            tokio::time::sleep(Duration::from_millis(1)).await;
                        }
                        Err(_) => break,
                    }
                }
            }
            Err(e) => tracing::warn!(target: "rsm", error = %e, "raft facade shutdown"),
        }
    }

    /// Submit one command and await its [`Reply`] under the context deadline
    /// (I15). A closed channel or an elapsed deadline is a retryable failure.
    async fn submit(&self, ctx: &ReqCtx, command: Command) -> Result<Reply, RsmError> {
        // The disk gate, and the memory guard's hard level for what did not
        // come through the HTTP edge (Kafka, the connectors, the embedded
        // API): the same check the leader makes of a forwarded command.
        self.gate
            .check(&self.engine, &command, super::gate::Origin::Local)?;
        // Held until the reply arrives (or the deadline passes): the command's
        // bytes count against the admission budget while it is in the pipeline.
        // A request the HTTP edge admitted already holds its permits.
        let _admitted =
            match (
                self.admit,
                command.grows_storage() && !crate::rsm::admit::pre_admitted(),
            ) {
                (Some(gate), true) => Some(gate.admit(command.size_hint()).await.map_err(|o| {
                    RsmError::Overloaded {
                        retry_after_s: o.retry_after_s,
                    }
                })?),
                _ => None,
            };
        if self.offload {
            return self.submit_offloaded(ctx, &command).await;
        }
        self.submit_here(ctx, command).await
    }

    /// Serve `command` on this node as the leader ([`super::intake`]):
    /// consumption by the engine, the rest planned by this node's batcher.
    async fn submit_here(&self, ctx: &ReqCtx, command: Command) -> Result<Reply, RsmError> {
        super::intake::submit_here(
            &self.engine,
            || Some(self.cmd_tx.clone()),
            command,
            ctx.deadline.instant(),
            ctx.ordered_group.as_ref().map(|g| g.hook()),
        )
        .await
    }

    /// A cluster node's submit: planned here while this node leads, otherwise
    /// sent to the leader as a prepared command. A `Done` reply is returned
    /// once THIS node has applied its entry, so the caller renders it from
    /// local state exactly as on the leader — or, for a push or an ack whose
    /// answer renders from the outcome alone ([`RaftFacade::answers_at_commit`]),
    /// once this node knows the entry committed with the reply's term, which
    /// is one append after the leader commits instead of wherever this node's
    /// apply has got to. Leader changes, a lost answer, "not leader" replies
    /// and a batcher's `unavailable` refusals ([`RaftFacade::retries_refusal`])
    /// are retried (same request id) until the deadline.
    async fn submit_offloaded(&self, ctx: &ReqCtx, command: &Command) -> Result<Reply, RsmError> {
        use crate::rsm::replicator::raft::{Landed, RemoteError};
        use crate::rsm::replicator::Role;
        let answers_at_commit = Self::answers_at_commit;
        let mut backoff = Duration::from_millis(5);
        let mut body: Option<bytes::Bytes> = None;
        // One command of an ordered push ([`super::OrderedPush`]): planned
        // here or not at all, and never retried once proposed.
        let ordered = ctx.ordered_group.as_ref();
        // A forward of this command was sent and its answer lost: the leader
        // may have run it. A later refusal for lack of room (the leader's
        // memory, disk or admission budget, refused BEFORE its request-id
        // lookup could answer from the record) does not mean "not stored":
        // kept trying until the deadline, then answered `outcome_unknown`.
        let mut lost = false;
        let mut refused_after_lost = false;
        loop {
            if ctx.deadline.expired() {
                return Err(if refused_after_lost {
                    RsmError::InDoubt
                } else {
                    RsmError::Timeout
                });
            }
            if matches!(self.repl.role(), Role::Leader { .. }) {
                match self.submit_here(ctx, command.clone()).await? {
                    Reply::Retry { .. } if ordered.is_some_and(|g| g.fired()) => {
                        return Err(RsmError::InDoubt)
                    }
                    Reply::Refused(r)
                        if Self::retries_refusal(&r) && ordered.is_some_and(|g| g.fired()) =>
                    {
                        return Err(RsmError::InDoubt)
                    }
                    Reply::Retry { .. } => {}
                    Reply::Refused(r) if Self::retries_refusal(&r) => {}
                    reply => return Ok(reply),
                }
            } else if ordered.is_some_and(|g| g.fired()) {
                return Err(RsmError::InDoubt);
            } else if ordered.is_some() {
                return Err(RsmError::Retry { leader_hint: None });
            } else {
                let pop = matches!(
                    command,
                    Command::PopWildcard(_) | Command::PopPinned(_) | Command::PopDiscover(_)
                );
                if pop && !self.pop_gate_open(ctx).await {
                    crate::rsm::dbgctr::inc(&crate::rsm::dbgctr::C.fwd_pops_gated, 1);
                    return Err(RsmError::Timeout);
                }
                let b = match &body {
                    Some(b) => b.clone(),
                    None => {
                        let b = bytes::Bytes::from(super::remote::encode_request(
                            command,
                            ctx.deadline.remaining(),
                            ctx.stored_forms.as_deref().map_or(&[], |v| v.as_slice()),
                        )?);
                        body = Some(b.clone());
                        b
                    }
                };
                // Drain work (pops, acks, renews) never waits for the
                // forward window behind pushes: its bytes are few, and a
                // consumer's ack stuck behind a queue of pushes stalls its
                // consumption (2026-09-30: follower acks 0.55 s vs 0.1 s).
                let drain = !command.grows_storage();
                let forwarded = if pop {
                    self.forward_pop(b, ctx.deadline.remaining(), command).await
                } else {
                    self.repl
                        .forward_command(b, ctx.deadline.remaining(), drain)
                        .await
                };
                #[cfg(test)]
                let forwarded = super::remote::fwd_faults::apply(&command.request_id(), forwarded);
                let refused_now = lost && Self::refused_for_room(&forwarded);
                refused_after_lost |= refused_now;
                match forwarded {
                    _ if refused_now => {}
                    Ok(answer) => match super::remote::decode_reply(&answer)? {
                        (Reply::Retry { .. }, _) => {}
                        (Reply::Refused(r), _) if Self::retries_refusal(&r) => {}
                        (reply @ Reply::Done { .. }, _) if answers_at_commit(command, &reply) => {
                            match self.landed_here(&reply, ctx).await {
                                Landed::Committed => return Ok(reply),
                                // Unknown: ask whoever leads now, under the
                                // same request id (the W3c case below).
                                Landed::Superseded => {}
                                Landed::NotYet => return Err(RsmError::Timeout),
                            }
                        }
                        (reply @ Reply::Done { .. }, upto) => {
                            // Read-your-writes here: the entry (or, for an
                            // answer from committed state, everything the leader
                            // had applied) must be applied on THIS node before
                            // the caller renders it.
                            if !self.repl.wait_applied(upto, ctx.deadline.instant()).await {
                                // The leader claimed, but this node cannot answer
                                // in time: hand the leases back now, instead of
                                // letting each hold its partition for the whole
                                // lease (measured on a 3-node cluster: ~1% of
                                // messages ~30 s late), and send no pop again
                                // before this node has got that far.
                                if pop {
                                    self.pop_floor
                                        .fetch_max(upto, std::sync::atomic::Ordering::AcqRel);
                                }
                                self.release_unanswered(command, &reply);
                                return Err(RsmError::Timeout);
                            }
                            // The answer is for the leader's entry at `at`. A
                            // leader that had lost its term answers for an index
                            // the new leader's entry holds here (Jepsen W3c,
                            // pause): its outcome never committed. Unknown, then:
                            // ask whoever leads now, under the same request id.
                            let superseded = matches!(
                                &reply,
                                Reply::Done { at: Some(at), .. }
                                    if self.repl.applied_term_at(at.index).is_some_and(|t| t != at.term)
                            );
                            if !superseded {
                                return Ok(reply);
                            }
                        }
                        (reply, _) => return Ok(reply),
                    },
                    Err(RemoteError::NoLeader) => {}
                    Err(RemoteError::Transport(_)) => {
                        crate::rsm::dbgctr::inc(&crate::rsm::dbgctr::C.fwd_transport_retry, 1);
                    }
                    // Sent, and no answer came back: the leader may have run
                    // it. A command the leader's batcher plans is safe to send
                    // again (its request id, I6); one the engine runs from
                    // memory is not — a second run of an ack finds the lease
                    // its first run released and calls its messages stale.
                    Err(RemoteError::Lost(_)) if command.runs_once() => {
                        crate::rsm::dbgctr::inc(&crate::rsm::dbgctr::C.fwd_lost_in_doubt, 1);
                        return Err(RsmError::InDoubt);
                    }
                    Err(RemoteError::Lost(_)) => {
                        lost = true;
                        crate::rsm::dbgctr::inc(&crate::rsm::dbgctr::C.fwd_transport_retry, 1);
                    }
                }
            }
            let nap = backoff.min(ctx.deadline.remaining());
            tokio::time::sleep(nap).await;
            backoff = (backoff * 2).min(Duration::from_millis(200));
        }
    }

    /// Whether a refusal is taken to the leader again (same request id) until
    /// the deadline instead of answered: the whole-cycle refusal of a batcher
    /// whose pipeline changed while it planned (a leadership or epoch change,
    /// `batcher`), or whose store read failed — both `unavailable`, retryable,
    /// and nothing of the command was proposed. The caller would answer them
    /// 503 and the SDK retry; across a membership change or a leader transfer
    /// that was a failed request the retry here absorbs.
    /// A fresh lease id for a pop's claims: a uuidv7, tagged with this
    /// group's number in a namespace group ([`crate::namespaces::tag_lease`])
    /// so a renew finds the group by the id alone.
    pub(crate) fn mint_lease_id(&self) -> String {
        let id = uuid_bytes_to_string(&uuidv7_bytes());
        if self.place.is_namespace_group() {
            crate::namespaces::tag_lease(self.place.group, &id)
        } else {
            id
        }
    }

    pub(crate) fn retries_refusal(r: &crate::rsm::planner::Refusal) -> bool {
        r.retryable && r.code == "unavailable"
    }

    /// Whether a forward's answer is the leader's refusal for lack of room
    /// (memory, disk, its admission budget): after a lost answer for the same
    /// command, not a definite "not stored" ([`RaftFacade::submit_offloaded`]).
    pub(crate) fn refused_for_room(
        forwarded: &Result<bytes::Bytes, crate::rsm::replicator::raft::RemoteError>,
    ) -> bool {
        matches!(
            forwarded,
            Ok(answer) if matches!(
                super::remote::decode_reply(answer),
                Err(RsmError::Overloaded { .. } | RsmError::StorageFull)
            )
        )
    }

    /// Whether a follower may answer `reply` to `command` as soon as it knows
    /// the entry committed, without waiting for its own apply
    /// (`QUEEN_RAFT_FOLLOWER_ANSWER_AT_DONE`, default on): the caller renders
    /// a push's, an ack's, a nack's or a renew's answer from the outcome
    /// alone (the consumption ones are the engine's, answered from the
    /// leader's memory: `at` is their checkpoint's entry, or `None`). Not a
    /// push with a duplicate (its answer reads the original message id from
    /// this node's queue log), and never a pop (its answer reads the claimed
    /// payloads from this node's own state).
    pub(crate) fn answers_at_commit(command: &Command, reply: &Reply) -> bool {
        static ON: std::sync::LazyLock<bool> = std::sync::LazyLock::new(|| {
            crate::config::env_bool("QUEEN_RAFT_FOLLOWER_ANSWER_AT_DONE", true)
        });
        *ON && match (command, reply) {
            (
                Command::Push(_) | Command::MultiPush(_),
                Reply::Done {
                    outcome: Outcome::Push(p),
                    ..
                },
            ) => !p
                .items
                .iter()
                .any(|v| matches!(v, PushVerdict::Duplicate { .. })),
            // Consumption answers render from their outcome alone (the
            // engine's, served from the leader's memory).
            (
                Command::Ack(_) | Command::Nack(_) | Command::AckPositional(_),
                Reply::Done {
                    outcome: Outcome::Ack(_),
                    ..
                },
            ) => true,
            (
                Command::Renew(_),
                Reply::Done {
                    outcome: Outcome::Renew(_),
                    ..
                },
            ) => true,
            _ => false,
        }
    }

    /// Where the entry a `Done` reply names stands here. A reply answered
    /// from the leader's committed state alone (`at` = `None`, a request-id
    /// hit) names no entry: what it reports is committed already.
    async fn landed_here(
        &self,
        reply: &Reply,
        ctx: &ReqCtx,
    ) -> crate::rsm::replicator::raft::Landed {
        use crate::rsm::replicator::raft::Landed;
        let Reply::Done { at: Some(at), .. } = reply else {
            return Landed::Committed;
        };
        match &*self.repl {
            NodeReplicator::Raft(r) => {
                r.wait_committed(at.index, at.term, ctx.deadline.instant())
                    .await
            }
            // Never offloads (a single node); its apply is the commit.
            NodeReplicator::Local(_) => {
                if self
                    .repl
                    .wait_applied(at.index, ctx.deadline.instant())
                    .await
                {
                    Landed::Committed
                } else {
                    Landed::NotYet
                }
            }
        }
    }

    /// Whether this node may send the leader a pop now. Its claims are leases
    /// only this node can deliver, so once an answer came too late (the
    /// caller's deadline passed before this node applied the claim), the next
    /// pop first waits until this node has applied that far — and is not sent
    /// if that did not happen in time, or took more than the budget left
    /// (answering a claim takes about as long again). A node that fell behind
    /// stops taking partitions it cannot serve, and the one it just released
    /// goes to a consumer of a node that can. (Jepsen P12 W5, a follower whose
    /// disk was 300 ms slow: its callers' pops took one partition, released it
    /// at their deadline and, sent again at once, took it again first; every
    /// consumer elsewhere found the queue empty until the drain gave up.)
    async fn pop_gate_open(&self, ctx: &ReqCtx) -> bool {
        let floor = self.pop_floor.load(std::sync::atomic::Ordering::Acquire);
        if self.repl.applied_index() >= floor {
            return true;
        }
        let t0 = std::time::Instant::now();
        self.repl.wait_applied(floor, ctx.deadline.instant()).await
            && ctx.deadline.remaining() >= t0.elapsed()
    }

    /// A pop the leader answered with claims this node will not deliver (its
    /// caller's deadline passed while it waited to apply them): release every
    /// lease ([`release_claims`]).
    fn release_unanswered(&self, command: &Command, reply: &Reply) {
        release_claims(&self.repl, command, reply);
    }

    /// Forward a pop to the leader on a task of its own. The leader's engine
    /// holds a long-poll until data arrives, and this node's caller may be
    /// gone by then (its client disconnected, its request was dropped): the
    /// task then hands back every lease the leader granted it
    /// ([`release_claims`]) instead of leaving each partition frozen for the
    /// whole lease.
    async fn forward_pop(
        &self,
        body: bytes::Bytes,
        ttl: Duration,
        command: &Command,
    ) -> Result<bytes::Bytes, crate::rsm::replicator::raft::RemoteError> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let repl = self.repl.clone();
        let command = command.clone();
        tokio::spawn(async move {
            let res = repl.forward_command(body, ttl, true).await;
            if let Err(Ok(answer)) = tx.send(res) {
                if let Ok((reply, _)) = super::remote::decode_reply(&answer) {
                    release_claims(&repl, &command, &reply);
                }
            }
        });
        rx.await.unwrap_or_else(|_| {
            Err(crate::rsm::replicator::raft::RemoteError::Transport(
                "the pop's forward task ended".into(),
            ))
        })
    }

    /// [`resolve_ack_targets`] on the blocking pool (I15). A cluster node
    /// resolves from its own store, which may not hold yet a partition that
    /// another node created and already answered for (a push through one node,
    /// a pop through a second, the ack through this one): the item failed for
    /// good as "no partition" (measured: 1 ack in 80 across two followers). On
    /// such a miss the node takes the read barrier and resolves once more; a
    /// hit costs nothing extra.
    async fn resolve_acks(
        &self,
        ctx: &ReqCtx,
        group: &str,
        flats: Vec<AckFlat>,
    ) -> Result<AckResolution, RsmError> {
        // The group's cursor rows are read by name (`ack` with a route's or a
        // body's group, a transaction's acks).
        super::check_read_names(&ctx.tenant, "", Some(group))?;
        let (first, flats) = self.resolve_acks_once(ctx, group, flats).await?;
        let missed = matches!(&first, Ok((_, _, bad))
            if bad.iter().any(|(_, why)| why.starts_with(NO_PARTITION)));
        // A `failed`/`dlq` item whose message this node could not snapshot:
        // its cursor row here predates the claim (the engine answers a claim
        // once its checkpoint COMMITS; this node — a follower, or the leader
        // itself — may not have applied it yet), so the snapshot was looked
        // for in the wrong range. Filed as it is, the dead letter would carry
        // the transaction id and no payload (Jepsen W7, 2026-10-01: 8 of
        // 7,625 dead letters with `data: null`). Once this node has applied
        // what was committed, the claim's row is here.
        let unsnapped = matches!(&first, Ok((targets, _, _))
        if targets.iter().any(|t| t.items.iter().any(|i| {
            i.snapshot.as_ref().is_some_and(|s| s.message_id.is_none())
        })));
        if ((self.offload && missed) || unsnapped) && self.linearizable(ctx).await.is_ok() {
            return Ok(self.resolve_acks_once(ctx, group, flats).await?.0);
        }
        Ok(first)
    }

    async fn resolve_acks_once(
        &self,
        ctx: &ReqCtx,
        group: &str,
        flats: Vec<AckFlat>,
    ) -> Result<(AckResolution, Vec<AckFlat>), RsmError> {
        let store = self.store.clone();
        let reader = self.reader.clone();
        let qlog_reader = self.qlog_reader.clone();
        let encryption = self.encryption.clone();
        let tenant = ctx.tenant.clone();
        let group = group.to_string();
        let scope = ctx.scope.clone();
        tokio::task::spawn_blocking(move || {
            let resolved = resolve_ack_targets(
                &store,
                &reader,
                qlog_reader.as_ref(),
                &encryption,
                &tenant,
                &group,
                &flats,
                scope.as_deref(),
            );
            (resolved, flats)
        })
        .await
        .map_err(|e| RsmError::Internal(format!("ack resolve task: {e}")))
    }

    /// Every dead letter this node has filed, decoded off the committed store.
    /// Test-only: the facade exposes no DLQ read endpoint in phase 1 (§9.6), so
    /// the ack-path DLQ tests read the rows directly here.
    #[cfg(test)]
    pub(crate) fn dlq_rows(&self) -> Vec<crate::rsm::store::rows::DlqRow> {
        use crate::rsm::store::{Keyspace, Reads};
        self.store
            .read(|r| {
                let mut out = Vec::new();
                r.scan_raw(Keyspace::Dlq, &[], &[], usize::MAX, &mut |_k, v| {
                    if let Ok(row) = crate::rsm::store::rows::dlq_decode(v) {
                        out.push(row);
                    }
                    true
                })?;
                Ok(out)
            })
            .expect("read dlq rows")
    }

    /// Test-only: `GET /api/v1/timers`'s walk on this node's store for
    /// `tenant`, with the budget and the scope filter a test picks.
    #[cfg(test)]
    pub(crate) fn timers_all_for_test(
        &self,
        tenant: &str,
        per_queue: usize,
        budget: usize,
        allow: &dyn Fn(&str) -> bool,
    ) -> String {
        self.store
            .read(|r| timers_all_json(r, tenant, per_queue, budget, allow))
            .expect("read every timer")
    }

    /// Test-only: what the dashboard's group lag sampler reads on this node,
    /// at most `budget` cursors.
    #[cfg(test)]
    pub(crate) fn group_lags_for_test(
        &self,
        budget: usize,
    ) -> (
        Option<crate::rsm::dashboard::collector::GroupLagRead>,
        usize,
    ) {
        phase2::group_lags_of(
            &self.store,
            self.qlog_reader.as_ref(),
            &self.reader,
            wall_micros(),
            budget,
        )
        .expect("read group lags")
    }

    /// Test-only: every group's pending count from its counter.
    #[cfg(test)]
    pub(crate) fn group_pending_counters_for_test(
        &self,
    ) -> Vec<crate::rsm::dashboard::collector::GroupLag> {
        self.counters_written_for_test();
        phase2::group_pending_counters_of(&self.store).expect("read the group counters")
    }

    /// Test-only: what the dashboard's backlog sampler reads on this node.
    #[cfg(test)]
    pub(crate) fn backlogs(&self) -> Vec<(String, String, i64, i64)> {
        self.store
            .read(|r| phase2::tenant_backlogs(r, wall_micros()))
            .expect("read backlogs")
    }

    /// Test-only: where this node's traces are — `(legacy RAM rows, rows of
    /// the trace environment)`.
    #[cfg(test)]
    pub(crate) fn trace_rows_for_test(&self) -> (u64, u64) {
        use crate::rsm::store::{Keyspace, Reads};
        let ram = self
            .store
            .read(|r| r.count(Keyspace::Traces))
            .expect("count the legacy traces");
        let disk = self
            .traces
            .read(|t| t.rows())
            .expect("count the trace store")
            .0;
        (ram, disk)
    }
}

// ---------------------------------------------------------------------------
// Reply → RsmError, and the derived per-command request id
// ---------------------------------------------------------------------------

/// [`super::intake::POP_ANSWER_MARGIN`]; the leader's intake recomputes a
/// pop's deadline on its engine's clock anyway.
use super::intake::POP_ANSWER_MARGIN;

/// What a pop's answer echoes after `partitionsClaimed`.
///
/// PLAN_CONFLATION §3.1/§3.3, the answer half: `"conflation":true` on every
/// answer whose EFFECTIVE policy is conflating, empty ones included, and
/// `"conflationConflict":true` when the request named another value and the
/// stored one won. Both keys go after `partitionsClaimed` and only when true, so
/// every other answer keeps its bytes. The SDKs read a missing key on a pop that
/// asked for conflation as a broker that cannot conflate, and stop the consumer.
/// Then the autopilot's choice (`"autopilot":{"partitions":W,"batch":B}`),
/// then `"filtered":true` on every answer of a filtered group's pop
/// ([`PopOut::filtered`]).
///
/// 2.12: all of it is known before the render, so the render writes it at
/// the end of its last buffer: the last piece of a streamed answer carries
/// it, in the same order and bytes as the 2.11 answer.
#[derive(Clone, Copy, Debug, Default)]
struct PopEcho {
    conflation: bool,
    conflict: bool,
    plan: Option<super::autopilot::Plan>,
    filtered: bool,
}

impl PopEcho {
    fn apply(&self, body: &mut String) {
        if (self.conflation || self.conflict) && body.ends_with('}') {
            body.pop();
            if self.conflation {
                body.push_str(",\"conflation\":true");
            }
            if self.conflict {
                body.push_str(",\"conflationConflict\":true");
            }
            body.push('}');
        }
        if let Some(p) = self.plan {
            super::autopilot::echo(body, p);
        }
        if self.filtered && body.ends_with('}') {
            body.pop();
            if !body.ends_with('{') {
                body.push(',');
            }
            body.push_str("\"filtered\":true}");
        }
    }

    /// `PopOut`'s (conflation, conflation_conflict, filtered).
    fn flags(&self) -> (bool, bool, bool) {
        (self.conflation, self.conflict, self.filtered)
    }
}

/// Map a non-`Done` [`Reply`] to the typed facade error.
/// Hand back every lease a pop's answer granted that nobody will deliver:
/// one `Nack` per leased claim — lease dropped, cursor unmoved, no retry
/// charged and no delivery attempt counted — sent to the leader's engine in
/// the background.
fn release_claims(repl: &Arc<NodeReplicator<HeedStore>>, command: &Command, reply: &Reply) {
    let (tenant, queue, group) = match command {
        Command::PopWildcard(c) | Command::PopPinned(c) | Command::PopDiscover(c) => {
            (&c.tenant, &c.queue, &c.group)
        }
        _ => return,
    };
    let Reply::Done {
        outcome: Outcome::Pop(pop),
        ..
    } = reply
    else {
        return;
    };
    release_claim_list(repl, None, tenant, queue, group, &pop.claims);
}

/// What a node that leads needs to hand claims back to its own engine
/// ([`release_claim_list`]): a follower forwards the nacks to the leader.
#[derive(Clone)]
struct LocalRelease {
    engine: Arc<crate::rsm::consume::Engine>,
    cmd_tx: CommandTx,
}

/// [`release_claims`] for claims this node holds itself: a pop whose answer
/// it rendered but could not deliver (2.12: no room in the answers budget,
/// a client that stopped reading or went away mid-answer).
fn release_claim_list(
    repl: &Arc<NodeReplicator<HeedStore>>,
    local: Option<LocalRelease>,
    tenant: &str,
    queue: &str,
    group: &str,
    claims: &[PopClaim],
) {
    let nacks: Vec<Command> = claims
        .iter()
        .filter(|c| c.lease_expires_at_us.is_some())
        .map(|c| {
            Command::Nack(crate::rsm::planner::NackCommand {
                request_id: uuidv7_bytes(),
                pid: c.pid,
                tenant: tenant.to_string(),
                // A discovery pop spans queues: the pid names the partition
                // either way.
                queue: queue.to_string(),
                group: group.to_string(),
                worker: c.worker.clone(),
            })
        })
        .collect();
    crate::rsm::dbgctr::inc(&crate::rsm::dbgctr::C.fwd_unanswered_pops, 1);
    if nacks.is_empty() {
        return;
    }
    crate::rsm::dbgctr::inc(
        &crate::rsm::dbgctr::C.fwd_unanswered_claims,
        nacks.len() as u64,
    );
    let repl = repl.clone();
    tokio::spawn(async move {
        let budget = Duration::from_secs(5);
        for cmd in nacks {
            // This node leads (a single node always): its own engine.
            if let Some(l) = local.as_ref().filter(|_| {
                matches!(repl.role(), crate::rsm::replicator::Role::Leader { .. })
                    || matches!(&*repl, NodeReplicator::Local(_))
            }) {
                let _ = super::intake::submit_here(
                    &l.engine,
                    || Some(l.cmd_tx.clone()),
                    cmd,
                    std::time::Instant::now() + budget,
                    None,
                )
                .await;
                continue;
            }
            if let Ok(b) = super::remote::encode_request(&cmd, budget, &[]) {
                let _ = repl
                    .forward_command(bytes::Bytes::from(b), budget, true)
                    .await;
            }
        }
    });
}

/// The longest a leader on its way out waits for the acks its engine already
/// answered to commit before it hands the leadership over
/// ([`RaftFacade::hand_off_leadership`]): a checkpoint every 5 ms, committed
/// within tens of ms.
const HAND_OFF_DRAIN: Duration = Duration::from_millis(500);

fn reply_error(reply: Reply) -> RsmError {
    match reply {
        Reply::Retry { hint } => RsmError::Retry {
            leader_hint: hint.map(|n| n.to_string()),
        },
        // The engine lost its lead while this command's change was on its
        // way to the log: the outcome is unknown, as after a lost reply.
        Reply::Refused(r) if r.code == crate::rsm::consume::IN_DOUBT => RsmError::InDoubt,
        // A standby's answer to every client write: named, so the client
        // reads why it is told to retry.
        Reply::Refused(r) if r.code == crate::rsm::link::STANDBY_CODE => RsmError::Standby,
        // Short of memory for it (`Refusal::overloaded`): `429` and when to
        // come back, not the `503 retry` of a leader change.
        Reply::Refused(r) if r.is_overloaded() => RsmError::Overloaded {
            retry_after_s: crate::memguard::retry_after_s(),
        },
        Reply::Refused(r) => {
            if r.retryable {
                RsmError::Retry { leader_hint: None }
            } else {
                RsmError::Rejected {
                    code: r.code,
                    message: r.message,
                }
            }
        }
        Reply::Done { .. } => RsmError::Internal("unexpected Done in reply_error".into()),
    }
}

/// `QUEEN_RAFT_MULTIPUSH` (default on): a push naming several partitions is
/// submitted as ONE [`Command::MultiPush`] instead of one command per
/// partition. `0` restores one command per (queue, partition) group.
/// Answers an [`super::OrderedPush`]'s receiver `false` if nothing answered it
/// `true` first: the push ended without every command proposed.
struct SettleOnDrop(std::sync::Arc<super::OrderedPush>);

impl Drop for SettleOnDrop {
    fn drop(&mut self) {
        self.0.settle(false);
    }
}

/// `ctx` for one command of an ordered push, or `None` (use `ctx` itself)
/// when the push is not ordered.
fn ordered_ctx(ctx: &ReqCtx, group: Option<std::sync::Arc<super::OrderedGroup>>) -> Option<ReqCtx> {
    group.map(|g| {
        let mut c = ctx.clone();
        c.ordered_group = Some(g);
        c
    })
}

static MULTIPUSH: std::sync::LazyLock<bool> =
    std::sync::LazyLock::new(|| crate::config::env_bool("QUEEN_RAFT_MULTIPUSH", true));

/// The ordinal a multi-push's own request id is derived with, and the ones
/// just below it for what of it is sent again
/// ([`RaftFacade::push_refused_again`]): no group of a request reaches them (a
/// request carries far fewer than 2^32 groups), so the id never collides with
/// a per-group one of the same request.
const MULTIPUSH_ORDINAL: u32 = u32::MAX;

/// A multi-push's reply as one reply per group, in group order, each what a
/// push to that partition alone would have got: a push outcome is cut into
/// each group's verdicts, and a group refused for now
/// ([`crate::rsm::planner::PUSH_AGAIN_CODES`]) gets that refusal, not verdicts
/// a client would read as final. Any other reply (a retry, a refusal) is every
/// group's.
fn split_multi_reply(reply: Reply, sizes: &[usize]) -> Result<Vec<Reply>, RsmError> {
    match reply {
        Reply::Done {
            outcome: Outcome::Push(p),
            at,
        } => {
            let total: usize = sizes.iter().sum();
            if p.items.len() != total {
                return Err(RsmError::Internal(format!(
                    "multi-push answered {} verdicts for {total} items",
                    p.items.len()
                )));
            }
            let mut items = p.items.into_iter();
            Ok(sizes
                .iter()
                .map(|&n| {
                    let items: Vec<PushVerdict> = items.by_ref().take(n).collect();
                    // A group is refused whole: its first item says it.
                    if let Some(PushVerdict::Refused { code, message }) = items.first() {
                        let refusal = crate::rsm::planner::Refusal::of_push_verdict(code, message);
                        if refusal.retryable {
                            return Reply::Refused(refusal);
                        }
                    }
                    Reply::Done {
                        outcome: Outcome::Push(crate::rsm::entry::PushOutcome {
                            items,
                            compact: p.compact,
                        }),
                        at,
                    }
                })
                .collect())
        }
        Reply::Done { outcome, .. } => Err(RsmError::Internal(format!(
            "multi-push got a non-push outcome: {outcome:?}"
        ))),
        other => Ok(sizes.iter().map(|_| other.clone()).collect()),
    }
}

/// Derive a distinct request id per split command from the receiver's minted
/// one (D6): the base is unique per HTTP request (uuidv7), and XOR-ing the
/// ordinal keeps it unique per group AND reproducible on a forwarding retry of
/// the same request (so the retry hits the same dedup outcome, I6).
fn derived_request_id(base: RequestId, ordinal: u32) -> RequestId {
    let mut id = base;
    let o = ordinal.to_be_bytes();
    for i in 0..4 {
        id[8 + i] ^= o[i];
    }
    id
}

// ---------------------------------------------------------------------------
// The default queue config for implicit creation (003 first contact)
// ---------------------------------------------------------------------------

/// The config an implicitly-created queue gets, from the `queen.queues` DDL
/// defaults (`server/sql/schema.sql`). The planner stamps `created_at_us`; the
/// receiver mints the id. ONE definition, shared with the timer fire's own
/// implicit creation (`planner::timers::implicit_queue_config`), so a queue
/// born from a fired timer is configured exactly like one born from a push.
fn default_queue_config(queue: &str) -> QueueConfig {
    crate::rsm::planner::timers::implicit_queue_config_for(queue)
}

#[cfg(test)]
thread_local! {
    /// TEST ONLY: what the next store a facade opens ON THIS THREAD is told
    /// about the checkpoint's form of the `txns` rows
    /// ([`StoreOpts::txns_without_hashes`]): a test of the production form
    /// without moving the process-wide dedup mode the other tests rely on.
    pub(crate) static TEST_TXNS_WITHOUT_HASHES: std::cell::Cell<Option<bool>> =
        const { std::cell::Cell::new(None) };

    /// TEST ONLY: the roll size of the queue logs (and segment files) of the
    /// facades opened ON THIS THREAD, instead of `QUEEN_RAFT_SEGMENT_BYTES`:
    /// small, so a test seals files with a few pushes, without moving the
    /// size every other test of the process opens with.
    pub(crate) static TEST_SEGMENT_BYTES: std::cell::Cell<Option<u64>> =
        const { std::cell::Cell::new(None) };

    /// TEST ONLY: `(cache, cache_bytes)` for the next store a facade opens ON
    /// THIS THREAD, instead of `QUEEN_STORE_CACHE*` (parallel-safe Phase 5
    /// differential tests).
    pub(crate) static TEST_CACHE: std::cell::Cell<Option<(bool, u64)>> =
        const { std::cell::Cell::new(None) };
}

/// The store options, honouring `QUEEN_RAFT_MAP_BYTES`, `QUEEN_STORE_VERIFY`
/// (scrub the whole store at open, default off) and `QUEEN_STORE_MIGRATE`
/// (`0` keeps a format-0 store unverified instead of migrating it), with the
/// node-local fatal a corrupt value found at runtime ends in (the boot path is
/// exempt from the I2 clock/env ban that `rsm/store` itself carries).
fn store_opts_from_env() -> StoreOpts {
    let mut o = StoreOpts::default();
    #[cfg(test)]
    {
        o.txns_without_hashes = TEST_TXNS_WITHOUT_HASHES.with(|c| c.get());
    }
    if let Some(v) = std::env::var("QUEEN_RAFT_MAP_BYTES")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|v| *v > 0)
    {
        o.map_bytes = Some(v);
    }
    // The queue logs hold every `txns` row's hashes (`QUEEN_RAFT_QLOG`, the
    // same default `ApplyConfig::from_env` reads): the checkpoint may leave
    // them out, the boot refills them.
    o.qlog_holds_hashes = crate::config::env_bool("QUEEN_RAFT_QLOG", true);
    o.verify_at_open = crate::config::env_bool("QUEEN_STORE_VERIFY", false);
    o.verify_reads = crate::config::env_bool("QUEEN_STORE_VERIFY_READS", false);
    o.migrate_legacy = crate::config::env_bool("QUEEN_STORE_MIGRATE", true);
    // Phase 5: the per-partition and user-state keyspaces are caches of LMDB,
    // in the memory plan's share for them (`crate::membudget`), or exactly
    // `QUEEN_STORE_CACHE_BYTES`.
    o.cache = crate::config::env_bool("QUEEN_STORE_CACHE", true);
    o.cache_bytes = std::env::var("QUEEN_STORE_CACHE_BYTES")
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .unwrap_or_else(crate::membudget::store_cache_cap_bytes);
    #[cfg(test)]
    if let Some((cache, bytes)) = TEST_CACHE.with(|c| c.get()) {
        o.cache = cache;
        o.cache_bytes = bytes;
    }
    // The store has already refused every later call; ending the process makes
    // leadership move and stops whatever swallowed the error. The restart's load
    // verifies the last checkpoint: a damaged file refuses to boot with the
    // restore instruction, damage that was only in memory is gone.
    o.on_corrupt = Some(crate::rsm::store::integrity::CorruptHook::new(|e| {
        crate::obs::fatal(format!("raft store: {e}"))
    }));
    o
}

// ---------------------------------------------------------------------------
// Transaction (Phase B)
// ---------------------------------------------------------------------------

#[derive(Deserialize)]
struct TxnBodyIn<'a> {
    #[serde(borrow, default)]
    operations: Option<Vec<TxnOpIn<'a>>>,
    #[serde(default, rename = "requiredLeases")]
    required_leases: Option<Vec<String>>,
    #[serde(borrow, default)]
    kv: Option<Vec<&'a RawValue>>,
    #[serde(borrow, default)]
    timers: Option<Vec<&'a RawValue>>,
    /// The positions rider (`planner::positions`): consumer-group positions set
    /// or forgotten with the bundle.
    #[serde(default)]
    positions: Option<Vec<serde_json::Value>>,
}

/// One `operations` element: a push (with `items`, or one item inline) or an ack.
#[derive(Deserialize)]
struct TxnOpIn<'a> {
    #[serde(default, rename = "type")]
    ty: String,
    #[serde(borrow, default)]
    items: Option<Vec<PushItemIn<'a>>>,
    #[serde(borrow, default)]
    queue: Option<std::borrow::Cow<'a, str>>,
    #[serde(borrow, default)]
    partition: Option<std::borrow::Cow<'a, str>>,
    #[serde(borrow, default)]
    payload: Option<&'a RawValue>,
    #[serde(default, rename = "transactionId")]
    transaction_id: Option<String>,
    #[serde(borrow, default, rename = "traceId")]
    trace_id: Option<std::borrow::Cow<'a, str>>,
    #[serde(default, rename = "partitionId")]
    partition_id: Option<String>,
    #[serde(default, rename = "consumerGroup")]
    consumer_group: Option<String>,
    #[serde(default)]
    status: Option<String>,
    #[serde(default)]
    error: Option<String>,
    #[serde(default, rename = "leaseId")]
    lease_id: Option<String>,
    /// A push's (or a link's) headers (catalogue version 8).
    #[serde(default)]
    headers: Option<serde_json::Value>,
    /// A `link`'s source: the message as a pop returned it.
    #[serde(default)]
    from: Option<LinkFromIn>,
}

/// Where a `link` operation's message is: its partition id, offset and
/// transaction id, as a pop returned them. The offset finds it; the
/// transaction id proves it is the one meant.
#[derive(Deserialize)]
struct LinkFromIn {
    /// The partition's id as a pop returns it; or name it with `queue` and
    /// `partition` (a feed entry's).
    #[serde(rename = "partitionId", default)]
    partition_id: Option<String>,
    #[serde(default)]
    queue: Option<String>,
    #[serde(default)]
    partition: Option<String>,
    offset: u64,
    #[serde(rename = "transactionId")]
    transaction_id: String,
    /// The group the caller popped it with: a scoped credential must be
    /// allowed to consume the source with it (queue mode when absent).
    #[serde(rename = "consumerGroup", default)]
    consumer_group: Option<String>,
}

/// A `link`'s source, resolved: the address the link frame holds, and the
/// message's id and transaction id, which the link takes.
struct LinkSource {
    link: crate::frames::LinkRef,
    message_id: [u8; 16],
    txn: String,
    /// The source's queue and partition names, for the caller's scope.
    queue: String,
    partition: String,
}

/// Resolve a `link` source on the store and the queue log: a partition of
/// this tenant, an offset still retained, a frame whose transaction id is the
/// one named. A link to a link points at what that link points at.
fn resolve_link_source(
    store: &HeedStore,
    qlog: &QLogReader,
    tenant: &str,
    from: &LinkFromIn,
) -> Result<LinkSource, String> {
    let pid: u64 = match (&from.partition_id, &from.queue, &from.partition) {
        (Some(id), _, _) => id
            .parse()
            .map_err(|_| "from.partitionId is not a partition id (a pop's partitionId; or give queue and partition)".to_string())?,
        (None, Some(q), Some(p)) => store
            .read(|r| r.pid_of(tenant, q, p))
            .map_err(|e| format!("link source read: {e}"))?
            .ok_or_else(|| format!("source_gone: no partition {p} in {q}"))?,
        _ => return Err("from needs partitionId, or queue and partition".into()),
    };
    let part = store
        .read(|r| r.partition(pid))
        .map_err(|e| format!("link source read: {e}"))?
        .filter(|p| p.tenant == tenant)
        .ok_or_else(|| format!("source_gone: no partition {pid}"))?;
    if from.offset < part.log_start || (from.offset as i64) > part.last_offset {
        return Err(format!(
            "source_gone: offset {} of {} is not retained",
            from.offset, part.queue
        ));
    }
    let qid = QLogReader::queue_id_of(tenant, &part.queue);
    let rec = qlog
        .read_owned(qid, pid, from.offset)
        .map_err(|e| format!("link source read: {e}"))?
        .ok_or_else(|| {
            format!(
                "source_gone: offset {} of {} is not readable",
                from.offset, part.queue
            )
        })?;
    let frames = unpack_frames_ref(&rec.payload).ok_or("link source: a record does not decode")?;
    let f = frames
        .get((from.offset - rec.base_offset) as usize)
        .ok_or("link source: the offset is not in its record")?;
    if f.txn != from.transaction_id {
        return Err(format!(
            "source_mismatch: offset {} holds transaction {:?}, not {:?}",
            from.offset, f.txn, from.transaction_id
        ));
    }
    let link = match f.link {
        Some(l) => l,
        None => crate::frames::LinkRef {
            qid,
            pid,
            offset: from.offset,
        },
    };
    Ok(LinkSource {
        link,
        message_id: f.message_id,
        txn: f.txn.to_string(),
        queue: part.queue.clone(),
        partition: part.partition.clone(),
    })
}

impl RaftFacade {
    /// `POST /api/v1/transaction`: every push and ack of the bundle in ONE
    /// `Transaction` command → ONE entry, all-or-nothing (planner/txn.rs), crash-
    /// atomic across queue logs by Phase C's present-in-all replay. The wire
    /// contract is the SQL wire transaction's: HTTP 200, `success` + a flat
    /// `results` array on commit; `success:false` + `reason` on a rollback.
    async fn txn_impl(
        &self,
        mut ctx: ReqCtx,
        req: super::TxnReq,
    ) -> Result<super::TxnOut, RsmError> {
        let txn_id = uuid_bytes_to_string(&uuidv7_bytes());
        // A rollback VERDICT answers 200 + `success:false`; a body the wire
        // refuses (wrong shape, server-owned field) answers a named 4xx.
        let answer = |status: u16, reason: &str, err: &str| super::TxnOut {
            status,
            committed: false,
            body: serde_json::json!({
                "transactionId": txn_id,
                "success": false,
                "reason": reason,
                "error": err,
                "results": [],
            })
            .to_string(),
        };
        let fail = |reason: &str, err: &str| answer(200, reason, err);
        let refuse = |reason: &str, err: &str| answer(400, reason, err);
        // The binary body ([`TXN_BINARY_MAGIC`]): the JSON body without its
        // pushes (the head), then the pushes as the client's own frames,
        // compressed by the client group by group, as a framed push carries
        // them ([`frame_groups`]):
        //
        //   "QTB1" | u8 flags | u32 len, head | u32 groups | the groups
        //
        // The head's operations keep the first flat ordinals and the groups'
        // messages take the next ones, in the order they are written; the
        // riders follow, as in the JSON body.
        let binary = req.raw.starts_with(TXN_BINARY_MAGIC);
        let (head, short, bin_groups, bin_blobs) = if binary {
            let b = &req.raw[TXN_BINARY_MAGIC.len()..];
            let mut at = 0usize;
            let parsed = (|| -> Result<_, String> {
                let flags = wire_take(b, &mut at, 1)?[0];
                if flags & !TXN_BINARY_SHORT != 0 {
                    return Err("unknown flags".into());
                }
                let n = wire_u32(b, &mut at)?;
                let head = wire_take(b, &mut at, n)?;
                let (groups, blobs, _) = frame_groups(b, &mut at)?;
                if at != b.len() {
                    return Err("bytes after the last group".into());
                }
                Ok((head, flags & TXN_BINARY_SHORT != 0, groups, blobs))
            })();
            match parsed {
                Ok((head, short, groups, blobs)) => {
                    let head: &[u8] = if head.is_empty() { b"{}" } else { head };
                    (head, short, groups, blobs)
                }
                Err(m) => return Ok(refuse("bad_request", &format!("bad transaction body: {m}"))),
            }
        } else {
            (&req.raw[..], false, Vec::new(), Vec::new())
        };
        let mut bin_frames: Vec<Vec<ClientFrame<'_>>> = Vec::with_capacity(bin_groups.len());
        for (g, blob) in bin_groups.iter().zip(&bin_blobs) {
            match client_frames(blob, g.count) {
                Ok(frames) => bin_frames.push(frames),
                Err(m) => return Ok(refuse("bad_request", &format!("bad transaction body: {m}"))),
            }
        }
        let body: TxnBodyIn = match serde_json::from_slice(head) {
            Ok(b) => b,
            Err(e) => {
                // A rider that is not an array is the common wrong shape: name it.
                let rider = serde_json::from_slice::<serde_json::Value>(head)
                    .ok()
                    .and_then(|v| {
                        ["operations", "kv", "timers", "positions", "requiredLeases"]
                            .into_iter()
                            .find(|k| v.get(*k).is_some_and(|x| !x.is_array() && !x.is_null()))
                    });
                let msg = match rider {
                    Some(k) => {
                        format!("`{k}` must be an array at the TOP LEVEL of the transaction body")
                    }
                    None => format!("bad body: {e}"),
                };
                return Ok(refuse("bad_request", &msg));
            }
        };
        // The timers rider: schedules and cancels in one array, as on the
        // POST /timers route, validated by the timers port.
        let timer_values: Vec<serde_json::Value> = body
            .timers
            .as_deref()
            .unwrap_or(&[])
            .iter()
            .map(|r| serde_json::from_str(r.get()).unwrap_or(serde_json::Value::Null))
            .collect();
        // Provenance is the broker's: `producerSub` and every underscore field
        // (`_messageId`, `_tenant`, ...) are set by the broker, never by a client.
        for (i, v) in timer_values.iter().enumerate() {
            if let Some(k) = v.as_object().and_then(|o| {
                o.keys()
                    .find(|k| k.starts_with('_') || k.as_str() == "producerSub")
            }) {
                return Ok(refuse(
                    "timers_server_owned_field",
                    &format!("timers[{i}]: `{k}` is set by the broker and cannot be supplied"),
                ));
            }
        }
        let mut timer_ops = match crate::rsm::planner::timers::parse_timer_ops(
            &timer_values,
            ctx.producer_sub.as_deref(),
        ) {
            Ok(o) => o,
            Err(e) => return Ok(refuse("bad_request", &e.message)),
        };
        if crate::rsm::planner::timers::any_headers(&timer_ops)
            && !self.cluster_allows(crate::rsm::effect::VERSION_8)
        {
            return Ok(refuse(
                "cluster_version",
                "headers need every node on a broker that reads catalogue version 8",
            ));
        }
        // The rider gets the checks POST /timers makes (handlers/timers.rs and
        // `Self::timers`): at most 256 ops, names that fit the store with the
        // route's slack (a schedule's partition becomes a key at the fire),
        // the horizon, and the payload ceiling. Without them a transaction
        // could schedule what the route refuses, and a key that does not fit
        // stops every node in apply.
        if timer_ops.len() > 256 {
            return Ok(refuse(
                "timers_too_many_ops",
                &format!(
                    "{} timer ops in one transaction, at most 256",
                    timer_ops.len()
                ),
            ));
        }
        {
            static HORIZON_US: std::sync::OnceLock<i64> = std::sync::OnceLock::new();
            static MAX_FRAME: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
            let horizon_us = *HORIZON_US.get_or_init(|| {
                std::env::var("QUEEN_TIMERS_MAX_HORIZON_S")
                    .ok()
                    .and_then(|v| v.trim().parse::<i64>().ok())
                    .filter(|n| *n > 0)
                    .unwrap_or(7_776_000)
                    .saturating_mul(1_000_000)
            });
            // The payload ceiling plus room for the frame's own fields.
            let max_frame = *MAX_FRAME.get_or_init(|| {
                std::env::var("QUEEN_TIMERS_MAX_PAYLOAD_BYTES")
                    .ok()
                    .and_then(|v| v.trim().parse::<usize>().ok())
                    .filter(|n| *n > 0)
                    .unwrap_or(1024 * 1024)
                    .saturating_add(64 * 1024)
            });
            for (i, op) in timer_ops.iter().enumerate() {
                super::check_message_key_names(&ctx.tenant, op.queue(), None, Some(op.key()))?;
                if let crate::rsm::planner::timers::TimerOp::Schedule(s) = op {
                    super::check_message_key_names(
                        &ctx.tenant,
                        &s.queue,
                        None,
                        Some(&s.partition),
                    )?;
                    if s.delay_us > horizon_us {
                        return Ok(refuse(
                            "timer_horizon_exceeded",
                            &format!(
                                "timers[{i}]: the delay is beyond the {} s horizon in force here",
                                horizon_us / 1_000_000
                            ),
                        ));
                    }
                    if s.frame.len() > max_frame {
                        return Ok(refuse(
                            "timers_payload_too_large",
                            &format!(
                                "timers[{i}]: the payload is {} bytes, above the timer payload \
                                 ceiling",
                                s.frame.len()
                            ),
                        ));
                    }
                }
            }
        }
        check_timer_scope(&ctx, &timer_ops)?;
        // The KV rider, validated with the WIRE's limits (024: fewer ops, no
        // getPrefix inside a transaction).
        let kv_values: Vec<serde_json::Value> = body
            .kv
            .as_deref()
            .unwrap_or(&[])
            .iter()
            .map(|r| serde_json::from_str(r.get()).unwrap_or(serde_json::Value::Null))
            .collect();
        let kv_ops = match crate::rsm::planner::kv::parse_ops(
            &kv_values,
            &ctx.tenant,
            true,
            self.store.max_key_len(),
            crate::rsm::planner::kv::max_value_bytes(),
        ) {
            Ok(o) => o,
            Err(e) => return Ok(answer(e.status, e.reason, &e.detail)),
        };
        check_kv_scope(&ctx, &kv_ops)?;
        // D20: a `check` goes to the leader only once every member decodes it
        // (the KV route's own gate, `kv_ops_admitted`). Nothing ran; retryable.
        if let Err(super::KvFailure::NotYet { reason, detail }) = self.kv_ops_admitted(&kv_ops) {
            return Ok(answer(503, &reason, &detail));
        }
        // The positions rider, validated here (names, offsets, metadata) and
        // planned inside the same command.
        let position_ops = match crate::rsm::planner::positions::parse_position_ops(
            body.positions.as_deref().unwrap_or(&[]),
            &ctx.tenant,
        ) {
            Ok(o) => o,
            Err(e) => return Ok(fail(e.reason, &e.detail)),
        };
        // A position is a consumer group's cursor, set by name: no grant
        // covers it, so a scoped caller cannot set one.
        if ctx.scope.is_some() && !position_ops.is_empty() {
            return Err(RsmError::Forbidden {
                code: "scope_denied",
                message: "this credential may not set consumer-group positions".into(),
            });
        }
        let ops = body.operations.unwrap_or_default();
        if ops.is_empty()
            && bin_frames.iter().all(|f| f.is_empty())
            && kv_ops.is_empty()
            && timer_ops.is_empty()
            && position_ops.is_empty()
        {
            return Ok(fail(
                "bad_request",
                "transaction requires an operations array (or a top-level kv/timers/positions \
                 array)",
            ));
        }
        let mut queue_names = std::collections::BTreeSet::new();
        for op in &ops {
            if let Some(queue) = op.queue.as_deref() {
                queue_names.insert(queue.to_string());
            }
            for item in op.items.as_deref().unwrap_or_default() {
                queue_names.insert(item.queue.as_ref().to_string());
            }
        }
        for op in &timer_ops {
            queue_names.insert(op.queue().to_string());
        }
        for g in &bin_groups {
            queue_names.insert(g.queue.to_string());
        }
        let encrypted_queues = self.encrypted_queues(&ctx.tenant, queue_names).await?;
        if let Err(error) = self.encrypt_timer_ops(&mut timer_ops, &encrypted_queues) {
            return Ok(fail("bad_request", &error));
        }
        let mut hints: Vec<String> = body
            .required_leases
            .unwrap_or_default()
            .into_iter()
            .filter(|s| !s.is_empty())
            .collect();

        // 1. Flatten. Pushes resolve exactly like `push_impl` (minted id, txn,
        //    default partition, intra-bundle same-txn collapse); acks are kept
        //    per consumer group for target resolution.
        struct TxnPush {
            flat: usize,
            message_id: String,
            txn: String,
            queue: String,
            follower_of: Option<usize>, // index into `pushes`
            hash: [u8; 16],
            frame: bytes::Bytes,
        }
        let mut pushes: Vec<TxnPush> = Vec::new();
        let mut seen: std::collections::HashMap<(String, String, String), usize> =
            std::collections::HashMap::new();
        let mut groups: indexed_groups::Groups = indexed_groups::Groups::new();
        // consumer group → its ack flats
        let mut acks_by_group: std::collections::BTreeMap<String, Vec<AckFlat>> =
            std::collections::BTreeMap::new();
        let mut ack_txn: Vec<(usize, String, AckStatus)> = Vec::new();
        let mut flat = 0usize;

        // `prebuilt`: the message's id and frame as the client built them (the
        // binary body); the frame is used as it is when nothing has to be added
        // to it, and built here around the client's id otherwise.
        // `headers`: the message's checked block. `link`: a link frame, which
        // goes into the log as it is (a link is never encrypted and names no
        // producer: it stands for a message that already has both).
        #[allow(clippy::too_many_arguments)]
        let mut add_push = |queue: &str,
                            partition: Option<&str>,
                            payload: &[u8],
                            txn_in: Option<&str>,
                            trace_id: Option<&str>,
                            prebuilt: Option<([u8; 16], bytes::Bytes)>,
                            headers: Option<&[u8]>,
                            link: Option<([u8; 16], bytes::Bytes)>,
                            flat: usize,
                            pushes: &mut Vec<TxnPush>|
         -> Result<(), RsmError> {
            if txn_too_long(txn_in) {
                return Err(RsmError::Rejected {
                    code: "bad_request".into(),
                    message: format!("transactionId exceeds the {MAX_TXN_BYTES}-byte limit"),
                });
            }
            let mid = match (&link, &prebuilt) {
                (Some((id, _)), _) | (None, Some((id, _))) => *id,
                (None, None) => uuidv7_bytes(),
            };
            let mid_str = uuid_bytes_to_string(&mid);
            let txn = txn_in
                .map(str::to_string)
                .unwrap_or_else(|| mid_str.clone());
            let partition = partition
                .filter(|p| !p.is_empty())
                .unwrap_or("Default")
                .to_string();
            super::check_message_key_names(&ctx.tenant, queue, None, Some(&partition))?;
            super::check_scope(
                &ctx,
                Ask::Produce {
                    queue,
                    partition: &partition,
                },
            )?;
            let key = (queue.to_string(), partition.clone(), txn.clone());
            let follower_of = seen.get(&key).copied();
            let idx = pushes.len();
            let frame = if follower_of.is_none() {
                seen.insert(key, idx);
                groups.push(queue, &partition, idx);
                let encrypt = encrypted_queues.contains(queue);
                match (link, prebuilt) {
                    (Some((_, frame)), _) => frame,
                    (None, Some((_, frame))) if !encrypt && ctx.producer_sub.is_none() => frame,
                    _ => {
                        let (payload, encrypted) = self.encode_payload(encrypt, payload, queue);
                        pack_frames(&[FrameIn {
                            message_id: mid,
                            txn: &txn,
                            // Invalid trace ids are deliberately ignored, matching the
                            // permissive transaction wire contract.
                            trace_id: trace_id.and_then(uuid_string_to_bytes),
                            producer_sub: ctx.producer_sub.as_deref(),
                            payload: &payload,
                            encrypted,
                            headers,
                            link: None,
                        }])
                        .into()
                    }
                }
            } else {
                bytes::Bytes::new()
            };
            pushes.push(TxnPush {
                flat,
                message_id: mid_str,
                hash: txn_hash128(&txn),
                txn,
                queue: queue.to_string(),
                follower_of,
                frame,
            });
            Ok(())
        };

        for op in &ops {
            match op.ty.as_str() {
                "push" => {
                    if let Some(items) = &op.items {
                        for it in items {
                            let block = match txn_headers(it.headers.as_ref(), self) {
                                Ok(b) => b,
                                Err(e) => return Ok(fail("bad_request", &e)),
                            };
                            add_push(
                                it.queue.as_ref(),
                                it.partition.as_deref(),
                                it.payload.get().as_bytes(),
                                it.transaction_id.as_deref(),
                                it.trace_id.as_deref(),
                                None,
                                block.as_deref(),
                                None,
                                flat,
                                &mut pushes,
                            )?;
                            flat += 1;
                        }
                    } else {
                        let (Some(q), Some(pl)) = (op.queue.as_deref(), op.payload) else {
                            return Ok(fail(
                                "bad_request",
                                "a push operation needs queue and payload",
                            ));
                        };
                        let block = match txn_headers(op.headers.as_ref(), self) {
                            Ok(b) => b,
                            Err(e) => return Ok(fail("bad_request", &e)),
                        };
                        add_push(
                            q,
                            op.partition.as_deref(),
                            pl.get().as_bytes(),
                            op.transaction_id.as_deref(),
                            op.trace_id.as_deref(),
                            None,
                            block.as_deref(),
                            None,
                            flat,
                            &mut pushes,
                        )?;
                        flat += 1;
                    }
                }
                "link" => {
                    if !self.cluster_allows(crate::rsm::effect::VERSION_8) {
                        return Ok(fail(
                            "cluster_version",
                            "link needs every node on a broker that reads catalogue version 8",
                        ));
                    }
                    let (Some(q), Some(from)) = (op.queue.as_deref(), op.from.as_ref()) else {
                        return Ok(fail(
                            "bad_request",
                            "a link operation needs queue and from {partitionId, offset, transactionId}",
                        ));
                    };
                    let Some(ql) = self.qlog_reader.clone() else {
                        return Ok(fail(
                            "bad_request",
                            "link needs the queue log (QUEEN_RAFT_QLOG)",
                        ));
                    };
                    let block = match txn_headers(op.headers.as_ref(), self) {
                        Ok(b) => b,
                        Err(e) => return Ok(fail("bad_request", &e)),
                    };
                    let store = self.store.clone();
                    let tenant = ctx.tenant.clone();
                    let from = LinkFromIn {
                        partition_id: from.partition_id.clone(),
                        queue: from.queue.clone(),
                        partition: from.partition.clone(),
                        offset: from.offset,
                        transaction_id: from.transaction_id.clone(),
                        consumer_group: from.consumer_group.clone(),
                    };
                    let from_group = from
                        .consumer_group
                        .clone()
                        .filter(|g| !g.is_empty())
                        .unwrap_or_else(|| QUEUE_MODE_GROUP.to_string());
                    let resolved = tokio::task::spawn_blocking(move || {
                        resolve_link_source(&store, &ql, &tenant, &from)
                    })
                    .await
                    .map_err(|e| RsmError::Internal(format!("link source task: {e}")))?;
                    let src = match resolved {
                        Ok(src) => src,
                        Err(e) => {
                            let reason = if e.starts_with("source_gone") {
                                "source_gone"
                            } else if e.starts_with("source_mismatch") {
                                "source_mismatch"
                            } else {
                                "bad_request"
                            };
                            return Ok(fail(reason, &e));
                        }
                    };
                    // A credential that may write the target forwards only what
                    // it may read at the source.
                    if super::check_scope(
                        &ctx,
                        Ask::Consume {
                            queue: crate::rsm::route::shown_name(&src.queue),
                            partition: Some(&src.partition),
                            group: &from_group,
                        },
                    )
                    .is_err()
                    {
                        return Ok(fail(
                            "scope_denied",
                            &format!("this credential may not read {}", src.queue),
                        ));
                    }
                    let target_cfg = self.queue_config_of(&ctx.tenant, q).await?;
                    if target_cfg.as_ref().is_some_and(|c| c.is_reader()) {
                        return Ok(fail(
                            "reading_queue",
                            &format!("{q} reads other queues: link into an ordinary queue"),
                        ));
                    }
                    let frame: bytes::Bytes = pack_frames(&[FrameIn {
                        message_id: src.message_id,
                        txn: &src.txn,
                        trace_id: None,
                        producer_sub: None,
                        payload: &[],
                        encrypted: false,
                        headers: block.as_deref(),
                        link: Some(src.link),
                    }])
                    .into();
                    add_push(
                        q,
                        op.partition.as_deref(),
                        &[],
                        Some(&src.txn),
                        None,
                        None,
                        None,
                        Some((src.message_id, frame)),
                        flat,
                        &mut pushes,
                    )?;
                    flat += 1;
                }
                "ack" => {
                    let txn = op.transaction_id.clone().unwrap_or_default();
                    let group = op
                        .consumer_group
                        .clone()
                        .filter(|g| !g.is_empty())
                        .unwrap_or_else(|| QUEUE_MODE_GROUP.to_string());
                    let status = ack_status_of(op.status.as_deref());
                    let lease = op.lease_id.clone().filter(|l| !l.is_empty());
                    if let Some(l) = &lease {
                        hints.push(l.clone());
                    }
                    let pid = match op.partition_id.as_deref().unwrap_or("").parse::<u64>() {
                        Ok(p) => p,
                        Err(_) => {
                            return Ok(fail("bad_request", "partitionId is not a partition id"))
                        }
                    };
                    acks_by_group.entry(group).or_default().push(AckFlat {
                        index: flat,
                        txn: txn.clone(),
                        pid,
                        worker: lease.unwrap_or_default(),
                        status,
                        error: op.error.clone(),
                    });
                    ack_txn.push((flat, txn, status));
                    flat += 1;
                }
                "kv" | "timer" | "timers" => {
                    return Ok(refuse(
                        "bad_request",
                        "kv and timer operations are TOP-LEVEL arrays of the request \
                         (\"kv\":[...], \"timers\":[...]), never elements of `operations`",
                    ))
                }
                "" => {
                    return Ok(refuse(
                        "bad_request",
                        "every transaction operation needs a `type` of push, link or ack",
                    ))
                }
                other => {
                    return Ok(refuse(
                        "bad_request",
                        &format!(
                        "transaction supports only push, link and ack operations, got `{other}`; \
                             kv and timer operations go in the TOP LEVEL `kv` / `timers` arrays"
                    ),
                    ))
                }
            }
        }

        // The binary body's messages take the flat ordinals after the head's
        // operations. `bin_spans`: where each group's messages lie in `pushes`.
        let mut bin_spans: Vec<(usize, usize)> = Vec::with_capacity(bin_groups.len());
        for ((g, blob), frames) in bin_groups.iter().zip(&bin_blobs).zip(&bin_frames) {
            let start = pushes.len();
            for f in frames {
                add_push(
                    g.queue,
                    Some(g.partition),
                    f.payload,
                    Some(f.txn),
                    None,
                    Some((f.id, blob.slice(f.at.clone()))),
                    f.headers,
                    None,
                    flat,
                    &mut pushes,
                )?;
                flat += 1;
            }
            bin_spans.push((start, pushes.len()));
        }

        // The riders take the flat ordinals after the operations (the SQL wire's
        // layout: operations keep their indices, the riders append).
        let kv_base = flat;
        flat += kv_ops.len();
        let timers_base = flat;
        flat += timer_ops.len();
        let positions_base = flat;
        let positions_len = position_ops.len();
        flat += positions_len;

        // The single unambiguous lease hint is every lease-less ack's worker
        // (the JS/Go builders put the pop's leaseId in `requiredLeases`).
        let unique_hint: Option<String> = {
            let mut it = hints.iter();
            match it.next() {
                Some(first) if it.all(|h| h == first) => Some(first.clone()),
                _ => None,
            }
        };

        // 2. The command: one PushCommand per (queue, partition), one ack
        //    target per (pid, group, worker).
        let mut push_cmds: Vec<PushCommand> = Vec::with_capacity(groups.len());
        let mut push_members: Vec<Vec<usize>> = Vec::with_capacity(groups.len());
        for (ordinal, g) in groups.iter().enumerate() {
            let items: Vec<PushItem> = g
                .members
                .iter()
                .map(|&i| PushItem {
                    hash: pushes[i].hash,
                    frame: pushes[i].frame.clone(),
                })
                .collect();
            // Read here, where the frames were just built, not on the cycle
            // thread.
            let links = Links::of(&items);
            push_cmds.push(PushCommand {
                request_id: derived_request_id(ctx.request_id, ordinal as u32),
                tenant: ctx.tenant.clone(),
                queue: g.queue.clone(),
                partition: g.partition.clone(),
                items,
                create_cfg: default_queue_config(&g.queue),
                links,
            });
            push_members.push(g.members.clone());
        }
        // The client's compressed bytes as a partition's stored form, as a
        // framed push does it: when the group is the whole of what this bundle
        // appends to its partition, in order, and its frames go into the log
        // exactly as they came (no producer identity, not a queue that
        // encrypts, no transaction id twice). Anything else is compressed here
        // as before.
        if binary && ctx.producer_sub.is_none() && crate::rsm::qlog::codec::level() > 0 {
            use crate::rsm::qlog::codec;
            let whole = |&(start, end): &(usize, usize)| {
                end > start
                    && push_members
                        .iter()
                        .any(|m| m.len() == end - start && m.iter().copied().eq(start..end))
            };
            let as_sent = bin_groups
                .iter()
                .zip(&bin_blobs)
                .zip(&bin_spans)
                .filter(|((g, _), span)| whole(span) && !encrypted_queues.contains(g.queue))
                .map(|(pair, _)| pair);
            if self.early_codec() {
                for (g, raw) in as_sent {
                    codec::preseed(raw, g.z.to_vec());
                }
            } else if self.offload && *FORWARD_STORED_FORMS {
                // Another node leads: the stored forms travel beside the
                // forwarded command, and the leader files them the same way.
                let forms: Vec<super::StoredForm> = as_sent
                    .map(|(g, raw)| super::StoredForm {
                        key: codec::early_key(raw),
                        raw_len: raw.len() as u32,
                        z: bytes::Bytes::copy_from_slice(g.z),
                    })
                    .collect();
                if !forms.is_empty() {
                    ctx.stored_forms = Some(Arc::new(forms));
                }
            }
        }
        let mut targets: Vec<AckTarget> = Vec::new();
        // A step's finish writes the rows its prepare's engine computed for
        // its acks (`planner/cross.rs`): they are not resolved again (their
        // leases are the step's since its prepare, released by this finish).
        let finishing = matches!(ctx.cross, Some(super::CrossRole::Finish { .. }));
        for (group, mut flats) in acks_by_group.into_iter().filter(|_| !finishing) {
            if let Some(h) = &unique_hint {
                for f in flats.iter_mut().filter(|f| f.worker.is_empty()) {
                    f.worker = h.clone();
                }
            }
            let resolved = self.resolve_acks(&ctx, &group, flats).await?;
            let (t, _per_item, bad) = resolved.map_err(RsmError::Internal)?;
            if let Some(denied) = scope_denial(&bad) {
                return Err(denied);
            }
            if let Some((_, why)) = bad.first() {
                return Ok(fail(
                    "rejected_ack",
                    &format!("QTXN {why}; the transaction rolled back"),
                ));
            }
            targets.extend(t);
        }
        // Dashboard tallies per ack target, taken before the targets move into
        // the command: (queue, ok items, failed items), as the ack path counts.
        let ack_tallies: Vec<(String, u64, u64)> = targets
            .iter()
            .map(|t| {
                let ok = t.items.iter().filter(|i| i.status == AckStatus::Ok).count() as u64;
                (t.queue.clone(), ok, t.items.len() as u64 - ok)
            })
            .collect();

        // A transaction whose KV rider reads is answered at its own position
        // in the log, as a KV call is ([`crate::rsm::kv_reads`]): registered
        // before it is submitted, rendered by apply right after its last
        // effect, the no-op every such transaction logs (`TxnCommand::reads`).
        let reads_kv = kv_ops.iter().any(crate::rsm::planner::kv::KvOp::is_read);
        let kv_registered = reads_kv
            .then(|| {
                crate::rsm::kv_reads::global().register(ctx.request_id, &ctx.tenant, &kv_ops, false)
            })
            .flatten();
        let cmd = Command::Transaction(crate::rsm::batcher::TxnCommand {
            request_id: ctx.request_id,
            tenant: ctx.tenant.clone(),
            pushes: push_cmds,
            acks: targets,
            positional_acks: Vec::new(),
            kv: kv_ops.clone(),
            timers: timer_ops,
            extra_effects: Vec::new(),
            allow_duplicate: false,
            positions: position_ops,
            engine_acks: Default::default(),
        });
        // One group's part of a step across namespaces (`planner/cross.rs`):
        // the transaction travels inside the step's own command.
        let reply = match ctx.cross.clone() {
            None => self.submit(&ctx, cmd).await?,
            Some(role) => {
                let Command::Transaction(t) = &cmd else {
                    return Err(RsmError::Internal("a step's part is a transaction".into()));
                };
                let bytes = postcard::to_allocvec(t)
                    .map_err(|e| RsmError::Internal(format!("a step's part: {e}")))?;
                use crate::rsm::planner::catalog::{CatalogCommand, CatalogOp};
                let (op, prepare, commit) = match role {
                    super::CrossRole::Prepare {
                        step,
                        deadline_us,
                        groups,
                        decider,
                    } => {
                        // Store JSON parts verbatim (wire-compatible with
                        // older nodes) and non-UTF-8 / binary `QTB1` parts as
                        // lossless `"b64:<standard-base64>"` so the resolver
                        // can replay binary cross-steps without U+FFFD
                        // corruption.
                        let body = if req.raw.starts_with(TXN_BINARY_MAGIC)
                            || std::str::from_utf8(&req.raw).is_err()
                        {
                            use base64::Engine as _;
                            format!(
                                "b64:{}",
                                base64::engine::general_purpose::STANDARD.encode(&req.raw)
                            )
                        } else {
                            String::from_utf8_lossy(&req.raw).into_owned()
                        };
                        (
                            CatalogOp::CrossPrepare {
                                step,
                                body,
                                cmd: bytes,
                                deadline_us,
                                groups,
                                decider,
                            },
                            true,
                            false,
                        )
                    }
                    super::CrossRole::Finish { step, commit } => (
                        CatalogOp::CrossFinish {
                            step,
                            commit,
                            cmd: bytes,
                        },
                        false,
                        commit,
                    ),
                };
                let step_cmd = Command::Catalog(CatalogCommand {
                    request_id: ctx.request_id,
                    tenant: ctx.tenant.clone(),
                    op,
                });
                let reply = self.submit(&ctx, step_cmd).await?;
                if prepare {
                    let vote = match reply {
                        Reply::Done { .. } => serde_json::json!({"vote": "yes"}),
                        Reply::Refused(r) if !r.retryable => serde_json::json!({
                            "vote": "no",
                            "reason": r.code,
                            "error": r.message,
                        }),
                        other => return Err(reply_error(other)),
                    };
                    return Ok(super::TxnOut {
                        status: 200,
                        committed: false,
                        body: vote.to_string(),
                    });
                }
                match reply {
                    // Nothing was prepared here, or it finished already.
                    Reply::Done {
                        outcome: crate::rsm::entry::Outcome::Empty,
                        ..
                    } => {
                        return Ok(super::TxnOut {
                            status: 200,
                            committed: commit,
                            body: serde_json::json!({
                                "transactionId": txn_id,
                                "success": commit,
                                "finished": true,
                                "results": [],
                            })
                            .to_string(),
                        })
                    }
                    other => other,
                }
            }
        };
        let out = match reply {
            Reply::Done { outcome, .. } => crate::rsm::batcher::TxnOutcome::from_outcome(&outcome)
                .ok_or_else(|| {
                    RsmError::Internal("transaction got a non-transaction outcome".into())
                })?,
            // A standby takes no transaction: the client retries it, whole,
            // rather than reading a failed one.
            Reply::Refused(r) if r.code == crate::rsm::link::STANDBY_CODE => {
                return Err(RsmError::Standby)
            }
            Reply::Refused(r) => return Ok(fail(&r.code, &r.message)),
            other => return Err(reply_error(other)),
        };

        // A lost `required` KV precondition rolled the whole bundle back: 024's
        // precondition body (failedIndex in the FLAT space, kvReason, version,
        // value), HTTP 200.
        if let Some(f) = &out.kv.failed {
            let detail = crate::rsm::planner::kv::precondition_detail(&kv_ops, f);
            let mut body = serde_json::json!({
                "transactionId": txn_id,
                "success": false,
                "reason": "kv_precondition",
                "error": "QKV a required KV precondition failed; the transaction rolled back",
                "results": [],
                "ok": false,
            });
            if let Ok(v) = serde_json::from_str::<serde_json::Value>(&detail) {
                body["failedIndex"] = v
                    .get("index")
                    .and_then(|x| x.as_u64())
                    .map(|n| serde_json::Value::from(kv_base + n as usize))
                    .unwrap_or(serde_json::Value::Null);
                body["kvReason"] = v.get("reason").cloned().unwrap_or(serde_json::Value::Null);
                body["version"] = v.get("version").cloned().unwrap_or(serde_json::Value::Null);
                body["value"] = v.get("value").cloned().unwrap_or(serde_json::Value::Null);
            }
            return Ok(super::TxnOut {
                status: 200,
                body: body.to_string(),
                committed: false,
            });
        }

        // 3. Render: one result per flat ordinal, the SQL wire's shapes.
        let mut results: Vec<serde_json::Value> = vec![serde_json::Value::Null; flat];
        if !kv_ops.is_empty() {
            let vals = if reads_kv {
                // Rendered by apply at the transaction's own position, never
                // read off this node's state as it is now: that can hold a
                // later command's write (Jepsen W32, G1c). Registered ids are
                // unique (minted here per call, D6).
                let Some(reg) = &kv_registered else {
                    return Err(RsmError::Internal(
                        "txn kv read: the transaction's id was already registered".into(),
                    ));
                };
                match kv::rendered(reg, &ctx).await {
                    Some(answer) => {
                        answer.map_err(|e| RsmError::Internal(format!("txn kv render: {e}")))?
                    }
                    // Committed, but its answer is gone: the outcome is unknown
                    // to the client, never answered from later state.
                    None => return Err(RsmError::Timeout),
                }
            } else {
                // No read: the verdicts alone (024 §6.4).
                let store = self.store.clone();
                let tenant = ctx.tenant.clone();
                let ops2 = kv_ops.clone();
                let pre = out.kv.results.clone();
                let now = wall_micros();
                tokio::task::spawn_blocking(move || {
                    store.read(|r| {
                        crate::rsm::planner::kv::render_call(r, &tenant, &ops2, &pre, now)
                    })
                })
                .await
                .map_err(|e| RsmError::Internal(format!("txn kv render: {e}")))?
                .map_err(|e| RsmError::Internal(format!("txn kv render: {e}")))?
            };
            for (i, v) in vals.into_iter().enumerate() {
                let mut obj = match v {
                    serde_json::Value::Object(m) => m,
                    other => {
                        let mut m = serde_json::Map::new();
                        m.insert("result".to_string(), other);
                        m
                    }
                };
                obj.insert("opIndex".to_string(), serde_json::Value::from(i));
                obj.insert("index".to_string(), serde_json::Value::from(kv_base + i));
                obj.insert("type".to_string(), serde_json::Value::String("kv".into()));
                results[kv_base + i] = serde_json::Value::Object(obj);
            }
        }
        // With `short` (the binary body's flag) the pushes' and the acks'
        // results are counted, not rendered: the client built the messages and
        // their ids itself, and a committed bundle settled every ack.
        let mut verdict_mid: Vec<Option<String>> = vec![None; pushes.len()];
        let mut stored = 0usize;
        for (g, members) in push_members.iter().enumerate() {
            for (k, &i) in members.iter().enumerate() {
                let created = matches!(
                    out.pushes.get(g).and_then(|o| o.items.get(k)),
                    Some(PushVerdict::Created { .. })
                );
                stored += created as usize;
                if short {
                    continue;
                }
                verdict_mid[i] = Some(pushes[i].message_id.clone());
                // A committed bundle's only duplicate is a link the partition
                // already held: done, as asked.
                let link = crate::frames::all_links(&pushes[i].frame);
                let mut r = serde_json::json!({
                    "index": pushes[i].flat,
                    "type": if link { "link" } else { "push" },
                    "success": created || link,
                    "transactionId": pushes[i].txn,
                    "messageId": pushes[i].message_id,
                    "queueName": pushes[i].queue,
                });
                if link && !created {
                    r["duplicate"] = serde_json::Value::Bool(true);
                }
                results[pushes[i].flat] = r;
            }
        }
        for p in pushes.iter().filter(|_| !short) {
            if let Some(leader) = p.follower_of {
                results[p.flat] = serde_json::json!({
                    "index": p.flat,
                    "type": "push",
                    "success": true,
                    "transactionId": p.txn,
                    "messageId": verdict_mid[leader].clone().unwrap_or_default(),
                    "queueName": p.queue,
                    "duplicate": true,
                });
            }
        }
        for (i, v) in out.timers.iter().enumerate() {
            let mut obj = match v.clone() {
                serde_json::Value::Object(m) => m,
                other => {
                    let mut m = serde_json::Map::new();
                    m.insert("result".to_string(), other);
                    m
                }
            };
            obj.insert("opIndex".to_string(), serde_json::Value::from(i));
            obj.insert(
                "index".to_string(),
                serde_json::Value::from(timers_base + i),
            );
            obj.insert(
                "type".to_string(),
                serde_json::Value::String("timer".into()),
            );
            if timers_base + i < results.len() {
                results[timers_base + i] = serde_json::Value::Object(obj);
            }
        }
        let txn_dlq = ack_txn
            .iter()
            .filter(|(_, _, st)| matches!(st, AckStatus::Dlq))
            .count() as u64;
        let acked = ack_txn.len();
        for (i, txn, status) in ack_txn.into_iter().filter(|_| !short) {
            results[i] = serde_json::json!({
                "index": i,
                "type": "ack",
                "success": true,
                "transactionId": txn,
                "error": serde_json::Value::Null,
                "dlq": matches!(status, AckStatus::Dlq),
            });
        }
        for i in 0..positions_len {
            results[positions_base + i] = serde_json::json!({
                "index": positions_base + i,
                "opIndex": i,
                "type": "position",
                "success": true,
            });
        }
        // Dashboard counters (data.rs ≈6090): one transaction, and one per
        // distinct queue it pushed to; its DLQ filings. And per queue what it
        // stored and settled, which a push or an ack call would have counted:
        // without them a pipeline that acks and forwards in one transaction
        // shows pops never acked upstream and acks never pushed downstream.
        if let Some(m) = crate::metrics::global() {
            m.transactions
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let mut seen: std::collections::HashSet<&str> = std::collections::HashSet::new();
            for p in &pushes {
                if seen.insert(p.queue.as_str()) {
                    m.per_queue.add_transaction(&ctx.tenant, &p.queue);
                }
            }
            for (g, members) in push_members.iter().enumerate() {
                let stored = members
                    .iter()
                    .enumerate()
                    .filter(|&(k, _)| {
                        matches!(
                            out.pushes.get(g).and_then(|o| o.items.get(k)),
                            Some(PushVerdict::Created { .. })
                        )
                    })
                    .count() as u64;
                if let Some(&first) = members.first() {
                    m.per_queue
                        .add_pushed(&ctx.tenant, &pushes[first].queue, stored);
                }
            }
            for (q, ok, failed) in &ack_tallies {
                m.per_queue.add_settled(&ctx.tenant, q, *ok, *failed);
            }
            if txn_dlq > 0 {
                m.dlq_moved
                    .fetch_add(txn_dlq, std::sync::atomic::Ordering::Relaxed);
            }
        }
        let body = if short {
            results.retain(|r| !r.is_null());
            serde_json::json!({
                "transactionId": txn_id,
                "success": true,
                "results": results,
                "pushed": stored,
                "duplicate": pushes.len() - stored,
                "acked": acked,
            })
        } else {
            serde_json::json!({
                "transactionId": txn_id,
                "success": true,
                "results": results,
            })
        };
        Ok(super::TxnOut {
            status: 200,
            body: body.to_string(),
            committed: true,
        })
    }
}

// ---------------------------------------------------------------------------
// Push
// ---------------------------------------------------------------------------

/// The frame codec stores a transaction id behind a u16 length
/// (`frames::pack_frames`), so the push paths
/// enforce the limit themselves: a longer id
/// packs a frame whose declared txn length is truncated — a `debug_assert`
/// panic in debug, a corrupt stored frame in release (found by W7 fuzzing).
const MAX_TXN_BYTES: usize = u16::MAX as usize;

pub(crate) fn txn_too_long(txn: Option<&str>) -> bool {
    txn.is_some_and(|t| t.len() > MAX_TXN_BYTES)
}

/// First bytes of a binary push body ([`RaftFacade::push_binary`]).
pub(crate) const PUSH_BINARY_MAGIC: &[u8] = b"QPB1";
/// Binary push flag: the body is zstd-compressed.
pub(crate) const PUSH_BINARY_ZSTD: u8 = 1;
/// Binary push flag: answer with the counts only.
pub(crate) const PUSH_BINARY_SHORT: u8 = 2;
/// Binary push flag: every item carries a transactionId.
pub(crate) const PUSH_BINARY_TXN: u8 = 4;
/// Binary push flag: every group is the client's own frames, compressed.
pub(crate) const PUSH_BINARY_FRAMES: u8 = 8;
/// `QUEEN_PUSH_FORWARD_STORED` (default on): a node that does not lead sends a
/// framed push's compressed groups beside the command it forwards.
static FORWARD_STORED_FORMS: std::sync::LazyLock<bool> =
    std::sync::LazyLock::new(|| crate::config::env_bool("QUEEN_PUSH_FORWARD_STORED", true));
/// Largest uncompressed binary push body accepted.
const PUSH_BINARY_MAX_RAW: usize = 256 * 1024 * 1024;
/// First bytes of a binary transaction body ([`RaftFacade::txn_impl`]).
pub(crate) const TXN_BINARY_MAGIC: &[u8] = b"QTB1";
/// Binary transaction flag: the answer leaves out the pushes' and the acks'
/// results and counts them; the riders' results stay, with their flat indices.
pub(crate) const TXN_BINARY_SHORT: u8 = 2;

/// One group of a body made of client-built frames ([`frame_groups`]).
struct FrameGroup<'a> {
    queue: &'a str,
    partition: &'a str,
    count: usize,
    /// The group's frames as the client compressed them: one zstd frame.
    z: &'a [u8],
}

/// One frame of a decompressed group ([`client_frames`]).
struct ClientFrame<'a> {
    id: [u8; 16],
    txn: &'a str,
    payload: &'a [u8],
    /// The frame's headers block, when it carries one (flag 8).
    headers: Option<&'a [u8]>,
    /// Where the whole frame lies in its group's bytes.
    at: std::ops::Range<usize>,
}

fn wire_take<'a>(b: &'a [u8], p: &mut usize, n: usize) -> Result<&'a [u8], String> {
    let end = p.checked_add(n).ok_or_else(|| "truncated".to_string())?;
    let s = b.get(*p..end).ok_or_else(|| "truncated".to_string())?;
    *p = end;
    Ok(s)
}

fn wire_u16(b: &[u8], p: &mut usize) -> Result<usize, String> {
    Ok(u16::from_le_bytes(wire_take(b, p, 2)?.try_into().expect("2 bytes")) as usize)
}

fn wire_u32(b: &[u8], p: &mut usize) -> Result<usize, String> {
    Ok(u32::from_le_bytes(wire_take(b, p, 4)?.try_into().expect("4 bytes")) as usize)
}

/// The groups of client-built frames that a binary push
/// ([`PUSH_BINARY_FRAMES`]) and a binary transaction ([`TXN_BINARY_MAGIC`])
/// carry, read from `body` at `*p`:
///
/// ```text
/// u32 groups | per group: u16 len, queue | u16 len, partition | u32 n | u32 z_len | z
/// ```
///
/// `z` is ONE zstd frame of the group's `n` frames. Each group is decompressed
/// by the codec's own decoder, the one every later read of it uses. Returns
/// the groups, their decompressed bytes, and what those weigh.
#[allow(clippy::type_complexity)]
fn frame_groups<'a>(
    body: &'a [u8],
    p: &mut usize,
) -> Result<(Vec<FrameGroup<'a>>, Vec<bytes::Bytes>, usize), String> {
    use crate::rsm::qlog::codec;
    let n_groups = wire_u32(body, p)?;
    let mut groups: Vec<FrameGroup<'a>> = Vec::with_capacity(n_groups.min(1024));
    let mut blobs: Vec<bytes::Bytes> = Vec::with_capacity(n_groups.min(1024));
    let mut weight = 2usize;
    for _ in 0..n_groups {
        let n = wire_u16(body, p)?;
        let queue = std::str::from_utf8(wire_take(body, p, n)?).map_err(|_| "queue".to_string())?;
        let n = wire_u16(body, p)?;
        let partition =
            std::str::from_utf8(wire_take(body, p, n)?).map_err(|_| "partition".to_string())?;
        let count = wire_u32(body, p)?;
        let n = wire_u32(body, p)?;
        let z = wire_take(body, p, n)?;
        if zstd::zstd_safe::find_frame_compressed_size(z).ok() != Some(z.len()) {
            return Err("a group is not exactly one zstd frame".into());
        }
        // The size the frame declares is checked before it is inflated.
        if let Ok(Some(declared)) = zstd::zstd_safe::get_frame_content_size(z) {
            if (weight as u64).saturating_add(declared) > PUSH_BINARY_MAX_RAW as u64 {
                return Err("the uncompressed body is too large".into());
            }
        }
        let raw = codec::decompress(z).map_err(|e| format!("zstd: {e}"))?;
        weight = weight.saturating_add(raw.len());
        if weight > PUSH_BINARY_MAX_RAW {
            return Err("the uncompressed body is too large".into());
        }
        groups.push(FrameGroup {
            queue,
            partition,
            count,
            z,
        });
        blobs.push(bytes::Bytes::from(raw));
    }
    Ok((groups, blobs, weight))
}

/// What the groups of a framed body declare they inflate to (each zstd
/// frame's content size, which the codec's decoder requires), read from
/// `p` without inflating anything: what admission charges up front.
fn frame_groups_declared(body: &[u8], mut p: usize) -> Result<usize, String> {
    let p = &mut p;
    let n_groups = wire_u32(body, p)?;
    let mut total = 2usize;
    for _ in 0..n_groups {
        let n = wire_u16(body, p)?;
        wire_take(body, p, n)?;
        let n = wire_u16(body, p)?;
        wire_take(body, p, n)?;
        wire_u32(body, p)?;
        let n = wire_u32(body, p)?;
        let z = wire_take(body, p, n)?;
        let declared = match zstd::zstd_safe::get_frame_content_size(z) {
            Ok(Some(d)) => d.min(usize::MAX as u64) as usize,
            _ => return Err("a group's zstd frame does not declare its size".into()),
        };
        total = total.saturating_add(declared);
        if total > PUSH_BINARY_MAX_RAW {
            return Err("the uncompressed body is too large".into());
        }
    }
    Ok(total)
}

/// The `count` frames of one decompressed group, each checked: the storage
/// layout with no flags, a version-7 message id, a transaction id, and one
/// JSON document as payload; and nothing after the last frame.
fn client_frames(raw: &[u8], count: usize) -> Result<Vec<ClientFrame<'_>>, String> {
    let mut frames = Vec::with_capacity(count.min(4096));
    let mut p = 0usize;
    for _ in 0..count {
        let start = p;
        let n = wire_u32(raw, &mut p)?;
        let b = wire_take(raw, &mut p, n)?;
        // No flag but the headers one (catalogue version 8): a client never
        // sends a trace id, a producer, an encrypted payload or a link.
        if b.len() < 19 || (b[0] & !FRAME_FLAG_HEADERS) != 0 {
            return Err("a frame is malformed or carries flags".into());
        }
        let id: [u8; 16] = b[1..17].try_into().expect("16 bytes");
        if id[6] >> 4 != 7 || id[8] & 0xc0 != 0x80 {
            return Err("a message id is not a version-7 UUID".into());
        }
        let tl = u16::from_le_bytes([b[17], b[18]]) as usize;
        let txn = b.get(19..19 + tl).ok_or_else(|| "truncated".to_string())?;
        let txn = std::str::from_utf8(txn).map_err(|_| "transactionId".to_string())?;
        if txn.is_empty() || txn.len() > MAX_TXN_BYTES {
            return Err("a transactionId is empty or exceeds the limit".into());
        }
        let mut at = 19 + tl;
        let mut headers = None;
        if b[0] & FRAME_FLAG_HEADERS != 0 {
            let hl = b
                .get(at..at + 2)
                .map(|h| u16::from_le_bytes([h[0], h[1]]) as usize)
                .ok_or_else(|| "truncated".to_string())?;
            let block = b
                .get(at + 2..at + 2 + hl)
                .ok_or_else(|| "truncated".to_string())?;
            check_header_block(block)?;
            headers = Some(block);
            at += 2 + hl;
        }
        let payload = &b[at..];
        if !is_json(payload) {
            return Err("a payload is not one JSON document".into());
        }
        frames.push(ClientFrame {
            id,
            txn,
            payload,
            headers,
            at: start..p,
        });
    }
    if p != raw.len() {
        return Err("a group holds more bytes than its frames".into());
    }
    Ok(frames)
}

/// A transaction push's headers, checked: `Ok(None)` for none.
fn txn_headers(v: Option<&serde_json::Value>, f: &RaftFacade) -> Result<Option<Vec<u8>>, String> {
    match v {
        None | Some(serde_json::Value::Null) => Ok(None),
        Some(h) => {
            let block = crate::frames::check_headers(h)?;
            if block.is_empty() {
                Ok(None)
            } else if !f.cluster_allows(crate::rsm::effect::VERSION_8) {
                Err("headers need every node on a broker that reads catalogue version 8".into())
            } else {
                Ok(Some(block))
            }
        }
    }
}

/// The answer to headers, a reading queue, a filtered group or a `link`
/// before every member reads catalogue version 8.
pub(crate) fn headers_need_version_8() -> RsmError {
    RsmError::Rejected {
        code: "cluster_version".into(),
        message: "headers, reading queues, filtered groups and link need every node on a broker that reads catalogue version 8; upgrade the cluster first".into(),
    }
}

/// The headers flag of a stored frame (`crate::frames`), the one flag a
/// client's frame may carry.
const FRAME_FLAG_HEADERS: u8 = 8;

/// A client's headers block, checked as a JSON push's headers are: it decodes,
/// in name order, with names a client may set, within the limits.
fn check_header_block(block: &[u8]) -> Result<(), String> {
    let pairs = crate::frames::decode_headers(block)
        .ok_or_else(|| "a headers block is malformed".to_string())?;
    let mut obj = serde_json::Map::new();
    for (k, v) in &pairs {
        obj.insert(
            (*k).to_string(),
            serde_json::Value::String((*v).to_string()),
        );
    }
    let again = crate::frames::check_headers(&serde_json::Value::Object(obj))
        .map_err(|e| format!("headers: {e}"))?;
    if again.as_slice() != block {
        return Err("a headers block is not in name order".into());
    }
    Ok(())
}

// `pub(crate)` for the W7 fuzz entry point (`crate::fuzzing::push_body`).
#[derive(Deserialize)]
pub(crate) struct PushBodyIn<'a> {
    #[serde(borrow)]
    pub(crate) items: Vec<PushItemIn<'a>>,
}

#[derive(Deserialize)]
pub(crate) struct PushItemIn<'a> {
    #[serde(borrow)]
    pub(crate) queue: std::borrow::Cow<'a, str>,
    #[serde(borrow, default, deserialize_with = "opt_cow::deserialize")]
    pub(crate) partition: Option<std::borrow::Cow<'a, str>>,
    #[serde(borrow)]
    pub(crate) payload: &'a RawValue,
    #[serde(
        borrow,
        default,
        deserialize_with = "opt_cow::deserialize",
        rename = "transactionId"
    )]
    pub(crate) transaction_id: Option<std::borrow::Cow<'a, str>>,
    #[serde(
        borrow,
        default,
        deserialize_with = "opt_cow::deserialize",
        rename = "traceId"
    )]
    pub(crate) trace_id: Option<std::borrow::Cow<'a, str>>,
    /// `{name: value}` strings (catalogue version 8, `crate::frames`).
    #[serde(default)]
    pub(crate) headers: Option<serde_json::Value>,
}

/// One input item, receiver-resolved: its original index, minted id, txn, queue,
/// partition, and the packed frame + dedup hash. A follower (an intra-request
/// same-txn duplicate) carries no frame and points at its leader.
struct PushResolved {
    message_id: String,
    txn: String,
    /// Shared by the consecutive items of one partition.
    queue: Arc<str>,
    partition: Arc<str>,
    /// `None` for a survivor; `Some(leader index into the flat results)` for an
    /// intra-request follower.
    follower_of: Option<usize>,
    hash: [u8; 16],
    frame: bytes::Bytes,
}

/// The most items one push may carry (`QUEEN_PUSH_MAX_ITEMS`, default
/// 10,000); more is refused `too_many_items` (400).
fn push_max_items() -> usize {
    static V: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *V.get_or_init(|| {
        std::env::var("QUEEN_PUSH_MAX_ITEMS")
            .ok()
            .and_then(|v| v.trim().parse::<usize>().ok())
            .filter(|n| *n > 0)
            .unwrap_or(10_000)
    })
}

/// One push item as its parser left it: borrowed from the JSON body of the
/// route, or from the records of [`Rsm::push_records`].
pub(crate) struct PushInput<'a> {
    pub(crate) queue: &'a str,
    pub(crate) partition: Option<&'a str>,
    pub(crate) payload: &'a [u8],
    /// The client's `transactionId`; `None` mints one from the message id.
    pub(crate) txn: Option<&'a str>,
    /// The item as a frame the client already built ([`RaftFacade::push_binary`]).
    pub(crate) prebuilt: Option<Prebuilt<'a>>,
    /// The message's headers block, checked (`crate::frames::check_headers`).
    pub(crate) headers: Option<std::borrow::Cow<'a, [u8]>>,
}

/// A message the client framed itself: its id, its transaction id and the
/// whole frame, checked by the receiver.
#[derive(Clone)]
pub(crate) struct Prebuilt<'a> {
    pub(crate) id: [u8; 16],
    pub(crate) txn: &'a str,
    /// A slice of the group's one buffer: shared, never copied per message.
    pub(crate) frame: bytes::Bytes,
    /// No other item of the request carries this transaction id.
    pub(crate) unique: bool,
    /// A link the broker made (a reader's catch-up): its names are left to
    /// the planner, which judges them as it judges a live link's.
    pub(crate) link: bool,
}

/// Whether `payload` is exactly one JSON document.
fn is_json(payload: &[u8]) -> bool {
    serde_json::from_slice::<serde::de::IgnoredAny>(payload).is_ok()
}

/// The JSON one route item adds around its payload, queue and partition
/// (`{"queue":"","partition":"","payload":},`): what [`Rsm::push_records`]
/// charges admission per record so it meets the route's budget.
const PUSH_ITEM_JSON_BYTES: usize = 40;

/// A per-item verdict, in input order. `message_id` is set only when it is not
/// the one minted for the item: the original id of a duplicate, a follower's
/// leader's id.
#[derive(Clone)]
struct PushVerdictOut {
    status: &'static str,
    offset: Option<u64>,
    message_id: Option<String>,
    /// Why an item is `error`, when the planner said (a push into a reading
    /// queue, a name too long): rendered as the item's `error`.
    error: Option<String>,
}

impl RaftFacade {
    /// Resolve the replicated queue encryption policy. The read is kept off the
    /// async runtime because an
    /// LMDB page fault is blocking I/O (I15).
    /// One queue's committed config, `None` when the queue does not exist.
    pub(crate) async fn queue_config_of(
        &self,
        tenant: &str,
        queue: &str,
    ) -> Result<Option<crate::rsm::effect::QueueConfig>, RsmError> {
        super::check_read_names(tenant, queue, None)?;
        let store = self.store.clone();
        let (tenant, queue) = (tenant.to_string(), queue.to_string());
        tokio::task::spawn_blocking(move || store.read(|r| r.queue(&tenant, &queue)))
            .await
            .map_err(|e| RsmError::Internal(format!("queue config read task: {e}")))?
            .map_err(|e| {
                if e.retryable() {
                    RsmError::Retry { leader_hint: None }
                } else {
                    RsmError::Internal(format!("queue config read: {e}"))
                }
            })
    }

    async fn encrypted_queues(
        &self,
        tenant: &str,
        queues: std::collections::BTreeSet<String>,
    ) -> Result<std::collections::BTreeSet<String>, RsmError> {
        // Every push and transaction names its queues here first, whether or
        // not this node encrypts: one answer for a name too long either way.
        for queue in &queues {
            super::check_read_names(tenant, queue, None)?;
        }
        if queues.is_empty() || !self.encryption.is_enabled() {
            return Ok(std::collections::BTreeSet::new());
        }
        let store = self.store.clone();
        let tenant = tenant.to_string();
        tokio::task::spawn_blocking(move || {
            store.read(|r| {
                let mut enabled = std::collections::BTreeSet::new();
                for queue in queues {
                    if r.queue(&tenant, &queue)?
                        .is_some_and(|cfg| cfg.encryption_enabled)
                    {
                        enabled.insert(queue);
                    }
                }
                Ok(enabled)
            })
        })
        .await
        .map_err(|e| RsmError::Internal(format!("queue encryption read task: {e}")))?
        .map_err(|e| {
            if e.retryable() {
                RsmError::Retry { leader_hint: None }
            } else {
                RsmError::Internal(format!("queue encryption read: {e}"))
            }
        })
    }

    /// Encrypt one JSON payload when the replicated queue policy requires it.
    /// Crypto failure follows the established Queen contract: log and store
    /// plaintext rather than acknowledging a message that was not stored.
    fn encode_payload(&self, encrypt: bool, raw: &[u8], queue: &str) -> (Vec<u8>, bool) {
        if encrypt {
            if let Some(payload) = self.encryption.encrypt(raw) {
                return (payload, true);
            }
            tracing::warn!(target: "push", queue, "encryption failed; stored plaintext");
        }
        (raw.to_vec(), false)
    }

    /// Apply the same queue-at-rest policy to scheduled messages. The timer
    /// row stores a fully packed frame, so encryption happens before planning
    /// and the eventual fire remains deterministic.
    fn encrypt_timer_ops(
        &self,
        ops: &mut [TimerOp],
        encrypted_queues: &std::collections::BTreeSet<String>,
    ) -> Result<(), String> {
        for op in ops {
            let TimerOp::Schedule(schedule) = op else {
                continue;
            };
            if !encrypted_queues.contains(&schedule.queue) {
                continue;
            }
            if schedule.encrypted {
                return Err(format!(
                    "queue `{}` encrypts at rest, so `encrypted` is set by the broker and must not be supplied",
                    schedule.queue
                ));
            }
            let packed = {
                let frames = unpack_frames_ref(&schedule.frame)
                    .ok_or_else(|| "the prepared timer frame is malformed".to_string())?;
                let frame = frames
                    .first()
                    .ok_or_else(|| "the prepared timer frame is empty".to_string())?;
                let (payload, encrypted) =
                    self.encode_payload(true, frame.payload, &schedule.queue);
                schedule.encrypted = encrypted;
                pack_frames(&[FrameIn {
                    message_id: frame.message_id,
                    txn: frame.txn,
                    trace_id: frame.trace_id,
                    producer_sub: frame.producer_sub,
                    payload: &payload,
                    encrypted,
                    // Headers are never encrypted: they go as they came.
                    headers: frame.headers,
                    link: None,
                }])
            };
            schedule.frame = packed;
        }
        Ok(())
    }

    /// Admission (crate::rsm::admit) for callers the HTTP edge did not admit,
    /// BEFORE the parse: a push that must wait holds only its raw body, never
    /// its parsed items and frames. Held for the whole push (parse, pack,
    /// submit, replies), sized by the raw body. Pushes bypass `submit`, so this
    /// is their only facade gate.
    async fn admit_push(
        &self,
        bytes: usize,
    ) -> Result<Option<crate::rsm::admit::Admitted>, RsmError> {
        match self.admit.filter(|_| !crate::rsm::admit::pre_admitted()) {
            Some(gate) => Ok(Some(gate.admit(bytes).await.map_err(|o| {
                RsmError::Overloaded {
                    retry_after_s: o.retry_after_s,
                }
            })?)),
            None => Ok(None),
        }
    }

    async fn push_impl(&self, ctx: ReqCtx, req: PushReq) -> Result<PushOut, RsmError> {
        // PERF-J: the push-only HTTP-boundary split. `t_prep` covers the
        // pre-submit work (parse + resolve + pack); `submit_ns` accumulates the
        // `cmd_tx.send` await (channel back-pressure, which `arrival_to_proposed`
        // cannot see because it stamps just before the send).
        if req.raw.starts_with(PUSH_BINARY_MAGIC) {
            return self.push_binary(ctx, &req.raw).await;
        }
        let _admitted = self.admit_push(req.raw.len()).await?;
        let t_prep = crate::rsm::timing::stamp();
        let body: PushBodyIn =
            serde_json::from_slice(&req.raw).map_err(|e| RsmError::Rejected {
                code: "bad_body".into(),
                message: format!("bad push body: {e}"),
            })?;
        if body.items.is_empty() {
            return Ok(PushOut { body: "[]".into() });
        }
        if let Some(bad) = body
            .items
            .iter()
            .position(|it| txn_too_long(it.transaction_id.as_deref()))
        {
            return Err(RsmError::Rejected {
                code: "bad_body".into(),
                message: format!(
                    "bad push body: transactionId of item {bad} exceeds the {MAX_TXN_BYTES}-byte limit"
                ),
            });
        }
        let mut blocks: Vec<Option<Vec<u8>>> = Vec::with_capacity(body.items.len());
        for (i, it) in body.items.iter().enumerate() {
            blocks.push(match &it.headers {
                None | Some(serde_json::Value::Null) => None,
                Some(h) => {
                    let block =
                        crate::frames::check_headers(h).map_err(|e| RsmError::Rejected {
                            code: "bad_body".into(),
                            message: format!("bad push body: headers of item {i}: {e}"),
                        })?;
                    if block.is_empty() {
                        None
                    } else if !self.cluster_allows(crate::rsm::effect::VERSION_8) {
                        return Err(headers_need_version_8());
                    } else {
                        Some(block)
                    }
                }
            });
        }
        let inputs: Vec<PushInput<'_>> = body
            .items
            .iter()
            .zip(&blocks)
            .map(|(it, block)| PushInput {
                queue: it.queue.as_ref(),
                partition: it.partition.as_deref(),
                payload: it.payload.get().as_bytes(),
                txn: it.transaction_id.as_deref(),
                prebuilt: None,
                headers: block.as_deref().map(std::borrow::Cow::Borrowed),
            })
            .collect();
        let (resolved, out) = self.push_inputs(&ctx, &inputs, t_prep, false, None).await?;
        Ok(PushOut {
            body: render_push(&resolved, &out),
        })
    }

    /// The binary push body, an alternative to the JSON one on the same route
    /// (a JSON body starts with `{`, this one with [`PUSH_BINARY_MAGIC`]):
    ///
    /// ```text
    /// "QPB1" | u8 flags | [u32 raw_len, when FLAG_ZSTD] | body
    /// body:  u32 groups | per group: u16 len, queue | u16 len, partition | u32 n
    ///        | n x ([u16 len, transactionId, when FLAG_TXN] | u32 len, payload)
    /// ```
    ///
    /// All integers little-endian. `flags`: [`PUSH_BINARY_ZSTD`] = the body is
    /// one zstd frame of `raw_len` bytes; [`PUSH_BINARY_SHORT`] = answer with
    /// the counts only, not one object per message; [`PUSH_BINARY_TXN`] = every
    /// item carries its `transactionId` (empty = the broker mints it). No
    /// `traceId`. Same admission, same commands and same verdicts as the JSON
    /// body.
    ///
    /// A payload must be one JSON document, as in the JSON body, and is checked.
    /// With [`PUSH_BINARY_FRAMES`] the body is [`RaftFacade::push_frames`]'s.
    ///
    /// [`PUSH_BINARY_ZSTD`] and [`PUSH_BINARY_FRAMES`] together are refused. A
    /// framed body is already compressed, group by group, and each group's
    /// frame declares what it holds; compressed again as a whole, the groups
    /// and those sizes are hidden inside the outer frame. What a body weighs
    /// uncompressed has to be readable from its headers: the proxy limits a
    /// tenant on it without inflating anything.
    async fn push_binary(&self, ctx: ReqCtx, raw: &[u8]) -> Result<PushOut, RsmError> {
        fn bad(m: &str) -> RsmError {
            RsmError::Rejected {
                code: "bad_body".into(),
                message: format!("bad push body: {m}"),
            }
        }
        fn take<'a>(b: &'a [u8], p: &mut usize, n: usize) -> Result<&'a [u8], RsmError> {
            let end = p.checked_add(n).ok_or_else(|| bad("truncated"))?;
            let s = b.get(*p..end).ok_or_else(|| bad("truncated"))?;
            *p = end;
            Ok(s)
        }
        fn u16le(b: &[u8], p: &mut usize) -> Result<usize, RsmError> {
            Ok(u16::from_le_bytes(take(b, p, 2)?.try_into().expect("2 bytes")) as usize)
        }
        fn u32le(b: &[u8], p: &mut usize) -> Result<usize, RsmError> {
            Ok(u32::from_le_bytes(take(b, p, 4)?.try_into().expect("4 bytes")) as usize)
        }
        let mut p = PUSH_BINARY_MAGIC.len();
        let flags = *raw.get(p).ok_or_else(|| bad("truncated"))?;
        p += 1;
        if flags & PUSH_BINARY_ZSTD != 0 && flags & PUSH_BINARY_FRAMES != 0 {
            return Err(bad(
                "flags 1 and 8 together: a framed body is already compressed, group by group",
            ));
        }
        let inflated;
        // Admission for the inflated size, taken BEFORE inflating: the edge
        // charged the compressed bytes it received (`pre_admitted`), so only
        // what the body grows by is taken here; without an edge charge, all
        // of it.
        let mut inflate_admitted: Option<crate::rsm::admit::Admitted> = None;
        let body: &[u8] = if flags & PUSH_BINARY_ZSTD != 0 {
            let raw_len = u32le(raw, &mut p)?;
            if raw_len > PUSH_BINARY_MAX_RAW {
                return Err(bad("the uncompressed body is too large"));
            }
            if let Some(gate) = self.admit {
                let extra = if crate::rsm::admit::pre_admitted() {
                    raw_len.saturating_sub(raw.len())
                } else {
                    raw_len
                };
                if extra > 0 {
                    inflate_admitted =
                        Some(gate.admit(extra).await.map_err(|o| RsmError::Overloaded {
                            retry_after_s: o.retry_after_s,
                        })?);
                }
            }
            inflated = zstd::bulk::decompress(&raw[p..], raw_len)
                .map_err(|e| bad(&format!("zstd: {e}")))?;
            &inflated
        } else {
            &raw[p..]
        };
        if flags & PUSH_BINARY_FRAMES != 0 {
            return self.push_frames(ctx, body, flags).await;
        }
        let _admitted = if inflate_admitted.is_some() {
            None
        } else {
            self.admit_push(body.len()).await?
        };
        let t_prep = crate::rsm::timing::stamp();
        let mut p = 0usize;
        let groups = u32le(body, &mut p)?;
        let mut inputs: Vec<PushInput<'_>> = Vec::new();
        for _ in 0..groups {
            let n = u16le(body, &mut p)?;
            let queue = std::str::from_utf8(take(body, &mut p, n)?).map_err(|_| bad("queue"))?;
            let n = u16le(body, &mut p)?;
            let partition =
                std::str::from_utf8(take(body, &mut p, n)?).map_err(|_| bad("partition"))?;
            let count = u32le(body, &mut p)?;
            inputs.reserve(count.min(65_536));
            for _ in 0..count {
                let txn = if flags & PUSH_BINARY_TXN != 0 {
                    let n = u16le(body, &mut p)?;
                    let t = std::str::from_utf8(take(body, &mut p, n)?)
                        .map_err(|_| bad("transactionId"))?;
                    if t.len() > MAX_TXN_BYTES {
                        return Err(bad("a transactionId exceeds the limit"));
                    }
                    (!t.is_empty()).then_some(t)
                } else {
                    None
                };
                let n = u32le(body, &mut p)?;
                let payload = take(body, &mut p, n)?;
                if !is_json(payload) {
                    return Err(bad("a payload is not one JSON document"));
                }
                inputs.push(PushInput {
                    queue,
                    partition: Some(partition),
                    payload,
                    txn,
                    prebuilt: None,
                    headers: None,
                });
            }
        }
        if inputs.is_empty() {
            return Ok(PushOut { body: "[]".into() });
        }
        let (resolved, out) = self.push_inputs(&ctx, &inputs, t_prep, false, None).await?;
        if flags & PUSH_BINARY_SHORT != 0 {
            return Ok(PushOut {
                body: render_push_counts(&out, ctx.push_refusals),
            });
        }
        Ok(PushOut {
            body: render_push(&resolved, &out),
        })
    }

    /// The binary push body with [`PUSH_BINARY_FRAMES`]: every group is the
    /// client's own frames (`crate::frames`: message id, transaction id,
    /// payload), compressed by the client as ONE zstd frame:
    ///
    /// ```text
    /// u32 groups | per group: u16 len, queue | u16 len, partition | u32 n | u32 z_len | z
    /// ```
    ///
    /// Each group is decompressed and every frame checked here (layout, a
    /// version-7 id, the transaction id, one JSON document as payload). When
    /// nothing has to be added to the frames (no producer identity, not a queue
    /// that encrypts, no transaction id twice), the client's compressed bytes go
    /// to the queue-log codec as the group's stored form ([`codec::preseed`]):
    /// this node does not compress them again, and ships them to its
    /// followers as they are.
    async fn push_frames(
        &self,
        mut ctx: ReqCtx,
        body: &[u8],
        flags: u8,
    ) -> Result<PushOut, RsmError> {
        use crate::rsm::qlog::codec;
        fn bad(m: &str) -> RsmError {
            RsmError::Rejected {
                code: "bad_body".into(),
                message: format!("bad push body: {m}"),
            }
        }
        // 0. Admission for what the groups say they inflate to, before any
        // is inflated: the edge charged only the compressed body
        // (`pre_admitted`), so the growth is taken here; without an edge
        // charge, all of it.
        let declared = frame_groups_declared(body, 0).map_err(|m| bad(&m))?;
        let _admitted = match self.admit {
            Some(gate) => {
                let extra = if crate::rsm::admit::pre_admitted() {
                    declared.saturating_sub(body.len())
                } else {
                    declared
                };
                if extra > 0 {
                    Some(gate.admit(extra).await.map_err(|o| RsmError::Overloaded {
                        retry_after_s: o.retry_after_s,
                    })?)
                } else {
                    None
                }
            }
            None => None,
        };
        // 1. The groups: names, counts, and each one's frames decompressed.
        let mut p = 0usize;
        let (groups, blobs, _weight) = frame_groups(body, &mut p).map_err(|m| bad(&m))?;
        let t_prep = crate::rsm::timing::stamp();
        // 2. Every frame, checked.
        let mut inputs: Vec<PushInput<'_>> = Vec::new();
        let mut txns: std::collections::HashSet<&str> = std::collections::HashSet::new();
        let mut unique = true;
        for (g, blob) in groups.iter().zip(&blobs) {
            for f in client_frames(blob, g.count).map_err(|m| bad(&m))? {
                unique &= txns.insert(f.txn);
                if f.headers.is_some() && !self.cluster_allows(crate::rsm::effect::VERSION_8) {
                    return Err(headers_need_version_8());
                }
                inputs.push(PushInput {
                    queue: g.queue,
                    partition: Some(g.partition),
                    payload: f.payload,
                    txn: None,
                    headers: f.headers.map(std::borrow::Cow::Borrowed),
                    prebuilt: Some(Prebuilt {
                        id: f.id,
                        txn: f.txn,
                        frame: blob.slice(f.at),
                        unique: true,
                        link: false,
                    }),
                });
            }
        }
        if inputs.is_empty() {
            return Ok(PushOut { body: "[]".into() });
        }
        if !unique {
            for it in &mut inputs {
                if let Some(pb) = &mut it.prebuilt {
                    pb.unique = false;
                }
            }
        }
        // 3. The client's compressed bytes as the stored form, when the frames
        //    go into the log exactly as they came: not a group of a queue that
        //    encrypts, whose frames are packed again around the encrypted
        //    payloads. The policy read here is the one the push resolves with.
        let encrypted = self
            .encrypted_queues(
                &ctx.tenant,
                groups.iter().map(|g| g.queue.to_string()).collect(),
            )
            .await?;
        let as_sent = unique && ctx.producer_sub.is_none() && codec::level() > 0;
        let plain = || {
            groups
                .iter()
                .zip(&blobs)
                .filter(|(g, _)| !encrypted.contains(g.queue))
        };
        let early = as_sent && self.early_codec();
        if early {
            for (g, raw) in plain() {
                codec::preseed(raw, g.z.to_vec());
            }
        } else if as_sent && self.offload && *FORWARD_STORED_FORMS {
            // Another node leads: the stored forms travel beside the
            // forwarded command, and the leader files them the same way.
            let forms: Vec<super::StoredForm> = plain()
                .map(|(g, raw)| super::StoredForm {
                    key: codec::early_key(raw),
                    raw_len: raw.len() as u32,
                    z: bytes::Bytes::copy_from_slice(g.z),
                })
                .collect();
            if !forms.is_empty() {
                ctx.stored_forms = Some(Arc::new(forms));
            }
        }
        // A group of an encrypted queue still needs its early compression.
        let preseeded = early && plain().count() == groups.len();
        let (resolved, out) = self
            .push_inputs(&ctx, &inputs, t_prep, preseeded, Some(encrypted))
            .await?;
        if flags & PUSH_BINARY_SHORT != 0 {
            return Ok(PushOut {
                body: render_push_counts(&out, ctx.push_refusals),
            });
        }
        Ok(PushOut {
            body: render_push(&resolved, &out),
        })
    }

    /// [`Rsm::push_records`]: the push route minus its JSON. Admission is sized
    /// as the route's would be, by the body these items make (the payloads plus
    /// each item's own JSON), so an in-process producer meets the same budget an
    /// HTTP one does.
    async fn push_records_impl(
        &self,
        ctx: ReqCtx,
        items: Vec<super::RecordPush>,
    ) -> Result<Vec<super::RecordPushed>, RsmError> {
        let weight = items.iter().fold(2usize, |n, it| {
            n.saturating_add(
                it.payload.len()
                    + it.queue.len()
                    + it.partition.len()
                    + it.txn.as_ref().map_or(0, String::len)
                    + PUSH_ITEM_JSON_BYTES,
            )
        });
        let _admitted = self.admit_push(weight).await?;
        let t_prep = crate::rsm::timing::stamp();
        if items.is_empty() {
            return Ok(Vec::new());
        }
        let inputs: Vec<PushInput<'_>> = items
            .iter()
            .map(|it| PushInput {
                queue: &it.queue,
                partition: Some(it.partition.as_str()),
                payload: &it.payload,
                txn: it.txn.as_deref(),
                prebuilt: None,
                headers: (!it.headers.is_empty()
                    && self.cluster_allows(crate::rsm::effect::VERSION_8))
                .then(|| {
                    std::borrow::Cow::Owned(crate::frames::encode_headers(
                        it.headers.iter().map(|(k, v)| (k.as_str(), v.as_str())),
                    ))
                }),
            })
            .collect();
        let (_, out) = self.push_inputs(&ctx, &inputs, t_prep, false, None).await?;
        Ok(out
            .into_iter()
            .map(|o| super::RecordPushed {
                status: o.status,
                offset: o.offset,
            })
            .collect())
    }

    /// One push, whoever parsed it: resolve every item, submit one command per
    /// (queue, partition) group (or one multi-push), collect the verdicts.
    /// Answers each item's resolution beside its verdict, in input order.
    /// Step 1 of a push: resolve every input item and collapse intra-request
    /// duplicates by (queue, partition, txn), so the planner is never handed two
    /// frames with the same hash in one command (its probe folds only what came
    /// before, so it would let both survive). The leader is the first
    /// occurrence; a follower inherits the leader's verdict at render. Answers
    /// the resolutions in input order and the survivors grouped by
    /// (queue, partition), first-seen order.
    async fn push_resolve(
        &self,
        ctx: &ReqCtx,
        inputs: &[PushInput<'_>],
        // The inputs' encrypted queues, when the caller has read them already.
        known_encrypted: Option<std::collections::BTreeSet<String>>,
    ) -> Result<(Vec<PushResolved>, indexed_groups::Groups), RsmError> {
        if inputs.len() > push_max_items() {
            return Err(RsmError::Rejected {
                code: "too_many_items".to_string(),
                message: format!(
                    "a push carries {} items, the ceiling is {} (QUEEN_PUSH_MAX_ITEMS)",
                    inputs.len(),
                    push_max_items()
                ),
            });
        }
        // Every push ends here, the Kafka produce included (it never reaches
        // `submit`): the disk gate and the memory guard's hard level.
        self.gate.check_push()?;
        let encrypted_queues = match known_encrypted {
            Some(known) => known,
            None => {
                // The distinct queue names: a batch is one queue, so one string, not one per message.
                let mut queue_names = std::collections::BTreeSet::new();
                let mut last_queue: Option<&str> = None;
                for item in inputs {
                    if last_queue != Some(item.queue) {
                        queue_names.insert(item.queue.to_string());
                        last_queue = Some(item.queue);
                    }
                }
                self.encrypted_queues(&ctx.tenant, queue_names).await?
            }
        };
        let mut resolved: Vec<PushResolved> = Vec::with_capacity(inputs.len());
        // hash of (queue, partition, txn) → the flat indices of the leaders
        // with that hash (one, but for a collision): the strings are compared
        // on a hit, so the result is the exact map's, without three owned
        // copies of the names per item.
        let hasher = std::collections::hash_map::RandomState::new();
        let mut seen: std::collections::HashMap<u64, Vec<usize>> = std::collections::HashMap::new();
        // (queue, partition) → the survivors' flat indices, in order.
        let mut groups: indexed_groups::Groups = indexed_groups::Groups::new();
        // One clock read for the whole push, not one per message.
        let now_ms = unix_ms();
        for it in inputs {
            // A frame the client built carries its own message id and
            // transaction id; otherwise the id is minted here.
            let mid = match &it.prebuilt {
                Some(p) => p.id,
                None => uuidv7_bytes_at(now_ms),
            };
            let mid_str = uuid_bytes_to_string(&mid);
            let txn = match &it.prebuilt {
                Some(p) => p.txn.to_string(),
                None => it
                    .txn
                    .map(str::to_string)
                    .unwrap_or_else(|| mid_str.clone()),
            };
            // Whether another item of this request may carry the same
            // transaction id: a client's own id may, one minted here cannot,
            // and the receiver already compared the ids of prebuilt frames.
            let may_repeat = match &it.prebuilt {
                Some(p) => !p.unique,
                None => it.txn.is_some(),
            };
            let partition_name = it.partition.filter(|p| !p.is_empty()).unwrap_or("Default");
            // The item's names, shared with the item before it when it is in
            // the same partition (the shape of every batch): one allocation per
            // partition rather than two per message, and the names checked once.
            let (queue, partition) = match resolved.last() {
                Some(prev) if &*prev.queue == it.queue && &*prev.partition == partition_name => {
                    (prev.queue.clone(), prev.partition.clone())
                }
                _ => {
                    if !it.prebuilt.as_ref().is_some_and(|p| p.link) {
                        super::check_message_key_names(
                            &ctx.tenant,
                            it.queue,
                            None,
                            Some(partition_name),
                        )?;
                    }
                    // A scoped caller: one name outside its grants refuses the
                    // whole push, before anything is submitted.
                    super::check_scope(
                        ctx,
                        Ask::Produce {
                            queue: it.queue,
                            partition: partition_name,
                        },
                    )?;
                    (
                        std::sync::Arc::<str>::from(it.queue),
                        std::sync::Arc::<str>::from(partition_name),
                    )
                }
            };

            let flat = resolved.len();
            // A transaction id the broker just minted is a fresh UUIDv7: no
            // other item of this request can carry it, so only a client's own
            // ids need the duplicate map (and its three key copies per item).
            let follower_of = if !may_repeat {
                None
            } else {
                use std::hash::BuildHasher;
                let key = hasher.hash_one((&*queue, &*partition, txn.as_str()));
                let leaders = seen.entry(key).or_default();
                let leader = leaders.iter().copied().find(|&l| {
                    let r = &resolved[l];
                    *r.queue == *queue && *r.partition == *partition && r.txn == txn
                });
                if leader.is_none() {
                    leaders.push(flat);
                }
                leader
            };
            let hash = txn_hash128(&txn);
            let frame = if follower_of.is_none() {
                let encrypt = encrypted_queues.contains(&*queue);
                let encrypted_payload;
                let (payload, encrypted): (&[u8], bool) = if encrypt {
                    let (p, e) = self.encode_payload(true, it.payload, &queue);
                    encrypted_payload = p;
                    (&encrypted_payload, e)
                } else {
                    (it.payload, false)
                };
                match &it.prebuilt {
                    // The client's frame as it is: nothing to add to it.
                    Some(p) if !encrypted && ctx.producer_sub.is_none() => p.frame.clone(),
                    _ => pack_frames(&[FrameIn {
                        message_id: mid,
                        txn: &txn,
                        trace_id: None,
                        producer_sub: ctx.producer_sub.as_deref(),
                        payload,
                        encrypted,
                        headers: it.headers.as_deref(),
                        link: None,
                    }])
                    .into(),
                }
            } else {
                bytes::Bytes::new()
            };
            if follower_of.is_none() {
                groups.push(&queue, &partition, flat);
            }
            resolved.push(PushResolved {
                message_id: mid_str,
                txn,
                queue,
                partition,
                follower_of,
                hash,
                frame,
            });
        }
        Ok((resolved, groups))
    }

    /// Whether the queue-log codec starts early on this node: it plans the
    /// command (it is not a follower forwarding it), so a group's blob — its
    /// frames in order, which is exactly the `Append` blob when every frame
    /// survives dedup — starts compressing now, while the command waits for
    /// its planning cycle; the log writer then finds it done (qlog::codec).
    fn early_codec(&self) -> bool {
        self.qlog_reader.is_some()
            && crate::rsm::qlog::codec::level() > 0
            && (!self.offload
                || matches!(
                    self.repl.role(),
                    crate::rsm::replicator::Role::Leader { .. }
                ))
    }

    /// One group's [`PushCommand`]: its survivors' frames, MOVED out of the
    /// resolutions (nothing reads a frame after this).
    fn push_command(
        ctx: &ReqCtx,
        ordinal: usize,
        g: &indexed_groups::Group,
        resolved: &mut [PushResolved],
        early_codec: bool,
    ) -> PushCommand {
        let items: Vec<PushItem> = g
            .members
            .iter()
            .map(|&flat| PushItem {
                hash: resolved[flat].hash,
                frame: std::mem::take(&mut resolved[flat].frame),
            })
            .collect();
        if early_codec {
            let len: usize = items.iter().map(|i| i.frame.len()).sum();
            if len >= crate::rsm::qlog::codec::MIN_BYTES {
                let mut raw = Vec::with_capacity(len);
                for i in &items {
                    raw.extend_from_slice(&i.frame);
                }
                crate::rsm::qlog::codec::precompress(raw);
            }
        }
        // Read here, where the frames were just built, not on the cycle thread.
        let links = Links::of(&items);
        PushCommand {
            request_id: derived_request_id(ctx.request_id, ordinal as u32),
            tenant: ctx.tenant.clone(),
            queue: g.queue.clone(),
            partition: g.partition.clone(),
            items,
            create_cfg: default_queue_config(&g.queue),
            links,
        }
    }

    /// The groups as ONE command: a multi-push when there are several and
    /// `QUEEN_RAFT_MULTIPUSH` is on — one channel slot, one forward, one request
    /// id and one outcome row instead of one per partition, the per-command
    /// costs that the one-key-per-message workload pays per message. Each
    /// group's verdicts come back in the outcome in group order.
    fn multi_command(
        &self,
        ctx: &ReqCtx,
        groups: &indexed_groups::Groups,
        resolved: &mut [PushResolved],
        early_codec: bool,
    ) -> Command {
        if groups.len() == 1 {
            let g = groups.iter().next().expect("one group");
            return Command::Push(Self::push_command(ctx, 0, g, resolved, early_codec));
        }
        let pushes: Vec<PushCommand> = groups
            .iter()
            .enumerate()
            .map(|(ordinal, g)| Self::push_command(ctx, ordinal, g, resolved, early_codec))
            .collect();
        Command::MultiPush(MultiPushCommand {
            request_id: derived_request_id(ctx.request_id, MULTIPUSH_ORDINAL),
            pushes,
        })
    }

    /// Sends again the partitions of the multi-push `cmd` its leader refused
    /// for now ([`RaftFacade::retries_refusal`]: held by a step across
    /// namespaces, a store read that failed), as a push to one of them alone
    /// is sent again: until each is written or answered otherwise, or the
    /// deadline passes. `replies`, one per partition, takes each new answer; a
    /// partition still refused at the end keeps its refusal.
    ///
    /// Only those partitions go again, together in one command. The others
    /// are written: a push over many partitions never waits for a moment when
    /// all of them are free.
    async fn push_refused_again(
        &self,
        ctx: &ReqCtx,
        cmd: Command,
        replies: &mut [Reply],
    ) -> Result<(), RsmError> {
        let again =
            |r: &Reply| matches!(r, Reply::Refused(refusal) if Self::retries_refusal(refusal));
        if !replies.iter().any(again) {
            return Ok(());
        }
        let Command::MultiPush(multi) = cmd else {
            return Ok(());
        };
        // The stored forms are the whole push's: sent along, they would carry
        // the written partitions' payloads to the leader once more.
        let ctx = &ReqCtx {
            stored_forms: None,
            ..ctx.clone()
        };
        let mut left: Vec<(usize, PushCommand)> = multi
            .pushes
            .into_iter()
            .enumerate()
            .filter(|(i, _)| again(&replies[*i]))
            .collect();
        let mut backoff = Duration::from_millis(5);
        let mut round = 0u32;
        while !left.is_empty() {
            tokio::time::sleep(backoff.min(ctx.deadline.remaining())).await;
            if ctx.deadline.expired() {
                break;
            }
            backoff = (backoff * 2).min(Duration::from_millis(200));
            round += 1;
            let sizes: Vec<usize> = left.iter().map(|(_, p)| p.items.len()).collect();
            let (at, pushes): (Vec<usize>, Vec<PushCommand>) = left.into_iter().unzip();
            // An id of its own each time: the one before is recorded with its
            // answer, the refusals included.
            let cmd = Command::MultiPush(MultiPushCommand {
                request_id: derived_request_id(ctx.request_id, MULTIPUSH_ORDINAL - round),
                pushes,
            });
            let answers = split_multi_reply(self.submit_offloaded(ctx, &cmd).await?, &sizes)?;
            let Command::MultiPush(multi) = cmd else {
                return Ok(());
            };
            left = Vec::new();
            for ((i, push), reply) in at.into_iter().zip(multi.pushes).zip(answers) {
                if again(&reply) {
                    left.push((i, push));
                }
                replies[i] = reply;
            }
        }
        Ok(())
    }

    /// What collecting a push's verdicts reads besides the replies.
    fn collect_deps(&self) -> CollectDeps {
        CollectDeps {
            store: self.store.clone(),
            reader: self.reader.clone(),
            qlog: self.qlog_reader.clone(),
        }
    }

    /// One push, whoever parsed it: resolve every item, submit one command per
    /// (queue, partition) group (or one multi-push), collect the verdicts.
    /// Answers each item's resolution beside its verdict, in input order.
    async fn push_inputs(
        &self,
        ctx: &ReqCtx,
        inputs: &[PushInput<'_>],
        _t_prep: Option<std::time::Instant>,
        // The groups' stored forms are already with the codec (`codec::preseed`).
        preseeded: bool,
        // The inputs' encrypted queues, when the caller has read them already.
        known_encrypted: Option<std::collections::BTreeSet<String>>,
    ) -> Result<(Vec<PushResolved>, Vec<PushVerdictOut>), RsmError> {
        let mut _submit_ns: u64 = 0;
        let (mut resolved, groups) = self.push_resolve(ctx, inputs, known_encrypted).await?;

        // 2. One PushCommand per (queue, partition) group, its items the group's
        //    survivors in order. Submit them all, then await every reply.
        // PERF-J: record the pre-submit leg now (parse + resolve + pack done).
        if let Some(t) = _t_prep {
            crate::rsm::timing::metrics()
                .push_h_prep
                .record_dur(t.elapsed());
        }
        let mut rxs = Vec::with_capacity(groups.len());
        let early_codec = self.early_codec() && !preseeded;
        let multi = *MULTIPUSH && groups.len() > 1;
        // The Kafka facade's pipelined produce ([`super::OrderedPush`]): one
        // group per command submitted below; the caller's receiver is answered
        // however this returns.
        let _settle = ctx.ordered.clone().map(SettleOnDrop);
        let mut ordered: std::collections::VecDeque<std::sync::Arc<super::OrderedGroup>> =
            match &ctx.ordered {
                Some(o) => o.arm(if multi { 1 } else { groups.len() }).into(),
                None => std::collections::VecDeque::new(),
            };
        if multi {
            let cmd = self.multi_command(ctx, &groups, &mut resolved, early_codec);
            let gctx = ordered_ctx(ctx, ordered.pop_front());
            let ctx = gctx.as_ref().unwrap_or(ctx);
            let sizes: Vec<usize> = groups.iter().map(|g| g.members.len()).collect();
            let replies = if self.offload {
                let reply = self.submit_offloaded(ctx, &cmd).await?;
                let mut replies = split_multi_reply(reply, &sizes)?;
                self.push_refused_again(ctx, cmd, &mut replies).await?;
                replies
            } else {
                let (mut sub, rx) = Submission::new(cmd);
                sub.proposed = ctx.ordered_group.as_ref().map(|g| g.hook());
                let _t_send = crate::rsm::timing::stamp();
                let sent =
                    tokio::time::timeout(ctx.deadline.remaining(), self.cmd_tx.send(sub)).await;
                if let Some(t) = _t_send {
                    _submit_ns = _submit_ns.saturating_add(t.elapsed().as_nanos() as u64);
                }
                match sent {
                    Ok(Ok(())) => {}
                    Ok(Err(_)) => return Err(RsmError::Internal("planner channel closed".into())),
                    Err(_) => return Err(RsmError::Timeout),
                }
                match tokio::time::timeout(ctx.deadline.remaining(), rx).await {
                    Ok(Ok(r)) => split_multi_reply(r, &sizes)?,
                    Ok(Err(_)) => {
                        return Err(RsmError::Internal("planner dropped the reply".into()))
                    }
                    Err(_) => return Err(RsmError::Timeout),
                }
            };
            for (g, reply) in groups.iter().zip(replies) {
                let (tx, rx) = tokio::sync::oneshot::channel();
                let _ = tx.send(reply);
                rxs.push((g.members.clone(), rx));
            }
        }
        if self.offload && !multi {
            // A cluster node: every group goes through the offload path (to the
            // leader when another node leads), all in flight together; each
            // answer arrives once this node has applied it.
            let cmds: Vec<(Vec<usize>, Command, Option<ReqCtx>)> = groups
                .iter()
                .enumerate()
                .map(|(ordinal, g)| {
                    (
                        g.members.clone(),
                        Command::Push(Self::push_command(
                            ctx,
                            ordinal,
                            g,
                            &mut resolved,
                            early_codec,
                        )),
                        ordered_ctx(ctx, ordered.pop_front()),
                    )
                })
                .collect();
            let futs = cmds.into_iter().map(|(members, cmd, gctx)| async move {
                let ctx = gctx.as_ref().unwrap_or(ctx);
                (members, self.submit_offloaded(ctx, &cmd).await)
            });
            for (members, res) in futures_util::future::join_all(futs).await {
                let (tx, rx) = tokio::sync::oneshot::channel();
                let _ = tx.send(res?);
                rxs.push((members, rx));
            }
        }
        for (ordinal, g) in groups.iter().enumerate() {
            if self.offload || multi {
                break;
            }
            let cmd = Command::Push(Self::push_command(
                ctx,
                ordinal,
                g,
                &mut resolved,
                early_codec,
            ));
            let (mut sub, rx) = Submission::new(cmd);
            if let Some(g) = ordered.pop_front() {
                sub.proposed = Some(g.hook());
            }
            let _t_send = crate::rsm::timing::stamp();
            let sent = tokio::time::timeout(ctx.deadline.remaining(), self.cmd_tx.send(sub)).await;
            if let Some(t) = _t_send {
                _submit_ns = _submit_ns.saturating_add(t.elapsed().as_nanos() as u64);
            }
            match sent {
                Ok(Ok(())) => rxs.push((g.members.clone(), rx)),
                Ok(Err(_)) => return Err(RsmError::Internal("planner channel closed".into())),
                Err(_) => return Err(RsmError::Timeout),
            }
        }
        // PERF-J: the accumulated channel-enqueue wait (all groups), and open
        // the reply-wait leg (propose+commit+apply+answer), push-only.
        let t_await = crate::rsm::timing::stamp();
        if t_await.is_some() {
            crate::rsm::timing::metrics()
                .push_h_submit
                .record(_submit_ns);
        }
        collect_push(
            self.collect_deps(),
            ctx.deadline,
            &ctx.tenant,
            resolved,
            rxs,
            t_await,
        )
        .await
    }
}

type DuplicateIdLookup = (usize, Pid, u64, String, String);

fn resolve_duplicate_message_ids(
    store: &HeedStore,
    reader: &segments::Reader,
    qlog: Option<&QLogReader>,
    tenant: &str,
    lookups: &[DuplicateIdLookup],
) -> Result<Vec<(usize, String)>, RsmError> {
    let mut out = Vec::with_capacity(lookups.len());
    for (flat, pid, offset, queue, partition) in lookups {
        let blob = match qlog {
            Some(qlog) => qlog
                .read_owned(QLogReader::queue_id_of(tenant, queue), *pid, *offset)
                .map_err(|e| RsmError::Internal(format!("duplicate qlog read: {e}")))?
                .map(|r| (r.base_offset, r.payload)),
            None => {
                let sealed = store
                    .read(|r| {
                        let mut files = Vec::new();
                        r.scan_partition_files(*pid, usize::MAX, &mut |file| {
                            files.push(file);
                            true
                        })?;
                        Ok(files)
                    })
                    .map_err(|e| RsmError::Internal(format!("duplicate file read: {e}")))?;
                reader
                    .read_at(bucket_of(tenant, queue, partition), *pid, *offset, &sealed)
                    .map_err(|e| RsmError::Internal(format!("duplicate segment read: {e}")))?
                    .map(|r| (r.base_offset, r.blob))
            }
        };
        let Some((base, blob)) = blob else {
            return Err(RsmError::Internal(format!(
                "duplicate payload is missing at pid {pid} offset {offset}"
            )));
        };
        let frames = unpack_frames_ref(&blob).ok_or_else(|| {
            RsmError::Internal(format!(
                "duplicate payload is corrupt at pid {pid} offset {offset}"
            ))
        })?;
        let frame = frames
            .get(offset.saturating_sub(base) as usize)
            .ok_or_else(|| {
                RsmError::Internal(format!(
                    "duplicate offset {offset} is outside its record at pid {pid}"
                ))
            })?;
        out.push((*flat, uuid_bytes_to_string(&frame.message_id)));
    }
    Ok(out)
}

/// What [`collect_push`] reads besides the replies: the stores a duplicate's
/// original message id is resolved from.
struct CollectDeps {
    store: Arc<HeedStore>,
    reader: segments::Reader,
    qlog: Option<QLogReader>,
}

/// Step 3 of a push: every group's reply into each item's verdict, in input
/// order. A group to be sent again fails the whole push, with what a push to
/// that partition alone answers (`503`, or `429` when the node is short of
/// memory for it): the SDK sends the push again and the items already written
/// answer `duplicate`. A final refusal marks that group's items "error" (a push
/// answers 201 with per-item statuses).
async fn collect_push(
    deps: CollectDeps,
    deadline: super::Deadline,
    tenant: &str,
    resolved: Vec<PushResolved>,
    rxs: Vec<(Vec<usize>, tokio::sync::oneshot::Receiver<Reply>)>,
    _t_await: Option<std::time::Instant>,
) -> Result<(Vec<PushResolved>, Vec<PushVerdictOut>), RsmError> {
    let mut out: Vec<Option<PushVerdictOut>> = vec![None; resolved.len()];
    let mut duplicate_ids: Vec<(usize, Pid, u64)> = Vec::new();
    for (members, rx) in rxs {
        let reply = match tokio::time::timeout(deadline.remaining(), rx).await {
            Ok(Ok(r)) => r,
            Ok(Err(_)) => return Err(RsmError::Internal("planner dropped the reply".into())),
            Err(_) => return Err(RsmError::Timeout),
        };
        match reply {
            Reply::Done { outcome, .. } => {
                let verdicts = match outcome {
                    Outcome::Push(p) => p.items,
                    other => {
                        return Err(RsmError::Internal(format!(
                            "push got a non-push outcome: {other:?}"
                        )))
                    }
                };
                for (k, &flat) in members.iter().enumerate() {
                    let (status, offset, error) = match verdicts.get(k) {
                        Some(PushVerdict::Created { offset, .. }) => {
                            ("queued", Some(*offset), None)
                        }
                        Some(PushVerdict::Duplicate { pid, offset }) => {
                            duplicate_ids.push((flat, *pid, *offset));
                            ("duplicate", Some(*offset), None)
                        }
                        // A group of a multi-push refused on its own says why.
                        Some(PushVerdict::Refused { message, .. }) => {
                            ("error", None, Some(message.clone()))
                        }
                        None => ("error", None, None),
                    };
                    out[flat] = Some(PushVerdictOut {
                        status,
                        offset,
                        message_id: None,
                        error,
                    });
                }
            }
            Reply::Retry { .. } => return Err(reply_error(reply)),
            Reply::Refused(ref refusal) if refusal.retryable => {
                tracing::debug!(
                    target: "rsm",
                    code = %refusal.code,
                    message = %refusal.message,
                    "push refused, retryable",
                );
                return Err(reply_error(reply));
            }
            Reply::Refused(refusal) => {
                for &flat in &members {
                    out[flat] = Some(PushVerdictOut {
                        status: "error",
                        offset: None,
                        message_id: None,
                        error: Some(format!("{}: {}", refusal.code, refusal.message)),
                    });
                }
            }
        }
    }

    // PERF-J: every group's reply is in — close the reply-wait leg.
    if let Some(t) = _t_await {
        crate::rsm::timing::metrics()
            .push_h_await
            .record_dur(t.elapsed());
    }

    // A duplicate returns the ORIGINAL message id, not the id minted for
    // this rejected attempt. The replicated verdict carries its original
    // offset; resolve the immutable frame locally after apply (D7).
    if !duplicate_ids.is_empty() {
        let (store, reader, qlog) = (deps.store.clone(), deps.reader.clone(), deps.qlog.clone());
        let tenant = tenant.to_string();
        let lookup: Vec<_> = duplicate_ids
            .iter()
            .map(|(flat, pid, offset)| {
                (
                    *flat,
                    *pid,
                    *offset,
                    resolved[*flat].queue.to_string(),
                    resolved[*flat].partition.to_string(),
                )
            })
            .collect();
        let ids = tokio::task::spawn_blocking(move || {
            resolve_duplicate_message_ids(&store, &reader, qlog.as_ref(), &tenant, &lookup)
        })
        .await
        .map_err(|e| RsmError::Internal(format!("duplicate id task: {e}")))??;
        for (flat, id) in ids {
            if let Some(item) = &mut out[flat] {
                item.message_id = Some(id);
            }
        }
    }

    // 4. Followers inherit the leader's id, status ("duplicate") and offset
    //    (C1). A follower whose leader errored is an error too.
    for i in 0..resolved.len() {
        if let Some(leader) = resolved[i].follower_of {
            let lead = out[leader].clone();
            let lead_id = lead
                .as_ref()
                .and_then(|l| l.message_id.clone())
                .unwrap_or_else(|| resolved[leader].message_id.clone());
            out[i] = Some(match &lead {
                Some(l) if l.status == "error" => PushVerdictOut {
                    status: "error",
                    offset: None,
                    message_id: Some(lead_id),
                    error: None,
                },
                Some(l) => PushVerdictOut {
                    status: "duplicate",
                    offset: l.offset,
                    message_id: Some(lead_id),
                    error: None,
                },
                None => PushVerdictOut {
                    status: "error",
                    offset: None,
                    message_id: None,
                    error: None,
                },
            });
        }
    }

    // Dashboard counters: one push request of N items; per queue one
    // request and the items it stored. A duplicate or a refused item adds
    // nothing to the queue, so it is no pushed message there.
    if let Some(m) = crate::metrics::global() {
        m.push.record_request(resolved.len());
        let mut per_q: std::collections::HashMap<&str, u64> = std::collections::HashMap::new();
        for (r, o) in resolved.iter().zip(&out) {
            let stored = o.as_ref().is_some_and(|o| o.status == "queued");
            *per_q.entry(&*r.queue).or_insert(0) += u64::from(stored);
        }
        for (q, n) in per_q {
            m.per_queue.add_push(tenant, q, n);
        }
    }

    let out = out
        .into_iter()
        .map(|o| {
            o.unwrap_or(PushVerdictOut {
                status: "error",
                offset: None,
                message_id: None,
                error: None,
            })
        })
        .collect();
    Ok((resolved, out))
}

/// `[{index, message_id, transaction_id, queueName, status, offset?}]`, input
/// order (`handlers/data.rs::render_push_results`).
/// A counts-only push answer (`PUSH_BINARY_SHORT`). `refusals`: an internal
/// caller's ask ([`super::ReqCtx::push_refusals`]) for the refused items too,
/// by index, with their errors.
fn render_push_counts(verdicts: &[PushVerdictOut], refusals: bool) -> String {
    let (mut queued, mut duplicate, mut error) = (0usize, 0usize, 0usize);
    let mut refused = String::new();
    for (i, o) in verdicts.iter().enumerate() {
        match o.status {
            "queued" => queued += 1,
            "duplicate" => duplicate += 1,
            _ => {
                error += 1;
                if refusals {
                    if !refused.is_empty() {
                        refused.push(',');
                    }
                    refused.push_str(&format!("{{\"index\":{i},\"error\":\""));
                    crate::util::json_escape_into(&mut refused, o.error.as_deref().unwrap_or(""));
                    refused.push_str("\"}");
                }
            }
        }
    }
    let mut out = format!(
        "{{\"count\":{},\"queued\":{queued},\"duplicate\":{duplicate},\"error\":{error}",
        verdicts.len()
    );
    if refusals && error > 0 {
        out.push_str(",\"refused\":[");
        out.push_str(&refused);
        out.push(']');
    }
    out.push('}');
    out
}

fn render_push(resolved: &[PushResolved], verdicts: &[PushVerdictOut]) -> String {
    let mut out = String::with_capacity(resolved.len() * 176 + 2);
    out.push('[');
    for (i, (r, v)) in resolved.iter().zip(verdicts).enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push_str("{\"index\":");
        out.push_str(&i.to_string());
        out.push_str(",\"message_id\":\"");
        out.push_str(v.message_id.as_deref().unwrap_or(&r.message_id));
        out.push_str("\",\"transaction_id\":\"");
        crate::util::json_escape_into(&mut out, &r.txn);
        out.push_str("\",\"queueName\":\"");
        crate::util::json_escape_into(&mut out, &r.queue);
        out.push_str("\",\"status\":\"");
        out.push_str(v.status);
        out.push('"');
        if let Some(off) = v.offset {
            out.push_str(",\"offset\":");
            out.push_str(&off.to_string());
        }
        if let Some(e) = &v.error {
            out.push_str(",\"error\":\"");
            crate::util::json_escape_into(&mut out, e);
            out.push('"');
        }
        out.push('}');
    }
    out.push(']');
    out
}

/// Ordered grouping of push survivors by (queue, partition), first-seen order.
#[allow(clippy::new_without_default, clippy::len_without_is_empty)]
mod indexed_groups {
    pub struct Group {
        pub queue: String,
        pub partition: String,
        pub members: Vec<usize>,
    }
    pub struct Groups {
        groups: Vec<Group>,
        index: std::collections::HashMap<(String, String), usize>,
    }
    impl Groups {
        pub fn new() -> Groups {
            Groups {
                groups: Vec::new(),
                index: std::collections::HashMap::new(),
            }
        }
        pub fn push(&mut self, queue: &str, partition: &str, flat: usize) {
            // Items arrive grouped by partition (a batch per partition): the
            // group of the item before is checked before any key is built.
            if let Some(last) = self.groups.last_mut() {
                if last.queue == queue && last.partition == partition {
                    last.members.push(flat);
                    return;
                }
            }
            let key = (queue.to_string(), partition.to_string());
            let idx = *self.index.entry(key).or_insert_with(|| {
                self.groups.push(Group {
                    queue: queue.to_string(),
                    partition: partition.to_string(),
                    members: Vec::new(),
                });
                self.groups.len() - 1
            });
            self.groups[idx].members.push(flat);
        }
        pub fn len(&self) -> usize {
            self.groups.len()
        }
        pub fn iter(&self) -> std::slice::Iter<'_, Group> {
            self.groups.iter()
        }
    }
}

// ---------------------------------------------------------------------------
// Pop
// ---------------------------------------------------------------------------

impl RaftFacade {
    /// The shared pop driver: build the [`PopCommand`], run it (with a bounded
    /// long-poll re-poll on an empty claim when `wait`, §9.5), and render.
    #[allow(clippy::too_many_arguments)]
    async fn pop_run(
        &self,
        ctx: &ReqCtx,
        queue: String,
        partition: Option<String>,
        namespace: String,
        task: String,
        group_opt: Option<String>,
        batch: u32,
        auto_ack: bool,
        wait: bool,
        wildcard_create: bool,
        options: PopOptions,
        filtered: bool,
    ) -> Result<PopOut, RsmError> {
        let group = group_opt.unwrap_or_else(|| QUEUE_MODE_GROUP.to_string());
        // Queue mode always seeds `all`. Named groups carry the receiver's
        // normalized subscription intent and persist it on first contact.
        let sub = if group == QUEUE_MODE_GROUP {
            SubIntent::default() // mode "" → seed at the floor (all)
        } else {
            SubIntent {
                mode: options.subscription_mode.clone(),
                from_us: options.subscription_from_us,
                now: options.subscription_from_now,
            }
        };
        let lease_seconds = if options.lease_seconds > 0 {
            options.lease_seconds
        } else if queue.is_empty() {
            // Discovery can span queues and the command has one lease field, so
            // use the implicit-queue default unless the caller overrides it.
            60
        } else {
            let store = self.store.clone();
            let tenant = ctx.tenant.clone();
            let queue = queue.clone();
            tokio::task::spawn_blocking(move || {
                store.read(|r| Ok(r.queue(&tenant, &queue)?.map(|q| q.lease_time)))
            })
            .await
            .map_err(|e| RsmError::Internal(format!("pop queue config task: {e}")))?
            .map_err(|e| RsmError::Internal(format!("pop queue config: {e}")))?
            .unwrap_or(60)
            .max(1)
        };
        let worker = self.mint_lease_id();
        // Every way in (HTTP, the Kafka facade, an embedded caller) gets the
        // same ceiling as the route (`QUEEN_POP_MAX_BATCH`).
        let batch = batch.min(crate::frames::pop_max_batch().min(i32::MAX as usize) as u32);
        let budget = batch.min(i32::MAX as u32) as i32;
        let gate_key = (ctx.tenant.clone(), queue.clone(), group.clone());
        // POP AUTOPILOT (facade/autopilot.rs): a wildcard pop that delegated
        // its batch gets it per attempt from the lane's drain rate here, and
        // one that delegated its width leaves it to the leader's engine.
        let auto = partition.is_none()
            && namespace.is_empty()
            && task.is_empty()
            && (options.auto_parts || options.auto_batch);
        let mut last_plan: Option<super::autopilot::Plan> = None;
        let mut attempt: u32 = 0;
        loop {
            // PLAN_RAFT_DRAIN_FIX P1.1: a re-poll that cannot come back before the
            // deadline is not started — a pop that times out while queued still
            // CLAIMS, and nobody would ever ack that lease.
            if attempt > 0 && ctx.deadline.remaining() < *POP_SUBMIT_MIN {
                return self
                    .answer_pop(
                        ctx,
                        &queue,
                        &group,
                        &worker,
                        auto_ack,
                        Vec::new(),
                        options.conflate_requested,
                        last_plan,
                        filtered,
                    )
                    .await;
            }
            attempt += 1;
            crate::rsm::dbgctr::inc(&crate::rsm::dbgctr::C.pop_h_attempts, 1);
            // P1.2: the engine holds a long-poll pop until data arrives or this
            // deadline (the leader's wall clock), and never claims for a pop
            // nobody can receive. A claim's answer waits for the checkpoint
            // holding its lease to commit, and a follower serving its own
            // client also has to apply the claim and render it after the
            // leader answers, so every pop asks the engine to stop claiming a
            // little earlier (`POP_ANSWER_MARGIN`, at most a quarter of what
            // is left).
            let remaining = ctx.deadline.remaining();
            let margin = POP_ANSWER_MARGIN.min(remaining / 4);
            let deadline_us = wall_micros()
                .saturating_add(remaining.as_micros().min(i64::MAX as u128) as i64)
                .saturating_sub(margin.as_micros() as i64);
            let (attempt_budget, attempt_parts) = if auto {
                let plan = self.autopilot.plan(
                    &gate_key,
                    options.auto_parts,
                    options.auto_batch,
                    options.max_parts.clamp(1, 64),
                    batch,
                );
                last_plan = Some(plan);
                (
                    plan.batch
                        .min(crate::frames::pop_max_batch().min(i32::MAX as usize) as u32)
                        as i32,
                    if options.auto_parts {
                        crate::rsm::planner::MAX_PARTS_AUTO
                    } else {
                        plan.partitions.clamp(1, 64) as i32
                    },
                )
            } else if partition.is_some() {
                (budget, 1)
            } else {
                (budget, options.max_parts.clamp(1, 64) as i32)
            };
            let cmd = PopCommand {
                wait,
                request_id: uuidv7_bytes(), // a fresh command per attempt (§5.4)
                tenant: ctx.tenant.clone(),
                queue: queue.clone(),
                partition: partition.clone(),
                group: group.clone(),
                worker: worker.clone(),
                budget: attempt_budget,
                // A pinned pop is one partition; a wildcard/discovery pop may
                // sweep up to the batch (clamped to the 64-wide checkout ceiling),
                // or the autopilot's width.
                max_parts: attempt_parts,
                lease_seconds,
                auto_ack,
                conflate: group != QUEUE_MODE_GROUP && options.conflate,
                sub: sub.clone(),
                skip_window_debounce: false,
                namespace: namespace.clone(),
                task: task.clone(),
                create_cfg: if wildcard_create {
                    Some(default_queue_config(&queue))
                } else {
                    None
                },
                deadline_us,
            };
            let command = match &partition {
                Some(_) => Command::PopPinned(cmd),
                None if !namespace.is_empty() || !task.is_empty() => Command::PopDiscover(cmd),
                None => Command::PopWildcard(cmd),
            };

            // Every pop goes to the consumption engine on the leader (a
            // follower forwards it there): the engine answers from memory, and
            // holds a long-poll until data or `deadline_us`.
            let t_submit = std::time::Instant::now();
            crate::rsm::dbgctr::inc(&crate::rsm::dbgctr::C.pop_h_submits, 1);
            let reply = self.submit(ctx, command).await?;
            crate::rsm::dbgctr::inc(
                &crate::rsm::dbgctr::C.pop_h_submit_us,
                t_submit.elapsed().as_micros() as u64,
            );
            let claims = match reply {
                Reply::Done { outcome, .. } => match outcome {
                    Outcome::Pop(o) => o.claims,
                    other => {
                        return Err(RsmError::Internal(format!(
                            "pop got a non-pop outcome: {other:?}"
                        )))
                    }
                },
                other => return Err(reply_error(other)),
            };

            if claims.is_empty() {
                crate::rsm::dbgctr::inc(&crate::rsm::dbgctr::C.pop_h_submit_empty, 1);
            }
            if !claims.is_empty() {
                if let (true, Some(plan)) = (options.auto_parts, last_plan.as_mut()) {
                    // The echo reports the width the engine used.
                    plan.partitions = claims.len().min(u32::MAX as usize) as u32;
                }
                if auto && !auto_ack {
                    // The lease's drain clock starts (the batch's input).
                    let n: u64 = claims
                        .iter()
                        .map(|c| c.end_offset.saturating_sub(c.start_offset) + 1)
                        .sum();
                    self.autopilot
                        .delivered(&gate_key, &worker, n.min(u32::MAX as u64) as u32);
                }
                let t_render = std::time::Instant::now();
                let answer = self
                    .answer_pop(
                        ctx,
                        &queue,
                        &group,
                        &worker,
                        auto_ack,
                        claims,
                        options.conflate_requested,
                        last_plan,
                        filtered,
                    )
                    .await;
                crate::rsm::dbgctr::inc(
                    &crate::rsm::dbgctr::C.pop_h_render_us,
                    t_render.elapsed().as_micros() as u64,
                );
                return answer;
            }

            // Empty. Long-poll only for a queue-scoped pop (§9.5); discovery has
            // no single gate here.
            if !wait || partition.is_none() && (!namespace.is_empty() || !task.is_empty()) {
                return self
                    .answer_pop(
                        ctx,
                        &queue,
                        &group,
                        &worker,
                        auto_ack,
                        Vec::new(),
                        options.conflate_requested,
                        last_plan,
                        filtered,
                    )
                    .await;
            }
            // The engine held this long-poll until its deadline: nothing came.
            // An empty answer that came back EARLY was not held (a queue that
            // does not exist yet, a group the engine just dropped): park here
            // until the engine wakes the group's gate, or a short re-poll.
            let held =
                wall_micros().saturating_add(POP_SUBMIT_MIN.as_micros() as i64) >= deadline_us;
            let remaining = ctx.deadline.remaining();
            if held || remaining.is_zero() {
                return self
                    .answer_pop(
                        ctx,
                        &queue,
                        &group,
                        &worker,
                        auto_ack,
                        Vec::new(),
                        options.conflate_requested,
                        last_plan,
                        filtered,
                    )
                    .await;
            }
            let park = remaining.min(self.pop_park_recheck).min(UNHELD_REPOLL);
            // The dashboard's parked gauge (1 Hz samples, data.rs ≈1197).
            let _parked = crate::metrics::global().map(|m| m.parked.enter(&ctx.tenant, &queue));
            let _pinned = partition
                .is_some()
                .then(|| self.gates.park_pinned(&gate_key));
            let t_park = std::time::Instant::now();
            crate::rsm::dbgctr::inc(&crate::rsm::dbgctr::C.pop_h_parks, 1);
            let woke = self.gates.wait(&gate_key, park).await;
            crate::rsm::dbgctr::inc(
                &crate::rsm::dbgctr::C.pop_h_park_us,
                t_park.elapsed().as_micros() as u64,
            );
            if woke {
                crate::rsm::dbgctr::inc(&crate::rsm::dbgctr::C.pop_h_park_woke, 1);
            }
            if ctx.deadline.expired() {
                return self
                    .answer_pop(
                        ctx,
                        &queue,
                        &group,
                        &worker,
                        auto_ack,
                        Vec::new(),
                        options.conflate_requested,
                        last_plan,
                        filtered,
                    )
                    .await;
            }
            // Loop and re-poll.
        }
    }

    /// A pop's answer: the claims rendered (`render_claims`), with the
    /// conflation echo, the autopilot's and the filtered one ([`PopEcho`]).
    #[allow(clippy::too_many_arguments)]
    async fn answer_pop(
        &self,
        ctx: &ReqCtx,
        queue: &str,
        group: &str,
        worker: &str,
        auto_ack: bool,
        claims: Vec<PopClaim>,
        requested: Option<bool>,
        plan: Option<super::autopilot::Plan>,
        filtered: bool,
    ) -> Result<PopOut, RsmError> {
        let on = self
            .effective_conflation(ctx, queue, group, &claims, requested)
            .await;
        let conflict = group != QUEUE_MODE_GROUP && matches!(requested, Some(r) if r != on);
        let echo = PopEcho {
            conflation: on,
            conflict,
            plan,
            filtered,
        };
        self.render_claims(ctx, queue, group, worker, auto_ack, claims, echo)
            .await
    }

    /// The group's EFFECTIVE conflation policy for this answer (§3.3). With claims
    /// it is what they applied: the planner already let the stored policy win,
    /// or used the request's when this pop registered the group. Without, it is
    /// the stored policy, or the request's when the group is not registered.
    /// Queue mode has no group to hang a policy on. A discovery pop spans
    /// queues, so an empty one answers with the request's value.
    async fn effective_conflation(
        &self,
        ctx: &ReqCtx,
        queue: &str,
        group: &str,
        claims: &[PopClaim],
        requested: Option<bool>,
    ) -> bool {
        if group == QUEUE_MODE_GROUP {
            return false;
        }
        if !claims.is_empty() {
            return claims.iter().any(|c| c.conflated);
        }
        let requested = requested.unwrap_or(false);
        if queue.is_empty() {
            return requested;
        }
        let store = self.store.clone();
        let (tenant, queue, group) = (ctx.tenant.clone(), queue.to_string(), group.to_string());
        tokio::task::spawn_blocking(move || {
            store.read(|r| Ok(r.group(&tenant, &queue, &group)?.map(|g| g.meta.conflation)))
        })
        .await
        .ok()
        .and_then(|r| r.ok())
        .flatten()
        .unwrap_or(requested)
    }

    /// Read every claim's payload off this node's files (§7.5) and render the
    /// pop wire body. The reads run on the blocking pool (I15).
    ///
    /// 2.12: the answer is paid from the answers budget as it grows
    /// ([`super::pop_stream`]). For the HTTP route ([`ReqCtx::pop_pieces`]) an
    /// answer larger than one piece comes back as soon as its first piece is
    /// rendered, the rest streamed; the render goes on behind it. A pop that
    /// finds no room for its first piece answers `429` and hands its claims
    /// back, as does one whose requester is gone or whose stream is cut.
    #[allow(clippy::too_many_arguments)]
    async fn render_claims(
        &self,
        ctx: &ReqCtx,
        queue: &str,
        group: &str,
        worker: &str,
        auto_ack: bool,
        claims: Vec<PopClaim>,
        echo: PopEcho,
    ) -> Result<PopOut, RsmError> {
        let store = self.store.clone();
        let reader = self.reader.clone();
        let qlog_reader = self.qlog_reader.clone();
        let encryption = self.encryption.clone();
        let repl = self.repl.clone();
        let tenant = ctx.tenant.clone();
        let queue = queue.to_string();
        let group = group.to_string();
        let worker = worker.to_string();
        let deadline = ctx.deadline;
        let frames = ctx.pop_frames;
        // From catalogue version 8 a stored frame may be a link or carry
        // headers, which the stored-records answer does not hand out.
        let route_frames = self.cluster_allows(crate::rsm::effect::VERSION_8);
        let budget = match &ctx.answers {
            Some(b) => b.0.clone(),
            None => crate::membudget::answers().clone(),
        };
        let (head_tx, head_rx) = if ctx.pop_pieces && !claims.is_empty() {
            let (tx, rx) = tokio::sync::oneshot::channel();
            (Some(tx), Some(rx))
        } else {
            (None, None)
        };
        let piece = match ctx.pop_piece_bytes {
            0 => super::pop_stream::piece_bytes(),
            n => n,
        };
        // A streamed answer may be cut after this call returned: the render
        // thread hands the claims back itself then.
        let local = LocalRelease {
            engine: self.engine.clone(),
            cmd_tx: self.cmd_tx.clone(),
        };

        let job = tokio::task::spawn_blocking(move || {
            let mut sink = match head_tx {
                Some(tx) => super::pop_stream::Sink::pieces(
                    budget,
                    piece,
                    auto_ack,
                    deadline,
                    POP_ANSWER_MARGIN,
                    tx,
                ),
                None => {
                    super::pop_stream::Sink::whole(budget, auto_ack, deadline, POP_ANSWER_MARGIN)
                }
            };
            sink.flags = echo.flags();
            // PERF-1: pop payload read latency — the blocking segment render.
            // The clock read is gated on the knob (`stamp` is `None` when
            // metrics are off) so the ablation prices it, not just the record.
            let r0 = crate::rsm::timing::stamp();
            let out = render_pop_blocking(
                &store,
                &reader,
                qlog_reader.as_ref(),
                &encryption,
                &tenant,
                &queue,
                &group,
                &worker,
                auto_ack,
                &claims,
                deadline,
                frames,
                route_frames,
                &echo,
                &mut sink,
            );
            if let Some(r0) = r0 {
                crate::rsm::timing::metrics()
                    .pop_read
                    .record_dur(r0.elapsed());
            }
            let (answer, hand_back) = sink.finish(out);
            if hand_back {
                release_claim_list(&repl, Some(local), &tenant, &queue, &group, &claims);
            }
            answer
        });
        match head_rx {
            // The head comes on its own channel: the render may go on after it.
            Some(rx) => rx
                .await
                .map_err(|_| RsmError::Internal("pop render task ended".into()))?,
            None => job
                .await
                .map_err(|e| RsmError::Internal(format!("pop render task: {e}")))?
                .unwrap_or_else(|| Err(RsmError::Internal("pop render: no answer".into()))),
        }
    }
}

/// Per-partition read context for the render.
struct PartInfo {
    name: String,
    queue: String,
    bucket: u16,
    sealed: Vec<u32>,
    /// The retention watermark when the render read the row: an offset below
    /// it is gone by policy.
    log_start: u64,
}

/// The blocking render: one store read for every claimed partition's name and
/// sealed-file list, then a segment read per claimed segment.
#[allow(clippy::too_many_arguments)]
fn render_pop_blocking(
    store: &HeedStore,
    reader: &segments::Reader,
    qlog_reader: Option<&QLogReader>,
    encryption: &crate::encryption::Encryption,
    tenant: &str,
    top_queue: &str,
    group: &str,
    worker: &str,
    auto_ack: bool,
    claims: &[PopClaim],
    deadline: super::Deadline,
    frames: bool,
    route_frames: bool,
    echo: &PopEcho,
    sink: &mut super::pop_stream::Sink,
) -> Result<PopOut, String> {
    // Resolve every claimed pid's partition row + sealed files in one read txn.
    //
    // PLAN_RAFT_DRAIN_FIX P1.4: the pop is answered right after APPLY, which can
    // precede the store commit by a few ms (I4: the payload is in the files, the
    // ROWS wait for the next commit). A partition CREATED in that window has no
    // committed row yet; skipping its claim sent the client a batch without
    // those messages, so they were never acked and the lease froze the
    // partition for its whole length (measured: ~48 partitions at startup). Wait
    // for the commit instead (bounded), and count what still misses.
    let mut infos: std::collections::HashMap<Pid, PartInfo> = std::collections::HashMap::new();
    for attempt in 0..50u32 {
        if attempt > 0 {
            crate::rsm::dbgctr::inc(&crate::rsm::dbgctr::C.render_part_retry, 1);
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        render_part_infos(store, tenant, claims, &mut infos)?;
        if claims.iter().all(|c| infos.contains_key(&c.pid)) {
            break;
        }
    }
    let missing = claims
        .iter()
        .filter(|c| !infos.contains_key(&c.pid))
        .count();
    if missing > 0 {
        crate::rsm::dbgctr::inc(&crate::rsm::dbgctr::C.render_part_missing, missing as u64);
    }
    // The stored records as they are, when the client asked for them and
    // nothing has to be done to a message on the way out (no decryption, no
    // conflation). A record that is not readable here, or that holds a message
    // the key encrypted, leaves the whole answer to the JSON render, which
    // waits for it and stops before a gap.
    if frames && !claims.iter().any(|c| c.conflated) {
        if let Some(ql) = qlog_reader {
            if let Some(out) = render_pop_frames(
                ql,
                encryption.is_enabled(),
                route_frames,
                tenant,
                top_queue,
                group,
                worker,
                auto_ack,
                claims,
                &infos,
                echo,
                sink,
            )? {
                return Ok(out);
            }
        }
    }
    render_pop_body(
        store,
        qlog_reader,
        reader,
        encryption,
        tenant,
        top_queue,
        group,
        worker,
        auto_ack,
        claims,
        deadline,
        &infos,
        echo,
        sink,
    )
}

/// Fill `infos` with the committed partition row + sealed files of every claim
/// not resolved yet (one read txn).
fn render_part_infos(
    store: &HeedStore,
    tenant: &str,
    claims: &[PopClaim],
    infos: &mut std::collections::HashMap<Pid, PartInfo>,
) -> Result<(), String> {
    store
        .read(|r| {
            for c in claims {
                if infos.contains_key(&c.pid) {
                    continue;
                }
                let Some(part) = r.partition(c.pid)? else {
                    continue;
                };
                let bucket = bucket_of(tenant, &part.queue, &part.partition);
                let mut sealed = Vec::new();
                r.scan_partition_files(c.pid, usize::MAX, &mut |f| {
                    sealed.push(f);
                    true
                })?;
                infos.insert(
                    c.pid,
                    PartInfo {
                        name: part.partition,
                        queue: part.queue,
                        bucket,
                        sealed,
                        log_start: part.log_start,
                    },
                );
            }
            Ok(())
        })
        .map_err(|e| format!("pop render read: {e}"))
}

/// The bytes of one message's JSON besides its payload, ids and names (the
/// keys, two uuids, the date, the numbers): what `Sink::reserve` adds to a
/// message's own lengths.
const MSG_JSON_OVERHEAD: usize = 320;

/// Tests: the render of `(queue, offset)` and past it fails as a read error.
#[cfg(test)]
static FAIL_READ_AT: std::sync::Mutex<Option<(String, u64)>> = std::sync::Mutex::new(None);

/// How much of a record of links the render rebuilds at once (2.12): about
/// the bytes of a small piece, so the linked messages of one record are in
/// memory a window at a time.
const LINK_WINDOW_BYTES: usize = 1 << 20;

/// Render the pop wire body from the resolved partition infos.
#[allow(clippy::too_many_arguments)]
fn render_pop_body(
    store: &HeedStore,
    qlog_reader: Option<&QLogReader>,
    reader: &segments::Reader,
    encryption: &crate::encryption::Encryption,
    tenant: &str,
    top_queue: &str,
    group: &str,
    worker: &str,
    auto_ack: bool,
    claims: &[PopClaim],
    deadline: super::Deadline,
    infos: &std::collections::HashMap<Pid, PartInfo>,
    echo: &PopEcho,
    sink: &mut super::pop_stream::Sink,
) -> Result<PopOut, String> {
    use super::pop_stream::STOPPED;
    let lease_id = if auto_ack || claims.is_empty() {
        ""
    } else {
        worker
    };
    let (first_name, first_pid) = claims
        .first()
        .map(|c| {
            (
                infos.get(&c.pid).map(|i| i.name.as_str()).unwrap_or(""),
                c.pid.to_string(),
            )
        })
        .unwrap_or(("", String::new()));

    // A filtered group's pop reads its hidden queue: the client sees the
    // queue it named.
    let top_queue = crate::rsm::route::shown_name(top_queue);
    let mut retained = crate::rsm::route::link::retained_from(store);
    let mut out = String::with_capacity(256 + top_queue.len());
    out.push_str("{\"success\":true,\"queue\":\"");
    crate::util::json_escape_into(&mut out, top_queue);
    out.push_str("\",\"partition\":\"");
    crate::util::json_escape_into(&mut out, first_name);
    out.push_str("\",\"partitionId\":\"");
    crate::util::json_escape_into(&mut out, &first_pid);
    out.push_str("\",\"leaseId\":\"");
    crate::util::json_escape_into(&mut out, lease_id);
    out.push_str("\",\"consumerGroup\":\"");
    crate::util::json_escape_into(&mut out, group);
    out.push_str("\",\"messages\":[");

    let dl = Some(deadline.instant());
    let mut count = 0usize;
    // Dashboard: per queue (messages, Σ lag ms, max lag ms), lag = delivery −
    // creation.
    let now_ms = wall_micros() / 1000;
    let mut per_q: std::collections::HashMap<&str, (u64, u64, u64)> =
        std::collections::HashMap::new();
    // The claim weighs messages by their `txns` rows and stops at
    // `QUEEN_POP_MAX_BYTES`; messages it could not weigh (read from the
    // queue log, older rows) are stopped here, at twice that, so an estimate
    // that came out a little low does not cut a batch. What is not rendered
    // stays under the lease and comes back when it expires, as a message
    // missing on disk does; an ack names only what went out. An auto-ack
    // claim has moved its cursor already: it is rendered whole.
    let backstop = crate::frames::pop_max_bytes().saturating_mul(2);
    'claims: for claim in claims {
        let Some(info) = infos.get(&claim.pid) else {
            continue;
        };
        let attempt = claim.delivery_attempt.max(1);
        let partition_id = claim.pid.to_string();
        // Phase A2: the queue-log id for this partition's queue, when the qlog
        // read path is on. The claimed offsets are all committed (the claim came
        // from a committed plan), and the qlog is flushed BEFORE the store commit
        // that made them committed, so the record is always present — a `None`
        // here is a genuine gap, exactly as a segment miss.
        let qlog_qid = qlog_reader.map(|_| QLogReader::queue_id_of(tenant, &info.queue));
        let mut off = claim.start_offset;
        // DIAG (render gaps): one bounded wait per claim for a missing record.
        let mut waited = false;
        // The log file the claim's last record was read from: its next one
        // is looked for there first.
        let mut file_hint: Option<u64> = None;
        while off <= claim.end_offset {
            // The payload bytes: from the QUEUE LOG when the knob is on (Phase
            // A2), else the segment files. Both return the same `(base_offset,
            // created_at, count, blob)` for a committed offset, so the rendered
            // wire body is byte-identical.
            // Tests: a read that fails on a chosen record (a later piece's).
            #[cfg(test)]
            if let Some((q, at)) = FAIL_READ_AT.lock().unwrap().as_ref() {
                if *q == info.queue && off >= *at {
                    return Err(format!("injected read error at {off}"));
                }
            }
            let popped: Option<(u64, i64, u32, Vec<u8>)> = match (qlog_reader, qlog_qid) {
                (Some(ql), Some(qid)) => {
                    match ql.read_owned_hinted(qid, claim.pid, off, &mut file_hint) {
                        Ok(Some(r)) => Some((r.base_offset, r.created_at_us, r.count, r.payload)),
                        Ok(None) if !waited => {
                            waited = true;
                            use crate::rsm::dbgctr::{inc, C};
                            inc(&C.render_gap_claims, 1);
                            let before = ql.describe(qid, claim.pid, off);
                            let mut got = None;
                            for _ in 0..50 {
                                std::thread::sleep(std::time::Duration::from_millis(1));
                                if let Ok(Some(r)) = ql.read_owned(qid, claim.pid, off) {
                                    got = Some(r);
                                    break;
                                }
                            }
                            static LOGGED: std::sync::atomic::AtomicU64 =
                                std::sync::atomic::AtomicU64::new(0);
                            if LOGGED.fetch_add(1, std::sync::atomic::Ordering::Relaxed) < 40 {
                                // Through the logger, not `eprintln!`: that
                                // macro panics when stderr cannot be written.
                                tracing::warn!(
                                    target: "pop",
                                    "RENDER_GAP pid={} off={off} claim={}..={} attempt={} recovered={} | {before} || after: {}",
                                    claim.pid,
                                    claim.start_offset,
                                    claim.end_offset,
                                    claim.delivery_attempt,
                                    got.is_some(),
                                    ql.describe(qid, claim.pid, off)
                                );
                            }
                            match got {
                                Some(r) => {
                                    inc(&C.render_gap_recovered, 1);
                                    Some((r.base_offset, r.created_at_us, r.count, r.payload))
                                }
                                None => None,
                            }
                        }
                        Ok(None) => None,
                        Err(e) => {
                            return Err(format!(
                                "read pop payload (qlog) at pid {} off {off}: {e}",
                                claim.pid
                            ))
                        }
                    }
                }
                _ => match reader.read_at_within(info.bucket, claim.pid, off, &info.sealed, dl) {
                    Ok(Some(f)) => Some((f.base_offset, f.created_at_us, f.count, f.blob)),
                    Ok(None) => None,
                    Err(e) => {
                        return Err(format!(
                            "read pop payload at pid {} off {off}: {e}",
                            claim.pid
                        ))
                    }
                },
            };
            let (base, created_at_us, frame_count, blob) = match popped {
                Some(t) => t,
                // Retention removed it after the claim (gone by policy), or
                // the claim is an auto-ack one: its cursor already moved past
                // the whole claim and no lease brings anything back, so
                // stopping here would lose every message after this one.
                None if off < info.log_start || auto_ack => {
                    crate::rsm::dbgctr::inc(&crate::rsm::dbgctr::C.render_gap_offsets, 1);
                    off += 1;
                    continue;
                }
                None => {
                    // A record that must be here is not. Deliver what came
                    // before it and nothing past it: an ack is implicit up to
                    // the highest offset it names, so a later message's ack
                    // would complete this one too — a message its consumer
                    // never saw, lost. Left under the lease, it comes back
                    // when the lease expires (and this line says why).
                    crate::rsm::dbgctr::inc(&crate::rsm::dbgctr::C.render_gap_truncated, 1);
                    static TRUNC_LOGGED: std::sync::atomic::AtomicU64 =
                        std::sync::atomic::AtomicU64::new(0);
                    if TRUNC_LOGGED.fetch_add(1, std::sync::atomic::Ordering::Relaxed) < 100 {
                        tracing::warn!(
                            target: "rsm",
                            pid = claim.pid,
                            offset = off,
                            claim_start = claim.start_offset,
                            claim_end = claim.end_offset,
                            log_start = info.log_start,
                            "pop render: a claimed message is not readable here; the delivery stops before it"
                        );
                    }
                    break;
                }
            };
            let seg_created = iso_from_us(created_at_us);
            // A reading queue's links, read through to their messages. 2.12:
            // a window of about one piece at a time (`resolve_window`), so a
            // record of many links to large messages is never rebuilt whole.
            let links = qlog_reader.filter(|_| crate::frames::any_link(&blob));
            let mut window_from = 0usize;
            let mut blob = Some(blob);
            loop {
                // `stamps`: a link's message keeps the time it was pushed, not
                // the time its link was written (a catch-up's, long after).
                let (window, first, last, stamps) = match links {
                    Some(ql) => {
                        let w = crate::rsm::route::link::resolve_window(
                            ql,
                            blob.as_deref().unwrap_or_default(),
                            &mut retained,
                            window_from,
                            LINK_WINDOW_BYTES,
                        );
                        let first = window_from;
                        window_from = w.next;
                        (w.blob, first, w.last, w.stamps)
                    }
                    None => (blob.take().unwrap_or_default(), 0, true, Vec::new()),
                };
                let frames = unpack_frames_ref(&window);
                if let Some(frames) = frames {
                    for (k, fr) in frames.iter().enumerate() {
                        let i = first + k;
                        let msg_off = base + i as u64;
                        if msg_off < off
                            || msg_off < claim.start_offset
                            || msg_off > claim.end_offset
                        {
                            continue;
                        }
                        // A link whose message its source no longer keeps: gone,
                        // as a message past its TTL. The next ack (or the
                        // reader's own retention) moves the cursor past it.
                        if fr.is_link() {
                            continue;
                        }
                        if count > 0 && !auto_ack && sink.total(&out) >= backstop {
                            crate::rsm::dbgctr::inc(&crate::rsm::dbgctr::C.render_gap_truncated, 1);
                            break 'claims;
                        }
                        // 2.12: room for this message, paid, before it is
                        // written (a new piece when it does not fit). The
                        // estimate is the bytes as they are; escapes that make
                        // it longer are paid after (`settle`).
                        let est = MSG_JSON_OVERHEAD
                            + fr.payload.len()
                            + fr.txn.len()
                            + fr.producer_sub.map_or(0, |p| p.len())
                            + fr.headers.map_or(0, |h| 2 * h.len())
                            + info.name.len()
                            + 2 * (partition_id.len() + lease_id.len() + group.len());
                        sink.reserve(&mut out, est)
                            .map_err(|_| STOPPED.to_string())?;
                        if count > 0 {
                            out.push(',');
                        }
                        out.push_str("{\"id\":\"");
                        crate::frames::uuid_hex_into(&mut out, &fr.message_id);
                        out.push_str("\",\"transactionId\":\"");
                        crate::util::json_escape_into(&mut out, fr.txn);
                        out.push_str("\",\"traceId\":");
                        match &fr.trace_id {
                            Some(t) => {
                                out.push('"');
                                crate::frames::uuid_hex_into(&mut out, t);
                                out.push('"');
                            }
                            None => out.push_str("null"),
                        }
                        out.push_str(",\"data\":");
                        let decrypted = fr
                            .encrypted
                            .then(|| encryption.decrypt_payload_bytes(fr.payload))
                            .flatten();
                        let payload = decrypted.as_deref().unwrap_or(fr.payload);
                        if payload.is_empty() {
                            out.push_str("null");
                        } else {
                            push_utf8(&mut out, payload);
                        }
                        out.push_str(",\"producerSub\":");
                        match &fr.producer_sub {
                            Some(ps) => {
                                out.push('"');
                                crate::util::json_escape_into(&mut out, ps);
                                out.push('"');
                            }
                            None => out.push_str("null"),
                        }
                        if let Some(h) = fr.headers {
                            out.push_str(",\"headers\":");
                            crate::frames::headers_json_into(&mut out, h);
                        }
                        let own_stamp = stamps.get(k).copied().flatten();
                        out.push_str(",\"createdAt\":\"");
                        match own_stamp {
                            Some(us) => out.push_str(&iso_from_us(us)),
                            None => out.push_str(&seg_created),
                        }
                        out.push_str("\",\"partitionId\":\"");
                        crate::util::json_escape_into(&mut out, &partition_id);
                        out.push_str("\",\"partition\":\"");
                        crate::util::json_escape_into(&mut out, &info.name);
                        out.push_str("\",\"leaseId\":\"");
                        crate::util::json_escape_into(&mut out, lease_id);
                        out.push_str("\",\"consumerGroup\":\"");
                        crate::util::json_escape_into(&mut out, group);
                        out.push_str("\",\"deliveryAttempt\":");
                        out.push_str(&attempt.to_string());
                        out.push_str(",\"offset\":");
                        out.push_str(&msg_off.to_string());
                        out.push('}');
                        sink.settle(&out).map_err(|_| STOPPED.to_string())?;
                        count += 1;
                        let lag_ms =
                            (now_ms - own_stamp.unwrap_or(created_at_us) / 1000).max(0) as u64;
                        let e = per_q.entry(info.queue.as_str()).or_insert((0, 0, 0));
                        e.0 += 1;
                        e.1 += lag_ms;
                        e.2 = e.2.max(lag_ms);
                    }
                }
                if last {
                    break;
                }
            }
            // Advance past this whole segment; a claim range is a run of segments.
            off = base + frame_count as u64;
        }
        // silence the unused warning on info.queue (kept for a future
        // per-partition top-level queue on discovery).
        let _ = &info.queue;
    }

    sink.reserve(&mut out, 256)
        .map_err(|_| STOPPED.to_string())?;
    out.push_str("],\"partitionsClaimed\":");
    out.push_str(&claims.len().to_string());
    out.push('}');
    echo.apply(&mut out);
    // Dashboard counters (data.rs ≈1247): the pop request and its messages;
    // per queue its messages and lag, or an empty pop; autoAck is an ack.
    if let Some(m) = crate::metrics::global() {
        m.pop.record_request(count);
        if count == 0 && !top_queue.is_empty() {
            m.per_queue.add_pop_empty(tenant, top_queue);
        }
        for (q, (n, sum, max)) in &per_q {
            m.per_queue.add_pop(tenant, q, *n);
            m.per_queue.add_pop_lag(tenant, q, *sum, *max, *n);
            if auto_ack {
                m.per_queue.add_ack(tenant, q, *n, 0);
            }
        }
        if auto_ack && count > 0 {
            m.ack.record_request(count);
            m.ack_success
                .fetch_add(count as u64, std::sync::atomic::Ordering::Relaxed);
        }
    }
    let (conflation, conflation_conflict, filtered) = echo.flags();
    Ok(PopOut {
        body: out,
        empty: count == 0,
        conflation,
        conflation_conflict,
        filtered,
        frames: None,
        permit: None,
        stream: None,
    })
}

/// The pop answer as the stored records, for a client that asked for them
/// (`frames=true`): each record's payload goes out as the queue log holds it,
/// zstd frame included, so nothing is decompressed or rendered here. All
/// integers little-endian:
///
/// ```text
/// "QPF1" | u8 1 | u32 len, the answer's own keys as one JSON object
/// u16 len, queue | u16 len, leaseId | u16 len, consumerGroup | u32 claims
/// per claim:  u64 partitionId | u16 len, partition | u64 start | u64 end | u32 deliveryAttempt | u32 records
/// per record: u64 base_offset | i64 created_at_us | u32 count | u8 codec (0 raw, 1 zstd) | u32 len | bytes
/// ```
///
/// A record's bytes are `count` frames (`crate::frames`); message `i` of it
/// has offset `base_offset + i` and belongs to the delivery when that lies in
/// the claim's `start..=end`. The JSON object is [`PopOut::body`]
/// (`{"frames":true}` plus the conflation echo and the autopilot's choice).
/// 2.12: [`PopOut::frames`] is the WHOLE answer, its first line included, so
/// the route sends it without a second copy; its buffer is paid from the
/// answers budget as it grows (`Sink::reserve_vec`). `None` when a claimed record is not readable, or, with
/// `check_encrypted` (the broker has a key), when one holds an encrypted
/// message: the queue's policy may have changed since, the message's own flag
/// has not, and only the JSON render decrypts.
#[allow(clippy::too_many_arguments)]
fn render_pop_frames(
    ql: &QLogReader,
    check_encrypted: bool,
    route_frames: bool,
    tenant: &str,
    top_queue: &str,
    group: &str,
    worker: &str,
    auto_ack: bool,
    claims: &[PopClaim],
    infos: &std::collections::HashMap<Pid, PartInfo>,
    echo: &PopEcho,
    sink: &mut super::pop_stream::Sink,
) -> Result<Option<PopOut>, String> {
    fn text(out: &mut Vec<u8>, s: &str) {
        let n = s.len().min(u16::MAX as usize);
        out.extend_from_slice(&(n as u16).to_le_bytes());
        out.extend_from_slice(&s.as_bytes()[..n]);
    }
    let lease_id = if auto_ack || claims.is_empty() {
        ""
    } else {
        worker
    };
    // The answer's own keys, with the echoes, as the JSON answer has them.
    let mut keys = "{\"frames\":true}".to_string();
    echo.apply(&mut keys);
    let mut out: Vec<u8> = Vec::with_capacity(4 * 1024);
    out.extend_from_slice(b"QPF1");
    out.push(1);
    out.extend_from_slice(&(keys.len() as u32).to_le_bytes());
    out.extend_from_slice(keys.as_bytes());
    text(&mut out, top_queue);
    text(&mut out, lease_id);
    text(&mut out, group);
    let claims_at = out.len();
    out.extend_from_slice(&0u32.to_le_bytes());
    let mut n_claims = 0u32;
    let mut count = 0usize;
    let now_ms = wall_micros() / 1000;
    let mut per_q: std::collections::HashMap<&str, (u64, u64, u64)> =
        std::collections::HashMap::new();
    for claim in claims {
        let Some(info) = infos.get(&claim.pid) else {
            continue;
        };
        let qid = QLogReader::queue_id_of(tenant, &info.queue);
        sink.reserve_vec(&mut out, 64 + info.name.len())
            .map_err(|_| super::pop_stream::STOPPED.to_string())?;
        out.extend_from_slice(&claim.pid.to_le_bytes());
        text(&mut out, &info.name);
        out.extend_from_slice(&claim.start_offset.to_le_bytes());
        out.extend_from_slice(&claim.end_offset.to_le_bytes());
        out.extend_from_slice(&claim.delivery_attempt.max(1).to_le_bytes());
        let records_at = out.len();
        out.extend_from_slice(&0u32.to_le_bytes());
        let mut n_records = 0u32;
        let mut off = claim.start_offset;
        while off <= claim.end_offset {
            let rec = match ql.read_stored(qid, claim.pid, off) {
                Ok(Some(r)) if r.count > 0 => r,
                Ok(_) => return Ok(None),
                Err(e) => {
                    return Err(format!(
                        "read pop payload (qlog, stored) at pid {} off {off}: {e}",
                        claim.pid
                    ))
                }
            };
            let mask = if check_encrypted {
                crate::frames::FLAG_ENCRYPTED
            } else {
                0
            } | if route_frames {
                crate::frames::FLAG_LINK | crate::frames::FLAG_HEADERS
            } else {
                0
            };
            if mask != 0 && stored_holds(&rec, mask) {
                return Ok(None);
            }
            sink.reserve_vec(&mut out, 32 + rec.payload.len())
                .map_err(|_| super::pop_stream::STOPPED.to_string())?;
            out.extend_from_slice(&rec.base_offset.to_le_bytes());
            out.extend_from_slice(&rec.created_at_us.to_le_bytes());
            out.extend_from_slice(&rec.count.to_le_bytes());
            out.push(u8::from(rec.zstd));
            out.extend_from_slice(&(rec.payload.len() as u32).to_le_bytes());
            out.extend_from_slice(&rec.payload);
            n_records += 1;
            let last = rec.base_offset + u64::from(rec.count) - 1;
            let (lo, hi) = (off.max(rec.base_offset), claim.end_offset.min(last));
            if hi >= lo {
                let n = hi - lo + 1;
                count += n as usize;
                let lag_ms = (now_ms - rec.created_at_us / 1000).max(0) as u64;
                let e = per_q.entry(info.queue.as_str()).or_insert((0, 0, 0));
                e.0 += n;
                e.1 += lag_ms * n;
                e.2 = e.2.max(lag_ms);
            }
            off = last + 1;
        }
        out[records_at..records_at + 4].copy_from_slice(&n_records.to_le_bytes());
        n_claims += 1;
    }
    out[claims_at..claims_at + 4].copy_from_slice(&n_claims.to_le_bytes());
    // The dashboard counters, as the JSON render keeps them.
    if let Some(m) = crate::metrics::global() {
        m.pop.record_request(count);
        if count == 0 && !top_queue.is_empty() {
            m.per_queue.add_pop_empty(tenant, top_queue);
        }
        for (q, (n, sum, max)) in &per_q {
            m.per_queue.add_pop(tenant, q, *n);
            m.per_queue.add_pop_lag(tenant, q, *sum, *max, *n);
            if auto_ack {
                m.per_queue.add_ack(tenant, q, *n, 0);
            }
        }
        if auto_ack && count > 0 {
            m.ack.record_request(count);
            m.ack_success
                .fetch_add(count as u64, std::sync::atomic::Ordering::Relaxed);
        }
    }
    let (conflation, conflation_conflict, filtered) = echo.flags();
    Ok(Some(PopOut {
        // The answer's own keys: the conflation echo and the autopilot's
        // choice are added to this object as they are to the JSON answer, and
        // it travels in front of the records.
        body: keys,
        empty: count == 0,
        conflation,
        conflation_conflict,
        filtered,
        frames: Some(out),
        permit: None,
        stream: None,
    }))
}

/// Whether a stored record holds a frame with a flag of `mask` (encrypted,
/// headers, a link: what only the JSON render reads).
///
/// A compressed record is not opened for a link or headers: its mark says
/// whether it holds one ([`crate::rsm::qlog::codec::mark_of`]; no mark, none).
/// Only a flag the mark does not answer for (an encrypted message, asked for
/// when the broker has a key) is read from the frames, and then a payload
/// that does not decompress counts as holding it: the JSON render deals with
/// it.
pub(crate) fn stored_holds(rec: &crate::rsm::qlog::StoredRecord, mask: u8) -> bool {
    use crate::rsm::qlog::codec;
    if !rec.zstd {
        return crate::frames::any_flag(&rec.payload, mask);
    }
    if codec::mark_of(&rec.payload).is_some_and(|flags| flags & mask != 0) {
        return true;
    }
    let rest = mask & !codec::MARKED_FLAGS;
    if rest == 0 {
        return false;
    }
    match codec::decompress(&rec.payload) {
        Ok(raw) => crate::frames::any_flag(&raw, rest),
        Err(_) => true,
    }
}

// ---------------------------------------------------------------------------
// Ack
// ---------------------------------------------------------------------------

/// `Option<Cow<str>>` that borrows from the body when the JSON string has no
/// escapes. serde's `#[serde(borrow)]` does that for a bare `Cow<str>` only:
/// inside an `Option` it allocates a `String` per value.
mod opt_cow {
    use serde::de::{Deserializer, Error, Visitor};
    use std::borrow::Cow;
    use std::fmt;

    struct Str;
    impl<'de> Visitor<'de> for Str {
        type Value = Cow<'de, str>;
        fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
            f.write_str("a string")
        }
        fn visit_borrowed_str<E: Error>(self, v: &'de str) -> Result<Self::Value, E> {
            Ok(Cow::Borrowed(v))
        }
        fn visit_str<E: Error>(self, v: &str) -> Result<Self::Value, E> {
            Ok(Cow::Owned(v.to_owned()))
        }
        fn visit_string<E: Error>(self, v: String) -> Result<Self::Value, E> {
            Ok(Cow::Owned(v))
        }
    }
    struct Opt;
    impl<'de> Visitor<'de> for Opt {
        type Value = Option<Cow<'de, str>>;
        fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
            f.write_str("a string or null")
        }
        fn visit_none<E: Error>(self) -> Result<Self::Value, E> {
            Ok(None)
        }
        fn visit_unit<E: Error>(self) -> Result<Self::Value, E> {
            Ok(None)
        }
        fn visit_some<D: Deserializer<'de>>(self, d: D) -> Result<Self::Value, D::Error> {
            d.deserialize_str(Str).map(Some)
        }
    }
    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Option<Cow<'de, str>>, D::Error> {
        d.deserialize_option(Opt)
    }
}

type OptStr<'a> = Option<std::borrow::Cow<'a, str>>;

#[derive(Deserialize)]
struct AckBodyIn<'a> {
    // single
    #[serde(
        borrow,
        default,
        deserialize_with = "opt_cow::deserialize",
        rename = "transactionId"
    )]
    transaction_id: OptStr<'a>,
    #[serde(
        borrow,
        default,
        deserialize_with = "opt_cow::deserialize",
        rename = "partitionId"
    )]
    partition_id: OptStr<'a>,
    #[serde(borrow, default, deserialize_with = "opt_cow::deserialize")]
    status: OptStr<'a>,
    #[serde(
        borrow,
        default,
        deserialize_with = "opt_cow::deserialize",
        rename = "leaseId"
    )]
    lease_id: OptStr<'a>,
    #[serde(borrow, default, deserialize_with = "opt_cow::deserialize")]
    error: OptStr<'a>,
    // batch
    #[serde(borrow, default)]
    acknowledgments: Vec<AckBodyItem<'a>>,
    /// The consumer group, read here when the caller did not name one: the
    /// route used to parse the whole body a first time for this key.
    #[serde(
        borrow,
        default,
        deserialize_with = "opt_cow::deserialize",
        rename = "consumerGroup"
    )]
    consumer_group: OptStr<'a>,
    /// `"counts"` asks for the totals instead of one object per item.
    #[serde(borrow, default, deserialize_with = "opt_cow::deserialize")]
    answer: OptStr<'a>,
}

#[derive(Deserialize)]
struct AckBodyItem<'a> {
    #[serde(
        borrow,
        default,
        deserialize_with = "opt_cow::deserialize",
        rename = "transactionId"
    )]
    transaction_id: OptStr<'a>,
    #[serde(
        borrow,
        default,
        deserialize_with = "opt_cow::deserialize",
        rename = "partitionId"
    )]
    partition_id: OptStr<'a>,
    #[serde(borrow, default, deserialize_with = "opt_cow::deserialize")]
    status: OptStr<'a>,
    #[serde(
        borrow,
        default,
        deserialize_with = "opt_cow::deserialize",
        rename = "leaseId"
    )]
    lease_id: OptStr<'a>,
    #[serde(borrow, default, deserialize_with = "opt_cow::deserialize")]
    error: OptStr<'a>,
}

/// One flat ack the receiver resolved: original index, txn, pid, worker, status,
/// error.
struct AckFlat {
    index: usize,
    txn: String,
    pid: Pid,
    worker: String,
    status: AckStatus,
    error: Option<String>,
}

fn ack_status_of(s: Option<&str>) -> AckStatus {
    match s.map(|x| x.to_ascii_lowercase()).as_deref() {
        Some("failed") => AckStatus::Failed,
        Some("dlq") => AckStatus::Dlq,
        Some("retry") => AckStatus::Retry,
        _ => AckStatus::Ok,
    }
}

impl RaftFacade {
    async fn ack_impl(&self, ctx: ReqCtx, req: AckReq) -> Result<AckOut, RsmError> {
        let body: AckBodyIn<'_> =
            serde_json::from_slice(&req.raw).map_err(|e| RsmError::Rejected {
                code: "bad_body".into(),
                message: format!("bad ack body: {e}"),
            })?;
        // The group: the caller's, or the body's own `consumerGroup`, bounded
        // here as the route bounded it (R-108).
        let group_of_body;
        let group: &str = if req.group.is_empty() {
            group_of_body = body
                .consumer_group
                .as_deref()
                .unwrap_or("__QUEUE_MODE__")
                .to_string();
            super::check_message_key_names(&ctx.tenant, "", Some(&group_of_body), None)?;
            &group_of_body
        } else {
            &req.group
        };
        let counts_only = body.answer.as_deref() == Some("counts");

        // Flatten single vs batch into (txn, partitionId, status, lease,
        // error), borrowed from the body.
        let mut raw_items: Vec<(&str, &str, AckStatus, &str, Option<&str>)> =
            Vec::with_capacity(body.acknowledgments.len().max(1));
        if !body.acknowledgments.is_empty() {
            for it in &body.acknowledgments {
                raw_items.push((
                    it.transaction_id.as_deref().unwrap_or(""),
                    it.partition_id.as_deref().unwrap_or(""),
                    ack_status_of(it.status.as_deref()),
                    it.lease_id.as_deref().unwrap_or(""),
                    it.error.as_deref(),
                ));
            }
        } else {
            raw_items.push((
                body.transaction_id.as_deref().unwrap_or(""),
                body.partition_id.as_deref().unwrap_or(""),
                ack_status_of(body.status.as_deref()),
                body.lease_id.as_deref().unwrap_or(""),
                body.error.as_deref(),
            ));
        }
        if raw_items.is_empty() {
            return Ok(AckOut { body: "[]".into() });
        }
        // POP AUTOPILOT: each lease this ack retires is a drain sample for its
        // lane's batch (items of one lease arrive together: count runs).
        if self.autopilot.tracking() {
            let mut run: Option<(&str, u32)> = None;
            for (_, _, _, lease, _) in &raw_items {
                match &mut run {
                    Some((l, n)) if *l == *lease => *n += 1,
                    _ => {
                        if let Some((l, n)) = run.take() {
                            self.autopilot.acked(l, n);
                        }
                        run = Some((*lease, 1));
                    }
                }
            }
            if let Some((l, n)) = run {
                self.autopilot.acked(l, n);
            }
        }

        // Resolve each `partitionId` (the numeric pid, see the module header)
        // to a pid; an unparsable one is a per-item error the render carries.
        let mut flats: Vec<AckFlat> = Vec::with_capacity(raw_items.len());
        let mut bad: Vec<(usize, String)> = Vec::new();
        for (i, (txn, pid_str, status, worker, error)) in raw_items.iter().enumerate() {
            match pid_str.parse::<u64>() {
                Ok(pid) => flats.push(AckFlat {
                    index: i,
                    txn: txn.to_string(),
                    pid,
                    worker: worker.to_string(),
                    status: *status,
                    error: error.map(str::to_string),
                }),
                Err(_) => bad.push((i, "partitionId is not a partition id".to_string())),
            }
        }

        // Group by (pid, worker) into AckTargets. Read each pid's (tenant,
        // queue) once. A pid with no row is a per-item error.
        let resolved = self.resolve_acks(&ctx, group, flats).await?;
        let (targets, per_item, more_bad) = resolved.map_err(RsmError::Internal)?;
        if let Some(denied) = scope_denial(&more_bad) {
            return Err(denied);
        }
        bad.extend(more_bad);

        let txns: Vec<&str> = raw_items.iter().map(|r| r.0).collect();
        let render = |results: &[crate::rsm::entry::AckResult]| {
            if counts_only {
                render_ack_counts(txns.len(), results, &per_item, &bad)
            } else {
                render_ack(&txns, results, &per_item, &bad)
            }
        };

        if targets.is_empty() {
            // Nothing resolvable: render all as errors/failures.
            return Ok(AckOut { body: render(&[]) });
        }

        // Dashboard tallies per target, taken before the targets move into the
        // command: (queue, ok items, failed items).
        let tallies: Vec<(String, u64, u64)> = targets
            .iter()
            .map(|t| {
                let ok = t.items.iter().filter(|i| i.status == AckStatus::Ok).count() as u64;
                (t.queue.clone(), ok, t.items.len() as u64 - ok)
            })
            .collect();
        let cmd = Command::Ack(AckCommand {
            request_id: ctx.request_id,
            targets,
        });
        let reply = self.submit(&ctx, cmd).await?;
        let results = match reply {
            Reply::Done { outcome, .. } => match outcome {
                Outcome::Ack(o) => o.results,
                other => {
                    return Err(RsmError::Internal(format!(
                        "ack got a non-ack outcome: {other:?}"
                    )))
                }
            },
            other => return Err(reply_error(other)),
        };

        // Dashboard counters (data.rs ≈4388): one ack request of N items split
        // by outcome, the DLQ filings; per queue its outcome split.
        if let Some(m) = crate::metrics::global() {
            use std::sync::atomic::Ordering::Relaxed;
            let ok: u64 = tallies.iter().map(|t| t.1).sum();
            m.ack.record_request(raw_items.len());
            m.ack_success.fetch_add(ok, Relaxed);
            m.ack_failed
                .fetch_add((raw_items.len() as u64).saturating_sub(ok), Relaxed);
            let dlq: u64 = results.iter().map(|r| r.dlq as u64).sum();
            m.dlq_moved.fetch_add(dlq, Relaxed);
            for (i, (q, ok, failed)) in tallies.iter().enumerate() {
                m.per_queue.add_ack(&ctx.tenant, q, *ok, *failed);
                if let Some(r) = results.get(i) {
                    m.per_queue
                        .add_conflated(&ctx.tenant, q, r.conflated as u64);
                    m.conflated.fetch_add(r.conflated as u64, Relaxed);
                }
            }
        }
        Ok(AckOut {
            body: render(&results),
        })
    }
}

/// The per-input-item resolution result: which target it went to (by index into
/// the returned targets), so the render can attribute the target's lease/dlq.
/// The target's `AckResult` reports the DLQ as a COUNT, not a per-item set
/// (WP-1.1's shape, R-101), so the render tells a filed dead letter from a
/// sibling on the same target by the item's own `status` and `offset` (see
/// [`render_ack`]).
struct AckPerItem {
    index: usize,
    target: usize,
    hash: [u8; 16],
    status: AckStatus,
    lease_invalid: bool,
    /// Where a `failed`/`dlq` item's message sits, found while snapshotting
    /// its frame; `None` for everything else.
    offset: Option<i64>,
}

struct AckSnapshotWork {
    input: usize,
    /// This item's slot in the per-item list, for its `offset`.
    per_item: usize,
    target: usize,
    item: usize,
    pid: Pid,
    queue: String,
    partition: String,
    from: u64,
    to: u64,
    sealed: Vec<u32>,
    hash: [u8; 16],
    txn: String,
}

/// What [`resolve_ack_targets`] answers: the targets, the per-item map and the
/// items that failed to resolve (index, reason); `Err` is a store failure.
type AckResolution = Result<(Vec<AckTarget>, Vec<AckPerItem>, Vec<(usize, String)>), String>;

/// The reason an ack item names a partition this node's store does not hold.
const NO_PARTITION: &str = "no partition";

/// The reason of the one item [`resolve_ack_targets`] answers when a scoped
/// caller's ack names a partition outside its grants ([`scope_denial`]).
const SCOPE_DENIED: &str = "scope denied: ";

/// A scoped caller's ack, refused whole, when its resolution found a
/// partition outside the grants: the `403` for it.
fn scope_denial(bad: &[(usize, String)]) -> Option<RsmError> {
    bad.iter().find_map(|(_, why)| {
        why.strip_prefix(SCOPE_DENIED).map(|m| RsmError::Forbidden {
            code: "scope_denied",
            message: m.to_string(),
        })
    })
}

/// A scoped caller's KV ops, each checked against its grants by the names it
/// reaches: one key, several, or a prefix.
fn check_kv_scope(ctx: &ReqCtx, ops: &[crate::rsm::planner::kv::KvOp]) -> Result<(), RsmError> {
    use crate::rsm::planner::kv::KvOp;
    if ctx.scope.is_none() {
        return Ok(());
    }
    for op in ops {
        match op {
            KvOp::GetMany { ns, keys } => {
                for k in keys {
                    super::check_scope(
                        ctx,
                        Ask::Kv {
                            ns,
                            key: Keys::One(k),
                            write: false,
                        },
                    )?;
                }
            }
            KvOp::GetPrefix { ns, prefix, .. } => super::check_scope(
                ctx,
                Ask::Kv {
                    ns,
                    key: Keys::Prefix(prefix),
                    write: false,
                },
            )?,
            // A `check` writes nothing: it reads a version.
            one => super::check_scope(
                ctx,
                Ask::Kv {
                    ns: one.ns(),
                    key: Keys::One(one.key().unwrap_or_default()),
                    write: one.is_write(),
                },
            )?,
        }
    }
    Ok(())
}

/// A scoped caller's timer ops: a schedule by its queue, key and the
/// partition it fires into, a cancel by its queue and key.
fn check_timer_scope(ctx: &ReqCtx, ops: &[TimerOp]) -> Result<(), RsmError> {
    if ctx.scope.is_none() {
        return Ok(());
    }
    for op in ops {
        let partition = match op {
            TimerOp::Schedule(s) => Some(s.partition.as_str()),
            TimerOp::Cancel { .. } => None,
        };
        super::check_scope(
            ctx,
            Ask::Timer {
                queue: op.queue(),
                key: Keys::One(op.key()),
                partition,
                write: true,
            },
        )?;
    }
    Ok(())
}

/// Group resolved acks by (pid, worker), reading each pid's queue once.
///
/// `scope`: a scoped caller's grants. An item whose partition they do not
/// cover ends the resolution: it is answered as the one bad item, with the
/// [`SCOPE_DENIED`] reason, and the caller refuses the whole ack. It is
/// checked here, in the read that resolves the partition, so the partition a
/// number names cannot change between the check and the ack.
#[allow(clippy::too_many_arguments)]
fn resolve_ack_targets(
    store: &HeedStore,
    reader: &segments::Reader,
    qlog_reader: Option<&QLogReader>,
    encryption: &crate::encryption::Encryption,
    tenant: &str,
    group: &str,
    flats: &[AckFlat],
    scope: Option<&queen_protocol::scope::Scope>,
) -> AckResolution {
    let mut targets: Vec<AckTarget> = Vec::new();
    let mut per_item: Vec<AckPerItem> = Vec::new();
    let mut bad: Vec<(usize, String)> = Vec::new();
    let mut snapshot_work: Vec<AckSnapshotWork> = Vec::new();
    // (pid, worker) → (target index, lease invalid), and pid → partition row:
    // each read ONCE per ack request, not once per acknowledged message — a
    // batch ack of N messages of one lease used to decode the partition row and
    // the cursor (its delivered set holds up to N hashes) N times each: O(N²),
    // measured at ~10% of all broker CPU at 850k msg/s.
    let mut index: std::collections::HashMap<(Pid, String), (usize, bool)> =
        std::collections::HashMap::new();
    let mut parts: std::collections::HashMap<Pid, Option<rows::PartitionRow>> =
        std::collections::HashMap::new();
    let mut denied: Option<(usize, String)> = None;

    store
        .read(|r| {
            // Items of one lease arrive together: the previous item's key is the
            // common case and costs no hash lookup.
            let mut last: Option<(usize, usize, bool)> = None;
            for (fi, f) in flats.iter().enumerate() {
                if let std::collections::hash_map::Entry::Vacant(e) = parts.entry(f.pid) {
                    let row = r.partition(f.pid)?;
                    e.insert(row);
                }
                let Some(part) = parts.get(&f.pid).and_then(|p| p.as_ref()) else {
                    bad.push((f.index, format!("{NO_PARTITION} {}", f.pid)));
                    continue;
                };
                // A partitionId is a small dense integer: never trust it as an
                // address without the owner. The txn path fails whole on this.
                if part.tenant != tenant {
                    bad.push((
                        f.index,
                        format!("partition {} not owned by this tenant", f.pid),
                    ));
                    continue;
                }
                if let Some(s) = scope {
                    // A filtered group's partition is its hidden queue's: the
                    // credential is checked against the queue it filters.
                    let ask = Ask::Consume {
                        queue: crate::rsm::route::shown_name(&part.queue),
                        partition: Some(&part.partition),
                        group,
                    };
                    if !s.allows(&ask) {
                        denied = Some((
                            f.index,
                            format!("{SCOPE_DENIED}this credential may not {}", ask.describe()),
                        ));
                        return Ok(());
                    }
                }
                let same_as_last = last.is_some_and(|(lfi, _, _)| {
                    flats[lfi].pid == f.pid && flats[lfi].worker == f.worker
                });
                let (ti, lease_invalid) = if same_as_last {
                    let (_, ti, li) = last.expect("checked");
                    (ti, li)
                } else {
                    let key = (f.pid, f.worker.clone());
                    match index.get(&key) {
                        Some(&v) => v,
                        None => {
                            let ti = targets.len();
                            targets.push(AckTarget {
                                pid: f.pid,
                                tenant: tenant.to_string(),
                                queue: part.queue.clone(),
                                group: group.to_string(),
                                worker: f.worker.clone(),
                                items: Vec::new(),
                            });
                            // Keep the reason for a planner-side stale result.
                            // AckResult's replicated shape intentionally carries
                            // hashes rather than receiver error strings, so the
                            // receiver snapshots whether a presented lease was
                            // already invalid while resolving it.
                            let lease_invalid = if f.worker.is_empty() {
                                false
                            } else {
                                match r.cursor(f.pid, group)? {
                                    Some(cur) => {
                                        cur.worker.as_deref() != Some(f.worker.as_str())
                                            || !rows::lease_live(&cur, wall_micros())
                                    }
                                    None => true,
                                }
                            };
                            index.insert(key, (ti, lease_invalid));
                            (ti, lease_invalid)
                        }
                    }
                };
                last = Some((fi, ti, lease_invalid));
                let hash = txn_hash128(&f.txn);
                // O20: a signal carries the original frame snapshot so the DLQ
                // write and cursor advance remain one replicated entry. Populate
                // it after this short store read from the node-local payload log.
                let signal = matches!(f.status, AckStatus::Dlq | AckStatus::Failed);
                let snapshot = signal.then(|| DlqSnapshot {
                    message_id: None,
                    txn: f.txn.clone(),
                    payload: Vec::new(),
                    headers: Vec::new(),
                });
                let item = targets[ti].items.len();
                targets[ti].items.push(AckItem {
                    hash,
                    status: f.status,
                    error: f.error.clone(),
                    snapshot,
                });
                if signal {
                    if let Some(cur) = r.cursor(f.pid, group)? {
                        if let Some(to) = cur.batch_end {
                            let from = (cur.committed + 1).max(part.log_start as i64).max(0) as u64;
                            let mut sealed = Vec::new();
                            r.scan_partition_files(f.pid, usize::MAX, &mut |file| {
                                sealed.push(file);
                                true
                            })?;
                            snapshot_work.push(AckSnapshotWork {
                                input: f.index,
                                per_item: per_item.len(),
                                target: ti,
                                item,
                                pid: f.pid,
                                queue: part.queue.clone(),
                                partition: part.partition.clone(),
                                from,
                                to,
                                sealed,
                                hash,
                                txn: f.txn.clone(),
                            });
                        }
                    }
                }
                per_item.push(AckPerItem {
                    index: f.index,
                    target: ti,
                    hash,
                    status: f.status,
                    lease_invalid,
                    offset: None,
                });
            }
            Ok(())
        })
        .map_err(|e| format!("ack resolve read: {e}"))?;
    if let Some(d) = denied {
        return Ok((Vec::new(), Vec::new(), vec![d]));
    }

    for work in snapshot_work {
        match read_dlq_snapshot(reader, qlog_reader, encryption, tenant, &work) {
            Ok(Some((snapshot, offset))) => {
                targets[work.target].items[work.item].snapshot = Some(snapshot);
                per_item[work.per_item].offset = Some(offset as i64);
            }
            Ok(None) => {
                // The planner will classify an unknown/stale hash without ever
                // consuming the placeholder. A live signal whose frame really
                // disappeared is reported by the payload readers as an error.
            }
            Err(e) => {
                return Err(format!("ack snapshot for item {}: {e}", work.input));
            }
        }
    }
    Ok((targets, per_item, bad))
}

fn read_dlq_snapshot(
    reader: &segments::Reader,
    qlog_reader: Option<&QLogReader>,
    encryption: &crate::encryption::Encryption,
    tenant: &str,
    work: &AckSnapshotWork,
) -> Result<Option<(DlqSnapshot, u64)>, String> {
    let mut off = work.from;
    while off <= work.to {
        let record = match qlog_reader {
            Some(qlog) => {
                let qid = QLogReader::queue_id_of(tenant, &work.queue);
                qlog.read_owned(qid, work.pid, off)
                    .map_err(|e| format!("qlog read pid {} offset {off}: {e}", work.pid))?
                    .map(|r| (r.base_offset, r.count, r.payload))
            }
            None => reader
                .read_at(
                    bucket_of(tenant, &work.queue, &work.partition),
                    work.pid,
                    off,
                    &work.sealed,
                )
                .map_err(|e| format!("segment read pid {} offset {off}: {e}", work.pid))?
                .map(|r| (r.base_offset, r.count, r.blob)),
        };
        let Some((base, count, blob)) = record else {
            return Ok(None);
        };
        // A dead letter outlives its source (effect.rs, `DlqInsert`): a
        // reading queue's link is read through and the message itself filed.
        // One whose message is gone files the link's id with no payload.
        let blob = match qlog_reader {
            Some(ql) => crate::rsm::route::link::resolve(ql, blob, &mut |_| Some(0)),
            None => blob,
        };
        let frames = unpack_frames_ref(&blob)
            .ok_or_else(|| format!("invalid packed frames at pid {} offset {base}", work.pid))?;
        for (i, frame) in frames.iter().enumerate() {
            let message_offset = base + i as u64;
            if message_offset < work.from || message_offset > work.to {
                continue;
            }
            if txn_hash128(frame.txn) == work.hash && frame.txn == work.txn {
                let headers = frame.headers.map(<[u8]>::to_vec).unwrap_or_default();
                if frame.is_link() {
                    return Ok(Some((
                        DlqSnapshot {
                            message_id: Some(frame.message_id),
                            txn: frame.txn.to_string(),
                            payload: Vec::new(),
                            headers,
                        },
                        message_offset,
                    )));
                }
                let payload = if frame.encrypted {
                    encryption
                        .decrypt_payload_bytes(frame.payload)
                        .unwrap_or_else(|| frame.payload.to_vec())
                } else {
                    frame.payload.to_vec()
                };
                return Ok(Some((
                    DlqSnapshot {
                        message_id: Some(frame.message_id),
                        txn: frame.txn.to_string(),
                        payload,
                        headers,
                    },
                    message_offset,
                )));
            }
        }
        off = base.saturating_add(count as u64);
        if count == 0 {
            return Err(format!(
                "zero-frame payload record at pid {} offset {base}",
                work.pid
            ));
        }
    }
    Ok(None)
}

/// `[{index, transactionId, success, error, leaseReleased, dlq, noop}]`, input order
/// (`handlers/data.rs` ack wire). The group is applied by the caller.
fn render_ack(
    txns: &[&str],
    results: &[crate::rsm::entry::AckResult],
    per_item: &[AckPerItem],
    bad: &[(usize, String)],
) -> String {
    // Each input item's resolution and refusal, by its index: looked up once
    // per item (a scan per item was quadratic in the batch).
    let mut item_at: Vec<Option<&AckPerItem>> = vec![None; txns.len()];
    for p in per_item {
        if let Some(slot) = item_at.get_mut(p.index) {
            slot.get_or_insert(p);
        }
    }
    let mut bad_at: Vec<Option<&str>> = vec![None; txns.len()];
    for (i, m) in bad {
        if let Some(slot) = bad_at.get_mut(*i) {
            slot.get_or_insert(m.as_str());
        }
    }
    // A `failed`/`dlq` item at or below its target's new cursor was settled by
    // this ack. Per target: how many such items.
    let settled = |p: &AckPerItem| {
        matches!(p.status, AckStatus::Dlq | AckStatus::Failed)
            && results
                .get(p.target)
                .zip(p.offset)
                .is_some_and(|(res, off)| off <= res.committed)
    };
    let mut settled_per_target: std::collections::HashMap<usize, u32> =
        std::collections::HashMap::new();
    for p in per_item.iter().filter(|p| settled(p)) {
        *settled_per_target.entry(p.target).or_default() += 1;
    }
    let mut out = String::with_capacity(txns.len() * 96 + 2);
    out.push('[');
    for (i, txn) in txns.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push_str("{\"index\":");
        out.push_str(&i.to_string());
        // Attribute this input item to its target result.
        let item = item_at[i];
        let bad_msg = bad_at[i];
        out.push_str(",\"transactionId\":\"");
        crate::util::json_escape_into(&mut out, txn);
        out.push('"');
        if let Some(msg) = bad_msg {
            out.push_str(",\"success\":false,\"error\":\"");
            crate::util::json_escape_into(&mut out, msg);
            out.push_str("\",\"leaseReleased\":false,\"dlq\":false,\"noop\":false}");
            continue;
        }
        let (success, lease_released, dlq, noop, error) = match item
            .and_then(|p| Some((p, results.get(p.target)?)))
        {
            Some((p, res)) => {
                let stale = res.stale_hashes.contains(&p.hash);
                let noop = res.noop_hashes.contains(&p.hash);
                // Per-item DLQ, NOT `res.dlq > 0` broadcast to the whole target.
                // `res.dlq` is a COUNT (the outcome carries no per-item set), so
                // an item reads `dlq:true` only when it is a `failed`/`dlq` item
                // the ack settled — its message sits at or below the target's
                // new cursor — and the count says it was filed: the planner
                // files every settled `dlq` item and every settled `failed` one
                // unless the queue keeps no dead letters (then those are
                // dropped, and only the `dlq` items count). A `failed` whose
                // budget remained was released, not settled: false. The rule
                // holds for a leader that files only the head too (only the
                // head sits at or below its cursor), so a mixed-version
                // cluster answers right during a rolling upgrade.
                let dlq = settled(p)
                    && res.dlq > 0
                    && settled_per_target
                        .get(&p.target)
                        .is_some_and(|all| res.dlq >= *all || p.status == AckStatus::Dlq);
                let error = if stale && p.lease_invalid {
                    Some("invalid or expired lease")
                } else if stale {
                    Some(
                            "transaction is unresolvable, already committed, or acknowledgment is stale",
                        )
                } else {
                    None
                };
                (!stale, res.lease_released, dlq, noop, error)
            }
            None => (true, false, false, false, None),
        };
        out.push_str(",\"success\":");
        out.push_str(if success { "true" } else { "false" });
        out.push_str(",\"error\":");
        if let Some(error) = error {
            out.push('"');
            crate::util::json_escape_into(&mut out, error);
            out.push('"');
        } else {
            out.push_str("null");
        }
        out.push_str(",\"leaseReleased\":");
        out.push_str(if lease_released { "true" } else { "false" });
        out.push_str(",\"dlq\":");
        out.push_str(if dlq { "true" } else { "false" });
        out.push_str(",\"noop\":");
        out.push_str(if noop { "true" } else { "false" });
        out.push('}');
    }
    out.push(']');
    out
}

/// The answer a client asked for with `"answer":"counts"`: how many items the
/// ack settled and how many it refused, with the first refusal's reason. An
/// item counts as [`render_ack`] would mark it `success`.
fn render_ack_counts(
    count: usize,
    results: &[crate::rsm::entry::AckResult],
    per_item: &[AckPerItem],
    bad: &[(usize, String)],
) -> String {
    let mut refused = vec![false; count];
    let mut first: Option<&str> = None;
    for (i, m) in bad {
        if let Some(r) = refused.get_mut(*i) {
            *r = true;
            first.get_or_insert(m.as_str());
        }
    }
    for p in per_item {
        let Some(res) = results.get(p.target) else {
            continue;
        };
        if p.index < count && !refused[p.index] && res.stale_hashes.contains(&p.hash) {
            refused[p.index] = true;
            first.get_or_insert(if p.lease_invalid {
                "invalid or expired lease"
            } else {
                "transaction is unresolvable, already committed, or acknowledgment is stale"
            });
        }
    }
    let failed = refused.iter().filter(|r| **r).count();
    let mut out = format!(
        "{{\"count\":{count},\"success\":{},\"failed\":{failed},\"error\":",
        count - failed
    );
    match first {
        Some(m) => {
            out.push('"');
            crate::util::json_escape_into(&mut out, m);
            out.push('"');
        }
        None => out.push_str("null"),
    }
    out.push('}');
    out
}

// ---------------------------------------------------------------------------
// Renew, DLQ head, pending, depth
// ---------------------------------------------------------------------------

impl RaftFacade {
    async fn renew_impl(&self, ctx: ReqCtx, req: RenewReq) -> Result<RenewOut, RsmError> {
        let cmd = Command::Renew(RenewCommand {
            request_id: ctx.request_id,
            tenant: Some(ctx.tenant.clone()),
            worker: req.lease_id.clone(),
            seconds: req.seconds.clamp(1, i32::MAX as i64) as i32,
        });
        let reply = self.submit(&ctx, cmd).await?;
        let outcome = match reply {
            Reply::Done { outcome, .. } => outcome,
            other => return Err(reply_error(other)),
        };
        let (renewed, expires) = match outcome {
            Outcome::Renew(r) => (r.renewed, r.min_expires_at_us),
            other => {
                return Err(RsmError::Internal(format!(
                    "renew got a non-renew outcome: {other:?}"
                )))
            }
        };
        let expires_iso = expires.map(iso_from_us);
        let mut out = String::from("{\"leaseId\":\"");
        crate::util::json_escape_into(&mut out, &req.lease_id);
        out.push_str("\",\"success\":");
        out.push_str(if renewed > 0 { "true" } else { "false" });
        out.push_str(",\"renewed\":");
        out.push_str(&renewed.to_string());
        for key in ["newExpiresAt", "expiresAt", "lease_expires_at"] {
            out.push_str(",\"");
            out.push_str(key);
            out.push_str("\":");
            match &expires_iso {
                Some(e) => {
                    out.push('"');
                    out.push_str(e);
                    out.push('"');
                }
                None => out.push_str("null"),
            }
        }
        out.push('}');
        Ok(RenewOut { body: out })
    }
}

// ---------------------------------------------------------------------------
// Timers (WP-2.3, 025)
// ---------------------------------------------------------------------------

/// A store error on a timer read: retryable ones are a 503 the client retries,
/// anything else a broker fault.
fn read_error(e: crate::rsm::store::StoreError) -> RsmError {
    if e.retryable() {
        RsmError::Retry { leader_hint: None }
    } else {
        RsmError::Internal(format!("timer read: {e}"))
    }
}

fn timers_bad_request(message: impl Into<String>) -> RsmError {
    RsmError::Rejected {
        code: "timers_bad_request".into(),
        message: message.into(),
    }
}

/// The most timers one `GET /api/v1/timers` walks: past it the answer says
/// `"complete": false`, and its counts are what the walk saw.
pub(crate) const TIMERS_ALL_BUDGET: usize = 200_000;

/// `GET /api/v1/timers`: one walk over `tenant`'s timers in (queue, timer key)
/// order, at most `budget`. Per queue, its count and its first `per_queue`
/// rows by key, the per-queue list's row shape (no payload); only those rows
/// are decoded. A queue `allow` refuses is left out whole.
///
/// `{"queues": [{"queue", "count", "rows", "truncated"}], "timers": n,
/// "complete": bool}`: `truncated` when the queue has more than its rows,
/// `complete` false when the budget stopped the walk.
pub(crate) fn timers_all_json<R: TypedReads + ?Sized>(
    r: &R,
    tenant: &str,
    per_queue: usize,
    budget: usize,
    allow: &dyn Fn(&str) -> bool,
) -> crate::rsm::store::Result<String> {
    use serde_json::{json, Value};
    struct Group {
        queue: String,
        shown: bool,
        count: u64,
        rows: Vec<Value>,
    }
    fn close(out: &mut Vec<Value>, g: Option<Group>) {
        if let Some(g) = g.filter(|g| g.shown) {
            let truncated = g.count > g.rows.len() as u64;
            out.push(
                json!({"queue": g.queue, "count": g.count, "rows": g.rows, "truncated": truncated}),
            );
        }
    }
    let mut queues: Vec<Value> = Vec::new();
    let mut cur: Option<Group> = None;
    let (mut total, mut walked) = (0u64, 0usize);
    let mut bad: Option<crate::rsm::store::StoreError> = None;
    r.scan_tenant_timers(tenant, budget.saturating_add(1), &mut |queue, key, raw| {
        walked += 1;
        if walked > budget {
            return false;
        }
        if cur.as_ref().is_none_or(|g| g.queue != queue) {
            close(&mut queues, cur.take());
            cur = Some(Group {
                queue: queue.to_string(),
                shown: allow(queue),
                count: 0,
                rows: Vec::new(),
            });
        }
        let g = cur.as_mut().expect("a group for this queue");
        if !g.shown {
            return true;
        }
        g.count += 1;
        total += 1;
        if g.rows.len() < per_queue {
            match rows::timer_decode(raw) {
                Ok(row) => g.rows.push(list_row_json(queue, key, &row)),
                Err(e) => {
                    bad = Some(crate::rsm::store::StoreError::corrupt(
                        crate::rsm::store::Keyspace::Timers,
                        format!("{e}"),
                    ));
                    return false;
                }
            }
        }
        true
    })?;
    if let Some(e) = bad {
        return Err(e);
    }
    close(&mut queues, cur.take());
    Ok(json!({"queues": queues, "timers": total, "complete": walked <= budget}).to_string())
}

impl RaftFacade {
    /// The receiver of a timers call: 025's validation and the frame packing
    /// (O20 — the planner never packs), the R-108 key bound, then ONE
    /// [`Command::Timers`] under the request's id, answered once its entry is
    /// committed and applied (I4). A retry of the same request id is answered
    /// from the recorded outcome (D6, I6).
    async fn timers_apply_impl(&self, ctx: ReqCtx, req: TimersReq) -> Result<TimersOut, RsmError> {
        let mut ops = parse_timer_ops(&req.ops, req.producer_sub.as_deref())
            .map_err(|e| timers_bad_request(e.message))?;
        if crate::rsm::planner::timers::any_headers(&ops)
            && !self.cluster_allows(crate::rsm::effect::VERSION_8)
        {
            return Err(headers_need_version_8());
        }
        if ops.is_empty() {
            return Ok(TimersOut {
                results: Vec::new(),
            });
        }
        check_timer_scope(&ctx, &ops)?;
        let encrypted_queues = self
            .encrypted_queues(
                &ctx.tenant,
                ops.iter().map(|op| op.queue().to_string()).collect(),
            )
            .await?;
        self.encrypt_timer_ops(&mut ops, &encrypted_queues)
            .map_err(timers_bad_request)?;
        for op in &ops {
            // (tenant, queue, timer_key) is the `timers` key; the schedule's
            // (tenant, queue, partition) becomes `partitions_by_key` at the
            // fire, and must be storable NOW rather than fail at the fire.
            super::check_message_key_names(&ctx.tenant, op.queue(), None, Some(op.key()))?;
            if let TimerOp::Schedule(s) = op {
                super::check_message_key_names(&ctx.tenant, &s.queue, None, Some(&s.partition))?;
            }
        }
        let cmd = Command::Timers(TimersCommand {
            request_id: ctx.request_id,
            tenant: ctx.tenant.clone(),
            ops,
        });
        match self.submit(&ctx, cmd).await? {
            Reply::Done { outcome, .. } => match timers_results(&outcome) {
                Some(results) => Ok(TimersOut { results }),
                None => Err(RsmError::Internal(format!(
                    "timers got a non-timers outcome: {outcome:?}"
                ))),
            },
            other => Err(reply_error(other)),
        }
    }

    /// Run one committed-state read on the blocking pool (I15), under the
    /// request deadline. Timer reads are LOCAL reads: the RAM keyspaces are
    /// live, so a read after an answered schedule sees it. The read barrier
    /// first makes that hold across a cluster too: a schedule another node
    /// answered is applied here before the read.
    async fn timer_read<F>(&self, ctx: &ReqCtx, f: F) -> Result<TimerReadOut, RsmError>
    where
        F: FnOnce(&HeedStore) -> Result<String, RsmError> + Send + 'static,
    {
        self.linearizable(ctx).await?;
        let store = self.store.clone();
        let task = tokio::task::spawn_blocking(move || f(&store));
        match tokio::time::timeout(ctx.deadline.remaining(), task).await {
            Ok(Ok(Ok(body))) => Ok(TimerReadOut { body }),
            Ok(Ok(Err(e))) => Err(e),
            Ok(Err(join)) => Err(RsmError::Internal(format!("timer read task: {join}"))),
            Err(_) => Err(RsmError::Timeout),
        }
    }

    async fn timer_peek_impl(
        &self,
        ctx: ReqCtx,
        req: TimerPeekReq,
    ) -> Result<TimerReadOut, RsmError> {
        if req.queue.is_empty() || req.timer_key.is_empty() {
            return Err(timers_bad_request(
                "QTIMER peek needs a queue and a timerKey",
            ));
        }
        super::check_message_key_names(&ctx.tenant, &req.queue, None, Some(&req.timer_key))?;
        super::check_scope(
            &ctx,
            Ask::Timer {
                queue: &req.queue,
                key: Keys::One(&req.timer_key),
                partition: None,
                write: false,
            },
        )?;
        let tenant = ctx.tenant.clone();
        self.timer_read(&ctx, move |store| {
            store
                .read(|r| {
                    let row = r.timer(&tenant, &req.queue, &req.timer_key)?;
                    Ok(peek_json(&req.queue, &req.timer_key, row.as_ref()).to_string())
                })
                .map_err(read_error)
        })
        .await
    }

    async fn timers_list_impl(
        &self,
        ctx: ReqCtx,
        req: TimersListReq,
    ) -> Result<TimerReadOut, RsmError> {
        if req.queue.is_empty() {
            return Err(timers_bad_request("QTIMER list needs a queue"));
        }
        super::check_message_key_names(&ctx.tenant, &req.queue, None, req.after.as_deref())?;
        // A list walks every key of the queue, whatever `after` says.
        super::check_scope(
            &ctx,
            Ask::Timer {
                queue: &req.queue,
                key: Keys::All,
                partition: None,
                write: false,
            },
        )?;
        let tenant = ctx.tenant.clone();
        let limit = list_limit(req.limit);
        self.timer_read(&ctx, move |store| {
            store
                .read(|r| {
                    // LIMIT n + 1: the probe row decides `truncated` without a
                    // second read (025 `list_v1`).
                    let mut rows: Vec<serde_json::Value> = Vec::with_capacity(limit + 1);
                    r.scan_timers(
                        &tenant,
                        &req.queue,
                        req.after.as_deref(),
                        limit + 1,
                        &mut |key, row| {
                            rows.push(list_row_json(&req.queue, key, &row));
                            true
                        },
                    )?;
                    let truncated = rows.len() > limit;
                    rows.truncate(limit);
                    let next_after = if truncated {
                        rows.last()
                            .and_then(|r| r.get("timerKey").cloned())
                            .unwrap_or(serde_json::Value::Null)
                    } else {
                        serde_json::Value::Null
                    };
                    let mut m = serde_json::Map::new();
                    m.insert("rows".into(), serde_json::Value::Array(rows));
                    m.insert("truncated".into(), serde_json::Value::Bool(truncated));
                    m.insert("nextAfter".into(), next_after);
                    Ok(serde_json::Value::Object(m).to_string())
                })
                .map_err(read_error)
        })
        .await
    }

    /// `GET /api/v1/timers`: the console's State page read every queue's
    /// timers one call per queue (175 calls and 9.7 s on a 174-queue stage).
    /// Here it is one walk of the tenant's timers ([`timers_all_json`]),
    /// linearizable like the per-queue list.
    async fn timers_list_all_impl(
        &self,
        ctx: ReqCtx,
        req: TimersAllReq,
    ) -> Result<TimerReadOut, RsmError> {
        let tenant = ctx.tenant.clone();
        let scope = ctx.scope.clone();
        let per_queue = list_limit(req.per_queue);
        self.timer_read(&ctx, move |store| {
            // A queue the caller's scope does not cover is not shown at all.
            let allow = |queue: &str| {
                scope.as_deref().is_none_or(|s| {
                    s.allows(&Ask::Timer {
                        queue,
                        key: Keys::All,
                        partition: None,
                        write: false,
                    })
                })
            };
            store
                .read(|r| timers_all_json(r, &tenant, per_queue, TIMERS_ALL_BUDGET, &allow))
                .map_err(read_error)
        })
        .await
    }

    async fn timers_count_impl(
        &self,
        ctx: ReqCtx,
        req: TimersCountReq,
    ) -> Result<TimerReadOut, RsmError> {
        if req.queue.is_empty() {
            return Err(timers_bad_request("QTIMER count needs a queue"));
        }
        if req.prefix.is_empty() {
            return Err(timers_bad_request("QTIMER count needs a non-empty prefix"));
        }
        if req.prefix.len() > 128 {
            return Err(timers_bad_request("QTIMER count prefix exceeds 128 bytes"));
        }
        super::check_scope(
            &ctx,
            Ask::Timer {
                queue: &req.queue,
                key: Keys::Prefix(&req.prefix),
                partition: None,
                write: false,
            },
        )?;
        let tenant = ctx.tenant.clone();
        self.timer_read(&ctx, move |store| {
            store
                .read(|r| {
                    let n = r.count_timers_with_prefix(&tenant, &req.queue, &req.prefix)?;
                    Ok(format!("{{\"count\":{n}}}"))
                })
                .map_err(read_error)
        })
        .await
    }
}

// ---------------------------------------------------------------------------
// The Rsm impl
// ---------------------------------------------------------------------------

#[async_trait]
impl Rsm for RaftFacade {
    fn members(&self) -> Option<crate::rsm::replicator::ClusterMembers> {
        Some(self.repl.members())
    }

    fn ephemeral_control(&self) -> Option<super::EphControl> {
        self.store
            .read(|r| {
                let enabled = r
                    .flag(crate::switches::Switches::KEY_EPHEMERAL)?
                    .and_then(|b| serde_json::from_slice::<serde_json::Value>(&b).ok())
                    .and_then(|v| v.get("enabled").and_then(serde_json::Value::as_bool))
                    .unwrap_or(true);
                let asleep = crate::rsm::moving::sleeping(r)?;
                let mut configs = Vec::new();
                r.scan_eph_configs(usize::MAX, &mut |tenant, queue, row| {
                    let ns = crate::rsm::owner::namespace_of_eph_options(&row.options);
                    if asleep.contains(&crate::rsm::owner::NsKey::new(tenant, &ns)) {
                        return true;
                    }
                    if let Ok(options) = serde_json::from_slice(&row.options) {
                        configs.push((tenant.to_string(), queue.to_string(), options));
                    }
                    true
                })?;
                let mut grants = Vec::new();
                r.scan_raw(
                    crate::rsm::store::Keyspace::Quotas,
                    &[],
                    &[],
                    usize::MAX,
                    &mut |key, value| {
                        if let (
                            Some((crate::rsm::effect::QuotaKind::Ephemeral, tenant)),
                            Ok(grant),
                        ) = (
                            crate::rsm::store::keys::quota_parts(key),
                            crate::rsm::store::rows::quota_decode(value),
                        ) {
                            grants.push((tenant, grant));
                        }
                        true
                    },
                )?;
                Ok(super::EphControl {
                    enabled,
                    configs,
                    grants,
                })
            })
            .ok()
    }

    fn ephemeral_home(&self, tenant: &str, queue: &str, namespace: Option<&str>) -> super::EphHome {
        use crate::rsm::moving::Here;
        use crate::rsm::owner::NsKey;
        let owners = self.engine.owners();
        // Nothing of the tenant is listed here (no move under way, none
        // given away and kept): one atomic load.
        if !owners.might_tenant(tenant) {
            return super::EphHome::Here;
        }
        // The queue's namespace as this group declared it (its `EphConfig`
        // row, kept while the namespace's rows sleep here); a queue never
        // declared is the default namespace's.
        let ns = match namespace {
            Some(ns) => ns.to_string(),
            None => self
                .store
                .read(|r| r.eph_config(tenant, queue))
                .ok()
                .flatten()
                .map(|row| crate::rsm::owner::namespace_of_eph_options(&row.options))
                .unwrap_or_default(),
        };
        // As the raft path's guard judges a write (`Planner::guard_owner`):
        // the namespace's own row, and for a namespace with none here, the
        // tenant's home's.
        let check_self = owners.might(&NsKey::new(tenant, &ns));
        let check_home = !ns.is_empty() && owners.might(&NsKey::new(tenant, ""));
        if !check_self && !check_home {
            return super::EphHome::Here;
        }
        let row = match self.owner_row(tenant, &ns).ok().flatten() {
            Some(r) if check_self => Some((ns, r)),
            Some(_) => None,
            None if check_home => self
                .owner_row(tenant, "")
                .ok()
                .flatten()
                .map(|r| (String::new(), r)),
            None => None,
        };
        let Some((at_ns, row)) = row else {
            return super::EphHome::Here;
        };
        let elsewhere = |group: usize| super::EphHome::Elsewhere {
            at: crate::namespaces::WrongGroup {
                group,
                namespace: Some(at_ns.clone()),
                queue: None,
                placed: true,
                version: Some(row.version),
            },
            addrs: Vec::new(),
        };
        match row.here(self.place.group) {
            Here::Frozen { .. } => super::EphHome::Pausing,
            Here::Moved { to } => elsewhere(to),
            Here::Arriving { from } => elsewhere(from),
            Here::Active | Here::Elsewhere { .. } => super::EphHome::Here,
        }
    }

    fn bootstrap(&self) -> super::RsmBootstrap {
        match self.store.read(|r| {
            let flag = |key: &str, default: bool| -> crate::rsm::store::Result<bool> {
                Ok(r.flag(key)?
                    .and_then(|b| serde_json::from_slice::<serde_json::Value>(&b).ok())
                    .and_then(|v| v.get("enabled").and_then(serde_json::Value::as_bool))
                    .unwrap_or(default))
            };
            let asleep = crate::rsm::moving::sleeping(r)?;
            let mut ephemeral_configs = Vec::new();
            r.scan_eph_configs(usize::MAX, &mut |tenant, queue, row| {
                let ns = crate::rsm::owner::namespace_of_eph_options(&row.options);
                if asleep.contains(&crate::rsm::owner::NsKey::new(tenant, &ns)) {
                    return true;
                }
                if let Ok(options) = serde_json::from_slice(&row.options) {
                    ephemeral_configs.push((tenant.to_string(), queue.to_string(), options));
                }
                true
            })?;
            let now_us = wall_micros();
            let mut grants = Vec::new();
            let mut bad_quota = false;
            r.scan_raw(
                crate::rsm::store::Keyspace::Quotas,
                &[],
                &[],
                usize::MAX,
                &mut |key, value| {
                    if let (Some((kind, tenant)), Ok(grant)) = (
                        crate::rsm::store::keys::quota_parts(key),
                        crate::rsm::store::rows::quota_decode(value),
                    ) {
                        grants.push((kind, tenant, grant));
                    } else {
                        bad_quota = true;
                        return false;
                    }
                    true
                },
            )?;
            if bad_quota {
                return Err(crate::rsm::store::StoreError::corrupt(
                    crate::rsm::store::Keyspace::Quotas,
                    "quota row",
                ));
            }
            let mut kv_grants = Vec::new();
            let mut ephemeral_grants = Vec::new();
            for (kind, tenant, grant) in grants {
                match kind {
                    crate::rsm::effect::QuotaKind::Kv => {
                        let mut kv_rows = 0i64;
                        let mut kv_bytes = 0i64;
                        r.scan_kv_tenant(&tenant, usize::MAX, &mut |_ns, _key, row| {
                            if row.live(now_us) {
                                kv_rows += 1;
                                kv_bytes = kv_bytes.saturating_add(row.value.len() as i64);
                            }
                            true
                        })?;
                        let mut timer_rows = 0i64;
                        r.scan_raw(
                            crate::rsm::store::Keyspace::Timers,
                            &crate::rsm::store::keys::queues_prefix(&tenant),
                            &crate::rsm::store::keys::queues_prefix(&tenant),
                            usize::MAX,
                            &mut |_key, _value| {
                                timer_rows += 1;
                                true
                            },
                        )?;
                        kv_grants.push((tenant, grant, kv_rows, kv_bytes, timer_rows));
                    }
                    crate::rsm::effect::QuotaKind::Ephemeral => {
                        ephemeral_grants.push((tenant, grant));
                    }
                    crate::rsm::effect::QuotaKind::Streams => {}
                }
            }
            Ok(super::RsmBootstrap {
                startup_error: None,
                kv_enabled: flag(crate::switches::Switches::KEY_KV, true)?,
                timers_schedule_enabled: flag(
                    crate::switches::Switches::KEY_TIMERS_SCHEDULE,
                    true,
                )?,
                timers_fire_enabled: flag(crate::switches::Switches::KEY_TIMERS_FIRE, true)?,
                ephemeral_enabled: flag(crate::switches::Switches::KEY_EPHEMERAL, true)?,
                ephemeral_configs,
                kv_grants,
                ephemeral_grants,
            })
        }) {
            Ok(bootstrap) => bootstrap,
            Err(error) => super::RsmBootstrap {
                startup_error: Some(error.to_string()),
                ..super::RsmBootstrap::default()
            },
        }
    }

    fn dlq_depth_by_queue(&self) -> Vec<(String, String, i64)> {
        if self.health().role != "leader" {
            return Vec::new();
        }
        use crate::rsm::store::keys::{self, Counter, CounterScope};
        let scope = [CounterScope::Queue as u8];
        let read = self.store.read(|r| {
            let mut out = Vec::new();
            r.scan_raw(
                crate::rsm::store::Keyspace::Counters,
                &scope,
                &scope,
                usize::MAX,
                &mut |k, v| {
                    if let Some((tenant, queue, id)) = keys::counter_queue_parts(k) {
                        if id == Counter::DlqCount as u16 {
                            if let Ok(n) = rows::i64_decode(v) {
                                out.push((tenant, queue, n));
                            }
                        }
                    }
                    true
                },
            )?;
            Ok(out)
        });
        match read {
            Ok(out) => out,
            Err(e) => {
                tracing::warn!(target: "metrics", error = %e, "dead-letter depths unreadable");
                Vec::new()
            }
        }
    }

    fn prometheus(&self) -> String {
        let mut out = String::new();
        out.push_str("# HELP queen_raft_store_operations_total Embedded-store operations by kind\n# TYPE queen_raft_store_operations_total counter\n");
        for (kind, value) in self.store.metrics().snapshot() {
            out.push_str(&format!(
                "queen_raft_store_operations_total{{kind=\"{kind}\"}} {value}\n"
            ));
        }
        let map = self.store.map_usage();
        out.push_str("# HELP queen_raft_store_map_bytes LMDB map capacity and use\n# TYPE queen_raft_store_map_bytes gauge\n");
        out.push_str(&format!(
            "queen_raft_store_map_bytes{{kind=\"capacity\"}} {}\nqueen_raft_store_map_bytes{{kind=\"used\"}} {}\n",
            map.map_bytes, map.used_bytes
        ));
        // The trace environment (`rsm/traces.rs`): its own map, and its rows.
        let tmap = self.traces.map_usage();
        out.push_str("# HELP queen_raft_traces_map_bytes Trace store (LMDB) map capacity and use\n# TYPE queen_raft_traces_map_bytes gauge\n");
        out.push_str(&format!(
            "queen_raft_traces_map_bytes{{kind=\"capacity\"}} {}\nqueen_raft_traces_map_bytes{{kind=\"used\"}} {}\n",
            tmap.map_bytes, tmap.used_bytes
        ));
        if let Ok((bodies, _, _, _)) = self.traces.read(|t| t.rows()) {
            out.push_str("# HELP queen_raft_traces_stored Traces in the trace store\n# TYPE queen_raft_traces_stored gauge\n");
            out.push_str(&format!("queen_raft_traces_stored {bodies}\n"));
        }
        out.push_str("# HELP queen_raft_store_ram_rows Rows per RAM keyspace: live, and keys dirty since the last checkpoint\n# TYPE queen_raft_store_ram_rows gauge\n");
        for (ks, live, dirty) in self.store.ram_stats() {
            out.push_str(&format!(
                "queen_raft_store_ram_rows{{ks=\"{ks}\",kind=\"live\"}} {live}\nqueen_raft_store_ram_rows{{ks=\"{ks}\",kind=\"dirty\"}} {dirty}\n"
            ));
        }
        out.push_str("# HELP queen_raft_store_readers LMDB reader slots\n# TYPE queen_raft_store_readers gauge\n");
        out.push_str(&format!(
            "queen_raft_store_readers{{kind=\"used\"}} {}\nqueen_raft_store_readers{{kind=\"limit\"}} {}\n",
            map.readers_in_use, map.max_readers
        ));

        let repl = self.repl.metrics();
        out.push_str("# HELP queen_raft_index Raft/RSM indexes\n# TYPE queen_raft_index gauge\n");
        for (kind, value) in [
            ("log", repl.last_log_index),
            ("committed", repl.committed_index),
            ("applied", repl.applied_index),
            ("durable", repl.durable_index),
        ] {
            out.push_str(&format!("queen_raft_index{{kind=\"{kind}\"}} {value}\n"));
        }
        out.push_str("# HELP queen_raft_inflight Entries committed or proposed but not applied\n# TYPE queen_raft_inflight gauge\n");
        out.push_str(&format!("queen_raft_inflight {}\n", repl.inflight));
        // The committed index as a counter, so `rate()` reads the commits a
        // second: one entry is one atomic commit (one fsync point) of a batch
        // of commands. Every node of a group reports the same figure: take
        // the `max` across nodes, not the `sum`.
        out.push_str("# HELP queen_raft_committed_entries_total Raft log entries committed, as this node knows it (each is one atomic commit of a batch of commands)\n# TYPE queen_raft_committed_entries_total counter\n");
        out.push_str(&format!(
            "queen_raft_committed_entries_total {}\n",
            repl.committed_index
        ));
        out.push_str("# HELP queen_raft_proposals_total Proposals accepted since open\n# TYPE queen_raft_proposals_total counter\n");
        out.push_str(&format!("queen_raft_proposals_total {}\n", repl.proposals));
        out.push_str("# HELP queen_raft_log_storage Queue-log files and bytes\n# TYPE queen_raft_log_storage gauge\n");
        out.push_str(&format!(
            "queen_raft_log_storage{{kind=\"files\"}} {}\nqueen_raft_log_storage{{kind=\"bytes\"}} {}\n",
            repl.log_files, repl.log_bytes
        ));
        out.push_str("# HELP queen_raft_storage_full Disk/map admission gate\n# TYPE queen_raft_storage_full gauge\n");
        out.push_str(&format!(
            "queen_raft_storage_full {}\n",
            u8::from(self.gate.last_full())
        ));
        let es = self.engine.engine_stats();
        out.push_str("# HELP queen_consume_engine What the consumption engine holds in memory (only the leader holds any): groups, (group, partition) parts, partitions\n# TYPE queen_consume_engine gauge\n");
        out.push_str(&format!(
            "queen_consume_engine{{kind=\"groups\"}} {}\nqueen_consume_engine{{kind=\"parts\"}} {}\nqueen_consume_engine{{kind=\"partitions\"}} {}\n",
            es.groups, es.parts, es.partitions
        ));
        out.push_str("# HELP queen_consume_parts_total Parts the engine loaded (first contacts and loads back) and unloaded (idle)\n# TYPE queen_consume_parts_total counter\n");
        out.push_str(&format!(
            "queen_consume_parts_total{{kind=\"loaded\"}} {}\nqueen_consume_parts_total{{kind=\"unloaded\"}} {}\n",
            es.loaded_total, es.unloaded_total
        ));
        out.push_str("# HELP queen_consume_cold_claims_total Claims of messages whose index row had left the store: their frames were read from the queue log, with no consume lock held\n# TYPE queen_consume_cold_claims_total counter\n");
        out.push_str(&format!(
            "queen_consume_cold_claims_total {}\n",
            es.cold_claims_total
        ));
        out.push_str("# HELP queen_dlq_bodies_not_kept_total Dead letters this node filed without their body, the dead letters holding QUEEN_DLQ_MAX_BYTES_TOTAL (only a leader files any)\n# TYPE queen_dlq_bodies_not_kept_total counter\n");
        out.push_str(&format!(
            "queen_dlq_bodies_not_kept_total {}\n",
            self.engine
                .dlq_budget
                .not_kept
                .load(std::sync::atomic::Ordering::Relaxed)
        ));
        out.push_str("# HELP queen_dlq_not_filed_total Dead letters this node did NOT file (the ack succeeded, the message stays in its queue until retention): total = not even the bare row fitted QUEEN_DLQ_MAX_BYTES_TOTAL, queue = the queue held twice QUEEN_DLQ_MAX_ROWS_PER_QUEUE, memory = the node was at the memory guard's hard level, where nothing new is kept (only a leader files any)\n# TYPE queen_dlq_not_filed_total counter\n");
        out.push_str(&format!(
            "queen_dlq_not_filed_total{{reason=\"total\"}} {}\nqueen_dlq_not_filed_total{{reason=\"queue\"}} {}\nqueen_dlq_not_filed_total{{reason=\"memory\"}} {}\n",
            self.engine
                .dlq_budget
                .not_filed_total
                .load(std::sync::atomic::Ordering::Relaxed),
            self.engine
                .dlq_budget
                .not_filed_queue
                .load(std::sync::atomic::Ordering::Relaxed),
            self.engine
                .dlq_budget
                .not_filed_memory
                .load(std::sync::atomic::Ordering::Relaxed)
        ));
        out.push_str("# HELP queen_dlq_bytes Bytes the dead letters hold in this node's memory (every node holds them all)\n# TYPE queen_dlq_bytes gauge\n");
        out.push_str(&format!(
            "queen_dlq_bytes {}\n",
            self.store.ram_value_bytes(crate::rsm::store::Keyspace::Dlq)
        ));
        out.push_str("# HELP queen_raft_qlog_index_maps Sealed log files whose index is memory-mapped (small indexes are held in memory), the maps the kernel allows this process (vm.max_map_count, 0 when unknown), and the maps it has refused since the start (those indexes are held in memory too)\n# TYPE queen_raft_qlog_index_maps gauge\n");
        out.push_str(&format!(
            "queen_raft_qlog_index_maps{{kind=\"mapped\"}} {}\nqueen_raft_qlog_index_maps{{kind=\"limit\"}} {}\nqueen_raft_qlog_index_maps{{kind=\"refused\"}} {}\n",
            crate::rsm::qlog::index::mapped_views(),
            crate::rsm::qlog::index::max_map_count().unwrap_or(0),
            crate::rsm::qlog::index::refused_maps()
        ));
        if let Some(q) = self.qlog_reader.as_ref() {
            let (runs, uncovered) = q.dirx_totals();
            out.push_str("# HELP queen_raft_qlog_dirx The queue logs' cross-file directory: runs on disk, and sealed files no run covers yet (a lookup probes those one by one)\n# TYPE queen_raft_qlog_dirx gauge\n");
            out.push_str(&format!(
                "queen_raft_qlog_dirx{{kind=\"runs\"}} {runs}\nqueen_raft_qlog_dirx{{kind=\"uncovered_files\"}} {uncovered}\n"
            ));
        }
        out.push_str(&self.link_prometheus());
        out
    }

    async fn push(&self, ctx: ReqCtx, req: PushReq) -> Result<PushOut, RsmError> {
        self.push_impl(ctx, req).await
    }

    async fn push_records(
        &self,
        ctx: ReqCtx,
        items: Vec<super::RecordPush>,
    ) -> Result<Vec<super::RecordPushed>, RsmError> {
        self.push_records_impl(ctx, items).await
    }

    async fn fetch_records(
        &self,
        ctx: ReqCtx,
        entries: Vec<super::RecordFetch>,
        max_wait_ms: u64,
        min_bytes: usize,
    ) -> Result<super::RecordsHeld, RsmError> {
        self.fetch_records_impl(ctx, entries, max_wait_ms, min_bytes)
            .await
    }

    async fn fetch_log(
        &self,
        ctx: ReqCtx,
        entries: Vec<super::RecordFetch>,
        max_wait_ms: u64,
        min_bytes: usize,
    ) -> Result<Vec<super::RecordsFetched>, RsmError> {
        self.fetch_log_impl(ctx, entries, max_wait_ms, min_bytes)
            .await
    }

    async fn partitions_changed(
        &self,
        ctx: ReqCtx,
        asks: Vec<super::ChangedAsk>,
    ) -> Result<super::PartitionsChanged, RsmError> {
        self.partitions_changed_impl(ctx, asks).await
    }

    async fn pop_wildcard(&self, ctx: ReqCtx, req: PopReq) -> Result<PopOut, RsmError> {
        let queue = self
            .pop_target(&ctx, req.queue, req.group.as_deref(), &req.options)
            .await?;
        let filtered = crate::rsm::route::is_hidden(&queue);
        let out = self
            .pop_run(
                &ctx,
                queue,
                None,
                String::new(),
                String::new(),
                req.group,
                req.batch,
                req.auto_ack,
                req.wait,
                true,
                req.options,
                filtered,
            )
            .await;
        out
    }

    async fn pop_pinned(&self, ctx: ReqCtx, req: PopPinnedReq) -> Result<PopOut, RsmError> {
        let queue = self
            .pop_target(&ctx, req.queue, req.group.as_deref(), &req.options)
            .await?;
        let filtered = crate::rsm::route::is_hidden(&queue);
        let out = self
            .pop_run(
                &ctx,
                queue,
                Some(req.partition),
                String::new(),
                String::new(),
                req.group,
                req.batch,
                req.auto_ack,
                req.wait,
                false,
                req.options,
                filtered,
            )
            .await;
        out
    }

    async fn pop_discover(&self, ctx: ReqCtx, req: PopDiscoverReq) -> Result<PopOut, RsmError> {
        self.pop_run(
            &ctx,
            String::new(),
            None,
            req.namespace,
            req.task,
            req.group,
            req.batch,
            req.auto_ack,
            req.wait,
            false,
            req.options,
            false,
        )
        .await
    }

    async fn ack(&self, ctx: ReqCtx, req: AckReq) -> Result<AckOut, RsmError> {
        self.ack_impl(ctx, req).await
    }

    async fn transaction(
        &self,
        ctx: ReqCtx,
        req: super::TxnReq,
    ) -> Result<super::TxnOut, RsmError> {
        let out = self.txn_impl(ctx, req).await;
        // Counted where the answer leaves, once per request, whichever exit
        // of txn_impl it took.
        crate::metrics::count_transaction(super::TxnOut::outcome_of(&out));
        out
    }

    async fn renew(&self, ctx: ReqCtx, req: RenewReq) -> Result<RenewOut, RsmError> {
        self.renew_impl(ctx, req).await
    }

    async fn dlq_head(&self, _ctx: ReqCtx, _req: DlqHeadReq) -> Result<DlqHeadOut, RsmError> {
        // The standalone DLQ-head command is not routed in phase 1 (§9.6); a
        // forced DLQ rides the ack path. Answered empty rather than erroring.
        Ok(DlqHeadOut { body: None })
    }

    async fn has_pending(&self, _ctx: ReqCtx, _req: PendingReq) -> Result<bool, RsmError> {
        // The indexed pending probe is a later WP's local stale read (§9.5). The
        // long-poll re-poll drives the pop directly meanwhile.
        Ok(true)
    }

    async fn depth(&self, ctx: ReqCtx, req: DepthReq) -> Result<DepthOut, RsmError> {
        let store = self.store.clone();
        let tenant = ctx.tenant;
        let queue = req.queue.clone();
        let now = wall_micros();
        let result = tokio::task::spawn_blocking(move || {
            store.read(|r| phase2::depth_json(r, &tenant, &req.queue, req.group.as_deref(), now))
        })
        .await
        .map_err(|e| RsmError::Internal(format!("depth read: {e}")))?
        .map_err(read_error)?;
        let Some(value) = result else {
            return Err(RsmError::Rejected {
                code: "queue_not_found".to_string(),
                message: format!("queue '{}' not found", queue),
            });
        };
        Ok(DepthOut {
            pending: value
                .get("pending")
                .and_then(serde_json::Value::as_i64)
                .unwrap_or(0),
        })
    }

    async fn kv(&self, ctx: ReqCtx, req: KvReq) -> Result<KvOut, KvFailure> {
        self.kv_impl(ctx, req, false).await
    }

    async fn kv_raw(&self, ctx: ReqCtx, req: KvReq) -> Result<KvOut, KvFailure> {
        self.kv_impl(ctx, req, true).await
    }

    async fn kv_list(&self, ctx: ReqCtx, req: KvListReq) -> Result<String, KvFailure> {
        self.kv_list_impl(ctx, req).await
    }

    async fn kv_namespaces(&self, ctx: ReqCtx) -> Result<String, KvFailure> {
        self.kv_namespaces_impl(ctx).await
    }

    async fn catalog_change(
        &self,
        ctx: ReqCtx,
        op: crate::rsm::planner::catalog::CatalogOp,
    ) -> Result<(), RsmError> {
        // D20: the command is a new forwarded shape and its fence a new
        // rule: neither is sent before every member reads version 9.
        if !self.cluster_allows(crate::rsm::effect::VERSION_9) {
            return Err(RsmError::Rejected {
                code: crate::rsm::planner::catalog::NEEDS_VERSION_9.into(),
                message: format!(
                    "namespaces need cluster version 9 and this raft group is at {}: a member \
                     still runs an older release. It rises by itself once every member is \
                     upgraded",
                    self.cluster_version()
                ),
            });
        }
        let cmd = Command::Catalog(crate::rsm::planner::catalog::CatalogCommand {
            request_id: ctx.request_id,
            tenant: ctx.tenant.clone(),
            op,
        });
        match self.submit(&ctx, cmd).await? {
            Reply::Done { .. } => Ok(()),
            other => Err(reply_error(other)),
        }
    }

    async fn cluster(
        &self,
        ctx: ReqCtx,
        req: crate::rsm::catalog::ClusterReq,
    ) -> Result<crate::rsm::catalog::ClusterOut, RsmError> {
        self.cluster_impl(ctx, req).await
    }

    fn cluster_reports(&self) -> Option<Arc<crate::rsm::catalog::Reports>> {
        (self.place.group == crate::rsm::catalog::GROUP).then(|| self.reports.clone())
    }

    fn namespace_loads(&self) -> Vec<crate::rsm::catalog::NsLoad> {
        self.namespace_loads_impl()
    }

    fn restore_held(&self) -> bool {
        self.engine.owners().held()
    }

    fn release_restore_hold(&self) {
        self.engine.owners().release_hold();
    }

    fn owner_counts(&self) -> [(&'static str, u64); 3] {
        use crate::rsm::moving::OwnerState;
        self.engine.owners().counts().map(|(s, n)| {
            (
                match s {
                    OwnerState::Arriving => "arriving",
                    OwnerState::Frozen => "frozen",
                    OwnerState::Moved => "moved",
                    OwnerState::Active => "active",
                },
                n,
            )
        })
    }

    async fn moving(
        &self,
        ctx: ReqCtx,
        req: crate::rsm::moving::MoveReq,
    ) -> Result<crate::rsm::moving::MoveOut, RsmError> {
        self.moving_impl(ctx, req).await
    }

    async fn timers_apply(&self, ctx: ReqCtx, req: TimersReq) -> Result<TimersOut, RsmError> {
        self.timers_apply_impl(ctx, req).await
    }

    async fn timer_peek(&self, ctx: ReqCtx, req: TimerPeekReq) -> Result<TimerReadOut, RsmError> {
        self.timer_peek_impl(ctx, req).await
    }

    async fn timers_list(&self, ctx: ReqCtx, req: TimersListReq) -> Result<TimerReadOut, RsmError> {
        self.timers_list_impl(ctx, req).await
    }

    async fn timers_count(
        &self,
        ctx: ReqCtx,
        req: TimersCountReq,
    ) -> Result<TimerReadOut, RsmError> {
        self.timers_count_impl(ctx, req).await
    }

    async fn timers_list_all(
        &self,
        ctx: ReqCtx,
        req: TimersAllReq,
    ) -> Result<TimerReadOut, RsmError> {
        self.timers_list_all_impl(ctx, req).await
    }

    async fn api(&self, ctx: ReqCtx, req: ApiReq) -> Result<ApiOut, RsmError> {
        self.api_impl(ctx, req).await
    }

    fn memory_level(&self) -> u8 {
        self.gate.memory_level()
    }

    fn leader_route(&self) -> crate::rsm::facade::Route {
        use crate::rsm::facade::Route;
        use crate::rsm::replicator::Role;
        match self.repl.role() {
            Role::Leader { .. } | Role::Stopped => Route::Local,
            _ => match self.repl.leader_http() {
                Some(addr) => Route::Leader(addr),
                None => Route::NoLeader,
            },
        }
    }

    fn feed_followers(&self, _tenant: &str) -> Vec<String> {
        self.feed_relay_followers()
    }

    fn route(&self) -> crate::rsm::facade::Route {
        use crate::rsm::facade::Route;
        use crate::rsm::replicator::Role;
        if self.offload {
            // Every node serves its own clients.
            return Route::Local;
        }
        match self.repl.role() {
            Role::Leader { .. } | Role::Stopped => Route::Local,
            _ => match self.repl.leader_http() {
                Some(addr) => Route::Leader(addr),
                None => Route::NoLeader,
            },
        }
    }

    /// The role alone is not enough: openraft keeps a leader that a partition
    /// cut off from the others in its role until a newer term reaches it, and
    /// its state stops there while the new leader goes on. Its Kafka clients
    /// read that state (a fetch past its end answered OFFSET_OUT_OF_RANGE, and
    /// the consumer went back to its reset offset). Under openraft's leader
    /// lease it stops leading before another node can be elected, and its
    /// clients ask another node. That lease, not the engine's shorter one: a
    /// node that stops leading drops its Kafka groups and open transactions,
    /// which a leader whose quorum answered a moment late must not.
    fn leads(&self, _tenant: &str) -> bool {
        matches!(
            self.repl.role(),
            crate::rsm::replicator::Role::Leader { .. }
        ) && self.repl.leader_lease_holds()
    }

    fn leader_node(&self, _tenant: &str) -> Option<u64> {
        match self.repl.role() {
            crate::rsm::replicator::Role::Follower { leader } => leader.map(|n| n as u64),
            _ => None,
        }
    }

    fn group_leader(&self) -> Option<u64> {
        match self.repl.role() {
            crate::rsm::replicator::Role::Leader { .. } => Some(self.repl.node_id()),
            crate::rsm::replicator::Role::Follower { leader } => leader,
            _ => None,
        }
    }

    fn is_standby(&self) -> bool {
        self.store
            .read(|r| crate::rsm::link::read_role(r))
            .is_ok_and(|role| role.is_standby())
    }

    async fn queue_namespace(&self, tenant: &str, queue: &str) -> String {
        let Some(cfg) = self.queue_config_of(tenant, queue).await.ok().flatten() else {
            return String::new();
        };
        let label = cfg.namespace.unwrap_or_default();
        if label.is_empty() || !crate::namespaces::valid_name(&label) {
            return String::new();
        }
        if self.place.is_namespace_group() {
            return label;
        }
        // On a tenant's home group, only queues whose namespace is explicitly
        // declared in `queen-catalog` (`ns/<label>`) scope their S3 KV to
        // `queen-s3.<label>`; legacy implicit labels (e.g. `orders` stamped by
        // first contact) stay in bare `queen-s3`.
        let store = self.store.clone();
        let tenant = tenant.to_string();
        let key = crate::namespaces::namespace_key(&label);
        let declared = tokio::task::spawn_blocking(move || {
            store.read(|r| r.kv(&tenant, crate::namespaces::CATALOG_KV_NS, &key))
        })
        .await
        .ok()
        .and_then(Result::ok)
        .flatten()
        .is_some();
        if declared {
            label
        } else {
            String::new()
        }
    }

    fn health(&self) -> RaftHealth {
        let m = self.repl.metrics();
        let role = self.repl.role();
        RaftHealth {
            role: match role {
                crate::rsm::replicator::Role::Leader { .. } => "leader".into(),
                crate::rsm::replicator::Role::Follower { .. } => "follower".into(),
                crate::rsm::replicator::Role::Learner => "learner".into(),
                crate::rsm::replicator::Role::Candidate => "candidate".into(),
                crate::rsm::replicator::Role::Stopped => "stopped".into(),
            },
            leader_known: m.leader.is_some()
                && !matches!(role, crate::rsm::replicator::Role::Stopped),
            term: m.term,
            applied: m.applied_index,
            commit: m.committed_index,
            lag_ms: self.catch_up_lag_ms(m.applied_index, &role),
            quorum_ack_ms: self
                .repl
                .members()
                .quorum_ack_age()
                .map(|age| age.as_millis() as u64),
            storage_ready: !matches!(role, crate::rsm::replicator::Role::Stopped),
            apply: self.repl.apply_status(),
            cluster_version: Some(self.cluster_version()),
            kinds: Some(self.repl.kinds()),
            link: self.link_health(),
        }
    }

    async fn raft_membership(&self, ctx: ReqCtx) -> Result<ApiOut, RsmError> {
        match self.repl.membership_status(ctx.deadline.instant()).await {
            Some(st) => Ok(ApiOut::json(
                200,
                serde_json::json!({"engine": "raft", "membership": st}).to_string(),
            )),
            None => Ok(membership_unsupported()),
        }
    }

    async fn raft_change_membership(
        &self,
        ctx: ReqCtx,
        change: crate::rsm::replicator::MembershipChange,
    ) -> Result<ApiOut, RsmError> {
        use crate::rsm::replicator::ReplError;
        let NodeReplicator::Raft(r) = &*self.repl else {
            return Ok(membership_unsupported());
        };
        match r.admin_change(change, ctx.deadline.instant()).await {
            Ok(st) => Ok(ApiOut::json(
                200,
                serde_json::json!({"engine": "raft", "ok": true, "membership": st}).to_string(),
            )),
            Err(ReplError::NotLeader { hint }) => Err(RsmError::Retry {
                leader_hint: hint.map(|h| h.to_string()),
            }),
            Err(ReplError::Timeout) => Ok(ApiOut::json(
                504,
                serde_json::json!({"ok": false, "code": "timeout", "error": "the deadline passed before the change committed: the leader goes on with it, and refuses another change (in_flight) until it ends; read GET /api/v1/system/raft/membership before repeating it"}).to_string(),
            )),
            Err(ReplError::Refused { code, message }) => {
                let status = match code.as_str() {
                    "bad_request" | "not_a_learner" | "not_a_member" => 400,
                    "leader_unreachable" => 503,
                    _ => 409,
                };
                Ok(ApiOut::json(
                    status,
                    serde_json::json!({"ok": false, "code": code, "error": message}).to_string(),
                ))
            }
            Err(ReplError::Unsupported(m)) => Ok(ApiOut::json(
                400,
                serde_json::json!({"ok": false, "code": "unsupported", "error": m}).to_string(),
            )),
            Err(ReplError::Fatal(m)) => Err(RsmError::Internal(m)),
        }
    }

    fn notifier(&self) -> Option<&Arc<Notifier>> {
        Some(&self.notifier)
    }

    async fn hand_off_leadership(&self, wait: std::time::Duration) {
        // A graceful stop of the leader (a rolling restart): first let what
        // the consumption engine answered from memory reach the log. New
        // commands go to the next leader meanwhile (`Retry`: they never ran
        // here); an ack already served commits and is answered, where a
        // hand-off under it would answer it in doubt (503: the next leader
        // cannot tell whether it applied). Bounded: at worst the hand-off
        // waits HAND_OFF_DRAIN and the leftovers are in doubt, as before.
        if self.repl.role().is_leader() {
            self.engine
                .begin_drain(HAND_OFF_DRAIN + Duration::from_secs(1));
            let until = std::time::Instant::now() + HAND_OFF_DRAIN;
            while self.engine.exact_pending() && std::time::Instant::now() < until {
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        }
        self.repl.hand_off_leadership(wait).await;
        self.engine.end_drain();
    }

    fn cluster_id(&self) -> Option<String> {
        let view = self.repl.cluster_view()?;
        let members: Vec<(u64, String)> = view
            .members
            .iter()
            .filter(|m| m.voter)
            .map(|m| (m.node_id, m.raft_addr.clone()))
            .collect();
        if members.is_empty() {
            return None;
        }
        Some(crate::rsm::dashboard::cluster_id(&members))
    }
}

/// The membership routes on a node without the openraft replicator.
fn membership_unsupported() -> ApiOut {
    ApiOut::json(
        400,
        serde_json::json!({
            "ok": false,
            "code": "unsupported",
            "error": "this node runs the local replicator (QUEEN_RAFT_REPLICATOR=local): it has no Raft membership"
        })
        .to_string(),
    )
}

// ---------------------------------------------------------------------------
// The builder hook (WP-1.7a left it; the boot paths register this)
// ---------------------------------------------------------------------------

/// The [`super::RsmBuilder`] the binary and embedded boot register through
/// [`super::set_builder`]. A store or replicator that cannot open at boot is
/// fatal (the node cannot serve without its state); it is NOT registered in the
/// unit-test binary, so the WP-1.7a seam tests keep the `NotReady` stub and the
/// integration tests build [`RaftFacade`] directly.
pub fn real_builder(ctx: &RsmBuildCtx) -> Arc<dyn Rsm> {
    // PERF-E: pin the apply-side `record` dedup authority ONCE, at the
    // production boot seam only (unit tests build `RaftFacade` directly and
    // never reach here, so they keep the `rows` default that the existing
    // apply/store tests assert against). The planner side is resolved
    // independently in `BatcherConfig::from_env`; both read the same
    // `QUEEN_RAFT_DEDUP_INDEX`, so a real node's write and read paths agree.
    crate::rsm::dedup::set_record_index_mode(crate::rsm::dedup::IndexMode::from_env());
    // A node of a cluster made of sub-clusters (PLAN_GROUPS_AND_MOVES.md,
    // part 2): one data group, numbered by its sub-cluster.
    if let Some(n) = sub_cluster_from_env() {
        return sub_cluster_builder(ctx, n);
    }
    let groups = super::groups::groups_from_env();
    let nsgroups = super::groups::namespace_groups_from_env(groups);
    if groups + nsgroups <= 1 {
        return match RaftFacade::open(ctx) {
            Ok(f) => Arc::new(f),
            Err(e) => crate::obs::fatal(format!("raft storage failed to open: {e}")),
        };
    }
    // Several Raft groups, tenants placed over them (super::groups). Every
    // node must serve its own clients: the HTTP layer routes before it knows
    // the tenant's group.
    if !crate::rsm::replicator::raft::client_offload_from_env() {
        crate::obs::fatal("QUEEN_RAFT_GROUPS > 1 needs QUEEN_RAFT_CLIENT_OFFLOAD on".to_string());
    }
    let overrides = match super::groups::overrides_from_env(groups) {
        Ok(o) => o,
        Err(e) => crate::obs::fatal(e),
    };
    let pins = Arc::new(overrides.clone());
    let total = groups + nsgroups;
    // Which nodes run which group (`QUEEN_GROUP_MEMBERS`): every node every
    // group unless a group is listed.
    let cluster = match crate::rsm::replicator::raft::ClusterConfig::from_env() {
        Ok(c) => c,
        Err(e) => crate::obs::fatal(e),
    };
    let members = match &cluster {
        Some(c) => {
            let ids: Vec<u64> = c.members.keys().copied().collect();
            match super::groups::group_members_from_env(total, &ids) {
                Ok(m) => Some(m),
                Err(e) => crate::obs::fatal(e),
            }
        }
        None => None,
    };
    let clients = tokio::runtime::Handle::try_current().ok();
    let mut facades: Vec<Arc<dyn super::Rsm>> = Vec::with_capacity(total);
    let mut local: Vec<bool> = Vec::with_capacity(total);
    for g in 0..total {
        let placement = super::groups::placement_with(g, groups, nsgroups, &overrides);
        let place = super::groups::group_place(g, groups, &pins);
        let (c, m) = match (&cluster, &members) {
            (Some(c), Some(m)) => (c, &m[g]),
            _ => {
                match RaftFacade::open_group(ctx, placement, place) {
                    Ok(f) => facades.push(Arc::new(f)),
                    Err(e) => crate::obs::fatal(format!("raft group {g} failed to open: {e}")),
                }
                local.push(true);
                continue;
            }
        };
        if !m.contains(&c.node_id) {
            // Not this node's: its members answer for it.
            let addrs: Vec<String> = m
                .iter()
                .filter_map(|id| c.members.get(id))
                .filter_map(|n| {
                    crate::rsm::replicator::raft::cluster::group_raft_addr(&n.raft, g).ok()
                })
                .collect();
            facades.push(Arc::new(super::groups::remote::RemoteGroup::new(
                g,
                addrs,
                c.token.clone(),
            )));
            local.push(false);
            continue;
        }
        let group_cluster = match c.for_group_members(g, m) {
            Ok(gc) => gc,
            Err(e) => crate::obs::fatal(e),
        };
        match RaftFacade::open_group_on(ctx, placement, place, group_cluster) {
            Ok(f) => {
                let f = Arc::new(f);
                if let Some(rt) = &clients {
                    f.serve_group_calls(rt.clone());
                }
                facades.push(f);
            }
            Err(e) => crate::obs::fatal(format!("raft group {g} failed to open: {e}")),
        }
        local.push(true);
    }
    if !local.iter().any(|l| *l) {
        crate::obs::fatal(
            "QUEEN_GROUP_MEMBERS: this node is a member of no raft group".to_string(),
        );
    }
    tracing::info!(
        target: "rsm",
        groups,
        namespace_groups = nsgroups,
        pinned = overrides.len(),
        "raft: tenants spread over groups, namespaces over the namespace groups",
    );
    let router = Arc::new(super::groups::GroupRouter::with_remote(
        facades, local, groups, overrides,
    ));
    // Steps across namespaces whose router went away (`planner/cross.rs`).
    if tokio::runtime::Handle::try_current().is_ok() {
        router.spawn_cross_resolver();
        // Moves whose driver went away end in their groups (`mover::watch`).
        router.spawn_move_watcher();
    }
    router
}

/// Whether this node's data group starts held (rule 4): a node of
/// sub-clusters (`QUEEN_SUB_CLUSTER`) started from a restore
/// (`QUEEN_RESTORED=1`) or a forced recovery (`QUEEN_RAFT_FORCE_RECOVER`).
fn restore_hold_from_env() -> bool {
    std::env::var("QUEEN_SUB_CLUSTER").is_ok()
        && (crate::config::env_bool("QUEEN_RESTORED", false)
            || std::env::var("QUEEN_RAFT_FORCE_RECOVER").is_ok())
}

/// `QUEEN_SUB_CLUSTER`: this node's sub-cluster, for life (part 2). Unset:
/// the node is not one of sub-clusters.
pub fn sub_cluster_from_env() -> Option<usize> {
    let v = std::env::var("QUEEN_SUB_CLUSTER").ok()?;
    match v.trim().parse::<usize>() {
        Ok(n) if n < crate::rsm::catalog::GROUP => Some(n),
        _ => crate::obs::fatal(format!(
            "QUEEN_SUB_CLUSTER={v}: a sub-cluster is a number below {}",
            crate::rsm::catalog::GROUP
        )),
    }
}

/// Whether `entry` of `QUEEN_CATALOG_PEERS` is this node: its id and the
/// raft address of its own entry of `QUEEN_RAFT_PEERS`. Every sub-cluster
/// numbers its nodes from 1, so an id alone names a node in each one: node 1
/// of sub-cluster 1 is not the catalog's node 1.
pub(crate) fn catalog_entry_is_me(
    entry: &(u64, String, String),
    me_id: u64,
    me_raft: &str,
) -> bool {
    entry.0 == me_id && entry.1.trim().eq_ignore_ascii_case(me_raft.trim())
}

/// The name a node of sub-cluster `n` goes by when `QUEEN_NODE_NAME` is
/// unset: `node-<id>` in sub-cluster 0, `sc<n>-node-<id>` in the others (each
/// numbers its nodes from 1).
pub(crate) fn default_node_name(n: usize, id: u64) -> String {
    if n == 0 {
        format!("node-{id}")
    } else {
        format!("sc{n}-node-{id}")
    }
}

/// A node of sub-cluster `n`: its one data group with the peers of
/// `QUEEN_RAFT_PEERS` (its sub-cluster's nodes), the catalog group when
/// `QUEEN_CATALOG_PEERS` names it, every group on the node's one Raft port,
/// and a router whose table comes from its copy of the catalog. The other
/// sub-clusters are learned from the catalog: none is configured here.
fn sub_cluster_builder(ctx: &RsmBuildCtx, n: usize) -> Arc<dyn Rsm> {
    use crate::rsm::catalog as cat;
    if !crate::rsm::replicator::raft::client_offload_from_env() {
        crate::obs::fatal("QUEEN_SUB_CLUSTER needs QUEEN_RAFT_CLIENT_OFFLOAD on".to_string());
    }
    let mut cluster = match crate::rsm::replicator::raft::ClusterConfig::from_env() {
        Ok(Some(c)) => c,
        Ok(None) => crate::obs::fatal(
            "QUEEN_SUB_CLUSTER needs QUEEN_RAFT_PEERS: the nodes of this sub-cluster, one or more"
                .to_string(),
        ),
        Err(e) => crate::obs::fatal(e),
    };
    cluster.group_ports = false;
    let overrides = match super::groups::overrides_from_env(1) {
        Ok(o) => o,
        Err(e) => crate::obs::fatal(e),
    };
    let pins = Arc::new(overrides.clone());
    let me_id = cluster.node_id;
    let peers: Vec<u64> = cluster.members.keys().copied().collect();
    let data_cluster = match cluster.for_group_members(n, &peers) {
        Ok(c) => c,
        Err(e) => crate::obs::fatal(e),
    };
    let rt = tokio::runtime::Handle::try_current().ok();
    // Standby link configuration for this sub-cluster's data group: sub-cluster
    // nodes serve every group on their single base Raft port (`group_ports = false`),
    // so link calls go directly to `http://<base>/g/<n>/link/v1/...`.
    let mut data_link = match crate::rsm::link::driver::LinkSetup::from_env() {
        Ok(l) => l,
        Err(e) => crate::obs::fatal(e),
    };
    if let Some(src) = &mut data_link.source {
        src.shared_port = true;
    }
    let cat_link_sources = match std::env::var("QUEEN_CATALOG_LINK_SOURCE") {
        Ok(raw) if !raw.trim().is_empty() => match crate::rsm::link::driver::parse_sources(&raw) {
            Ok(s) => s,
            Err(e) => crate::obs::fatal(format!("QUEEN_CATALOG_LINK_SOURCE: {e}")),
        },
        _ if n == 0 && (data_link.standby || data_link.seed.is_some()) => data_link
            .source
            .as_ref()
            .map(|s| s.sources.clone())
            .unwrap_or_default(),
        _ => Vec::new(),
    };
    let cat_link_token = data_link.source.as_ref().and_then(|s| s.token.clone());
    // The link's placement: group `n` after the one tenant group; for
    // sub-cluster 0 it is a single-group cluster's, so a cluster switched to
    // sub-clusters keeps its group 0 (and its data directory) as it was.
    let data = match RaftFacade::open_group_on_with_link(
        ctx,
        super::groups::placement_with(n, 1, n, &overrides),
        super::groups::group_place(n, 1, &pins),
        data_cluster,
        Some(data_link),
    ) {
        Ok(f) => Arc::new(f),
        Err(e) => crate::obs::fatal(format!("sub-cluster {n}'s raft group failed to open: {e}")),
    };
    if let Some(rt) = &rt {
        data.serve_group_calls(rt.clone());
    }
    // The catalog.
    let members = match cat::members_from_env() {
        Ok(m) if !m.is_empty() => m,
        Ok(_) => crate::obs::fatal(
            "QUEEN_SUB_CLUSTER needs QUEEN_CATALOG_PEERS: the catalog's members, id=raft/http"
                .to_string(),
        ),
        Err(e) => crate::obs::fatal(e),
    };
    let member_ids: Vec<u64> = members.iter().map(|(id, _, _)| *id).collect();
    // This node's address as the others reach it: its own entry of
    // QUEEN_RAFT_PEERS (QUEEN_RAFT_LISTEN is where it binds, 0.0.0.0 by
    // default).
    let me_node = cluster.members.get(&me_id).cloned().unwrap_or_default();
    let is_me = |e: &(u64, String, String)| catalog_entry_is_me(e, me_id, &me_node.raft);
    let catalog: Option<Arc<RaftFacade>> = members.iter().any(is_me).then(|| {
        let peers = members
            .iter()
            .map(|(id, raft, http)| format!("{id}={raft}/{http}"))
            .collect::<Vec<_>>()
            .join(",");
        let mut cc = match crate::rsm::replicator::raft::ClusterConfig::parse(
            me_id,
            &peers,
            Some(&cluster.listen),
            cluster.token.clone(),
        ) {
            Ok(c) => c,
            Err(e) => crate::obs::fatal(format!("QUEEN_CATALOG_PEERS: {e}")),
        };
        cc.group_ports = false;
        // Carry the source's link token onto the catalog group so a standby
        // cluster's catalog leader can pull logical rows from `/g/4095/link/v1/catalog`.
        cc.link_token = cluster.link_token.clone();
        let cc = match cc.for_group_members(cat::GROUP, &member_ids) {
            Ok(c) => c,
            Err(e) => crate::obs::fatal(e),
        };
        // The catalog group is NEVER a Raft-log standby: each cluster keeps
        // its own physical topology (`node/*`, `sub/*`), and a standby's
        // catalog leader mirrors only logical rows (`home/*`, `default-home`,
        // `flag/*`, `quota/*`) from the source catalog until promotion.
        match RaftFacade::open_group_on_with_link(
            ctx,
            super::groups::placement_with(cat::GROUP, 1, cat::GROUP, &overrides),
            cat::place(),
            cc,
            Some(crate::rsm::link::driver::LinkSetup::default()),
        ) {
            Ok(f) => {
                let f = Arc::new(f);
                if let Some(rt) = &rt {
                    f.serve_group_calls(rt.clone());
                }
                f
            }
            Err(e) => crate::obs::fatal(format!("the catalog's raft group failed to open: {e}")),
        }
    });
    let member_handles: Vec<Arc<dyn super::Rsm>> = members
        .iter()
        .map(|e| -> Arc<dyn super::Rsm> {
            let raft = &e.1;
            match &catalog {
                Some(c) if is_me(e) => c.clone(),
                _ => Arc::new(super::groups::remote::RemoteGroup::new(
                    cat::GROUP,
                    crate::rsm::replicator::raft::cluster::group_raft_addr(raft, cat::GROUP)
                        .into_iter()
                        .collect(),
                    cluster.token.clone(),
                )),
            }
        })
        .collect();
    // The router: this node's group at its number, the others learned.
    let mut groups: Vec<Arc<dyn Rsm>> = Vec::with_capacity(n + 1);
    let mut local = Vec::with_capacity(n + 1);
    for g in 0..=n {
        if g == n {
            groups.push(data.clone());
            local.push(true);
        } else {
            groups.push(Arc::new(super::groups::remote::RemoteGroup::new(
                g,
                Vec::new(),
                cluster.token.clone(),
            )));
            local.push(false);
        }
    }
    let kafka = crate::config::KafkaFacadeConfig::from_env()
        .enabled
        .then(|| {
            std::env::var("QUEEN_KAFKA_ADVERTISED_ADDR")
                .ok()
                .map(|v| v.trim().to_string())
                .filter(|v| !v.is_empty())
        })
        .flatten();
    let me = cat::NodeRow {
        id: me_id,
        name: std::env::var("QUEEN_NODE_NAME")
            .ok()
            .filter(|v| !v.trim().is_empty())
            .unwrap_or_else(|| default_node_name(n, me_id)),
        sub_cluster: n,
        raft: me_node.raft.clone(),
        http: me_node.http.clone(),
        kafka,
        zone: std::env::var("QUEEN_ZONE").ok().filter(|z| !z.is_empty()),
        catalog_member: catalog.is_some(),
    };
    let dir = std::path::PathBuf::from(&ctx.data_dir);
    let view = super::groups::cluster::ClusterView::new(
        me,
        member_handles,
        Some(dir.join("catalog-copy.json")),
        dir,
        cluster.token.clone(),
    );
    tracing::info!(target: "rsm", sub_cluster = n, catalog_member = catalog.is_some(), "raft: a node of sub-cluster {n}");
    let router = Arc::new(
        super::groups::GroupRouter::with_remote(groups, local, 1, overrides).with_cluster(view),
    );
    if tokio::runtime::Handle::try_current().is_ok() {
        router.spawn_cross_resolver();
        router.spawn_move_watcher();
        router.spawn_reporter();
        if catalog.is_some() && !cat_link_sources.is_empty() {
            router.spawn_catalog_link_sync(cat_link_sources, cat_link_token);
        }
    }
    // The catalog facade lives as long as the process: its handle is held
    // by the view (this node's member handle) and by the call server.
    router
}

// ---------------------------------------------------------------------------
// Small helpers
// ---------------------------------------------------------------------------

/// Splice bytes expected to be valid UTF-8 (payload JSON), lossy on the rare
/// invalid tail: std's `from_utf8` check is much cheaper than the lossy walk.
fn push_utf8(out: &mut String, bytes: &[u8]) {
    match std::str::from_utf8(bytes) {
        Ok(s) => out.push_str(s),
        Err(_) => out.push_str(&String::from_utf8_lossy(bytes)),
    }
}

/// Format epoch microseconds as the SP's UTC ISO-8601 shape
/// (`YYYY-MM-DDTHH:MM:SS.mmmZ`), the inverse of `util::parse_iso_ms`'s
/// `days_from_civil`. No date-time dependency (matching `util`).
fn iso_from_us(us: i64) -> String {
    const US_PER_DAY: i64 = 86_400_000_000;
    let days = us.div_euclid(US_PER_DAY);
    let rem = us.rem_euclid(US_PER_DAY); // µs into the day
    let (y, m, d) = civil_from_days(days);
    let secs = rem / 1_000_000;
    let ms = (rem / 1000) % 1000;
    let hh = secs / 3600;
    let mm = (secs / 60) % 60;
    let ss = secs % 60;
    format!("{y:04}-{m:02}-{d:02}T{hh:02}:{mm:02}:{ss:02}.{ms:03}Z")
}

/// Howard Hinnant's `civil_from_days`: days since 1970-01-01 → (year, month,
/// day) in the proleptic Gregorian calendar.
fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719468;
    let era = if z >= 0 { z } else { z - 146096 } / 146097;
    let doe = z - era * 146097; // [0, 146096]
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365; // [0, 399]
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100); // [0, 365]
    let mp = (5 * doy + 2) / 153; // [0, 11]
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32; // [1, 31]
    let m: i64 = if mp < 10 { mp + 3 } else { mp - 9 }; // [1, 12]
    (if m <= 2 { y + 1 } else { y }, m as u32, d)
}
