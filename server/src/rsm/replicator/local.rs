//! `LocalReplicator` (PLAN_RAFT.md §12.2): a single node, its own write-ahead
//! log, no network and no elections. The rest of the RSM cannot tell it from
//! the Raft adapter (§12.1); it is what phases 1 and 2 run on, and what
//! embedded mode keeps.
//!
//! # How a propose flows
//!
//! ```text
//!   propose(entry) ───── Pending ─────▶ writer thread (std)
//!                                          │  assign the indexes, write the group
//!                                          │  into the queue logs (page cache)
//!                                          ▼
//!                                    syncer thread (std)
//!                                          │  ONE fsync of every log it touched
//!                                          │  register waiter[index]
//!                                          ▼
//!                                    apply channel ──▶ apply thread (WP-1.4)
//!                                          │  execute entry, page-cache write
//!                                          ▼
//!                                    Notify::applied(index) ── resolve waiter
//!   propose ◀───────────────── AppliedAt{index, term} ────────────────┘
//! ```
//!
//! The fsync happens BEFORE the entry reaches apply, so an acknowledged entry
//! survives a crash through the log even though the store commit between
//! durable points is not durable (§11.3, I4). The waiter is registered before
//! the entry is handed to apply, so `Notify::applied` never races ahead of it.
//!
//! # The queue logs are the log
//!
//! There is no other one. The writer ASSIGNS the indexes itself and writes
//! every entry (payload records + one payload-free entry record per touched
//! queue log, or the system log) into the per-queue logs
//! ([`Writer::write_qlog_group`]); the group reaches apply only once every
//! touched log is fsynced. `open` replays from the queue logs
//! (`QLogSet::scan_entries`: merged, deduped, gapless, complete entries only),
//! truncates the unacknowledged tail, and continues the indexes right after the
//! replayed prefix. `Notify::durable` raises the queue logs' recovery floor so
//! retention never drops a file recovery still needs.
//!
//! # Threads (I15)
//!
//! - the **writer** thread owns the queue logs and batches proposals into one
//!   group. Blocking I/O on a `std` thread, never a tokio worker.
//! - the **syncer** thread fsyncs group N while the writer writes group N+1,
//!   and hands each group to apply after its own fsync, in order.
//! - the **apply** thread is WP-1.4's, spawned here with a [`ReplNotify`] that
//!   resolves waiters, advances the applied index and wakes long-polls.
//! - `propose` runs on a tokio task: it sends on an UNBOUNDED std channel to
//!   the writer (never blocks a worker) and awaits a `oneshot` under the
//!   deadline. No `std::sync::Mutex` is ever held across the `.await`.

use std::collections::HashMap;
use std::io;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{Receiver as StdReceiver, Sender as StdSender, SyncSender, TryRecvError};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bytes::Bytes;
use tokio::sync::{oneshot, watch};
// `apply::Notify` (the apply-side trait) is in scope below, so the tokio
// primitive is aliased to keep the two names apart (PERF-G).
use tokio::sync::Notify as ApplyWake;

use crate::rsm::apply::{self, ApplyConfig, ApplyStats, Committed, Notify};
use crate::rsm::entry::{decode_entry, encode_entry_payload_free, Entry};
use crate::rsm::qlog::codec::StoredPayload;
use crate::rsm::qlog::set::{
    EntryLayout, QLogReader, QLogSet, QLogSyncer, SyncTicket, SYSTEM_QUEUE_ID,
};
use crate::rsm::qlog::{EntryInput, EntryStubInput, QLogOptions, RecordInput, WriteRecord};
use crate::rsm::store::{Store, TypedReads};

use super::{
    AppliedAt, Membership, MembershipChange, NodeId, PlannedAt, ProposeError, ReplError,
    ReplMetrics, Replicator, Role,
};

/// The term of every entry (§12.2): a single node, no elections.
pub const LOG_TERM: u64 = 1;

/// One group's cap: at most this many entries per fsync.
const GROUP_COMMIT_MAX: usize = 4096;
/// …or this many bytes, whichever comes first.
const GROUP_COMMIT_BYTES: usize = 4 * 1024 * 1024;
/// What an entry counts against [`GROUP_COMMIT_BYTES`] on top of its size.
const ENTRY_OVERHEAD: usize = 28;
/// The bounded channel between the writer and the apply thread (§3.3).
const DEFAULT_APPLY_CHANNEL: usize = 256;
/// The writer→syncer channel is a rendezvous (capacity 0): the writer hands one
/// group across only when the syncer is ready to take it, i.e. once the syncer
/// has finished the PREVIOUS group's fsync (PERF-G).
/// This preserves group-commit batching — while the syncer fsyncs group N the
/// writer BLOCKS on the hand-off of N+1, so the batcher's next in-flight entries
/// pile in the command channel and the writer drains them all into ONE group N+2
/// when the syncer frees, instead of racing ahead forming one-entry groups (a
/// buffered channel let the writer outrun the batcher and lost the batching).
const WRITER_PIPELINE_DEPTH: usize = 0;

/// Long-poll wakes (§9.5): the apply thread reports work for a
/// `(tenant, queue, group)`, and the node's parked long-polls on that key
/// wake. `LocalReplicator` forwards `apply::Notify::wake` here; WP-1.7 wires
/// the real one. Phase-1 tests use [`NoWaker`].
pub trait Waker: Send + Sync {
    fn wake(&self, tenant: &str, queue: &str, group: Option<&str>);

    /// See [`crate::rsm::apply::Notify::wants_append_wakes`].
    fn wants_append_wakes(&self) -> bool {
        false
    }

    /// See `apply::Notify::wants_appended`.
    fn wants_appended(&self) -> bool {
        false
    }

    /// See `apply::Notify::appended`.
    fn appended(&self, _tenant: &str, _queue: &str, _partition: &str) {}

    /// See `apply::Notify::appended_any`.
    fn appended_any(&self) {}

    /// An append for `(tenant, queue)` reached `group`'s parked pops (see
    /// `apply::Notify::wake_append`). By default the plain wake; a waker that
    /// wakes pops when an append is PLANNED (the leader's facade) can tell the
    /// two apart and skip this apply-time one.
    fn wake_append(&self, tenant: &str, queue: &str, group: &str) {
        self.wake(tenant, queue, Some(group))
    }

    /// The facade's consumption engine, for apply (see
    /// `apply::Notify::engine`). `None` by default.
    fn engine(&self) -> Option<Arc<crate::rsm::consume::Engine>> {
        None
    }

    /// The facade's dedup front, for apply (see `apply::Notify::dedup_front`).
    /// `None` by default.
    fn dedup_front(&self) -> Option<Arc<crate::rsm::dedup::DedupFront>> {
        None
    }
}

/// A waker that drops every wake. Boot before the seam, and every test that
/// does not assert on wakes.
pub struct NoWaker;

impl Waker for NoWaker {
    fn wake(&self, _tenant: &str, _queue: &str, _group: Option<&str>) {}
}

// ---------------------------------------------------------------------------
// Shared state
// ---------------------------------------------------------------------------

struct Shared {
    node_id: NodeId,
    applied_index: AtomicU64,
    applied_term: AtomicU64,
    durable_index: AtomicU64,
    last_log_index: AtomicU64,
    proposals: AtomicU64,
    log_files: AtomicU64,
    log_bytes: AtomicU64,
    /// Set once the writer hits a fatal log error; every later propose is
    /// `Fatal` and the role is `Stopped`.
    poisoned: Mutex<Option<String>>,
    /// index → the propose waiting on that entry's local apply.
    waiters: Mutex<HashMap<u64, oneshot::Sender<AppliedAt>>>,
    /// PERF-G: pulsed on the apply thread each time
    /// `applied_index` advances, so the batcher can wake and resolve the freed
    /// pipeline slots directly. Node-local, never state.
    applied_notify: Arc<ApplyWake>,
}

impl Shared {
    fn poison(&self, why: &str) {
        let mut g = self.poisoned.lock().expect("poison lock");
        if g.is_none() {
            tracing::error!(target: "rsm", why, "local replicator poisoned; node stops");
            *g = Some(why.to_string());
            drop(g);
            // A log or queue-log fsync the operating system refused ends the
            // process to be started again (`rsm/fatal.rs`).
            crate::rsm::fatal::storage_stopped(
                "local log",
                why,
                crate::rsm::fatal::text_environmental(why),
            );
        }
    }

    fn is_poisoned(&self) -> Option<String> {
        self.poisoned.lock().expect("poison lock").clone()
    }
}

// ---------------------------------------------------------------------------
// The notifier the apply thread calls
// ---------------------------------------------------------------------------

/// The `apply::Notify` a `LocalReplicator` installs on the apply thread. Every
/// method runs ON THE APPLY THREAD and does no blocking work (I15): a brief
/// mutex and a non-blocking `oneshot` send.
///
/// It deliberately holds NO handle to the writer. `durable` only bumps
/// atomics; if it held a clone of the writer's
/// command sender, that sender would keep the writer alive after
/// [`LocalReplicator::shutdown`] dropped its own, and the two threads would
/// wait on each other forever (the writer for the apply thread to drop the
/// sender, the apply thread for the writer to drop `apply_tx`).
struct ReplNotify {
    shared: Arc<Shared>,
    waker: Arc<dyn Waker>,
    /// The queue logs' recovery floor, raised to each durable index so
    /// retention never unlinks a file recovery still replays from. An atomic,
    /// like `durable_index`: it holds nothing that could outlive shutdown.
    qlog_floor: Arc<AtomicU64>,
}

impl Notify for ReplNotify {
    fn applied(&self, index: u64, term: u64, _commands: &[crate::rsm::entry::CommandRecord]) {
        // Apply is strictly in index order, so this only ever moves forward;
        // `fetch_max` is defence, not need.
        self.shared.applied_index.fetch_max(index, Ordering::AcqRel);
        self.shared.applied_term.store(term, Ordering::Release);
        if let Some(tx) = self.shared.waiters.lock().expect("waiters").remove(&index) {
            let _ = tx.send(AppliedAt { index, term });
        }
        // PERF-G: the applied index advanced; wake the driver so it reuses the
        // freed pipeline slot at once. One permit
        // is stored if the driver is momentarily busy, so no wake is lost, and
        // the driver reads the atomic — never a per-entry event — so coalesced
        // advances resolve every passed entry in one pass.
        self.shared.applied_notify.notify_one();
    }

    fn wake(&self, tenant: &str, queue: &str, group: Option<&str>) {
        self.waker.wake(tenant, queue, group);
    }

    fn wake_append(&self, tenant: &str, queue: &str, group: &str) {
        self.waker.wake_append(tenant, queue, group);
    }

    fn wants_append_wakes(&self) -> bool {
        self.waker.wants_append_wakes()
    }

    fn wants_appended(&self) -> bool {
        self.waker.wants_appended()
    }

    fn appended(&self, tenant: &str, queue: &str, partition: &str) {
        self.waker.appended(tenant, queue, partition);
    }

    fn appended_any(&self) {
        self.waker.appended_any();
    }

    fn engine(&self) -> Option<Arc<crate::rsm::consume::Engine>> {
        self.waker.engine()
    }

    fn dedup_front(&self) -> Option<Arc<crate::rsm::dedup::DedupFront>> {
        self.waker.dedup_front()
    }

    fn durable(&self, index: u64) {
        self.shared.durable_index.fetch_max(index, Ordering::AcqRel);
        // The store now durably holds everything through `index`, so recovery
        // replays from `index + 1` and the queue logs may give up files wholly
        // at or below it (never above). Called on the apply thread only after
        // the durable store commit landed (`durable_point_inner`).
        self.qlog_floor.fetch_max(index, Ordering::AcqRel);
    }
}

// ---------------------------------------------------------------------------
// The writer thread
// ---------------------------------------------------------------------------

/// One proposal on its way to the log.
struct Pending {
    /// The entry's size for the writer's group cap and metrics: the encoded
    /// bytes' length, or an estimate of the payload when `propose_entry` sent
    /// no bytes.
    size: usize,
    /// Shared with the batcher's in-flight list on the `propose_entry` path (no
    /// decode, no payload copy); replaced by the payload-free form after the
    /// queue-log write.
    entry: Arc<crate::rsm::entry::Entry>,
    done: oneshot::Sender<AppliedAt>,
    /// When `propose` submitted this (PERF-1): the `proposed_to_committed`
    /// histogram measures from here to the group's fsync. `None` when the
    /// instrumentation is off (`QUEEN_RAFT_METRICS=0`), so the knob prices the
    /// clock read at propose too, not just the histogram write.
    proposed_at: Option<std::time::Instant>,
    /// The qlog codec's work on this entry's `Append` blobs, in effect order,
    /// started at propose so it overlaps the writer's previous fsync.
    pre: Vec<crate::rsm::qlog::codec::Pre>,
}

/// One group written but not yet fsynced, handed from the writer to the syncer
/// (PERF-G). It carries the `Pending`s (their waiters and entries) so the
/// syncer can acknowledge them after the fsync, and the log gauges the syncer
/// republishes (the writer owns the queue logs, so it reads them off them).
struct SyncJob {
    pending: Vec<Pending>,
    first_index: u64,
    /// The barrier still owed for this group: the logs its write touched,
    /// fsynced by the syncer while the writer writes the next group.
    ticket: SyncTicket,
    log_files: u64,
    log_bytes: u64,
}

/// Resolve a `pid` to its `queue_id` from the committed partition catalog (a
/// store read), for the writer's `pid -> queue_id` map miss.
pub(crate) type PartitionLookup = Arc<dyn Fn(u64) -> io::Result<Option<u64>> + Send + Sync>;

/// Batch-resolve `(pid, warm_append_counters)` to `(pid, Option<queue_id>)`
/// from the committed partition catalog while warming the Phase 5 cache.
pub(crate) type PartitionBatchLookup =
    Arc<dyn Fn(&[(u64, bool)]) -> io::Result<Vec<(u64, Option<u64>)>> + Send + Sync>;

/// Parallel cold-partition `pid -> queue_id` resolver and Phase 5 cache
/// pre-warmer for [`QlogWrite::write_group_nosync`].
///
/// On a restarted follower with a partial RAM cache, `QlogWrite::pid_qid` is
/// empty; resolving cold `pid`s one at a time on `queen-raft-log` serializes
/// disk I/O at QD=1. `QlogWarm` collects all missing `pid`s of a group, sorts
/// them by `pid` for LMDB B-tree locality, and resolves + warms both
/// `Keyspace::Partitions` and `Counter::RetainedBytes` across a lazy thread
/// pool so both `queen-raft-log` and the subsequent apply run at high QD.
pub(crate) struct QlogWarm {
    batch_lookup: Option<PartitionBatchLookup>,
    is_partial: Option<Arc<dyn Fn() -> bool + Send + Sync>>,
    threads: usize,
    pool: Option<crate::rsm::apply::shard::Pool>,
    pool_tried: bool,
}

impl QlogWarm {
    /// Disabled (unit tests with synthetic `lookup` closures).
    pub(crate) fn none() -> QlogWarm {
        QlogWarm {
            batch_lookup: None,
            is_partial: None,
            threads: 0,
            pool: None,
            pool_tried: false,
        }
    }

    /// Backed by `store::resolve_qids_and_warm`, spawning up to `threads`
    /// worker threads lazily only when `!store.cache_whole()`.
    pub(crate) fn from_store<S: Store + 'static>(store: Arc<S>, threads: usize) -> QlogWarm {
        let s_lookup = store.clone();
        let batch_lookup: PartitionBatchLookup = Arc::new(move |items| {
            s_lookup
                .resolve_qids_and_warm(items)
                .map_err(|e| io::Error::other(format!("qlog route: batch partition read: {e}")))
        });
        let is_partial: Arc<dyn Fn() -> bool + Send + Sync> =
            Arc::new(move || !store.cache_whole());
        QlogWarm {
            batch_lookup: Some(batch_lookup),
            is_partial: Some(is_partial),
            threads,
            pool: None,
            pool_tried: false,
        }
    }
}

/// The WRITE side of the queue logs, the only write-ahead log. For every entry
/// of a group the writer writes each `Append`'s payload record AND the entry's
/// payload-free entry record into every queue log the entry touches (or the
/// system log); every touched log is fsynced ONCE, and only then does the group
/// reach apply. The queue logs alone recover every acknowledged entry.
pub(crate) struct QlogWrite {
    /// The per-queue logs (opened + reconciled at boot, moved here). The single
    /// WRITER of them; the facade + planner read the SAME logs through a shared
    /// `QLogReader` the boot published.
    pub(crate) set: QLogSet,
    /// `pid -> queue_id`, so the writer routes an `Append` to its queue's log
    /// without a name lookup. Seeded at boot from the replay window
    /// (partitions created between the store's durable point and the log tip),
    /// maintained here from `PartitionCreate`/`PartitionDelete`, and filled on a
    /// miss from the committed partition catalog via [`QlogWrite::lookup`].
    pub(crate) pid_qid: HashMap<u64, u64>,
    /// Resolve `pid -> queue_id` from the committed partition catalog (a store
    /// read), for a partition created before the last restart — its create was
    /// truncated from the replay window, but its row is committed, so a map miss
    /// can only be such a partition and this read always finds it.
    pub(crate) lookup: PartitionLookup,
    /// Whole record in every touched log, or in the lowest one plus stubs
    /// (`QUEEN_QLOG_ENTRY_LAYOUT`, [`EntryLayout`]).
    pub(crate) layout: EntryLayout,
    /// Whether an entry record may leave out the `Append` hash lists the
    /// message records in front of it hold
    /// ([`crate::rsm::qlog::record::REC_ENTRY_ELIDED`]).
    pub(crate) elide: ElideGate,
    /// Parallel batch `pid -> queue_id` lookup and Phase 5 cache pre-warmer.
    pub(crate) warm: QlogWarm,
}

/// When the log writer may write [`crate::rsm::qlog::record::REC_ENTRY_ELIDED`]
/// records: once every member reads them, i.e. the cluster version admits 7
/// (D20; files move between nodes in snapshots). Asked once per group until it
/// says yes, then latched: the cluster version never goes down.
/// `QUEEN_QLOG_ENTRY_HASHES=keep` writes every entry record whole, as before.
pub(crate) struct ElideGate {
    on: bool,
    ask: Option<Arc<dyn Fn() -> bool + Send + Sync>>,
}

impl ElideGate {
    /// Never elide (tests, a writer with no store to ask).
    pub(crate) fn never() -> ElideGate {
        ElideGate {
            on: false,
            ask: None,
        }
    }

    /// Elide once `cluster_version()` admits 7, unless
    /// `QUEEN_QLOG_ENTRY_HASHES=keep`.
    pub(crate) fn from_cluster(
        cluster_version: impl Fn() -> u32 + Send + Sync + 'static,
    ) -> ElideGate {
        let keep = std::env::var("QUEEN_QLOG_ENTRY_HASHES")
            .is_ok_and(|v| v.trim().eq_ignore_ascii_case("keep"));
        if keep {
            return ElideGate::never();
        }
        ElideGate {
            on: false,
            ask: Some(Arc::new(move || {
                crate::rsm::effect::cluster_allows(cluster_version(), crate::rsm::effect::VERSION_7)
            })),
        }
    }

    /// Elide from now on, whatever the cluster says (tests).
    #[cfg(test)]
    pub(crate) fn always() -> ElideGate {
        ElideGate {
            on: true,
            ask: None,
        }
    }

    fn allowed(&mut self) -> bool {
        if !self.on {
            if let Some(ask) = &self.ask {
                self.on = ask();
            }
        }
        self.on
    }
}

impl QlogWrite {
    /// Batch-resolve every cold `pid` referenced by `items` (missing from
    /// `self.pid_qid` and not created earlier in this group) in parallel across
    /// `queen-qlog-warm` threads, populating `self.pid_qid` AND warming both
    /// `Keyspace::Partitions` and `Counter::RetainedBytes` in the Phase 5 RAM
    /// cache before the serial routing loop runs.
    fn prewarm_qids(&mut self, items: &[GroupItem]) -> io::Result<()> {
        use crate::rsm::effect::Effect;
        if self.warm.batch_lookup.is_none() {
            return Ok(());
        }
        let mut created: Option<std::collections::HashSet<u64>> = None;
        let mut missing: Vec<(u64, bool)> = Vec::new();
        for it in items {
            let effects: &[Effect] = match &it.body {
                GroupBody::Entry { entry, .. } | GroupBody::Stored { entry, .. } => {
                    entry.effects.as_slice()
                }
                GroupBody::Raw { .. } => &[],
            };
            for eff in effects {
                match eff {
                    Effect::PartitionCreate { pid, .. } => {
                        created.get_or_insert_with(Default::default).insert(*pid);
                    }
                    Effect::ImportRows { rows } => {
                        for (pid, _) in imported_partitions(rows) {
                            created.get_or_insert_with(Default::default).insert(pid);
                        }
                    }
                    Effect::Append { pid, .. } => {
                        if !self.pid_qid.contains_key(pid)
                            && !created.as_ref().is_some_and(|c| c.contains(pid))
                        {
                            missing.push((*pid, true));
                        }
                    }
                    Effect::PartitionDelete { pid }
                    | Effect::CursorSet { pid, .. }
                    | Effect::CursorDelete { pid, .. }
                    | Effect::Watermark { pid, .. } => {
                        if !self.pid_qid.contains_key(pid)
                            && !created.as_ref().is_some_and(|c| c.contains(pid))
                        {
                            missing.push((*pid, false));
                        }
                    }
                    Effect::Noop
                    | Effect::QueueUpsert { .. }
                    | Effect::QueueDelete { .. }
                    | Effect::GroupUpsert { .. }
                    | Effect::GroupDelete { .. }
                    | Effect::DlqInsert { .. }
                    | Effect::DlqDelete { .. }
                    | Effect::KvPut { .. }
                    | Effect::KvDelete { .. }
                    | Effect::TimerUpsert { .. }
                    | Effect::TimerDelete { .. }
                    | Effect::TimerBackoff { .. }
                    | Effect::StreamsQueryUpsert { .. }
                    | Effect::StreamsStatePut { .. }
                    | Effect::StreamsStateDelete { .. }
                    | Effect::TraceAppend { .. }
                    | Effect::TraceExpire { .. }
                    | Effect::FlagSet { .. }
                    | Effect::QuotaSet { .. }
                    | Effect::EphemeralConfigSet { .. }
                    | Effect::EphemeralConfigDelete { .. }
                    | Effect::GarbageAdd { .. }
                    | Effect::DeleteChunk { .. }
                    | Effect::RequestIdsExpire { .. }
                    | Effect::ClusterVersionSet { .. }
                    | Effect::MembershipNote { .. }
                    | Effect::TenantPurge { .. }
                    | Effect::TraceRecord { .. }
                    | Effect::TraceTrim { .. }
                    | Effect::CountersRaise { .. }
                    | Effect::MoveUnindex { .. }
                    | Effect::MoveDrop { .. } => {}
                }
            }
        }
        if missing.is_empty() {
            return Ok(());
        }
        // Sort by pid for LMDB B-tree locality and deduplicate, keeping
        // `with_counters = true` if any effect on that pid is an `Append`.
        missing.sort_unstable_by_key(|&(pid, _)| pid);
        let mut write = 0usize;
        for read in 0..missing.len() {
            let (pid, wc) = missing[read];
            if write > 0 && missing[write - 1].0 == pid {
                missing[write - 1].1 |= wc;
            } else {
                missing[write] = (pid, wc);
                write += 1;
            }
        }
        missing.truncate(write);
        let Some(bl) = self.warm.batch_lookup.clone() else {
            return Ok(());
        };
        let partial = self.warm.is_partial.as_ref().is_none_or(|f| f());
        if partial && missing.len() >= 4 && self.warm.threads > 1 {
            if !self.warm.pool_tried {
                self.warm.pool_tried = true;
                match crate::rsm::apply::shard::Pool::named(self.warm.threads, "queen-qlog-warm") {
                    Ok(p) => self.warm.pool = Some(p),
                    Err(e) => tracing::warn!(
                        target: "rsm",
                        error = %e,
                        threads = self.warm.threads,
                        "qlog: could not spawn partition pre-warm threads",
                    ),
                }
            }
            if let Some(pool) = self.warm.pool.as_mut() {
                let workers = (pool.workers() + 1).min(missing.len().div_ceil(2));
                if workers > 1 {
                    let chunk_len = missing.len().div_ceil(workers);
                    let mut chunks: Vec<&[(u64, bool)]> = missing.chunks(chunk_len).collect();
                    let last = chunks.pop().unwrap_or(&[]);
                    let mut results: Vec<io::Result<Vec<(u64, Option<u64>)>>> =
                        (0..chunks.len()).map(|_| Ok(Vec::new())).collect();
                    let mut last_res: io::Result<Vec<(u64, Option<u64>)>> = Ok(Vec::new());
                    {
                        let mut jobs: Vec<_> = chunks
                            .into_iter()
                            .zip(results.iter_mut())
                            .map(|(ch, out)| {
                                let bl = bl.clone();
                                move || *out = bl(ch)
                            })
                            .collect();
                        let mut refs: Vec<&mut (dyn FnMut() + Send)> = jobs
                            .iter_mut()
                            .map(|j| j as &mut (dyn FnMut() + Send))
                            .collect();
                        pool.scope(&mut refs, &mut || last_res = bl(last));
                    }
                    for res in results.into_iter().chain(std::iter::once(last_res)) {
                        for (pid, qid) in res? {
                            if let Some(qid) = qid {
                                self.pid_qid.insert(pid, qid);
                            }
                        }
                    }
                    return Ok(());
                }
            }
        }
        for (pid, qid) in bl(&missing)? {
            if let Some(qid) = qid {
                self.pid_qid.insert(pid, qid);
            }
        }
        Ok(())
    }

    /// Write one group and fsync it, on one thread (tests; a replicator's
    /// syncer does the second half).
    #[cfg(test)]
    pub(crate) fn write_group(&mut self, items: &mut [GroupItem]) -> io::Result<()> {
        let t = self.write_group_nosync(items)?;
        self.set.syncer().sync(&t)
    }

    /// Write one group into the queue logs WITHOUT the fsync, and return what
    /// the fsync must cover. For each item, in order: its `Append` payload
    /// records into each payload's log, then one entry record (with `copies`,
    /// and the item's `seq` and `term`) into every log its effects touch, or
    /// into the system log ([`SYSTEM_QUEUE_ID`]) when it touches none (and
    /// always for a [`GroupBody::Raw`] record). One `write` per touched log;
    /// the logs of different LANES are written on parallel threads (a log is
    /// one lane of one queue, [`QLogSet::log_id_for`]). Nothing may be
    /// acknowledged before the returned ticket is fsynced; recovery keeps the
    /// complete, gapless prefix (every copy of an entry present), so a crash
    /// anywhere before that leaves nothing half-acknowledged. The caller may
    /// write the NEXT group while another thread fsyncs this one: each log still
    /// receives its records in `seq` order. On return every
    /// [`GroupBody::Entry`] holds its PAYLOAD-FREE decode.
    pub(crate) fn write_group_nosync(&mut self, items: &mut [GroupItem]) -> io::Result<SyncTicket> {
        use crate::rsm::effect::Effect;
        use crate::rsm::qlog::set::{route_log, route_queue_log};
        // Housekeeping on the single writer's thread: seal quiet files so
        // retention can reclaim them, remove per-queue logs left empty. A
        // failure here is logged, never the group's.
        if let Err(e) = self.set.maybe_idle_pass() {
            tracing::warn!(target: "rsm", error = %e, "qlog idle pass failed");
        }
        // Resolve cold `pid -> queue_id` routes and warm their Phase 5 cache
        // rows in parallel before the serial routing loop below.
        self.prewarm_qids(items)?;
        // The payload-free bytes of every entry — the entry records carry
        // these: encoded from the ORIGINAL entry (its payloads are still in
        // it), or as received (a follower's stored-form entry).
        let mut pf: Vec<Bytes> = Vec::with_capacity(items.len());
        for it in items.iter() {
            match &it.body {
                // Encoded once already (a raft leader's, shared with the wire).
                GroupBody::Entry { pf: Some(b), .. } => pf.push(b.clone()),
                GroupBody::Entry {
                    entry, pf: None, ..
                } => pf.push(Bytes::from(encode_entry_payload_free(entry).map_err(
                    |e| io::Error::other(format!("payload-free entry encode: {e:?}")),
                )?)),
                GroupBody::Stored { pf: b, .. } => pf.push(b.clone()),
                GroupBody::Raw { bytes, .. } => pf.push(Bytes::copy_from_slice(bytes)),
            }
        }
        // The node-local payload codec (qlog::codec): every `Append` blob of the
        // group's full entries, in effect order — already compressed (a raft
        // leader awaited it before proposing), started at propose, or
        // compressed now. `None` = store raw. A stored-form entry needs none.
        let mut zblobs: Vec<Option<Bytes>> = Vec::new();
        for it in items.iter_mut() {
            let GroupBody::Entry { entry, pre, z, .. } = &mut it.body else {
                continue;
            };
            let n = entry
                .effects
                .iter()
                .filter(|eff| matches!(eff, Effect::Append { .. }))
                .count();
            if let Some(z) = z.take().filter(|z| z.len() == n) {
                zblobs.extend(z.iter().cloned());
                continue;
            }
            let pre = std::mem::take(pre);
            if pre.len() == n {
                zblobs.extend(
                    pre.into_iter()
                        .map(|p| crate::rsm::qlog::codec::Pre::finish(p).map(Bytes::from)),
                );
            } else {
                let raws: Vec<&[u8]> = entry
                    .effects
                    .iter()
                    .filter_map(|eff| match eff {
                        Effect::Append { blob, .. } => Some(blob.as_slice()),
                        _ => None,
                    })
                    .collect();
                zblobs.extend(
                    crate::rsm::qlog::codec::compress_all(&raws)
                        .into_iter()
                        .map(|o| o.map(Bytes::from)),
                );
            }
        }
        let lanes = self.set.lanes();
        // The logs of different lanes are written in parallel. Shared logs:
        // each shard's log is a lane of its own (the lane key IS the log id),
        // so a group's shards are encoded, written and indexed at once instead
        // of one after the other on this thread; per-queue logs keep their
        // queue lanes.
        let shards = self.set.shards();
        let lane_for = |pid: u64| if shards > 0 { 0 } else { pid % lanes };
        let lane_key = |log: u64, lane: u64| if shards > 0 { log } else { lane };
        let mut zi = 0usize;
        let mut max_seq = 0u64;
        // Every log written, with its lane.
        let mut lane_of_log: HashMap<u64, u64> = HashMap::new();
        // The payload-free decodes of the group's planned entries, by item.
        let mut decoded: Vec<(usize, Arc<Entry>)> = Vec::new();
        // The records borrow `items` (hashes, blobs, stored payloads), `pf`
        // (entry bytes) and `zblobs`, so the writes are scoped to end BEFORE the
        // entries are rewritten below.
        {
            let q = &mut *self;
            let lookup = q.lookup.clone();
            let elide = q.elide.allowed();
            // The elided entry records' bytes, made after every record of the
            // group is placed (below), and borrowed by them: declared first.
            let mut elided: Vec<Vec<u8>> = Vec::new();
            let mut by_log: std::collections::BTreeMap<u64, Vec<WriteRecord<'_>>> =
                std::collections::BTreeMap::new();
            let mut touched: std::collections::BTreeSet<u64> = std::collections::BTreeSet::new();
            let mut msgs: Vec<(u64, WriteRecord<'_>)> = Vec::new();
            for (i, it) in items.iter().enumerate() {
                let seq = it.seq;
                max_seq = max_seq.max(seq);
                touched.clear();
                msgs.clear();
                let (effects, now_us, stored): (&[Effect], i64, Option<&[StoredPayload]>) =
                    match &it.body {
                        GroupBody::Entry { entry, .. } => {
                            (entry.effects.as_slice(), entry.now_us, None)
                        }
                        GroupBody::Stored {
                            entry, payloads, ..
                        } => (
                            entry.effects.as_slice(),
                            entry.now_us,
                            Some(payloads.as_slice()),
                        ),
                        GroupBody::Raw { now_us, .. } => (&[], *now_us, None),
                    };
                let mut unresolved = matches!(it.body, GroupBody::Raw { .. });
                let mut si = 0usize;
                for eff in effects {
                    match eff {
                        Effect::QueueUpsert { tenant, queue, .. }
                        | Effect::QueueDelete { tenant, queue }
                        | Effect::GroupUpsert { tenant, queue, .. }
                        | Effect::GroupDelete { tenant, queue, .. }
                        | Effect::DlqInsert { tenant, queue, .. }
                        | Effect::DlqDelete { tenant, queue, .. } => {
                            let log = route_queue_log(QLogSet::queue_id_of(tenant, queue), shards);
                            lane_of_log.insert(log, lane_key(log, 0));
                            touched.insert(log);
                        }
                        Effect::PartitionCreate {
                            pid, tenant, queue, ..
                        } => {
                            let qid = QLogSet::queue_id_of(tenant, queue);
                            q.pid_qid.insert(*pid, qid);
                            let lane = lane_for(*pid);
                            let log = route_log(qid, *pid, lanes, shards);
                            lane_of_log.insert(log, lane_key(log, lane));
                            touched.insert(log);
                        }
                        Effect::PartitionDelete { pid } => {
                            match resolve_qid(&mut q.pid_qid, &lookup, *pid)? {
                                Some(qid) => {
                                    let lane = lane_for(*pid);
                                    let log = route_log(qid, *pid, lanes, shards);
                                    lane_of_log.insert(log, lane_key(log, lane));
                                    touched.insert(log);
                                }
                                None => unresolved = true,
                            }
                            q.pid_qid.remove(pid);
                        }
                        // A move's import (`rsm/moving.rs`): a partition row it
                        // brings names its queue, as a create does, so the
                        // records after it are routed before it is applied.
                        Effect::ImportRows { rows } => {
                            for (pid, qid) in imported_partitions(rows) {
                                q.pid_qid.insert(pid, qid);
                                let lane = lane_for(pid);
                                let log = route_log(qid, pid, lanes, shards);
                                lane_of_log.insert(log, lane_key(log, lane));
                                touched.insert(log);
                            }
                        }
                        Effect::CursorSet { pid, .. }
                        | Effect::CursorDelete { pid, .. }
                        | Effect::Watermark { pid, .. } => {
                            match resolve_qid(&mut q.pid_qid, &lookup, *pid)? {
                                Some(qid) => {
                                    let lane = lane_for(*pid);
                                    let log = route_log(qid, *pid, lanes, shards);
                                    lane_of_log.insert(log, lane_key(log, lane));
                                    touched.insert(log);
                                }
                                None => unresolved = true,
                            }
                        }
                        Effect::Append {
                            pid,
                            base_offset,
                            count,
                            created_at_us,
                            hashes,
                            blob,
                            ..
                        } => {
                            let qid =
                                resolve_qid(&mut q.pid_qid, &lookup, *pid)?.ok_or_else(|| {
                                    io::Error::other(format!(
                                        "qlog route: no partition row for pid {pid}"
                                    ))
                                })?;
                            let lane = lane_for(*pid);
                            let log = route_log(qid, *pid, lanes, shards);
                            lane_of_log.insert(log, lane_key(log, lane));
                            touched.insert(log);
                            let (zstd, payload): (bool, &[u8]) = match stored {
                                Some(sp) => {
                                    let p = sp.get(si).ok_or_else(|| {
                                        io::Error::other(format!(
                                            "entry {seq}: fewer stored payloads than appends"
                                        ))
                                    })?;
                                    si += 1;
                                    (p.zstd, p.bytes.as_ref())
                                }
                                None => {
                                    let z = zblobs[zi].as_deref();
                                    zi += 1;
                                    match z {
                                        Some(z) => (true, z),
                                        None => (false, blob.as_slice()),
                                    }
                                }
                            };
                            let r = RecordInput {
                                seq,
                                pid: *pid,
                                base_offset: *base_offset,
                                count: *count,
                                created_at_us: *created_at_us,
                                txn: None,
                                hashes,
                                payload,
                            };
                            msgs.push((
                                log,
                                if zstd {
                                    WriteRecord::Zstd(r)
                                } else {
                                    WriteRecord::Msg(r)
                                },
                            ));
                        }
                        // Of no queue's log: an entry of nothing else goes to
                        // the system log. `GarbageAdd` names the partitions of
                        // a deleted queue, and leaves their routes until the
                        // next start: when Raft cuts it, an append to one may
                        // come before its creation is applied here.
                        Effect::GarbageAdd { .. }
                        | Effect::Noop
                        | Effect::KvPut { .. }
                        | Effect::KvDelete { .. }
                        | Effect::TimerUpsert { .. }
                        | Effect::TimerDelete { .. }
                        | Effect::TimerBackoff { .. }
                        | Effect::StreamsQueryUpsert { .. }
                        | Effect::StreamsStatePut { .. }
                        | Effect::StreamsStateDelete { .. }
                        | Effect::TraceAppend { .. }
                        | Effect::TraceExpire { .. }
                        | Effect::FlagSet { .. }
                        | Effect::QuotaSet { .. }
                        | Effect::EphemeralConfigSet { .. }
                        | Effect::EphemeralConfigDelete { .. }
                        | Effect::DeleteChunk { .. }
                        | Effect::RequestIdsExpire { .. }
                        | Effect::ClusterVersionSet { .. }
                        | Effect::MembershipNote { .. }
                        | Effect::TenantPurge { .. }
                        | Effect::TraceRecord { .. }
                        | Effect::TraceTrim { .. }
                        | Effect::CountersRaise { .. }
                        | Effect::MoveUnindex { .. }
                        | Effect::MoveDrop { .. } => {}
                    }
                }
                if let Some(sp) = stored {
                    if si != sp.len() {
                        return Err(io::Error::other(format!(
                            "entry {seq}: {} stored payloads for {si} appends",
                            sp.len()
                        )));
                    }
                }
                if touched.is_empty() || unresolved {
                    lane_of_log.insert(SYSTEM_QUEUE_ID, 0);
                    touched.insert(SYSTEM_QUEUE_ID);
                }
                let copies = touched.len() as u32;
                // Each log: this entry's payload records (effect order), then its
                // entry record — so an entry record found on disk implies every
                // payload record of that entry in the same log precedes it.
                for (log, r) in msgs.drain(..) {
                    by_log.entry(log).or_default().push(r);
                }
                // Stub layout: the whole record once, in the LOWEST touched log
                // (the system log when it is touched), a stub naming it in every
                // other. `copies` still counts every touched log.
                let home = touched.iter().next().copied();
                let digest = (q.layout == EntryLayout::Stub && copies > 1)
                    .then(|| crate::rsm::qlog::record::entry_digest(&pf[i]));
                for log in &touched {
                    let rec = match digest {
                        Some(digest) if Some(*log) != home => {
                            WriteRecord::EntryStub(EntryStubInput {
                                seq,
                                now_us,
                                copies,
                                term: it.term,
                                digest,
                                len: pf[i].len() as u32,
                            })
                        }
                        _ => WriteRecord::Entry(EntryInput {
                            seq,
                            now_us,
                            copies,
                            term: it.term,
                            entry: &pf[i],
                        }),
                    };
                    by_log.entry(*log).or_default().push(rec);
                }
            }
            // The hash lists each entry record need not carry: an `Append`
            // whose message record this log holds, in front of the entry
            // record, in this same write. Two passes so that every elided
            // byte string exists before a record borrows one.
            if elide {
                let mut patches: Vec<(u64, usize)> = Vec::new();
                for (log, records) in &by_log {
                    let mut held: std::collections::HashSet<(u64, u64)> =
                        std::collections::HashSet::new();
                    let mut held_seq = u64::MAX;
                    for (k, rec) in records.iter().enumerate() {
                        match rec {
                            WriteRecord::Msg(r) | WriteRecord::Zstd(r) => {
                                if r.seq != held_seq {
                                    held.clear();
                                    held_seq = r.seq;
                                }
                                held.insert((r.pid, r.base_offset));
                            }
                            WriteRecord::Entry(e) if e.seq == held_seq && !held.is_empty() => {
                                if let Some(b) =
                                    crate::rsm::qlog::entry_hashes::elide(e.entry, |pid, base| {
                                        held.contains(&(pid, base))
                                    })?
                                {
                                    elided.push(b);
                                    patches.push((*log, k));
                                }
                            }
                            _ => {}
                        }
                    }
                }
                for (n, (log, k)) in patches.into_iter().enumerate() {
                    let rec = &mut by_log.get_mut(&log).expect("a log of the group")[k];
                    if let WriteRecord::Entry(e) = *rec {
                        *rec = WriteRecord::EntryElided(EntryInput {
                            entry: &elided[n],
                            ..e
                        });
                    }
                }
            }
            // One write per touched log (page cache, no fsync yet), the lanes
            // in parallel. Every log written is marked dirty, so the fsync
            // covers a group of pops and acks exactly as it covers pushes.
            let mut per_lane: std::collections::BTreeMap<u64, Vec<(u64, &Vec<WriteRecord<'_>>)>> =
                std::collections::BTreeMap::new();
            for (log, records) in &by_log {
                per_lane
                    .entry(lane_of_log.get(log).copied().unwrap_or(0))
                    .or_default()
                    .push((*log, records));
            }
            let set = &q.set;
            let write_lane = |logs: &[(u64, &Vec<WriteRecord<'_>>)]| -> io::Result<()> {
                for (log, records) in logs {
                    set.write_mixed_shared(*log, records)?;
                }
                Ok(())
            };
            // Apply's payload-free form of every entry this node planned (see
            // below), decoded while the lanes write: it needs only `pf`.
            let items_ro: &[GroupItem] = items;
            let pf_ro: &[Bytes] = &pf;
            let decode = move || -> io::Result<Vec<(usize, Arc<Entry>)>> {
                let mut out = Vec::new();
                for (i, (it, bytes)) in items_ro.iter().zip(pf_ro.iter()).enumerate() {
                    if let GroupBody::Entry { .. } = &it.body {
                        out.push((
                            i,
                            Arc::new(decode_entry(bytes).map_err(|e| {
                                io::Error::other(format!("payload-free entry re-decode: {e:?}"))
                            })?),
                        ));
                    }
                }
                Ok(out)
            };
            type LaneJob<'j> =
                Box<dyn FnOnce() -> io::Result<Vec<(usize, Arc<Entry>)>> + Send + 'j>;
            let mut jobs: Vec<LaneJob<'_>> = Vec::with_capacity(per_lane.len() + 1);
            if items_ro
                .iter()
                .any(|it| matches!(it.body, GroupBody::Entry { .. }))
            {
                jobs.push(Box::new(decode));
            }
            for logs in per_lane.values() {
                let write_lane = &write_lane;
                jobs.push(Box::new(move || write_lane(logs).map(|()| Vec::new())));
            }
            // The first job runs here, the others on the writer's helper
            // threads (`qlog::pool`); all are done when this returns.
            let mut res: io::Result<()> = Ok(());
            for r in crate::rsm::qlog::pool::run_scoped(jobs) {
                match r {
                    Ok(Ok(d)) => decoded.extend(d),
                    Ok(Err(e)) => {
                        if res.is_ok() {
                            res = Err(e);
                        }
                    }
                    Err(_) => {
                        if res.is_ok() {
                            res = Err(io::Error::other("qlog lane writer panicked"));
                        }
                    }
                }
            }
            res?;
            let written: Vec<u64> = by_log.keys().copied().collect();
            q.set.note_written(written, max_seq);
            // `qlog.record_written` (and its raft-era twin `log.appended`): the
            // group is in the page cache, not fsynced, nothing answered. A kill
            // here keeps the page cache and the group replays; a power loss may
            // keep any subset — recovery keeps the complete gapless prefix.
            crate::rsm::faults::hit("qlog.record_written");
            crate::rsm::faults::hit("log.appended");
        }
        // Hand apply the PAYLOAD-FREE form — each `Append`'s `blob` is the
        // payload's 4-byte frame length — byte-identical to what a replay from the
        // queue logs hands it, so `RetainedBytes` (a REPLICATED counter) is
        // computed from the length on BOTH paths and the digest is replay-stable
        // (I2). Decoded above, alongside the writes. A stored-form entry already
        // is that form.
        for (i, e) in decoded {
            if let GroupBody::Entry { entry, .. } = &mut items[i].body {
                *entry = e;
            }
        }
        Ok(self.set.take_ticket())
    }
}

/// One entry of a queue-log write group — what the local writer and the
/// openraft log storage both hand [`QlogWrite::write_group_nosync`].
pub(crate) struct GroupItem {
    /// The record `seq`: the entry's index in the log.
    pub(crate) seq: u64,
    /// The Raft term (`0` on the local replicator), stored in each entry record.
    pub(crate) term: u64,
    pub(crate) body: GroupBody,
}

/// What a [`GroupItem`] carries.
pub(crate) enum GroupBody {
    /// An application entry: every `Append` payload goes to its queue's log
    /// and one payload-free entry record to every log its effects touch. After
    /// the write, `entry` is REPLACED by its payload-free decode — the exact
    /// form a replay hands apply (the I2 `RetainedBytes` rule).
    Entry {
        entry: Arc<crate::rsm::entry::Entry>,
        pre: Vec<crate::rsm::qlog::codec::Pre>,
        /// The stored form of every `Append` blob, in effect order, when it is
        /// already known (a raft leader awaited it before proposing, and sent
        /// the same bytes to its followers). `None` = use `pre`, or compress.
        z: Option<Arc<Vec<Option<Bytes>>>>,
        /// The entry's payload-free encoding when it is already made (a raft
        /// leader's entry: the wire needs the same bytes, so they are encoded
        /// once). `None` = encode it here.
        pf: Option<Bytes>,
    },
    /// An application entry as a follower received it: the PAYLOAD-FREE entry
    /// and its encoding (the entry record), plus every `Append` payload
    /// exactly as the leader stored it. Written as is: no encode, no codec.
    Stored {
        entry: Arc<crate::rsm::entry::Entry>,
        pf: Bytes,
        payloads: Arc<Vec<StoredPayload>>,
    },
    /// A consensus-internal record (an openraft blank or membership entry):
    /// its bytes are written verbatim as one entry record in the system log.
    Raw { now_us: i64, bytes: Vec<u8> },
}

struct Writer {
    /// The group just written goes to the syncer, which fsyncs it and only then
    /// acknowledges it.
    sync_tx: SyncSender<SyncJob>,
    shared: Arc<Shared>,
    role_tx: watch::Sender<Role>,
    /// PERF-K trace: when the previous group finished, for the inter-group gap.
    last_group_at: Option<Instant>,
    qlog: QlogWrite,
    /// The index the next entry gets. The writer ASSIGNS indexes itself:
    /// monotone, gapless, starting right after the recovered prefix (`open`).
    next_index: u64,
}

impl Writer {
    fn run(mut self, rx: StdReceiver<Pending>) {
        while let Ok(first) = rx.recv() {
            let mut bytes = first.size + ENTRY_OVERHEAD;
            let mut pending = vec![first];
            let mut closed = false;
            while pending.len() < GROUP_COMMIT_MAX && bytes < GROUP_COMMIT_BYTES {
                match rx.try_recv() {
                    Ok(p) => {
                        bytes += p.size + ENTRY_OVERHEAD;
                        pending.push(p);
                    }
                    Err(TryRecvError::Empty) => break,
                    Err(TryRecvError::Disconnected) => {
                        closed = true;
                        break;
                    }
                }
            }
            if !self.commit(pending) {
                return; // poisoned: the node stops here
            }
            if closed {
                break;
            }
        }
    }

    /// One group: assign the indexes, write every entry (and every `Append`'s
    /// payload) into the queue logs ([`Writer::write_qlog_group`]), then hand
    /// the unfsynced group to the syncer, which flushes and acknowledges it.
    /// Returns false when the log or the syncer failed and the node must stop.
    fn commit(&mut self, mut pending: Vec<Pending>) -> bool {
        // PERF-1/PERF-G: group size and the writer-pickup leg, before any write.
        if crate::rsm::timing::enabled() {
            let tm = crate::rsm::timing::metrics();
            let group_bytes: u64 = pending.iter().map(|p| p.size as u64).sum();
            tm.group_entries.record(pending.len() as u64);
            tm.group_bytes.record(group_bytes);
            // proposed → the writer dequeued this group and is about to write it
            // (the wait behind the previous group). ≈ proposed → fsync start.
            for p in &pending {
                if let Some(at) = p.proposed_at {
                    tm.writer_pickup.record_dur(at.elapsed());
                }
            }
        }

        // PERF-K: one GROUPTRACE line per group's write, gated on
        // QUEEN_RAFT_CYCLE_TRACE (the syncer writes the fsync's).
        let started = crate::rsm::timing::cycle_trace_enabled().then(Instant::now);
        let first_index = self.next_index;
        let ticket = match self.write_qlog_group(&mut pending, first_index) {
            Ok(t) => t,
            Err(e) => {
                self.fail(&format!("local qlog write failed: {e}"), pending);
                return false;
            }
        };
        // Indexes are consumed only once the group is written: a failed write
        // poisoned the node above, so no index is ever handed out twice.
        self.next_index = first_index + pending.len() as u64;
        if let Some(started) = started {
            let now = Instant::now();
            let gap = self
                .last_group_at
                .map(|t| now.saturating_duration_since(t).as_micros() as u64)
                .unwrap_or(0);
            self.last_group_at = Some(now);
            crate::rsm::timing::cycle_trace_line(format!(
                "GROUPTRACE t={} entries={} bytes={} write_us={} gap_us={}",
                crate::rsm::timing::trace_now_us(),
                pending.len(),
                pending.iter().map(|p| p.size as u64).sum::<u64>(),
                started.elapsed().as_micros() as u64,
                gap,
            ));
        }
        let (log_files, log_bytes) = self.qlog.set.totals();
        let job = SyncJob {
            pending,
            first_index,
            ticket,
            log_files,
            log_bytes,
        };
        if self.sync_tx.send(job).is_err() {
            // The syncer stopped (a fsync or apply failure it already poisoned
            // on). Stop the writer too.
            self.poison("log syncer gone");
            return false;
        }
        true
    }

    /// Write EVERY entry of this group into the queue logs, and return what the
    /// fsync must cover.
    ///
    /// # Layout
    ///
    /// For each entry, in index order, its `seq` is its ENTRY INDEX
    /// (`first_index + position`). Every queue log the entry's effects touch
    /// gets, in one `write` per log for the whole group: the entry's `Append`
    /// payload records for that queue (message records, indexed for pop/dedup,
    /// by offset), then ONE payload-free ENTRY record (`REC_ENTRY`) carrying the
    /// exact `encode_entry_payload_free` bytes and `copies` = the number of logs
    /// that get this same record. An entry that touches no queue — or one of
    /// whose pid-scoped effects names a partition that cannot be resolved (a
    /// deleted one) — also (or only) goes to the system log
    /// ([`SYSTEM_QUEUE_ID`]). Queue of an effect:
    ///
    /// - by name: `QueueUpsert`, `QueueDelete`, `GroupUpsert`, `GroupDelete`,
    ///   `PartitionCreate`, `DlqInsert`, `DlqDelete`;
    /// - by pid (the `pid -> queue_id` map, filled on a miss from the committed
    ///   catalog): `Append` (a miss is fatal: the payload must land in its
    ///   queue), `CursorSet`, `CursorDelete`, `Watermark`, `PartitionDelete`;
    /// - none (system log): everything else — `Noop`, `RequestIdsExpire`, KV,
    ///   timers, streams, traces, flags, quotas, ephemeral config, garbage
    ///   bookkeeping, cluster version, membership notes.
    ///
    /// # Ordering (the invariant)
    ///
    /// Every record of the group is written first, then ONE `sync` fsyncs every
    /// touched log (THE barrier, the syncer's), and only then does the group
    /// reach apply and is it answered. So every answered entry — push, pop
    /// lease, ack, create — is durable in the queue logs, and:
    ///
    /// - a crash before the sync (`qlog.record_written` / `log.appended`) or
    ///   during it leaves the group partially on disk: some logs may hold an
    ///   entry's record and others not, and a later entry may survive an
    ///   earlier one. Nothing of the group was answered. Recovery
    ///   ([`QLogSet::scan_entries`]) keeps only the gapless prefix of COMPLETE
    ///   entries (all `copies` found) and truncates the rest
    ///   ([`QLogSet::truncate_from`]) before the seqs are reused — and an entry
    ///   whose record is present in every touched log has all its payloads too
    ///   (a log's records before its entry record precede it in the file, and a
    ///   torn tail is only ever cut as a suffix);
    /// - a crash after the sync (`qlog.record_fsynced` / `log.flushed`) leaves
    ///   the whole group durable: it replays on restart, exactly once (I4).
    ///
    /// Each `p.entry` is then replaced by its payload-free decode, so apply sees
    /// LIVE exactly the form a replay hands it (the I2 `RetainedBytes` rule).
    fn write_qlog_group(
        &mut self,
        pending: &mut [Pending],
        first_index: u64,
    ) -> io::Result<SyncTicket> {
        // The shared group write, with the index the writer assigns and term 0
        // (the local replicator has no terms).
        let mut items: Vec<GroupItem> = pending
            .iter_mut()
            .enumerate()
            .map(|(i, p)| GroupItem {
                seq: first_index + i as u64,
                term: 0,
                body: GroupBody::Entry {
                    entry: p.entry.clone(),
                    pre: std::mem::take(&mut p.pre),
                    z: None,
                    pf: None,
                },
            })
            .collect();
        let ticket = self.qlog.write_group_nosync(&mut items)?;
        for (p, it) in pending.iter_mut().zip(items) {
            if let GroupBody::Entry { entry, .. } = it.body {
                p.entry = entry;
            }
        }
        Ok(ticket)
    }

    /// The log write itself failed: drop the pending waiters (their proposes
    /// see a closed channel → `Fatal`) and stop.
    fn fail(&self, why: &str, pending: Vec<Pending>) {
        drop(pending); // dropping each `done` closes its oneshot
        self.poison(why);
    }

    fn poison(&self, why: &str) {
        self.shared.poison(why);
        let _ = self.role_tx.send(Role::Stopped);
    }
}

/// `pid -> queue_id` for the writer's routing: the map, else the committed
/// partition catalog (a partition created before the last restart), memoized.
/// `None` when neither knows the pid (a partition already deleted).
pub(crate) fn resolve_qid(
    map: &mut HashMap<u64, u64>,
    lookup: &PartitionLookup,
    pid: u64,
) -> io::Result<Option<u64>> {
    if let Some(qid) = map.get(&pid) {
        return Ok(Some(*qid));
    }
    match lookup(pid)? {
        Some(qid) => {
            map.insert(pid, qid);
            Ok(Some(qid))
        }
        None => Ok(None),
    }
}

/// The syncer's hand-off to apply.
/// The group is now durable in the log (its fsync returned); price the commit
/// leg, publish the log tip, then register each waiter and hand its entry to
/// apply IN INDEX ORDER (I4). Returns false when the apply thread is gone, so
/// the caller poisons and stops.
fn handoff_group(
    shared: &Arc<Shared>,
    apply_tx: &SyncSender<Committed>,
    pending: Vec<Pending>,
    first_index: u64,
    log_files: u64,
    log_bytes: u64,
) -> bool {
    // The group is fsynced (committed); price the proposed → committed leg
    // (gated: `proposed_at` is `None` and the clock read skipped when off).
    if crate::rsm::timing::enabled() {
        let tm = crate::rsm::timing::metrics();
        for p in &pending {
            if let Some(at) = p.proposed_at {
                tm.proposed_to_committed.record_dur(at.elapsed());
            }
        }
    }
    let last_index = first_index + pending.len() as u64 - 1;
    shared.last_log_index.store(last_index, Ordering::Release);
    shared.log_files.store(log_files, Ordering::Release);
    shared.log_bytes.store(log_bytes, Ordering::Release);

    // §13.5 `commit.before_apply`: the group is committed by quorum (a single
    // voter here) and durable in the log, and not one entry of it has been
    // applied. A crash here loses nothing: apply replays the whole group from
    // the log on restart, exactly once (I4, I13).
    crate::rsm::faults::hit("commit.before_apply");

    let mut index = first_index;
    for p in pending {
        // Register BEFORE the send, so `Notify::applied(index)` — which can
        // only fire after apply consumes this `Committed` — always finds the
        // waiter.
        shared
            .waiters
            .lock()
            .expect("waiters")
            .insert(index, p.done);
        let committed = Committed {
            index,
            term: LOG_TERM,
            // The payload-free replacement, or a decoded entry: shared, as is.
            entry: p.entry,
        };
        // PERF-1: mark the channel depth so the apply thread can read it.
        crate::rsm::timing::apply_channel_send();
        if apply_tx.send(committed).is_err() {
            // The apply thread is gone (it refused an entry and stopped, §12.1
            // Fatal). The waiter we just registered will never resolve; drop it
            // so the propose sees a closed channel.
            shared.waiters.lock().expect("waiters").remove(&index);
            return false;
        }
        index += 1;
    }
    true
}

/// The fsync half of the write/fsync pipeline (PERF-G). It owns the
/// apply-channel sender: the writer hands it a written-but-unfsynced group per
/// index-ordered [`SyncJob`], and it flushes each group and only then
/// acknowledges its entries — so an entry is answered only after a fsync that
/// covered its bytes (I4), while the writer forms and writes the NEXT group
/// during this fsync.
struct Syncer {
    logs: QLogSyncer,
    apply_tx: SyncSender<Committed>,
    shared: Arc<Shared>,
    role_tx: watch::Sender<Role>,
}

impl Syncer {
    fn run(self, rx: StdReceiver<SyncJob>) {
        let trace = crate::rsm::timing::cycle_trace_enabled();
        let mut last_group_at: Option<Instant> = None;
        // Iterates until the writer drops the job sender (a clean shutdown) or
        // this thread poisons.
        for job in rx {
            let SyncJob {
                pending,
                first_index,
                ticket,
                log_files,
                log_bytes,
            } = job;
            let (group_len, group_bytes_t) = if trace {
                (
                    pending.len(),
                    pending.iter().map(|p| p.size as u64).sum::<u64>(),
                )
            } else {
                (0, 0)
            };
            let fsync_started = trace.then(Instant::now);
            // THE BARRIER of this group — every log its write touched — while
            // the writer writes the next group.
            let s0 = crate::rsm::timing::stamp();
            if let Err(e) = self.logs.sync(&ticket) {
                // The group is NOT durable. Drop its waiters (their proposes see
                // a closed channel → Fatal) and stop the node — the same
                // disposition the writer's `fail` takes on a write error.
                drop(pending);
                self.poison(&format!("local qlog fsync failed: {e}"));
                return;
            }
            if let Some(s0) = s0 {
                crate::rsm::timing::metrics()
                    .log_fsync
                    .record_dur(s0.elapsed());
            }
            // The group is durable in the queue logs and not yet applied; it
            // WILL replay on restart.
            crate::rsm::faults::hit("qlog.record_fsynced");
            crate::rsm::faults::hit("log.flushed");
            if let Some(started) = fsync_started {
                let now = Instant::now();
                let gap = last_group_at
                    .map(|t| now.saturating_duration_since(t).as_micros() as u64)
                    .unwrap_or(0);
                last_group_at = Some(now);
                crate::rsm::timing::cycle_trace_line(format!(
                    "GROUPTRACE t={} entries={} bytes={} fsync_us={} gap_us={}",
                    crate::rsm::timing::trace_now_us(),
                    group_len,
                    group_bytes_t,
                    started.elapsed().as_micros() as u64,
                    gap,
                ));
            }
            if !handoff_group(
                &self.shared,
                &self.apply_tx,
                pending,
                first_index,
                log_files,
                log_bytes,
            ) {
                self.poison("apply thread gone");
                return;
            }
        }
    }

    fn poison(&self, why: &str) {
        self.shared.poison(why);
        let _ = self.role_tx.send(Role::Stopped);
    }
}

// ---------------------------------------------------------------------------
// The replicator
// ---------------------------------------------------------------------------

/// How to open a [`LocalReplicator`] (and the openraft one): the data
/// directory, the queue logs' options, and the apply-thread cadences. Resolved
/// at boot (WP-1.7).
pub struct OpenConfig {
    pub node_id: NodeId,
    /// Holds `store/`, `qlog/`, `local.db`, `traces/` and, on openraft,
    /// `raft/`.
    pub data_dir: PathBuf,
    pub qopts: QLogOptions,
    pub apply_cfg: ApplyConfig,
    /// Capacity of the bounded channel to the apply thread.
    pub apply_channel_capacity: usize,
    /// How long `open` waits for apply to replay the log after the store's
    /// durable index (§11.5). Boot only.
    pub replay_deadline: Duration,
}

impl OpenConfig {
    pub fn new(node_id: NodeId, data_dir: PathBuf) -> OpenConfig {
        OpenConfig {
            node_id,
            data_dir,
            qopts: QLogOptions::from_env(),
            apply_cfg: ApplyConfig::from_env(),
            apply_channel_capacity: DEFAULT_APPLY_CHANNEL,
            replay_deadline: Duration::from_secs(120),
        }
    }
}

struct LocalTeardown {
    /// Kept `Some` until [`LocalReplicator::stop_and_flush`] or `Drop`.
    writer_join: Option<JoinHandle<()>>,
    /// Joined between the writer and the apply thread at shutdown.
    syncer_join: Option<JoinHandle<()>>,
    apply_join: Option<JoinHandle<apply::Result<ApplyStats>>>,
}

/// A single-node replicator over a local log and the WP-1.4 apply thread.
pub struct LocalReplicator<S: Store> {
    shared: Arc<Shared>,
    role_rx: watch::Receiver<Role>,
    /// Proposals and durable-point notices to the writer. Unbounded, so
    /// `propose` never blocks a tokio worker. Taken on shutdown.
    cmd_tx: Mutex<Option<StdSender<Pending>>>,
    /// Thread handles drained once on [`LocalReplicator::stop_and_flush`] or
    /// `Drop`.
    teardown: Mutex<LocalTeardown>,
    store: Arc<S>,
    /// Reads the SAME live logs the writer appends to: the facade's pop
    /// payloads, the planner's dedup.
    qlog_reader: QLogReader,
    /// The log's last index when it was opened ([`Replicator::log_end`]).
    opened_at: u64,
}

impl<S: Store + 'static> LocalReplicator<S> {
    /// Open the replicator over `store` (recovered by the apply thread) and the
    /// queue logs under `cfg.data_dir`. Replays every entry after the store's
    /// durable index into apply (§11.5), waits for apply to catch up, then
    /// begins accepting proposals. A boot call: it does blocking I/O and must
    /// not run on a tokio worker.
    ///
    /// The replay reads the queue logs' entry records
    /// ([`QLogSet::scan_entries`]: merged across every log, deduped, gapless,
    /// complete entries only). Everything at or above where it stops is the
    /// unacknowledged tail of a group whose fsyncs did not all land and is
    /// truncated; the writer then assigns indexes from right after the
    /// replayed prefix.
    pub fn open(
        store: Arc<S>,
        cfg: OpenConfig,
        waker: Arc<dyn Waker>,
        clock: Arc<dyn apply::Clock>,
    ) -> io::Result<LocalReplicator<S>> {
        Self::open_with_entry_layout(store, cfg, waker, clock, EntryLayout::from_env())
    }

    /// [`LocalReplicator::open`] with the queue-log entry layout given instead
    /// of read from `QUEEN_QLOG_ENTRY_LAYOUT` (tests pin it).
    pub(crate) fn open_with_entry_layout(
        store: Arc<S>,
        cfg: OpenConfig,
        waker: Arc<dyn Waker>,
        clock: Arc<dyn apply::Clock>,
        layout: EntryLayout,
    ) -> io::Result<LocalReplicator<S>> {
        // 1. Where the store reopened (§11.5 step 2). The apply thread reads
        //    the same values inside its own recovery; reading them here too is
        //    a read transaction, no conflict.
        let (store_applied, store_term, store_durable, qlog_durable_index, cluster_version) = store
            .read(|r| {
                Ok((
                    r.applied_index()?,
                    r.applied_term()?,
                    r.durable_index()?,
                    r.meta_u64(crate::rsm::store::meta::QLOG_DURABLE_INDEX)?
                        .unwrap_or(0),
                    r.cluster_version()?,
                ))
            })
            .map_err(|e| io::Error::other(format!("read store recovery point: {e}")))?;
        // D20: a downgrade below what this node's log already holds.
        super::check_cluster_version(
            cfg.node_id,
            cluster_version,
            crate::rsm::effect::SUPPORTED_KINDS_VERSION,
        )?;

        super::refuse_old_storage(&cfg.data_dir, store_durable)?;

        // 2. The queue logs, opened HERE, on the boot thread: the write side
        //    goes to the writer below, and the facade and the planner read the
        //    same live logs through the reader.
        let mut set = QLogSet::new(cfg.data_dir.join("qlog"), cfg.qopts);
        let qlog_tail = set.reopen_all_guarded(qlog_durable_index)?;
        set.check_tails(|log| {
            store
                .read(|r| r.meta_u64(&crate::rsm::store::meta::qlog_tail_key(log)))
                .map_err(|e| io::Error::other(format!("read qlog tail of q{log}: {e}")))
        })?;
        let qlog_tails = set.track_tails();
        // Every reopened record is fsync'd now, so the durable point may count
        // it (`QlogTails::wait_synced`) — before the replay below feeds apply,
        // whose durable points wait on it; the recovery cut lowers it again if
        // it drops a tail.
        set.sync_all_open(qlog_tail.max(store_applied))?;
        // NA-QLOG-I1: the reopened durable tail must be AHEAD of or EQUAL to
        // what the store recorded as qlog-durable, never behind. Behind means a
        // committed record is missing from the SOLE payload store — silent data
        // loss — so refuse to start. (Ahead is benign: an un-fsync'd SIGKILL
        // tail, or records of entries the replay below applies.)
        if qlog_tail < qlog_durable_index {
            return Err(io::Error::other(format!(
                "qlog durable tail seq {qlog_tail} is BEHIND the store's recorded \
                 qlog-durable index {qlog_durable_index}: a committed record is missing \
                 from the qlog (NA-QLOG-I1)"
            )));
        }
        tracing::info!(
            target: "rsm",
            qlog_tail,
            qlog_durable_index,
            "rsm qlog recovery reconciled (tail ≥ store's qlog-durable index)",
        );
        let qlog_reader = set.reader();
        // The `txns` rows' hash lists the checkpoint left in the queue logs:
        // back before the replay below or any read.
        crate::rsm::txns_refill::refill(&*store, &qlog_reader)?;
        crate::rsm::txns_refill::spawn_index_check(qlog_reader.clone());
        crate::rsm::txns_refill::spawn_hashside_builder(&qlog_reader);
        // On-demand `pid -> queue_id` for a map miss: only a partition created
        // before the last restart (its create is gone from the replay window but
        // its row is committed) can miss, so this committed-catalog read always
        // finds it.
        let store_for_lookup = store.clone();
        let lookup: PartitionLookup = Arc::new(move |pid| {
            store_for_lookup
                .read(|r| {
                    Ok(r.partition(pid)?
                        .map(|p| QLogSet::queue_id_of(&p.tenant, &p.queue)))
                })
                .map_err(|e| {
                    io::Error::other(format!("qlog route: partition read for pid {pid}: {e}"))
                })
        });
        // The recovery floor: the store durably holds everything through its
        // durable index, so no queue-log file wholly at or below it is needed
        // for replay. Raised at each durable point by `ReplNotify::durable`.
        set.set_recovery_floor(store_durable);
        // Seeded during replay (below) from the replay window's Create/Delete.
        let mut seed_pid_qid: HashMap<u64, u64> = HashMap::new();

        let (log_files0, log_bytes0) = set.totals();
        let shared = Arc::new(Shared {
            node_id: cfg.node_id,
            applied_index: AtomicU64::new(store_applied),
            applied_term: AtomicU64::new(store_term),
            durable_index: AtomicU64::new(store_durable),
            // The tip is known only after the replay below.
            last_log_index: AtomicU64::new(store_applied.max(store_durable)),
            proposals: AtomicU64::new(0),
            log_files: AtomicU64::new(log_files0),
            log_bytes: AtomicU64::new(log_bytes0),
            poisoned: Mutex::new(None),
            waiters: Mutex::new(HashMap::new()),
            applied_notify: Arc::new(ApplyWake::new()),
        });

        // 3. Always leader, term 1, until it stops.
        let (role_tx, role_rx) = watch::channel(Role::Leader { term: LOG_TERM });

        // 4. The apply thread, with our notifier.
        let (apply_tx, apply_rx) = apply::channel(cfg.apply_channel_capacity);
        let (cmd_tx, cmd_rx) = std::sync::mpsc::channel::<Pending>();
        let notify: Arc<dyn Notify> = Arc::new(ReplNotify {
            shared: shared.clone(),
            waker,
            qlog_floor: set.recovery_floor_handle(),
        });
        let qlog_warm_threads = cfg.apply_cfg.apply_warm_threads;
        let apply_join = apply::spawn(
            store.clone(),
            cfg.data_dir,
            cfg.apply_cfg,
            notify,
            clock,
            apply_rx,
            Some(qlog_tails),
        )
        .map_err(|e| io::Error::other(format!("start the apply thread: {e}")))?;

        // 5. Replay: every entry after the store's durable index, in order.
        //    Apply skips whatever the store already holds (idempotence,
        //    §11.5). Sends block only if apply is momentarily behind, which is
        //    fine on this boot thread. Answers the last index replayed (the
        //    log's tip), which the writer continues from.
        let mut replayed = 0u64;
        let replay: io::Result<u64> = (|| {
            // Every entry record from there on, merged across the logs,
            // deduped, gapless and complete.
            let scan = set.scan_entries(store_durable + 1, &mut |rec| {
                let index = rec.seq;
                let entry = Arc::new(decode_replayed(index, &rec.entry)?);
                // Seed the writer's `pid -> queue_id` map from the replay window:
                // these creates are above the committed catalog the writer's
                // on-demand lookup reads.
                seed_pid_qid_from(&mut seed_pid_qid, &entry);
                apply_tx
                    .send(Committed {
                        index,
                        term: LOG_TERM,
                        entry,
                    })
                    .map_err(|_| io::Error::other("replay: apply thread exited"))?;
                replayed += 1;
                Ok(())
            })?;
            // Everything at or above the cut is an unacknowledged tail (a group
            // whose fsyncs did not all land): drop it, durably, before the
            // writer hands those seqs to new entries. The tail may sit in a
            // SEALED file: while the syncer fsynced a group, the writer's next
            // group can roll a log (the roll fsyncs and seals the file holding
            // that group's records), and another lane's log may not have been
            // fsynced yet — so the cut goes across sealed files.
            let cut = scan.next_seq;
            let dropped = set.truncate_from_across(cut)?;
            if scan.stopped.is_some() || dropped > 0 {
                tracing::warn!(
                    target: "rsm",
                    cut,
                    discarded_entries = scan.discarded,
                    max_seq_found = scan.max_seq_found,
                    dropped_bytes = dropped,
                    why = scan.stopped.as_deref().unwrap_or("stale records above the cut"),
                    "rsm qlog recovery: dropped an unacknowledged tail",
                );
            }
            let tip = cut - 1;
            if store_applied > tip {
                // The store holds an entry the WAL cannot replay: every applied
                // entry was fsync'd in the queue logs before apply saw it, so
                // this is a swapped or damaged directory. Refuse (§0.3).
                return Err(io::Error::other(format!(
                    "store applied index {store_applied} is ahead of the queue logs' \
                     recoverable tip {tip}"
                )));
            }
            Ok(tip)
        })();
        let last_index = match replay {
            Ok(n) => n,
            Err(e) => {
                // Tear the apply thread down before returning, so the store's
                // env can be reopened.
                drop(apply_tx);
                let _ = apply_join.join();
                return Err(e);
            }
        };
        shared.last_log_index.store(last_index, Ordering::Release);

        // 6. Wait for apply to reach the log's end. Past this the node may
        //    serve local stale reads (§11.5 step 6).
        if let Err(e) = wait_until_applied(&shared, last_index, cfg.replay_deadline, &apply_join) {
            drop(apply_tx);
            let _ = apply_join.join();
            return Err(e);
        }

        // The writer's side: the logs opened above, the routes of the replay
        // window just read, and the catalog lookup for the older ones.
        let logs = set.syncer();
        let qlog = QlogWrite {
            set,
            pid_qid: seed_pid_qid,
            lookup,
            layout,
            elide: {
                let store = store.clone();
                ElideGate::from_cluster(move || {
                    store
                        .read(|r| r.cluster_version())
                        .unwrap_or(crate::rsm::effect::BASELINE_KINDS_VERSION)
                })
            },
            warm: QlogWarm::from_store(store.clone(), qlog_warm_threads),
        };

        tracing::info!(
            target: "rsm",
            node = cfg.node_id,
            last_index,
            store_applied,
            store_durable,
            replayed,
            "local replicator open",
        );

        // 7. Start the writer, which owns the log and accepts proposals from
        //    here on, and the syncer, which owns `apply_tx`. The shutdown chain
        //    is `cmd_tx` → writer drops the job sender → syncer drains and drops
        //    `apply_tx` → apply thread closes (WP-1.11 F-2 order kept).
        let (sync_tx, sync_rx) = std::sync::mpsc::sync_channel::<SyncJob>(WRITER_PIPELINE_DEPTH);
        let syncer = Syncer {
            logs,
            apply_tx,
            shared: shared.clone(),
            role_tx: role_tx.clone(),
        };
        let syncer_join = std::thread::Builder::new()
            .name("queen-rsm-sync".into())
            .spawn(move || syncer.run(sync_rx))
            .map_err(|e| io::Error::other(format!("spawn the log syncer: {e}")))?;
        let writer = Writer {
            sync_tx,
            shared: shared.clone(),
            role_tx,
            last_group_at: None,
            qlog,
            next_index: last_index + 1,
        };
        let writer_join = std::thread::Builder::new()
            .name("queen-rsm-log".into())
            .spawn(move || writer.run(cmd_rx))
            .map_err(|e| io::Error::other(format!("spawn the log writer: {e}")))?;

        Ok(LocalReplicator {
            shared,
            role_rx,
            cmd_tx: Mutex::new(Some(cmd_tx)),
            teardown: Mutex::new(LocalTeardown {
                writer_join: Some(writer_join),
                syncer_join: Some(syncer_join),
                apply_join: Some(apply_join),
            }),
            store,
            qlog_reader,
            opened_at: last_index,
        })
    }

    /// The node id.
    pub fn node_id(&self) -> NodeId {
        self.shared.node_id
    }

    /// The per-queue-log reader for pop payloads and the `DEDUP_INDEX=segment`
    /// dedup authority. Cloneable and `Send + Sync`; the facade clones one per
    /// blocking-pool read and hands one to the batcher for the planner.
    pub fn qlog_reader(&self) -> QLogReader {
        self.qlog_reader.clone()
    }

    /// The last index the log holds (fsynced).
    pub fn last_log_index(&self) -> u64 {
        self.shared.last_log_index.load(Ordering::Acquire)
    }

    /// The last index a durable point covered.
    pub fn durable_index(&self) -> u64 {
        self.shared.durable_index.load(Ordering::Acquire)
    }

    /// Stop the node: drain and join the writer, then the apply thread. Returns
    /// the apply thread's stats and the store handle, whose only remaining
    /// reference this is — the caller may `Arc::try_unwrap` it to close the
    /// engine (heed needs an explicit close to reopen in one process).
    pub fn shutdown(self) -> io::Result<(ApplyStats, Arc<S>)> {
        let stats = self.stop_and_flush()?;
        Ok((stats, self.store.clone()))
    }
}

impl<S: Store> LocalReplicator<S> {
    /// Drain and join the writer, syncer, and apply threads so the final store
    /// checkpoint lands durably on disk. Idempotent and callable via `&self`
    /// (for SIGTERM shutdown even if background tasks still hold an `Arc`).
    pub fn stop_and_flush(&self) -> io::Result<ApplyStats> {
        let mut td = self.teardown.lock().unwrap_or_else(|p| p.into_inner());
        // Dropping the command sender closes the writer's input; it finishes
        // its current group and returns, dropping the job sender.
        self.cmd_tx.lock().unwrap_or_else(|p| p.into_inner()).take();
        if let Some(j) = td.writer_join.take() {
            j.join()
                .map_err(|_| io::Error::other("log writer thread panicked"))?;
        }
        // The writer has returned and dropped the job sender; the syncer now
        // drains its remaining groups and drops `apply_tx`, closing the apply
        // channel. Join it before the apply thread (PERF-G).
        if let Some(j) = td.syncer_join.take() {
            j.join()
                .map_err(|_| io::Error::other("log syncer thread panicked"))?;
        }
        match td.apply_join.take() {
            Some(j) => match j.join() {
                Ok(Ok(stats)) => Ok(stats),
                Ok(Err(e)) => Err(io::Error::other(format!("apply thread: {e}"))),
                Err(_) => Err(io::Error::other("apply thread panicked")),
            },
            None => Ok(ApplyStats::default()),
        }
    }
}

impl<S: Store> Drop for LocalReplicator<S> {
    fn drop(&mut self) {
        let _ = self.stop_and_flush();
    }
}

/// Decode one replayed entry record.
pub(crate) fn decode_replayed(index: u64, body: &[u8]) -> io::Result<Entry> {
    decode_entry(body).map_err(|e| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("replay: entry {index} does not decode: {e:?}"),
        )
    })
}

/// The partitions a move's import brings, each with its queue log's id.
pub(crate) fn imported_partitions(rows: &[crate::rsm::effect::ImportedRow]) -> Vec<(u64, u64)> {
    let slot = crate::rsm::store::Keyspace::Partitions.slot() as u8;
    rows.iter()
        .filter(|r| r.ks == slot)
        .filter_map(|r| {
            let pid = crate::rsm::store::keys::pid_of(&r.key)?;
            let row = crate::rsm::store::rows::partition_decode(r.value.as_deref()?).ok()?;
            Some((pid, QLogSet::queue_id_of(&row.tenant, &row.queue)))
        })
        .collect()
}

/// Seed the writer's `pid -> queue_id` map from a replayed entry, as
/// [`QlogWrite::write_group_nosync`] kept it when it was written: partitions
/// created above the store's durable point are not in the committed catalog
/// the writer's on-demand lookup reads, so without this the first live append
/// to one after boot could not be routed.
pub(crate) fn seed_pid_qid_from(map: &mut HashMap<u64, u64>, entry: &Entry) {
    use crate::rsm::effect::Effect;
    for eff in &entry.effects {
        match eff {
            Effect::PartitionCreate {
                pid, tenant, queue, ..
            } => {
                map.insert(*pid, QLogSet::queue_id_of(tenant, queue));
            }
            Effect::PartitionDelete { pid } => {
                map.remove(pid);
            }
            Effect::ImportRows { rows } => map.extend(imported_partitions(rows)),
            // No route comes or goes with these (`GarbageAdd`: as there).
            Effect::GarbageAdd { .. }
            | Effect::Noop
            | Effect::QueueUpsert { .. }
            | Effect::QueueDelete { .. }
            | Effect::GroupUpsert { .. }
            | Effect::GroupDelete { .. }
            | Effect::Append { .. }
            | Effect::CursorSet { .. }
            | Effect::CursorDelete { .. }
            | Effect::DlqInsert { .. }
            | Effect::DlqDelete { .. }
            | Effect::Watermark { .. }
            | Effect::KvPut { .. }
            | Effect::KvDelete { .. }
            | Effect::TimerUpsert { .. }
            | Effect::TimerDelete { .. }
            | Effect::TimerBackoff { .. }
            | Effect::StreamsQueryUpsert { .. }
            | Effect::StreamsStatePut { .. }
            | Effect::StreamsStateDelete { .. }
            | Effect::TraceAppend { .. }
            | Effect::TraceExpire { .. }
            | Effect::FlagSet { .. }
            | Effect::QuotaSet { .. }
            | Effect::EphemeralConfigSet { .. }
            | Effect::EphemeralConfigDelete { .. }
            | Effect::DeleteChunk { .. }
            | Effect::RequestIdsExpire { .. }
            | Effect::ClusterVersionSet { .. }
            | Effect::MembershipNote { .. }
            | Effect::TenantPurge { .. }
            | Effect::TraceRecord { .. }
            | Effect::TraceTrim { .. }
            | Effect::CountersRaise { .. }
            | Effect::MoveUnindex { .. }
            | Effect::MoveDrop { .. } => {}
        }
    }
}

/// Poll the applied index until it reaches `target`, or the deadline passes, or
/// the apply thread dies. A boot-time spin with a short park; there is no
/// tokio context here.
fn wait_until_applied(
    shared: &Arc<Shared>,
    target: u64,
    deadline: Duration,
    apply_join: &JoinHandle<apply::Result<ApplyStats>>,
) -> io::Result<()> {
    let end = Instant::now() + deadline;
    loop {
        if shared.applied_index.load(Ordering::Acquire) >= target {
            return Ok(());
        }
        if let Some(why) = shared.is_poisoned() {
            return Err(io::Error::other(format!(
                "apply refused during replay: {why}"
            )));
        }
        if apply_join.is_finished() {
            return Err(io::Error::other(
                "apply thread exited before the log was replayed",
            ));
        }
        if Instant::now() >= end {
            return Err(io::Error::other(format!(
                "replay did not reach index {target} within {deadline:?} (at {})",
                shared.applied_index.load(Ordering::Acquire)
            )));
        }
        std::thread::sleep(Duration::from_millis(1));
    }
}

impl<S: Store + 'static> LocalReplicator<S> {
    /// Hand one entry to the log writer and wait for it to apply. Runs its
    /// synchronous prefix (up to the channel send) in the caller's first poll,
    /// which is what makes the log index follow the submission order.
    ///
    /// `encoded`: the entry's encoded length, when it was encoded.
    async fn submit(
        &self,
        encoded: Option<usize>,
        entry: Arc<Entry>,
        deadline: Instant,
    ) -> Result<AppliedAt, ProposeError> {
        // Start the qlog codec on the payloads now (on the codec pool, sharing
        // the entry): it runs while the writer fsyncs the group ahead of this one.
        let pre = entry
            .effects
            .iter()
            .enumerate()
            .filter_map(|(i, eff)| match eff {
                crate::rsm::effect::Effect::Append { .. } => {
                    Some(crate::rsm::qlog::codec::Pre::start_append(&entry, i))
                }
                _ => None,
            })
            .collect();
        let (done_tx, done_rx) = oneshot::channel();
        let size = encoded.unwrap_or_else(|| {
            entry
                .effects
                .iter()
                .map(|eff| match eff {
                    crate::rsm::effect::Effect::Append { blob, hashes, .. } => {
                        blob.len() + hashes.len() + 64
                    }
                    _ => 64,
                })
                .sum()
        });
        let pending = Pending {
            size,
            entry,
            done: done_tx,
            proposed_at: crate::rsm::timing::stamp(),
            pre,
        };
        // Enqueue BEFORE awaiting the deadline, so even a past deadline still
        // puts the entry in flight (I3: a timed-out entry may still commit).
        let sent = self
            .cmd_tx
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
            .is_some_and(|tx| tx.send(pending).is_ok());
        if !sent {
            return Err(ProposeError::Fatal("log writer gone".into()));
        }
        self.shared.proposals.fetch_add(1, Ordering::Relaxed);

        match tokio::time::timeout_at(tokio::time::Instant::from_std(deadline), done_rx).await {
            Ok(Ok(at)) => Ok(at),
            // The waiter was dropped without resolving: the writer or the apply
            // thread stopped (§12.1 Fatal).
            Ok(Err(_)) => Err(ProposeError::Fatal(
                self.shared
                    .is_poisoned()
                    .unwrap_or_else(|| "apply resolver dropped".into()),
            )),
            // I3: the entry STAYS IN FLIGHT. It is already in the log pipeline;
            // it will apply, and `applied_index` will advance. The planner
            // holds it and does not plan the next cycle until then.
            Err(_elapsed) => Err(ProposeError::Timeout),
        }
    }
}

#[async_trait]
impl<S: Store + 'static> Replicator for LocalReplicator<S> {
    async fn propose(&self, entry: Bytes, deadline: Instant) -> Result<AppliedAt, ProposeError> {
        if let Some(why) = self.shared.is_poisoned() {
            return Err(ProposeError::Fatal(why));
        }
        // A proposal a valid batcher built always decodes; a failure is a
        // caller bug, refused (not fatal to the node).
        let decoded = decode_entry(&entry)
            .map_err(|e| ProposeError::Refused(format!("proposal does not decode: {e:?}")))?;
        self.submit(Some(entry.len()), Arc::new(decoded), deadline)
            .await
    }

    /// The writer stores the planned entry itself and never writes the encoded
    /// form: the batcher may skip the encode.
    fn wants_bytes(&self) -> bool {
        false
    }

    /// `at` needs no look: nothing but the driver appends to this log, in the
    /// order it proposes.
    async fn propose_entry(
        &self,
        entry: Bytes,
        planned: Arc<crate::rsm::entry::Entry>,
        _at: Option<PlannedAt>,
        deadline: Instant,
    ) -> Result<AppliedAt, ProposeError> {
        if let Some(why) = self.shared.is_poisoned() {
            return Err(ProposeError::Fatal(why));
        }
        // The planned entry IS the entry (no decode, no payload copy); it is
        // submitted in this first poll, so the index order is the plan order.
        let encoded = (!entry.is_empty()).then_some(entry.len());
        self.submit(encoded, planned, deadline).await
    }

    /// Every proposal takes the next index, in the order of the calls, and
    /// nothing else appends: the end follows from their number. The writer's
    /// own count ([`Self::last_log_index`]) runs behind it.
    fn log_end(&self) -> oneshot::Receiver<AppliedAt> {
        super::known_end(
            self.opened_at + self.shared.proposals.load(Ordering::Relaxed),
            LOG_TERM,
        )
    }

    fn role(&self) -> Role {
        *self.role_rx.borrow()
    }

    fn watch_role(&self) -> watch::Receiver<Role> {
        self.role_rx.clone()
    }

    fn applied_notify(&self) -> Option<Arc<ApplyWake>> {
        Some(self.shared.applied_notify.clone())
    }

    async fn read_barrier(&self, _deadline: Instant) -> Result<u64, ProposeError> {
        if let Some(why) = self.shared.is_poisoned() {
            return Err(ProposeError::Fatal(why));
        }
        // A single node is its own quorum: everything acknowledged is applied,
        // so the current applied index is a valid linearizable read index
        // (§9.4). No round trip.
        Ok(self.shared.applied_index.load(Ordering::Acquire))
    }

    fn applied_index(&self) -> u64 {
        self.shared.applied_index.load(Ordering::Acquire)
    }

    /// One leader, one term, a log nobody truncates.
    fn applied_term_at(&self, index: u64) -> Option<u64> {
        (index <= self.shared.applied_index.load(Ordering::Acquire)).then_some(LOG_TERM)
    }

    async fn transfer_leadership(
        &self,
        to: Option<NodeId>,
        _deadline: Instant,
    ) -> Result<(), ReplError> {
        match to {
            None => Ok(()),
            Some(n) if n == self.shared.node_id => Ok(()),
            Some(_) => Err(ReplError::Unsupported(
                "a single-node LocalReplicator has no peer to transfer to".into(),
            )),
        }
    }

    async fn membership(&self) -> Membership {
        Membership::single(self.shared.node_id)
    }

    async fn change_membership(
        &self,
        _change: MembershipChange,
        _deadline: Instant,
    ) -> Result<(), ReplError> {
        Err(ReplError::Unsupported(
            "membership changes need the Raft adapter (phase 3+)".into(),
        ))
    }

    fn metrics(&self) -> ReplMetrics {
        let applied = self.shared.applied_index.load(Ordering::Acquire);
        let last_log = self.shared.last_log_index.load(Ordering::Acquire);
        let stopped = self.shared.is_poisoned().is_some();
        ReplMetrics {
            term: LOG_TERM,
            leader: Some(self.shared.node_id),
            is_leader: !stopped,
            last_log_index: last_log,
            committed_index: last_log,
            applied_index: applied,
            durable_index: self.shared.durable_index.load(Ordering::Acquire),
            inflight: last_log.saturating_sub(applied),
            proposals: self.shared.proposals.load(Ordering::Relaxed),
            log_files: self.shared.log_files.load(Ordering::Acquire),
            log_bytes: self.shared.log_bytes.load(Ordering::Acquire),
        }
    }
}
