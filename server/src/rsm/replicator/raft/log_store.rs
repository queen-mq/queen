//! openraft's log storage, on the queue logs.
//!
//! There is no second write-ahead log. An entry openraft appends goes through
//! the same group write the local replicator uses ([`QlogWrite::write_group`]):
//! its payloads into their queues' logs, one payload-free entry record (now
//! carrying the entry's TERM) into every queue log it touches, ONE fsync of
//! every touched log, and only then openraft's flush callback. openraft's own
//! entries (a leader's blank entry, a membership change) are entry records in
//! the system log with a body [`encode_internal`] marks.
//!
//! # What lives where
//!
//! - **Entries**: the queue logs. The entries openraft may still read — those
//!   above the store's applied index — are also kept in memory
//!   ([`Mem::cache`]), so apply never reads a file. An entry evicted once
//!   applied is read back from the queue logs if a caller ever asks
//!   ([`QLogReader::entry_records_range`]).
//! - **Vote**: `raft/state.json`, replaced atomically (temporary file,
//!   fsync, rename, directory fsync) before the call returns. Written by the
//!   writer thread, so a vote and an append are ordered, as openraft requires.
//! - **Purge point**: in memory at once, durable a little later
//!   (`raft/purged.json`, [`Purger`]): openraft's purge only discards, and
//!   asks for no durability, so RaftCore never waits on its fsyncs. Queue-log
//!   files at or below it become reclaimable only once it is durable
//!   ([`FloorGate`]), so a purge point that lags after a crash names entries
//!   that are all still there.
//! - **Commit point**: `raft/committed.json`, rewritten in place and never
//!   fsynced. openraft calls it optional; a lost or torn copy only means the
//!   node re-applies less at restart and catches up once it commits again.
//!
//! # What stays readable, and for how long
//!
//! openraft may read any entry above the last one it PURGED — to apply it, or
//! to send it to a follower that is behind. So queue-log retention reclaims
//! only files wholly at or below BOTH the store's durable index (recovery
//! replays above it) and the purge point ([`FloorGate`]). openraft purges only
//! entries a snapshot covers, and the replicator decides when
//! ([`super`]'s purge driver): after every live follower has them.
//!
//! An entry in memory has its payloads. One read back from the queue logs has
//! only its payload-free record; [`LogStore::read_range`] restores its payloads
//! from the message records (rehydration), so a follower always receives the
//! full entry.
//!
//! # The store's checkpoint is the snapshot
//!
//! The store reopens exactly at its last durable point, and recovery replays
//! the entries above it from the queue logs; the state machine's snapshot is
//! that checkpoint ([`super::state_machine`], [`super::snapshot`]).

use std::collections::BTreeMap;
use std::fmt::Debug;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::ops::{Bound, RangeBounds};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{Receiver as StdReceiver, Sender as StdSender, TryRecvError};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;

use openraft::storage::{IOFlushed, LogState, RaftLogStorage};
use openraft::{EntryPayload, OptionalSend, RaftLogReader};
use serde::{Deserialize, Serialize};
use tokio::sync::oneshot;

use super::types::{
    decode_internal, encode_internal, log_id, rsm_index, term_of, AppEntry, LogId, Membership,
    REntry, TypeConfig, Vote, INTERNAL_BLANK, INTERNAL_MEMBERSHIP,
};
use crate::rsm::entry::Entry;
use crate::rsm::qlog::set::{QLogReader, QLogSet};
use crate::rsm::qlog::{EntryRecord, QLogOptions};
use crate::rsm::replicator::local::{
    decode_replayed, seed_pid_qid_from, GroupBody, GroupItem, PartitionLookup, QlogWrite,
};

const STATE_FILE: &str = "state.json";
const COMMITTED_FILE: &str = "committed.json";
/// The purge point as the background persister last made it durable (see
/// [`Purger`]); the log's purge point is the later of it and `state.json`'s.
const PURGED_FILE: &str = "purged.json";

/// One write group's caps, as the local writer's.
const GROUP_MAX_ENTRIES: usize = 4096;
const GROUP_MAX_BYTES: usize = 4 * 1024 * 1024;

/// What `state.json` holds.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct Persisted {
    vote: Option<Vote>,
    purged: Option<LogId>,
    /// `1`: retention has never reclaimed an entry above `purged`
    /// ([`FloorGate`]). `0` (a directory from the single-voter replicator
    /// before the cluster step): entries at or below the store's applied index
    /// may be gone, so they are treated as purged.
    #[serde(default)]
    floor_v: u8,
}

const FLOOR_V: u8 = 1;

/// Which queue-log files retention may reclaim: those wholly at or below both
/// the store's durable index and the last entry openraft purged. Shared by
/// the apply thread's notifier (durable points) and the log store (purges).
pub(crate) struct FloorGate {
    durable: AtomicU64,
    /// RSM index of the last purged entry, `0` for none.
    purged: AtomicU64,
    /// The queue logs' recovery floor.
    floor: Arc<AtomicU64>,
}

impl FloorGate {
    fn new(floor: Arc<AtomicU64>, durable: u64, purged: u64) -> Arc<FloorGate> {
        let g = Arc::new(FloorGate {
            durable: AtomicU64::new(durable),
            purged: AtomicU64::new(purged),
            floor,
        });
        g.raise();
        g
    }

    /// The store made `index` durable.
    pub(crate) fn durable(&self, index: u64) {
        self.durable.fetch_max(index, Ordering::AcqRel);
        self.raise();
    }

    /// openraft purged every entry up to RSM index `index`.
    pub(crate) fn purged(&self, index: u64) {
        self.purged.fetch_max(index, Ordering::AcqRel);
        self.raise();
    }

    /// The store's durable index as last reported.
    pub(crate) fn durable_index(&self) -> u64 {
        self.durable.load(Ordering::Acquire)
    }

    fn raise(&self) {
        let f = self
            .durable
            .load(Ordering::Acquire)
            .min(self.purged.load(Ordering::Acquire));
        self.floor.fetch_max(f, Ordering::AcqRel);
    }
}

/// The poison flag shared with the replicator: set once, by the first fatal
/// log error; every later write fails with it.
pub(crate) type Poison = Arc<Mutex<Option<String>>>;

/// The in-memory side of the log.
struct Mem {
    /// openraft index → entry, for every entry that has not been evicted
    /// since it was appended (or recovered above the store's applied index).
    cache: BTreeMap<u64, REntry>,
    /// What the cached entries hold in memory (payloads and wire bytes).
    cache_bytes: usize,
    /// The first index the log holds when it holds any: entries below it were
    /// purged or never existed (an empty log may begin anywhere).
    start: u64,
    last_log_id: Option<LogId>,
    purged: Option<LogId>,
    /// How many times the end of the log was cut back
    /// ([`RaftLogStorage::truncate_after`]): a read that a cut overtook knows
    /// it by this.
    cuts: u64,
    vote: Option<Vote>,
    committed: Option<LogId>,
}

/// What a read of the log takes, settled under one lock.
struct ReadPlan {
    start: u64,
    /// The entries below it come from the queue logs.
    disk_end: u64,
    from_cache: Vec<REntry>,
    /// [`Mem::cuts`] at that moment.
    cuts: u64,
}

/// Why a replication stream's read has no answer. openraft stops this node's
/// raft on it, whatever became of the stream.
#[derive(Debug)]
enum NoRead {
    /// Entries that openraft had this node purge while it still asks for them:
    /// a state of this run only, and a start clears it.
    Purged(String),
    Failed(io::Error),
}

impl NoRead {
    /// The error for openraft. In a broker, what a start cures ends the process
    /// here ([`crate::rsm::fatal`]).
    fn stop(self) -> io::Error {
        use crate::rsm::fatal;
        match self {
            NoRead::Purged(why) => {
                fatal::stopped_to_restart("raft log", &why);
                io::Error::other(why)
            }
            NoRead::Failed(e) => {
                fatal::read_stopped("raft log", &e.to_string(), fatal::io_environmental(&e));
                e
            }
        }
    }
}

impl Mem {
    /// Nothing between the purge point and the end.
    fn is_empty(&self) -> bool {
        self.last_log_id == self.purged
    }

    /// The first index a read can return: above the purge point, and not
    /// below where the log begins.
    fn first(&self) -> u64 {
        self.purged.map_or(0, |p| p.index + 1).max(self.start)
    }
}

struct Inner {
    mem: Mutex<Mem>,
    /// `None` once [`LogStore::close`] ran: the writer drains and exits.
    writer_tx: Mutex<Option<StdSender<Cmd>>>,
    reader: QLogReader,
    poison: Poison,
    gate: Arc<FloorGate>,
    /// Above this many cached bytes, applied entries are evicted even if a
    /// follower still needs them (it then reads them back from disk).
    cache_cap: usize,
    /// See [`Written`].
    written: Written,
    /// The commit point openraft saved last, as `(RSM index, term)` (`(0, 0)`:
    /// none yet this run). It moves the moment openraft commits, before
    /// openraft queues the apply: the state machine's feeder hands the entries
    /// to the apply thread on it ([`super::state_machine`]), and a leader's
    /// batcher watches it (`Replicator::committed_watch`).
    committed_at: tokio::sync::watch::Sender<(u64, u64)>,
    /// The index of `committed_at`, for a reader that takes no lock.
    committed_index: Arc<AtomicU64>,
    /// Makes purge points durable in the background.
    purger: Purger,
    /// A test's hold on the replication streams' reads.
    #[cfg(test)]
    read_gate: ReadGate,
    /// A test's hold on a leader's replication streams before they connect.
    #[cfg(test)]
    stream_gate: StreamGate,
    /// A test's hold on a leader's heartbeats before they connect.
    #[cfg(test)]
    heartbeat_gate: HeartbeatGate,
}

/// A test's hold on a leader's heartbeats ([`super::network::HttpPeer`]'s
/// heartbeat client): armed at a member, each heartbeat to it waits before it
/// connects, until the test opens the gate. A member that comes back with its
/// log gone then hears from the leader only through its replication stream,
/// which reads before it sends; a heartbeat would tell the leader first.
#[cfg(test)]
pub(crate) struct HeartbeatGate(tokio::sync::watch::Sender<HeartbeatGateState>);

#[cfg(test)]
#[derive(Clone, Copy, Debug, Default)]
struct HeartbeatGateState {
    armed: Option<u64>,
    open: bool,
}

#[cfg(test)]
impl HeartbeatGate {
    fn new() -> HeartbeatGate {
        HeartbeatGate(tokio::sync::watch::Sender::new(
            HeartbeatGateState::default(),
        ))
    }

    /// Hold the heartbeats to member `target`.
    pub(crate) fn arm(&self, target: u64) {
        self.0.send_replace(HeartbeatGateState {
            armed: Some(target),
            open: false,
        });
    }

    /// Let every heartbeat through, from now on.
    pub(crate) fn open(&self) {
        self.0.send_modify(|s| s.open = true);
    }

    pub(crate) async fn pass(&self, target: u64) {
        let mut rx = self.0.subscribe();
        let _ = rx.wait_for(|s| s.open || s.armed != Some(target)).await;
    }
}

/// A test's hold on the replication streams' reads
/// ([`RaftLogReader::limited_get_log_entries`]): armed at an openraft index,
/// a read that starts at or below it waits until the test opens the gate. And
/// a test can make every read wait a moment ([`ReadGate::slow`]).
#[cfg(test)]
pub(crate) struct ReadGate(tokio::sync::watch::Sender<GateState>);

#[cfg(test)]
#[derive(Clone, Debug, Default)]
struct GateState {
    armed: Option<u64>,
    /// Where the first held read starts.
    held: Option<u64>,
    /// What the first held read got: its first entry and how many, or why none.
    got: Option<Result<(u64, usize), String>>,
    open: bool,
    /// What every read waits before it looks.
    slow: Option<std::time::Duration>,
    /// The reads that got entries.
    reads: u64,
}

#[cfg(test)]
impl ReadGate {
    fn new() -> ReadGate {
        ReadGate(tokio::sync::watch::Sender::new(GateState::default()))
    }

    /// Hold reads that start at or below `at`.
    pub(crate) fn arm(&self, at: u64) {
        self.0.send_replace(GateState {
            armed: Some(at),
            ..GateState::default()
        });
    }

    /// Every read waits `each` between the choice of its range and its look at
    /// the log.
    pub(crate) fn slow(&self, each: std::time::Duration) {
        self.0.send_modify(|s| s.slow = Some(each));
    }

    /// How many reads got entries.
    pub(crate) fn reads(&self) -> u64 {
        self.0.borrow().reads
    }

    /// Where the first held read starts, once one is held.
    pub(crate) async fn held(&self) -> u64 {
        let mut rx = self.0.subscribe();
        let s = rx.wait_for(|s| s.held.is_some()).await.expect("gate");
        s.held.expect("held")
    }

    /// What the first held read got, once it went on.
    pub(crate) async fn got(&self) -> Result<(u64, usize), String> {
        let mut rx = self.0.subscribe();
        let s = rx.wait_for(|s| s.got.is_some()).await.expect("gate");
        s.got.clone().expect("got")
    }

    /// Let every read through, from now on.
    pub(crate) fn open(&self) {
        self.0.send_modify(|s| s.open = true);
    }

    /// Whether this read is the first one held.
    async fn pass(&self, start: u64) -> bool {
        let holds = move |s: &GateState| !s.open && s.armed.is_some_and(|at| start <= at);
        let mut rx = self.0.subscribe();
        let slow = rx.borrow_and_update().slow;
        if let Some(each) = slow {
            tokio::time::sleep(each).await;
        }
        if !holds(&rx.borrow_and_update()) {
            return false;
        }
        let mut first = false;
        self.0.send_modify(|s| {
            first = s.held.is_none();
            s.held.get_or_insert(start);
        });
        let _ = rx.wait_for(|s| !holds(s)).await;
        first
    }

    fn note(&self, held: bool, got: &io::Result<Vec<REntry>>) {
        self.0.send_modify(|s| {
            s.reads += u64::from(got.as_ref().is_ok_and(|es| !es.is_empty()));
            if held {
                s.got = Some(match got {
                    Ok(es) => Ok((es.first().map_or(0, |e| e.log_id.index), es.len())),
                    Err(e) => Err(e.to_string()),
                });
            }
        });
    }
}

/// A test's hold on a leader's replication streams
/// ([`super::network::HttpPeer`]'s `stream_append`): armed at a member, each
/// replication session to it waits before it connects, until the test lets
/// it go ([`StreamGate::release_one`]) or opens the gate. Heartbeats, which
/// have a session each, go through.
#[cfg(test)]
pub(crate) struct StreamGate(tokio::sync::watch::Sender<StreamGateState>);

#[cfg(test)]
#[derive(Clone, Copy, Debug, Default)]
struct StreamGateState {
    armed: Option<u64>,
    /// Sessions that came to the gate.
    waited: u64,
    /// Sessions let go, in the order they came.
    released: u64,
    open: bool,
}

#[cfg(test)]
impl StreamGate {
    fn new() -> StreamGate {
        StreamGate(tokio::sync::watch::Sender::new(StreamGateState::default()))
    }

    /// Hold the replication sessions to member `target`.
    pub(crate) fn arm(&self, target: u64) {
        self.0.send_replace(StreamGateState {
            armed: Some(target),
            ..StreamGateState::default()
        });
    }

    /// Once `n` sessions have come to the gate.
    pub(crate) async fn waited(&self, n: u64) {
        let mut rx = self.0.subscribe();
        let _ = rx.wait_for(|s| s.waited >= n).await;
    }

    /// Let the oldest session still held go.
    pub(crate) fn release_one(&self) {
        self.0.send_modify(|s| s.released += 1);
    }

    /// Let every session through, from now on.
    pub(crate) fn open(&self) {
        self.0.send_modify(|s| s.open = true);
    }

    pub(crate) async fn pass(&self, target: u64) {
        let mut rx = self.0.subscribe();
        let s = *rx.borrow_and_update();
        if s.open || s.armed != Some(target) {
            return;
        }
        let mut ticket = 0;
        self.0.send_modify(|s| {
            ticket = s.waited;
            s.waited += 1;
        });
        let _ = rx.wait_for(|s| s.open || s.released > ticket).await;
    }
}

/// Makes the purge point durable off RaftCore and off the log writer: a
/// thread of its own writes `raft/purged.json` (temporary file, fsync, rename,
/// directory fsync) for the latest purge point it was given, then lets the
/// retention floor pass it ([`FloorGate::purged`]). A purge used to wait for
/// the writer to drain its syncer and for that write, with openraft's core
/// blocked behind it, every ~1024 entries on the leader and every follower.
/// A write that fails is logged and left to the next purge: the files stay.
pub(crate) struct Purger {
    tx: Mutex<Option<StdSender<LogId>>>,
    join: Mutex<Option<JoinHandle<()>>>,
}

impl Purger {
    fn start(state_dir: PathBuf, gate: Arc<FloorGate>) -> io::Result<Purger> {
        let (tx, rx) = std::sync::mpsc::channel::<LogId>();
        let join = std::thread::Builder::new()
            .name("queen-raft-purge".into())
            .spawn(move || {
                while let Ok(mut at) = rx.recv() {
                    // Only the latest purge point matters.
                    while let Ok(later) = rx.try_recv() {
                        if later > at {
                            at = later;
                        }
                    }
                    let res = serde_json::to_vec(&Some(at))
                        .map_err(io::Error::other)
                        .and_then(|b| write_atomic(&state_dir, PURGED_FILE, &b));
                    match res {
                        Ok(()) => gate.purged(rsm_index(at.index)),
                        Err(e) => tracing::warn!(
                            target: "rsm",
                            error = %e,
                            purged = ?at,
                            "raft: the purge point was not made durable; its files stay until the next purge"
                        ),
                    }
                }
            })
            .map_err(|e| io::Error::other(format!("spawn the raft purge persister: {e}")))?;
        Ok(Purger {
            tx: Mutex::new(Some(tx)),
            join: Mutex::new(Some(join)),
        })
    }

    fn send(&self, at: LogId) {
        if let Some(tx) = self.tx.lock().expect("purger").as_ref() {
            let _ = tx.send(at);
        }
    }

    /// Stop taking purge points and wait for the ones taken: a store reopened
    /// in this process never races a late write of an older one.
    fn close(&self) {
        self.tx.lock().expect("purger").take();
        if let Some(j) = self.join.lock().expect("purger").take() {
            let _ = j.join();
        }
    }
}

/// The highest entry (RSM numbering) this node's queue logs hold: written and
/// indexed — readable by the pop render and the planner — though not yet
/// fsynced. Set by the writer thread after each group's write, lowered by a
/// truncation.
///
/// openraft may APPLY an entry before this node's own write of it: `append`
/// makes it readable from memory at once, and a quorum of OTHER nodes can
/// commit it (a follower applies what the leader committed; the leader commits
/// on two followers). Apply is then ahead of the queue logs, and a pop answered
/// right after apply renders offsets whose payload records are not there yet:
/// the client got a short or empty batch, never acked the rest, and the lease
/// froze the partition for its whole length (measured on a 3-node cluster at
/// 300k msg/s: ~1 lease/s, e2e p99 28 s; the slowest disk had 92% of them). So
/// the state machine waits for this before it applies ([`LogStore::wait_written`]).
type Written = Arc<tokio::sync::watch::Sender<u64>>;

/// `QUEEN_RAFT_LOG_CACHE_MB` (default: 512 MiB, but at most 10% of the
/// node's memory and at least 64 MiB, [`default_cache_cap`]): see
/// [`Inner::cache_cap`].
pub(crate) fn cache_cap_from_env() -> usize {
    match crate::config::env_usize("QUEEN_RAFT_LOG_CACHE_MB") {
        Some(mb) => mb.max(1) * 1024 * 1024,
        None => default_cache_cap(crate::membudget::plan_limit_bytes()) as usize,
    }
}

/// The log cache's default on a node with `limit` bytes of memory: 512 MiB,
/// within 10% of the memory and never under 64 MiB. A fixed 512 MiB was a
/// quarter of a 2 GiB node and all of a 512 MiB one, while a follower
/// lagged (2.12, the memory plan in `membudget.rs`). Smaller costs a lagging
/// follower's entries read back from the queue logs instead of memory.
pub(crate) fn default_cache_cap(limit: u64) -> u64 {
    crate::membudget::share_of(limit, 10, 64 << 20, 512 << 20)
}

/// openraft's [`RaftLogStorage`] and [`RaftLogReader`] over the queue logs.
/// Cloning shares the same log.
#[derive(Clone)]
pub struct LogStore {
    inner: Arc<Inner>,
}

/// What [`LogStore::open`] needs.
pub(crate) struct OpenCfg {
    /// `<data_dir>/qlog`.
    pub qlog_root: PathBuf,
    pub qopts: QLogOptions,
    /// `<data_dir>/raft`: `state.json`, `committed.json`.
    pub state_dir: PathBuf,
    /// `pid -> queue_id` from the committed partition catalog.
    pub lookup: PartitionLookup,
    /// The store's durable index (RSM numbering): recovery replays after it.
    pub durable_index: u64,
    /// The store's applied entry as an openraft log id.
    pub applied: Option<LogId>,
    /// `meta::QLOG_DURABLE_INDEX`: the reopened queue logs must not be behind it.
    pub qlog_durable_index: u64,
    /// Each queue log's recorded tail (`meta::qlog_tail_key`): a reopened log
    /// must not end below it ([`QLogSet::check_tails`]).
    pub qlog_tail: Box<dyn Fn(u64) -> io::Result<Option<u64>> + Send>,
    pub poison: Poison,
    /// See [`Inner::cache_cap`].
    pub cache_cap: usize,
    /// The committed cluster version, for the writer's
    /// [`super::super::local::ElideGate`]; `None` never elides.
    pub cluster_version: Option<std::sync::Arc<dyn Fn() -> u32 + Send + Sync>>,
    /// Parallel cold-partition `pid -> queue_id` lookup and Phase 5 cache
    /// pre-warmer for the writer's [`QlogWrite`].
    pub warm: super::super::local::QlogWarm,
}

/// What [`LogStore::open`] recovered.
pub(crate) struct Opened {
    pub store: LogStore,
    pub writer: JoinHandle<()>,
    /// The reader over the same live logs (pop payloads, the planner's dedup).
    pub reader: QLogReader,
    /// Entries replayed from the queue logs above the store's durable index.
    pub recovered: u64,
    /// Nothing was ever written: no vote, no entry, nothing applied.
    pub fresh: bool,
    /// The retention floor's two inputs; the apply thread's notifier reports
    /// durable points to it.
    pub gate: Arc<FloorGate>,
    /// The writer's fsync'd tails, for the applier to record.
    pub tails: Arc<crate::rsm::qlog::set::QlogTails>,
}

impl LogStore {
    /// Reopen the queue logs, recover the consensus log from them and start the
    /// writer thread. A boot call (blocking I/O).
    pub(crate) fn open(cfg: OpenCfg) -> io::Result<Opened> {
        fs::create_dir_all(&cfg.state_dir)?;
        let persisted = read_state(&cfg.state_dir)?;
        let committed = read_committed(&cfg.state_dir);

        let mut set = QLogSet::new(cfg.qlog_root.clone(), cfg.qopts);
        let tail = set.reopen_all_guarded(cfg.qlog_durable_index)?;
        if tail < cfg.qlog_durable_index {
            return Err(io::Error::other(format!(
                "queue logs' durable tail {tail} is BEHIND the store's qlog-durable index {}: \
                 a committed record is missing (NA-QLOG-I1)",
                cfg.qlog_durable_index
            )));
        }
        set.check_tails(&cfg.qlog_tail)?;
        let tails = set.track_tails();
        // What openraft may still read starts right after the purge point. A
        // directory from before the retention gate (`floor_v` 0) may have lost
        // entries at or below the store's applied index: those count as purged.
        let legacy = cfg.state_dir.join(STATE_FILE).exists() && persisted.floor_v < FLOOR_V;
        let purged = if legacy {
            max_log_id(persisted.purged, cfg.applied)
        } else {
            persisted.purged
        };
        let gate = FloorGate::new(
            set.recovery_floor_handle(),
            cfg.durable_index,
            purged.map_or(0, |p| rsm_index(p.index)),
        );
        if legacy || !cfg.state_dir.join(STATE_FILE).exists() {
            let state = Persisted {
                vote: persisted.vote,
                purged,
                floor_v: FLOOR_V,
            };
            write_atomic(
                &cfg.state_dir,
                STATE_FILE,
                &serde_json::to_vec(&state).map_err(io::Error::other)?,
            )?;
        }

        // Replay every complete entry above the store's durable point. The ones
        // above the store's applied index are openraft's unapplied log and are
        // kept in memory; those between the purge point and the applied index
        // stay on disk and are read back on demand.
        let applied_index = cfg.applied.as_ref().map(|l| l.index);
        let mut pid_qid = std::collections::HashMap::new();
        let mut cache: BTreeMap<u64, REntry> = BTreeMap::new();
        let mut last: Option<LogId> = None;
        let mut recovered = 0u64;
        let scan = set.scan_entries(cfg.durable_index + 1, &mut |rec| {
            let (entry, rsm) = entry_of_record(&rec)?;
            if let Some(e) = &rsm {
                seed_pid_qid_from(&mut pid_qid, e);
            }
            recovered += 1;
            if applied_index.is_none_or(|a| entry.log_id.index > a) {
                last = Some(entry.log_id);
                cache.insert(entry.log_id.index, entry);
            }
            Ok(())
        })?;
        // Everything at or above the cut belongs to a group whose fsyncs did
        // not all land: never acknowledged, so dropped before its indexes are
        // reused. Across sealed files: a roll during the next group's write
        // may have sealed a file holding part of an unacknowledged group.
        let dropped = set.truncate_from_across(scan.next_seq)?;
        if scan.stopped.is_some() || dropped > 0 {
            tracing::warn!(
                target: "rsm",
                cut = scan.next_seq,
                discarded = scan.discarded,
                dropped_bytes = dropped,
                why = scan.stopped.as_deref().unwrap_or("stale records above the cut"),
                "raft log recovery: dropped an unacknowledged tail",
            );
        }

        let last_log_id = max_log_id(max_log_id(last, cfg.applied), purged);
        // A commit point past the last entry on disk covers entries that never
        // reached it: openraft re-applies up to the point at start, finds them
        // missing and the node never starts again (2026-11-15, Jepsen disk-full:
        // a group failed on a full disk and the point that came after it was
        // still saved). The point is only a hint: unknown is always safe, and
        // the leader says it again.
        let committed = match committed {
            Some(c) if last_log_id.is_none_or(|l| c.index > l.index) => {
                tracing::warn!(
                    target: "rsm",
                    committed = c.index,
                    last_on_disk = last_log_id.map(|l| l.index),
                    "raft log recovery: the saved commit point is past the last entry on disk; \
                     it reads as unknown and the leader's is used",
                );
                None
            }
            c => c,
        };
        // Every recovered record is fsync'd now, so the durable point may count
        // it (`QlogTails::wait_synced`); the store's own checkpoint is at or
        // below this tip too.
        set.sync_all_open(last_log_id.map_or(0, |l| rsm_index(l.index)))?;
        let fresh = persisted.vote.is_none() && last_log_id.is_none();
        let reader = set.reader();
        let start = purged.map_or(0, |p| p.index + 1);
        let cache_bytes = cache.values().map(entry_mem).sum();
        let mem = Mem {
            cache,
            cache_bytes,
            start,
            last_log_id,
            purged,
            cuts: 0,
            vote: persisted.vote,
            committed,
        };

        let committed_file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(cfg.state_dir.join(COMMITTED_FILE))?;
        // Everything recovered is on disk.
        let written: Written = Arc::new(tokio::sync::watch::Sender::new(
            last_log_id.map_or(0, |l| rsm_index(l.index)),
        ));
        let (tx, rx) = std::sync::mpsc::channel::<Cmd>();
        let (sync_tx, sync_rx) = std::sync::mpsc::sync_channel::<SyncMsg>(sync_ahead_from_env());
        let syncer = Syncer {
            syncer: set.syncer(),
            committed_file,
            poison: cfg.poison.clone(),
        };
        let syncer = std::thread::Builder::new()
            .name("queen-raft-sync".into())
            .spawn(move || syncer.run(sync_rx))
            .map_err(|e| io::Error::other(format!("spawn the raft log syncer: {e}")))?;
        let state_dir_for_purger = cfg.state_dir.clone();
        let writer = Writer {
            q: QlogWrite {
                set,
                pid_qid,
                lookup: cfg.lookup,
                layout: crate::rsm::qlog::set::EntryLayout::from_env(),
                elide: match cfg.cluster_version {
                    Some(v) => super::super::local::ElideGate::from_cluster(move || v()),
                    None => super::super::local::ElideGate::never(),
                },
                warm: cfg.warm,
            },
            state_dir: cfg.state_dir,
            poison: cfg.poison.clone(),
            sync_tx,
            syncer,
            written: written.clone(),
        };
        let join = std::thread::Builder::new()
            .name("queen-raft-log".into())
            .spawn(move || writer.run(rx))
            .map_err(|e| io::Error::other(format!("spawn the raft log writer: {e}")))?;
        // It ends once the log store is closed (or dropped).
        let purger = Purger::start(state_dir_for_purger, gate.clone())?;
        Ok(Opened {
            store: LogStore {
                inner: Arc::new(Inner {
                    mem: Mutex::new(mem),
                    writer_tx: Mutex::new(Some(tx)),
                    purger,
                    reader: reader.clone(),
                    poison: cfg.poison,
                    gate: gate.clone(),
                    cache_cap: cfg.cache_cap,
                    written,
                    committed_at: tokio::sync::watch::Sender::new((0, 0)),
                    committed_index: Arc::new(AtomicU64::new(0)),
                    #[cfg(test)]
                    read_gate: ReadGate::new(),
                    #[cfg(test)]
                    stream_gate: StreamGate::new(),
                    #[cfg(test)]
                    heartbeat_gate: HeartbeatGate::new(),
                }),
            },
            writer: join,
            reader,
            recovered,
            fresh,
            gate,
            tails,
        })
    }

    /// Stop accepting writes: the writer drains what it has and exits once
    /// every clone of this store has also been dropped by openraft.
    pub(crate) fn close(&self) {
        self.inner.writer_tx.lock().expect("writer_tx").take();
        self.inner.purger.close();
    }

    /// Wait until this node's queue logs hold the entry at `raft_index`
    /// (openraft numbering) and everything before it — see [`Written`]. Fails
    /// once the log is poisoned (nothing more will be written).
    pub(crate) async fn wait_written(&self, raft_index: u64) -> io::Result<()> {
        let want = rsm_index(raft_index);
        if *self.inner.written.borrow() >= want {
            return Ok(());
        }
        crate::rsm::dbgctr::inc(&crate::rsm::dbgctr::C.apply_waited_write, 1);
        let t0 = std::time::Instant::now();
        let mut rx = self.inner.written.subscribe();
        loop {
            match tokio::time::timeout(
                std::time::Duration::from_millis(100),
                rx.wait_for(|w| *w >= want),
            )
            .await
            {
                Ok(Ok(_)) => {
                    let us = t0.elapsed().as_micros() as u64;
                    crate::rsm::dbgctr::max(&crate::rsm::dbgctr::C.apply_wait_max_us, us);
                    if us > 50_000 {
                        crate::rsm::dbgctr::inc(&crate::rsm::dbgctr::C.apply_wait_over_50ms, 1);
                    }
                    return Ok(());
                }
                Ok(Err(_)) => return Err(io::Error::other("the raft log writer stopped")),
                Err(_) => {
                    if let Some(why) = self.inner.poison.lock().expect("poison").clone() {
                        return Err(io::Error::other(why));
                    }
                }
            }
        }
    }

    /// The commit point as openraft saves it, `(RSM index, term)`; `(0, 0)`
    /// until the first save of this run. Only ever moves forward.
    pub(crate) fn subscribe_committed(&self) -> tokio::sync::watch::Receiver<(u64, u64)> {
        self.inner.committed_at.subscribe()
    }

    /// The RSM index of the last entry known committed here (`0`: none yet
    /// this run). It is set before anyone who waits for an entry's commit is
    /// told of it.
    pub(crate) fn committed_index(&self) -> Arc<AtomicU64> {
        self.inner.committed_index.clone()
    }

    /// The entries with an openraft index in `[start, end)` that are in memory,
    /// as they are (no read from the queue logs, no rehydration): what the
    /// apply feeder hands over. An entry above the applied index is always in
    /// memory (only applied entries are evicted).
    pub(crate) fn cached_range(&self, start: u64, end: u64) -> Vec<REntry> {
        if start >= end {
            return Vec::new();
        }
        let m = self.inner.mem.lock().expect("log mem");
        m.cache.range(start..end).map(|(_, e)| e.clone()).collect()
    }

    /// The last entry in the log (openraft numbering).
    pub(crate) fn last_log_id(&self) -> Option<LogId> {
        self.inner.mem.lock().expect("log mem").last_log_id
    }

    /// The last entry purged from the log (openraft numbering): reads start
    /// above it.
    pub(crate) fn purged_log_id(&self) -> Option<LogId> {
        self.inner.mem.lock().expect("log mem").purged
    }

    /// Entries in memory and their bytes (gauges).
    pub(crate) fn cached(&self) -> (usize, usize) {
        let m = self.inner.mem.lock().expect("log mem");
        (m.cache.len(), m.cache_bytes)
    }

    /// Drop the in-memory copy of every entry at or below `applied` (openraft
    /// indexes) that every live follower also has (`replicated`): they stay in
    /// the queue logs and are read back from there if anyone asks. Over the
    /// cache cap, everything applied goes regardless of the followers.
    pub(crate) fn evict(&self, applied: u64, replicated: u64) {
        let mut m = self.inner.mem.lock().expect("log mem");
        let upto = if m.cache_bytes > self.inner.cache_cap {
            applied
        } else {
            applied.min(replicated)
        };
        if m.cache.first_key_value().is_none_or(|(k, _)| *k > upto) {
            return;
        }
        let keep = m.cache.split_off(&(upto.saturating_add(1)));
        let gone = std::mem::replace(&mut m.cache, keep);
        let freed: usize = gone.values().map(entry_mem).sum();
        m.cache_bytes = m.cache_bytes.saturating_sub(freed);
    }

    /// The retention floor's inputs.
    pub(crate) fn gate(&self) -> &Arc<FloorGate> {
        &self.inner.gate
    }

    /// The test's hold on the replication streams' reads.
    #[cfg(test)]
    pub(crate) fn read_gate(&self) -> &ReadGate {
        &self.inner.read_gate
    }

    /// The test's hold on the replication streams before they connect.
    #[cfg(test)]
    pub(crate) fn stream_gate(&self) -> &StreamGate {
        &self.inner.stream_gate
    }

    /// The test's hold on the heartbeats before they connect.
    #[cfg(test)]
    pub(crate) fn heartbeat_gate(&self) -> &HeartbeatGate {
        &self.inner.heartbeat_gate
    }

    fn send(&self, cmd: Cmd) -> io::Result<()> {
        if let Some(why) = self.inner.poison.lock().expect("poison").clone() {
            return Err(io::Error::other(why));
        }
        match self.inner.writer_tx.lock().expect("writer_tx").as_ref() {
            Some(tx) => tx
                .send(cmd)
                .map_err(|_| io::Error::other("the raft log writer has stopped")),
            None => Err(io::Error::other("the raft log is closed")),
        }
    }

    /// What a replication stream reads ([`RaftLogReader::limited_get_log_entries`]):
    /// the entries of `[start, end)` the log holds, from exactly `start`.
    ///
    /// Anything else would not do: openraft sends what it gets after the entry
    /// before `start`, whatever comes first, so a later beginning would be a
    /// hole in a member's log; and it takes nothing for a heartbeat, at the same
    /// place again and again, so the member would wait for good. An entry that
    /// was purged is an error then, and stops this node's raft. No stream asks
    /// for one: openraft purges nothing that one may read. Until 0.10.2 it did (a
    /// member back with an empty data directory made it forget a stream that
    /// went on reading), and this read answered nothing then.
    ///
    /// Nothing is the answer only when nothing was asked for, and to a stream of
    /// a leader that is none any more: the next leader has this node cut off what
    /// was not committed, and openraft does not wait for the closed stream there.
    /// It drops what such a stream reads.
    fn read_for_replication(&self, start: u64, end: u64) -> Result<Vec<REntry>, NoRead> {
        if start >= end {
            return Ok(Vec::new());
        }
        let plan = self.plan_read(start, end);
        let cuts = plan.cuts;
        let got = self.fetch(plan);
        self.stream_answer(start, end, cuts, got)
    }

    /// What `got` is to the stream that asked for `[start, end)` when the log
    /// had been cut `cuts` times.
    fn stream_answer(
        &self,
        start: u64,
        end: u64,
        cuts: u64,
        got: io::Result<Vec<REntry>>,
    ) -> Result<Vec<REntry>, NoRead> {
        let failed = match got {
            Ok(es) if es.first().is_some_and(|e| e.log_id.index == start) => return Ok(es),
            Ok(_) => None,
            Err(e) => Some(e),
        };
        let m = self.inner.mem.lock().expect("log mem");
        if m.purged.is_some_and(|p| p.index >= start) {
            return Err(NoRead::Purged(format!(
                "a replication stream asked for the raft log entries {start}..{end}, and the \
                 log is purged below {}",
                m.first()
            )));
        }
        if m.cuts != cuts || m.last_log_id.is_none_or(|l| l.index < start) {
            return Ok(Vec::new());
        }
        Err(NoRead::Failed(failed.unwrap_or_else(|| {
            io::Error::other(format!(
                "raft log entry {start} was not read: the log begins at {}",
                m.first()
            ))
        })))
    }

    /// Every entry with an openraft index in `[start, end)` the log holds, in
    /// order: the queue logs below the in-memory window (payloads restored),
    /// then the window. A `start` at or below the purge point is moved above
    /// it without a word: a caller that needs every entry checks the first
    /// index it gets (a replication stream reads with
    /// [`Self::read_for_replication`]).
    pub(crate) fn read_range(&self, start: u64, end: u64) -> io::Result<Vec<REntry>> {
        self.fetch(self.plan_read(start, end))
    }

    fn plan_read(&self, start: u64, end: u64) -> ReadPlan {
        let m = self.inner.mem.lock().expect("log mem");
        let start = start.max(m.first());
        let end = end.min(m.last_log_id.map_or(0, |l| l.index + 1)).max(start);
        let cache_start = m.cache.keys().next().copied().unwrap_or(end).min(end);
        ReadPlan {
            start,
            disk_end: cache_start,
            from_cache: m
                .cache
                .range(start.max(cache_start)..end)
                .map(|(_, e)| e.clone())
                .collect(),
            cuts: m.cuts,
        }
    }

    fn fetch(&self, plan: ReadPlan) -> io::Result<Vec<REntry>> {
        let ReadPlan {
            start,
            disk_end,
            from_cache,
            ..
        } = plan;
        // Entries recovered at open above the applied index sit in the cache in
        // their payload-free form: enough to apply, not to replicate. A leader
        // that restarts with an uncommitted entry and wins the next election must
        // send it to the followers, and the encoder refused it every second
        // ("a payload-free entry cannot be replicated"): the commit index never
        // advanced and the cluster was stuck for good (measured: 3 nodes, the
        // follower down for a snapshot, the leader killed and restarted). Serve
        // those entries whole, rehydrated from the queue logs like the evicted ones.
        let from_cache = self.rehydrate_payload_free(from_cache)?;
        if start >= disk_end {
            return Ok(from_cache);
        }
        // Below the window: committed history, immutable, in the queue logs.
        let recs = self
            .inner
            .reader
            .entry_records_range(rsm_index(start), rsm_index(disk_end))?;
        if recs.len() as u64 != disk_end - start {
            return Err(io::Error::other(format!(
                "raft log entries {start}..{disk_end} are not all in the queue logs \
                 ({} found)",
                recs.len()
            )));
        }
        let mut out = Vec::with_capacity(recs.len() + from_cache.len());
        for (rec, qids) in &recs {
            out.push(rehydrate(&self.inner.reader, rec, qids)?);
        }
        out.extend(from_cache);
        Ok(out)
    }
}

impl LogStore {
    /// Replace every payload-free `Normal` entry of `entries` (recovered at open)
    /// by its whole form read back from the queue logs; every other entry is
    /// returned as it is. Recovered entries are a contiguous run from the start of
    /// the cache, so one range read covers them.
    fn rehydrate_payload_free(&self, entries: Vec<REntry>) -> io::Result<Vec<REntry>> {
        let bare = |e: &REntry| matches!(&e.payload, EntryPayload::Normal(app) if app.full().is_none() && app.stored_parts().is_none());
        let Some(first) = entries.iter().position(bare) else {
            return Ok(entries);
        };
        let last = entries.iter().rposition(bare).expect("a bare entry exists");
        let (lo, hi) = (entries[first].log_id.index, entries[last].log_id.index);
        let recs = self
            .inner
            .reader
            .entry_records_range(rsm_index(lo), rsm_index(hi) + 1)?;
        let mut whole: BTreeMap<u64, REntry> = BTreeMap::new();
        for (rec, qids) in &recs {
            let e = rehydrate(&self.inner.reader, rec, qids)?;
            whole.insert(e.log_id.index, e);
        }
        entries
            .into_iter()
            .map(|e| {
                if !bare(&e) {
                    return Ok(e);
                }
                whole.remove(&e.log_id.index).ok_or_else(|| {
                    io::Error::other(format!(
                        "raft log entry {} is cached payload-free and not in the queue logs",
                        e.log_id.index
                    ))
                })
            })
            .collect()
    }
}

/// What a cached entry holds in memory.
fn entry_mem(e: &REntry) -> usize {
    match &e.payload {
        EntryPayload::Normal(app) => app.mem_bytes(),
        _ => 64,
    }
}

/// The message record that holds `Append { pid, base_offset, count }` of the
/// entry at `seq`, in one of `logs` (the logs holding a copy of the entry), or
/// `None` when none of them does. The `(pid, offset)` index first: it names
/// the newest record at the offset, which is the entry's own while the
/// partition stays in its log. One that moved away and came back holds the
/// same offsets twice, and an entry from before the move is then read by its
/// seq ([`QLogReader::stored_at_seq_in`]). Until 2026-12-20 only the index was
/// asked, and such an entry read as not in its queue log: a node could not
/// boot, a leader could not send its log to a follower that fell behind
/// (Jepsen, move-step, a namespace moved back; VMs).
pub(crate) fn entry_payload_record(
    reader: &QLogReader,
    logs: &[u64],
    seq: u64,
    pid: u64,
    base_offset: u64,
    count: u32,
) -> io::Result<Option<crate::rsm::qlog::StoredRecord>> {
    let own = |r: &crate::rsm::qlog::StoredRecord| {
        r.seq == seq && r.base_offset == base_offset && r.count == count
    };
    for log in logs {
        if let Some(r) = reader.read_stored_in(*log, pid, base_offset)? {
            if own(&r) {
                return Ok(Some(r));
            }
        }
    }
    for log in logs {
        if let Some(r) = reader.stored_at_seq_in(*log, seq, pid, base_offset)? {
            if own(&r) {
                return Ok(Some(r));
            }
        }
    }
    Ok(None)
}

/// An entry read back from the queue logs, whole: its payload-free record plus
/// every `Append` payload AS STORED (still compressed) from the message record
/// that holds it — in one of the logs holding a copy of the entry (`logs`),
/// since an `Append` always touches its own lane's log. The result is a
/// stored-form entry: sent to a follower as it is, never recompressed.
fn rehydrate(reader: &QLogReader, rec: &EntryRecord, logs: &[u64]) -> io::Result<REntry> {
    use crate::rsm::effect::Effect;
    use crate::rsm::qlog::codec::StoredPayload;
    let (mut entry, pf) = entry_of_record(rec)?;
    let Some(pf) = pf else {
        return Ok(entry);
    };
    let mut payloads = Vec::new();
    for eff in pf.effects.iter() {
        let Effect::Append {
            pid,
            base_offset,
            count,
            ..
        } = eff
        else {
            continue;
        };
        let found = entry_payload_record(reader, logs, rec.seq, *pid, *base_offset, *count)?;
        let r = found.ok_or_else(|| {
            io::Error::other(format!(
                "entry {}: the payload of pid {pid} offset {base_offset} is not in its queue log",
                rec.seq
            ))
        })?;
        payloads.push(StoredPayload {
            zstd: r.zstd,
            bytes: bytes::Bytes::from(r.payload),
        });
    }
    entry.payload = EntryPayload::Normal(AppEntry::stored(
        pf,
        bytes::Bytes::from(rec.entry.clone()),
        payloads,
        None,
    ));
    Ok(entry)
}

/// The later of two optional log ids.
fn max_log_id(a: Option<LogId>, b: Option<LogId>) -> Option<LogId> {
    match (a, b) {
        (Some(a), Some(b)) => Some(if a >= b { a } else { b }),
        (a, None) => a,
        (None, b) => b,
    }
}

/// An openraft entry from a queue-log entry record, plus the RSM entry when it
/// is an application entry.
fn entry_of_record(rec: &EntryRecord) -> io::Result<(REntry, Option<Arc<Entry>>)> {
    if rec.seq == 0 {
        return Err(io::Error::other("entry record with seq 0"));
    }
    let id = log_id(rec.term, rec.seq - 1);
    if let Some((kind, payload)) = decode_internal(&rec.entry) {
        let payload = match kind {
            INTERNAL_BLANK => EntryPayload::Blank,
            INTERNAL_MEMBERSHIP => {
                let m: Membership = serde_json::from_slice(payload).map_err(|e| {
                    io::Error::other(format!("membership entry {} does not decode: {e}", rec.seq))
                })?;
                EntryPayload::Membership(m)
            }
            k => {
                return Err(io::Error::other(format!(
                    "entry record {} carries an unknown consensus kind {k}",
                    rec.seq
                )))
            }
        };
        return Ok((
            REntry {
                log_id: id,
                payload,
            },
            None,
        ));
    }
    let e = Arc::new(decode_replayed(rec.seq, &rec.entry)?);
    Ok((
        REntry {
            log_id: id,
            payload: EntryPayload::Normal(AppEntry::recovered(e.clone())),
        },
        Some(e),
    ))
}

/// After a snapshot replaced the data directory (at boot, before the log
/// opens): every entry up to the snapshot's `purged` is gone from this node's
/// log, the vote stays, and the commit point is unknown again.
pub(crate) fn state_after_snapshot(state_dir: &Path, purged: Option<LogId>) -> io::Result<()> {
    fs::create_dir_all(state_dir)?;
    let old = read_state(state_dir)?;
    let state = Persisted {
        vote: old.vote,
        purged: max_log_id(old.purged, purged),
        floor_v: FLOOR_V,
    };
    write_atomic(
        state_dir,
        STATE_FILE,
        &serde_json::to_vec(&state).map_err(io::Error::other)?,
    )?;
    match fs::remove_file(state_dir.join(COMMITTED_FILE)) {
        Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
        _ => {}
    }
    Ok(())
}

/// Before a standby's seed is swapped in (`snapshot::stage_seed`): give this
/// node — whose directory holds no log yet — the vote it starts its own
/// cluster with. [`state_after_snapshot`] keeps it.
pub(crate) fn seed_vote(state_dir: &Path, vote: Vote) -> io::Result<()> {
    fs::create_dir_all(state_dir)?;
    let state = Persisted {
        vote: Some(vote),
        purged: None,
        floor_v: FLOOR_V,
    };
    write_atomic(
        state_dir,
        STATE_FILE,
        &serde_json::to_vec(&state).map_err(io::Error::other)?,
    )
}

/// `state.json`, with the purge point the later of its own and
/// `purged.json`'s (see [`Purger`]).
fn read_state(dir: &Path) -> io::Result<Persisted> {
    let mut state: Persisted = match fs::read(dir.join(STATE_FILE)) {
        Ok(b) => serde_json::from_slice(&b)
            .map_err(|e| io::Error::other(format!("raft/{STATE_FILE} does not parse: {e}")))?,
        Err(e) if e.kind() == io::ErrorKind::NotFound => Persisted::default(),
        Err(e) => return Err(e),
    };
    match fs::read(dir.join(PURGED_FILE)) {
        Ok(b) => {
            let purged: Option<LogId> = serde_json::from_slice(&b)
                .map_err(|e| io::Error::other(format!("raft/{PURGED_FILE} does not parse: {e}")))?;
            state.purged = max_log_id(state.purged, purged);
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        Err(e) => return Err(e),
    }
    Ok(state)
}

/// The commit point written in place without fsync: a torn or missing file
/// reads as "unknown", which is always safe. [`LogStore::open`] also takes
/// one past the last entry on disk as unknown.
fn read_committed(dir: &Path) -> Option<LogId> {
    let b = fs::read(dir.join(COMMITTED_FILE)).ok()?;
    let end = b.iter().position(|c| *c == b'\n').unwrap_or(b.len());
    serde_json::from_slice::<Option<LogId>>(&b[..end])
        .ok()
        .flatten()
}

/// Replace `dir/name` durably: a temporary file, fsync, rename, directory fsync.
pub(crate) fn write_atomic(dir: &Path, name: &str, bytes: &[u8]) -> io::Result<()> {
    let tmp = dir.join(format!("{name}.tmp"));
    {
        let mut f = File::create(&tmp)?;
        f.write_all(bytes)?;
        f.sync_all()?;
    }
    fs::rename(&tmp, dir.join(name))?;
    File::open(dir)?.sync_all()
}

fn range_bounds<RB: RangeBounds<u64>>(range: RB) -> (u64, u64) {
    let start = match range.start_bound() {
        Bound::Included(&n) => n,
        Bound::Excluded(&n) => n + 1,
        Bound::Unbounded => 0,
    };
    let end = match range.end_bound() {
        Bound::Included(&n) => n + 1,
        Bound::Excluded(&n) => n,
        Bound::Unbounded => u64::MAX,
    };
    (start, end)
}

impl RaftLogReader<TypeConfig> for LogStore {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        range: RB,
    ) -> Result<Vec<REntry>, io::Error> {
        let (start, end) = range_bounds(range);
        self.read_range(start, end)
    }

    async fn read_vote(&mut self) -> Result<Option<Vote>, io::Error> {
        Ok(self.inner.mem.lock().expect("log mem").vote)
    }

    /// The replication streams' read: openraft calls this from nowhere else.
    async fn limited_get_log_entries(
        &mut self,
        start: u64,
        end: u64,
    ) -> Result<Vec<REntry>, io::Error> {
        #[cfg(test)]
        let held = self.inner.read_gate.pass(start).await;
        let got = self.read_for_replication(start, end).map_err(NoRead::stop);
        #[cfg(test)]
        self.inner.read_gate.note(held, &got);
        got
    }
}

impl RaftLogStorage<TypeConfig> for LogStore {
    type LogReader = LogStore;

    async fn get_log_state(&mut self) -> Result<LogState<TypeConfig>, io::Error> {
        let m = self.inner.mem.lock().expect("log mem");
        Ok(LogState {
            last_purged_log_id: m.purged,
            last_log_id: max_log_id(m.last_log_id, m.purged),
        })
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &Vote) -> Result<(), io::Error> {
        let state = {
            let mut m = self.inner.mem.lock().expect("log mem");
            m.vote = Some(*vote);
            Persisted {
                vote: m.vote,
                purged: m.purged,
                floor_v: FLOOR_V,
            }
        };
        let (tx, rx) = oneshot::channel();
        self.send(Cmd::Persist { state, done: tx })?;
        rx.await.map_err(|_| {
            io::Error::other("the raft log writer stopped before the vote was saved")
        })?
    }

    async fn save_committed(&mut self, committed: Option<LogId>) -> Result<(), io::Error> {
        self.inner.mem.lock().expect("log mem").committed = committed;
        // openraft calls this the moment the commit point moves, before it
        // queues the apply: the feeder starts on it at once.
        if let Some(c) = committed {
            let at = (rsm_index(c.index), term_of(&c));
            self.inner.committed_index.fetch_max(at.0, Ordering::AcqRel);
            self.inner.committed_at.send_if_modified(|v| {
                let moved = at.0 > v.0;
                if moved {
                    *v = at;
                }
                moved
            });
        }
        self.send(Cmd::Committed { committed })
    }

    async fn read_committed(&mut self) -> Result<Option<LogId>, io::Error> {
        Ok(self.inner.mem.lock().expect("log mem").committed)
    }

    async fn append<I>(
        &mut self,
        entries: I,
        callback: IOFlushed<TypeConfig>,
    ) -> Result<(), io::Error>
    where
        I: IntoIterator<Item = REntry> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        let entries: Vec<REntry> = entries.into_iter().collect();
        if entries.is_empty() {
            callback.io_completed(Ok(()));
            return Ok(());
        }
        {
            // Readable the moment this returns (openraft's contract), before
            // the fsync.
            let mut m = self.inner.mem.lock().expect("log mem");
            // An empty log (nothing appended, nothing purged) may start at any
            // index; after that every append continues the log exactly.
            let mut next = m
                .last_log_id
                .map_or(entries[0].log_id.index, |l| l.index + 1);
            if m.is_empty() {
                m.start = next;
            }
            {
                let now = std::time::Instant::now();
                let mut at = APPENDED_AT.lock().unwrap_or_else(|p| p.into_inner());
                for e in &entries {
                    at.insert(rsm_index(e.log_id.index), now);
                }
            }
            for e in &entries {
                if e.log_id.index != next {
                    return Err(io::Error::other(format!(
                        "raft append would leave a hole: expected index {next}, got {}",
                        e.log_id.index
                    )));
                }
                next += 1;
                m.cache_bytes += entry_mem(e);
                if let Some(old) = m.cache.insert(e.log_id.index, e.clone()) {
                    m.cache_bytes = m.cache_bytes.saturating_sub(entry_mem(&old));
                }
                m.last_log_id = Some(e.log_id);
            }
        }
        self.send(Cmd::Append { entries, callback })
    }

    async fn truncate_after(&mut self, last_log_id: Option<LogId>) -> Result<(), io::Error> {
        let cut = last_log_id.map_or(0, |l| l.index + 1);
        let forget_pids = {
            let mut m = self.inner.mem.lock().expect("log mem");
            if m.last_log_id.is_none_or(|l| l.index < cut) {
                return Ok(());
            }
            let removed = m.cache.split_off(&cut);
            let freed: usize = removed.values().map(entry_mem).sum();
            m.cache_bytes = m.cache_bytes.saturating_sub(freed);
            m.last_log_id = max_log_id(last_log_id, m.purged);
            m.cuts += 1;
            // A partition created by an entry that is being thrown away must not
            // keep routing its pid (a new leader may give that pid to another
            // queue).
            let mut pids = Vec::new();
            for e in removed.values() {
                if let EntryPayload::Normal(app) = &e.payload {
                    if let Ok(pf) = app.payload_free() {
                        for eff in &pf.effects {
                            if let crate::rsm::effect::Effect::PartitionCreate { pid, .. } = eff {
                                pids.push(*pid);
                            }
                        }
                    }
                }
            }
            pids
        };
        let (tx, rx) = oneshot::channel();
        self.send(Cmd::Truncate {
            from_seq: rsm_index(cut),
            forget_pids,
            done: tx,
        })?;
        rx.await
            .map_err(|_| io::Error::other("the raft log writer stopped before the truncation"))?
    }

    /// Discard every entry up to `log_id` from memory at once; the purge
    /// point is made durable in the background ([`Purger`]), which is also
    /// when retention may reclaim the files at or below it.
    async fn purge(&mut self, log_id: LogId) -> Result<(), io::Error> {
        if let Some(why) = self.inner.poison.lock().expect("poison").clone() {
            return Err(io::Error::other(why));
        }
        {
            let mut m = self.inner.mem.lock().expect("log mem");
            if m.purged.is_some_and(|p| p >= log_id) {
                return Ok(());
            }
            m.purged = Some(log_id);
            m.start = m.start.max(log_id.index + 1);
            let keep = m.cache.split_off(&(log_id.index + 1));
            let gone = std::mem::replace(&mut m.cache, keep);
            let freed: usize = gone.values().map(entry_mem).sum();
            m.cache_bytes = m.cache_bytes.saturating_sub(freed);
            if m.last_log_id.is_none_or(|l| l < log_id) {
                m.last_log_id = Some(log_id);
            }
        }
        self.inner.purger.send(log_id);
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// The writer thread
// ---------------------------------------------------------------------------

/// What the writer does, strictly in arrival order (openraft requires every
/// write — votes included — to be serialized).
enum Cmd {
    Append {
        entries: Vec<REntry>,
        callback: IOFlushed<TypeConfig>,
    },
    Truncate {
        from_seq: u64,
        forget_pids: Vec<u64>,
        done: oneshot::Sender<io::Result<()>>,
    },
    Persist {
        state: Persisted,
        done: oneshot::Sender<io::Result<()>>,
    },
    Committed {
        committed: Option<LogId>,
    },
}

impl Cmd {
    fn entries(&self) -> usize {
        match self {
            Cmd::Append { entries, .. } => entries.len(),
            _ => 0,
        }
    }

    fn bytes(&self) -> usize {
        match self {
            Cmd::Append { entries, .. } => entries.iter().map(entry_size).sum(),
            _ => 0,
        }
    }
}

/// The bytes an entry brings to a group (the cap's estimate).
fn entry_size(e: &REntry) -> usize {
    match &e.payload {
        EntryPayload::Normal(app) => app_size(app),
        _ => 64,
    }
}

pub(crate) fn app_size(app: &AppEntry) -> usize {
    use crate::rsm::effect::Effect;
    if let Some(f) = app.full() {
        f.effects
            .iter()
            .map(|eff| match eff {
                Effect::Append { blob, hashes, .. } => blob.len() + hashes.len() + 64,
                // KV values, a page of a move's rows (2 MiB): what they write.
                other => other.encoded_len() + 64,
            })
            .sum()
    } else if let Some((pf, pfb, payloads)) = app.stored_parts() {
        pfb.len() + pf.effects.len() * 16 + payloads.iter().map(|p| p.bytes.len()).sum::<usize>()
    } else {
        64
    }
}

struct Writer {
    q: QlogWrite,
    state_dir: PathBuf,
    poison: Poison,
    /// The fsync half: this thread keeps writing groups while the syncer
    /// fsyncs the earlier ones and answers openraft. Bounded to `QUEEN_RAFT_SYNC_AHEAD` groups: a slow
    /// fsync must not stop the WRITES, because apply waits for them
    /// ([`Written`]) — with a rendezvous here one 100 ms fsync on the leader
    /// held every apply behind it (measured: push p99 684 ms for 10 s at 450k
    /// msg/s). The syncer fsyncs every group waiting for it at once.
    sync_tx: std::sync::mpsc::SyncSender<SyncMsg>,
    syncer: JoinHandle<()>,
    /// See [`Written`]: raised after each group's write.
    written: Written,
}

/// What the writer hands its syncer, in order.
enum SyncMsg {
    /// A written group: fsync its logs, then answer openraft.
    Group {
        ticket: crate::rsm::qlog::set::SyncTicket,
        items: Vec<GroupItem>,
        callbacks: Vec<IOFlushed<TypeConfig>>,
    },
    /// The commit point, written after every earlier group is durable (and
    /// not at all when one failed).
    Committed(Option<LogId>),
    /// Answered once every earlier message is done (before a truncation or a
    /// vote write, which must follow every earlier append).
    Barrier(std::sync::mpsc::SyncSender<()>),
}

struct Syncer {
    syncer: crate::rsm::qlog::set::QLogSyncer,
    committed_file: File,
    poison: Poison,
}

impl Syncer {
    /// Take every message waiting (up to [`SYNC_BATCH_MAX`]), fsync the logs of
    /// all their groups ONCE, then handle them in arrival order: each group
    /// answered, each commit point written, each barrier released — every one
    /// after the fsync that covers all the groups before it.
    fn run(mut self, rx: StdReceiver<SyncMsg>) {
        while let Ok(first) = rx.recv() {
            let mut batch = vec![first];
            while batch.len() < SYNC_BATCH_MAX {
                match rx.try_recv() {
                    Ok(m) => batch.push(m),
                    Err(_) => break,
                }
            }
            let mut qids: Vec<u64> = Vec::new();
            let mut seq = 0u64;
            let mut groups = 0usize;
            for m in &batch {
                if let SyncMsg::Group { ticket, .. } = m {
                    qids.extend_from_slice(&ticket.qids);
                    seq = seq.max(ticket.seq);
                    groups += 1;
                }
            }
            let failed: Option<String> = if groups == 0 {
                None
            } else {
                qids.sort_unstable();
                qids.dedup();
                let poisoned = self.poison.lock().expect("poison").clone();
                match poisoned {
                    Some(why) => Some(why),
                    None => {
                        let s0 = crate::rsm::timing::stamp();
                        let r = self
                            .syncer
                            .sync(&crate::rsm::qlog::set::SyncTicket { qids, seq });
                        if let Some(s0) = s0 {
                            crate::rsm::timing::metrics()
                                .log_fsync
                                .record_dur(s0.elapsed());
                        }
                        match r {
                            Ok(()) => None,
                            Err(e) => {
                                let why = format!("raft log fsync failed: {e}");
                                set_poison(&self.poison, why.clone());
                                Some(why)
                            }
                        }
                    }
                }
            };
            for m in batch {
                match m {
                    SyncMsg::Group {
                        items, callbacks, ..
                    } => match &failed {
                        None => {
                            crate::rsm::faults::hit("qlog.record_fsynced");
                            crate::rsm::faults::hit("log.flushed");
                            finish_group(&items, callbacks);
                        }
                        Some(why) => {
                            for cb in callbacks {
                                cb.io_completed(Err(io::Error::other(why.clone())));
                            }
                        }
                    },
                    // Not after a failed fsync, nor once the writer failed:
                    // the groups before the point may not be on disk.
                    SyncMsg::Committed(c) => {
                        if failed.is_none() && self.poison.lock().expect("poison").is_none() {
                            write_committed_to(&mut self.committed_file, c);
                        }
                    }
                    SyncMsg::Barrier(done) => {
                        let _ = done.send(());
                    }
                }
            }
        }
    }
}

/// At most this many queued messages per syncer pass.
const SYNC_BATCH_MAX: usize = 256;

/// `QUEEN_RAFT_SYNC_AHEAD` (default 16): how many written groups may wait for
/// the syncer before the writer blocks (see [`Writer::sync_tx`]).
fn sync_ahead_from_env() -> usize {
    crate::config::env_usize("QUEEN_RAFT_SYNC_AHEAD").unwrap_or(16)
}

/// A group is durable: answer openraft, in order.
fn finish_group(items: &[GroupItem], callbacks: Vec<IOFlushed<TypeConfig>>) {
    {
        let mut at = APPENDED_AT.lock().unwrap_or_else(|p| p.into_inner());
        for it in items {
            if let Some(t) = at.remove(&it.seq) {
                super::state_machine::stage_add(7, t.elapsed());
            }
        }
    }
    for cb in callbacks {
        cb.io_completed(Ok(()));
    }
}

/// A group is written: hand every entry of it its payload-free form (the
/// write left it in the item), BEFORE the written mark moves — apply takes
/// the entry only once it is written (`Written`), and then finds the form set,
/// shared, instead of re-encoding and re-decoding the whole entry itself (up
/// to milliseconds for a large one, on the apply path).
fn record_payload_free(items: &[GroupItem], apps: &[Option<AppEntry>]) {
    for (it, app) in items.iter().zip(apps) {
        if let (GroupBody::Entry { entry, .. }, Some(app)) = (&it.body, app) {
            app.set_payload_free(entry.clone());
        }
    }
}

/// When each index was handed to [`LogStore::append`] (diagnostics: its flush
/// latency is taken when its group is fsync'd).
static APPENDED_AT: std::sync::LazyLock<
    std::sync::Mutex<std::collections::HashMap<u64, std::time::Instant>>,
> = std::sync::LazyLock::new(Default::default);

fn set_poison(poison: &Poison, why: String) {
    let mut g = poison.lock().expect("poison");
    if g.is_none() {
        tracing::error!(target: "rsm", why = %why, "raft log writer poisoned; node stops");
        *g = Some(why.clone());
        drop(g);
        // Every poison here is a write, an fsync, a truncation or a state
        // file the operating system refused: an environmental one ends the
        // process to be started again (`rsm/fatal.rs`).
        crate::rsm::fatal::storage_stopped(
            "raft log",
            &why,
            crate::rsm::fatal::text_environmental(&why),
        );
    }
}

/// The commit point, in place and without fsync (see the module header).
fn write_committed_to(file: &mut File, committed: Option<LogId>) {
    if let Ok(mut b) = serde_json::to_vec(&committed) {
        b.push(b'\n');
        let _ = file
            .write_all_at(&b, 0)
            .and_then(|()| file.set_len(b.len() as u64));
    }
}

impl Writer {
    fn run(mut self, rx: StdReceiver<Cmd>) {
        let mut group: Vec<(Vec<REntry>, IOFlushed<TypeConfig>)> = Vec::new();
        loop {
            let first = match rx.recv() {
                Ok(c) => c,
                Err(_) => break,
            };
            let mut batch = vec![first];
            let mut entries = batch[0].entries();
            let mut bytes = batch[0].bytes();
            let mut closed = false;
            while entries < GROUP_MAX_ENTRIES && bytes < GROUP_MAX_BYTES {
                match rx.try_recv() {
                    Ok(c) => {
                        entries += c.entries();
                        bytes += c.bytes();
                        batch.push(c);
                    }
                    Err(TryRecvError::Empty) => break,
                    Err(TryRecvError::Disconnected) => {
                        closed = true;
                        break;
                    }
                }
            }
            // A commit point never splits a group (it would cost an fsync):
            // the latest one is written after the group, whose entries it
            // cannot be ahead of, and not at all when the group failed
            // ([`Writer::write_committed`]).
            let mut committed: Option<Option<LogId>> = None;
            for cmd in batch {
                match cmd {
                    Cmd::Append { entries, callback } => group.push((entries, callback)),
                    Cmd::Committed { committed: c } => committed = Some(c),
                    other => {
                        self.flush(&mut group);
                        self.exec(other);
                    }
                }
            }
            self.flush(&mut group);
            if let Some(c) = committed {
                self.write_committed(c);
            }
            if closed {
                break;
            }
        }
        // Let the syncer drain what it holds, then stop it.
        drop(self.sync_tx);
        let _ = self.syncer.join();
    }

    /// Wait until the syncer has finished every group handed to it.
    fn drain_syncer(&self) {
        let (done_tx, done_rx) = std::sync::mpsc::sync_channel(1);
        if self.sync_tx.send(SyncMsg::Barrier(done_tx)).is_ok() {
            let _ = done_rx.recv();
        }
    }

    fn poisoned(&self) -> Option<String> {
        self.poison.lock().expect("poison").clone()
    }

    fn set_poison(&self, why: String) {
        set_poison(&self.poison, why);
    }

    /// Write the pending appends as ONE group and hand it to the syncer, which
    /// fsyncs it and answers openraft (blocking while the syncer is
    /// `QUEEN_RAFT_SYNC_AHEAD` groups behind).
    fn flush(&mut self, group: &mut Vec<(Vec<REntry>, IOFlushed<TypeConfig>)>) {
        if group.is_empty() {
            return;
        }
        let appends = std::mem::take(group);
        if let Some(why) = self.poisoned() {
            for (_, cb) in appends {
                cb.io_completed(Err(io::Error::other(why.clone())));
            }
            return;
        }
        let mut items: Vec<GroupItem> = Vec::new();
        let mut apps: Vec<Option<AppEntry>> = Vec::new();
        let mut callbacks = Vec::with_capacity(appends.len());
        let mut failed: Option<String> = None;
        let mut max_seq = 0u64;
        for (entries, cb) in appends {
            for e in entries {
                let seq = rsm_index(e.log_id.index);
                max_seq = max_seq.max(seq);
                let term = term_of(&e.log_id);
                match e.payload {
                    EntryPayload::Normal(app) => {
                        if let Some(full) = app.full() {
                            // The payload-free bytes the entry records carry:
                            // encoded once per entry, shared with the wire.
                            let pf = match app.pf_bytes() {
                                Ok(b) => Some(b),
                                Err(err) => {
                                    failed.get_or_insert_with(|| {
                                        format!("entry {seq}: payload-free encode: {err}")
                                    });
                                    None
                                }
                            };
                            items.push(GroupItem {
                                seq,
                                term,
                                body: GroupBody::Entry {
                                    entry: full.clone(),
                                    pre: app.take_pre(),
                                    z: app.z(),
                                    pf,
                                },
                            });
                            apps.push(Some(app));
                        } else if let Some((entry, pf, payloads)) = app.stored_parts() {
                            // Received (or read back) in stored form: written as
                            // is, and its payload-free form is already set.
                            items.push(GroupItem {
                                seq,
                                term,
                                body: GroupBody::Stored {
                                    entry,
                                    pf,
                                    payloads,
                                },
                            });
                            apps.push(None);
                        } else {
                            failed.get_or_insert_with(|| {
                                format!(
                                    "entry {seq} reached the raft log writer without its payloads"
                                )
                            });
                        }
                    }
                    EntryPayload::Blank => {
                        items.push(GroupItem {
                            seq,
                            term,
                            body: GroupBody::Raw {
                                now_us: 0,
                                bytes: encode_internal(INTERNAL_BLANK, &[]),
                            },
                        });
                        apps.push(None);
                    }
                    EntryPayload::Membership(m) => match serde_json::to_vec(&m) {
                        Ok(json) => {
                            items.push(GroupItem {
                                seq,
                                term,
                                body: GroupBody::Raw {
                                    now_us: 0,
                                    bytes: encode_internal(INTERNAL_MEMBERSHIP, &json),
                                },
                            });
                            apps.push(None);
                        }
                        Err(err) => {
                            failed.get_or_insert_with(|| {
                                format!("membership entry {seq} does not encode: {err}")
                            });
                        }
                    },
                }
            }
            callbacks.push(cb);
        }
        if crate::rsm::timing::enabled() {
            let tm = crate::rsm::timing::metrics();
            tm.group_entries.record(items.len() as u64);
            tm.group_bytes.record(
                items
                    .iter()
                    .map(|it| match &it.body {
                        GroupBody::Entry { entry, .. } => entry
                            .effects
                            .iter()
                            .map(|eff| match eff {
                                crate::rsm::effect::Effect::Append { blob, .. } => {
                                    blob.len() as u64
                                }
                                _ => 0,
                            })
                            .sum::<u64>(),
                        GroupBody::Stored { payloads, .. } => {
                            payloads.iter().map(|p| p.bytes.len() as u64).sum()
                        }
                        GroupBody::Raw { bytes, .. } => bytes.len() as u64,
                    })
                    .sum(),
            );
        }
        if let Some(why) = failed {
            return self.fail_group(why, callbacks);
        }
        let tw = std::time::Instant::now();
        let ticket = match self.q.write_group_nosync(&mut items) {
            Ok(t) => t,
            Err(e) => return self.fail_group(format!("raft log write failed: {e}"), callbacks),
        };
        crate::rsm::dbgctr::max(
            &crate::rsm::dbgctr::C.writer_write_max_us,
            tw.elapsed().as_micros() as u64,
        );
        record_payload_free(&items, &apps);
        self.note_written(max_seq);
        let th = std::time::Instant::now();
        let sent = self.sync_tx.send(SyncMsg::Group {
            ticket,
            items,
            callbacks,
        });
        crate::rsm::dbgctr::max(
            &crate::rsm::dbgctr::C.writer_handoff_max_us,
            th.elapsed().as_micros() as u64,
        );
        if let Err(std::sync::mpsc::SendError(msg)) = sent {
            let SyncMsg::Group { callbacks, .. } = msg else {
                unreachable!()
            };
            self.fail_group("the raft log syncer stopped".into(), callbacks);
        }
    }

    /// The group through `max_seq` is written and indexed: apply may pass it.
    fn note_written(&self, max_seq: u64) {
        self.written.send_if_modified(|w| {
            let raise = max_seq > *w;
            if raise {
                *w = max_seq;
            }
            raise
        });
    }

    fn fail_group(&self, why: String, callbacks: Vec<IOFlushed<TypeConfig>>) {
        self.set_poison(why.clone());
        for cb in callbacks {
            cb.io_completed(Err(io::Error::other(why.clone())));
        }
    }

    fn exec(&mut self, cmd: Cmd) {
        match cmd {
            Cmd::Append { .. } => unreachable!("appends are grouped by run"),
            Cmd::Truncate {
                from_seq,
                forget_pids,
                done,
            } => {
                // Every earlier append is fsynced and answered first.
                self.drain_syncer();
                // What is cut is no longer written; its indexes are rewritten.
                self.written.send_if_modified(|w| {
                    let lower = *w >= from_seq;
                    if lower {
                        *w = from_seq.saturating_sub(1);
                    }
                    lower
                });
                let res = match self.poisoned() {
                    Some(why) => Err(io::Error::other(why)),
                    None => self.q.set.truncate_from_across(from_seq).map(|dropped| {
                        for pid in forget_pids {
                            self.q.pid_qid.remove(&pid);
                        }
                        tracing::info!(
                            target: "rsm",
                            from_seq,
                            dropped_bytes = dropped,
                            "raft log: truncated a conflicting tail",
                        );
                    }),
                };
                if let Err(e) = &res {
                    self.set_poison(format!("raft log truncation failed: {e}"));
                }
                let _ = done.send(res);
            }
            Cmd::Persist { state, done } => {
                let tp = std::time::Instant::now();
                let _tp = scopeguard_max(tp);
                self.drain_syncer();
                let res = match self.poisoned() {
                    Some(why) => Err(io::Error::other(why)),
                    None => serde_json::to_vec(&state)
                        .map_err(io::Error::other)
                        .and_then(|b| write_atomic(&self.state_dir, STATE_FILE, &b)),
                };
                if let Err(e) = &res {
                    self.set_poison(format!("raft state write failed: {e}"));
                }
                let _ = done.send(res);
            }
            Cmd::Committed { committed } => self.write_committed(committed),
        }
    }

    /// The commit point, in place and without fsync (see the module header),
    /// after every group already written is durable. Never once the writer
    /// has failed: the group the point covers may not be on disk, and a
    /// point past the log stopped nodes from starting again (2026-11-15, a
    /// full disk).
    fn write_committed(&mut self, committed: Option<LogId>) {
        if self.poisoned().is_some() {
            return;
        }
        let _ = self.sync_tx.send(SyncMsg::Committed(committed));
    }
}

/// DIAG: records the persist duration when dropped.
struct PersistTimer(std::time::Instant);
impl Drop for PersistTimer {
    fn drop(&mut self) {
        crate::rsm::dbgctr::max(
            &crate::rsm::dbgctr::C.writer_persist_max_us,
            self.0.elapsed().as_micros() as u64,
        );
    }
}
fn scopeguard_max(t: std::time::Instant) -> PersistTimer {
    PersistTimer(t)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_log_cache_default_fits_the_node() {
        let mib = 1u64 << 20;
        assert_eq!(default_cache_cap(6 << 30), 512 * mib, "prod: as before");
        assert_eq!(default_cache_cap(2 << 30), 2048 * mib / 100 * 10);
        assert_eq!(default_cache_cap(512 * mib), 64 * mib);
    }

    /// 2.12 W2: a log writer the operating system refused a write
    /// (`Too many open files`, a full disk) ends the process with 75 to be
    /// started again, instead of staying up stuck (2026-11-30: three brokers
    /// stuck until a manual restart). A poison for another cause does not.
    #[test]
    fn a_log_writer_refused_by_the_os_exits_to_be_restarted() {
        crate::rsm::fatal::act_as_binary_for_test(true);
        let _ = crate::rsm::fatal::take_exit_for_test();
        let poison: Poison = Default::default();
        set_poison(
            &poison,
            format!(
                "raft log write failed: {}",
                std::io::Error::from_raw_os_error(libc::EMFILE)
            ),
        );
        assert_eq!(crate::rsm::fatal::take_exit_for_test(), Some(75));
        assert!(poison.lock().unwrap().is_some(), "still poisoned");
        // Once: a second failure of a poisoned writer changes nothing.
        set_poison(
            &poison,
            "raft log fsync failed: No space left on device".into(),
        );
        assert_eq!(crate::rsm::fatal::take_exit_for_test(), None);
        let other: Poison = Default::default();
        set_poison(&other, "raft log writer: the syncer is gone".into());
        assert_eq!(crate::rsm::fatal::take_exit_for_test(), None);
    }

    fn scratch(tag: &str) -> PathBuf {
        use std::sync::atomic::AtomicU64;
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let dir = std::env::temp_dir().join(format!(
            "queen-raft-log-{tag}-{}-{}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).expect("scratch dir");
        dir
    }

    fn open(dir: &Path, durable: u64) -> Opened {
        LogStore::open(OpenCfg {
            qlog_root: dir.join("qlog"),
            qopts: QLogOptions::testing(1 << 20),
            state_dir: dir.join("raft"),
            lookup: Arc::new(|_| Ok(None)),
            durable_index: durable,
            applied: None,
            qlog_durable_index: 0,
            qlog_tail: Box::new(|_| Ok(None)),
            poison: Arc::new(Mutex::new(None)),
            cache_cap: 1 << 30,
            cluster_version: None,
            warm: crate::rsm::replicator::local::QlogWarm::none(),
        })
        .expect("open the log")
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_purge_returns_at_once_and_its_point_is_durable_behind_it() {
        use openraft::type_config::TypeConfigExt;
        let dir = scratch("purge");
        let opened = open(&dir, 0);
        let mut log = opened.store.clone();
        let entries: Vec<REntry> = (0..20)
            .map(|i| REntry {
                log_id: log_id(1, i),
                payload: EntryPayload::Blank,
            })
            .collect();
        let (tx, rx) = TypeConfig::oneshot();
        log.append(entries, IOFlushed::signal(tx)).await.unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(20), rx)
            .await
            .expect("flushed within 20 s")
            .unwrap()
            .unwrap();
        // The store made everything durable: only the purge point holds the
        // retention floor back.
        log.gate().durable(21);

        log.purge(log_id(1, 9)).await.expect("purge");
        let st = log.get_log_state().await.unwrap();
        assert_eq!(
            st.last_purged_log_id,
            Some(log_id(1, 9)),
            "in memory at once"
        );
        assert!(
            log.cached_range(0, 10).is_empty(),
            "purged entries leave memory"
        );
        log.purge(log_id(1, 14)).await.expect("purge");

        // Closing waits for the purge persister: the point is durable, and
        // the retention floor passed it only then.
        log.close();
        drop(log);
        let persisted: Option<LogId> =
            serde_json::from_slice(&fs::read(dir.join("raft").join(PURGED_FILE)).unwrap()).unwrap();
        assert_eq!(persisted, Some(log_id(1, 14)));
        assert_eq!(
            opened.reader.recovery_floor(),
            15,
            "min(durable 21, purged 15)"
        );
        drop(opened);

        // A reopen starts after it.
        let again = open(&dir, 21);
        let st = again.store.clone().get_log_state().await.unwrap();
        assert_eq!(st.last_purged_log_id, Some(log_id(1, 14)));
        again.store.close();
        drop(again);
        let _ = fs::remove_dir_all(&dir);
    }

    /// Append `entries` and wait until they are on disk.
    async fn append_and_wait(log: &mut LogStore, entries: Vec<REntry>) {
        use openraft::type_config::TypeConfigExt;
        let (tx, rx) = TypeConfig::oneshot();
        log.append(entries, IOFlushed::signal(tx)).await.unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(20), rx)
            .await
            .expect("flushed within 20 s")
            .unwrap()
            .unwrap();
    }

    /// A log with the entries `0..20`, on disk.
    async fn twenty(tag: &str) -> (PathBuf, Opened) {
        let dir = scratch(tag);
        let opened = open(&dir, 0);
        append_and_wait(&mut opened.store.clone(), blanks(0, 20)).await;
        (dir, opened)
    }

    fn indexes(es: Vec<REntry>) -> Vec<u64> {
        es.iter().map(|e| e.log_id.index).collect()
    }

    /// A replication stream that asks for a purged entry is refused, never
    /// answered with the entries after it (openraft would send them after the
    /// entry before the first one it asked for: a hole) nor with nothing
    /// (openraft would send a heartbeat instead, and again). Other readers
    /// still get what the log holds of their range, from memory or from disk.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_replication_read_of_a_purged_entry_is_an_error() {
        crate::rsm::fatal::act_as_binary_for_test(true);
        let _ = crate::rsm::fatal::take_exit_for_test();
        let (dir, opened) = twenty("repl-read").await;
        let mut log = opened.store.clone();
        assert_eq!(
            indexes(log.limited_get_log_entries(5, 13).await.unwrap()),
            (5..13).collect::<Vec<_>>()
        );

        log.purge(log_id(1, 9)).await.expect("purge");
        for from_disk in [false, true] {
            if from_disk {
                // Applied and replicated everywhere: out of memory.
                log.evict(19, 19);
                assert_eq!(log.cached().0, 0);
            }
            for (start, end) in [(5, 13), (9, 13), (5, 9), (0, 1)] {
                let refused = log.limited_get_log_entries(start, end).await;
                let why = refused.expect_err("a purged entry").to_string();
                assert!(
                    why.contains(&format!("{start}..{end}")) && why.contains("purged below 10"),
                    "from disk: {from_disk}: {why}"
                );
                // openraft stops this node's raft on it: a broker starts again.
                assert_eq!(crate::rsm::fatal::take_exit_for_test(), Some(75));
            }
            assert_eq!(
                indexes(log.limited_get_log_entries(10, 13).await.unwrap()),
                vec![10, 11, 12],
                "from disk: {from_disk}"
            );
            assert_eq!(
                indexes(log.limited_get_log_entries(15, 64).await.unwrap()),
                (15..20).collect::<Vec<_>>()
            );
            // The apply path and the standby link read what is left.
            assert_eq!(
                indexes(log.try_get_log_entries(5..13).await.unwrap()),
                vec![10, 11, 12]
            );
            assert_eq!(crate::rsm::fatal::take_exit_for_test(), None);
        }
        log.close();
        drop(log);
        drop(opened);
        let _ = fs::remove_dir_all(&dir);
    }

    /// Nothing is an answer, not an error, when nothing was asked for, and to a
    /// stream of a leader that is none any more: the next leader had this node
    /// drop the end of its log, which that stream was about to read. An error
    /// would stop the node.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_replication_read_beyond_the_logs_end_gets_what_is_there() {
        crate::rsm::fatal::act_as_binary_for_test(true);
        let _ = crate::rsm::fatal::take_exit_for_test();
        let (dir, opened) = twenty("repl-read-end").await;
        let mut log = opened.store.clone();
        log.purge(log_id(1, 9)).await.expect("purge");
        for at in [0, 5, 12, 40] {
            let none = log.limited_get_log_entries(at, at).await.unwrap();
            assert!(none.is_empty(), "nothing asked for at {at}");
        }
        log.truncate_after(Some(log_id(1, 14)))
            .await
            .expect("truncate");
        for start in [15, 17, 20] {
            let gone = log.limited_get_log_entries(start, 25).await.unwrap();
            assert!(gone.is_empty(), "from {start}");
        }
        assert_eq!(
            indexes(log.limited_get_log_entries(13, 20).await.unwrap()),
            vec![13, 14]
        );
        assert_eq!(crate::rsm::fatal::take_exit_for_test(), None);
        log.close();
        drop(log);
        drop(opened);
        let _ = fs::remove_dir_all(&dir);
    }

    /// The end of the log is cut under a read that has begun: what a node that
    /// led reads for a stream openraft has closed, while the next leader has it
    /// drop those entries. After a restart they are in memory without their
    /// payloads, which are in the queue logs the cut takes them from. The read
    /// has nothing then, also once the next leader's entries are in their
    /// place; an error would stop a healthy node.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_replication_read_that_a_cut_overtook_is_no_error() {
        let (dir, opened) = twenty("repl-read-cut").await;
        let mut log = opened.store.clone();
        log.inner.mem.lock().unwrap().cache.insert(
            15,
            REntry {
                log_id: log_id(1, 15),
                payload: EntryPayload::Normal(AppEntry::recovered(Arc::new(Entry::noop()))),
            },
        );
        let plan = log.plan_read(15, 20);
        let cuts = plan.cuts;
        log.truncate_after(Some(log_id(1, 14)))
            .await
            .expect("truncate");
        let why = log.fetch(plan).expect_err("entry 15 is gone").to_string();
        assert!(why.contains("payload-free"), "{why}");
        let nothing = |log: &LogStore| {
            let read = Err(io::Error::other(why.clone()));
            let got = log.stream_answer(15, 20, cuts, read);
            assert!(matches!(&got, Ok(es) if es.is_empty()), "{got:?}");
        };
        nothing(&log);
        append_and_wait(&mut log, blanks_of(2, 15, 25)).await;
        nothing(&log);
        log.close();
        drop(log);
        drop(opened);
        let _ = fs::remove_dir_all(&dir);
    }

    /// An entry the log should hold and does not is an error, not a purged one
    /// and never an empty answer. What the operating system refused is an error
    /// a broker starts again on, as for a write.
    #[test]
    fn a_replication_read_that_failed_is_an_error() {
        crate::rsm::fatal::act_as_binary_for_test(true);
        let _ = crate::rsm::fatal::take_exit_for_test();
        for (errno, code) in [(libc::EMFILE, Some(75)), (libc::ENOENT, None)] {
            let e = NoRead::Failed(io::Error::from_raw_os_error(errno)).stop();
            assert_eq!(e.raw_os_error(), Some(errno));
            assert_eq!(crate::rsm::fatal::take_exit_for_test(), code, "{e}");
        }
        let dir = scratch("repl-read-hole");
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let opened = open(&dir, 0);
            let mut log = opened.store.clone();
            append_and_wait(&mut log, blanks(10, 20)).await;
            let e = log.limited_get_log_entries(5, 13).await;
            let why = e.expect_err("entry 5 is not in the log").to_string();
            assert!(!why.contains("purged"), "{why}");
            log.close();
        });
        assert_eq!(crate::rsm::fatal::take_exit_for_test(), None);
        let _ = fs::remove_dir_all(&dir);
    }

    fn blanks(from: u64, to: u64) -> Vec<REntry> {
        blanks_of(1, from, to)
    }

    fn blanks_of(term: u64, from: u64, to: u64) -> Vec<REntry> {
        (from..to)
            .map(|i| REntry {
                log_id: log_id(term, i),
                payload: EntryPayload::Blank,
            })
            .collect()
    }

    /// 2026-11-15, the Jepsen disk-full tests: a node a full disk had stopped
    /// refused to start again, every time ("raft storage failed to open: ...
    /// Failed to get log entries, expected index: [12651, 12715), got
    /// [Some(12651), Some(12661))"). Its saved commit point (12714) was past
    /// the last entry on disk (12661), and openraft re-applies up to it at
    /// start. The point is only a hint: past the log, it reads as unknown,
    /// and the leader says it again.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_commit_point_past_the_last_entry_reads_as_unknown() {
        use openraft::type_config::TypeConfigExt;
        let dir = scratch("commit-past");
        let opened = open(&dir, 0);
        let mut log = opened.store.clone();
        let (tx, rx) = TypeConfig::oneshot();
        log.append(blanks(0, 10), IOFlushed::signal(tx))
            .await
            .unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(20), rx)
            .await
            .expect("flushed within 20 s")
            .unwrap()
            .unwrap();
        log.close();
        drop(log);
        opened.writer.join().expect("the writer stops");

        let save = |c: Option<LogId>| {
            let mut b = serde_json::to_vec(&c).unwrap();
            b.push(b'\n');
            fs::write(dir.join("raft").join(COMMITTED_FILE), b).unwrap();
        };
        // What the full disk left: the point at entry 50, the log at 9.
        save(Some(log_id(1, 50)));
        let again = open(&dir, 0);
        let mut log = again.store.clone();
        assert_eq!(
            log.get_log_state().await.unwrap().last_log_id,
            Some(log_id(1, 9))
        );
        assert_eq!(
            log.read_committed().await.unwrap(),
            None,
            "a commit point past the last entry reads as unknown"
        );
        log.close();
        drop(log);
        again.writer.join().expect("the writer stops");

        // A point inside the log is kept as it was saved.
        save(Some(log_id(1, 7)));
        let third = open(&dir, 0);
        let mut log = third.store.clone();
        assert_eq!(log.read_committed().await.unwrap(), Some(log_id(1, 7)));
        log.close();
        drop(log);
        third.writer.join().expect("the writer stops");
        let _ = fs::remove_dir_all(&dir);
    }

    /// The cause of it: a group failed to reach the disk (a full disk; here
    /// an entry the writer cannot write, which fails the group the same way)
    /// and the writer still saved the commit point that came after it, past
    /// the last entry on disk. Once the log writer has failed, no commit
    /// point is saved.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn no_commit_point_is_saved_once_the_log_writer_failed() {
        use openraft::type_config::TypeConfigExt;
        // A full group keeps the writer busy while the failing entry and its
        // commit point queue up behind it. If the writer is faster and fails
        // the entry first, the point is refused at the door and the case did
        // not happen: try again.
        let n = GROUP_MAX_ENTRIES as u64;
        for attempt in 0..20 {
            let dir = scratch("commit-poison");
            let opened = open(&dir, 0);
            let mut log = opened.store.clone();
            let (tx1, rx1) = TypeConfig::oneshot();
            log.append(blanks(0, n), IOFlushed::signal(tx1))
                .await
                .unwrap();
            let bad = REntry {
                log_id: log_id(1, n),
                payload: EntryPayload::Normal(AppEntry::recovered(Arc::new(Entry::new(0, 0, 0)))),
            };
            let (tx2, rx2) = TypeConfig::oneshot();
            let queued = log.append(vec![bad], IOFlushed::signal(tx2)).await.is_ok()
                && log.save_committed(Some(log_id(1, n))).await.is_ok();
            let first = tokio::time::timeout(std::time::Duration::from_secs(20), rx1)
                .await
                .expect("answered within 20 s")
                .unwrap();
            let second = tokio::time::timeout(std::time::Duration::from_secs(20), rx2)
                .await
                .expect("answered within 20 s")
                .unwrap();
            log.close();
            drop(log);
            opened.writer.join().expect("the writer stops");
            let saved = read_committed(&dir.join("raft"));
            let _ = fs::remove_dir_all(&dir);
            if !queued {
                continue;
            }
            assert!(
                second.is_err(),
                "the entry without payloads failed its group (attempt {attempt})"
            );
            assert!(
                saved.is_none_or(|c| c.index < n),
                "commit point {saved:?} saved past the last entry on disk ({})",
                n - 1
            );
            // The writer can fail the entry before the full group's fsync is
            // done, and then fails that group too (a poisoned writer vouches
            // for nothing more): nothing reached the disk, no point was saved
            // past it, but the case looked for is a durable group under the
            // point. Seen on CI 2026-11-16 (attempt 0). Try again.
            if first.is_err() {
                continue;
            }
            return;
        }
        panic!("in 20 attempts the commit point never queued before the failure");
    }
}
