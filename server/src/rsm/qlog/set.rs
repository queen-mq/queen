//! `rsm/qlog/set.rs` — the applier-owned per-queue [`QLog`] registry and the
//! cloneable [`QLogReader`] the facade + planner read through
//! (`ALICE_PGLESS_NEWARCH.md` §1–§5, Phase A1 write / Phase A2 read).
//!
//! # A1 write, A2 read
//!
//! A0 built the per-queue store ([`QLog`]); A1 made this registry SHADOW-write
//! every `Append` a second time (behind `QUEEN_RAFT_QLOG`, default off) into its
//! queue's log, alongside the still-authoritative segment write. A2 switches the
//! READS over: with the knob on, the pop payload read and the
//! `DEDUP_INDEX=segment` dedup authority read from the queue log instead of the
//! `.seg` files and the LMDB keyspaces. The segments and the raft-log blob are
//! still written (removed in A3), so off-vs-on stays behaviourally identical.
//!
//! # The single writer, and the concurrent readers
//!
//! One [`QLog`] per queue, opened under `<data_dir>/qlog/q<queue_id>/` (sibling
//! to `seg/`, `log/`, `store/`). The applier is the SINGLE writer (`buffer` +
//! `flush`, on the apply thread), exactly as it is the single writer of
//! [`crate::rsm::segments::Segments`]. But the READS run on OTHER threads — the
//! pop render on the blocking pool, the dedup probe on the batcher — so each
//! queue's [`QLog`] lives behind an `RwLock`, and the map of them behind another,
//! shared with a cloneable [`QLogReader`] the way `Segments::reader()` shares the
//! segment file set. A write takes the queue's write lock only for its one
//! `append_group` (one `write` + one fsync); a read takes the read lock.
//!
//! # Reopen on restart (A2)
//!
//! [`QLogSet::reopen_all`] discovers every existing `q<id>/` directory at
//! `Applier::open` and reopens it ([`QLog::open`] — torn-tail truncate + `.qidx`
//! rebuild), so a reopened node serves reads from the qlog immediately, before
//! any new append. A genuinely new queue is still opened lazily on its first
//! flush; A0's `QLog::open` reopens an existing directory rather than
//! `create_new`-colliding with it, so the lazy path and the reopen path share one
//! constructor.
//!
//! # An `Append` is buffered, written per entry, fsync'd per durable point
//!
//! An `Append` is [`QLogSet::buffer`]ed — copied into an owned record keyed by
//! its queue — during `apply`, because the effect's `hashes`/`blob` borrow the
//! entry and are freed when `apply` returns. [`QLogSet::flush`] then drains each
//! queue's buffer into ONE [`QLog::write_group`] (a `write`, NO fsync) at the END
//! of that entry's apply — right after `segments.flush_writes`, before the leader
//! answers. That per-entry write is the A2 read invariant: the leader answers a
//! pop right after apply, and a pop can claim (through the overlay) an offset an
//! in-flight push appended in the SAME uncommitted commit window, so the record
//! MUST be readable from the qlog the moment the entry is applied — not one store
//! commit later. The segment path does exactly this (`flush_writes` per entry).
//! [`QLogSet::sync`] fsyncs the queues written since the last durable point, so
//! the barrier stays batched, the qlog twin of the segment durable point.
//!
//! # Determinism (I2)
//!
//! Nothing here reads a clock, the environment or randomness. `seq` and
//! `created_at_us` are the leader's inputs (from the entry/effect); `queue_id`
//! is a stable [`xxhash_rust::xxh3`] of `(tenant, queue)` (see
//! [`QLogSet::queue_id_of`]) — the same shape `planner::bucket_of` uses. The
//! queue id is node-local anyway (it only names a directory, never replicated
//! state), but keeping it a pure function of the two names keeps the shadow
//! path free of any environment the I2 deny-gate forbids.

use std::collections::BTreeMap;
use std::io;
use std::os::unix::fs::FileExt;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, RwLock};

use crate::rsm::qlog::{
    record, BandFrame, CommittedFrame, EntryPart, EntryRecord, FileReads, OwnedRecord, QLog,
    QLogOptions, ReclaimProgress, RecordInput, WriteRecord,
};

/// How the log writer lays an entry's payload-free record across the logs its
/// effects touch (`QUEEN_QLOG_ENTRY_LAYOUT`). Node-local and read-compatible
/// both ways: the readers accept either layout, mixed in one directory, so the
/// knob may flip on a live data directory (a binary WITHOUT stub support must
/// not open a directory written with `stub`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum EntryLayout {
    /// Every touched log gets the whole record (Phase C as built): an entry
    /// costs `touched logs × its bytes` — bytes grow like queues² per cycle
    /// (PLAN_QLOG_ENTRY_BYTES.md §1).
    Copies,
    /// The lowest touched log id gets the whole record, every other touched
    /// log a 61-byte stub ([`record::REC_ENTRY_STUB`]): an entry costs its bytes
    /// once plus 61 bytes per extra log. Same logs, same fsyncs, same rule.
    #[default]
    Stub,
}

impl EntryLayout {
    /// `QUEEN_QLOG_ENTRY_LAYOUT`: `copies`, anything else (or unset) `stub`.
    pub fn from_env() -> EntryLayout {
        match std::env::var("QUEEN_QLOG_ENTRY_LAYOUT") {
            Ok(v) if matches!(v.trim().to_ascii_lowercase().as_str(), "copies" | "copy") => {
                EntryLayout::Copies
            }
            _ => EntryLayout::Stub,
        }
    }
}

/// One seq's parts across the logs, as [`EntryMerge`] has seen them.
struct Parts {
    /// `(copies, term, now_us)` of the first part seen: every part must agree.
    head: (u32, u64, i64),
    full: Option<EntryRecord>,
    /// `(digest, len)` of every stub seen, checked against the whole record.
    stubs: Vec<(u64, u32)>,
    /// The logs holding a part (whole or stub), in the order seen.
    logs: Vec<u64>,
}

/// What [`EntryMerge`] makes of one seq.
enum Verdict {
    /// Every part is present and they agree: the whole record, and the logs
    /// holding a part (where the entry's payload records are).
    Complete(EntryRecord, Vec<u64>),
    /// Fewer parts than `copies`: the group did not land everywhere (why).
    Incomplete(String),
}

fn disagree(seq: u64, what: &str) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        format!("the copies of entry {seq} disagree across the queue logs ({what})"),
    )
}

impl Parts {
    /// Complete, incomplete, or refused. More parts than `copies`, a stub that
    /// does not name the whole record, or every part a stub is refused: never
    /// guessed.
    fn verdict(self, seq: u64) -> io::Result<Verdict> {
        let copies = self.head.0;
        let found = self.logs.len() as u32;
        if found > copies {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("entry {seq} is in {found} queue logs but was written to {copies}"),
            ));
        }
        if let Some(full) = &self.full {
            let named = (record::entry_digest(&full.entry), full.entry.len() as u32);
            if self.stubs.iter().any(|s| *s != named) {
                return Err(disagree(seq, "a stub does not name the whole record"));
            }
        }
        if found < copies {
            return Ok(Verdict::Incomplete(format!(
                "entry {seq} is incomplete: {found} of its {copies} copies survived"
            )));
        }
        match self.full {
            Some(full) => Ok(Verdict::Complete(full, self.logs)),
            None => Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("entry {seq}: all {copies} of its parts are stubs; no log holds the whole record"),
            )),
        }
    }
}

/// The merge [`QLogSet::scan_entries`] and [`QLogReader::entry_records_range`]
/// share: every log's entry parts, by seq, checked for agreement as they come.
#[derive(Default)]
struct EntryMerge {
    by_seq: BTreeMap<u64, Parts>,
}

impl EntryMerge {
    fn add(&mut self, log: u64, part: EntryPart) -> io::Result<()> {
        let seq = part.seq();
        let head = part.head();
        let p = self.by_seq.entry(seq).or_insert_with(|| Parts {
            head,
            full: None,
            stubs: Vec::new(),
            logs: Vec::new(),
        });
        if p.head != head {
            return Err(disagree(seq, "copies, term or clock"));
        }
        p.logs.push(log);
        match part {
            EntryPart::Full(r) => match &p.full {
                Some(f) if f.entry != r.entry => return Err(disagree(seq, "two whole records")),
                Some(_) => {}
                None => p.full = Some(r),
            },
            EntryPart::Stub(s) => p.stubs.push((s.digest, s.len)),
        }
        Ok(())
    }
}

/// Phase C: the reserved queue id of the SYSTEM log (`<root>/q0/`). It holds the
/// entry record of every entry whose effects touch no queue — a `Noop`, a
/// `RequestIdsExpire`, trace / flag / quota / KV / timer / streams / ephemeral
/// config writes, garbage bookkeeping — and of an entry one of whose pid-scoped
/// effects names a partition the writer cannot resolve (a deleted one). It is
/// never read by pop or dedup (no queue name maps to it:
/// [`QLogSet::queue_id_of`] never returns 0 for a real queue); recovery merges
/// it with every queue log ([`QLogSet::scan_entries`]).
pub const SYSTEM_QUEUE_ID: u64 = 0;

/// What [`QLogSet::scan_entries`] found and delivered.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct EntryScan {
    /// Entries handed to the callback: exactly `from_seq .. next_seq`, gapless,
    /// each one complete (all of its copies found, all identical).
    pub delivered: u64,
    /// The first seq NOT delivered: where the durable, acknowledgeable prefix
    /// ends. Every record at or above it belongs to a group whose fsyncs did not
    /// all land (nothing of which was acknowledged) — [`QLogSet::truncate_from`]
    /// drops it before the writer reuses those seqs.
    pub next_seq: u64,
    /// The highest entry-record seq found in any log (`0` when none).
    pub max_seq_found: u64,
    /// Distinct entries found at or above `next_seq` (the discarded tail).
    pub discarded: u64,
    /// Why the walk stopped before `max_seq_found`, if it did.
    pub stopped: Option<String>,
}

/// The shared map of per-queue logs. The applier owns the [`QLogSet`] that
/// writes them; a [`QLogReader`] clones this `Arc` and reads them. The outer
/// `RwLock` guards the MAP (opens/removes, rare, apply-thread only); each inner
/// `RwLock` guards ONE queue's [`QLog`] (its writes are the applier's, its reads
/// the pool's / the batcher's).
type SharedLogs = Arc<RwLock<BTreeMap<u64, Arc<RwLock<QLog>>>>>;

/// Per-log read-cache handles mirrored alongside [`SharedLogs`] so committed
/// write-throughs and RAM-hit pops reach the global hash cache without
/// acquiring a log's `RwLock` (zero contention with `QLog` writers).
type SharedCaches = Arc<RwLock<BTreeMap<u64, Arc<super::ReadCache>>>>;

#[derive(Default)]
struct SharedTotals {
    files: AtomicU64,
    bytes: AtomicU64,
}

fn replace_total(total: &AtomicU64, before: u64, after: u64) {
    if after >= before {
        total.fetch_add(after - before, Ordering::AcqRel);
    } else {
        total.fetch_sub(before - after, Ordering::AcqRel);
    }
}

/// One `Append` buffered until the next flush, OWNING its bytes.
///
/// The effect's `hashes`/`blob` are borrowed from the entry and go away when
/// `apply` returns; the flush that writes them runs later (at a commit or a
/// durable point), so the buffer keeps its own copies. Bounded by one
/// store-commit window's worth of appends (the flush drains it every commit).
struct Buffered {
    seq: u64,
    pid: u64,
    base_offset: u64,
    count: u32,
    created_at_us: i64,
    hashes: Vec<u8>,
    payload: Vec<u8>,
}

/// The per-queue [`QLog`] registry (Phase A1 shadow write / A2 read). One
/// instance per applier; the write methods take `&mut self` (the applier is the
/// single writer). Reads go through a [`QLogReader`] clone, off other threads.
pub struct QLogSet {
    /// `<data_dir>/qlog`. Each queue's files live under `q<queue_id>/` below it.
    root: PathBuf,
    /// Roll size + fsync mode, mirrored from the segment writer's options so the
    /// shadow rolls and fsyncs on the same terms the authoritative store does.
    opts: QLogOptions,
    /// One open log per queue id, shared with every [`QLogReader`].
    logs: SharedLogs,
    /// Per-log [`super::ReadCache`] handles mirrored from [`Self::logs`].
    caches: SharedCaches,
    /// Records buffered within ONE entry, per queue id. Drained (written to the
    /// file + index) at the end of that entry's apply by [`QLogSet::flush`], so a
    /// record is readable before the leader answers. Apply-thread only.
    pending: BTreeMap<u64, Vec<Buffered>>,
    /// Queue ids written since the last [`QLogSet::sync`]: their active file has
    /// an un-fsync'd tail, fsync'd together at the durable point. Apply-thread
    /// only.
    dirty: std::collections::BTreeSet<u64>,
    /// A3a durable index (`ALICE_PGLESS_NEWARCH.md` §5). The highest record `seq`
    /// (the leader's order stamp = the entry index) that [`QLogSet::flush`] has
    /// written to a file (page cache), across every queue. Apply-thread only.
    written_seq: u64,
    /// The highest `seq` that [`QLogSet::sync`] has made DURABLE (fsync'd). Every
    /// queue [`QLogSet::flush`] wrote is marked `dirty` and [`QLogSet::sync`]
    /// fsyncs all of them, so once a sync returns every written record is on the
    /// platter and this equals `written_seq`. The applier records it into the
    /// store (`meta::QLOG_DURABLE_INDEX`) in the SAME commit that follows the
    /// sync, so recovery can reconcile the qlog's durable tail against it.
    durable_seq: u64,
    /// Phase C recovery floor, shared with every log this set opens and with
    /// every [`QLogReader`]: no file holding a record with `seq >` it is ever
    /// unlinked ([`QLog::unlink_dead_files`]). `0` until someone raises it (so a
    /// fresh set deletes nothing); the `LocalReplicator` seeds it with the
    /// store's durable index at open and raises it at every durable point.
    floor: Arc<AtomicU64>,
    /// Files / valid bytes across every open log (the replicator's `log_files` /
    /// `log_bytes` metrics once the queue logs are the WAL). Shared with the
    /// maintenance reader because retention may compact a log off the writer
    /// thread.
    totals: Arc<SharedTotals>,
    /// Fair starting point for the globally bounded local-GC step.
    reclaim_queue_cursor: Arc<AtomicU64>,
    /// The last retention pass left work: it ran out of budget, or rewrote a
    /// file and may find more ([`QLogReader::reclaim_backlog`]).
    reclaim_backlog: Arc<AtomicBool>,
    /// While non-zero, retention unlinks and rewrites nothing
    /// ([`QLogReader::pause_reclaim`]): a snapshot is linking the files.
    reclaim_paused: Arc<AtomicU64>,
    /// Per-file retention progress, kept by the readers the retention pass
    /// uses ([`QLogReader::reclaim_log`]).
    reclaim_state: Arc<std::sync::Mutex<ReclaimState>>,
    /// How many LANES each queue's records are split into: a partition's
    /// records live in its lane's log ([`QLogSet::log_id_for`]), and the lanes
    /// of one group are written in parallel. Fixed when the directory is
    /// created (`qlog/LANES`); shared with every reader.
    lanes: Arc<AtomicU64>,
    /// How many SHARED logs the queues are spread over (`0` = one log per
    /// queue): a queue's records live in shared log `queue_id % shards`
    /// ([`route_log`]). Fixed when the directory is created (`qlog/SHARDS`);
    /// shared with every reader.
    shards: Arc<AtomicU64>,
    /// When the writer last ran [`QLogSet::idle_pass`].
    idle_at: Option<std::time::Instant>,
    /// Where the next [`QLogSet::idle_pass`] resumes (a log id).
    idle_cursor: u64,
    /// Directories of logs the idle pass retired ([`retire_dir`]) and could
    /// not delete at once: tried again at each pass.
    retired: Vec<PathBuf>,
    /// The fsync'd tail of every log a sync covered, for the applier to record
    /// ([`QLogSet::track_tails`]); `None` when nobody records them.
    tails: Option<Arc<QlogTails>>,
}

/// Per queue log, the `seq`s its fsyncs made durable, waiting for their
/// entries to be applied: the applier records each log's tail at its durable
/// points (`meta::qlog_tail_key`), and a reopen refuses a log that comes back
/// shorter ([`QLogSet::check_tails`]) — a log truncated inside acknowledged
/// records, which the set-wide tail check cannot see while another log is
/// complete (Jepsen P6, `repro/qlog-bitflip-hole.sh cut`). Only applied `seq`s
/// are recorded: a follower's unapplied suffix may still be cut by Raft.
#[derive(Debug, Default)]
pub struct QlogTails {
    synced: std::sync::Mutex<BTreeMap<u64, std::collections::VecDeque<u64>>>,
    /// Every record at or below this `seq`, in every log, is fsync'd: the
    /// writer hands its groups to one syncer in order, and each sync covers
    /// every log the groups since the last one wrote. The durable point waits
    /// on it ([`QlogTails::wait_synced`]).
    through: std::sync::Mutex<Through>,
    moved: std::sync::Condvar,
}

#[derive(Debug, Default)]
struct Through {
    seq: u64,
    /// A sync failed: what was written after the last good one is not
    /// durable, and no later sync will say otherwise (the writer stops).
    failed: Option<String>,
}

impl QlogTails {
    /// A sync made `(log, seq)` durable for each pair, and every record
    /// through `through` in every log.
    fn note_synced(&self, pairs: &[(u64, u64)], through: u64) {
        let mut g = self.synced.lock().expect("qlog tails");
        for (log, seq) in pairs {
            let q = g.entry(*log).or_default();
            if q.back().is_none_or(|b| b < seq) {
                q.push_back(*seq);
            }
        }
        drop(g);
        let mut t = self.through.lock().expect("qlog tails");
        if through > t.seq {
            t.seq = through;
            self.moved.notify_all();
        }
    }

    fn note_failed(&self, why: String) {
        let mut t = self.through.lock().expect("qlog tails");
        t.failed.get_or_insert(why);
        self.moved.notify_all();
    }

    /// Block until every record through `seq` is fsync'd; a failed sync short
    /// of it is the error. Apply runs an entry once it is WRITTEN, before its
    /// fsync (`log_store::Written`), so a durable point that recorded the
    /// store's image of the entries through `seq` without this could land
    /// ahead of the log on the platter: after a power loss the node would
    /// refuse to boot (the log behind `meta::QLOG_DURABLE_INDEX`).
    pub fn wait_synced(&self, seq: u64) -> io::Result<()> {
        let mut t = self.through.lock().expect("qlog tails");
        loop {
            if t.seq >= seq {
                return Ok(());
            }
            if let Some(why) = &t.failed {
                return Err(io::Error::other(format!(
                    "the queue logs are fsync'd through {} of {seq}: a sync failed: {why}",
                    t.seq
                )));
            }
            t = self.moved.wait(t).expect("qlog tails");
        }
    }

    /// The tails the applied index `upto` makes permanent: per log, the
    /// highest synced `seq` at or below it.
    pub fn take_committed(&self, upto: u64) -> Vec<(u64, u64)> {
        let mut g = self.synced.lock().expect("qlog tails");
        let mut out = Vec::new();
        g.retain(|log, q| {
            let mut last = None;
            while q.front().is_some_and(|s| *s <= upto) {
                last = q.pop_front();
            }
            if let Some(s) = last {
                out.push((*log, s));
            }
            !q.is_empty()
        });
        out
    }

    /// Raft cut every log at `cut`: synced `seq`s at or above it are gone, and
    /// the entries written there next are not fsync'd yet.
    fn truncate_from(&self, cut: u64) {
        let mut g = self.synced.lock().expect("qlog tails");
        g.retain(|_, q| {
            while q.back().is_some_and(|s| *s >= cut) {
                q.pop_back();
            }
            !q.is_empty()
        });
        drop(g);
        let mut t = self.through.lock().expect("qlog tails");
        if t.seq >= cut {
            t.seq = cut.saturating_sub(1);
        }
    }
}

/// The file under the queue-log root that fixes the directory's lane count.
pub const LANES_FILE: &str = "LANES";

/// The most lanes a directory may have.
pub const MAX_LANES: u64 = 64;

/// `QUEEN_QLOG_LANES`: how many queue-log lanes a NEW data directory gets
/// (default 1). An existing directory keeps the count it was created with.
/// Separate from the planner's lanes (`QUEEN_LANES`): every lane log a group
/// touches is one more fsync per group, which on a single disk costs more than
/// the parallel write gains unless the device has the IOPS to spare.
pub fn lanes_from_env() -> u64 {
    std::env::var("QUEEN_QLOG_LANES")
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .unwrap_or(1)
        .clamp(1, MAX_LANES)
}

/// The file under the queue-log root that fixes the directory's SHARED-log
/// count ([`QLogSet::shards`]).
pub const SHARDS_FILE: &str = "SHARDS";

/// The most shared logs a directory may have.
pub const MAX_SHARDS: u64 = 4096;

/// `QUEEN_QLOG_SHARDS`: how many SHARED logs a NEW data directory gets
/// (default 0 = one log per queue, the layout before shared logs). With `K > 0`
/// every queue's records go to shared log `queue_id % K`, so a group fsyncs at
/// most `K` logs however many queues it touches — the per-queue fsync fan-out
/// is what collapsed 10,000 single-partition queues on one node while one
/// queue with 10,000 partitions (one log) stayed at ~10 ms. An existing
/// directory keeps the layout it was created with.
pub fn shards_from_env() -> u64 {
    std::env::var("QUEEN_QLOG_SHARDS")
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .unwrap_or(0)
        .min(MAX_SHARDS)
}

/// The log id of shared log `shard`. `0` is the system log and `1` only ever a
/// remapped queue id in a per-queue directory, so shared logs start at 2.
pub fn shard_log_id(shard: u64) -> u64 {
    2 + shard
}

/// The log holding partition `pid` of queue `queue_id`: the queue's shared log
/// when the directory has shards, else the partition's lane log of the queue.
pub fn route_log(queue_id: u64, pid: u64, lanes: u64, shards: u64) -> u64 {
    if shards > 0 {
        shard_log_id(queue_id % shards)
    } else {
        lane_log_id(queue_id, pid % lanes.max(1))
    }
}

/// The log holding a queue's partition-less records (catalog, groups, DLQ
/// entry parts): the queue's shared log, or its lane-0 log (the queue id).
pub fn route_queue_log(queue_id: u64, shards: u64) -> u64 {
    if shards > 0 {
        shard_log_id(queue_id % shards)
    } else {
        queue_id
    }
}

/// The rewrite threshold shared logs get unless `QUEEN_QLOG_COMPACT_MIN_DEAD_PCT`
/// says otherwise: a shared file mixes queues whose messages die at different
/// times, so it is copied forward only once half of it is dead.
pub const SHARED_COMPACT_MIN_DEAD_PCT: u8 = 50;

/// `QUEEN_QLOG_SEAL_AGE_S` (default 600, 0 = never): an active file holding
/// data this old is sealed by the writer's idle pass so retention can reclaim
/// it ([`QLogSet::idle_pass`]).
pub fn seal_age_from_env() -> std::time::Duration {
    std::time::Duration::from_secs(
        std::env::var("QUEEN_QLOG_SEAL_AGE_S")
            .ok()
            .and_then(|v| v.trim().parse::<u64>().ok())
            .unwrap_or(600),
    )
}

/// How often the writer runs [`QLogSet::idle_pass`].
const IDLE_PASS_EVERY: std::time::Duration = std::time::Duration::from_secs(5);

/// The most seals + removals one [`QLogSet::idle_pass`] does.
const IDLE_PASS_BUDGET: usize = 64;

/// A fixed pool of fsync threads ([`QLogSyncer::sync`]). A group that touched
/// many logs used to spawn one scoped thread per extra log per group: at ~1,000
/// touched logs that alone cost 22-38 ms per group even with fsync off.
struct FsyncPool {
    tx: std::sync::Mutex<std::sync::mpsc::Sender<FsyncJob>>,
}

struct FsyncJob {
    file: std::fs::File,
    mode: crate::rsm::qlog::Fsync,
    done: std::sync::mpsc::Sender<io::Result<()>>,
}

/// `QUEEN_QLOG_FSYNC_THREADS` (default 32): the pool's size.
fn fsync_pool() -> &'static FsyncPool {
    static POOL: std::sync::OnceLock<FsyncPool> = std::sync::OnceLock::new();
    POOL.get_or_init(|| {
        let n = std::env::var("QUEEN_QLOG_FSYNC_THREADS")
            .ok()
            .and_then(|v| v.trim().parse::<usize>().ok())
            .unwrap_or(32)
            .clamp(1, 1024);
        let (tx, rx) = std::sync::mpsc::channel::<FsyncJob>();
        let rx = Arc::new(std::sync::Mutex::new(rx));
        for i in 0..n {
            let rx = rx.clone();
            std::thread::Builder::new()
                .name(format!("queen-qlog-fsync-{i}"))
                .spawn(move || {
                    // W1: part of the core log sync.
                    crate::obs::panic_policy::mark_current_thread_core();
                    loop {
                        let job = {
                            let guard = rx.lock().unwrap_or_else(|e| e.into_inner());
                            guard.recv()
                        };
                        let Ok(job) = job else { return };
                        let res = crate::rsm::qlog::fsync_file(&job.file, job.mode);
                        let _ = job.done.send(res);
                    }
                })
                .expect("spawn a qlog fsync thread");
        }
        FsyncPool {
            tx: std::sync::Mutex::new(tx),
        }
    })
}

/// What one group's writes left to fsync: every log written, and the highest
/// record `seq` among them. The writer takes it ([`QLogSet::take_ticket`]); a
/// [`QLogSyncer`] fsyncs it, on another thread if the caller wants the next
/// group's writes to overlap this fsync.
#[derive(Clone, Debug, Default)]
pub struct SyncTicket {
    pub qids: Vec<u64>,
    pub seq: u64,
}

/// A cloneable handle that fsyncs the logs a [`SyncTicket`] names.
#[derive(Clone)]
pub struct QLogSyncer {
    logs: SharedLogs,
    mode: crate::rsm::qlog::Fsync,
    tails: Option<Arc<QlogTails>>,
}

/// TEST ONLY: `QUEEN_TEST_FSYNC_DELAY_MS`, a slow disk: every queue-log sync
/// waits this long before its fsync, so what apply runs on a follower is
/// written well before it is durable (the window the durable point's barrier
/// closes, [`QlogTails::wait_synced`]; Jepsen's slow-disk power loss). Read
/// once; unset or 0 is off.
fn test_fsync_delay() -> Option<std::time::Duration> {
    static DELAY: std::sync::OnceLock<Option<std::time::Duration>> = std::sync::OnceLock::new();
    *DELAY.get_or_init(|| {
        std::env::var("QUEEN_TEST_FSYNC_DELAY_MS")
            .ok()
            .and_then(|v| v.trim().parse::<u64>().ok())
            .filter(|ms| *ms > 0)
            .map(std::time::Duration::from_millis)
    })
}

impl QLogSyncer {
    /// Fsync every log in `t`, concurrently: the slowest fsync, not the sum.
    /// Each log's active file is cloned under a brief READ lock and fsynced
    /// outside any lock, so pop reads proceed during the fsync. A writer may
    /// roll a log between the clone and the fsync: the roll itself fsyncs the
    /// file it seals before it switches, so whichever file was cloned, every
    /// byte written before this call is durable when it returns.
    pub fn sync(&self, t: &SyncTicket) -> io::Result<()> {
        // Drop-behind: the bytes this sync makes durable that are also far
        // enough behind their log's end leave the page cache once it returns.
        let hot = crate::rsm::qlog::drop_behind_bytes();
        let hold = crate::rsm::qlog::hashside_hold_bytes();
        let drop_behind = hot > 0 && self.mode != crate::rsm::qlog::Fsync::Off;
        let mut drops: Vec<crate::rsm::qlog::DropJob> = Vec::new();
        let synced = (|| -> io::Result<Vec<(u64, u64)>> {
            let mut handles: Vec<std::fs::File> = Vec::with_capacity(t.qids.len());
            let mut pairs: Vec<(u64, u64)> = Vec::new();
            for qid in &t.qids {
                let arc = self
                    .logs
                    .read()
                    .expect("qlog set poisoned")
                    .get(qid)
                    .cloned();
                if let Some(log) = arc {
                    let g = log.read().expect("qlog poisoned");
                    // Under the same lock as the clone: every record up to this
                    // tail is in the cloned file or in a file its roll fsync'd.
                    let tail = g.durable_tail();
                    if let Some(f) = g.active_clone()? {
                        handles.push(f);
                        pairs.push((*qid, tail));
                        // Every byte of the log up to its end now is in the
                        // cloned file or a sealed one: clean after the fsync.
                        if drop_behind {
                            for (id, from, to) in g.take_cold_ranges(hot, hold) {
                                if let Ok(fd) = g.read_fd(id) {
                                    drops.push((fd, from, to));
                                }
                            }
                        }
                    }
                }
            }
            if let Some(d) = test_fsync_delay() {
                std::thread::sleep(d);
            }
            self.fsync_all(handles)?;
            Ok(pairs)
        })();
        if synced.is_ok() {
            crate::rsm::qlog::drop_behind_async(drops);
        }
        if let Some(tails) = &self.tails {
            match &synced {
                Ok(pairs) => tails.note_synced(pairs, t.seq),
                Err(e) => tails.note_failed(e.to_string()),
            }
        }
        synced.map(|_| ())
    }

    /// Fsync every open log, and count every record they hold as fsync'd
    /// through `seq` ([`QlogTails::wait_synced`]).
    fn sync_every_log(&self, seq: u64) -> io::Result<()> {
        let qids: Vec<u64> = self
            .logs
            .read()
            .expect("qlog set poisoned")
            .keys()
            .copied()
            .collect();
        self.sync(&SyncTicket { qids, seq })
    }

    fn fsync_all(&self, mut handles: Vec<std::fs::File>) -> io::Result<()> {
        let mode = self.mode;
        if handles.len() <= 1 {
            // The one-busy-queue case: inline, no hand-off.
            return match handles.pop() {
                Some(one) => crate::rsm::qlog::fsync_file(&one, mode),
                None => Ok(()),
            };
        }
        // Every log but the first goes to the fixed pool; this thread fsyncs
        // the first meanwhile. Still the slowest fsync, not the sum.
        let first = handles.remove(0);
        let (done_tx, done_rx) = std::sync::mpsc::channel::<io::Result<()>>();
        let mut sent = 0usize;
        let mut res: io::Result<()> = Ok(());
        {
            let pool = fsync_pool();
            let tx = pool.tx.lock().unwrap_or_else(|e| e.into_inner());
            for file in handles {
                let job = FsyncJob {
                    file,
                    mode,
                    done: done_tx.clone(),
                };
                match tx.send(job) {
                    Ok(()) => sent += 1,
                    // A dead pool (every thread gone) fsyncs here instead.
                    Err(e) => {
                        let job = e.0;
                        let r = crate::rsm::qlog::fsync_file(&job.file, job.mode);
                        if res.is_ok() {
                            res = r;
                        }
                    }
                }
            }
        }
        drop(done_tx);
        let r = crate::rsm::qlog::fsync_file(&first, mode);
        if res.is_ok() {
            res = r;
        }
        for _ in 0..sent {
            let r = done_rx
                .recv()
                .unwrap_or_else(|_| Err(io::Error::other("qlog fsync thread gone")));
            if res.is_ok() {
                res = r;
            }
        }
        res
    }
}

/// The log id of `lane` of the queue `queue_id`. Lane 0 IS the queue's id, so a
/// one-lane directory is laid out exactly as before lanes; any other lane gets
/// its own stable id (never the system log's 0).
pub fn lane_log_id(queue_id: u64, lane: u64) -> u64 {
    if lane == 0 {
        return queue_id;
    }
    let mut b = [0u8; 16];
    b[..8].copy_from_slice(&queue_id.to_le_bytes());
    b[8..].copy_from_slice(&lane.to_le_bytes());
    match xxhash_rust::xxh3::xxh3_64(&b) {
        SYSTEM_QUEUE_ID => 1,
        h => h,
    }
}

fn read_lanes_file(root: &std::path::Path) -> io::Result<Option<u64>> {
    match std::fs::read_to_string(root.join(LANES_FILE)) {
        Ok(s) => s
            .trim()
            .parse::<u64>()
            .ok()
            .filter(|n| (1..=MAX_LANES).contains(n))
            .map(Some)
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "{}: not a lane count: {s:?}",
                        root.join(LANES_FILE).display()
                    ),
                )
            }),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

impl QLogSet {
    /// A fresh registry rooted at `root` (`<data_dir>/qlog`). Opens no file yet;
    /// call [`QLogSet::reopen_all`] to pick up an existing directory's queues,
    /// and each genuinely new queue's log is created on the first flush that
    /// carries a record for it.
    pub fn new(root: PathBuf, opts: QLogOptions) -> QLogSet {
        QLogSet {
            root,
            opts,
            logs: Arc::new(RwLock::new(BTreeMap::new())),
            caches: Arc::new(RwLock::new(BTreeMap::new())),
            pending: BTreeMap::new(),
            dirty: std::collections::BTreeSet::new(),
            written_seq: 0,
            durable_seq: 0,
            floor: Arc::new(AtomicU64::new(0)),
            totals: Arc::new(SharedTotals::default()),
            reclaim_queue_cursor: Arc::new(AtomicU64::new(0)),
            reclaim_backlog: Arc::new(AtomicBool::new(false)),
            reclaim_paused: Arc::new(AtomicU64::new(0)),
            reclaim_state: Arc::default(),
            lanes: Arc::new(AtomicU64::new(1)),
            shards: Arc::new(AtomicU64::new(0)),
            idle_at: None,
            idle_cursor: 0,
            retired: Vec::new(),
            tails: None,
        }
    }

    /// Record every log's fsync'd tail from now on, for the applier to
    /// persist ([`QlogTails`]). Call before taking any [`QLogSet::syncer`].
    pub fn track_tails(&mut self) -> Arc<QlogTails> {
        self.tails.get_or_insert_with(Default::default).clone()
    }

    /// Boot, after recovery: fsync every open log and count every record as
    /// fsync'd through `seq`, the recovered tip. A `kill -9` leaves records
    /// written but not fsync'd in the page cache: readable, not yet durable,
    /// and the durable point may count only durable ones.
    pub fn sync_all_open(&self, seq: u64) -> io::Result<()> {
        self.syncer().sync_every_log(seq)
    }

    /// Every open log against the tail the store recorded for it at a durable
    /// point (`recorded`: log id -> `meta::qlog_tail_key` value). A log that
    /// reopened SHORTER lost records this node had fsync'd and applied: a
    /// truncation inside acknowledged records, which [`QLog::open_guarded`]
    /// cannot see when nothing verifies after the cut.
    pub fn check_tails(&self, recorded: impl Fn(u64) -> io::Result<Option<u64>>) -> io::Result<()> {
        let logs: Vec<(u64, u64)> = self
            .logs
            .read()
            .expect("qlog set poisoned")
            .iter()
            .map(|(id, l)| (*id, l.read().expect("qlog poisoned").durable_tail()))
            .collect();
        for (id, tail) in logs {
            if let Some(want) = recorded(id)? {
                if tail < want {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!(
                            "rsm qlog corrupt (queue log q{id}): it ends at seq {tail}, below \
                             seq {want}, which this node fsync'd and applied: acknowledged \
                             records are missing (a truncated log); refusing to start (restore \
                             this node: a cluster member rejoins from a peer once its data \
                             directory is wiped)"
                        ),
                    ));
                }
            }
        }
        Ok(())
    }

    /// This directory's lane count (1 until [`QLogSet::reopen_all`] reads it).
    pub fn lanes(&self) -> u64 {
        self.lanes.load(Ordering::Acquire)
    }

    /// Fix the lane count of a set that has not been reopened (tests, and a
    /// caller that creates a fresh directory itself).
    pub fn set_lanes(&self, n: u64) {
        self.lanes.store(n.clamp(1, MAX_LANES), Ordering::Release);
    }

    /// This directory's shared-log count (0 = one log per queue; 0 until
    /// [`QLogSet::reopen_all`] reads it).
    pub fn shards(&self) -> u64 {
        self.shards.load(Ordering::Acquire)
    }

    /// Fix the shared-log count of a set that has not been reopened (tests, and
    /// a caller that creates a fresh directory itself).
    pub fn set_shards(&self, n: u64) {
        self.shards.store(n.min(MAX_SHARDS), Ordering::Release);
    }

    /// The log that holds partition `pid`'s records in queue `queue_id`.
    pub fn log_id_for(&self, queue_id: u64, pid: u64) -> u64 {
        route_log(queue_id, pid, self.lanes(), self.shards())
    }

    /// The log that holds queue `queue_id`'s partition-less records.
    pub fn log_id_for_queue(&self, queue_id: u64) -> u64 {
        route_queue_log(queue_id, self.shards())
    }

    /// The rewrite threshold this set's logs get
    /// ([`QLog::set_compact_min_dead_pct`]): a file is copied forward only
    /// once half of it is dead. Shared logs mix queues whose messages die at
    /// different times. Per-queue logs mix partitions whose watermarks move a
    /// few seconds apart: with the old rule (rewrite on the first dead
    /// message) nearly every file was copied forward moments before it died
    /// whole — 2026-12-18 VM run, 1,000 partitions at 300k msg/s: 1.5-2.4 GB a
    /// minute read and as much written again on every node, from the moment
    /// retention began to free files.
    fn compact_pct(&self) -> u8 {
        SHARED_COMPACT_MIN_DEAD_PCT
    }

    /// Read `qlog/SHARDS`, or create it: a new directory takes
    /// `QUEEN_QLOG_SHARDS`, an existing one without the file keeps one log per
    /// queue. Call after [`QLogSet::load_lanes`] (which creates the root).
    fn load_shards(&self) -> io::Result<()> {
        let path = self.root.join(SHARDS_FILE);
        let n = match std::fs::read_to_string(&path) {
            Ok(s) => s
                .trim()
                .parse::<u64>()
                .ok()
                .filter(|n| *n <= MAX_SHARDS)
                .ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("{}: not a shard count: {s:?}", path.display()),
                    )
                })?,
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                let existing = std::fs::read_dir(&self.root)?
                    .filter_map(|e| e.ok())
                    .any(|e| {
                        e.file_name()
                            .to_str()
                            .and_then(|n| n.strip_prefix('q'))
                            .is_some_and(|r| r.parse::<u64>().is_ok())
                    });
                let n = if existing { 0 } else { shards_from_env() };
                // No file means one log per queue, so only a shared layout is
                // written down. Two openers of one new root (boot + snapshot
                // tail) may race here: each writes its own temp file, and the
                // loser of the rename reads what the winner fixed.
                if n > 0 {
                    static TMP: AtomicU64 = AtomicU64::new(0);
                    let tmp = self.root.join(format!(
                        "{SHARDS_FILE}.tmp.{}.{}",
                        std::process::id(),
                        TMP.fetch_add(1, Ordering::Relaxed)
                    ));
                    {
                        use std::io::Write;
                        let mut f = std::fs::File::create(&tmp)?;
                        f.write_all(format!("{n}\n").as_bytes())?;
                        f.sync_all()?;
                    }
                    std::fs::rename(&tmp, &path)?;
                    std::fs::File::open(&self.root)?.sync_all()?;
                    std::fs::read_to_string(&path)?
                        .trim()
                        .parse::<u64>()
                        .ok()
                        .filter(|v| *v <= MAX_SHARDS)
                        .unwrap_or(n)
                } else {
                    0
                }
            }
            Err(e) => return Err(e),
        };
        let env = shards_from_env();
        if std::env::var("QUEEN_QLOG_SHARDS").is_ok() && env != n {
            tracing::warn!(
                target: "rsm",
                dir_shards = n,
                env_shards = env,
                "QUEEN_QLOG_SHARDS differs from the queue-log directory's shard count; the directory's wins",
            );
        }
        if n > 0 && self.lanes() > 1 {
            tracing::warn!(
                target: "rsm",
                shards = n,
                lanes = self.lanes(),
                "queue-log lanes are ignored in a directory with shared logs",
            );
        }
        self.shards.store(n, Ordering::Release);
        Ok(())
    }

    /// The lane of partition `pid` (its log is `lane_log_id(queue, lane)`).
    pub fn lane_of(&self, pid: u64) -> u64 {
        pid % self.lanes()
    }

    /// Read `qlog/LANES`, or create it: a new directory takes `QUEEN_QLOG_LANES`, an
    /// existing one without the file was written with one lane.
    fn load_lanes(&self) -> io::Result<()> {
        let n = match read_lanes_file(&self.root)? {
            Some(n) => n,
            None => {
                let existing = match std::fs::read_dir(&self.root) {
                    Ok(rd) => rd.filter_map(|e| e.ok()).any(|e| {
                        e.file_name()
                            .to_str()
                            .and_then(|n| n.strip_prefix('q'))
                            .is_some_and(|r| r.parse::<u64>().is_ok())
                    }),
                    Err(e) if e.kind() == io::ErrorKind::NotFound => false,
                    Err(e) => return Err(e),
                };
                let n = if existing { 1 } else { lanes_from_env() };
                std::fs::create_dir_all(&self.root)?;
                let tmp = self.root.join(format!("{LANES_FILE}.tmp"));
                {
                    use std::io::Write;
                    let mut f = std::fs::File::create(&tmp)?;
                    f.write_all(format!("{n}\n").as_bytes())?;
                    f.sync_all()?;
                }
                std::fs::rename(&tmp, self.root.join(LANES_FILE))?;
                std::fs::File::open(&self.root)?.sync_all()?;
                n
            }
        };
        let env = lanes_from_env();
        if std::env::var("QUEEN_QLOG_LANES").is_ok() && env != n {
            tracing::warn!(
                target: "rsm",
                dir_lanes = n,
                env_lanes = env,
                "QUEEN_QLOG_LANES differs from the queue-log directory's lane count; the directory's wins",
            );
        }
        self.lanes.store(n, Ordering::Release);
        Ok(())
    }

    /// The shared recovery-floor handle (Phase C). Whoever learns a new durable
    /// index raises it with [`QLogSet::set_recovery_floor`] (or through a
    /// [`QLogReader`], which shares the same handle).
    pub fn recovery_floor_handle(&self) -> Arc<AtomicU64> {
        self.floor.clone()
    }

    /// The current recovery floor.
    pub fn recovery_floor(&self) -> u64 {
        self.floor.load(Ordering::Acquire)
    }

    /// Raise the recovery floor to `durable_index` (monotone: a lower value is
    /// ignored, so two callers reporting the same durable points never fight).
    pub fn set_recovery_floor(&self, durable_index: u64) {
        self.floor.fetch_max(durable_index, Ordering::AcqRel);
    }

    /// `(files, valid bytes)` across every open log.
    pub fn totals(&self) -> (u64, u64) {
        (
            self.totals.files.load(Ordering::Acquire),
            self.totals.bytes.load(Ordering::Acquire),
        )
    }

    /// The A3a durable index: the highest record `seq` fsync'd by
    /// [`QLogSet::sync`] (`ALICE_PGLESS_NEWARCH.md` §5). The applier writes it to
    /// `meta::QLOG_DURABLE_INDEX` in the commit that follows the sync; recovery
    /// reconciles the reopened qlog's durable tail against it.
    pub fn durable_seq(&self) -> u64 {
        self.durable_seq
    }

    /// The stable per-queue id: `xxh3_64(tenant ␟ queue)`, the two-name twin of
    /// `planner::bucket_of`'s `xxh3(tenant ␟ queue ␟ partition)`. Deterministic
    /// and collision-free on the `0x1F` separator (it cannot occur inside a name
    /// segment). A1 has no catalog-assigned queue id — queues are keyed by their
    /// `(tenant, queue)` names throughout — so this hash IS the id; a later
    /// phase may replace it with a catalog id without changing any record's
    /// bytes.
    ///
    /// Phase C: `0` is [`SYSTEM_QUEUE_ID`], reserved for the system log, so a
    /// name whose hash is 0 (probability 2^-64) is remapped to 1.
    pub fn queue_id_of(tenant: &str, queue: &str) -> u64 {
        let mut buf = Vec::with_capacity(tenant.len() + queue.len() + 1);
        buf.extend_from_slice(tenant.as_bytes());
        buf.push(0x1F);
        buf.extend_from_slice(queue.as_bytes());
        match xxhash_rust::xxh3::xxh3_64(&buf) {
            SYSTEM_QUEUE_ID => 1,
            h => h,
        }
    }

    /// A cloneable reader over this set's per-queue logs, for the pop payload
    /// read (facade) and the `DEDUP_INDEX=segment` dedup read (planner). It
    /// shares the applier's live logs, so it sees every append the moment
    /// [`QLogSet::flush`] lands it — the qlog twin of `Segments::reader()`. It
    /// also carries the set's recovery-floor handle (Phase C), so whoever holds a
    /// reader can raise the floor after a durable point.
    pub fn reader(&self) -> QLogReader {
        QLogReader {
            logs: self.logs.clone(),
            caches: self.caches.clone(),
            floor: self.floor.clone(),
            totals: self.totals.clone(),
            reclaim_queue_cursor: self.reclaim_queue_cursor.clone(),
            reclaim_backlog: self.reclaim_backlog.clone(),
            reclaim_paused: self.reclaim_paused.clone(),
            reclaim_state: self.reclaim_state.clone(),
            root: self.root.clone(),
            lanes: self.lanes.clone(),
            shards: self.shards.clone(),
        }
    }

    /// A handle that fsyncs this set's logs from another thread.
    pub fn syncer(&self) -> QLogSyncer {
        QLogSyncer {
            logs: self.logs.clone(),
            mode: self.opts.fsync,
            tails: self.tails.clone(),
        }
    }

    /// Reopen every existing `q<id>/` directory under the root (A2 recovery), so
    /// a reopened applier serves reads from the qlog before it writes anything.
    /// Each is [`QLog::open`] — torn-tail truncate on the active file, `.qidx`
    /// rebuild on the sealed files. A missing root (a node that never turned the
    /// knob on) is not an error: there is simply nothing to reopen.
    ///
    /// Returns the qlog's DURABLE TAIL (A3a, `ALICE_PGLESS_NEWARCH.md` §5): the
    /// highest record `seq` that survived recovery across every queue. The
    /// applier reconciles it against the store's `meta::QLOG_DURABLE_INDEX`, and
    /// this seeds `written_seq`/`durable_seq` so the next commit's recorded index
    /// never goes backwards over the reopened tail.
    pub fn reopen_all(&mut self) -> io::Result<u64> {
        self.reopen_all_guarded(0)
    }

    /// [`QLogSet::reopen_all`], refusing a log whose damage sits inside what
    /// the store recorded as qlog-durable ([`QLog::open_guarded`]).
    pub fn reopen_all_guarded(&mut self, durable: u64) -> io::Result<u64> {
        self.load_lanes()?;
        self.load_shards()?;
        sweep_retired_dirs(&self.root);
        let rd = match std::fs::read_dir(&self.root) {
            Ok(rd) => rd,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(0),
            Err(e) => return Err(e),
        };
        let mut ids: Vec<u64> = Vec::new();
        for entry in rd {
            let entry = entry?;
            if !entry.file_type()?.is_dir() {
                continue;
            }
            let name = entry.file_name();
            let Some(name) = name.to_str() else { continue };
            if let Some(rest) = name.strip_prefix('q') {
                if let Ok(id) = rest.parse::<u64>() {
                    ids.push(id);
                }
            }
        }
        ids.sort_unstable();
        let mut tail = 0u64;
        for id in ids {
            // Only the apply thread mutates the map (this call is at open, before
            // any reader thread exists), so a check-then-open-then-insert is
            // race-free; open OUTSIDE the map lock so a reader never blocks on
            // the recovery scan of a queue it is not asking about.
            if self
                .logs
                .read()
                .expect("qlog set poisoned")
                .contains_key(&id)
            {
                continue;
            }
            let (mut log, rec) = QLog::open_guarded(&self.root, id, self.opts, durable)?;
            log.set_recovery_floor(self.floor.clone());
            log.set_compact_min_dead_pct(self.compact_pct());
            tail = tail.max(rec.max_seq);
            let cache = log.read_cache();
            self.logs
                .write()
                .expect("qlog set poisoned")
                .insert(id, Arc::new(RwLock::new(log)));
            self.caches
                .write()
                .expect("qlog caches poisoned")
                .insert(id, cache);
        }
        // The reopened tail is on the platter (it was fsync'd at or before the
        // last commit), so the next commit's recorded durable index starts here,
        // never below it.
        self.written_seq = self.written_seq.max(tail);
        self.durable_seq = self.durable_seq.max(tail);
        self.recompute_totals();
        Ok(tail)
    }

    /// Phase C recovery: every [`crate::rsm::qlog::record::REC_ENTRY`] record of
    /// EVERY open log (the system log included) with `seq >= from_seq`, MERGED by
    /// `seq`, DE-DUPLICATED (an entry is written into every queue log it touches),
    /// and handed to `cb` in strictly increasing `seq` order — the replay the
    /// raft log's `scan_from` used to be. Call it after [`QLogSet::reopen_all`],
    /// which already truncated every torn tail (the payload reopen's rule); a
    /// damaged record in a sealed file is surfaced as corruption.
    ///
    /// It delivers only the DURABLE PREFIX: starting at `from_seq`, it stops at
    /// the first seq that is missing (a gap) or incomplete (fewer than `copies`
    /// distinct logs hold a part of it — its whole record or, in the stub layout
    /// ([`EntryLayout::Stub`], `copies` counting both, exactly one whole record
    /// and every stub naming it by digest). An entry is acknowledged only after the fsync of
    /// EVERY log its group touched, and groups are written one after another, so
    /// a missing or incomplete entry means its group's fsyncs did not all land:
    /// nothing of that group was acknowledged and no later group was written.
    /// Stopping there is exactly the raft log's torn-tail truncation; the caller
    /// then drops everything at or above [`EntryScan::next_seq`] with
    /// [`QLogSet::truncate_from`] before any seq is reused. Two copies of one
    /// seq that disagree, a seq appearing twice in one log, or more copies than
    /// the record claims are refused (never guessed).
    ///
    /// Boot-time only: it reads every log's candidate files and holds the
    /// entries since `from_seq` in memory (one durable interval's worth).
    pub fn scan_entries(
        &self,
        from_seq: u64,
        cb: &mut dyn FnMut(EntryRecord) -> io::Result<()>,
    ) -> io::Result<EntryScan> {
        // Entry indexes start at 1.
        let from_seq = from_seq.max(1);
        let logs: Vec<(u64, Arc<RwLock<QLog>>)> = self
            .logs
            .read()
            .expect("qlog set poisoned")
            .iter()
            .map(|(k, v)| (*k, v.clone()))
            .collect();
        let mut merge = EntryMerge::default();
        for (qid, log) in logs {
            let parts = log
                .read()
                .expect("qlog poisoned")
                .entry_parts_between(from_seq, u64::MAX)?;
            let mut prev: Option<u64> = None;
            for part in parts {
                let seq = part.seq();
                if prev.is_some_and(|p| seq <= p) {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!(
                            "qlog q{qid}: entry record seq {seq} follows seq {} (a queue log's \
                             entry seqs must strictly ascend)",
                            prev.unwrap_or(0)
                        ),
                    ));
                }
                prev = Some(seq);
                merge.add(qid, part)?;
            }
        }
        let mut out = EntryScan {
            next_seq: from_seq,
            max_seq_found: merge.by_seq.keys().next_back().copied().unwrap_or(0),
            ..EntryScan::default()
        };
        let total = merge.by_seq.len() as u64;
        for (seq, parts) in merge.by_seq {
            if seq != out.next_seq {
                out.stopped = Some(format!(
                    "entry {} is missing from every queue log (next found: {seq})",
                    out.next_seq
                ));
                break;
            }
            match parts.verdict(seq)? {
                Verdict::Incomplete(why) => {
                    out.stopped = Some(why);
                    break;
                }
                Verdict::Complete(rec, _logs) => {
                    cb(rec)?;
                    out.delivered += 1;
                    out.next_seq += 1;
                }
            }
        }
        out.discarded = total - out.delivered;
        Ok(out)
    }

    /// Phase C recovery: drop every record with `seq >= cut` from every open
    /// log ([`QLog::truncate_seq_from`]) — the unacknowledged tail
    /// [`QLogSet::scan_entries`] stopped before — durably, before the writer
    /// reuses those seqs. Returns the bytes dropped.
    pub fn truncate_from(&mut self, cut: u64) -> io::Result<u64> {
        if let Some(t) = &self.tails {
            t.truncate_from(cut);
        }
        let logs: Vec<Arc<RwLock<QLog>>> = self
            .logs
            .read()
            .expect("qlog set poisoned")
            .values()
            .cloned()
            .collect();
        let mut dropped = 0u64;
        for log in logs {
            dropped += log.write().expect("qlog poisoned").truncate_seq_from(cut)?;
        }
        self.forget_written_from(cut);
        self.recompute_totals();
        Ok(dropped)
    }

    /// After a cut at `cut`: nothing at or above it is written, or durable,
    /// any more. The idle pass seals a file FOR the writer's next seq
    /// (`written_seq + 1`); counted from the tail the cut removed, that is
    /// above the seqs the next records carry, and an entry written into a
    /// file created for a later seq is not found by its seq
    /// ([`QLog::lower_empty_first_seq`]). (Jepsen, 2026-10-09: a follower
    /// whose tail a new leader had overruled sealed its system log in the
    /// moment before the leader's entries arrived, and after the next kill
    /// refused to start: "raft log entries 25213..25214 are not all in the
    /// queue logs".)
    fn forget_written_from(&mut self, cut: u64) {
        let below = cut.saturating_sub(1);
        self.written_seq = self.written_seq.min(below);
        self.durable_seq = self.durable_seq.min(below);
    }

    /// A Raft truncation of every log at `cut`: [`QLog::truncate_seq_from_across`]
    /// (a conflicting suffix or the tail above a snapshot may sit in a sealed
    /// file). Returns the bytes dropped.
    pub fn truncate_from_across(&mut self, cut: u64) -> io::Result<u64> {
        if let Some(t) = &self.tails {
            t.truncate_from(cut);
        }
        let logs: Vec<Arc<RwLock<QLog>>> = self
            .logs
            .read()
            .expect("qlog set poisoned")
            .values()
            .cloned()
            .collect();
        let mut dropped = 0u64;
        for log in logs {
            dropped += log
                .write()
                .expect("qlog poisoned")
                .truncate_seq_from_across(cut)?;
        }
        self.forget_written_from(cut);
        self.recompute_totals();
        Ok(dropped)
    }

    /// Recount `(files, bytes)` over every open log (boot / truncation only).
    fn recompute_totals(&mut self) {
        let (mut files, mut bytes) = (0u64, 0u64);
        for log in self.logs.read().expect("qlog set poisoned").values() {
            let g = log.read().expect("qlog poisoned");
            files += g.file_count() as u64;
            bytes += g.bytes();
        }
        self.totals.files.store(files, Ordering::Release);
        self.totals.bytes.store(bytes, Ordering::Release);
    }

    /// Run one write against `qid`'s log (opened lazily), keeping the running
    /// `(files, bytes)` totals current and marking the queue dirty for the next
    /// [`QLogSet::sync`].
    fn write_tracked(
        &mut self,
        qid: u64,
        write: impl FnOnce(&mut QLog) -> io::Result<()>,
    ) -> io::Result<()> {
        let log = self.get_or_open(qid)?;
        let mut g = log.write().expect("qlog poisoned");
        let (f0, b0) = (g.file_count() as u64, g.bytes());
        let res = write(&mut g);
        let (f1, b1) = (g.file_count() as u64, g.bytes());
        drop(g);
        replace_total(&self.totals.files, f0, f1);
        replace_total(&self.totals.bytes, b0, b1);
        res?;
        self.dirty.insert(qid);
        Ok(())
    }

    /// Buffer one `Append` for its queue (a shadow of the `segments.append`
    /// that just ran). Copies the bytes so the record can outlive the entry.
    /// `seq` is the entry index (the leader's global order stamp).
    #[allow(clippy::too_many_arguments)]
    pub fn buffer(
        &mut self,
        tenant: &str,
        queue: &str,
        seq: u64,
        pid: u64,
        base_offset: u64,
        count: u32,
        created_at_us: i64,
        hashes: &[u8],
        payload: &[u8],
    ) {
        // The partition's lane log of its queue, as the writer routes it.
        let qid = self.log_id_for(Self::queue_id_of(tenant, queue), pid);
        self.pending.entry(qid).or_default().push(Buffered {
            seq,
            pid,
            base_offset,
            count,
            created_at_us,
            hashes: hashes.to_vec(),
            payload: payload.to_vec(),
        });
    }

    /// Drain every queue's buffer into ONE [`QLog::write_group`] per queue — one
    /// `write` each, NO fsync — opening a genuinely new queue's log lazily. Apply
    /// calls it at the END of every entry (right after `segments.flush_writes`,
    /// before the leader answers), so a record is page-cache readable the moment
    /// the entry is applied — which is what a pop rendered right after apply, and
    /// a planner claim over committed state, both need (the A2 read invariant).
    /// The fsync is deferred to [`QLogSet::sync`] at the durable point, exactly as
    /// the segment path fsyncs per durable point, not per entry.
    ///
    /// A group is taken out of `pending` BEFORE the (fallible) open/write, so a
    /// mid-flush I/O error does not leave a half-written group buffered for a
    /// retry: the applier poisons and is dropped, and the shadow log is reopened
    /// (torn tail truncated) on restart.
    pub fn flush(&mut self) -> io::Result<()> {
        let qids: Vec<u64> = self
            .pending
            .iter()
            .filter(|(_, v)| !v.is_empty())
            .map(|(k, _)| *k)
            .collect();
        for qid in qids {
            let bufs = std::mem::take(self.pending.get_mut(&qid).expect("pending queue present"));
            // The highest `seq` in this group advances the A3a written watermark
            // (the buffer is filled in apply order, so the last is the highest).
            let group_max_seq = bufs.iter().map(|b| b.seq).max().unwrap_or(0);
            let inputs: Vec<RecordInput<'_>> = bufs
                .iter()
                .map(|b| RecordInput {
                    seq: b.seq,
                    pid: b.pid,
                    base_offset: b.base_offset,
                    count: b.count,
                    created_at_us: b.created_at_us,
                    txn: None,
                    hashes: &b.hashes,
                    payload: &b.payload,
                })
                .collect();
            self.write_tracked(qid, |log| log.write_group(&inputs).map(|_| ()))?;
            self.written_seq = self.written_seq.max(group_max_seq);
        }
        Ok(())
    }

    /// Write one queue's group of records directly (one `write`, NO fsync),
    /// opening the queue's log lazily — the log-native WRITER path
    /// (`ALICE_PGLESS_NEWARCH.md` A3b). The writer thread keys by `queue_id` (it
    /// holds a `pid -> queue_id` map, not the queue names the [`QLogSet::buffer`]
    /// applier path carries), groups a written raft-log group's `Append`s by
    /// queue, and calls this once per touched queue BEFORE it fsyncs — then
    /// [`QLogSet::sync`] makes them durable, and only THEN is the referencing
    /// raft-log entry written and fsynced (the payload-before-entry ordering that
    /// keeps a committed entry from ever pointing at a missing payload). `records`
    /// carry `seq` = the entry index (the leader's order stamp), exactly as the
    /// applier path's buffer did. Marks the queue dirty for the next `sync` and
    /// advances the written watermark.
    pub fn write_group_for_qid(&mut self, qid: u64, records: &[RecordInput<'_>]) -> io::Result<()> {
        if records.is_empty() {
            return Ok(());
        }
        let group_max_seq = records.iter().map(|r| r.seq).max().unwrap_or(0);
        self.write_tracked(qid, |log| log.write_group(records).map(|_| ()))?;
        self.written_seq = self.written_seq.max(group_max_seq);
        Ok(())
    }

    /// Phase C: [`QLogSet::write_group_for_qid`] for a MIXED group — each
    /// entry's payload records followed by its payload-free entry record
    /// ([`QLog::write_mixed`]), one `write`, NO fsync. `qid` may be
    /// [`SYSTEM_QUEUE_ID`]. Marks the queue dirty, so the next
    /// [`QLogSet::sync`] fsyncs it even when the group carried no message (a
    /// pop / ack / create entry is acknowledged only after that fsync too).
    pub fn write_mixed_for_qid(&mut self, qid: u64, records: &[WriteRecord<'_>]) -> io::Result<()> {
        if records.is_empty() {
            return Ok(());
        }
        let group_max_seq = records.iter().map(|r| r.seq()).max().unwrap_or(0);
        self.write_tracked(qid, |log| log.write_mixed(records).map(|_| ()))?;
        self.written_seq = self.written_seq.max(group_max_seq);
        Ok(())
    }

    /// [`QLogSet::write_mixed_for_qid`] through a shared reference, for the
    /// writer's per-lane threads: one log is only ever written by one of them
    /// (its lane's), and its own lock serializes it anyway. The caller records
    /// the written logs afterwards ([`QLogSet::note_written`]).
    pub fn write_mixed_shared(&self, qid: u64, records: &[WriteRecord<'_>]) -> io::Result<()> {
        if records.is_empty() {
            return Ok(());
        }
        let log = self.get_or_open(qid)?;
        // Phase one: where the group goes. With room in the active file (the
        // common case) the READ lock is enough — shared with the planner lanes
        // and the pop readers; creating or rolling a file takes the write lock.
        let (f0, b0, file_id, base, fd) = {
            let g = log.read().expect("qlog poisoned");
            let (f0, b0) = (g.file_count() as u64, g.bytes());
            if g.write_ready(records[0].seq()) {
                let (id, base) = g.write_target();
                (f0, b0, id, base, g.active_handle()?)
            } else {
                drop(g);
                let mut w = log.write().expect("qlog poisoned");
                let (id, base) = w.prepare_write(records[0].seq())?;
                (f0, b0, id, base, w.active_handle()?)
            }
        };
        // Phase two, with NO lock: encode the group and write its bytes at the
        // logical end. This thread is the log's only writer, so nothing moves
        // that end meanwhile, and no reader can reach the bytes before phase
        // three indexes them. It used to run under the write lock — ~1 ms per
        // multi-MB group during which every claim walk, dedup probe and pop
        // render of the queue waited (the lanes' lock waits at 850k msg/s).
        let group = QLog::encode_group(records, file_id, base)?;
        fd.write_all_at(&group.buf, base)?;
        drop(fd);
        // Phase three: publish, under a short write lock.
        let mut g = log.write().expect("qlog poisoned");
        let res = g.publish_write(base, group).map(|_| ());
        let (f1, b1) = (g.file_count() as u64, g.bytes());
        drop(g);
        replace_total(&self.totals.files, f0, f1);
        replace_total(&self.totals.bytes, b0, b1);
        res
    }

    /// Record logs written by [`QLogSet::write_mixed_shared`]: they are dirty
    /// until the next sync, and `max_seq` advances the written watermark.
    pub fn note_written(&mut self, qids: impl IntoIterator<Item = u64>, max_seq: u64) {
        self.dirty.extend(qids);
        self.written_seq = self.written_seq.max(max_seq);
    }

    /// Everything written since the last ticket, for a [`QLogSyncer`]. The logs
    /// stop being dirty here: whoever holds the ticket owns their fsync.
    pub fn take_ticket(&mut self) -> SyncTicket {
        SyncTicket {
            qids: std::mem::take(&mut self.dirty).into_iter().collect(),
            seq: self.written_seq,
        }
    }

    /// A ticket's fsync returned: its records are durable.
    pub fn note_durable(&mut self, seq: u64) {
        self.durable_seq = self.durable_seq.max(seq);
    }

    /// Fsync every queue written since the last sync (§5: a durable point leaves
    /// every buffered record fsync'd). One fsync per touched queue, batched across
    /// the entries since the last durable point — the qlog twin of the segment
    /// durable point, not a per-entry barrier. Apply calls it at the durable point
    /// only.
    pub fn sync(&mut self) -> io::Result<()> {
        let t = self.take_ticket();
        self.syncer().sync(&t)?;
        self.note_durable(t.seq);
        Ok(())
    }

    /// Append records another node stored to log `log_id` — opening or
    /// creating it — as [`QLog::append_raw`] does: a DELTA snapshot's runs,
    /// at boot, before anything else opens the set. Answers how many records.
    pub fn append_raw_into(&self, log_id: u64, bytes: &[u8]) -> io::Result<u64> {
        let log = self.get_or_open(log_id)?;
        let n = log.write().expect("qlog poisoned").append_raw(bytes)?;
        Ok(n)
    }

    /// The open log for `qid`, opening it (and inserting it into the shared map)
    /// if it is new. The `QLog::open` runs OUTSIDE the map lock — only the apply
    /// thread writes the map, and a genuinely new queue has no committed offset a
    /// reader could be asking for yet, so no reader misses a claimable record
    /// during the open.
    fn get_or_open(&self, qid: u64) -> io::Result<Arc<RwLock<QLog>>> {
        if let Some(l) = self.logs.read().expect("qlog set poisoned").get(&qid) {
            return Ok(l.clone());
        }
        let (mut log, _rec) = QLog::open(&self.root, qid, self.opts)?;
        log.set_recovery_floor(self.floor.clone());
        log.set_compact_min_dead_pct(self.compact_pct());
        let cache = log.read_cache();
        let arc = Arc::new(RwLock::new(log));
        self.logs
            .write()
            .expect("qlog set poisoned")
            .insert(qid, arc.clone());
        self.caches
            .write()
            .expect("qlog caches poisoned")
            .insert(qid, cache);
        Ok(arc)
    }

    /// A queue was deleted: drop any records still buffered for it (the applier
    /// path). Its logs stay OPEN, so retention sees them: its partitions are
    /// gone, so every message record in them is dead and whole files are
    /// unlinked; the writer's [`QLogSet::idle_pass`] seals the last file once
    /// it is old and removes the directory once nothing is left
    /// (§NA-I5: a log for a dropped queue is GC'd). A shared log is never
    /// removed: the queue's records die there the same way.
    pub fn remove(&mut self, tenant: &str, queue: &str) {
        if self.shards() > 0 {
            return;
        }
        let queue_id = Self::queue_id_of(tenant, queue);
        for lane in 0..self.lanes() {
            self.pending.remove(&lane_log_id(queue_id, lane));
        }
    }

    /// [`QLogSet::idle_pass`] at most every few seconds (writer thread).
    pub fn maybe_idle_pass(&mut self) -> io::Result<()> {
        let now = std::time::Instant::now();
        if self
            .idle_at
            .is_some_and(|at| now.duration_since(at) < IDLE_PASS_EVERY)
        {
            return Ok(());
        }
        self.idle_at = Some(now);
        let seal_age = seal_age_from_env();
        let now_us = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_micros() as i64)
            .unwrap_or(0);
        self.idle_pass(now_us, seal_age)
    }

    /// The writer's housekeeping over every open log — the writer is the single
    /// writer of every log, so rolling one here races no append:
    ///
    /// - SEAL an active file whose data is older than `seal_age` (0 = never)
    ///   when that is worth a file ([`QLog::seal_helps`]): retention found a
    ///   dead message in it, or it holds an eighth of a full file. A log rolls
    ///   only on size, and retention never touches the active file, so a queue
    ///   that went quiet kept its last file (up to the roll size) forever,
    ///   however long ago its messages expired. The system log is sealed on
    ///   age alone.
    /// - REMOVE a per-queue log with nothing left (no sealed file, an empty
    ///   active file): close it and delete its directory. A deleted queue ends
    ///   here once retention has unlinked its files; a later write re-creates
    ///   the log. The system log and shared logs are never removed.
    ///
    /// Logs written since the last sync are skipped (they are busy anyway).
    pub fn idle_pass(&mut self, now_us: i64, seal_age: std::time::Duration) -> io::Result<()> {
        let seal_age_us = i64::try_from(seal_age.as_micros()).unwrap_or(i64::MAX);
        let seal_min_bytes = (self.opts.segment_bytes / SEAL_MIN_FRACTION).max(1);
        let next_seq = self.written_seq.saturating_add(1);
        let per_queue = self.shards() == 0;
        // Resume after the last log this pass acted on: a roll costs a few
        // fsyncs on the writer thread, so a pass does at most
        // `IDLE_PASS_BUDGET` of them and the next one continues from here.
        let mut logs: Vec<(u64, Arc<RwLock<QLog>>)> = self
            .logs
            .read()
            .expect("qlog set poisoned")
            .iter()
            .map(|(k, v)| (*k, v.clone()))
            .collect();
        let split = logs.partition_point(|(id, _)| *id < self.idle_cursor);
        logs.rotate_left(split);
        let mut sealed = 0usize;
        let mut removed = 0usize;
        // Wrap to the start unless the budget stops this pass part-way.
        self.idle_cursor = 0;
        for (id, log) in logs {
            if sealed + removed >= IDLE_PASS_BUDGET {
                self.idle_cursor = id;
                break;
            }
            if self.dirty.contains(&id) || self.pending.contains_key(&id) {
                continue;
            }
            let (seal, empty) = {
                let g = log.read().expect("qlog poisoned");
                // Aged, and worth a file: the system log's entries follow the
                // recovery floor, a queue log is sealed for retention or for
                // its size ([`QLog::seal_helps`]).
                let seal = seal_age_us > 0
                    && g.active_age_us(now_us).is_some_and(|a| a >= seal_age_us)
                    && (id == SYSTEM_QUEUE_ID || g.seal_helps(seal_min_bytes));
                (seal, g.is_removable())
            };
            if seal {
                let mut g = log.write().expect("qlog poisoned");
                let (f0, b0) = (g.file_count() as u64, g.bytes());
                if g.seal_active(next_seq)? {
                    sealed += 1;
                }
                replace_total(&self.totals.files, f0, g.file_count() as u64);
                replace_total(&self.totals.bytes, b0, g.bytes());
                continue;
            }
            if empty && per_queue && id != SYSTEM_QUEUE_ID {
                let dir = log.read().expect("qlog poisoned").dir().to_path_buf();
                let removed_log = self.logs.write().expect("qlog set poisoned").remove(&id);
                self.caches
                    .write()
                    .expect("qlog caches poisoned")
                    .remove(&id);
                if let Some(l) = removed_log {
                    let g = l.read().expect("qlog poisoned");
                    replace_total(&self.totals.files, g.file_count() as u64, 0);
                    replace_total(&self.totals.bytes, g.bytes(), 0);
                }
                // Closed before its files go (a reader that still holds the
                // log keeps them open a moment longer, and loses nothing).
                drop(log);
                // The directory leaves its NAME in one step, and its content
                // goes after that is durable. Deleting it in place can stop
                // half-way (a crash; a filesystem that keeps a deleted file
                // while it is open and then refuses the rmdir, as FUSE and
                // NFS do), and what it leaves, `q<id>` with no file in it, is
                // what a log that lost its records looks like: the next start
                // refused it ("it ends at seq 0, below seq N"). A start now
                // finds either the whole log or a retired directory to sweep.
                match retire_dir(&self.root, &dir) {
                    Ok(Some(dead)) => {
                        self.retired.push(dead);
                        removed += 1;
                    }
                    Ok(None) => removed += 1,
                    Err(e) => {
                        // Still a whole, empty log under its name: a later
                        // write or the next start opens it as it is.
                        tracing::warn!(
                            target: "rsm",
                            queue = id,
                            error = %e,
                            "qlog idle pass could not retire an empty log's directory",
                        );
                    }
                }
            }
        }
        if removed > 0 {
            std::fs::File::open(&self.root)?.sync_all()?;
        }
        self.sweep_retired();
        if sealed + removed > 0 {
            tracing::debug!(target: "rsm", sealed, removed, "qlog idle pass");
        }
        Ok(())
    }

    /// Delete the directories the idle pass retired. One that cannot go yet
    /// (a reader still has a file of it open, on a filesystem that keeps the
    /// file in the directory until then) stays on the list for the next pass;
    /// a restart sweeps whatever is left ([`sweep_retired_dirs`]).
    fn sweep_retired(&mut self) {
        self.retired
            .retain(|dead| match std::fs::remove_dir_all(dead) {
                Ok(()) => false,
                Err(e) if e.kind() == io::ErrorKind::NotFound => false,
                Err(e) => {
                    tracing::debug!(
                        target: "rsm",
                        dir = %dead.display(),
                        error = %e,
                        "qlog idle pass: a retired log directory is not gone yet",
                    );
                    true
                }
            });
    }

    /// The open log for a queue id, for the read-match / reopen tests. Test-only:
    /// the product reads the shadow set through a [`QLogReader`].
    #[cfg(test)]
    pub fn log(&self, queue_id: u64) -> Option<Arc<RwLock<QLog>>> {
        self.logs
            .read()
            .expect("qlog set poisoned")
            .get(&queue_id)
            .cloned()
    }
}

/// A cloneable, `Send + Sync` reader over an applier's per-queue logs (Phase
/// A2). The facade clones one for each blocking pop render; the batcher clones
/// one for the planner's `DEDUP_INDEX=segment` dedup read. Every method keys by
/// `queue_id` ([`QLogSet::queue_id_of`]) and reads under the queue's read lock,
/// off the SAME live logs the applier appends to.
impl std::fmt::Debug for QLogReader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("QLogReader")
    }
}

/// The sidecar builder's handle on a set's logs ([`QLogReader::hashside_builder`]).
pub(crate) struct HashsideBuilder {
    logs: std::sync::Weak<RwLock<BTreeMap<u64, Arc<RwLock<QLog>>>>>,
}

impl HashsideBuilder {
    /// One go over every log until `deadline` ([`build_hashsides`]); `None`
    /// once the set is gone.
    pub(crate) fn round(&self, deadline: std::time::Instant) -> Option<(usize, u64)> {
        let logs: Vec<(u64, Arc<RwLock<QLog>>)> = {
            let map = self.logs.upgrade()?;
            let map = map.read().expect("qlog set poisoned");
            map.iter().map(|(id, l)| (*id, l.clone())).collect()
        };
        Some(build_hashsides(&logs, deadline))
    }
}

/// Build the hash sidecars `logs` owe ([`QLog::hashside_plan`]): one file a
/// log a round, so a busy log does not starve the others, until `deadline`.
/// The plan takes the log's READ lock for a few microseconds; the file is
/// read and its sidecar written outside it. A file that fails (reclaimed or
/// rewritten under the step) is left to its refill's own read.
fn build_hashsides(
    logs: &[(u64, Arc<RwLock<QLog>>)],
    deadline: std::time::Instant,
) -> (usize, u64) {
    let (mut built, mut bytes) = (0usize, 0u64);
    let mut todo: Vec<&(u64, Arc<RwLock<QLog>>)> = logs.iter().collect();
    while !todo.is_empty() {
        let mut more = Vec::new();
        for entry in todo {
            if std::time::Instant::now() >= deadline {
                return (built, bytes);
            }
            let (id, log) = entry;
            let plan = log.read().expect("qlog poisoned").hashside_plan();
            let Some(plan) = plan else { continue };
            match plan.run() {
                Ok(n) => {
                    built += 1;
                    bytes += n;
                }
                Err(e) => tracing::debug!(
                    target: "rsm",
                    log = id,
                    error = %e,
                    "rsm qlog hash sidecar not built; the refill reads the file",
                ),
            }
            more.push(entry);
        }
        todo = more;
    }
    (built, bytes)
}

#[derive(Clone)]
pub struct QLogReader {
    logs: SharedLogs,
    caches: SharedCaches,
    /// The set's recovery floor (Phase C), shared: see
    /// [`QLogReader::set_recovery_floor`].
    floor: Arc<AtomicU64>,
    /// Running qlog sizes, shared with the writer so copy-forward retention is
    /// visible to the replicator metrics without waiting for another append.
    totals: Arc<SharedTotals>,
    reclaim_queue_cursor: Arc<AtomicU64>,
    /// Shared with the set: see [`QLogReader::reclaim_backlog`].
    reclaim_backlog: Arc<AtomicBool>,
    /// Shared with the set: see [`QLogReader::pause_reclaim`].
    reclaim_paused: Arc<AtomicU64>,
    /// Shared with the set: per-file retention progress
    /// ([`QLogReader::reclaim_log`]).
    reclaim_state: Arc<std::sync::Mutex<ReclaimState>>,
    /// `<data_dir>/qlog`, for a snapshot that links the files.
    root: PathBuf,
    /// Shared with the set: see [`QLogSet::lanes`].
    lanes: Arc<AtomicU64>,
    /// Shared with the set: see [`QLogSet::shards`].
    shards: Arc<AtomicU64>,
}

/// What per-file retention remembers between passes
/// ([`QLogReader::reclaim_log`]). Only the retention thread touches it.
#[derive(Default)]
pub(crate) struct ReclaimState {
    /// Per log: the next file id to judge. The files rotate, so one that stays
    /// live cannot starve the ones behind it.
    cursors: std::collections::HashMap<u64, u64>,
    /// Per `(log, file)`: how far the file is known dead.
    files: std::collections::HashMap<(u64, u64), FileProgress>,
    /// Per log: the partition the next look at its ACTIVE file starts from,
    /// and when a look that found nothing dead in the whole file may start
    /// over ([`QLogReader::judge_active`]).
    active_from: std::collections::HashMap<u64, (u64, Option<std::time::Instant>)>,
}

/// How many partitions of a log's active file one retention pass looks up to
/// find a dead message in it ([`QLogReader::judge_active`]).
const ACTIVE_LOOK: usize = 32;

/// An aged active file is sealed without a dead message in it once it holds
/// this fraction of a full file ([`QLog::seal_helps`]): what a start scans of
/// a quiet log, and what its index keeps in memory, stay an eighth of a file.
pub const SEAL_MIN_FRACTION: u64 = 8;

/// One sealed file's retention progress. A sealed `.qidx` lists its records
/// sorted by `(pid, base_offset)`, so each pid is one contiguous run and costs
/// one watermark lookup.
struct FileProgress {
    /// The file's index, the log's own view of it ([`QLog::sealed_view`]): the
    /// judging holds no queue lock, and the file has one map, not two. A
    /// sealed index never changes; a rewrite of the file drops this entry.
    view: Arc<super::index::View>,
    /// Index records `[0, pos)` are known dead. Deadness never reverses while
    /// the process runs: a `txns_start` never moves back (the apply refuses
    /// it), a pid is never handed out twice, and a partition's log does not
    /// change. So the next pass resumes here instead of starting over.
    pos: usize,
    /// Message bytes in `[0, pos)`.
    dead_bytes: u64,
    /// Message bytes in the whole file (entry records carry none).
    msg_bytes: u64,
    /// The file's bytes that are not messages or its header: the raft entries
    /// it carries (the queue logs are the write-ahead log), stubs included.
    /// An eligible file is wholly under the recovery floor, so the store and
    /// openraft need none of them, and a rewrite keeps none
    /// ([`super::copy_forward`]): they are dead from the start.
    entry_bytes: u64,
    /// When this file was first found worth rewriting
    /// ([`ReclaimBudget::rewrite_grace`]).
    worth_since: Option<std::time::Instant>,
}

/// What one retention pass may still spend, across every log it visits.
pub(crate) struct ReclaimBudget {
    /// Files still to judge.
    pub files: usize,
    /// Watermark lookups still allowed (one per partition run in a file).
    pub lookups: usize,
    pub deadline: std::time::Instant,
    /// Copy-forward rewrites still allowed in this pass. A
    /// [`QLogReader::reclaim_log`] call makes at most one; the pass calls again
    /// for the next while it has some left (more than one under a backlog,
    /// [`crate::rsm::maintenance::reclaim_qlogs`]).
    pub rewrites: usize,
    /// How long a file must have stayed worth rewriting before it is copied
    /// forward (2026-12-18). Where every partition expires by the same clock
    /// (a queue's dedup window or retention), a file is mixed only for the
    /// seconds the partitions' watermarks take to pass it, then dies whole:
    /// copying it then read and wrote tens of MiB of records dead moments
    /// later (~1.2 GB/min read on every node of a 300k msg/s run, from the
    /// minute retention started). A file mixed for good (a shared log, a
    /// queue kept longer) is copied one grace later than before.
    pub rewrite_grace: std::time::Duration,
}

impl ReclaimBudget {
    pub(crate) fn spent(&self) -> bool {
        self.files == 0 || self.lookups == 0 || std::time::Instant::now() >= self.deadline
    }
}

/// [`judge_file`]'s verdict.
enum Judged {
    /// Every message record is dead: the file can go.
    Dead,
    /// The record at this index is live, so the file stays.
    Live(usize),
    /// The pass ran out of budget inside the file.
    Unfinished,
}

/// Resume `p` after its known-dead prefix: one lookup per partition run, until
/// a live record (the file stays), the end (it is dead), or the budget. Entry
/// records (`count == 0`) never keep a file.
fn judge_file(
    p: &mut FileProgress,
    live_start: &mut dyn FnMut(u64) -> io::Result<Option<u64>>,
    budget: &mut ReclaimBudget,
) -> io::Result<Judged> {
    let n = p.view.len();
    let mut i = p.pos;
    let mut runs = 0usize;
    let verdict = loop {
        while i < n && p.view.record(i).count == 0 {
            i += 1;
        }
        if i >= n {
            break Judged::Dead;
        }
        if budget.lookups == 0
            || (runs % 1024 == 1023 && std::time::Instant::now() >= budget.deadline)
        {
            break Judged::Unfinished;
        }
        runs += 1;
        budget.lookups -= 1;
        let pid = p.view.record(i).pid;
        let start = live_start(pid)?;
        let mut live_at = None;
        while i < n {
            let r = p.view.record(i);
            if r.pid != pid {
                break;
            }
            if r.count > 0 {
                if start.is_some_and(|s| r.end > s) {
                    live_at = Some(i);
                    break;
                }
                p.dead_bytes += u64::from(r.len);
            }
            i += 1;
        }
        if let Some(at) = live_at {
            break Judged::Live(at);
        }
    };
    p.pos = i;
    Ok(verdict)
}

/// Is live file `p` worth a rewrite: at least `pct`% of it dead
/// ([`QLog::set_compact_min_dead_pct`])? Dead is its dead messages and every
/// byte that is not a message ([`FileProgress::entry_bytes`]): a file of raft
/// entries (a stream query writing its state, prod 2026-10-22: 98% of a 67 MB
/// file) holding a few messages of a queue kept for days would otherwise wait
/// days, its entries counted as nothing. A sample of the records from `from`
/// (the live one) on estimates it; only then is every remaining partition
/// looked up, for the exact figure and the watermarks the rewrite keeps records
/// by. `None`: not worth it, or not affordable in this pass.
fn rewrite_starts(
    p: &FileProgress,
    from: usize,
    pct: u8,
    live_start: &mut dyn FnMut(u64) -> io::Result<Option<u64>>,
    budget: &mut ReclaimBudget,
) -> io::Result<Option<std::collections::HashMap<u64, u64>>> {
    const SAMPLE: usize = 32;
    let n = p.view.len();
    if p.msg_bytes == 0 || from >= n {
        return Ok(None);
    }
    let is_dead = |start: Option<u64>, end: u64| start.is_none_or(|s| end <= s);
    // Entries decide alone only from half the file: on a per-queue log (`pct`
    // 0, its first dead message) every file carries some, and each would
    // otherwise be copied once for a few of them.
    let entry_pct = if pct == 0 { 50 } else { pct };
    let whole = p.msg_bytes.saturating_add(p.entry_bytes);
    let worth = |dead: u64| {
        let freed = dead.saturating_add(p.entry_bytes);
        (dead > 0 && u128::from(dead) * 100 >= u128::from(pct) * u128::from(p.msg_bytes))
            || (freed > 0 && u128::from(freed) * 100 >= u128::from(entry_pct) * u128::from(whole))
    };
    let mut seen: std::collections::HashMap<u64, Option<u64>> = std::collections::HashMap::new();
    let mut lookup = |pid: u64, budget: &mut ReclaimBudget| -> io::Result<Option<Option<u64>>> {
        if let Some(start) = seen.get(&pid) {
            return Ok(Some(*start));
        }
        if budget.lookups == 0 {
            return Ok(None);
        }
        budget.lookups -= 1;
        let start = live_start(pid)?;
        seen.insert(pid, start);
        Ok(Some(start))
    };

    // The estimate.
    let stride = ((n - from) / SAMPLE).max(1);
    let (mut sample_dead, mut sample_all) = (0u64, 0u64);
    let mut k = from;
    while k < n {
        let r = p.view.record(k);
        if r.count > 0 {
            let Some(start) = lookup(r.pid, budget)? else {
                return Ok(None);
            };
            sample_all += u64::from(r.len);
            if is_dead(start, r.end) {
                sample_dead += u64::from(r.len);
            }
        }
        k += stride;
    }
    if sample_all == 0 {
        return Ok(None);
    }
    let rest = p.msg_bytes.saturating_sub(p.dead_bytes);
    let estimate =
        p.dead_bytes + (u128::from(rest) * u128::from(sample_dead) / u128::from(sample_all)) as u64;
    if !worth(estimate) {
        return Ok(None);
    }

    // The exact figure, and the watermarks of the partitions that stay.
    let mut starts = std::collections::HashMap::new();
    let mut dead = p.dead_bytes;
    let mut i = from;
    while i < n {
        let r = p.view.record(i);
        if r.count == 0 {
            i += 1;
            continue;
        }
        let pid = r.pid;
        let Some(start) = lookup(pid, budget)? else {
            return Ok(None);
        };
        while i < n {
            let r = p.view.record(i);
            if r.pid != pid {
                break;
            }
            if r.count > 0 && is_dead(start, r.end) {
                dead += u64::from(r.len);
            }
            i += 1;
        }
        if let Some(s) = start {
            starts.insert(pid, s);
        }
    }
    Ok(worth(dead).then_some(starts))
}

/// Retention stays paused while one of these is alive.
pub struct ReclaimPause(Arc<AtomicU64>);

impl Drop for ReclaimPause {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

/// What a retired log directory's name ends with (`q<id>.dead`,
/// `q<id>.dead.<n>`): never a log's own name, so a start does not open it.
const RETIRED_MARK: &str = ".dead";

/// Take an empty log's directory `dir` (`<root>/q<id>`) out of the way: one
/// rename to a retired name in `root`. `None` when it is already gone. The
/// caller makes the rename durable and deletes the content afterwards.
fn retire_dir(root: &std::path::Path, dir: &std::path::Path) -> io::Result<Option<PathBuf>> {
    let Some(name) = dir.file_name().and_then(|n| n.to_str()) else {
        return Err(io::Error::other("a queue log directory has no name"));
    };
    for n in 0..1_000u32 {
        let dead = if n == 0 {
            root.join(format!("{name}{RETIRED_MARK}"))
        } else {
            root.join(format!("{name}{RETIRED_MARK}.{n}"))
        };
        if dead.exists() {
            // An earlier retirement of this queue's log that could not be
            // deleted yet: this one gets its own name.
            continue;
        }
        return match std::fs::rename(dir, &dead) {
            Ok(()) => Ok(Some(dead)),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e),
        };
    }
    Err(io::Error::other(
        "too many retired directories of one queue log",
    ))
}

/// Remove every retired log directory under `root` (a start, before the logs
/// are opened): what an idle pass renamed and did not get to delete.
fn sweep_retired_dirs(root: &std::path::Path) {
    let Ok(rd) = std::fs::read_dir(root) else {
        return;
    };
    for entry in rd.flatten() {
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        if !(name.starts_with('q') && name.contains(RETIRED_MARK)) {
            continue;
        }
        if !entry.file_type().is_ok_and(|t| t.is_dir()) {
            continue;
        }
        if let Err(e) = std::fs::remove_dir_all(entry.path()) {
            tracing::warn!(
                target: "rsm",
                dir = %entry.path().display(),
                error = %e,
                "rsm qlog: a retired log directory could not be removed",
            );
        }
    }
}

/// How many records a walk over old messages looks up per hold of its
/// queue's lock ([`QLogReader::walk_frames`]).
const WALK_CHUNK: usize = 128;

/// A read of a few hundred bytes that took this long waited for the disk: the
/// page cache answers in a few microseconds.
const COLD_READ: std::time::Duration = std::time::Duration::from_micros(50);

/// What a reader that goes through one partition's offsets in order keeps
/// between its reads ([`QLogReader::read_owned_ahead`]).
#[derive(Debug, Default)]
pub struct ReadAhead {
    /// The sealed file the last record came from: the next one is looked for
    /// there first ([`QLog::plan_read`]).
    hint: Option<u64>,
    /// The kernel has been asked for the partition's records below this
    /// offset: none of them is timed again.
    asked_to: u64,
}

impl ReadAhead {
    #[cfg(test)]
    pub(super) fn asked_to(&self) -> u64 {
        self.asked_to
    }
}

impl QLogReader {
    /// Pause retention (no file is unlinked or rewritten) until the guard is
    /// dropped: a snapshot links every file and needs them to stay put. A
    /// retention step already running finishes its one file first.
    pub fn pause_reclaim(&self) -> ReclaimPause {
        self.reclaim_paused.fetch_add(1, Ordering::AcqRel);
        ReclaimPause(self.reclaim_paused.clone())
    }

    /// `<data_dir>/qlog`.
    pub fn root(&self) -> &std::path::Path {
        &self.root
    }

    /// The runs of records with `seq` in `(after, upto]`, every log's, in log
    /// and file order ([`crate::rsm::qlog::SeqRun`]): what a DELTA snapshot
    /// sends a member whose log already reaches `after`. Each log's lock is
    /// held only to list its files. The caller pauses retention
    /// ([`QLogReader::pause_reclaim`]) for as long as it reads them.
    pub fn seq_runs(&self, after: u64, upto: u64) -> io::Result<Vec<crate::rsm::qlog::SeqRun>> {
        let logs: Vec<Arc<RwLock<QLog>>> = self
            .logs
            .read()
            .expect("qlog set poisoned")
            .values()
            .cloned()
            .collect();
        let mut out = Vec::new();
        for log in logs {
            let (log_dir, candidates) = {
                let g = log.read().expect("qlog poisoned");
                let name = g
                    .dir()
                    .file_name()
                    .and_then(|n| n.to_str())
                    .map(str::to_string)
                    .ok_or_else(|| io::Error::other("a queue log directory without a name"))?;
                (name, g.seq_candidates(after, upto))
            };
            for (file_id, path, bytes, first_seq, max_seq) in candidates {
                match crate::rsm::qlog::seq_run(&path, bytes, first_seq, max_seq, after, upto)? {
                    Some((start, end)) if end > start => out.push(crate::rsm::qlog::SeqRun {
                        log_dir: log_dir.clone(),
                        file_id,
                        path,
                        start,
                        end,
                    }),
                    _ => {}
                }
            }
        }
        Ok(out)
    }

    /// Read every index the boot mapped without reading it
    /// ([`QLog::check_index`]), one file at a time: each log's lock is held
    /// only to list its files and to record a result, never across a read.
    /// Retention judges a file only once this has read its index. A boot
    /// task, run once in the background after the node opened. Returns
    /// `(indexes read, indexes rebuilt)`.
    pub fn check_indexes(&self) -> io::Result<(usize, usize)> {
        let logs: Vec<Arc<RwLock<QLog>>> = self
            .logs
            .read()
            .expect("qlog set poisoned")
            .values()
            .cloned()
            .collect();
        let (mut read, mut rebuilt) = (0usize, 0usize);
        for log in logs {
            let (dir, todo) = {
                let g = log.read().expect("qlog poisoned");
                (g.dir().to_path_buf(), g.unchecked_indexes())
            };
            for (id, view, bytes) in todo {
                let checked = match QLog::check_index(&dir, id, &view, bytes) {
                    Ok(c) => c,
                    // A file retention removed meanwhile: nothing to record.
                    Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
                    Err(e) => return Err(e),
                };
                read += 1;
                rebuilt += usize::from(checked.is_rebuilt());
                log.write().expect("qlog poisoned").index_checked(checked);
            }
        }
        Ok((read, rebuilt))
    }

    /// Phase C: raise the queue logs' RECOVERY FLOOR to `durable_index` — the
    /// index the store's last durable point covers. The queue logs are the only
    /// write-ahead log, so recovery replays every entry above the store's
    /// durable index FROM them; retention ([`QLog::unlink_dead_files`]) must never
    /// delete a file that holds any record above it. Call it (on the apply
    /// thread) after each durable point has landed; monotone (`fetch_max`), so a
    /// stale or repeated value is harmless. The `LocalReplicator` already does
    /// this from `Notify::durable` and seeds it at open, so an apply-side call
    /// is belt-and-braces, never a conflict.
    pub fn set_recovery_floor(&self, durable_index: u64) {
        self.floor.fetch_max(durable_index, Ordering::AcqRel);
    }

    /// The current recovery floor (`0` until the first durable point / open).
    pub fn recovery_floor(&self) -> u64 {
        self.floor.load(Ordering::Acquire)
    }

    /// `(files, valid bytes)` across every open log.
    pub fn totals(&self) -> (u64, u64) {
        (
            self.totals.files.load(Ordering::Acquire),
            self.totals.bytes.load(Ordering::Acquire),
        )
    }

    /// The shared floor handle itself, for a caller that wants to hold it.
    pub fn recovery_floor_handle(&self) -> Arc<AtomicU64> {
        self.floor.clone()
    }

    /// Node-local retention for one queue. The committed RSM watermarks are
    /// supplied by the leader maintenance read. Work is bounded by file count;
    /// `try_write` ensures GC never queues in front of an append already using
    /// this queue.
    pub(crate) fn reclaim_below_txns(
        &self,
        queue_id: u64,
        txns_starts: &std::collections::HashMap<u64, u64>,
        max_files: usize,
    ) -> io::Result<ReclaimProgress> {
        self.reclaim_step(queue_id, txns_starts, max_files, true)
    }

    /// [`QLogReader::reclaim_below_txns`], with copy-forward rewrites allowed
    /// or not (`allow_compact`): a pass lets one rewrite through and unlinks
    /// every dead file it looks at.
    pub(crate) fn reclaim_step(
        &self,
        queue_id: u64,
        txns_starts: &std::collections::HashMap<u64, u64>,
        max_files: usize,
        allow_compact: bool,
    ) -> io::Result<ReclaimProgress> {
        if self.reclaim_paused.load(Ordering::Acquire) > 0 {
            return Ok(ReclaimProgress {
                more: true,
                ..ReclaimProgress::default()
            });
        }
        match self.log(queue_id) {
            Some(log) => {
                let Ok(mut log) = log.try_write() else {
                    return Ok(ReclaimProgress {
                        more: true,
                        ..ReclaimProgress::default()
                    });
                };
                let (files_before, bytes_before) = (log.file_count() as u64, log.bytes());
                let result = log.reclaim_step(txns_starts, max_files, allow_compact);
                let (files_after, bytes_after) = (log.file_count() as u64, log.bytes());
                replace_total(&self.totals.files, files_before, files_after);
                replace_total(&self.totals.bytes, bytes_before, bytes_after);
                result
            }
            None => Ok(ReclaimProgress::default()),
        }
    }

    /// One pass of directory maintenance over every log ([`super::dirx`]):
    /// one step per log — a run built for sealed files that have none, or
    /// adjacent runs merged — and then again over the logs that have more to
    /// do, until none has or `deadline`. Returns the steps taken.
    ///
    /// One step a pass was not enough for a log that seals a build's worth of
    /// files between two passes (16 files: about 200 MB a second at 64 MiB a
    /// file): every pass built, none merged, and the runs a lookup steps
    /// through piled up by one a pass for as long as the load lasted.
    ///
    /// A step reads only sealed, immutable files and is written and verified
    /// with NO lock on the log; taking the finished run is a swap under the
    /// log's write lock.
    pub(crate) fn dirx_maintain(&self, deadline: std::time::Instant) -> usize {
        let mut done = 0;
        let mut ids = self.log_ids();
        let mut first_round = true;
        while !ids.is_empty() {
            let mut more = Vec::new();
            for id in ids {
                if std::time::Instant::now() >= deadline {
                    return done;
                }
                let Some(log) = self.log(id) else { continue };
                let plan = log.read().expect("qlog poisoned").dirx_plan();
                if let Some(plan) = plan {
                    // A sealed file that went away under the step (retention)
                    // fails it: the next pass plans it again.
                    match plan.run().and_then(|b| super::dirx::Run::open(&b.path)) {
                        Ok(run) => {
                            log.write().expect("qlog poisoned").dirx_install(run);
                            done += 1;
                            more.push(id);
                        }
                        Err(e) => tracing::debug!(
                            target: "rsm",
                            log = id,
                            error = %e,
                            "rsm qlog directory step failed; it is planned again",
                        ),
                    }
                }
                if first_round && log.read().expect("qlog poisoned").dirx_has_dead_runs() {
                    log.write().expect("qlog poisoned").dirx_gc();
                }
            }
            first_round = false;
            ids = more;
        }
        done
    }

    /// Build the hash sidecars every log owes, until `deadline`
    /// ([`build_hashsides`]). Returns the sidecars built and their bytes.
    pub(crate) fn hashside_maintain(&self, deadline: std::time::Instant) -> (usize, u64) {
        let logs: Vec<(u64, Arc<RwLock<QLog>>)> = {
            let map = self.logs.read().expect("qlog set poisoned");
            map.iter().map(|(id, l)| (*id, l.clone())).collect()
        };
        build_hashsides(&logs, deadline)
    }

    /// A handle for the sidecar builder's own thread
    /// ([`crate::rsm::txns_refill::spawn_hashside_builder`]): the logs held
    /// weakly, so the thread ends once this set is gone.
    pub(crate) fn hashside_builder(&self) -> HashsideBuilder {
        HashsideBuilder {
            logs: Arc::downgrade(&self.logs),
        }
    }

    /// Directory runs and sealed files outside any run, over every log
    /// (`queen_raft_qlog_dirx`).
    pub fn dirx_totals(&self) -> (usize, usize) {
        let mut out = (0, 0);
        for id in self.log_ids() {
            if let Some(log) = self.log(id) {
                let (runs, uncovered) = log.read().expect("qlog poisoned").dirx_stats();
                out.0 += runs;
                out.1 += uncovered;
            }
        }
        out
    }

    /// Tests: let the next look at every active file start now.
    #[cfg(test)]
    pub(crate) fn forget_active_rests(&self) {
        let mut state = self
            .reclaim_state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for at in state.active_from.values_mut() {
            at.1 = None;
        }
    }

    /// Retention's look at log `log_id`'s ACTIVE file. Retention never frees
    /// an active file, and the writer's idle pass seals an aged one only when
    /// that lets retention free something ([`QLog::seal_helps`]): here the
    /// file is asked for when one of its messages is dead (its partition is
    /// gone, or its watermark has passed the record).
    ///
    /// A pass looks up at most [`ACTIVE_LOOK`] partitions, the first record of
    /// each, and the next pass goes on from there; a look that went through
    /// the whole file and found nothing dead starts over a quarter of the
    /// seal age later, so a queue without retention costs a few lookups every
    /// few minutes. Only an aged file is looked at (a younger one is not
    /// sealed whatever it holds), and only until it is asked for.
    fn judge_active(
        log_id: u64,
        log: &Arc<RwLock<QLog>>,
        state: &mut ReclaimState,
        live_start: &mut dyn FnMut(u64) -> io::Result<Option<u64>>,
        budget: &mut ReclaimBudget,
    ) -> io::Result<()> {
        let seal_age = seal_age_from_env();
        let max = ACTIVE_LOOK.min(budget.lookups);
        if seal_age.is_zero() || max == 0 {
            return Ok(());
        }
        let seal_age_us = i64::try_from(seal_age.as_micros()).unwrap_or(i64::MAX);
        let (from, rest_until) = state.active_from.get(&log_id).copied().unwrap_or((0, None));
        if rest_until.is_some_and(|until| std::time::Instant::now() < until) {
            return Ok(());
        }
        let looked = {
            let g = log.read().expect("qlog poisoned");
            let aged = g
                .active_age_us(super::wall_now_us())
                .is_some_and(|a| a >= seal_age_us);
            if !aged || !g.seal_undecided() {
                return Ok(());
            }
            g.active_firsts(from, max)
        };
        let Some((file_id, firsts)) = looked else {
            return Ok(());
        };
        // Fewer than asked for: the look reached the file's last partition.
        // The next one starts over, after a rest.
        let mut next = match firsts.last() {
            Some((pid, _)) if firsts.len() >= max => (pid.saturating_add(1), None),
            _ => (0, Some(std::time::Instant::now() + seal_age / 4)),
        };
        for (pid, end) in firsts {
            budget.lookups = budget.lookups.saturating_sub(1);
            if live_start(pid)?.is_none_or(|start| end <= start) {
                log.read().expect("qlog poisoned").want_seal(file_id);
                next = (0, None);
                break;
            }
        }
        state.active_from.insert(log_id, next);
        Ok(())
    }

    /// Per-file retention for log `log_id`: judge its sealed files one at a
    /// time from their own `.qidx`, looking up only the partitions that have
    /// records in them, and remember how far each file is known dead.
    ///
    /// `live_start(pid)` answers `Some(txns_start)` when the partition still
    /// exists AND its records go to this log, `None` otherwise (its records here
    /// are dead): the rule the whole-map walk applied, at the cost of the files
    /// judged instead of every partition on the node.
    ///
    /// The judging holds no lock on the log. Only the unlink, and the one
    /// rewrite a pass allows, take its write lock, and only when it is free
    /// (`try_write`): an append never queues behind retention.
    pub(crate) fn reclaim_log(
        &self,
        log_id: u64,
        live_start: &mut dyn FnMut(u64) -> io::Result<Option<u64>>,
        budget: &mut ReclaimBudget,
    ) -> io::Result<ReclaimProgress> {
        let mut out = ReclaimProgress::default();
        if self.reclaim_paused.load(Ordering::Acquire) > 0 {
            out.more = true;
            return Ok(out);
        }
        let mut state = self
            .reclaim_state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let state = &mut *state;
        let Some(log) = self.log(log_id) else {
            state.files.retain(|(l, _), _| *l != log_id);
            state.cursors.remove(&log_id);
            state.active_from.remove(&log_id);
            return Ok(out);
        };
        Self::judge_active(log_id, &log, state, live_start, budget)?;
        let cand = log.read().expect("qlog poisoned").reclaim_candidates();
        state
            .files
            .retain(|(l, id), _| *l != log_id || cand.all_ids.contains(id));

        let cursor = state.cursors.get(&log_id).copied().unwrap_or(0);
        let mut order = cand.eligible;
        let split = order.partition_point(|(id, _)| *id < cursor);
        order.rotate_left(split);

        let mut dead: Vec<u64> = Vec::new();
        let mut rewrite: Option<(u64, u64, std::collections::HashMap<u64, u64>)> = None;
        for (id, bytes) in order {
            if budget.spent() {
                out.more = true;
                break;
            }
            budget.files -= 1;
            out.examined += 1;
            state.cursors.insert(log_id, id.wrapping_add(1));
            let progress = match state.files.entry((log_id, id)) {
                std::collections::hash_map::Entry::Occupied(e) => e.into_mut(),
                std::collections::hash_map::Entry::Vacant(v) => {
                    // Gone or rewritten since the listing: judged later.
                    let view = log.read().expect("qlog poisoned").sealed_view(id, bytes);
                    let Some(view) = view else {
                        continue;
                    };
                    let msg_bytes: u64 = view
                        .records()
                        .filter(|r| r.count > 0)
                        .map(|r| u64::from(r.len))
                        .sum();
                    v.insert(FileProgress {
                        view,
                        pos: 0,
                        dead_bytes: 0,
                        msg_bytes,
                        entry_bytes: bytes
                            .saturating_sub(super::FILE_HEADER_LEN)
                            .saturating_sub(msg_bytes),
                        worth_since: None,
                    })
                }
            };
            match judge_file(progress, live_start, budget)? {
                Judged::Dead => dead.push(id),
                Judged::Unfinished => out.more = true,
                Judged::Live(at) => {
                    if budget.rewrites > 0 && rewrite.is_none() {
                        if let Some(starts) =
                            rewrite_starts(progress, at, cand.compact_pct, live_start, budget)?
                        {
                            // Not before it has stayed worth it for the grace:
                            // most mixed files die whole within seconds.
                            let since = *progress
                                .worth_since
                                .get_or_insert_with(std::time::Instant::now);
                            if since.elapsed() < budget.rewrite_grace {
                                continue;
                            }
                            rewrite = Some((id, bytes, starts));
                            if budget.rewrites > 1 {
                                // The pass calls again for its next rewrite:
                                // stop here, so that call starts at the next
                                // file instead of passing over the candidates
                                // this one would judge and not rewrite.
                                out.more = true;
                                break;
                            }
                        }
                    }
                }
            }
        }
        if dead.is_empty() && rewrite.is_none() {
            return Ok(out);
        }
        // The copy of the one rewrite, OFF the lock: an append never waits
        // for tens of MiB to be read, written and synced
        // ([`super::copy_forward`]). Under the lock only what the log's memory
        // and names need is done, and the unlinks come after it.
        let prepared = match &rewrite {
            Some((id, bytes, starts)) => {
                match super::copy_forward(&cand.dir, *id, *bytes, starts, cand.fsync) {
                    Ok(rw) => Some(rw),
                    Err(e) => {
                        tracing::debug!(
                            target: "rsm",
                            log = log_id,
                            file = id,
                            error = %e,
                            "rsm qlog retention could not rewrite a file this pass",
                        );
                        out.more = true;
                        None
                    }
                }
            }
            None => None,
        };
        let drop_prepared = |rw: Option<super::Rewritten>| {
            if let Some(rw) = rw {
                let _ = std::fs::remove_file(rw.tmp());
            }
        };
        if dead.is_empty() && prepared.is_none() {
            return Ok(out);
        }
        // Only the short part waits for the lock now: an append holds it for
        // microseconds, so wait a little rather than throw a finished copy away.
        let mut guard = None;
        for _ in 0..20 {
            if let Ok(g) = log.try_write() {
                guard = Some(g);
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        let Some(mut guard) = guard else {
            // Appends held the log all along: the verdicts stand until the
            // next pass.
            drop_prepared(prepared);
            out.more = true;
            return Ok(out);
        };
        if self.reclaim_paused.load(Ordering::Acquire) > 0 {
            // A snapshot began linking the files while this pass judged them.
            drop(guard);
            drop_prepared(prepared);
            out.more = true;
            return Ok(out);
        }
        let (files_before, bytes_before) = (guard.file_count() as u64, guard.bytes());
        let applied = guard.reclaim_apply(&dead, prepared);
        let (files_after, bytes_after) = (guard.file_count() as u64, guard.bytes());
        drop(guard);
        replace_total(&self.totals.files, files_before, files_after);
        replace_total(&self.totals.bytes, bytes_before, bytes_after);
        let (applied, doomed, sync) = applied?;
        super::QLog::remove_reclaimed(&cand.dir, &doomed, sync)?;
        out.changed += applied.changed;
        out.compacted += applied.compacted;
        budget.rewrites = budget.rewrites.saturating_sub(applied.compacted);
        for id in &dead {
            state.files.remove(&(log_id, *id));
        }
        if let Some((id, _, _)) = rewrite {
            state.files.remove(&(log_id, id));
        }
        Ok(out)
    }

    pub(crate) fn log_ids(&self) -> Vec<u64> {
        self.logs
            .read()
            .expect("qlog set poisoned")
            .keys()
            .copied()
            .collect()
    }

    pub(crate) fn reclaim_queue_cursor(&self) -> u64 {
        self.reclaim_queue_cursor.load(Ordering::Acquire)
    }

    /// Whether the last retention pass left work behind: it ran out of its
    /// budget, or rewrote a file and may find more. The next pass then gets a
    /// bigger budget ([`crate::rsm::maintenance::reclaim_qlogs`]).
    pub(crate) fn reclaim_backlog(&self) -> bool {
        self.reclaim_backlog.load(Ordering::Acquire)
    }

    pub(crate) fn set_reclaim_backlog(&self, backlog: bool) {
        self.reclaim_backlog.store(backlog, Ordering::Release);
    }

    pub(crate) fn advance_reclaim_queue_cursor(&self, queue_id: u64) {
        self.reclaim_queue_cursor
            .store(queue_id.wrapping_add(1), Ordering::Release);
    }

    /// The consensus-log read below the openraft storage's in-memory window:
    /// every COMPLETE entry record with `from_seq <= seq < end_seq`, merged
    /// across every queue log (the system log included) in `seq` order — the
    /// live-read twin of [`QLogSet::scan_entries`]. It stops at the first seq
    /// that is missing or incomplete; the caller decides whether a short answer
    /// is an error. Reads every candidate file of every log: a rare path (a
    /// follower catching up from before this node's window), never the hot one.
    pub fn entry_records_range(
        &self,
        from_seq: u64,
        end_seq: u64,
    ) -> io::Result<Vec<(EntryRecord, Vec<u64>)>> {
        let from_seq = from_seq.max(1);
        if from_seq >= end_seq {
            return Ok(Vec::new());
        }
        let logs: Vec<(u64, Arc<RwLock<QLog>>)> = self
            .logs
            .read()
            .expect("qlog set poisoned")
            .iter()
            .map(|(qid, l)| (*qid, l.clone()))
            .collect();
        // Every part (whole record or stub) of every seq in the window; the
        // logs holding a part are where the entry's payload records are.
        let mut merge = EntryMerge::default();
        for (qid, log) in logs {
            let parts = log
                .read()
                .expect("qlog poisoned")
                .entry_parts_between(from_seq, end_seq)?;
            for part in parts {
                merge.add(qid, part)?;
            }
        }
        let mut out = Vec::with_capacity(merge.by_seq.len());
        let mut next = from_seq;
        for (seq, parts) in merge.by_seq {
            if seq != next {
                break;
            }
            match parts.verdict(seq)? {
                Verdict::Incomplete(_) => break,
                Verdict::Complete(rec, qids) => out.push((rec, qids)),
            }
            next += 1;
        }
        Ok(out)
    }

    /// This directory's lane count.
    pub fn lanes(&self) -> u64 {
        self.lanes.load(Ordering::Acquire)
    }

    /// This directory's shared-log count (0 = one log per queue).
    pub fn shards(&self) -> u64 {
        self.shards.load(Ordering::Acquire)
    }

    /// The log that holds partition `pid`'s records in queue `queue_id`.
    pub fn log_id_for(&self, queue_id: u64, pid: u64) -> u64 {
        route_log(queue_id, pid, self.lanes(), self.shards())
    }

    /// The open log holding `pid`'s records of queue `queue_id`.
    fn log_for(&self, queue_id: u64, pid: u64) -> Option<Arc<RwLock<QLog>>> {
        self.log(self.log_id_for(queue_id, pid))
    }

    /// The `ReadCache` handle for `(queue_id, pid)` without locking `QLog`.
    fn cache_for(&self, queue_id: u64, pid: u64) -> Option<Arc<super::ReadCache>> {
        let id = self.log_id_for(queue_id, pid);
        self.caches
            .read()
            .expect("qlog caches poisoned")
            .get(&id)
            .cloned()
    }

    /// The record holding `(pid, offset)` in the log `log_id` exactly as it is
    /// stored (a zstd payload stays compressed): what a leader re-sends to a
    /// follower that is behind.
    pub fn read_stored_in(
        &self,
        log_id: u64,
        pid: u64,
        offset: u64,
    ) -> io::Result<Option<crate::rsm::qlog::StoredRecord>> {
        match self.log(log_id) {
            Some(l) => l.read().expect("qlog poisoned").read_stored(pid, offset),
            None => Ok(None),
        }
    }

    /// [`QLog::stored_at_seq`] in log `log_id`: the message record of
    /// `(pid, base_offset)` written at `seq`, read by seq, not through the
    /// index. `None` when the log is not open or holds no such record.
    pub fn stored_at_seq_in(
        &self,
        log_id: u64,
        seq: u64,
        pid: u64,
        base_offset: u64,
    ) -> io::Result<Option<crate::rsm::qlog::StoredRecord>> {
        match self.log(log_id) {
            Some(l) => l
                .read()
                .expect("qlog poisoned")
                .stored_at_seq(seq, pid, base_offset),
            None => Ok(None),
        }
    }

    /// The open log for `queue_id`, or `None` when the applier has never written
    /// (or has removed) that queue. Clones the inner `Arc` so the caller reads
    /// without holding the map lock across the read.
    fn log(&self, queue_id: u64) -> Option<Arc<RwLock<QLog>>> {
        self.logs
            .read()
            .expect("qlog set poisoned")
            .get(&queue_id)
            .cloned()
    }

    /// The open logs that hold queue `queue_id`'s message records, with their
    /// log ids: its shared log when the directory has shards (which holds
    /// other queues' records too), else each of its lane logs that exists.
    /// What a feed read walks for the queue ([`super::QLog::feed_plan`]).
    pub fn queue_logs(&self, queue_id: u64) -> Vec<(u64, Arc<RwLock<QLog>>)> {
        let shards = self.shards();
        let ids: Vec<u64> = if shards > 0 {
            vec![shard_log_id(queue_id % shards)]
        } else {
            (0..self.lanes().max(1))
                .map(|lane| lane_log_id(queue_id, lane))
                .collect()
        };
        ids.into_iter()
            .filter_map(|id| self.log(id).map(|log| (id, log)))
            .collect()
    }

    /// TEMPORARY diagnostic: [`QLog::describe`] of the log holding `pid`.
    pub fn describe(&self, queue_id: u64, pid: u64, offset: u64) -> String {
        let id = self.log_id_for(queue_id, pid);
        match self.log(id) {
            Some(l) => format!(
                "log {id}: {}",
                l.read().expect("qlog poisoned").describe(pid, offset)
            ),
            None => format!("log {id}: not open"),
        }
    }

    /// The whole record holding `(pid, offset)` — the pop payload read. `None`
    /// when the queue is unknown or no live file holds the offset (a gap the pop
    /// render skips, exactly as a segment `read_at_within` miss).
    pub fn read_owned(
        &self,
        queue_id: u64,
        pid: u64,
        offset: u64,
    ) -> io::Result<Option<OwnedRecord>> {
        match self.log_for(queue_id, pid) {
            Some(l) => l.read().expect("qlog poisoned").read_owned(pid, offset),
            None => Ok(None),
        }
    }

    /// [`QLogReader::read_owned`] with the payload as it is stored (a zstd
    /// payload stays compressed): what a pop answered as frames sends.
    pub fn read_stored(
        &self,
        queue_id: u64,
        pid: u64,
        offset: u64,
    ) -> io::Result<Option<crate::rsm::qlog::StoredRecord>> {
        match self.log_for(queue_id, pid) {
            Some(l) => l.read().expect("qlog poisoned").read_stored(pid, offset),
            None => Ok(None),
        }
    }

    /// [`QLogReader::read_owned`] for the consecutive offsets of one
    /// partition ([`QLog::read_owned_hinted`]).
    pub fn read_owned_hinted(
        &self,
        queue_id: u64,
        pid: u64,
        offset: u64,
        hint: &mut Option<u64>,
    ) -> io::Result<Option<OwnedRecord>> {
        let Some(l) = self.log_for(queue_id, pid) else {
            return Ok(None);
        };
        // The lookup under the queue's lock, the read after it.
        let step = l
            .read()
            .expect("qlog poisoned")
            .plan_read(pid, offset, hint)?;
        match step {
            Some(step) => Ok(Some(step.read()?)),
            None => Ok(None),
        }
    }

    /// [`QLogReader::read_owned_hinted`] for a fetch, whose reader may be far
    /// behind its log's end: the same lookup under the queue's lock and the
    /// same read after it, and one thing more. A node drops written pages
    /// behind its tail ([`super::drop_behind_bytes`]), so a reader further
    /// back than that finds nothing in memory, and its partition's records
    /// are not next to each other in the file: read one by one, every record
    /// waits for the disk in turn. So once a record's first byte has waited
    /// ([`COLD_READ`]), the kernel is asked for that record whole and for the
    /// ones after it, up to `end` and to [`super::read_ahead_bytes`]: the
    /// disk reads overlap, and this walk — and the reader's next fetch, which
    /// starts where this one stops — finds them in memory. No record below
    /// what was asked for is timed again. What is read never differs: the
    /// request is a hint to the kernel.
    pub fn read_owned_ahead(
        &self,
        queue_id: u64,
        pid: u64,
        offset: u64,
        end: u64,
        ahead: &mut ReadAhead,
    ) -> io::Result<Option<OwnedRecord>> {
        self.read_owned_ahead_at(
            queue_id,
            pid,
            offset,
            end,
            ahead,
            COLD_READ,
            super::read_ahead_bytes(),
        )
    }

    /// [`QLogReader::read_owned_ahead`] with what counts as a wait and how
    /// many bytes are asked for stated (a test makes every read a cold one).
    #[allow(clippy::too_many_arguments)]
    pub(super) fn read_owned_ahead_at(
        &self,
        queue_id: u64,
        pid: u64,
        offset: u64,
        end: u64,
        ahead: &mut ReadAhead,
        cold: std::time::Duration,
        bytes: u64,
    ) -> io::Result<Option<OwnedRecord>> {
        let Some(l) = self.log_for(queue_id, pid) else {
            return Ok(None);
        };
        // The lookup under the queue's lock, the read after it.
        let step = l
            .read()
            .expect("qlog poisoned")
            .plan_read(pid, offset, &mut ahead.hint)?;
        let Some(step) = step else {
            return Ok(None);
        };
        if bytes > 0 && offset >= ahead.asked_to {
            let began = std::time::Instant::now();
            if step.peek().is_ok() && began.elapsed() >= cold {
                // The records from this one on (the plan's first step is the
                // record itself), looked up under the lock and asked for
                // after it. A lookup that fails asks for nothing: the read
                // below reports what is wrong.
                let mut hint = ahead.hint;
                let steps = l
                    .read()
                    .expect("qlog poisoned")
                    .walk_plan(pid, offset, end, &mut hint, WALK_CHUNK)
                    .unwrap_or_default();
                let mut left = bytes;
                for (i, s) in steps.iter().enumerate() {
                    if i > 0 {
                        if left == 0 {
                            break;
                        }
                        left = left.saturating_sub(u64::from(s.rec.len));
                    }
                    s.will_need();
                    ahead.asked_to = s.rec.end;
                }
            }
        }
        Ok(Some(step.read()?))
    }

    /// Seek a message-list candidate using only the active/sealed indexes.
    pub fn record_before(
        &self,
        queue_id: u64,
        pid: u64,
        high: u64,
        before_us: i64,
    ) -> Option<super::index::Record> {
        self.log_for(queue_id, pid)?
            .read()
            .expect("qlog poisoned")
            .record_before(pid, high, before_us)
    }

    /// Cache a freshly committed append's frame in the process-wide bounded
    /// FIFO `ReadCache` (`DEDUP_INDEX=segment` write-through on the leader's
    /// apply path so immediate pops hit RAM without taking `QLog`'s `RwLock`
    /// or issuing `pread_hashes`).
    pub fn cache_committed_hashes(
        &self,
        queue_id: u64,
        pid: u64,
        base_offset: u64,
        end: u64,
        created_at_us: i64,
        hashes: &[u8],
    ) {
        if hashes.is_empty() {
            return;
        }
        let Some(cache) = self.cache_for(queue_id, pid) else {
            return;
        };
        cache.cache_committed_frame(pid, base_offset, end, created_at_us, hashes);
    }

    /// The O(claimed) forward claim walk of `pid` from `from_offset`, bounded to
    /// `committed_end` (the exactly-once invariant), for the dedup delivered set
    /// / resolve. The qlog twin of `segments::Reader::claim_frames`. A no-op when
    /// the queue is unknown.
    #[allow(clippy::too_many_arguments)]
    pub fn claim_frames(
        &self,
        queue_id: u64,
        pid: u64,
        from_offset: u64,
        committed_end: u64,
        want_hashes: bool,
        cb: &mut dyn FnMut(u64, u64, i64, Option<Vec<u8>>) -> bool,
    ) -> io::Result<()> {
        let _ = self.claim_frames_with_defer(
            queue_id,
            pid,
            from_offset,
            committed_end,
            want_hashes,
            false,
            cb,
        )?;
        Ok(())
    }

    /// [`QLogReader::claim_frames`] with optional `defer` (never perform disk
    /// `pread_hashes` under the caller's consume shard lock).
    ///
    /// Steady-state pops (`want_hashes == true`) hit the global FIFO frame
    /// cache directly without acquiring `QLog`'s `RwLock`. On a cache miss:
    /// - when `defer == true`, returns `Ok(Some(cur))` immediately with zero
    ///   disk I/O so the caller releases its shard lock and preloads off-lock;
    /// - when `defer == false`, drops `QLog`'s `RwLock`, prefetches all misses
    ///   in the chunk with `fadvise_willneed`, reads them, and populates the
    ///   global cache.
    #[allow(clippy::too_many_arguments)]
    pub fn claim_frames_with_defer(
        &self,
        queue_id: u64,
        pid: u64,
        from_offset: u64,
        committed_end: u64,
        want_hashes: bool,
        defer: bool,
        cb: &mut dyn FnMut(u64, u64, i64, Option<Vec<u8>>) -> bool,
    ) -> io::Result<Option<u64>> {
        let Some(l) = self.log_for(queue_id, pid) else {
            return Ok(None);
        };
        if !want_hashes {
            l.read().expect("qlog poisoned").claim_walk_with(
                pid,
                from_offset,
                committed_end,
                false,
                false,
                cb,
            )?;
            return Ok(None);
        }
        let mut cur = from_offset;
        // Zero-lock fast path: consecutive appends whose base_offset == cur are
        // served directly from the global sharded ReadCache without touching
        // QLog's RwLock or binary-searching `.qidx`.
        if let Some(cache) = self.cache_for(queue_id, pid) {
            while cur < committed_end {
                let Some(fr) = cache.frame_get(pid, cur) else {
                    break;
                };
                if fr.end > committed_end || fr.end <= cur {
                    break;
                }
                let base = cur;
                cur = fr.end;
                if !cb(base, fr.end - 1, fr.created_at_us, Some(fr.hashes.to_vec())) {
                    return Ok(None);
                }
            }
            if cur >= committed_end {
                return Ok(None);
            }
        }
        // Fallback path (mid-append offset or cache miss): plan in small chunks
        // under `l.read()`, drop `l.read()`, then either defer cold misses or
        // prefetch + read them off-lock.
        const CLAIM_WALK_CHUNK: usize = 16;
        let mut hint: Option<u64> = None;
        let mut scratch: Vec<u8> = Vec::new();
        let mut fresh: Vec<(u64, u64, super::CachedFrame)> = Vec::new();
        loop {
            let (cache, steps) = l.read().expect("qlog poisoned").claim_plan(
                pid,
                cur,
                committed_end,
                &mut hint,
                CLAIM_WALK_CHUNK,
                !defer,
            )?;
            let planned = steps.len();
            if planned == 0 {
                return Ok(None);
            }
            if !defer {
                for step in &steps {
                    if let super::ClaimHashes::Miss(_, Some(ref f)) = step.hashes {
                        super::fadvise_claim_step(f, &step.rec);
                    }
                }
            }
            fresh.clear();
            for step in steps {
                let r = step.rec;
                let hashes = match step.hashes {
                    super::ClaimHashes::Empty => Vec::new(),
                    super::ClaimHashes::Hit(h) => h.to_vec(),
                    super::ClaimHashes::Miss(file_id, fd) => {
                        if defer {
                            return Ok(Some(cur));
                        }
                        let f = fd.expect("non-deferred claim_plan resolves every miss fd");
                        let h = super::read_claim_miss(&cache, file_id, &f, &r, &mut scratch)?;
                        fresh.push((
                            r.pid,
                            r.base_offset,
                            super::CachedFrame {
                                end: r.end,
                                created_at_us: r.created_at_us,
                                hashes: h.clone(),
                            },
                        ));
                        h.to_vec()
                    }
                };
                cur = r.end;
                if !cb(r.base_offset, r.end - 1, r.created_at_us, Some(hashes)) {
                    cache.cache_evict_many(&fresh);
                    return Ok(None);
                }
            }
            cache.cache_evict_many(&fresh);
            if planned < CLAIM_WALK_CHUNK {
                return Ok(None);
            }
        }
    }

    /// [`QLogReader::claim_frames`] over messages whose index rows left the
    /// store. Two things differ. The hash blocks it reads stay out of the
    /// hash cache (each record is read once, and nothing but the band reads
    /// of `DEDUP_INDEX=segment` would clear them again). And the queue's lock
    /// is held only while the next [`WALK_CHUNK`] records are looked up in
    /// the index ([`QLog::walk_plan`]): their hash blocks are read with the
    /// lock released, so a group reading a queue's history does not hold the
    /// appends to that queue behind its disk reads.
    pub fn walk_frames(
        &self,
        queue_id: u64,
        pid: u64,
        from_offset: u64,
        committed_end: u64,
        want_hashes: bool,
        cb: &mut dyn FnMut(u64, u64, i64, Option<Vec<u8>>) -> bool,
    ) -> io::Result<()> {
        let Some(l) = self.log_for(queue_id, pid) else {
            return Ok(());
        };
        if !want_hashes {
            // The index alone: nothing is read from the files.
            return l.read().expect("qlog poisoned").claim_walk_with(
                pid,
                from_offset,
                committed_end,
                false,
                false,
                cb,
            );
        }
        let dir = l.read().expect("qlog poisoned").dir().to_path_buf();
        let mut cur = from_offset;
        let mut hint: Option<u64> = None;
        let mut scratch: Vec<u8> = Vec::new();
        // Old messages are in files the page cache no longer holds (a node
        // drops written pages behind its tail). Read one by one, every record
        // waits for the disk in turn, and twice: here for its ids, then in
        // the pop's render for its payload. So once a read has waited
        // ([`COLD_READ`]), the kernel is asked for every record of a chunk,
        // whole, before the chunk is read: the disk reads overlap, and the
        // render finds its payloads in memory. A read that did not wait
        // turns it off again.
        let mut cold = false;
        loop {
            let steps = l.read().expect("qlog poisoned").walk_plan(
                pid,
                cur,
                committed_end,
                &mut hint,
                WALK_CHUNK,
            )?;
            let planned = steps.len();
            let advised = cold;
            if advised {
                for step in &steps {
                    step.will_need();
                }
            }
            for (i, step) in steps.iter().enumerate() {
                let began = std::time::Instant::now();
                let hashes = super::read_walk_hashes(&dir, step, &mut scratch)?;
                if i == 0 {
                    cold = began.elapsed() >= COLD_READ;
                    if cold && !advised {
                        for step in &steps {
                            step.will_need();
                        }
                    }
                }
                let r = &step.rec;
                cur = r.end;
                if !cb(r.base_offset, r.end - 1, r.created_at_us, Some(hashes)) {
                    return Ok(());
                }
            }
            if planned < WALK_CHUNK {
                return Ok(()); // the committed tail, or the end of what is there
            }
        }
    }

    /// The committed dedup rows (or shape, when `!with_hashes`) of `pid` from
    /// `from_base`, bounded to `committed_end` — the dedup probe / resolve / seed
    /// authority. The qlog twin of `segments::Reader::committed_dedup_rows` /
    /// `committed_dedup_shape`. Empty when the queue is unknown.
    ///
    /// PLAN_RAFT_DRAIN_FIX P3: the index walk + cache probes run under the
    /// queue's read lock; the misses' hashes-only `pread`s run AFTER it is
    /// released (committed records are immutable, each miss holds its fd), so a
    /// whole-window read never holds the applier's append behind its I/O.
    pub fn committed_frames(
        &self,
        queue_id: u64,
        pid: u64,
        from_base: u64,
        committed_end: u64,
        with_hashes: bool,
    ) -> io::Result<Vec<CommittedFrame>> {
        match self.log_for(queue_id, pid) {
            Some(l) => {
                let plan = l.read().expect("qlog poisoned").committed_frames_plan(
                    pid,
                    from_base,
                    committed_end,
                    with_hashes,
                )?;
                Ok(super::committed_of(plan.finish()?))
            }
            None => Ok(Vec::new()),
        }
    }

    /// The boot refill's reads for `(queue_id, pid, from_base, committed_end)`
    /// spans, one [`FileReads`] per `.qlog` file of every log they live in:
    /// what [`QLogReader::committed_frames`] of each span would read, without
    /// reading it ([`QLog::refill_reads`]). A span of an unknown queue has none.
    pub(crate) fn refill_reads(&self, spans: &[(u64, u64, u64, u64)]) -> Vec<FileReads> {
        let mut by_log: BTreeMap<u64, Vec<(u64, u64, u64)>> = BTreeMap::new();
        for &(queue_id, pid, from_base, committed_end) in spans {
            by_log
                .entry(self.log_id_for(queue_id, pid))
                .or_default()
                .push((pid, from_base, committed_end));
        }
        let mut out = Vec::new();
        for (log_id, spans) in by_log {
            if let Some(l) = self.log(log_id) {
                out.extend(l.read().expect("qlog poisoned").refill_reads(&spans));
            }
        }
        out
    }

    /// PLAN_RAFT_DRAIN_FIX P3.1: the committed records of `pid` overlapping any
    /// of the dedup front's `(min_base, max_off)` bands, bounded to
    /// `committed_end`, with their hash blocks — see
    /// [`QLog::committed_hashes_in_bands`]. Same lock split as
    /// [`QLogReader::committed_frames`]. Empty when the queue is unknown.
    pub fn committed_hashes_in_bands(
        &self,
        queue_id: u64,
        pid: u64,
        bands: &[(u64, u64)],
        committed_end: u64,
    ) -> io::Result<Vec<BandFrame>> {
        match self.log_for(queue_id, pid) {
            Some(l) => {
                let plan = l
                    .read()
                    .expect("qlog poisoned")
                    .band_plan(pid, bands, committed_end)?;
                plan.finish()
            }
            None => Ok(Vec::new()),
        }
    }

    /// `queue_id` for a `(tenant, queue)`, so a caller that holds the names can
    /// key the reads without reaching for [`QLogSet`].
    pub fn queue_id_of(tenant: &str, queue: &str) -> u64 {
        QLogSet::queue_id_of(tenant, queue)
    }

    /// Whether the reader has an open log for `queue_id` — for the reopen test,
    /// which asserts a restart rebuilt the map.
    #[cfg(test)]
    pub fn has_queue(&self, queue_id: u64) -> bool {
        self.logs
            .read()
            .expect("qlog set poisoned")
            .contains_key(&queue_id)
    }
}

#[cfg(test)]
mod through_tests {
    use std::sync::mpsc::{channel, Receiver};
    use std::sync::Arc;
    use std::time::Duration;

    use super::QlogTails;

    fn wait_in_thread(t: &Arc<QlogTails>, seq: u64) -> Receiver<std::io::Result<()>> {
        let (tx, rx) = channel();
        let t = t.clone();
        std::thread::spawn(move || {
            let _ = tx.send(t.wait_synced(seq));
        });
        rx
    }

    #[test]
    fn a_durable_point_waits_for_the_fsync_of_the_entries_it_records() {
        let t = Arc::new(QlogTails::default());
        t.note_synced(&[(1, 5)], 5);
        assert!(t.wait_synced(5).is_ok(), "fsync'd already");

        let rx = wait_in_thread(&t, 8);
        assert!(
            rx.recv_timeout(Duration::from_millis(100)).is_err(),
            "6..8 are written, not fsync'd"
        );
        t.note_synced(&[(1, 8)], 8);
        assert!(rx
            .recv_timeout(Duration::from_secs(5))
            .expect("woken")
            .is_ok());

        // A Raft cut at 7: what is written there next is not fsync'd yet.
        t.truncate_from(7);
        let rx = wait_in_thread(&t, 7);
        assert!(rx.recv_timeout(Duration::from_millis(100)).is_err());
        // A failed sync ends the wait with the error; what was fsync'd before
        // it stays so.
        t.note_failed("EIO".into());
        let e = rx
            .recv_timeout(Duration::from_secs(5))
            .expect("woken")
            .unwrap_err();
        assert!(e.to_string().contains("EIO"), "{e}");
        assert!(t.wait_synced(6).is_ok());
    }
}
