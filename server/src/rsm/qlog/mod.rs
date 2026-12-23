//! `rsm/qlog/` — the per-queue append-only log store of
//! `ALICE_PGLESS_NEWARCH.md` §3 (Phase A).
//!
//! A queue's messages live ONCE, appended in the leader's order, in that
//! queue's own rolling log files (`<root>/q<queue_id>/rNNNNNNNN.qlog`). The log
//! IS the write-ahead log and the byte store: nothing writes a payload a second
//! time. This module is that store, in three pieces:
//!
//! - the record ([`record`]): `len` and the checksum each cover every byte
//!   after themselves, so the file is self-describing and a torn tail is caught
//!   by the checksum;
//! - the sparse index ([`index`]): the active file's in RAM, a sealed file's
//!   immutable beside it (`.qidx`) and rebuildable by scanning;
//! - the writer ([`QLog`]): rolling files, group commit, one fsync per group, a
//!   torn tail truncated at open. It is reclaimed only by retention.
//!
//! # Who reads it
//!
//! A pop reads the payload from the queue log ([`QLog::read_owned`]), and the
//! dedup authority reads the hashes of each append from it
//! ([`QLog::committed_frames`] / [`QLog::claim_walk`]). Those reads run on
//! OTHER threads than the log writer (a pop's on the blocking pool, a probe on
//! the planner), so the writer owns each queue's [`QLog`] behind an `RwLock` and
//! hands out a cloneable reader ([`set::QLogReader`]); see [`set`].
//!
//! The transaction fields are in the record format ([`record`]), but nothing
//! acts on them: a `txn_kind == 1` record round-trips.
//!
//! # Determinism (I2)
//!
//! The writer reads NO clock and NO randomness. `seq` and `created_at_us` are
//! INPUTS the caller (the leader) supplies per record; recovery and the index
//! derive everything else from the bytes on disk. The only environment this
//! module touches is the file system.
//!
//! # Durability contract (§5)
//!
//! A single-queue message is durable ⇔ its record is fsync'd, untorn, in its
//! queue log. [`QLog::append_group`] writes a whole group with ONE fsync and
//! returns each record's `(file_id, byte_offset)`; a crash mid-group leaves an
//! un-fsync'd tail that [`QLog::open`] truncates. Sealed files are fully
//! durable (each group was fsync'd before the roll), so a torn or damaged
//! record in a SEALED file is corruption and is surfaced, never truncated —
//! only the ACTIVE (last) file has a torn tail.
//!
//! # Phase C: the queue logs are the ONLY write-ahead log
//!
//! For every entry of a group the log writer writes, into EVERY queue log the
//! entry's effects touch, the entry's `Append` payload records (indexed)
//! followed by ONE payload-free ENTRY record ([`record::REC_ENTRY`]:
//! `seq` = the entry index, `created_at` = the entry's `now_us`, the `pid` slot
//! = `copies`, the number of logs that got the same record, and the exact
//! `encode_entry_payload_free` bytes as its payload). An entry that touches no
//! queue goes to the SYSTEM log ([`set::SYSTEM_QUEUE_ID`], `q0/`). Then ONE
//! fsync of every touched log, and only then apply and the answer. Entry
//! records are never indexed ([`index`] holds messages only), so no pop, dedup
//! or claim read can see them.
//!
//! Recovery ([`set::QLogSet::scan_entries`]) merges every log's entry records by
//! `seq`, dedups the copies, and delivers the gapless prefix of COMPLETE entries
//! (all `copies` found) from the store's durable index + 1; everything at or
//! above the first missing/incomplete seq is the unacknowledged tail of a group
//! whose fsyncs did not all land, and [`set::QLogSet::truncate_from`] drops it
//! ([`QLog::truncate_seq_from`]) before the writer reuses those seqs. Retention
//! ([`QLog::unlink_dead_files`]) never drops a file holding a record above the
//! RECOVERY FLOOR (the store's durable index, raised at each durable point).
//!
//! ## The stub layout (`QUEEN_QLOG_ENTRY_LAYOUT=stub`)
//!
//! Writing the whole entry record into every touched log makes an entry cost
//! `touched logs × entry bytes`: one entry of a busy cycle touches hundreds of
//! queues, so the copies swamp the payloads (measured 2026-09-25: 99% of the
//! bytes at 1000 queues). With the stub layout the LOWEST touched log id gets
//! the whole record and every other touched log a 61-byte stub
//! ([`record::REC_ENTRY_STUB`]: same header, the whole record's digest and
//! length). `copies` still counts every touched log and recovery still needs
//! every part, so the durability rule is the one above; only the bytes change.
//! The readers accept both layouts, mixed in one directory.

pub mod codec;
pub mod dirx;
pub mod entry_hashes;
pub(crate) mod hashside;
pub mod index;
pub(crate) mod pool;
pub mod record;
pub mod set;

#[cfg(test)]
mod band_tests;
#[cfg(test)]
mod recovery_tests;
#[cfg(test)]
mod refill_tests;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod wal_tests;

use crate::obs::panic_policy::LockExt;
use std::collections::{BTreeMap, HashMap};
use std::fs::{File, OpenOptions};
use std::io::{self, BufReader, Read, Seek, SeekFrom, Write};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

/// The `.qlog` file header magic (§3): `QNQLOG1\0`. Distinct from the raft
/// log's `QNRLOG1\0` and the segment index's `QQIDX1`.
const FILE_MAGIC: [u8; 8] = *b"QNQLOG1\0";

/// The fixed file header: `magic(8) | file_id:u64 | first_seq:u64 |
/// reserved:u64`. `first_seq` is the `seq` of the file's first record (the
/// leader's order stamp), written when the file is created; it is advisory in
/// Phase A (every record carries its own `seq`) and reserved for the
/// offsets-log interleaving of §3.1. An empty file that never took a record
/// still carries the `first_seq` it was created for.
const FILE_HEADER_LEN: u64 = 32;

/// The first file id a fresh queue creates.
const FIRST_FILE_ID: u64 = 1;

/// The `first_seq` of a file created AHEAD of its roll ([`QLog::roll`]) and
/// not taken yet: the roll writes the real one. A newest file still carrying
/// it never held an acknowledged record, and [`QLog::open`] removes it.
///
/// Each log's next file is created in the background once the active one is
/// half full, so the roll only writes the new file's `first_seq` instead of
/// creating it and fsyncing it and its directory on the log writer.
const PRECREATED: u64 = u64::MAX;

/// The default roll size for a `.qlog` file. The log is the store, so a file is
/// reclaimed only by retention (§5); this bounds how much one file mixes, which
/// is the granularity whole-file unlink can drop (§3.3).
pub const DEFAULT_SEGMENT_BYTES: u64 = 64 * 1024 * 1024;

/// Below this a "segment" is not a segment; a typo must not turn every record
/// into its own file.
const MIN_SEGMENT_BYTES: u64 = FILE_HEADER_LEN + 1;

/// The same bound for `QUEEN_RAFT_SEGMENT_BYTES`; below it only tests roll.
const MIN_SEGMENT_BYTES_ENV: u64 = 1024;

/// Zero-filled preallocation ahead of the active file's logical end. On
/// ext4/xfs an `fdatasync` that grows the file (new size, newly allocated
/// blocks) commits the filesystem journal: ~24 KB of device writes and a second
/// cache flush per call, measured at 62% of all device bytes on a 1000-partition
/// queue. An `fdatasync` that overwrites already-written blocks inside the
/// file's size commits nothing. `fallocate` does not help: the first write into
/// an unwritten extent converts it, which is itself a journaled change, so the
/// run is written with real zeros. Zeros cost one extra write of every log byte,
/// so preallocation pays only while the log's bytes-per-sync is under about one
/// journal commit — it is adaptive, per log, and off under [`Fsync::Off`].
const PREALLOC_CHUNK: u64 = 1024 * 1024;

/// The zero run's size: [`PREALLOC_CHUNK`], or `QUEEN_RAFT_QLOG_PREALLOC_KB`
/// (0 = never preallocate). The run is refilled when less than a quarter of it
/// is left ahead of the logical end.
fn prealloc_chunk() -> u64 {
    static CHUNK: OnceLock<u64> = OnceLock::new();
    *CHUNK.get_or_init(|| {
        crate::config::env_u64("QUEEN_RAFT_QLOG_PREALLOC_KB").map_or(PREALLOC_CHUNK, |kb| kb * 1024)
    })
}
/// Preallocate only while the log's bytes-per-sync estimate is below this.
const PREALLOC_MAX_BYTES_PER_SYNC: u64 = 32 * 1024;

/// Preallocate only after this many syncs of a log unless
/// `QUEEN_RAFT_QLOG_PREALLOC_MIN_SYNCS` says otherwise (PLAN_QLOG_ENTRY_BYTES.md
/// §6): with the stub layout every log is small per sync, and an ungated run
/// zero-filled 1 MiB ahead of every one of them (1 GB of zeros at 1000 queues,
/// 2.1 GB for 2000 idle queues in 25 s).
const PREALLOC_MIN_SYNCS: u64 = 64;

/// `QUEEN_RAFT_QLOG_PREALLOC_MIN_SYNCS` (default [`PREALLOC_MIN_SYNCS`]; 0 =
/// ungated): preallocate only once a log has been synced this many times — sustained
/// traffic, not a queue's create and first contact — and size the run to about
/// that many syncs of its bytes-per-sync (clamped to [`PREALLOC_MIN_RUN`] ..
/// the chunk), so a trickling log gets a small run and an idle one none. A
/// growing `fdatasync` costs one journal commit (~24 KB and a second flush);
/// a run of `n × bytes-per-sync` zeros saves about `n` of them.
fn prealloc_min_syncs() -> u64 {
    static N: OnceLock<u64> = OnceLock::new();
    *N.get_or_init(|| {
        crate::config::env_u64("QUEEN_RAFT_QLOG_PREALLOC_MIN_SYNCS").unwrap_or(PREALLOC_MIN_SYNCS)
    })
}

/// The smallest run [`prealloc_min_syncs`] sizes.
const PREALLOC_MIN_RUN: u64 = 64 * 1024;

/// The zero run to keep ahead of a log's end, or `None` for none: `chunk`
/// while the log's `bytes_per_sync` is known and small; with the
/// sustained-traffic gate (`min_syncs > 0`), nothing until the log has been
/// synced `min_syncs` times, then `min_syncs × bytes_per_sync` clamped to
/// [`PREALLOC_MIN_RUN`] .. `chunk`.
fn prealloc_run(chunk: u64, min_syncs: u64, syncs: u64, bytes_per_sync: u64) -> Option<u64> {
    if chunk == 0 || bytes_per_sync == 0 || bytes_per_sync >= PREALLOC_MAX_BYTES_PER_SYNC {
        return None;
    }
    if min_syncs == 0 {
        return Some(chunk);
    }
    if syncs < min_syncs {
        return None;
    }
    Some(
        bytes_per_sync
            .saturating_mul(min_syncs)
            .clamp(PREALLOC_MIN_RUN.min(chunk), chunk),
    )
}

/// How the group fsync reaches the platter.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fsync {
    /// `F_FULLFSYNC` on macOS, `fdatasync` elsewhere: the barrier a real
    /// deployment uses.
    Full,
    /// `fdatasync` on Linux, a plain `fsync` on macOS (does NOT guarantee the
    /// platter on macOS): for tests and the laptop smoke.
    Data,
    /// No fsync at all. Tests only: a `kill -9` keeps the page cache, so the
    /// bookkeeping is falsified without paying for a barrier.
    Off,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct QLogOptions {
    /// Roll to a new file once the active one is at or over this size. Checked
    /// before a group is written, so a file never overshoots by more than one
    /// group; a group larger than the limit still goes to a file of its own.
    pub segment_bytes: u64,
    pub fsync: Fsync,
}

impl Default for QLogOptions {
    fn default() -> QLogOptions {
        QLogOptions {
            segment_bytes: DEFAULT_SEGMENT_BYTES,
            fsync: Fsync::Full,
        }
    }
}

impl QLogOptions {
    /// Resolve from the environment (`QUEEN_RAFT_SEGMENT_BYTES`). Boot only.
    pub fn from_env() -> QLogOptions {
        let mut o = QLogOptions::default();
        if let Some(v) = crate::config::env_u64("QUEEN_RAFT_SEGMENT_BYTES") {
            o.segment_bytes = v.max(MIN_SEGMENT_BYTES_ENV);
        }
        o
    }

    /// Small files and a cheap barrier: a handful of appends rolls a file and
    /// exercises the seal, the drop and the recovery scan. No env, no clock.
    pub fn testing(segment_bytes: u64) -> QLogOptions {
        QLogOptions {
            segment_bytes: segment_bytes.max(MIN_SEGMENT_BYTES),
            fsync: Fsync::Off,
        }
    }

    /// The same, but with a real barrier for a durability run.
    pub fn testing_durable(segment_bytes: u64, fsync: Fsync) -> QLogOptions {
        QLogOptions {
            segment_bytes: segment_bytes.max(MIN_SEGMENT_BYTES),
            fsync,
        }
    }
}

// ---------------------------------------------------------------------------
// The record a caller appends, and the record it reads back
// ---------------------------------------------------------------------------

/// The transaction envelope of an appended record (Phase B). Phase A stores it
/// verbatim and never acts on it.
#[derive(Clone, Copy, Debug)]
pub struct TxnInput<'a> {
    pub gtid: u128,
    pub participants: &'a [u64],
}

/// One record to append: what a caller hands [`QLog::append_group`]. `seq` and
/// `created_at_us` are the leader's inputs (I2 — never read from a clock here).
/// `hashes` is `16 * count` bytes (the per-message txn-id hashes); `payload` is
/// the packed message bytes.
#[derive(Clone, Copy, Debug)]
pub struct RecordInput<'a> {
    pub seq: u64,
    pub pid: u64,
    pub base_offset: u64,
    pub count: u32,
    pub created_at_us: i64,
    pub txn: Option<TxnInput<'a>>,
    pub hashes: &'a [u8],
    pub payload: &'a [u8],
}

/// One payload-free ENTRY record to append (Phase C, [`record::REC_ENTRY`]): the
/// log writer's copy of an entry, written into EVERY queue log the entry's
/// effects touch (or into the system log, [`set::SYSTEM_QUEUE_ID`]). `seq` is the
/// entry index, `now_us` the entry's clock, `copies` how many logs receive this
/// same record, and `entry` the exact `encode_entry_payload_free` bytes the raft
/// log used to hold. It is NOT a message: it is never indexed, so no pop, dedup
/// or claim read can ever see it.
#[derive(Clone, Copy, Debug)]
pub struct EntryInput<'a> {
    pub seq: u64,
    pub now_us: i64,
    pub copies: u32,
    /// The Raft term of the entry (openraft log storage); `0` on the local
    /// replicator. Stored in the record's `base_offset` slot.
    pub term: u64,
    pub entry: &'a [u8],
}

/// One entry STUB to append ([`record::REC_ENTRY_STUB`]): an entry's part in a
/// log that does not hold its whole record (`QUEEN_QLOG_ENTRY_LAYOUT=stub`).
/// The header fields are the whole record's; `digest`/`len` name its bytes.
#[derive(Clone, Copy, Debug)]
pub struct EntryStubInput {
    pub seq: u64,
    pub now_us: i64,
    pub copies: u32,
    pub term: u64,
    /// [`record::entry_digest`] of the whole record's entry bytes.
    pub digest: u64,
    pub len: u32,
}

/// One record of a mixed group ([`QLog::write_mixed`]): a message or an entry.
/// Within one group, records must come in non-decreasing `seq` order (the writer
/// emits each entry's payload records, then its entry record, entry by entry).
#[derive(Clone, Copy, Debug)]
pub enum WriteRecord<'a> {
    Msg(RecordInput<'a>),
    /// A message record whose `payload` is ALREADY zstd-compressed
    /// ([`codec::compress_one`]); written with [`record::FLAG_PAYLOAD_ZSTD`].
    Zstd(RecordInput<'a>),
    Entry(EntryInput<'a>),
    /// A whole entry record whose `entry` bytes are the ELIDED form
    /// ([`entry_hashes::elide`]): the hash lists of the `Append`s whose
    /// message records come before it in this log were left out. Written as
    /// [`record::REC_ENTRY_ELIDED`]; read back as the [`WriteRecord::Entry`] it
    /// was made from.
    EntryElided(EntryInput<'a>),
    EntryStub(EntryStubInput),
}

impl WriteRecord<'_> {
    /// The record's `seq` (the entry index it belongs to).
    pub fn seq(&self) -> u64 {
        match self {
            WriteRecord::Msg(r) | WriteRecord::Zstd(r) => r.seq,
            WriteRecord::Entry(e) | WriteRecord::EntryElided(e) => e.seq,
            WriteRecord::EntryStub(s) => s.seq,
        }
    }
}

/// One entry record read back by [`QLog::entry_records_from`] (checksum
/// verified): what Phase C recovery merges across the queue logs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EntryRecord {
    pub seq: u64,
    pub now_us: i64,
    /// How many queue logs the writer wrote this entry record to (≥ 1).
    pub copies: u32,
    /// The Raft term the record carries (`0` from the local replicator).
    pub term: u64,
    /// The payload-free entry bytes, exactly as written.
    pub entry: Vec<u8>,
}

/// One entry stub read back ([`record::REC_ENTRY_STUB`], checksum verified).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EntryStub {
    pub seq: u64,
    pub now_us: i64,
    pub copies: u32,
    pub term: u64,
    /// [`record::entry_digest`] of the whole record's entry bytes.
    pub digest: u64,
    pub len: u32,
}

/// An entry's part in one log: its whole record, or a stub naming it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EntryPart {
    Full(EntryRecord),
    Stub(EntryStub),
}

impl EntryPart {
    pub fn seq(&self) -> u64 {
        match self {
            EntryPart::Full(r) => r.seq,
            EntryPart::Stub(s) => s.seq,
        }
    }

    /// `(copies, term, now_us)`: what every part of one entry must agree on.
    pub fn head(&self) -> (u32, u64, i64) {
        match self {
            EntryPart::Full(r) => (r.copies, r.term, r.now_us),
            EntryPart::Stub(s) => (s.copies, s.term, s.now_us),
        }
    }
}

/// The transaction envelope of a record read back (Phase B).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OwnedTxn {
    pub gtid: u128,
    pub participants: Vec<u64>,
}

/// A record read back in full: the checksum has passed before any of this is
/// returned.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OwnedRecord {
    pub seq: u64,
    pub pid: u64,
    pub base_offset: u64,
    pub count: u32,
    pub created_at_us: i64,
    pub txn: Option<OwnedTxn>,
    pub hashes: Vec<u8>,
    pub payload: Vec<u8>,
}

/// A message record as it is stored: its payload is NOT decompressed (a leader
/// re-sends it to a follower in this form, [`codec::StoredPayload`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredRecord {
    pub seq: u64,
    pub pid: u64,
    pub base_offset: u64,
    pub count: u32,
    pub created_at_us: i64,
    pub zstd: bool,
    pub payload: Vec<u8>,
}

/// A group encoded for one position of the active file (the writer's second
/// phase, [`QLog::encode_group`]): the bytes, each record's position, and the
/// index rows the message records get once published.
pub(crate) struct EncodedGroup {
    buf: Vec<u8>,
    locs: Vec<Loc>,
    new_recs: Vec<index::Record>,
    max_seq: u64,
    /// `(seq, offset)` of the first record of each seq in the group (the
    /// sparse seq points' candidates, [`SeqPoints`]).
    seq_starts: Vec<(u64, u64)>,
}

/// Where one appended record landed: what a caller indexes it by.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Loc {
    pub file_id: u64,
    pub offset: u64,
}

/// The result of [`QLog::locate`]: the file, byte offset, on-disk length and
/// message count of the record that holds a `(pid, offset)`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Located {
    pub file_id: u64,
    pub offset: u64,
    pub len: u32,
    pub count: u32,
}

/// One append's committed dedup facts, served from the queue log for the
/// `DEDUP_INDEX=segment` read path: `(base_offset) -> (end, created_at,
/// hashes)`, with `end` EXCLUSIVE (`base_offset + count`). Produced by
/// [`QLog::committed_frames`] / [`QLog::claim_walk`], already bounded to the
/// committed tail (`end <= committed_end`) so an applied-but-uncommitted record
/// never appears — the exactly-once invariant (lever 1, `ALICE_PGLESS_NEWARCH.md`
/// §9).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommittedFrame {
    pub base_offset: u64,
    /// Exclusive end (`base_offset + count`).
    pub end: u64,
    pub created_at_us: i64,
    /// `16 * count` bytes in frame order, or empty when the caller asked for the
    /// shape only.
    pub hashes: Vec<u8>,
}

/// PLAN_RAFT_DRAIN_FIX P3.1: one committed record's dedup facts as the BAND read
/// ([`QLog::committed_hashes_in_bands`]) returns them — the [`CommittedFrame`]
/// shape, with the hash block SHARED with the read cache (P3.3) instead of
/// copied. `end` is EXCLUSIVE (`base_offset + count`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BandFrame {
    pub base_offset: u64,
    pub end: u64,
    pub created_at_us: i64,
    /// `16 * count` bytes in frame order (empty for a shape-only read).
    pub hashes: Arc<[u8]>,
}

/// PLAN_RAFT_DRAIN_FIX P3.1: the push dedup verdict over band frames — the MIN
/// in-window (`created >= floor_us`) offset `hash` occurs at, or `None`.
/// `frames` ascend by base (as [`QLog::committed_hashes_in_bands`] returns them),
/// so the first in-window hit is the minimum: exactly
/// [`crate::rsm::dedup::scan_seg_rows_for_hash`] over the same records.
pub fn min_in_window_offset(frames: &[BandFrame], hash: &[u8; 16], floor_us: i64) -> Option<u64> {
    for f in frames {
        if f.created_at_us < floor_us {
            continue; // whole append out of window; keep walking
        }
        for (i, h) in f.hashes.chunks_exact(record::HASH_LEN).enumerate() {
            if h == &hash[..] {
                return Some(f.base_offset + i as u64);
            }
        }
    }
    None
}

/// One record's metadata as [`QLog::scan_from`] walks a partition. The index
/// entry plus the file it is in; the callback reads the bytes itself (via
/// [`QLog::read_record`]) only if it wants them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ScanEntry {
    pub pid: u64,
    pub base_offset: u64,
    pub end: u64,
    pub count: u32,
    pub created_at_us: i64,
    pub file_id: u64,
    pub offset: u64,
    pub len: u32,
}

/// One `.qlog` file as the store knows it — what [`QLog::unlink_dead_files`]
/// hands the retention predicate. `min`/`max_created_at_us` are `i64::MAX` /
/// `i64::MIN` for a file that holds no record.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FileMeta {
    pub id: u64,
    /// The `seq` of the first record the file was created for (advisory).
    pub first_seq: u64,
    /// Valid bytes on disk, the 32-byte header included.
    pub bytes: u64,
    /// MESSAGE records in the file (entry records, Phase C, are not counted:
    /// they are not indexed).
    pub records: u64,
    /// A sealed file is immutable and has a `.qidx`; the active (last) file
    /// does not and is never sealed.
    pub sealed: bool,
    /// Over message records only.
    pub min_created_at_us: i64,
    pub max_created_at_us: i64,
    /// Phase C: an UPPER BOUND on the `seq` of every record (message OR entry)
    /// in the file — what the recovery floor guards ([`QLog::unlink_dead_files`]).
    /// Exact for the active file and for a file this process sealed; for a
    /// sealed file found at [`QLog::open`] it is the next file's `first_seq - 1`
    /// (a queue log's seqs never decrease, and a group is written whole into
    /// one file after any roll, so every record of a file is below the first
    /// record of the next). `0` for a file that holds no record.
    pub max_seq: u64,
    /// Whether the file's index has been read and its record checksum verified
    /// in this process, and `min`/`max_created_at_us` taken from it. A file
    /// this process wrote, sealed or rebuilt is; one [`QLog::open`] found is
    /// not until [`QLog::check_index`] has read it (the boot maps indexes
    /// without reading them). Retention judges no unchecked file: it would
    /// decide on index rows nothing has verified, and on a time range it does
    /// not have yet.
    pub checked: bool,
}

/// One run of records a leader sends in a DELTA snapshot: bytes
/// `[start, end)` of one `.qlog` file of the log in directory `log_dir`
/// (`q<id>`), whole records, every one with `seq` in the range asked for
/// ([`set::QLogReader::seq_runs`]). The receiver keeps its own files and
/// appends these ([`QLog::append_raw`]): a node that was away gets what it
/// missed, not the leader's whole log.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SeqRun {
    pub log_dir: String,
    pub file_id: u64,
    pub path: PathBuf,
    pub start: u64,
    pub end: u64,
}

/// The bytes `[start, end)` of the `.qlog` at `path` (`bytes` long) that hold
/// its records with `seq` in `(after, upto]`; `None` when it holds none. A
/// file the range covers whole is taken with no read; one it cuts is scanned
/// to its records' boundaries. Seqs never decrease along a file.
pub(crate) fn seq_run(
    path: &Path,
    bytes: u64,
    first_seq: u64,
    max_seq: u64,
    after: u64,
    upto: u64,
) -> io::Result<Option<(u64, u64)>> {
    if first_seq > after && max_seq <= upto {
        return Ok(Some((FILE_HEADER_LEN, bytes)));
    }
    let (mut start, mut end) = (None, FILE_HEADER_LEN);
    let (_, torn) = scan_records_at(path, FILE_HEADER_LEN, bytes, |h, pos, rec| {
        if h.seq > upto {
            return Ok(false);
        }
        if h.seq > after {
            start.get_or_insert(pos);
            end = pos + rec.len() as u64;
        }
        Ok(true)
    })?;
    if let Some((at, why)) = torn {
        return Err(corrupt(
            path,
            &format!("damaged record at byte {at} while reading a snapshot's run: {why}"),
        ));
    }
    Ok(start.map(|s| (s, end)))
}

/// Cut the queue log in `dir` above `after` — on its files, before anything
/// opens it: every file whose first record is above `after` is removed, and
/// the one the cut falls in is truncated at its first record above it (its
/// index removed: it is the active file now, which the open scans). Answers
/// the bytes dropped.
///
/// What a DELTA snapshot's swap does before it appends the runs
/// ([`QLog::append_raw`]), and unlike [`QLog::truncate_seq_from`] it cuts
/// into sealed files: a member keeps applying while a snapshot travels to it,
/// so records above its basis may be sealed, and they are not a torn tail but
/// entries the delta carries again — every record a member holds above its
/// basis is at or below the snapshot's index, which the runs cover.
pub(crate) fn cut_log_above(dir: &Path, after: u64) -> io::Result<u64> {
    let mut ids = scan_ids(dir)?;
    ids.sort_unstable();
    let mut dropped = 0u64;
    for id in ids.iter().rev().copied() {
        let path = file_path(dir, id);
        let len = std::fs::metadata(&path)?.len();
        let first_seq = if len < FILE_HEADER_LEN {
            u64::MAX
        } else {
            read_file_header(&path, id)?
        };
        if first_seq > after {
            dropped += len;
            remove_if_present(&path)?;
            remove_if_present(&qidx_path(dir, id))?;
            remove_if_present(&qidx_tmp_path(dir, id))?;
            hashside::remove(dir, id)?;
            continue;
        }
        // The newest file left: cut it at its first record above `after`.
        let mut cut = None;
        let (valid, _) = scan_records_at(&path, FILE_HEADER_LEN, len, |h, pos, _| {
            if h.seq > after {
                cut = Some(pos);
                return Ok(false);
            }
            Ok(true)
        })?;
        let keep = cut.unwrap_or(valid);
        if keep < len {
            dropped += len - keep;
            let f = OpenOptions::new().write(true).open(&path)?;
            f.set_len(keep)?;
            f.sync_all()?;
        }
        remove_if_present(&qidx_path(dir, id))?;
        remove_if_present(&qidx_tmp_path(dir, id))?;
        hashside::remove(dir, id)?;
        break;
    }
    sync_dir(dir)?;
    Ok(dropped)
}

/// One sealed file's index as [`QLog::check_index`] read it.
pub(crate) struct CheckedIndex {
    id: u64,
    /// The file's length when it was read.
    bytes: u64,
    min_created_at_us: i64,
    max_created_at_us: i64,
    /// The index rebuilt from the file, when the mapped one failed its
    /// checksum.
    rebuilt: Option<Arc<index::View>>,
}

impl CheckedIndex {
    pub(crate) fn is_rebuilt(&self) -> bool {
        self.rebuilt.is_some()
    }
}

/// What [`QLog::open`] found and fixed.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct QLogRecovery {
    pub files: usize,
    pub bytes: u64,
    pub records: u64,
    /// A torn tail on the active file (or a header-short newest file) was
    /// truncated.
    pub truncated_tail: bool,
    /// Sealed files whose `.qidx` was missing, stale or damaged and was rebuilt
    /// by scanning the `.qlog`.
    pub rebuilt_indexes: usize,
    /// Records scanned during recovery (torn-tail scan + index rebuilds).
    pub scanned_records: u64,
    /// The highest record `seq` (the leader's order stamp = the entry index)
    /// that survived recovery — the qlog's DURABLE TAIL (A3a,
    /// `ALICE_PGLESS_NEWARCH.md` §5). It is the max over `(active file's
    /// `first_seq`, the highest verified `seq` in the active file)`: the active
    /// file is always the newest, so its records (or, for an empty active file
    /// left by a crash between a roll and its first write, its `first_seq`,
    /// which is strictly above every sealed record's `seq`) bound the whole
    /// queue's tail with no sealed-file read. `0` for a queue that never took a
    /// durable record. The applier reconciles this against the store's recorded
    /// qlog-durable index (`meta::QLOG_DURABLE_INDEX`): the qlog must be AHEAD of
    /// or EQUAL to it, never behind, or a committed record was lost (NA-QLOG-I1).
    pub max_seq: u64,
}

// ---------------------------------------------------------------------------
// The store
// ---------------------------------------------------------------------------

/// The per-queue append-only log store. One instance per queue; every mutating
/// method takes `&mut self` (one writer, by construction — §6/Phase E defers
/// parallel writers).
pub struct QLog {
    dir: PathBuf,
    queue_id: u64,
    opts: QLogOptions,
    /// Every file, ascending by id. When non-empty the last is the ACTIVE file
    /// (unsealed); every other is sealed and has a [`index::View`] in `sealed`.
    files: Vec<FileMeta>,
    /// The write handle for the active file, positioned at its end. `None` for
    /// a fresh queue that has taken no append yet (the first file is created
    /// lazily, so its header's `first_seq` is the real first record's `seq`).
    active: Option<File>,
    /// The active file's index, in RAM.
    active_index: index::ActiveIndex,
    /// Sealed files' immutable indexes, keyed by file id: mapped, or in memory
    /// when small ([`index::SMALL_INDEX`]). Shared with retention, which judges
    /// a file from the same view with no lock on the log ([`QLog::sealed_view`]).
    sealed: BTreeMap<u64, Arc<index::View>>,
    /// The cross-file directory ([`dirx`]): runs saying which sealed file
    /// holds a partition's offsets, ascending by the files they cover and
    /// disjoint. A sealed file no run covers is probed directly.
    dirx: Vec<dirx::Run>,
    /// PLAN_RAFT_DRAIN_FIX P3.2/P3.3: read fds + committed hash blocks, shared
    /// with in-flight reads that finish after the read guard is dropped.
    cache: Arc<ReadCache>,
    /// Phase C recovery floor: no file holding a record with `seq >` this may
    /// be unlinked ([`QLog::unlink_dead_files`]). A standalone log has no floor
    /// (`u64::MAX`); a log opened by a [`set::QLogSet`] shares the set's handle,
    /// which the apply thread raises to the durable index at each durable point.
    floor: Arc<AtomicU64>,
    /// The active file's physical end when a zero-filled preallocation runs past
    /// its logical end (`files.last().bytes`); at or below the logical end when
    /// there is none. Reset whenever the active file is created, cut or reopened.
    prealloc_end: u64,
    /// Syncs of this log: bumped by [`QLog::sync`] and by
    /// [`QLog::active_clone`] (the set's out-of-lock fsync), hence atomic.
    syncs: AtomicU64,
    /// `syncs` and `written_total` when the bytes-per-sync estimate last moved.
    seen_syncs: u64,
    written_at_seen: u64,
    /// Bytes appended to this log since open, across rolls.
    written_total: u64,
    /// EWMA of bytes appended per sync; 0 until the first sync is seen.
    bytes_per_sync: u64,
    /// Local retention progress. A sealed immutable file only needs another
    /// index walk when either its contents are new or a partition's txn
    /// watermark changed. Without this cache the 5 s maintenance tick walked
    /// the whole retained log forever, making request latency grow with queue
    /// history.
    reclaim_generation: u64,
    reclaim_txns_starts: HashMap<u64, u64>,
    reclaim_checked: HashMap<u64, u64>,
    reclaim_cursor: u64,
    /// Wall clock (µs) when the active file was created or reopened: the age of
    /// an active file that holds only entry records ([`QLog::active_age_us`]).
    active_opened_us: i64,
    /// Retention found a dead message in the ACTIVE file
    /// ([`set::QLogReader::reclaim_log`]): sealing it lets retention free
    /// something ([`QLog::seal_helps`]). Cleared with every new active file.
    seal_wanted: std::sync::atomic::AtomicBool,
    /// Retention rewrites a sealed file that mixes live and dead messages only
    /// once at least this percent of its message bytes is dead
    /// ([`QLog::set_compact_min_dead_pct`]); 0 = on the first dead message.
    compact_min_dead_pct: u8,
    /// Drop-behind: every byte before this `(file id, offset)` has been handed
    /// out for the page-cache drop ([`QLog::take_cold_ranges`]). Behind a
    /// mutex: the syncer takes the ranges under the log's READ lock.
    drop_mark: Mutex<(u64, u64)>,
    /// Where seqs start in each file, sparsely: an entry read begins its scan
    /// there instead of at the file's first byte ([`QLog::entry_parts_between`]).
    /// Behind a mutex: a read under the READ lock fills in a file it scanned.
    seq_points: Mutex<SeqPoints>,
    /// The next file, created ahead of its roll ([`PRECREATED`]):
    /// `(id, handle)` once its header and directory entry are durable.
    next_file: Arc<Mutex<Option<(u64, File)>>>,
    /// The background creation of the next file, while it runs.
    next_job: Option<std::thread::JoinHandle<()>>,
    /// Sealed files to give a hash sidecar ([`hashside`]), oldest first: each
    /// file the roll seals, each file compaction rewrites, each sealed file
    /// the boot's refill had to read itself. Drained by the maintenance pass
    /// ([`QLog::hashside_plan`]); behind a mutex so the pass takes from it
    /// under the READ lock.
    hashside_todo: HashsideTodo,
}

/// The files a log still owes a hash sidecar ([`QLog::hashside_todo`]).
pub(crate) type HashsideTodo = Arc<Mutex<HashsidesOwed>>;

/// See [`HashsideTodo`].
#[derive(Default)]
pub(crate) struct HashsidesOwed {
    /// Oldest first.
    waiting: std::collections::VecDeque<u64>,
    /// Being read now ([`HashsidePlan`] takes its file off when it ends).
    building: Vec<u64>,
}

/// Whether none of file `id` was handed out for the page-cache drop yet
/// (`mark`: [`QLog::drop_mark`]).
fn still_cached(id: u64, mark: (u64, u64)) -> bool {
    (id, 0) >= mark
}

/// At most this many files wait for a sidecar per log; past it the oldest is
/// dropped (its refill reads the file, as without sidecars).
const HASHSIDE_TODO_MAX: usize = 4096;

fn hashside_push(todo: &HashsideTodo, id: u64) {
    let q = &mut todo.lock_unpoisoned().waiting;
    if q.contains(&id) {
        return;
    }
    if q.len() >= HASHSIDE_TODO_MAX {
        q.pop_front();
    }
    q.push_back(id);
}

impl Drop for QLog {
    /// A log goes with its next file's creation finished, never under it (a
    /// reopen of the same directory must find the file whole or absent).
    fn drop(&mut self) {
        if let Some(j) = self.next_job.take() {
            let _ = j.join();
        }
    }
}

/// One sparse point per this many bytes of a file at most.
const SEQ_POINT_BYTES: u64 = 256 * 1024;

/// Sparse `seq -> position` points of a log's files: where the FIRST record of
/// a seq sits, at most one per [`SEQ_POINT_BYTES`] of a file. Seqs never
/// decrease in a queue log, so every record at or above a seq lies at or after
/// its point — a follower catching up from disk read each file from its start
/// for every request of up to 64 entries. Noted when a group is written, and
/// when a read scans a file that has none (one opened at boot). A point is
/// checked when used (the record there must carry its seq); one that does not
/// hold is dropped with its file's others and the file read from its start.
#[derive(Default)]
struct SeqPoints {
    /// File id -> `(seq, offset)`, ascending in both.
    files: BTreeMap<u64, Vec<(u64, u64)>>,
}

impl SeqPoints {
    /// The first record of `seq` sits at `offset` of `file`.
    fn note(&mut self, file: u64, seq: u64, offset: u64) {
        let v = self.files.entry(file).or_default();
        match v.last() {
            Some(&(s, o)) if seq <= s || offset < o.saturating_add(SEQ_POINT_BYTES) => {}
            _ => v.push((seq, offset)),
        }
    }

    /// The last point of `file` at or below `seq`.
    fn start(&self, file: u64, seq: u64) -> Option<(u64, u64)> {
        let v = self.files.get(&file)?;
        let i = v.partition_point(|(s, _)| *s <= seq);
        (i > 0).then(|| v[i - 1])
    }

    fn has(&self, file: u64) -> bool {
        self.files.get(&file).is_some_and(|v| !v.is_empty())
    }

    fn forget_file(&mut self, file: u64) {
        self.files.remove(&file);
    }

    /// `file` was cut at `at`: no point at or past it.
    fn cut(&mut self, file: u64, at: u64) {
        if let Some(v) = self.files.get_mut(&file) {
            v.retain(|(_, o)| *o < at);
        }
    }
}

/// Wall clock in µs, for file ages. Never part of replicated state.
pub(crate) fn wall_now_us() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_micros() as i64)
        .unwrap_or(0)
}

/// `QUEEN_QLOG_COMPACT_MIN_DEAD_PCT` (0-100), when set: overrides the rewrite
/// threshold of every log ([`QLog::set_compact_min_dead_pct`]).
pub fn compact_min_dead_pct_from_env() -> Option<u8> {
    crate::config::env_u64("QUEEN_QLOG_COMPACT_MIN_DEAD_PCT").map(|p| p.min(100) as u8)
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct ReclaimProgress {
    pub changed: usize,
    pub examined: usize,
    pub more: bool,
    /// Copy-forward rewrites done.
    pub compacted: usize,
}

/// What per-file retention may look at in one log
/// ([`QLog::reclaim_candidates`]), copied out under a short read lock.
pub(crate) struct ReclaimCandidates {
    pub dir: PathBuf,
    /// Sealed, not active, at or below the recovery floor: `(id, bytes)`,
    /// ascending by id.
    pub eligible: Vec<(u64, u64)>,
    /// Every file id the log still has.
    pub all_ids: std::collections::BTreeSet<u64>,
    /// [`QLog::set_compact_min_dead_pct`].
    pub compact_pct: u8,
    /// The log's fsync mode (a copy-forward done off the lock syncs its file
    /// as the log would).
    pub fsync: Fsync,
}

/// A copy-forward rewrite prepared OFF the log's lock ([`copy_forward`]): the
/// live records of sealed file `id` (judged at `judged_bytes`) written and
/// synced to its private rewrite file. [`QLog::reclaim_apply`] publishes it
/// under the lock — or, the file changed since, drops it.
pub(crate) struct Rewritten {
    pub id: u64,
    pub judged_bytes: u64,
    tmp: PathBuf,
    at: u64,
    records: Vec<index::Record>,
}

impl Rewritten {
    /// The private rewrite file (never published): removable at any time.
    pub fn tmp(&self) -> &Path {
        &self.tmp
    }
}

/// The copy half of a compaction, with no lock on the log: a sealed file is
/// immutable, and its private rewrite file (`compact_path`) is this pass's
/// alone (one retention pass at a time; a crash leaves it unpublished, and
/// open discards it). Before, the whole compaction — reading and writing up to
/// a file's 64 MiB and syncing it — ran under the log's WRITE lock, and every
/// append of the queue waited behind it: the leader's local write stalled
/// 200-350 ms once per retention pass (every 5 s), and with it every commit
/// (2026-09-30 soak: e2e p99 ~60 ms before completed retention began, ~350 ms
/// after).
pub(crate) fn copy_forward(
    dir: &Path,
    id: u64,
    judged_bytes: u64,
    txns_starts: &std::collections::HashMap<u64, u64>,
    fsync: Fsync,
) -> io::Result<Rewritten> {
    let src = file_path(dir, id);
    let tmp = compact_path(dir, id);
    remove_if_present(&tmp)?;
    let mut header = [0u8; FILE_HEADER_LEN as usize];
    File::open(&src)?.read_exact(&mut header)?;
    let mut out = OpenOptions::new()
        .create_new(true)
        .write(true)
        .read(true)
        .open(&tmp)?;
    let written = (|| -> io::Result<(u64, Vec<index::Record>)> {
        out.write_all(&header)?;
        let mut at = FILE_HEADER_LEN;
        let mut records = Vec::new();
        let (_valid, torn) = scan_records(&src, judged_bytes, |header, _old_at, bytes| {
            if !record::is_entry_kind(header.kind()) {
                let idx = index::Record::of_header(header, at);
                if !record_is_dead(&idx, txns_starts) {
                    out.write_all(bytes)?;
                    records.push(idx);
                    at = at.saturating_add(bytes.len() as u64);
                }
            }
            Ok(())
        })?;
        if let Some((pos, why)) = torn {
            return Err(corrupt(
                &src,
                &format!("damaged record at byte {pos} of compacted sealed file: {why}"),
            ));
        }
        fsync_file(&out, fsync)?;
        index::sort_records(&mut records);
        Ok((at, records))
    })();
    drop(out);
    match written {
        Ok((at, records)) => Ok(Rewritten {
            id,
            judged_bytes,
            tmp,
            at,
            records,
        }),
        Err(e) => {
            let _ = remove_if_present(&tmp);
            Err(e)
        }
    }
}

impl QLog {
    /// Open (creating the directory if needed) queue `queue_id`'s logs under
    /// `root`, validate and truncate the torn tail of the active file, rebuild
    /// the active index by scanning it, and map (or rebuild) every sealed
    /// file's `.qidx`. [`QLog::open_guarded`] with no durable index.
    pub fn open(root: &Path, queue_id: u64, opts: QLogOptions) -> io::Result<(QLog, QLogRecovery)> {
        QLog::open_guarded(root, queue_id, opts, 0)
    }

    /// [`QLog::open`], knowing the store's qlog-durable index `durable`: every
    /// record with `seq <= durable` was fsync'd before the store recorded it.
    /// A damaged record in the active file is cut as a torn tail only when no
    /// record at or below `durable` verifies AFTER it (a crash can leave an
    /// un-fsync'd group torn with later un-fsync'd pages on disk, never a
    /// durable one). One that does is corruption inside acknowledged data:
    /// cutting there dropped every later record of the queue while the node
    /// booted healthy (Jepsen P5, `repro/qlog-bitflip-hole.sh`), so the open
    /// fails instead.
    pub fn open_guarded(
        root: &Path,
        queue_id: u64,
        opts: QLogOptions,
        durable: u64,
    ) -> io::Result<(QLog, QLogRecovery)> {
        let dir = queue_dir(root, queue_id);
        std::fs::create_dir_all(&dir)?;
        let mut ids = scan_ids(&dir)?;
        ids.sort_unstable();
        // A crash before the final compaction rename can leave only the private
        // rewrite file. It was never published, so reopening discards it.
        for id in &ids {
            remove_if_present(&compact_path(&dir, *id))?;
        }
        // Files a retention pass dropped and had not unlinked yet.
        remove_graveyard(&dir)?;

        let mut rec = QLogRecovery::default();

        // A roll interrupted between creating the next file and writing its
        // 32-byte header leaves the NEWEST file shorter than the header. It
        // carries no record (the header precedes any record), so drop it and
        // fall back to the previous file as the active one. Only the newest
        // file can be in this state.
        //
        // The same goes for a newest file whose header never reached the disk
        // (all zeros: a crash while it was being created — nothing is written
        // into a file before its header is durable) and for one created ahead
        // of its roll and never taken ([`PRECREATED`]): neither can hold an
        // acknowledged record.
        while let Some(&last) = ids.last() {
            let path = file_path(&dir, last);
            let len = std::fs::metadata(&path)?.len();
            let never_used = len < FILE_HEADER_LEN || {
                let mut h = [0u8; FILE_HEADER_LEN as usize];
                File::open(&path)?.read_exact(&mut h)?;
                h.iter().all(|b| *b == 0)
                    || (h[0..8] == FILE_MAGIC
                        && u64::from_le_bytes(h[16..24].try_into().expect("8 bytes")) == PRECREATED)
            };
            if never_used {
                std::fs::remove_file(&path)?;
                let _ = std::fs::remove_file(qidx_path(&dir, last));
                let _ = std::fs::remove_file(qidx_tmp_path(&dir, last));
                let _ = hashside::remove(&dir, last);
                sync_dir(&dir)?;
                ids.pop();
                rec.truncated_tail |= len < FILE_HEADER_LEN;
            } else {
                break;
            }
        }

        let mut files: Vec<FileMeta> = Vec::new();
        let mut sealed: BTreeMap<u64, Arc<index::View>> = BTreeMap::new();
        let mut active_index = index::ActiveIndex::new();
        let mut active: Option<File> = None;

        for (pos, id) in ids.iter().copied().enumerate() {
            let is_last = pos + 1 == ids.len();
            let path = file_path(&dir, id);
            let first_seq = read_file_header(&path, id)?;
            let on_disk = std::fs::metadata(&path)?.len();

            if is_last {
                // The ACTIVE file. A `.qidx` beside it is stale by construction
                // (written at a seal a completed roll would have followed with
                // a new file): drop it. Scan for the torn tail, truncate it,
                // and rebuild the RAM index from what verified.
                let _ = std::fs::remove_file(qidx_path(&dir, id));
                let _ = std::fs::remove_file(qidx_tmp_path(&dir, id));
                let _ = hashside::remove(&dir, id);
                let scan = scan_file(&path, on_disk)?;
                if let Some((at, why)) = &scan.torn {
                    if durable > 0 {
                        if let Some((next, seq)) = first_verified_after(&path, *at, on_disk)? {
                            if seq <= durable {
                                return Err(corrupt(
                                    &path,
                                    &format!(
                                        "damaged record at byte {at} ({why}) is followed by a \
                                         verified record at byte {next} with seq {seq}, at or \
                                         below the store's qlog-durable index {durable}: \
                                         corruption inside acknowledged data, not a torn tail; \
                                         refusing to cut it (restore this node: a cluster \
                                         member rejoins from a peer once its data directory \
                                         is wiped)"
                                    ),
                                ));
                            }
                        }
                    }
                    let f = OpenOptions::new().write(true).open(&path)?;
                    f.set_len(scan.valid_bytes)?;
                    fsync_file(&f, opts.fsync)?;
                    // A zero length word where the next record would start is
                    // the preallocated run (or a record that never reached the
                    // disk): cut it all the same, but it is not a torn record.
                    let zero_tail =
                        matches!(scan.torn, Some((_, record::RecordError::BadLength(0))));
                    rec.truncated_tail |= !zero_tail;
                }
                let mut fh = OpenOptions::new().read(true).write(true).open(&path)?;
                fh.seek(SeekFrom::Start(scan.valid_bytes))?;
                active = Some(fh);
                active_index.open(id);
                let mut meta = FileMeta::empty(id, first_seq);
                meta.bytes = scan.valid_bytes;
                for r in &scan.records {
                    active_index.insert(*r);
                    meta.absorb(r.created_at_us);
                }
                meta.records = scan.records.len() as u64;
                // Exact: the scan read every verified record (entries too).
                meta.max_seq = scan.max_seq;
                rec.scanned_records += scan.records.len() as u64;
                // The durable tail (A3a): the active file is the newest, so its
                // records dominate every sealed file's `seq`. When it holds
                // records, its highest verified `seq` is the whole queue's tail;
                // when a crash between a roll and its first write left it EMPTY,
                // its `first_seq` (the seq of the record it was created for) is
                // strictly above every sealed record's `seq` and is a sound tail
                // bound — the never-written record was never committed to the
                // store, so the store's qlog-durable index is at most one below
                // it. Either way no sealed file is re-read for this.
                rec.max_seq = first_seq.max(scan.max_seq);
                files.push(meta);
            } else {
                // A SEALED file. Use its `.qidx` if it is present, matches this
                // file and indexes exactly `on_disk` bytes; otherwise rebuild
                // it by scanning the `.qlog` (§5). A torn/damaged record in a
                // sealed file is corruption, not a torn tail.
                // The index is MAPPED, not read: its header is checked here,
                // its records later ([`QLog::check_index`]), so a boot does
                // not read every index of the node.
                let mut meta = FileMeta::empty(id, first_seq);
                let view = match index::View::open_unchecked(&qidx_path(&dir, id), Some(on_disk)) {
                    Ok(v) if v.check_identity(id).is_ok() => {
                        meta.checked = false;
                        v
                    }
                    _ => {
                        let scan = scan_file(&path, on_disk)?;
                        if let Some((at, why)) = scan.torn {
                            return Err(corrupt(
                                &path,
                                &format!("damaged record at byte {at} of a sealed file: {why}"),
                            ));
                        }
                        let mut records = scan.records;
                        index::sort_records(&mut records);
                        write_qidx(&dir, id, on_disk, &records)?;
                        rec.rebuilt_indexes += 1;
                        rec.scanned_records += records.len() as u64;
                        for r in &records {
                            meta.absorb(r.created_at_us);
                        }
                        index::View::open(&qidx_path(&dir, id), Some(on_disk))?
                    }
                };
                meta.bytes = on_disk;
                meta.sealed = true;
                meta.records = view.len() as u64;
                files.push(meta);
                sealed.insert(id, Arc::new(view));
            }
        }

        // Phase C: a sealed file's `max_seq` bound. The `.qidx` does not carry
        // `seq`, and rescanning every sealed file at boot is what the index
        // exists to avoid; a queue log's seqs never decrease and a group lands
        // whole in one file (the roll precedes the write), so every record of
        // file k is below the first record of file k+1 — `first_seq(k+1) - 1`
        // bounds file k. Only the recovery floor and the recovery scan read it.
        for i in 0..files.len().saturating_sub(1) {
            if files[i].sealed {
                files[i].max_seq = files[i + 1].first_seq.saturating_sub(1);
            }
        }

        rec.files = files.len();
        rec.bytes = files.iter().map(|f| f.bytes).sum();
        rec.records = files.iter().map(|f| f.records).sum();
        // A hash sidecar names a sealed file: one of a file reclaimed, cut or
        // rewritten before a crash, or a temporary, is dropped.
        let _ = hashside::sweep(&dir, |id| sealed.contains_key(&id));

        let cache = Arc::new(ReadCache::new(dir.clone()));
        // The active file was just cut to its last verified record.
        let prealloc_end = files.last().map_or(0, |m| m.bytes);
        let dirx = load_dirx(&dir, sealed.keys().next_back().copied());
        let qlog = QLog {
            dir,
            queue_id,
            opts,
            files,
            active,
            active_index,
            sealed,
            dirx,
            cache,
            floor: Arc::new(AtomicU64::new(u64::MAX)),
            prealloc_end,
            syncs: AtomicU64::new(0),
            seen_syncs: 0,
            written_at_seen: 0,
            written_total: 0,
            bytes_per_sync: 0,
            reclaim_generation: 1,
            reclaim_txns_starts: HashMap::new(),
            reclaim_checked: HashMap::new(),
            reclaim_cursor: FIRST_FILE_ID,
            active_opened_us: wall_now_us(),
            seal_wanted: std::sync::atomic::AtomicBool::new(false),
            compact_min_dead_pct: compact_min_dead_pct_from_env().unwrap_or(0),
            drop_mark: Mutex::new((0, 0)),
            seq_points: Mutex::new(SeqPoints::default()),
            next_file: Arc::new(Mutex::new(None)),
            next_job: None,
            hashside_todo: HashsideTodo::default(),
        };
        tracing::info!(
            target: "rsm",
            queue = queue_id,
            files = rec.files,
            records = rec.records,
            truncated_tail = rec.truncated_tail,
            rebuilt = rec.rebuilt_indexes,
            "rsm qlog open",
        );
        Ok((qlog, rec))
    }

    pub fn queue_id(&self) -> u64 {
        self.queue_id
    }

    /// The highest `seq` this log holds: its active file's (the `first_seq` of
    /// an active file a roll left empty). `0` for a log never written.
    pub fn durable_tail(&self) -> u64 {
        self.files.last().map_or(0, |f| f.first_seq.max(f.max_seq))
    }

    /// Attach a shared recovery floor (Phase C): from now on no file holding a
    /// record with `seq >` the floor's value is ever unlinked. [`set::QLogSet`]
    /// attaches its own handle to every log it opens.
    pub fn set_recovery_floor(&mut self, floor: Arc<AtomicU64>) {
        self.floor = floor;
    }

    /// The current recovery floor (`u64::MAX` = none attached).
    pub fn recovery_floor(&self) -> u64 {
        self.floor.load(Ordering::Acquire)
    }

    /// The active file id, or `None` for a queue that has taken no append.
    pub fn active_file_id(&self) -> Option<u64> {
        self.active_index.file_id()
    }

    /// Total valid bytes across every file (headers included).
    pub fn bytes(&self) -> u64 {
        self.files.iter().map(|f| f.bytes).sum()
    }

    pub fn file_count(&self) -> usize {
        self.files.len()
    }

    /// Every file's metadata, ascending by id (the last is the active one).
    pub fn files(&self) -> &[FileMeta] {
        &self.files
    }

    /// The current byte length of the active file (its next append offset), or
    /// the header length when a file exists but is empty, or 0 when none does.
    fn active_len(&self) -> u64 {
        self.files.last().map_or(0, |m| m.bytes)
    }

    /// Append one group of records (one `write_all`) and fsync ONCE. Returns each
    /// record's `(file_id, byte_offset)` in order: [`QLog::write_group`] then
    /// [`QLog::sync`], for the tests.
    pub fn append_group(&mut self, records: &[RecordInput<'_>]) -> io::Result<Vec<Loc>> {
        let locs = self.write_group(records)?;
        self.sync()?;
        Ok(locs)
    }

    /// Append one group of records with ONE `write_all` and NO fsync: the bytes
    /// reach the page cache and the RAM index at once, so a reader sees the
    /// record immediately, but it is not durable until [`QLog::sync`]. A crash
    /// before the sync leaves an un-fsync'd tail that [`QLog::open`] truncates;
    /// the record was never acknowledged durable.
    pub fn write_group(&mut self, records: &[RecordInput<'_>]) -> io::Result<Vec<Loc>> {
        let mixed: Vec<WriteRecord<'_>> = records.iter().map(|r| WriteRecord::Msg(*r)).collect();
        self.write_mixed(&mixed)
    }

    /// [`QLog::write_group`] for a MIXED group of message and entry records
    /// (Phase C: the log writer appends each entry's payload records and then
    /// its payload-free entry record, entry by entry, in one `write_all`, NO
    /// fsync). Entry records are written but never indexed. Returns every
    /// record's position, in order. `records` must be in non-decreasing `seq`
    /// order (the first one's `seq` names a freshly rolled file).
    pub fn write_mixed(&mut self, records: &[WriteRecord<'_>]) -> io::Result<Vec<Loc>> {
        if records.is_empty() {
            return Ok(Vec::new());
        }
        let (file_id, base) = self.prepare_write(records[0].seq())?;
        let group = Self::encode_group(records, file_id, base)?;
        self.active
            .as_ref()
            .expect("active file")
            .write_all_at(&group.buf, base)?;
        self.publish_write(base, group)
    }

    /// A write's first phase: make sure an active file with room exists for a
    /// group whose first record carries `first_seq` — create it, or roll the
    /// full one — and answer where the group goes, `(file id, logical end)`. A
    /// group larger than the limit still goes whole into the (freshly rolled or
    /// created) file.
    pub(crate) fn prepare_write(&mut self, first_seq: u64) -> io::Result<(u64, u64)> {
        if self.active.is_none() {
            // The first file of a log, or the one after its last: a roll that
            // sealed a file and could not create the next one (no space, no
            // file descriptor) leaves the log with none active.
            let id = self.files.last().map_or(FIRST_FILE_ID, |m| m.id + 1);
            self.create_active(id, first_seq)?;
        } else {
            let sz = self.active_len();
            if sz > FILE_HEADER_LEN && sz >= self.opts.segment_bytes {
                self.roll(first_seq)?;
            }
            // A file is created FOR a seq, and its first record must not be
            // below it ([`QLog::lower_empty_first_seq`]): whatever created
            // this one, it begins where its first record does.
            self.lower_empty_first_seq(first_seq)?;
        }
        Ok(self.write_target())
    }

    /// Whether the next group, whose first record carries `first_seq`, goes
    /// into the active file as it stands (no create, no roll, no first seq
    /// to lower): then [`QLog::write_target`] is where.
    pub(crate) fn write_ready(&self, first_seq: u64) -> bool {
        if self.active.is_none() {
            return false;
        }
        let sz = self.active_len();
        if sz > FILE_HEADER_LEN {
            return sz < self.opts.segment_bytes;
        }
        // Empty: ready unless it was created for a later seq
        // ([`QLog::prepare_write`] lowers it under the write lock).
        self.files.last().is_some_and(|m| m.first_seq <= first_seq)
    }

    /// `(active file id, logical end)`: where the next group's bytes go.
    pub(crate) fn write_target(&self) -> (u64, u64) {
        (
            self.files.last().expect("active meta").id,
            self.active_len(),
        )
    }

    /// A handle to the active file for a positional write made OUTSIDE the
    /// log's lock (the writer's second phase).
    pub(crate) fn active_handle(&self) -> io::Result<File> {
        self.active.as_ref().expect("active file").try_clone()
    }

    /// A write's second phase, needing neither the log nor its lock: encode a
    /// group bound for `(file_id, base)` into one buffer, with each record's
    /// position and the index rows its message records get.
    pub(crate) fn encode_group(
        records: &[WriteRecord<'_>],
        file_id: u64,
        base: u64,
    ) -> io::Result<EncodedGroup> {
        let cap = records
            .iter()
            .map(|w| match w {
                WriteRecord::Msg(r) | WriteRecord::Zstd(r) => record::encoded_len(
                    r.count,
                    r.txn.map_or(0, |t| t.participants.len()),
                    r.payload.len(),
                ),
                WriteRecord::Entry(e) | WriteRecord::EntryElided(e) => {
                    record::FIXED_PREFIX + e.entry.len()
                }
                WriteRecord::EntryStub(_) => record::FIXED_PREFIX + record::STUB_PAYLOAD,
            })
            .sum();
        let mut buf: Vec<u8> = Vec::with_capacity(cap);
        let mut locs = Vec::with_capacity(records.len());
        let mut new_recs: Vec<index::Record> = Vec::with_capacity(records.len());
        let mut max_seq = 0u64;
        let mut seq_starts: Vec<(u64, u64)> = Vec::new();
        for w in records {
            let start = buf.len();
            let offset = base + start as u64;
            max_seq = max_seq.max(w.seq());
            if seq_starts.last().is_none_or(|(s, _)| *s != w.seq()) {
                seq_starts.push((w.seq(), offset));
            }
            match w {
                WriteRecord::Msg(r) | WriteRecord::Zstd(r) => {
                    let txn = r.txn.map(|t| (t.gtid, t.participants));
                    let n = record::encode_msg_into(
                        &mut buf,
                        r.seq,
                        r.pid,
                        r.base_offset,
                        r.count,
                        r.created_at_us,
                        txn,
                        r.hashes,
                        r.payload,
                        matches!(w, WriteRecord::Zstd(_)),
                    )?;
                    new_recs.push(index::Record {
                        pid: r.pid,
                        base_offset: r.base_offset,
                        end: r.base_offset.saturating_add(r.count as u64),
                        created_at_us: r.created_at_us,
                        offset,
                        count: r.count,
                        len: n as u32,
                    });
                }
                WriteRecord::Entry(e) => {
                    record::encode_entry_record_into(
                        &mut buf,
                        e.seq,
                        e.now_us,
                        u64::from(e.copies),
                        e.term,
                        e.entry,
                    );
                }
                WriteRecord::EntryElided(e) => {
                    record::encode_entry_elided_into(
                        &mut buf,
                        e.seq,
                        e.now_us,
                        u64::from(e.copies),
                        e.term,
                        e.entry,
                    );
                }
                WriteRecord::EntryStub(s) => {
                    record::encode_entry_stub_into(
                        &mut buf,
                        s.seq,
                        s.now_us,
                        u64::from(s.copies),
                        s.term,
                        s.digest,
                        s.len,
                    );
                }
            }
            locs.push(Loc { file_id, offset });
        }
        Ok(EncodedGroup {
            buf,
            locs,
            new_recs,
            max_seq,
            seq_starts,
        })
    }

    /// A write's third phase: the group's bytes are in the active file at
    /// `base` (written by the caller, possibly outside the lock); advance the
    /// logical end, index the message records — only now can a reader find
    /// them — and keep the preallocated run ahead.
    ///
    /// Bookkeeping advances only after the write returned (the sync is separate
    /// — [`QLog::sync`]). Recovery rebuilds the real valid length from the bytes
    /// on disk, so if a crash lands before the sync, the un-fsync'd tail is
    /// truncated and the records are simply unanswered (their propose never
    /// returned).
    pub(crate) fn publish_write(&mut self, base: u64, group: EncodedGroup) -> io::Result<Vec<Loc>> {
        let added = group.buf.len() as u64;
        self.prealloc_after_write(base + added, added)?;
        {
            let file_id = self.files.last().expect("active meta").id;
            let mut points = self.seq_points.lock_unpoisoned();
            for (seq, offset) in &group.seq_starts {
                points.note(file_id, *seq, *offset);
            }
        }
        {
            let meta = self.files.last_mut().expect("active meta");
            meta.bytes += added;
            meta.records += group.new_recs.len() as u64;
            meta.max_seq = meta.max_seq.max(group.max_seq);
            for r in &group.new_recs {
                meta.absorb(r.created_at_us);
            }
        }
        for r in group.new_recs {
            self.active_index.insert(r);
        }
        self.maybe_precreate();
        Ok(group.locs)
    }

    /// Once the active file is half full, create the next one in the
    /// background (see [`PRECREATED`]).
    fn maybe_precreate(&mut self) {
        if self.next_job.is_some() {
            return;
        }
        let Some(meta) = self.files.last() else {
            return;
        };
        if meta.sealed || meta.bytes < self.opts.segment_bytes / 2 {
            return;
        }
        let id = meta.id + 1;
        if self.next_file.lock_unpoisoned().is_some() {
            return;
        }
        let dir = self.dir.clone();
        let slot = self.next_file.clone();
        let fsync = self.opts.fsync;
        let job = std::thread::Builder::new()
            .name("queen-qlog-next".into())
            .spawn(move || match create_precreated(&dir, id, fsync) {
                Ok(f) => *slot.lock_unpoisoned() = Some((id, f)),
                Err(e) => {
                    tracing::debug!(target: "rsm", error = %e, id, "qlog: the next file was not created ahead")
                }
            });
        self.next_job = job.ok();
    }

    /// The file created ahead for `id`, if there is one (waiting for its
    /// creation to end). A creation that failed part-way leaves nothing in
    /// the way of the roll's own.
    fn take_precreated(&mut self, id: u64) -> io::Result<Option<File>> {
        if let Some(j) = self.next_job.take() {
            let _ = j.join();
        }
        let taken = self.next_file.lock_unpoisoned().take();
        match taken {
            Some((nid, f)) if nid == id => Ok(Some(f)),
            other => {
                drop(other);
                remove_if_precreated(&file_path(&self.dir, id))?;
                Ok(None)
            }
        }
    }

    /// Drop the file created ahead, if any: before this log is reopened from
    /// disk.
    fn discard_precreated(&mut self) -> io::Result<()> {
        if let Some(j) = self.next_job.take() {
            let _ = j.join();
        }
        if let Some((id, f)) = self.next_file.lock_unpoisoned().take() {
            drop(f);
            remove_if_precreated(&file_path(&self.dir, id))?;
        }
        Ok(())
    }

    /// Fsync the active file, making every record [`QLog::write_group`] wrote
    /// since the last sync durable (§5). A no-op when the queue has no active
    /// file (nothing was written). Sealed files were fsync'd at their roll, so
    /// only the active file's tail is ever un-synced.
    pub fn sync(&mut self) -> io::Result<()> {
        if let Some(f) = self.active.as_ref() {
            self.syncs.fetch_add(1, Ordering::Relaxed);
            fsync_file(f, self.opts.fsync)?;
        }
        Ok(())
    }

    /// After a write that moved the logical end to `end` (`added` bytes):
    /// refresh the bytes-per-sync estimate, then, while it is small, keep at
    /// a quarter of [`prealloc_chunk`] zero-filled past `end` so the next
    /// syncs overwrite blocks the file already has (see [`PREALLOC_CHUNK`]).
    /// The zeros are written with `pwrite`, so the append cursor stays at `end`.
    fn prealloc_after_write(&mut self, end: u64, added: u64) -> io::Result<()> {
        let syncs = self.syncs.load(Ordering::Relaxed);
        if syncs > self.seen_syncs {
            // Every byte counted here was written before those syncs ran.
            let per =
                ((self.written_total - self.written_at_seen) / (syncs - self.seen_syncs)).max(1);
            self.bytes_per_sync = if self.bytes_per_sync == 0 {
                per
            } else {
                ((3 * self.bytes_per_sync + per) / 4).max(1)
            };
            self.seen_syncs = syncs;
            self.written_at_seen = self.written_total;
        }
        self.written_total += added;
        if self.opts.fsync == Fsync::Off {
            return Ok(());
        }
        let Some(chunk) = prealloc_run(
            prealloc_chunk(),
            prealloc_min_syncs(),
            syncs,
            self.bytes_per_sync,
        ) else {
            return Ok(());
        };
        if end + chunk / 4 <= self.prealloc_end {
            return Ok(());
        }
        // No run past the roll size: the next write rolls there anyway.
        let target = (end + chunk).min(self.opts.segment_bytes.max(end));
        let from = self.prealloc_end.max(end);
        if target > from {
            let f = self.active.as_ref().expect("active file");
            zero_fill(f, from, target)?;
            self.prealloc_end = target;
        }
        Ok(())
    }

    /// Drop-behind (`QUEEN_QLOG_DROP_BEHIND_MB`, [`drop_behind_bytes`]): the
    /// byte ranges `(file id, from, to)` now at least `hot` bytes behind the
    /// log's end that were not handed out before, oldest first — each byte
    /// once. The caller drops them from the page cache after an fsync that
    /// covers them ([`fadvise_dontneed`] drops only clean pages); the last
    /// `hot` bytes — what pops of consumers near the head read — stay cached.
    /// A truncation or a reopen can only make a later call hand out bytes the
    /// kernel already dropped (harmless), never skip one still hot.
    ///
    /// A file that still owes its hash sidecar ([`QLog::hashside_todo`]) stays
    /// too, with everything after it, for at most `hold` bytes more
    /// ([`hashside_hold_bytes`]): the builder reads the whole file.
    pub(crate) fn take_cold_ranges(&self, hot: u64, hold: u64) -> Vec<(u64, u64, u64)> {
        let Some(mut b) = self.bytes_behind(hot) else {
            return Vec::new();
        };
        let mut mark = self.drop_mark.lock_unpoisoned();
        if hold > 0 {
            let owed = {
                let todo = self.hashside_todo.lock_unpoisoned();
                let ids = todo.waiting.iter().chain(&todo.building);
                ids.copied().filter(|id| still_cached(*id, *mark)).min()
            };
            if let Some(id) = owed {
                let least = self.bytes_behind(hot.saturating_add(hold));
                b = b.min((id, 0).max(least.unwrap_or((0, 0))));
            }
        }
        if b <= *mark {
            return Vec::new();
        }
        let mut out = Vec::new();
        // Files are ascending by id: start at the mark's, not at the oldest.
        let first = self.files.partition_point(|m| m.id < mark.0);
        for m in &self.files[first..] {
            if m.id > b.0 {
                break;
            }
            let from = if m.id == mark.0 { mark.1 } else { 0 };
            let to = if m.id == b.0 { b.1 } else { m.bytes };
            if to > from {
                out.push((m.id, from, to));
            }
        }
        *mark = b;
        out
    }

    /// The position `n` bytes before the log's end; `None`: the log is not
    /// longer than that.
    fn bytes_behind(&self, n: u64) -> Option<(u64, u64)> {
        let mut remaining = n;
        for m in self.files.iter().rev() {
            if m.bytes > remaining {
                return Some((m.id, m.bytes - remaining));
            }
            remaining -= m.bytes;
        }
        None
    }

    /// The shared read cache handle of this log (for off-lock committed hash
    /// write-through from apply in `DEDUP_INDEX=segment`).
    pub(crate) fn read_cache(&self) -> Arc<ReadCache> {
        self.cache.clone()
    }

    /// A read fd of `file_id` (the read cache's), for work done after the
    /// log's lock is released.
    pub(crate) fn read_fd(&self, file_id: u64) -> io::Result<Arc<File>> {
        self.cache.file(file_id)
    }

    /// A dup'd handle to the active file, so the caller can [`fsync_file`] it
    /// OUTSIDE the per-queue lock — the read-parallelism fix (a single hot
    /// queue's 64 consumers must not block for the writer's fsync). `fsync`
    /// flushes the inode's dirty pages regardless of which fd is used, and the
    /// SINGLE writer never rolls between taking this clone and fsyncing it, so
    /// the clone is always the current active file. `None` when nothing was
    /// written yet.
    pub(crate) fn active_clone(&self) -> io::Result<Option<File>> {
        match self.active.as_ref() {
            Some(f) => {
                // The caller takes this handle to fsync it: count the sync.
                self.syncs.fetch_add(1, Ordering::Relaxed);
                Ok(Some(f.try_clone()?))
            }
            None => Ok(None),
        }
    }

    /// Create a fresh active file id `id` whose header records `first_seq`.
    ///
    /// A file created ahead ([`PRECREATED`]) is taken instead: its header and
    /// directory entry are durable already, so the roll only writes its
    /// `first_seq` — made durable by the first fsync of a group written into
    /// it, before any record of it is acknowledged; a crash before that leaves
    /// it [`PRECREATED`] (or with the seq and no record), which open handles.
    fn create_active(&mut self, id: u64, first_seq: u64) -> io::Result<()> {
        if let Some(mut f) = self.take_precreated(id)? {
            f.write_all_at(&first_seq.to_le_bytes(), 16)?;
            f.seek(SeekFrom::Start(FILE_HEADER_LEN))?;
            self.active = Some(f);
            self.prealloc_end = FILE_HEADER_LEN;
            self.files.push(FileMeta::empty(id, first_seq));
            self.active_index.open(id);
            self.active_opened_us = wall_now_us();
            self.seal_wanted.store(false, Ordering::Release);
            return Ok(());
        }
        let path = file_path(&self.dir, id);
        {
            // `create_new`: a collision means the disk already holds a file id
            // the store thinks is new — never a thing to paper over.
            let mut f = OpenOptions::new()
                .create_new(true)
                .write(true)
                .read(true)
                .open(&path)?;
            let mut h = [0u8; FILE_HEADER_LEN as usize];
            h[0..8].copy_from_slice(&FILE_MAGIC);
            h[8..16].copy_from_slice(&id.to_le_bytes());
            h[16..24].copy_from_slice(&first_seq.to_le_bytes());
            // [24..32] reserved, zero.
            f.write_all(&h)?;
            f.sync_all()?;
        }
        sync_dir(&self.dir)?;
        let mut f = OpenOptions::new().read(true).write(true).open(&path)?;
        f.seek(SeekFrom::Start(FILE_HEADER_LEN))?;
        self.active = Some(f);
        self.prealloc_end = FILE_HEADER_LEN;
        self.files.push(FileMeta::empty(id, first_seq));
        self.active_index.open(id);
        self.active_opened_us = wall_now_us();
        self.seal_wanted.store(false, Ordering::Release);
        Ok(())
    }

    /// The rewrite threshold retention applies to this log's sealed files: a
    /// file mixing live and dead messages is copied forward only once at least
    /// `pct` percent of its message bytes is dead. Shared logs (many queues
    /// with different retention in one file) need a threshold, or the same
    /// file is rewritten on every retention pass. An env override wins.
    pub fn set_compact_min_dead_pct(&mut self, pct: u8) {
        self.compact_min_dead_pct = compact_min_dead_pct_from_env().unwrap_or(pct.min(100));
    }

    /// How long the active file has held data: from its oldest message (the
    /// leader's `created_at`), or from when it was opened when it holds only
    /// entry records. `None` when there is no active file or it holds nothing
    /// past its header.
    pub(crate) fn active_age_us(&self, now_us: i64) -> Option<i64> {
        self.active.as_ref()?;
        let meta = self.files.last()?;
        if meta.bytes <= FILE_HEADER_LEN {
            return None;
        }
        let since = if meta.records > 0 && meta.min_created_at_us != i64::MAX {
            meta.min_created_at_us.min(self.active_opened_us)
        } else {
            self.active_opened_us
        };
        Some(now_us.saturating_sub(since))
    }

    /// Whether sealing the active file now is worth a file: it holds no
    /// message (entry records follow the recovery floor, not a partition's
    /// watermark), retention found a dead message in it
    /// ([`QLog::want_seal`]), or it has reached `min_bytes`.
    ///
    /// Age alone used to seal it. A queue that got a message now and then made
    /// a new file every `QUEEN_QLOG_SEAL_AGE_S` for as long as it lived, with
    /// nothing in those files retention could free: 144 files a day for a
    /// queue, each with its index, its entry in every pass of retention and of
    /// the directory, and its share of a start. A queue without retention
    /// kept them all.
    pub(crate) fn seal_helps(&self, min_bytes: u64) -> bool {
        let Some(meta) = self.files.last() else {
            return false;
        };
        meta.records == 0
            || meta.min_created_at_us == i64::MAX
            || meta.bytes >= min_bytes
            || self.seal_wanted.load(Ordering::Acquire)
    }

    /// Retention's word that active file `file_id` holds a dead message; a
    /// file that rolled since retention looked is not asked for.
    pub(crate) fn want_seal(&self, file_id: u64) {
        if self.active_index.file_id() == Some(file_id) {
            self.seal_wanted.store(true, Ordering::Release);
        }
    }

    /// Whether retention has yet to look at the active file for a dead
    /// message: it holds messages and nobody asked for its seal.
    pub(crate) fn seal_undecided(&self) -> bool {
        self.active.is_some()
            && !self.seal_wanted.load(Ordering::Acquire)
            && self
                .files
                .last()
                .is_some_and(|m| m.records > 0 && m.min_created_at_us != i64::MAX)
    }

    /// For retention's look at the ACTIVE file: of up to `max` partitions with
    /// messages in it, from partition `from` on, the end of the first record
    /// each has here, as `(pid, end)`. A partition's watermark only grows, so
    /// if that record is live every later one of the partition is.
    /// With the active file's id, for [`QLog::want_seal`].
    pub(crate) fn active_firsts(&self, from: u64, max: usize) -> Option<(u64, Vec<(u64, u64)>)> {
        let file_id = self.active_index.file_id()?;
        Some((file_id, self.active_index.firsts(from, max)))
    }

    /// The index of sealed file `id` while it is still the `bytes` long file
    /// retention listed ([`QLog::reclaim_candidates`]); `None` once the file
    /// is gone or was rewritten.
    pub(crate) fn sealed_view(&self, id: u64, bytes: u64) -> Option<Arc<index::View>> {
        let at = self.files.partition_point(|m| m.id < id);
        self.files
            .get(at)
            .filter(|m| m.id == id && m.sealed && m.bytes == bytes)?;
        self.sealed.get(&id).cloned()
    }

    /// Seal a QUIET active file so retention can reclaim it: an active file is
    /// never a retention candidate, and a log only rolls on size, so a queue
    /// that went quiet kept its last file (up to the roll size) forever. A
    /// normal roll: the outgoing file is fsynced and indexed, and a new empty
    /// active file starts at `next_seq` — the writer's next seq, above every
    /// record written so far, exactly as an empty active file left by a crash
    /// between a roll and its first write. Writer thread only (the writer is
    /// the single writer of every log). Returns whether it rolled.
    pub(crate) fn seal_active(&mut self, next_seq: u64) -> io::Result<bool> {
        if self.active.is_none() {
            return Ok(false);
        }
        let Some(meta) = self.files.last() else {
            return Ok(false);
        };
        if meta.bytes <= FILE_HEADER_LEN {
            return Ok(false);
        }
        let first_seq = next_seq.max(meta.max_seq.saturating_add(1));
        self.roll(first_seq)?;
        Ok(true)
    }

    /// Nothing left: no sealed file, and at most an active file that holds
    /// nothing past its header. Such a log can be closed and its directory
    /// removed; a later write re-creates it.
    pub(crate) fn is_empty_log(&self) -> bool {
        self.sealed.is_empty()
            && self
                .files
                .iter()
                .all(|m| !m.sealed && m.bytes <= FILE_HEADER_LEN)
    }

    /// [`QLog::is_empty_log`], and safe to REMOVE: every empty file's
    /// `first_seq` is at or below the recovery floor. An empty active file's
    /// `first_seq` counts in the durable tail a reopen reports (and seeds the
    /// recorded qlog-durable index from); once the floor has passed it, a real
    /// record at or above it exists in a log that stays, so removing this one
    /// cannot leave the tail behind what the store recorded.
    pub(crate) fn is_removable(&self) -> bool {
        let floor = self.floor.load(Ordering::Acquire);
        self.is_empty_log() && self.files.iter().all(|m| m.first_seq <= floor)
    }

    /// This log's directory (`<root>/q<id>`).
    pub(crate) fn dir(&self) -> &Path {
        &self.dir
    }

    /// Seal the active file — write its `.qidx`, map it, mark it sealed — and
    /// create the next active file whose first record will carry `first_seq`.
    ///
    /// Nothing in memory changes until the outgoing file's index is written
    /// and open. A roll that failed there (the process out of file
    /// descriptors or memory maps, a write error) used to return with the
    /// active index already taken and the file marked sealed but in no map:
    /// its messages, and those written to it afterwards, could not be found,
    /// and the next roll wrote the index again from what the active index
    /// held by then, a part of the file or nothing, which a restart then
    /// trusted. Now a failed roll leaves the file active and whole (a stray
    /// `.qidx` beside an active file is dropped at open and rewritten by the
    /// roll that succeeds). The idle pass logs such a failure and goes on.
    fn roll(&mut self, first_seq: u64) -> io::Result<()> {
        // Fsync the outgoing active file's DATA before sealing it. A sealed file
        // must be FULLY durable: [`QLog::open`] treats a torn or damaged record
        // in a sealed file as corruption (it is surfaced, never truncated),
        // because only the active file can carry a torn tail. Since
        // [`QLog::write_group`] defers the per-record fsync to the durable point
        // ([`QLog::sync`]), the roll is where a file about to become sealed must
        // reach the platter — otherwise its unsynced tail would seal, and a power
        // loss would corrupt it. A no-op under `Fsync::Off`.
        if let Some(f) = self.active.as_ref() {
            // A sealed file ends at its last record: cut the zero run first (the
            // `.qidx` indexes exactly the logical length, and a sealed file's
            // scan treats anything past its last record as corruption). The
            // size change rides the same fsync.
            let logical = self.files.last().expect("active meta").bytes;
            if self.prealloc_end > logical {
                f.set_len(logical)?;
                self.prealloc_end = logical;
            }
            fsync_file(f, self.opts.fsync)?;
        }
        let (old_id, old_bytes) = {
            let m = self.files.last().expect("active meta");
            (m.id, m.bytes)
        };
        // A copy of the records in (pid, base_offset) order (the map's order),
        // which is exactly the order `index::encode` needs: the active index
        // keeps them until the sealed one is open. Written WITHOUT its
        // fsyncs: the roll runs on the log writer, which every write waits
        // for, and a `.qidx` a crash leaves missing or torn is caught by its
        // checksums and length at open and rebuilt by scanning the sealed
        // file (which IS fsynced above).
        let recs = self.active_index.sorted();
        write_qidx_lazy(&self.dir, old_id, old_bytes, &recs)?;
        let view = index::View::open(&qidx_path(&self.dir, old_id), Some(old_bytes))?;
        drop(recs);
        self.active_index.clear();
        self.files.last_mut().expect("active meta").sealed = true;
        self.sealed.insert(old_id, Arc::new(view));
        // Its hash sidecar is built off the writer, by the maintenance pass.
        hashside_push(&self.hashside_todo, old_id);
        self.active = None;
        self.create_active(old_id + 1, first_seq)?;
        Ok(())
    }

    /// The file, byte offset, on-disk length and message count of the record
    /// holding `(pid, offset)`, or `None` if no live file holds it (retention
    /// deleted it, or it was never written).
    pub fn locate(&self, pid: u64, offset: u64) -> Option<Located> {
        // The active file, then the sealed ones NEWEST first through the
        // directory ([`QLog::locate_sealed`]). This used to ask every sealed
        // file in turn, oldest first: a read of anything but the active file
        // cost one probe per file the log retains.
        self.locate_record(pid, offset).map(|(file_id, r)| Located {
            file_id,
            offset: r.offset,
            len: r.len,
            count: r.count,
        })
    }

    /// The directory run covering sealed file `file_id`, if one does.
    fn dirx_run_of(&self, file_id: u64) -> Option<&dirx::Run> {
        let at = self.dirx.partition_point(|r| r.files().0 <= file_id);
        at.checked_sub(1)
            .map(|i| &self.dirx[i])
            .filter(|r| r.covers(file_id))
    }

    /// The record holding `(pid, offset)` among the SEALED files, newest
    /// first. A file a directory run covers is not probed: the run names the
    /// one file of its range that can hold the offset (or says none can), so
    /// the search costs one step per run plus one per file no run covers yet,
    /// whatever the log retains. A partition's offsets only grow with the
    /// file id, so an answer "past this partition's last offset here" from a
    /// newer file or run ends the search.
    fn locate_sealed(&self, pid: u64, offset: u64) -> Option<(u64, index::Record)> {
        // Exclusive upper bound of the file ids still to visit.
        let mut upper: Option<u64> = None;
        loop {
            let next = match upper {
                None => self.sealed.iter().next_back(),
                Some(u) => self.sealed.range(..u).next_back(),
            };
            let (&file_id, view) = next?;
            match self.dirx_run_of(file_id) {
                Some(run) => {
                    match run.find(pid, offset) {
                        dirx::Find::In(e) => {
                            // The run names a candidate; the file's own index
                            // is the authority (retention may have rewritten
                            // or removed the file since).
                            return match self.sealed.get(&e.file_id)?.probe(pid, offset) {
                                index::Probe::Hit(r) => Some((e.file_id, r)),
                                _ => None,
                            };
                        }
                        dirx::Find::Gap | dirx::Find::After => return None,
                        dirx::Find::Before | dirx::Find::Missing => {}
                    }
                    upper = Some(run.files().0);
                }
                None => {
                    match view.probe(pid, offset) {
                        index::Probe::Hit(r) => return Some((file_id, r)),
                        index::Probe::Hole | index::Probe::After => return None,
                        _ => {}
                    }
                    upper = Some(file_id);
                }
            }
        }
    }

    /// The sealed files that can hold a record of `pid` with `end > lo` and
    /// `base_offset <= hi`, NEWEST first: every file no directory run covers
    /// yet, and of the files a run covers only those it names for `pid` in that
    /// range, so a walk costs one lookup per run plus one per file outside the
    /// runs, whatever the log retains. A run only names candidates: the file's own
    /// index stays the authority (retention may have rewritten or removed it).
    ///
    /// 2026-12-18: the walks over a partition's committed records
    /// ([`QLog::committed_candidates`], [`QLog::band_plan`]) asked EVERY sealed
    /// file's index, two binary searches each. A dedup seed is such a walk:
    /// at 30,000 new partitions a second, each last written minutes before,
    /// the 700 files two minutes of 3M msg/s seal took 60% of the planner's
    /// time and stalled the pushes (segment mode, 10M partitions, on VMs).
    fn sealed_files_of(&self, pid: u64, lo: u64, hi: u64) -> Vec<u64> {
        let mut out = Vec::new();
        // Exclusive upper bound of the file ids still to visit.
        let mut upper: Option<u64> = None;
        loop {
            let next = match upper {
                None => self.sealed.keys().next_back(),
                Some(u) => self.sealed.range(..u).next_back().map(|(id, _)| id),
            };
            let Some(&file_id) = next else {
                break;
            };
            match self.dirx_run_of(file_id) {
                Some(run) => {
                    // `e.file_id <= file_id`: a run reaching past what is left
                    // to visit names nothing twice.
                    out.extend(
                        run.extents_of_pid(pid)
                            .filter(|e| e.end > lo && e.first <= hi && e.file_id <= file_id)
                            .map(|e| e.file_id),
                    );
                    upper = Some(run.files().0);
                }
                None => {
                    out.push(file_id);
                    upper = Some(file_id);
                }
            }
        }
        out.sort_unstable_by(|a, b| b.cmp(a));
        out.dedup();
        out
    }

    /// Read one record by its position, checksum-verified. `file_id`/`offset`
    /// come from a [`Loc`] returned by [`QLog::append_group`], or from a
    /// [`ScanEntry`]. The record's own `len` bounds the read.
    pub fn read_record(&self, file_id: u64, offset: u64) -> io::Result<OwnedRecord> {
        // P3.2: a cached fd, no open() per read.
        let f = self.cache.file(file_id)?;
        // Read the fixed prefix to learn the record length, then the whole
        // record. `record_len` is bounded by `parse_header` (≤ 4 + the body
        // cap), so a lie allocates nothing unbounded.
        let mut prefix = [0u8; record::FIXED_PREFIX];
        f.read_exact_at(&mut prefix, offset)?;
        let header = record::parse_header(&prefix).map_err(io::Error::from)?;
        let total = header.record_len();
        let mut buf = vec![0u8; total];
        f.read_exact_at(&mut buf, offset)?;
        let rr = record::decode(&buf).map_err(io::Error::from)?;
        owned_from(&rr)
    }

    /// Locate `(pid, offset)` and read the record there, checking that the
    /// index's `len` is exactly the record's own length (a position one byte
    /// too long would checksum-verify and leak the head of the next record —
    /// the raft class's `LenMismatch` guard). `None` if no live file holds it.
    pub fn read_payload(&self, pid: u64, offset: u64) -> io::Result<Option<Vec<u8>>> {
        match self.locate(pid, offset) {
            Some(loc) => Ok(Some(self.read_located(&loc)?.payload)),
            None => Ok(None),
        }
    }

    /// The hash list of the message record that starts at `(pid,
    /// base_offset)` with `count` messages, read from its header and hash block
    /// only (the payload is never read, [`pread_hashes`]): what an elided entry
    /// record ([`record::REC_ENTRY_ELIDED`]) gets back. An error when this log
    /// holds no such record.
    pub fn hashes_of(&self, pid: u64, base_offset: u64, count: u32) -> io::Result<Vec<u8>> {
        let Some((file_id, rec)) = self.locate_record(pid, base_offset) else {
            return Err(io::Error::other(format!(
                "no record of partition {pid} at offset {base_offset} in this log"
            )));
        };
        if rec.base_offset != base_offset || rec.count != count {
            return Err(io::Error::other(format!(
                "the record at offset {base_offset} of partition {pid} holds {} messages from {}, \
                 not {count}",
                rec.count, rec.base_offset
            )));
        }
        let f = self.cache.file(file_id)?;
        let mut scratch = Vec::new();
        Ok(pread_hashes(&f, &self.dir, file_id, &rec, &mut scratch)?.to_vec())
    }

    /// The `16 * count`-byte hash list of the record holding `(pid, offset)` —
    /// what dedup reads (a later phase). `None` if no live file holds it.
    pub fn read_hashes(&self, pid: u64, offset: u64) -> io::Result<Option<Vec<u8>>> {
        match self.locate(pid, offset) {
            Some(loc) => Ok(Some(self.read_located(&loc)?.hashes)),
            None => Ok(None),
        }
    }

    /// The whole record holding `(pid, offset)`, checksum-verified with the
    /// `len`-match guard — what the pop payload read reads. `None` if no live
    /// file holds it. Unlike [`QLog::read_payload`] it returns the header too
    /// (`base_offset`, `count`, `created_at_us`), which the pop render needs to
    /// unpack and stamp the frame.
    /// [`QLog::read_owned`] without the decode: the payload as stored.
    pub fn read_stored(&self, pid: u64, offset: u64) -> io::Result<Option<StoredRecord>> {
        let Some(loc) = self.locate(pid, offset) else {
            return Ok(None);
        };
        let f = self.cache.file(loc.file_id)?;
        if (loc.len as usize) < record::FIXED_PREFIX {
            return Err(corrupt(
                &file_path(&self.dir, loc.file_id),
                "located len is shorter than a record header",
            ));
        }
        let mut buf = vec![0u8; loc.len as usize];
        f.read_exact_at(&mut buf, loc.offset)?;
        let rr = record::decode(&buf).map_err(io::Error::from)?;
        if rr.header.record_len() != loc.len as usize {
            return Err(corrupt(
                &file_path(&self.dir, loc.file_id),
                &format!(
                    "located len {} != record len {}",
                    loc.len,
                    rr.header.record_len()
                ),
            ));
        }
        Ok(Some(StoredRecord {
            seq: rr.header.seq,
            pid: rr.header.pid,
            base_offset: rr.header.base_offset,
            count: rr.header.count,
            created_at_us: rr.header.created_at_us,
            zstd: rr.header.payload_zstd(),
            payload: rr.payload.to_vec(),
        }))
    }

    /// The message record of `(pid, base_offset)` written at `seq`, found by
    /// reading the log from that seq on (its seq point), not through the
    /// `(pid, offset)` index: what an entry of the raft log is rebuilt from
    /// when the index answers with another record. A partition's offsets grow
    /// with the file id only while it stays in this log. One that moved away
    /// and came back holds the same offsets twice (the records written before
    /// it moved, which the raft log above the recovery floor may still name,
    /// and the copy that arrived back); a file's index keeps one record a
    /// `(pid, base_offset)` and [`QLog::locate`] answers with the newest, so an
    /// older entry's own record is found only this way. `None`: no record of
    /// that seq holds it.
    pub fn stored_at_seq(
        &self,
        seq: u64,
        pid: u64,
        base_offset: u64,
    ) -> io::Result<Option<StoredRecord>> {
        for m in &self.files {
            if m.max_seq < seq {
                continue;
            }
            // Seqs never decrease in a queue log: a file created past `seq`
            // holds nothing of it, and neither does any later one.
            if m.first_seq > seq {
                break;
            }
            let path = file_path(&self.dir, m.id);
            let point = self
                .seq_points
                .lock_unpoisoned()
                .start(m.id, seq)
                .filter(|(_, off)| *off >= FILE_HEADER_LEN && *off < m.bytes);
            let mut first = true;
            let mut stale = false;
            let mut found: Option<StoredRecord> = None;
            let scan = scan_records_at(
                &path,
                point.map_or(FILE_HEADER_LEN, |(_, off)| off),
                m.bytes,
                |h, _pos, bytes| {
                    if first {
                        first = false;
                        if point.is_some_and(|(s, _)| s != h.seq) {
                            stale = true;
                            return Ok(false);
                        }
                    }
                    if h.seq > seq {
                        return Ok(false);
                    }
                    if h.seq < seq
                        || record::is_entry_kind(h.kind())
                        || h.pid != pid
                        || h.base_offset != base_offset
                    {
                        return Ok(true);
                    }
                    let rr = record::decode(bytes).map_err(io::Error::from)?;
                    found = Some(StoredRecord {
                        seq: rr.header.seq,
                        pid: rr.header.pid,
                        base_offset: rr.header.base_offset,
                        count: rr.header.count,
                        created_at_us: rr.header.created_at_us,
                        zstd: rr.header.payload_zstd(),
                        payload: rr.payload.to_vec(),
                    });
                    Ok(false)
                },
            );
            let (_valid, torn) = scan?;
            let torn_at_point = point.is_some()
                && torn
                    .as_ref()
                    .is_some_and(|(at, _)| Some(*at) == point.map(|(_, off)| off));
            if found.is_none() && (stale || torn_at_point) {
                // A point that does not hold: forget the file's points and
                // read it from its first byte.
                self.seq_points.lock_unpoisoned().forget_file(m.id);
                return self.stored_at_seq(seq, pid, base_offset);
            }
            if found.is_some() {
                return Ok(found);
            }
        }
        Ok(None)
    }

    /// TEMPORARY diagnostic (render gaps, 2026-09-24): what this log's indexes
    /// hold for `pid` around `offset`.
    pub fn describe(&self, pid: u64, offset: u64) -> String {
        let (lo, hi) = (offset.saturating_sub(3000), offset + 3000);
        let fmt = |v: &[index::Record]| {
            v.iter()
                .map(|r| format!("{}..{}", r.base_offset, r.end))
                .collect::<Vec<_>>()
                .join(",")
        };
        let mut s = format!(
            "active={:?} near=[{}]",
            self.files.last().map(|m| (m.id, m.sealed, m.bytes)),
            fmt(&self.active_index.records_overlapping(pid, lo, hi))
        );
        for (fid, view) in &self.sealed {
            let p = match view.probe(pid, offset) {
                index::Probe::Hit(_) => "hit",
                index::Probe::Before => "before",
                index::Probe::After => "after",
                index::Probe::Hole => "HOLE",
                index::Probe::Missing => continue,
            };
            let near = view.records_overlapping(pid, lo, hi);
            if p != "before" || !near.is_empty() {
                s.push_str(&format!(" | f{fid}:{p} [{}]", fmt(&near)));
            }
        }
        s
    }

    pub fn read_owned(&self, pid: u64, offset: u64) -> io::Result<Option<OwnedRecord>> {
        match self.locate(pid, offset) {
            Some(loc) => Ok(Some(self.read_located(&loc)?)),
            None => Ok(None),
        }
    }

    /// [`QLog::read_owned`] for a reader that goes through a partition's
    /// offsets in order (a pop's render): `hint` is the sealed file its last
    /// record came from, tried first ([`QLog::locate_record_hinted`]), and is
    /// moved to this record's file. Old messages are then found in the file
    /// the last one was in, not by a search from the newest file down.
    pub fn read_owned_hinted(
        &self,
        pid: u64,
        offset: u64,
        hint: &mut Option<u64>,
    ) -> io::Result<Option<OwnedRecord>> {
        match self.plan_read(pid, offset, hint)? {
            Some(step) => Ok(Some(step.read()?)),
            None => Ok(None),
        }
    }

    /// Where [`QLog::read_owned_hinted`] reads, with the handle of that file:
    /// the part of the read that needs this log's lock. The caller reads the
    /// record with the lock RELEASED ([`ReadStep::read`]), as a walk does its
    /// hash blocks ([`QLog::walk_plan`]): a pop that renders old messages
    /// from disk never holds an append to their queue behind the read.
    pub(crate) fn plan_read(
        &self,
        pid: u64,
        offset: u64,
        hint: &mut Option<u64>,
    ) -> io::Result<Option<ReadStep>> {
        let Some((file_id, r)) = self.locate_record_hinted(pid, offset, *hint) else {
            return Ok(None);
        };
        *hint = Some(file_id);
        Ok(Some(ReadStep {
            file: self.cache.file(file_id)?,
            cache: self.cache.clone(),
            loc: Located {
                file_id,
                offset: r.offset,
                len: r.len,
                count: r.count,
            },
        }))
    }

    /// The newest append before an offset and a timestamp (both exclusive),
    /// from index metadata only. Active-first for duplicate bases, matching
    /// the replay precedence of `locate_record`. Callers clip the
    /// returned batch to their snapshot's retained and applied offset bounds.
    pub fn record_before(&self, pid: u64, high: u64, before_us: i64) -> Option<index::Record> {
        let mut best = self.active_index.record_before(pid, high, before_us);
        // The sealed files newest first, through the directory: a run names
        // the one file of its range that holds the newest record below both
        // bounds. Offsets (and stamps) only grow with the file id, so the
        // first sealed record found is the newest there is.
        let mut upper: Option<u64> = None;
        loop {
            if best.is_some_and(|r| r.end >= high) {
                break; // it holds high - 1; no older file can improve it
            }
            let next = match upper {
                None => self.sealed.iter().next_back(),
                Some(u) => self.sealed.range(..u).next_back(),
            };
            let Some((&file_id, view)) = next else { break };
            let found = match self.dirx_run_of(file_id) {
                Some(run) => {
                    upper = Some(run.files().0);
                    run.extent_before(pid, high, before_us)
                        .and_then(|e| self.sealed.get(&e.file_id))
                        .and_then(|v| v.record_before(pid, high, before_us))
                }
                None => {
                    upper = Some(file_id);
                    view.record_before(pid, high, before_us)
                }
            };
            if let Some(rec) = found {
                if best.is_none_or(|b| rec.base_offset > b.base_offset) {
                    best = Some(rec);
                }
                break;
            }
        }
        best
    }

    /// Locate `(pid, offset)` returning the FULL index record (base offset, end,
    /// created_at and the node-local position) plus its file id — what the
    /// O(claimed) claim walk needs and [`QLog::locate`] drops. Active file first
    /// (a roll can only add a newer record for a base that is not yet claimable),
    /// then a binary search of the sealed files. A `Hole` in a file's span means
    /// no other file can hold it (retention deleted it).
    fn locate_record(&self, pid: u64, offset: u64) -> Option<(u64, index::Record)> {
        self.locate_record_hinted(pid, offset, None)
    }

    /// [`QLog::locate_record`] for a FORWARD walk: `hint` is the sealed file the
    /// walk's previous record came from, so the next one is in it or a newer
    /// file. Without a hint (or when it misses) the sealed files are probed
    /// NEWEST first: a partition's offsets only grow with the file id, so a file
    /// whose span for `pid` ends at or below `offset` ([`index::Probe::After`])
    /// proves no older file holds it either. A claim near the tail — the common
    /// case — touches one or two files instead of every file retention still
    /// keeps (the probe per sealed file was the lanes' hottest code at 850k
    /// msg/s, and grew with the file count).
    fn locate_record_hinted(
        &self,
        pid: u64,
        offset: u64,
        hint: Option<u64>,
    ) -> Option<(u64, index::Record)> {
        if let Some((file_id, r)) = self.active_index.probe(pid, offset) {
            return Some((file_id, r));
        }
        if let Some(h) = hint {
            if let Some(found) = self.locate_forward(pid, offset, h) {
                return found;
            }
        }
        self.locate_sealed(pid, offset)
    }

    /// The forward leg of [`QLog::locate_record_hinted`]: the walk's last
    /// file, then the files after it, a directory run at a time where one
    /// covers them. A partition that is written all the time is found in the
    /// hint's file or the next step, however far from the newest file the
    /// walk is (a group reading a queue's history). `None`: not decided in
    /// [`FORWARD_STEPS`] (a partition written rarely, whose next record lies
    /// far ahead, or a hint that was past the record): the search from the
    /// newest file decides.
    fn locate_forward(
        &self,
        pid: u64,
        offset: u64,
        hint: u64,
    ) -> Option<Option<(u64, index::Record)>> {
        let mut from = hint;
        for step in 0..FORWARD_STEPS {
            let (&file_id, view) = self.sealed.range(from..).next()?;
            // The hint's own file is asked directly, whatever run covers it.
            let run = if step == 0 && file_id == hint {
                None
            } else {
                self.dirx_run_of(file_id)
            };
            match run {
                Some(run) => match run.find(pid, offset) {
                    dirx::Find::In(e) => {
                        return Some(match self.sealed.get(&e.file_id)?.probe(pid, offset) {
                            index::Probe::Hit(r) => Some((e.file_id, r)),
                            _ => None,
                        });
                    }
                    dirx::Find::Gap => return Some(None),
                    dirx::Find::Before => return None,
                    dirx::Find::After | dirx::Find::Missing => from = run.files().1 + 1,
                },
                None => match view.probe(pid, offset) {
                    index::Probe::Hit(r) => return Some(Some((file_id, r))),
                    index::Probe::Hole => return Some(None),
                    index::Probe::Before => return None,
                    index::Probe::After | index::Probe::Missing => from = file_id + 1,
                },
            }
        }
        None
    }

    /// Read one located COMMITTED index record's hashes (the `16 * count`
    /// bytes). PLAN_RAFT_DRAIN_FIX P3: from the hash cache, else a hashes-only
    /// `pread` through the cached fd ([`pread_hashes`], header cross-checked
    /// against the index), cached while there is room. Callers pass only records
    /// bounded by the committed tail (the cache holds committed blocks only).
    fn read_record_hashes(&self, file_id: u64, rec: &index::Record) -> io::Result<Vec<u8>> {
        if rec.count == 0 {
            return Ok(Vec::new());
        }
        if let Some(h) = self.cache.hash_get(rec.pid, rec.base_offset) {
            return Ok(h.to_vec());
        }
        let f = self.cache.file(file_id)?;
        let h = pread_hashes(&f, &self.dir, file_id, rec, &mut Vec::new())?;
        self.cache.hash_put_many(
            &[(
                rec.pid,
                rec.base_offset,
                CachedFrame {
                    end: rec.end,
                    created_at_us: rec.created_at_us,
                    hashes: h.clone(),
                },
            )],
            CachePut::IfRoom,
        );
        Ok(h.to_vec())
    }

    /// The next records of a forward walk from `from` (the ones
    /// [`QLog::claim_walk`] would take, `max` at most), each with the handle
    /// of its file: the part of a walk that needs this log's lock. The
    /// caller reads their hash blocks with the lock RELEASED
    /// ([`read_walk_hashes`]), so a walk over old messages never holds an
    /// append to this log behind its disk reads. Committed records never
    /// change, and a handle taken here keeps reading the file as it was when
    /// retention rewrites or removes it meanwhile.
    pub(crate) fn walk_plan(
        &self,
        pid: u64,
        from: u64,
        committed_end: u64,
        hint: &mut Option<u64>,
        max: usize,
    ) -> io::Result<Vec<WalkStep>> {
        let mut out: Vec<WalkStep> = Vec::with_capacity(max.min(256));
        let mut cur = from;
        let mut fd: Option<(u64, Arc<File>)> = None;
        while cur < committed_end && out.len() < max {
            let Some((file_id, rec)) = self.locate_record_hinted(pid, cur, *hint) else {
                break; // past the committed tail (the range is contiguous)
            };
            *hint = Some(file_id);
            if rec.end > committed_end {
                break; // uncommitted record: the overlay covers it
            }
            if fd.as_ref().is_none_or(|(id, _)| *id != file_id) {
                fd = Some((file_id, self.cache.file(file_id)?));
            }
            cur = rec.end;
            out.push(WalkStep {
                file: fd.as_ref().expect("just set").1.clone(),
                file_id,
                rec,
            });
        }
        Ok(out)
    }

    /// Plan up to `max` forward records of a `claim_frames` walk under the
    /// log's read lock, resolving `ReadCache` hits in one shard lock and
    /// attaching `Arc<File>` handles ONLY for cache misses so the caller can
    /// release the log's read lock before any `pread_hashes` disk I/O (never
    /// blocking `QLog` writers behind cold pop reads).
    pub(crate) fn claim_plan(
        &self,
        pid: u64,
        from: u64,
        committed_end: u64,
        hint: &mut Option<u64>,
        max: usize,
        resolve_fds: bool,
    ) -> io::Result<(Arc<ReadCache>, Vec<ClaimStep>)> {
        let mut recs: Vec<(u64, index::Record)> = Vec::with_capacity(max.min(32));
        let mut cur = from;
        while cur < committed_end && recs.len() < max {
            let Some((file_id, rec)) = self.locate_record_hinted(pid, cur, *hint) else {
                break;
            };
            *hint = Some(file_id);
            if rec.end > committed_end {
                break;
            }
            cur = rec.end;
            recs.push((file_id, rec));
        }
        if recs.is_empty() {
            return Ok((self.cache.clone(), Vec::new()));
        }
        let mut steps: Vec<ClaimStep> = Vec::with_capacity(recs.len());
        let mut misses: Vec<(usize, u64)> = Vec::new();
        {
            let cid = self.cache.id;
            let hc = self.cache.hash_shard(pid).lock_unpoisoned();
            for (file_id, rec) in recs {
                if rec.count == 0 {
                    steps.push(ClaimStep {
                        rec,
                        hashes: ClaimHashes::Empty,
                    });
                } else if let Some(fr) = hc.map.get(&(cid, rec.pid, rec.base_offset)) {
                    steps.push(ClaimStep {
                        rec,
                        hashes: ClaimHashes::Hit(fr.hashes.clone()),
                    });
                } else {
                    misses.push((steps.len(), file_id));
                    steps.push(ClaimStep {
                        rec,
                        hashes: ClaimHashes::Miss(file_id, None),
                    });
                }
            }
        }
        if resolve_fds && !misses.is_empty() {
            let mut fd: Option<(u64, Arc<File>)> = None;
            for (idx, file_id) in misses {
                if fd.as_ref().is_none_or(|(id, _)| *id != file_id) {
                    fd = Some((file_id, self.cache.file(file_id)?));
                }
                let f = fd.as_ref().expect("just set").1.clone();
                steps[idx].hashes = ClaimHashes::Miss(file_id, Some(f));
            }
        }
        Ok((self.cache.clone(), steps))
    }

    /// [`QLog::read_record_hashes`] for a forward walk, which keeps the file
    /// handle and the read buffer between its records.
    fn walk_hashes(
        &self,
        file_id: u64,
        rec: &index::Record,
        cache: bool,
        fd: &mut Option<(u64, Arc<File>)>,
        scratch: &mut Vec<u8>,
    ) -> io::Result<Vec<u8>> {
        if rec.count == 0 {
            return Ok(Vec::new());
        }
        if cache {
            if let Some(h) = self.cache.hash_get(rec.pid, rec.base_offset) {
                return Ok(h.to_vec());
            }
        }
        if fd.as_ref().is_none_or(|(id, _)| *id != file_id) {
            *fd = Some((file_id, self.cache.file(file_id)?));
        }
        let f = &fd.as_ref().expect("just set").1;
        let h = pread_hashes(f, &self.dir, file_id, rec, scratch)?;
        if cache {
            self.cache.hash_put_many(
                &[(
                    rec.pid,
                    rec.base_offset,
                    CachedFrame {
                        end: rec.end,
                        created_at_us: rec.created_at_us,
                        hashes: h.clone(),
                    },
                )],
                CachePut::Evict,
            );
        }
        Ok(h.to_vec())
    }

    // -- the cross-file directory ([`dirx`]) ---------------------------------

    /// How many directory runs this log has, and how many sealed files no run
    /// covers (the files a lookup still probes one by one).
    pub fn dirx_stats(&self) -> (usize, usize) {
        let uncovered = self
            .sealed
            .keys()
            .filter(|id| self.dirx_run_of(**id).is_none())
            .count();
        (self.dirx.len(), uncovered)
    }

    /// The next step of directory maintenance, decided under the log's read
    /// lock; `None` when nothing is due. In order: a run for sealed files
    /// that lie between runs (one was lost), a run for the newest sealed
    /// files once [`dirx::BATCH`] of them are outside any run, a merge of
    /// [`dirx::FANOUT`] adjacent runs of one size tier.
    pub(crate) fn dirx_plan(&self) -> Option<dirx::Plan> {
        let bytes_of = |id: u64| -> Option<u64> {
            let at = self.files.partition_point(|m| m.id < id);
            self.files
                .get(at)
                .filter(|m| m.id == id && m.sealed)
                .map(|m| m.bytes)
        };
        let build = |ids: &[u64]| -> Option<dirx::Plan> {
            let files: Vec<(u64, PathBuf, u64)> = ids
                .iter()
                .take(dirx::BUILD_MAX)
                .map(|id| Some((*id, qidx_path(&self.dir, *id), bytes_of(*id)?)))
                .collect::<Option<_>>()?;
            (!files.is_empty()).then(|| dirx::Plan::Build {
                dir: self.dir.clone(),
                files,
            })
        };
        // Sealed files outside every run, grouped by the runs between them.
        let mut group: Vec<u64> = Vec::new();
        for id in self.sealed.keys() {
            if self.dirx_run_of(*id).is_some() {
                // A group closed by a run above it: a hole in the directory.
                if !group.is_empty() {
                    return build(&group);
                }
            } else {
                group.push(*id);
            }
        }
        if group.len() >= dirx::BATCH {
            return build(&group);
        }
        // FANOUT adjacent runs of one tier become one of the next.
        let tiers: Vec<u32> = self.dirx.iter().map(|r| dirx::tier(r.len())).collect();
        let mut at = 0;
        while at < tiers.len() {
            let mut to = at;
            while to < tiers.len() && tiers[to] == tiers[at] {
                to += 1;
            }
            if to - at >= dirx::FANOUT {
                let runs = &self.dirx[at..at + dirx::FANOUT];
                return Some(dirx::Plan::Merge {
                    dir: self.dir.clone(),
                    runs: runs.iter().map(|r| r.path().to_path_buf()).collect(),
                    lo: runs[0].files().0,
                    hi: runs[dirx::FANOUT - 1].files().1,
                    live: self.sealed.keys().copied().collect(),
                });
            }
            at = to;
        }
        None
    }

    /// Take a run [`dirx::Plan::run`] wrote into the directory, under the
    /// log's write lock. The runs it replaces (those inside its range) go,
    /// with their files; a run that would overlap one it does not replace is
    /// dropped instead (the log changed under the build: planned again).
    ///
    /// `run` is the run already opened (and so verified) by the caller, with
    /// no lock held: only the swap happens here.
    pub(crate) fn dirx_install(&mut self, run: dirx::Run) {
        let (lo, hi) = run.files();
        let inside = |r: &dirx::Run| r.files().0 >= lo && r.files().1 <= hi;
        if self
            .dirx
            .iter()
            .any(|r| !inside(r) && r.files().0 <= hi && r.files().1 >= lo)
        {
            let _ = std::fs::remove_file(run.path());
            return;
        }
        let mut kept = Vec::with_capacity(self.dirx.len() + 1);
        for r in std::mem::take(&mut self.dirx) {
            if inside(&r) {
                if r.path() != run.path() {
                    let _ = std::fs::remove_file(r.path());
                }
            } else {
                kept.push(r);
            }
        }
        let at = kept.partition_point(|r| r.files().0 < lo);
        kept.insert(at, run);
        self.dirx = kept;
    }

    /// Whether a directory run covers nothing any more: every file of its
    /// range was removed by retention.
    pub(crate) fn dirx_has_dead_runs(&self) -> bool {
        self.dirx.iter().any(|r| {
            self.sealed
                .range(r.files().0..=r.files().1)
                .next()
                .is_none()
        })
    }

    /// Remove the directory runs whose files are all gone.
    pub(crate) fn dirx_gc(&mut self) {
        let sealed = &self.sealed;
        self.dirx.retain(|r| {
            let live = sealed.range(r.files().0..=r.files().1).next().is_some();
            if !live {
                let _ = std::fs::remove_file(r.path());
            }
            live
        });
    }

    /// Walk partition `pid`'s committed records FORWARD from `from_offset`, in
    /// offset order, invoking `cb(base, end_inclusive, created_at, hashes)` for
    /// each until it returns `false` (the pop budget) or the committed tail is
    /// reached — the O(claimed) delivered-set / claim walk.
    ///
    /// It reads (and, when `want_hashes`, `pread`s) only the records the claim
    /// actually consumes (≤ budget), NEVER the whole cursor→tail span: each step
    /// is one [`QLog::locate_record`] (a binary search of the index), advancing
    /// `cur` to the record's exclusive `end`. The range MUST be contiguous, which
    /// it is on the pop path (retention is a prefix delete, no interior holes, and
    /// the caller gates `wanted >= log_start`), so a `locate` miss means the
    /// committed tail, not a gap.
    ///
    /// THE ONE CORRECTNESS INVARIANT (exactly-once, lever 1): the walk stops at
    /// the committed tail. A record whose exclusive `end` reaches PAST
    /// `committed_end` is applied-but-not-committed (or in flight); it is NOT part
    /// of the planner's committed snapshot and IS covered by its overlay, so
    /// reading it here would double-count. `committed_end` is the committed
    /// partition row's `last_offset + 1`, read by the planner via the RoTxn.
    pub fn claim_walk(
        &self,
        pid: u64,
        from_offset: u64,
        committed_end: u64,
        want_hashes: bool,
        cb: &mut dyn FnMut(u64, u64, i64, Option<Vec<u8>>) -> bool,
    ) -> io::Result<()> {
        self.claim_walk_with(pid, from_offset, committed_end, want_hashes, true, cb)
    }

    /// [`QLog::claim_walk`], with the hash blocks it reads going through the
    /// hash cache (`cache`) or not. Not through it: the walk over messages
    /// whose index rows left the store, which reads each record once and
    /// would fill a cache that only the band reads of `DEDUP_INDEX=segment`
    /// ever clear.
    pub fn claim_walk_with(
        &self,
        pid: u64,
        from_offset: u64,
        committed_end: u64,
        want_hashes: bool,
        cache: bool,
        cb: &mut dyn FnMut(u64, u64, i64, Option<Vec<u8>>) -> bool,
    ) -> io::Result<()> {
        let mut cur = from_offset;
        let mut hint: Option<u64> = None;
        // The walk's own file handle and read buffer: a claim of a thousand
        // one-message records took the fd map's mutex a thousand times, and
        // sixteen consumers queued on it.
        let mut fd: Option<(u64, Arc<File>)> = None;
        let mut scratch: Vec<u8> = Vec::new();
        while cur < committed_end {
            let Some((file_id, rec)) = self.locate_record_hinted(pid, cur, hint) else {
                break; // past the committed tail (the range is contiguous)
            };
            hint = Some(file_id);
            if rec.end > committed_end {
                break; // uncommitted record: the overlay covers it (the invariant)
            }
            let hashes = if want_hashes {
                Some(self.walk_hashes(file_id, &rec, cache, &mut fd, &mut scratch)?)
            } else {
                None
            };
            let keep = cb(rec.base_offset, rec.end - 1, rec.created_at_us, hashes);
            if !keep {
                break;
            }
            cur = rec.end; // contiguous: the next record starts here
        }
        Ok(())
    }

    /// Every committed record of `pid` whose span reaches above `from_base`, in
    /// base-offset order, with its hash list (when `with_hashes`) — the dedup
    /// probe / resolve / seed authority.
    /// Bounded to the committed tail (`end <= committed_end`), the exactly-once
    /// invariant. `from_base = 0` is the whole committed window (bloom-gated, so
    /// its O(window) hash reads are acceptable there); a positive `from_base`
    /// drops records wholly below it before their hash `pread`.
    ///
    /// Unlike [`QLog::claim_walk`] this gathers the candidate records from the
    /// index directly (active file, then the sealed files) rather than a
    /// contiguous forward walk, so it is robust to an interior hole. A
    /// `(pid, base_offset)` present in both the active and a sealed file is taken
    /// from the ACTIVE file, first-source-wins.
    pub fn committed_frames(
        &self,
        pid: u64,
        from_base: u64,
        committed_end: u64,
        with_hashes: bool,
    ) -> io::Result<Vec<CommittedFrame>> {
        let plan = self.committed_frames_plan(pid, from_base, committed_end, with_hashes)?;
        Ok(committed_of(plan.finish()?))
    }

    /// The candidate walk of [`QLog::committed_frames`], as a [`HashPlan`]: the
    /// index work + cache probes under the caller's read guard, the misses'
    /// `pread`s in [`HashPlan::finish`] (possibly after the guard is dropped —
    /// [`set::QLogReader::committed_frames`]). The whole-window read must not
    /// flush the band working set, so its misses are cached only while there is
    /// room (P3.3).
    fn committed_frames_plan(
        &self,
        pid: u64,
        from_base: u64,
        committed_end: u64,
        with_hashes: bool,
    ) -> io::Result<HashPlan> {
        let cand = self.committed_candidates(pid, from_base, committed_end);
        self.hash_plan(cand.into_values(), with_hashes, CachePut::IfRoom)
    }

    /// The records [`QLog::committed_frames`] answers with, as
    /// `base_offset -> (file_id, record)`, before any hash is read.
    fn committed_candidates(
        &self,
        pid: u64,
        from_base: u64,
        committed_end: u64,
    ) -> BTreeMap<u64, (u64, index::Record)> {
        // (base_offset) -> (file_id, record), first source wins; the active file
        // is inserted first so a replayed duplicate resolves to it.
        let mut cand: BTreeMap<u64, (u64, index::Record)> = BTreeMap::new();
        if let Some(active_id) = self.active_index.file_id() {
            for r in self.active_index.records_of_from(pid, from_base) {
                if r.end <= committed_end {
                    cand.entry(r.base_offset).or_insert((active_id, r));
                }
            }
        }
        // Newest first, stopping at the first file whose records of `pid` all
        // end at or below `from_base`: offsets only grow with the file id.
        // Only the files that can hold a record ending in `(from_base,
        // committed_end]` are asked ([`QLog::sealed_files_of`]).
        if committed_end <= from_base {
            return cand;
        }
        for file_id in self.sealed_files_of(pid, from_base, committed_end) {
            let Some(view) = self.sealed.get(&file_id) else {
                continue; // a run names a file retention removed since
            };
            let recs = view.records_of(pid);
            let all_below = !recs.is_empty() && recs.iter().all(|r| r.end <= from_base);
            for r in recs {
                if r.end > from_base && r.end <= committed_end {
                    cand.entry(r.base_offset).or_insert((file_id, r));
                }
            }
            if all_below {
                break;
            }
        }
        cand
    }

    /// The boot refill's reads ([`crate::rsm::txns_refill`]): the records
    /// [`QLog::committed_frames`] would answer for each `(pid, from_base,
    /// committed_end)` span, grouped by file and sorted by byte offset, so each
    /// file is read once front to back ([`FileReads::read`]) instead of one
    /// `pread` per record. Same candidates, same first-source-wins rule: only
    /// the I/O differs. Nothing is read here and nothing is cached.
    ///
    /// The candidates are found file by file, not span by span (2026-12-23):
    /// each file's index and the spans are both sorted by pid, so one walk
    /// over the two finds every match. Asked span by span, 59 million
    /// partitions times 485 files were searched on one thread, and the restart
    /// took 192 s, nearly all of it here. The spans are cut in pieces, a
    /// thread each.
    pub(crate) fn refill_reads(&self, spans: &[(u64, u64, u64)]) -> Vec<FileReads> {
        let mut sorted;
        let spans = if spans.is_sorted_by_key(|s| s.0) {
            spans
        } else {
            sorted = spans.to_vec();
            sorted.sort_by_key(|s| s.0);
            &sorted[..]
        };
        let active: Option<(u64, Vec<index::Record>)> = self
            .active_index
            .file_id()
            .map(|id| (id, self.active_index.sorted()));
        let pieces: Vec<&[(u64, u64, u64)]> = spans.chunks(REFILL_PIECE).collect();
        let found = in_parallel(pieces.len(), |i| {
            self.refill_candidates(active.as_ref(), pieces[i])
        });
        let mut by_file: BTreeMap<u64, Vec<index::Record>> = BTreeMap::new();
        for piece in found {
            for (file_id, r) in piece {
                by_file.entry(file_id).or_default().push(r);
            }
        }
        by_file
            .into_iter()
            .map(|(file_id, records)| self.file_reads(file_id, records))
            .collect()
    }

    /// The candidates of `spans` (ascending pids) in every file, as
    /// [`QLog::committed_candidates`] picks them for one span: the active file
    /// first, then the sealed ones newest first, the first source of a base
    /// offset wins, and a span is done at the first file whose records of its
    /// pid all end at or below its `from_base`. A file a directory run covers
    /// does not end a span: [`QLog::sealed_files_of`] would not have asked it.
    fn refill_candidates(
        &self,
        active: Option<&(u64, Vec<index::Record>)>,
        spans: &[(u64, u64, u64)],
    ) -> Vec<(u64, index::Record)> {
        // (span, base_offset, how many files are newer) sorts the first
        // source of each base first.
        let mut cand: Vec<(u32, u32, u64, index::Record)> = Vec::new();
        let mut done = vec![false; spans.len()];
        if let Some((id, records)) = active {
            let mut at = 0;
            for (i, &(pid, from_base, committed_end)) in spans.iter().enumerate() {
                at += records[at..].partition_point(|r| r.pid < pid);
                for r in records[at..].iter().take_while(|r| r.pid == pid) {
                    if r.end > from_base && r.end <= committed_end {
                        cand.push((i as u32, 0, *id, *r));
                    }
                }
            }
        }
        for (rank, (file_id, view)) in self.sealed.iter().rev().enumerate() {
            let covered = self.dirx_run_of(*file_id).is_some();
            let mut at = 0;
            for (i, &(pid, from_base, committed_end)) in spans.iter().enumerate() {
                if done[i] || committed_end <= from_base {
                    continue;
                }
                at = view.seek(at, pid);
                if at >= view.len() {
                    break;
                }
                let (mut any, mut all_below) = (false, true);
                for n in at..view.len() {
                    let r = view.record(n);
                    if r.pid != pid {
                        break;
                    }
                    any = true;
                    if r.end > from_base {
                        all_below = false;
                        if r.end <= committed_end {
                            cand.push((i as u32, rank as u32 + 1, *file_id, r));
                        }
                    }
                }
                done[i] = any && all_below && !covered;
            }
        }
        cand.sort_unstable_by_key(|(i, rank, _, r)| (*i, r.base_offset, *rank));
        cand.dedup_by_key(|(i, _, _, r)| (*i, r.base_offset));
        cand.into_iter()
            // A record of no message has no hash block (and no txns row).
            .filter(|(_, _, _, r)| r.count > 0)
            .map(|(_, _, file_id, r)| (file_id, r))
            .collect()
    }

    fn file_reads(&self, file_id: u64, mut records: Vec<index::Record>) -> FileReads {
        records.sort_unstable_by_key(|r| r.offset);
        let sealed_bytes = self
            .files
            .binary_search_by_key(&file_id, |m| m.id)
            .ok()
            .map(|i| self.files[i])
            .filter(|m| m.sealed)
            .map(|m| m.bytes);
        FileReads {
            dir: self.dir.clone(),
            file_id,
            records,
            sealed_bytes,
            hashside_todo: Some(self.hashside_todo.clone()),
        }
    }

    /// [`QLog::refill_reads`] as it searched until 2026-12-23, partition by
    /// partition: the reference its tests compare with.
    #[cfg(test)]
    pub(crate) fn refill_reads_by_span(&self, spans: &[(u64, u64, u64)]) -> Vec<FileReads> {
        let mut by_file: BTreeMap<u64, Vec<index::Record>> = BTreeMap::new();
        for &(pid, from_base, committed_end) in spans {
            for (file_id, r) in self
                .committed_candidates(pid, from_base, committed_end)
                .into_values()
            {
                // A record of no message has no hash block (and no txns row).
                if r.count > 0 {
                    by_file.entry(file_id).or_default().push(r);
                }
            }
        }
        by_file
            .into_iter()
            .map(|(file_id, records)| self.file_reads(file_id, records))
            .collect()
    }

    /// The next sealed file of [`QLog::hashside_todo`] that has no hash
    /// sidecar yet, planned for [`HashsidePlan::run`]. A file gone (reclaimed)
    /// or no longer sealed is skipped; one whose index the boot has not
    /// checked yet ([`QLog::check_index`]) waits for a later pass.
    ///
    /// Files still in the page cache go first: one that left it is read from
    /// the disk, and taking those in order made every file after them leave
    /// it too ([`hashside_hold_bytes`]).
    pub(crate) fn hashside_plan(&self) -> Option<HashsidePlan> {
        let mark = *self.drop_mark.lock_unpoisoned();
        let mut todo = self.hashside_todo.lock_unpoisoned();
        loop {
            let cached = todo.waiting.iter().position(|id| still_cached(*id, mark));
            let id = todo.waiting.remove(cached.unwrap_or(0))?;
            let Ok(i) = self.files.binary_search_by_key(&id, |m| m.id) else {
                continue;
            };
            let meta = self.files[i];
            if !meta.sealed || hashside::path(&self.dir, id).exists() {
                continue;
            }
            let Some(view) = self.sealed.get(&id) else {
                continue;
            };
            if !meta.checked {
                todo.waiting.push_back(id);
                return None;
            }
            todo.building.push(id);
            return Some(HashsidePlan {
                owed: self.hashside_todo.clone(),
                dir: self.dir.clone(),
                file_id: id,
                file_bytes: meta.bytes,
                view: view.clone(),
            });
        }
    }

    /// Files waiting for a hash sidecar (tests and the pass's log line).
    pub(crate) fn hashside_pending(&self) -> usize {
        self.hashside_todo.lock_unpoisoned().waiting.len()
    }

    /// PLAN_RAFT_DRAIN_FIX P3.1: the committed records of `pid` that overlap ANY
    /// of `bands` — inclusive offset bands `(lo, hi)`, the `(min_base, max_off)`
    /// of each dedup-front generation whose bloom said "maybe" — with their hash
    /// blocks, ascending by base offset. A record `[base, end)` overlaps `(lo, hi)`
    /// iff `base <= hi && end > lo`.
    ///
    /// Bounded to the committed tail (`end <= committed_end`) exactly as
    /// [`QLog::committed_frames`] — the exactly-once invariant: an uncommitted
    /// record is the overlay's. Duplicate `(pid, base_offset)` resolve active
    /// first, first source wins, as there. Hashes come from the cross-cycle cache
    /// (P3.3) or a hashes-only `pread` through a cached fd (P3.2), never the
    /// payload; misses are cached with clear-when-full eviction (this is the hot
    /// path the cache exists for).
    pub fn committed_hashes_in_bands(
        &self,
        pid: u64,
        bands: &[(u64, u64)],
        committed_end: u64,
    ) -> io::Result<Vec<BandFrame>> {
        self.band_plan(pid, bands, committed_end)?.finish()
    }

    /// The candidate walk of [`QLog::committed_hashes_in_bands`] as a
    /// [`HashPlan`]: O(log n + band) per file via the index, never a partition's
    /// whole run.
    fn band_plan(
        &self,
        pid: u64,
        bands: &[(u64, u64)],
        committed_end: u64,
    ) -> io::Result<HashPlan> {
        let mut cand: BTreeMap<u64, (u64, index::Record)> = BTreeMap::new();
        if committed_end > 0 {
            let active_id = self.active_index.file_id();
            for (lo, hi) in merge_bands(bands) {
                // A committed record ends at or below `committed_end`, so it
                // starts below it: nothing above `committed_end - 1` can qualify.
                if lo >= committed_end {
                    continue;
                }
                let hi = hi.min(committed_end - 1);
                if let Some(active_id) = active_id {
                    for r in self.active_index.records_overlapping(pid, lo, hi) {
                        if r.end <= committed_end {
                            cand.entry(r.base_offset).or_insert((active_id, r));
                        }
                    }
                }
                // Newest first; a file whose records of `pid` all end at or
                // below `lo` ends the walk (older files are older still).
                // Only the files that can hold the band are asked.
                for file_id in self.sealed_files_of(pid, lo, hi) {
                    let Some(view) = self.sealed.get(&file_id) else {
                        continue;
                    };
                    if view.pid_end(pid).is_some_and(|end| end <= lo) {
                        break;
                    }
                    for r in view.records_overlapping(pid, lo, hi) {
                        if r.end <= committed_end {
                            cand.entry(r.base_offset).or_insert((file_id, r));
                        }
                    }
                }
            }
        }
        self.hash_plan(cand.into_values(), true, CachePut::Evict)
    }

    /// Resolve the hash block of each candidate: a cache hit (one lock for the
    /// whole batch), or a miss carrying the fd its `pread` will use (resolved
    /// HERE, under the caller's read guard, so a file retention unlinks later is
    /// still readable). `with_hashes == false` is a shape-only plan.
    fn hash_plan(
        &self,
        cand: impl IntoIterator<Item = (u64, index::Record)>,
        with_hashes: bool,
        put: CachePut,
    ) -> io::Result<HashPlan> {
        let cand: Vec<(u64, index::Record)> = cand.into_iter().collect();
        let mut items: Vec<(index::Record, Slot)> = Vec::with_capacity(cand.len());
        if !with_hashes {
            items.extend(cand.into_iter().map(|(_, r)| (r, Slot::Shape)));
            return Ok(HashPlan {
                cache: self.cache.clone(),
                put,
                items,
            });
        }
        let mut misses: Vec<usize> = Vec::new();
        {
            // The candidates are one partition's: one shard, one lock (a stray
            // other pid is looked up in its own shard).
            let cid = self.cache.id;
            let first = cand.first().map(|(_, r)| r.pid).unwrap_or(0);
            let first_si = hash_shard_idx(cid, first);
            let hc = self.cache.hash_shard(first).lock_unpoisoned();
            for (file_id, r) in &cand {
                // Same shard: the guard already held (a second lock of it would
                // deadlock); another shard: its own short lock.
                let hit = if hash_shard_idx(cid, r.pid) == first_si {
                    hc.map
                        .get(&(cid, r.pid, r.base_offset))
                        .map(|fr| fr.hashes.clone())
                } else {
                    self.cache.hash_get(r.pid, r.base_offset)
                };
                let slot = if r.count == 0 {
                    Slot::Shape
                } else if let Some(h) = hit {
                    Slot::Hit(h)
                } else {
                    misses.push(items.len());
                    Slot::Miss(*file_id, None)
                };
                items.push((*r, slot));
            }
        }
        // One fd per distinct file, from the fd cache (or opened for this read
        // alone when the process-wide fd cap is reached).
        let mut fds: HashMap<u64, Arc<File>> = HashMap::new();
        for i in misses {
            if let Slot::Miss(file_id, fd) = &mut items[i].1 {
                let f = match fds.get(file_id) {
                    Some(f) => f.clone(),
                    None => {
                        let f = self.cache.file(*file_id)?;
                        fds.insert(*file_id, f.clone());
                        f
                    }
                };
                *fd = Some(f);
            }
        }
        Ok(HashPlan {
            cache: self.cache.clone(),
            put,
            items,
        })
    }

    /// The whole record at a located position, with the `len`-match guard.
    fn read_located(&self, loc: &Located) -> io::Result<OwnedRecord> {
        let f = self.cache.file(loc.file_id)?; // P3.2: cached fd, no open() per read
        read_located_in(&f, &self.dir, loc)
    }

    /// Walk partition `pid`'s records in offset order from `from_offset`,
    /// handing each to `cb` (metadata only — the callback reads bytes itself if
    /// it wants them). `cb` returns `true` to continue, `false` to stop. What
    /// recovery, the dedup-window rebuild and the pop gather use (later phases).
    pub fn scan_from(
        &self,
        pid: u64,
        from_offset: u64,
        mut cb: impl FnMut(&ScanEntry) -> bool,
    ) -> io::Result<()> {
        let mut entries: Vec<ScanEntry> = Vec::new();
        for (file_id, view) in &self.sealed {
            for r in view.records_of(pid) {
                if r.end > from_offset {
                    entries.push(scan_entry(*file_id, &r));
                }
            }
        }
        if let Some(active_id) = self.active_index.file_id() {
            for r in self.active_index.records_of_from(pid, from_offset) {
                entries.push(scan_entry(active_id, &r));
            }
        }
        // Across files a partition's base offsets already ascend with file id;
        // the sort makes the order explicit and is cheap (one partition's runs).
        entries.sort_by_key(|e| e.base_offset);
        for e in &entries {
            if !cb(e) {
                break;
            }
        }
        Ok(())
    }

    /// Phase C recovery read: every entry part of this log — whole record
    /// ([`record::REC_ENTRY`]) or stub ([`record::REC_ENTRY_STUB`]) — with
    /// `from_seq <= seq < end_seq`, in file order (= non-decreasing `seq`),
    /// checksum-verified. A file whose `max_seq` is below `from_seq` is skipped
    /// unread (a bound for a sealed file, exact for the active one — so an idle
    /// queue costs nothing at boot), and so is every file created for a seq at
    /// or past `end_seq`; every other file is scanned. A damaged record in a
    /// SEALED file is corruption and is surfaced; in the active file
    /// ([`QLog::open`] already truncated its torn tail) a record that no longer
    /// verifies ends the walk — the reopen's torn-tail rule.
    pub fn entry_parts_between(&self, from_seq: u64, end_seq: u64) -> io::Result<Vec<EntryPart>> {
        let mut out: Vec<EntryPart> = Vec::new();
        for m in &self.files {
            if m.max_seq < from_seq {
                continue;
            }
            // Seqs never decrease in a queue log: a file created for a seq at or
            // past the end holds nothing below it, and neither does any later one.
            if m.first_seq >= end_seq {
                break;
            }
            let path = file_path(&self.dir, m.id);
            // Start at the file's last seq point at or below `from_seq` (every
            // record from `from_seq` on lies after it), else at its first byte.
            let point = self
                .seq_points
                .lock_unpoisoned()
                .start(m.id, from_seq)
                .filter(|(_, off)| *off >= FILE_HEADER_LEN && *off < m.bytes);
            let fill = !self.seq_points.lock_unpoisoned().has(m.id);
            let mut noted: Vec<(u64, u64)> = Vec::new();
            let mut first = true;
            let mut stale = false;
            let mut found: Vec<EntryPart> = Vec::new();
            let scan = scan_records_at(
                &path,
                point.map_or(FILE_HEADER_LEN, |(_, off)| off),
                m.bytes,
                |h, pos, bytes| {
                    if first {
                        first = false;
                        if point.is_some_and(|(seq, _)| seq != h.seq) {
                            stale = true;
                            return Ok(false);
                        }
                    }
                    if fill && noted.last().is_none_or(|(s, _)| *s != h.seq) {
                        noted.push((h.seq, pos));
                    }
                    // Nothing further in this file is below `end_seq`.
                    if h.seq >= end_seq {
                        return Ok(fill);
                    }
                    let kind = h.kind();
                    if !record::is_entry_kind(kind) || h.seq < from_seq {
                        return Ok(true);
                    }
                    let rr = record::decode(bytes).map_err(io::Error::from)?;
                    // `pid` carries `copies`; 0 (pre-Phase-C) reads as one.
                    let copies = u32::try_from(h.pid).unwrap_or(u32::MAX).max(1);
                    if kind == record::REC_ENTRY || kind == record::REC_ENTRY_ELIDED {
                        // An elided record gets its hash lists back from the
                        // message records this log holds, checked against the
                        // entry's own frame header (`entry_hashes`).
                        let entry = if kind == record::REC_ENTRY_ELIDED {
                            entry_hashes::restore(rr.payload, |pid, base, count| {
                                self.hashes_of(pid, base, count)
                            })
                            .map_err(|e| corrupt(&path, &format!("entry {}: {e}", h.seq)))?
                        } else {
                            rr.payload.to_vec()
                        };
                        found.push(EntryPart::Full(EntryRecord {
                            seq: h.seq,
                            now_us: h.created_at_us,
                            copies,
                            term: h.base_offset,
                            entry,
                        }));
                    } else {
                        let (digest, len) = record::stub_fields(rr.payload).ok_or_else(|| {
                            corrupt(
                                &path,
                                &format!("entry stub {} has a malformed payload", h.seq),
                            )
                        })?;
                        found.push(EntryPart::Stub(EntryStub {
                            seq: h.seq,
                            now_us: h.created_at_us,
                            copies,
                            term: h.base_offset,
                            digest,
                            len,
                        }));
                    }
                    Ok(true)
                },
            );
            let (_valid, torn) = scan?;
            let torn_at_point = point.is_some()
                && torn
                    .as_ref()
                    .is_some_and(|(at, _)| Some(*at) == point.map(|(_, off)| off));
            if stale || torn_at_point {
                // A point that does not hold: forget the file's points and
                // read it from its first byte.
                self.seq_points.lock_unpoisoned().forget_file(m.id);
                return self.entry_parts_between(from_seq, end_seq);
            }
            if fill && torn.is_none() {
                let mut points = self.seq_points.lock_unpoisoned();
                for (seq, pos) in noted {
                    points.note(m.id, seq, pos);
                }
            }
            out.extend(found);
            if let Some((at, why)) = torn {
                if m.sealed {
                    return Err(corrupt(
                        &path,
                        &format!("damaged record at byte {at} of a sealed file: {why}"),
                    ));
                }
                break; // the active file is the last one
            }
        }
        Ok(out)
    }

    /// The WHOLE entry records with `from_seq <= seq < end_seq` (stubs left
    /// out): [`QLog::entry_parts_between`] for a caller that wants the bytes.
    pub fn entry_records_between(
        &self,
        from_seq: u64,
        end_seq: u64,
    ) -> io::Result<Vec<EntryRecord>> {
        Ok(self
            .entry_parts_between(from_seq, end_seq)?
            .into_iter()
            .filter_map(|p| match p {
                EntryPart::Full(r) => Some(r),
                EntryPart::Stub(_) => None,
            })
            .collect())
    }

    /// [`QLog::entry_records_between`] with no upper bound.
    pub fn entry_records_from(&self, from_seq: u64) -> io::Result<Vec<EntryRecord>> {
        self.entry_records_between(from_seq, u64::MAX)
    }

    /// A Raft truncation: drop every record with `seq >= cut`, WHEREVER it is.
    ///
    /// Unlike the recovery cut ([`QLog::truncate_seq_from`]), a conflicting
    /// suffix a new leader overrules, or the tail above a received snapshot,
    /// may have been sealed behind a roll. Seqs never decrease in a queue log,
    /// so every file after the first one holding a record at or above `cut` is
    /// dropped whole, that file is cut at the record, its index is dropped (it
    /// becomes the active file), and the log is reopened from disk exactly as
    /// at boot. Returns the bytes dropped.
    pub fn truncate_seq_from_across(&mut self, cut: u64) -> io::Result<u64> {
        // The first sealed file holding a record at or above the cut.
        let mut hit: Option<(usize, u64)> = None;
        for i in 0..self.files.len() {
            let m = self.files[i];
            if !m.sealed || m.max_seq < cut {
                continue;
            }
            let path = file_path(&self.dir, m.id);
            let mut at: Option<u64> = None;
            let (_valid, torn) = scan_records(&path, m.bytes, |h, pos, _bytes| {
                if h.seq >= cut {
                    at.get_or_insert(pos);
                }
                Ok(())
            })?;
            if let Some((pos, why)) = torn {
                return Err(corrupt(
                    &path,
                    &format!("damaged record at byte {pos} of a sealed file: {why}"),
                ));
            }
            if let Some(at) = at {
                hit = Some((i, at));
                break;
            }
        }
        let Some((i, at)) = hit else {
            // Only the active file can hold the suffix: the ordinary cut.
            return self.truncate_seq_from(cut);
        };
        let mut dropped = 0u64;
        for m in &self.files[i + 1..] {
            dropped += m.bytes;
            self.sealed.remove(&m.id);
            self.cache.forget_file(m.id);
            self.seq_points.lock_unpoisoned().forget_file(m.id);
            remove_if_present(&file_path(&self.dir, m.id))?;
            remove_if_present(&qidx_path(&self.dir, m.id))?;
            remove_if_present(&qidx_tmp_path(&self.dir, m.id))?;
            hashside::remove(&self.dir, m.id)?;
        }
        let m = self.files[i];
        {
            let f = OpenOptions::new()
                .write(true)
                .open(file_path(&self.dir, m.id))?;
            f.set_len(at)?;
            fsync_file(&f, self.opts.fsync)?;
        }
        dropped += m.bytes.saturating_sub(at);
        self.sealed.remove(&m.id);
        self.cache.forget_file(m.id);
        self.seq_points.lock_unpoisoned().forget_file(m.id);
        remove_if_present(&qidx_path(&self.dir, m.id))?;
        remove_if_present(&qidx_tmp_path(&self.dir, m.id))?;
        hashside::remove(&self.dir, m.id)?;
        sync_dir(&self.dir)?;
        let root = self
            .dir
            .parent()
            .map(Path::to_path_buf)
            .ok_or_else(|| io::Error::other("a queue log directory has no parent"))?;
        let floor = self.floor.clone();
        // Close this file handle before the reopen takes its own, and take the
        // next file created ahead out of the directory the reopen reads.
        self.active = None;
        self.discard_precreated()?;
        let (mut fresh, _) = QLog::open(&root, self.queue_id, self.opts)?;
        fresh.set_recovery_floor(floor);
        *self = fresh;
        // The file that was cut may hold nothing now and still carry the seq
        // of the record it began with, above the cut.
        self.lower_empty_first_seq(cut)?;
        tracing::warn!(
            target: "rsm",
            queue = self.queue_id,
            cut,
            dropped_bytes = dropped,
            "rsm qlog: truncated a suffix across a sealed file",
        );
        Ok(dropped)
    }

    /// Phase C recovery: drop every record (message or entry) with `seq >= cut`
    /// — the unacknowledged tail of a group whose fsyncs did not all land, so
    /// its entries are incomplete across the queue logs (or leave a gap) and
    /// recovery stopped before them. Their seqs are reassigned to NEW entries
    /// from here on, so a stale record left behind would collide with them on
    /// the next replay: it must go, durably, before the writer starts.
    ///
    /// Only the ACTIVE file can hold such a tail: the tail's group was written
    /// into the then-active file (a roll precedes a group's write) and nothing
    /// after it rolled. A sealed file holding a record at or above `cut` means an
    /// incomplete group was sealed behind a later write — impossible unless an
    /// fsync lied or a log was tampered with — and is refused, never guessed.
    /// Seqs in a queue log never decrease, so the cut is a byte offset: the
    /// first record at or above `cut`; every record after it must be at or above
    /// `cut` too (refused otherwise). Returns the bytes dropped.
    pub fn truncate_seq_from(&mut self, cut: u64) -> io::Result<u64> {
        let dropped = self.cut_active_from(cut)?;
        self.lower_empty_first_seq(cut)?;
        Ok(dropped)
    }

    /// An active file that holds no record does not keep a first seq above
    /// `cut`: the seq a raft cut dropped the log back to
    /// ([`QLog::truncate_seq_from`]), or the seq of the record about to be
    /// written into it ([`QLog::prepare_write`]). A file is created FOR a seq
    /// (a roll, for the group about to be written; the idle pass, for the
    /// writer's next seq: [`QLog::seal_active`]), and a cut makes the log's
    /// next record carry a lower one, whether the cut came after the file was
    /// created or before it (the idle pass then still counted from the tail
    /// the cut removed). Left as it was, the header says the file holds
    /// nothing below a seq that its first record is below, and a search by
    /// seq skips the file ([`QLog::entry_parts_between`]): the entry is on
    /// disk and cannot be read, by this node when it restarts or for a
    /// follower that needs it. Durable before a record takes that seq.
    fn lower_empty_first_seq(&mut self, cut: u64) -> io::Result<()> {
        let Some(last) = self.files.last().copied() else {
            return Ok(());
        };
        if last.sealed || last.bytes > FILE_HEADER_LEN || last.first_seq <= cut {
            return Ok(());
        }
        {
            let f = OpenOptions::new()
                .write(true)
                .open(file_path(&self.dir, last.id))?;
            f.write_all_at(&cut.to_le_bytes(), 16)?;
            fsync_file(&f, self.opts.fsync)?;
        }
        self.files.last_mut().expect("active meta").first_seq = cut;
        // The file before it holds nothing at or above this one's first seq.
        let n = self.files.len();
        if n >= 2 && self.files[n - 2].sealed {
            let prev = &mut self.files[n - 2];
            prev.max_seq = prev.max_seq.min(cut.saturating_sub(1));
        }
        tracing::info!(
            target: "rsm",
            queue = self.queue_id,
            file = last.id,
            was = last.first_seq,
            now = cut,
            "rsm qlog: an empty file created for a later seq begins lower",
        );
        Ok(())
    }

    /// [`QLog::truncate_seq_from`]'s cut of the active file.
    fn cut_active_from(&mut self, cut: u64) -> io::Result<u64> {
        if self.files.iter().all(|m| m.max_seq < cut) {
            return Ok(0);
        }
        // Sealed files: `max_seq` may be the loose `next.first_seq - 1` bound, so
        // a file at or above the cut is checked record by record (rare: only
        // after a crash whose incomplete group rolled this queue's log).
        for i in 0..self.files.len() {
            let m = self.files[i];
            if !m.sealed || m.max_seq < cut {
                continue;
            }
            let path = file_path(&self.dir, m.id);
            let mut actual = 0u64;
            let (_valid, torn) = scan_records(&path, m.bytes, |h, _pos, _bytes| {
                actual = actual.max(h.seq);
                Ok(())
            })?;
            if let Some((at, why)) = torn {
                return Err(corrupt(
                    &path,
                    &format!("damaged record at byte {at} of a sealed file: {why}"),
                ));
            }
            if actual >= cut {
                return Err(corrupt(
                    &path,
                    &format!(
                        "a SEALED file holds a record at seq {actual} >= the recovery cut {cut}: \
                         an incomplete group was sealed behind a later write"
                    ),
                ));
            }
            self.files[i].max_seq = actual;
        }
        let Some(last) = self.files.last().copied() else {
            return Ok(0);
        };
        if last.sealed || last.max_seq < cut {
            return Ok(0);
        }
        let path = file_path(&self.dir, last.id);
        let mut keep: Vec<index::Record> = Vec::new();
        let mut kept_max = 0u64;
        let mut cut_at: Option<u64> = None;
        let mut out_of_order: Option<(u64, u64)> = None;
        scan_records(&path, last.bytes, |h, pos, _bytes| {
            if h.seq >= cut {
                cut_at.get_or_insert(pos);
            } else if cut_at.is_some() {
                out_of_order.get_or_insert((pos, h.seq));
            } else {
                kept_max = kept_max.max(h.seq);
                if !record::is_entry_kind(h.kind()) {
                    keep.push(index::Record::of_header(h, pos));
                }
            }
            Ok(())
        })?;
        if let Some((pos, seq)) = out_of_order {
            return Err(corrupt(
                &path,
                &format!(
                    "record at byte {pos} (seq {seq}) follows a record at or above the \
                     recovery cut {cut}: the log's seqs are not monotone"
                ),
            ));
        }
        let Some(at) = cut_at else {
            self.files.last_mut().expect("active meta").max_seq = kept_max;
            return Ok(0);
        };
        let dropped = last.bytes - at;
        {
            let f = OpenOptions::new().write(true).open(&path)?;
            f.set_len(at)?;
            // Durable BEFORE any new record reuses these seqs.
            fsync_file(&f, self.opts.fsync)?;
        }
        self.prealloc_end = at;
        self.seq_points.lock_unpoisoned().cut(last.id, at);
        if let Some(f) = self.active.as_mut() {
            f.seek(SeekFrom::Start(at))?;
        }
        self.active_index.open(last.id);
        {
            let meta = self.files.last_mut().expect("active meta");
            meta.bytes = at;
            meta.records = keep.len() as u64;
            meta.min_created_at_us = i64::MAX;
            meta.max_created_at_us = i64::MIN;
            meta.max_seq = kept_max;
            for r in &keep {
                meta.absorb(r.created_at_us);
            }
        }
        for r in keep {
            self.active_index.insert(r);
        }
        // Nothing dropped was ever read as committed in this process, but the
        // cache is keyed by position-free `(pid, base)`: drop it wholesale.
        self.cache.clear_hashes();
        tracing::warn!(
            target: "rsm",
            queue = self.queue_id,
            cut,
            dropped_bytes = dropped,
            "rsm qlog: dropped an unacknowledged tail at the recovery cut",
        );
        Ok(dropped)
    }

    /// The sealed files whose index the boot mapped without reading it
    /// ([`FileMeta::checked`]): `(id, index, length)`, for [`QLog::check_index`]
    /// to read with no lock on the log.
    pub(crate) fn unchecked_indexes(&self) -> Vec<(u64, Arc<index::View>, u64)> {
        self.files
            .iter()
            .filter(|m| m.sealed && !m.checked)
            .filter_map(|m| self.sealed.get(&m.id).map(|v| (m.id, v.clone(), m.bytes)))
            .collect()
    }

    /// Read the index of sealed file `id` of the log in `dir` — with NO lock
    /// on the log: the file is sealed and the index immutable — verify its
    /// record checksum and take the file's time range from it. A damaged index
    /// is rebuilt by scanning the `.qlog`, as [`QLog::open`] does with one it
    /// cannot open. [`QLog::index_checked`] records the result.
    pub(crate) fn check_index(
        dir: &Path,
        id: u64,
        view: &index::View,
        bytes: u64,
    ) -> io::Result<CheckedIndex> {
        let range = |recs: &mut dyn Iterator<Item = index::Record>| {
            recs.fold((i64::MAX, i64::MIN), |(lo, hi), r| {
                (lo.min(r.created_at_us), hi.max(r.created_at_us))
            })
        };
        if view.check_records().is_ok() {
            let (min, max) = range(&mut view.records());
            return Ok(CheckedIndex {
                id,
                bytes,
                min_created_at_us: min,
                max_created_at_us: max,
                rebuilt: None,
            });
        }
        let path = file_path(dir, id);
        tracing::error!(
            target: "rsm",
            file = %path.display(),
            "rsm qlog: a sealed file's index failed its checksum; it is rebuilt from the file",
        );
        let scan = scan_file(&path, bytes)?;
        if let Some((at, why)) = scan.torn {
            return Err(corrupt(
                &path,
                &format!("damaged record at byte {at} of a sealed file: {why}"),
            ));
        }
        let mut records = scan.records;
        index::sort_records(&mut records);
        write_qidx(dir, id, bytes, &records)?;
        let (min, max) = range(&mut records.iter().copied());
        let rebuilt = index::View::open(&qidx_path(dir, id), Some(bytes))?;
        Ok(CheckedIndex {
            id,
            bytes,
            min_created_at_us: min,
            max_created_at_us: max,
            rebuilt: Some(Arc::new(rebuilt)),
        })
    }

    /// [`QLog::check_index`] every index the open mapped without reading,
    /// here and now, under this caller's lock: what the background check
    /// does for a node, for a caller that needs retention at once (tests).
    pub(crate) fn check_all_indexes(&mut self) -> io::Result<usize> {
        let todo = self.unchecked_indexes();
        let n = todo.len();
        for (id, view, bytes) in todo {
            let checked = Self::check_index(&self.dir, id, &view, bytes)?;
            self.index_checked(checked);
        }
        Ok(n)
    }

    /// Record what [`QLog::check_index`] found: the file is checked, with its
    /// time range (and its rebuilt index), if it is still here as it was read
    /// — a file retention rewrote meanwhile has a new index of its own.
    pub(crate) fn index_checked(&mut self, c: CheckedIndex) {
        let Some(meta) = self
            .files
            .iter_mut()
            .find(|m| m.id == c.id && m.sealed && m.bytes == c.bytes)
        else {
            return;
        };
        meta.min_created_at_us = c.min_created_at_us;
        meta.max_created_at_us = c.max_created_at_us;
        meta.checked = true;
        if let Some(view) = c.rebuilt {
            self.sealed.insert(c.id, view);
        }
    }

    /// The files of this log that may hold records with `seq` in
    /// `(after, upto]`: `(id, path, bytes, first_seq, max_seq)`, for
    /// [`seq_run`] to read with no lock on the log (a DELTA snapshot,
    /// [`SeqRun`]). `max_seq` is an upper bound for a sealed file found at
    /// open, so a file may come back that holds none.
    pub(crate) fn seq_candidates(
        &self,
        after: u64,
        upto: u64,
    ) -> Vec<(u64, PathBuf, u64, u64, u64)> {
        self.files
            .iter()
            .filter(|m| m.bytes > FILE_HEADER_LEN && m.max_seq > after && m.first_seq <= upto)
            .map(|m| {
                (
                    m.id,
                    file_path(&self.dir, m.id),
                    m.bytes,
                    m.first_seq,
                    m.max_seq,
                )
            })
            .collect()
    }

    /// Append records exactly as another node stored them — the runs of a
    /// DELTA snapshot ([`SeqRun`]): each verified, written byte for byte (a
    /// zstd payload stays compressed, an entry record keeps its layout), and
    /// indexed like a record this log wrote. Records of one `seq` go into one
    /// file, as the writer's groups do. `bytes` holds whole records in
    /// non-decreasing `seq` order, none below this log's tail. Synced before it
    /// returns; answers how many records.
    pub fn append_raw(&mut self, bytes: &[u8]) -> io::Result<u64> {
        /// One write: at most this much, a `seq`'s records never split.
        const GROUP_MAX: usize = 4 << 20;
        let bad = |what: String| io::Error::new(io::ErrorKind::InvalidData, what);
        let mut tail = self.durable_tail();
        let mut pos = 0usize;
        let mut n = 0u64;
        while pos < bytes.len() {
            let start = pos;
            let mut recs: Vec<(record::Header, usize)> = Vec::new();
            while pos < bytes.len() {
                let rest = &bytes[pos..];
                let head = rest
                    .get(..record::FIXED_PREFIX)
                    .ok_or_else(|| bad(format!("a record cut short at byte {pos}")))?;
                let h = record::parse_header(head).map_err(io::Error::from)?;
                let len = h.record_len();
                let frame = rest
                    .get(..len)
                    .ok_or_else(|| bad(format!("a record cut short at byte {pos}")))?;
                record::verify(frame, &h).map_err(io::Error::from)?;
                if h.seq < tail {
                    return Err(bad(format!(
                        "a record with seq {} below the log's tail {tail}",
                        h.seq
                    )));
                }
                let new_seq = recs.last().is_none_or(|(p, _)| p.seq != h.seq);
                if new_seq && !recs.is_empty() && pos - start >= GROUP_MAX {
                    break;
                }
                tail = h.seq;
                recs.push((h, pos - start));
                pos += len;
            }
            let (file_id, base) = self.prepare_write(recs[0].0.seq)?;
            let buf = bytes[start..pos].to_vec();
            let mut locs = Vec::with_capacity(recs.len());
            let mut new_recs = Vec::with_capacity(recs.len());
            let mut seq_starts: Vec<(u64, u64)> = Vec::new();
            let mut max_seq = 0u64;
            for (h, at) in &recs {
                let offset = base + *at as u64;
                max_seq = max_seq.max(h.seq);
                if seq_starts.last().is_none_or(|(s, _)| *s != h.seq) {
                    seq_starts.push((h.seq, offset));
                }
                if !record::is_entry_kind(h.kind()) {
                    new_recs.push(index::Record::of_header(h, offset));
                }
                locs.push(Loc { file_id, offset });
            }
            self.active
                .as_ref()
                .expect("active file")
                .write_all_at(&buf, base)?;
            n += recs.len() as u64;
            self.publish_write(
                base,
                EncodedGroup {
                    buf,
                    locs,
                    new_recs,
                    max_seq,
                    seq_starts,
                },
            )?;
        }
        self.sync()?;
        Ok(n)
    }

    /// Retention: unlink WHOLE files the predicate marks dead. Only
    /// SEALED files are candidates — the active file is never unlinked. Returns
    /// how many were dropped.
    ///
    /// Phase C: the queue logs are the ONLY write-ahead log, so a file that
    /// holds any record (message or entry) with `seq` above the recovery floor
    /// ([`QLog::set_recovery_floor`], the store's durable index) is never a
    /// candidate, whatever the predicate says — recovery replays from there.
    ///
    pub fn unlink_dead_files(&mut self, is_dead: impl Fn(&FileMeta) -> bool) -> io::Result<usize> {
        let (n, paths) = self.take_dead_files(is_dead);
        if n == 0 {
            return Ok(0);
        }
        for p in &paths {
            remove_if_present(p)?;
        }
        sync_dir(&self.dir)?;
        Ok(n)
    }

    /// Drop the sealed files `is_dead` names from the log (memory only) and
    /// return how many, and the paths to unlink: the caller removes them,
    /// under the lock ([`QLog::unlink_dead_files`]) or after it
    /// ([`QLog::reclaim_apply`]).
    fn take_dead_files(&mut self, is_dead: impl Fn(&FileMeta) -> bool) -> (usize, Vec<PathBuf>) {
        let active_id = self.active_index.file_id();
        let floor = self.floor.load(Ordering::Acquire);
        let victims: Vec<u64> = self
            .files
            .iter()
            .filter(|m| {
                m.sealed && m.checked && Some(m.id) != active_id && m.max_seq <= floor && is_dead(m)
            })
            .map(|m| m.id)
            .collect();
        if victims.is_empty() {
            return (0, Vec::new());
        }
        let mut paths = Vec::with_capacity(victims.len() * 3);
        for id in &victims {
            self.sealed.remove(id);
            // P3.2: drop the cached read fd (an in-flight read keeps its own
            // `Arc<File>`, so the unlinked inode stays readable until it ends).
            self.cache.forget_file(*id);
            self.seq_points.lock_unpoisoned().forget_file(*id);
            // Out of the log's names now (a rename: no data moves), unlinked
            // later: a reopen in between must not read the file back.
            for path in [
                file_path(&self.dir, *id),
                qidx_path(&self.dir, *id),
                hashside::path(&self.dir, *id),
            ] {
                let dead = dead_path(&path);
                match std::fs::rename(&path, &dead) {
                    Ok(()) => paths.push(dead),
                    Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                    Err(_) => paths.push(path),
                }
            }
            paths.push(qidx_tmp_path(&self.dir, *id));
        }
        // P3.3: the dropped records' hash blocks are unreachable (no index entry
        // names them); retention is rare, so free them all rather than track
        // which file each block came from.
        self.cache.clear_hashes();
        self.files.retain(|m| !victims.contains(&m.id));
        tracing::debug!(
            target: "rsm",
            queue = self.queue_id,
            dropped = victims.len(),
            "rsm qlog dead files unlinked",
        );
        (victims.len(), paths)
    }

    /// Unlink what [`QLog::reclaim_apply`] dropped, and make it durable: run
    /// with no lock on the log.
    pub(crate) fn remove_reclaimed(dir: &Path, doomed: &[PathBuf], sync: bool) -> io::Result<()> {
        for p in doomed {
            remove_if_present(p)?;
        }
        if sync || !doomed.is_empty() {
            // The queue's directory may be gone already (an idle queue's
            // whole log removed in the meantime): nothing left to sync.
            match sync_dir(dir) {
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                other => other?,
            }
        }
        Ok(())
    }

    /// Reclaim sealed files below their partitions' `txns_start` watermarks.
    /// Fully-dead files are unlinked; partially-live files are rewritten
    /// atomically with only their live message records. Entry records are safe
    /// to omit once the whole file is at or below the recovery floor: the
    /// durable store already covers those entries.
    ///
    /// The txns watermark, rather than
    /// `log_start`, is the safe boundary for a queue log: each record carries
    /// both the payload and the hash list used by dedup/ack-by-hash, and the
    /// latter deliberately outlives payload retention (D10).
    ///
    /// A pid absent from `txns_starts` has already been removed from committed
    /// state, so its records are dead. The recovery-floor guard excludes every
    /// file recovery may still need, and the active file is never rewritten.
    /// Thus a stale maintenance read can only retain bytes longer; it cannot
    /// remove bytes that committed state still names.
    pub fn unlink_below_txns(
        &mut self,
        txns_starts: &std::collections::HashMap<u64, u64>,
    ) -> io::Result<usize> {
        Ok(self
            .unlink_below_txns_bounded(txns_starts, usize::MAX)?
            .changed)
    }

    /// One bounded local-GC step. At most `max_files` immutable indexes are
    /// examined, and an unchanged file/watermark pair is never examined twice.
    /// The cursor rotates so a hot mixed file cannot starve newer files when
    /// watermarks advance on every retention tick.
    pub(crate) fn unlink_below_txns_bounded(
        &mut self,
        txns_starts: &std::collections::HashMap<u64, u64>,
        max_files: usize,
    ) -> io::Result<ReclaimProgress> {
        self.reclaim_step(txns_starts, max_files, true)
    }

    /// [`QLog::unlink_below_txns_bounded`], with copy-forward allowed or not: a
    /// file that would need a rewrite while `allow_compact` is false is left
    /// for a later pass (and not marked examined).
    pub(crate) fn reclaim_step(
        &mut self,
        txns_starts: &std::collections::HashMap<u64, u64>,
        max_files: usize,
        allow_compact: bool,
    ) -> io::Result<ReclaimProgress> {
        let mut allow_compact = allow_compact;
        if self.reclaim_txns_starts != *txns_starts {
            self.reclaim_txns_starts = txns_starts.clone();
            self.reclaim_generation = self.reclaim_generation.wrapping_add(1).max(1);
        }
        let generation = self.reclaim_generation;
        let floor = self.floor.load(Ordering::Acquire);
        let active = self.active_index.file_id();
        let mut candidates: Vec<u64> = self
            .files
            .iter()
            .filter(|meta| {
                meta.sealed && meta.checked && Some(meta.id) != active && meta.max_seq <= floor
            })
            .filter(|meta| self.reclaim_checked.get(&meta.id).copied() != Some(generation))
            .map(|meta| meta.id)
            .collect();
        let split = candidates.partition_point(|id| *id < self.reclaim_cursor);
        candidates.rotate_left(split);
        let limit = max_files.max(1).min(candidates.len());
        let more = candidates.len() > limit;
        let selected: Vec<u64> = candidates.into_iter().take(limit).collect();
        let mut out = ReclaimProgress {
            more,
            ..ReclaimProgress::default()
        };

        for id in selected {
            out.examined += 1;
            self.reclaim_cursor = id.wrapping_add(1).max(FIRST_FILE_ID);
            let (live, dead_messages, live_bytes, dead_bytes) = {
                let Some(view) = self.sealed.get(&id) else {
                    continue;
                };
                let mut live = 0usize;
                let mut dead_messages = 0usize;
                let (mut live_bytes, mut dead_bytes) = (0u64, 0u64);
                for record in view.records() {
                    // Entry records have count=0. They are cheap recovery
                    // metadata, not a reason to rewrite a 64 MiB file whose
                    // messages are all live. They disappear when a genuinely
                    // dead message causes compaction or the whole file dies.
                    if record.count == 0 {
                        continue;
                    }
                    if record_is_dead(&record, txns_starts) {
                        dead_messages += 1;
                        dead_bytes += u64::from(record.len);
                    } else {
                        live += 1;
                        live_bytes += u64::from(record.len);
                    }
                }
                (live, dead_messages, live_bytes, dead_bytes)
            };

            // A mixed file is rewritten only once enough of it is dead
            // (`compact_min_dead_pct`, 0 = the first dead message): a file
            // shared by queues with different retention would otherwise be
            // copied forward again on every pass a watermark moves.
            let worth_rewriting = dead_messages > 0
                && dead_bytes.saturating_mul(100)
                    >= u64::from(self.compact_min_dead_pct)
                        .saturating_mul(live_bytes.saturating_add(dead_bytes));
            if live == 0 {
                out.changed += self.unlink_dead_files(|meta| meta.id == id)?;
            } else if worth_rewriting {
                if !allow_compact {
                    // Over this pass's rewrite budget: look again next pass.
                    out.more = true;
                    continue;
                }
                self.compact_file_below_txns(id, txns_starts)?;
                out.changed += 1;
                out.compacted += 1;
                allow_compact = false;
            }
            if self.files.iter().any(|meta| meta.id == id) {
                self.reclaim_checked.insert(id, generation);
            } else {
                self.reclaim_checked.remove(&id);
            }
        }
        let live_ids: std::collections::BTreeSet<u64> =
            self.files.iter().map(|meta| meta.id).collect();
        self.reclaim_checked.retain(|id, _| live_ids.contains(id));
        Ok(out)
    }

    /// The files per-file retention may judge ([`ReclaimCandidates`]): a copy
    /// of the metadata, so the judging runs with no lock on this log.
    pub(crate) fn reclaim_candidates(&self) -> ReclaimCandidates {
        let floor = self.floor.load(Ordering::Acquire);
        let active = self.active_index.file_id();
        ReclaimCandidates {
            dir: self.dir.clone(),
            eligible: self
                .files
                .iter()
                .filter(|m| m.sealed && m.checked && Some(m.id) != active && m.max_seq <= floor)
                .map(|m| (m.id, m.bytes))
                .collect(),
            all_ids: self.files.iter().map(|m| m.id).collect(),
            compact_pct: self.compact_min_dead_pct,
            fsync: self.opts.fsync,
        }
    }

    /// Carry out, under the write lock, what per-file retention decided and
    /// prepared off it: drop the wholly dead files in `dead` from the log, and
    /// publish `rewrite` (a copy-forward [`copy_forward`] made off the lock)
    /// if its file is still the one it was judged at (sealed, not active, at
    /// or below the recovery floor, the same length) — a stale decision
    /// changes nothing. Only memory, the rewrite's index and one rename happen
    /// here: the paths to unlink come back (`doomed`, with whether a
    /// directory sync is owed) for the caller to remove AFTER it releases the
    /// lock. A crash before they are gone leaves dead files an open reads and
    /// the next pass unlinks again.
    pub(crate) fn reclaim_apply(
        &mut self,
        dead: &[u64],
        rewrite: Option<Rewritten>,
    ) -> io::Result<(ReclaimProgress, Vec<PathBuf>, bool)> {
        let mut out = ReclaimProgress::default();
        let mut doomed = Vec::new();
        let mut sync = false;
        if !dead.is_empty() {
            let (n, paths) = self.take_dead_files(|meta| dead.contains(&meta.id));
            out.changed += n;
            doomed.extend(paths);
            sync |= n > 0;
        }
        if let Some(rw) = rewrite {
            let active = self.active_index.file_id();
            let floor = self.floor.load(Ordering::Acquire);
            let unchanged = self.files.iter().any(|m| {
                m.id == rw.id
                    && m.sealed
                    && Some(m.id) != active
                    && m.max_seq <= floor
                    && m.bytes == rw.judged_bytes
            });
            // Its private file may be gone: a live truncation reopened the
            // log while the copy ran (an open discards every rewrite file).
            if unchanged && rw.tmp.exists() {
                let id = rw.id;
                let tmp = rw.tmp.clone();
                match self.publish_rewrite(rw) {
                    Ok(()) => {
                        self.reclaim_checked.remove(&id);
                        out.changed += 1;
                        out.compacted += 1;
                        sync = true;
                    }
                    Err(e) => {
                        // The old file stands (a published index without its
                        // rename is a length mismatch the next open rebuilds);
                        // the dropped files are still unlinked.
                        tracing::warn!(
                            target: "rsm",
                            queue = self.queue_id,
                            file = id,
                            error = %e,
                            "rsm qlog retention could not publish a rewrite"
                        );
                        doomed.push(tmp);
                        sync = true;
                    }
                }
            } else {
                doomed.push(rw.tmp);
            }
        }
        let live_ids: std::collections::BTreeSet<u64> =
            self.files.iter().map(|meta| meta.id).collect();
        self.reclaim_checked.retain(|id, _| live_ids.contains(id));
        Ok((out, doomed, sync))
    }

    /// Publish a copy-forward prepared off the lock: its index first (while
    /// the lock is held, readers still use the old mmap; a crash here leaves a
    /// length mismatch and open rebuilds the old file's index), then the
    /// rename, then memory. The directory sync that makes the rename durable
    /// is the caller's, after the lock.
    fn publish_rewrite(&mut self, rw: Rewritten) -> io::Result<()> {
        let Rewritten {
            id,
            tmp,
            at,
            records,
            ..
        } = rw;
        let src = file_path(&self.dir, id);
        hashside::remove(&self.dir, id)?;
        write_qidx(&self.dir, id, at, &records)?;
        let view = index::View::open(&qidx_path(&self.dir, id), Some(at))?;
        crate::rsm::faults::hit("compaction.copied");
        std::fs::rename(&tmp, &src)?;
        hashside_push(&self.hashside_todo, id);
        self.cache.forget_file(id);
        self.cache.clear_hashes();
        self.seq_points.lock_unpoisoned().forget_file(id);
        self.sealed.insert(id, Arc::new(view));
        if let Some(meta) = self.files.iter_mut().find(|meta| meta.id == id) {
            meta.bytes = at;
            meta.records = records.len() as u64;
            meta.min_created_at_us = i64::MAX;
            meta.max_created_at_us = i64::MIN;
            for record in &records {
                meta.absorb(record.created_at_us);
            }
        }
        crate::rsm::faults::hit("compaction.loc_committed");
        tracing::debug!(
            target: "rsm",
            queue = self.queue_id,
            file = id,
            bytes = at,
            records = records.len(),
            "rsm qlog sealed file compacted",
        );
        Ok(())
    }

    /// Crash-safe copy-forward compaction of one sealed, durable file. The
    /// qlog replacement and its index are atomic renames. If a crash lands
    /// between them, open detects the length mismatch and rebuilds the index by
    /// scanning the checksum-protected qlog.
    fn compact_file_below_txns(
        &mut self,
        id: u64,
        txns_starts: &std::collections::HashMap<u64, u64>,
    ) -> io::Result<()> {
        let src = file_path(&self.dir, id);
        let tmp = compact_path(&self.dir, id);
        remove_if_present(&tmp)?;

        let mut header = [0u8; FILE_HEADER_LEN as usize];
        File::open(&src)?.read_exact(&mut header)?;
        let mut out = OpenOptions::new()
            .create_new(true)
            .write(true)
            .read(true)
            .open(&tmp)?;
        out.write_all(&header)?;
        let mut at = FILE_HEADER_LEN;
        let mut records = Vec::new();
        let upto = std::fs::metadata(&src)?.len();
        let (_valid, torn) = scan_records(&src, upto, |header, _old_at, bytes| {
            if !record::is_entry_kind(header.kind()) {
                let idx = index::Record::of_header(header, at);
                if !record_is_dead(&idx, txns_starts) {
                    out.write_all(bytes)?;
                    records.push(idx);
                    at = at.saturating_add(bytes.len() as u64);
                }
            }
            Ok(())
        })?;
        if let Some((pos, why)) = torn {
            return Err(corrupt(
                &src,
                &format!("damaged record at byte {pos} of compacted sealed file: {why}"),
            ));
        }
        fsync_file(&out, self.opts.fsync)?;
        drop(out);

        index::sort_records(&mut records);
        // Publish the new index first. While this method owns the queue's write
        // lock, readers still use the old mmap. A crash here leaves a length
        // mismatch and open rebuilds the old file's index.
        hashside::remove(&self.dir, id)?;
        write_qidx(&self.dir, id, at, &records)?;
        let view = index::View::open(&qidx_path(&self.dir, id), Some(at))?;
        crate::rsm::faults::hit("compaction.copied");
        std::fs::rename(&tmp, &src)?;
        hashside_push(&self.hashside_todo, id);

        self.cache.forget_file(id);
        self.cache.clear_hashes();
        self.seq_points.lock_unpoisoned().forget_file(id);
        self.sealed.insert(id, Arc::new(view));
        if let Some(meta) = self.files.iter_mut().find(|meta| meta.id == id) {
            meta.bytes = at;
            meta.records = records.len() as u64;
            meta.min_created_at_us = i64::MAX;
            meta.max_created_at_us = i64::MIN;
            for record in &records {
                meta.absorb(record.created_at_us);
            }
        }
        crate::rsm::faults::hit("compaction.loc_committed");
        sync_dir(&self.dir)?;
        tracing::debug!(
            target: "rsm",
            queue = self.queue_id,
            file = id,
            bytes = at,
            records = records.len(),
            "rsm qlog sealed file compacted",
        );
        Ok(())
    }
}

fn record_is_dead(
    record: &index::Record,
    txns_starts: &std::collections::HashMap<u64, u64>,
) -> bool {
    txns_starts
        .get(&record.pid)
        .is_none_or(|start| record.end <= *start)
}

impl FileMeta {
    fn empty(id: u64, first_seq: u64) -> FileMeta {
        FileMeta {
            id,
            first_seq,
            bytes: FILE_HEADER_LEN,
            records: 0,
            sealed: false,
            min_created_at_us: i64::MAX,
            max_created_at_us: i64::MIN,
            max_seq: 0,
            checked: true,
        }
    }

    fn absorb(&mut self, created_at_us: i64) {
        self.min_created_at_us = self.min_created_at_us.min(created_at_us);
        self.max_created_at_us = self.max_created_at_us.max(created_at_us);
    }
}

fn scan_entry(file_id: u64, r: &index::Record) -> ScanEntry {
    ScanEntry {
        pid: r.pid,
        base_offset: r.base_offset,
        end: r.end,
        count: r.count,
        created_at_us: r.created_at_us,
        file_id,
        offset: r.offset,
        len: r.len,
    }
}

/// The owned form of a verified record. THE decode point for message payloads:
/// a [`record::FLAG_PAYLOAD_ZSTD`] payload is decompressed here, so every
/// reader sees the raw frames.
fn owned_from(rr: &record::RecordRef<'_>) -> io::Result<OwnedRecord> {
    let payload = if rr.header.payload_zstd() {
        codec::decompress(rr.payload)?
    } else {
        rr.payload.to_vec()
    };
    Ok(OwnedRecord {
        seq: rr.header.seq,
        pid: rr.header.pid,
        base_offset: rr.header.base_offset,
        count: rr.header.count,
        created_at_us: rr.header.created_at_us,
        txn: rr.txn.map(|t| OwnedTxn {
            gtid: t.gtid,
            participants: t.participants(),
        }),
        hashes: rr.hashes.to_vec(),
        payload,
    })
}

/// Band frames in the [`CommittedFrame`] shape (hash blocks copied out of the
/// cache's `Arc`; a shape-only frame's block is empty and copies nothing).
fn committed_of(frames: Vec<BandFrame>) -> Vec<CommittedFrame> {
    frames
        .into_iter()
        .map(|f| CommittedFrame {
            base_offset: f.base_offset,
            end: f.end,
            created_at_us: f.created_at_us,
            hashes: f.hashes.to_vec(),
        })
        .collect()
}

/// Sort and coalesce overlapping / adjacent inclusive bands (the front's
/// generation bands overlap where a generation boundary fell mid-append), so the
/// overlap walk visits each record once per coalesced band. Empty bands
/// (`lo > hi`, a generation with no insert) are dropped.
fn merge_bands(bands: &[(u64, u64)]) -> Vec<(u64, u64)> {
    let mut v: Vec<(u64, u64)> = bands.iter().copied().filter(|(lo, hi)| lo <= hi).collect();
    v.sort_unstable();
    let mut out: Vec<(u64, u64)> = Vec::with_capacity(v.len());
    for (lo, hi) in v {
        match out.last_mut() {
            Some(last) if lo <= last.1.saturating_add(1) => last.1 = last.1.max(hi),
            _ => out.push((lo, hi)),
        }
    }
    out
}

/// The whole record at a located position in an open file, checksum-verified,
/// with the `len`-match guard (a position one byte too long would
/// checksum-verify and leak the head of the next record — the raft class's
/// `LenMismatch` guard).
fn read_located_in(f: &File, dir: &Path, loc: &Located) -> io::Result<OwnedRecord> {
    if (loc.len as usize) < record::FIXED_PREFIX {
        return Err(corrupt(
            &file_path(dir, loc.file_id),
            "located len is shorter than a record header",
        ));
    }
    let mut buf = vec![0u8; loc.len as usize];
    f.read_exact_at(&mut buf, loc.offset)?;
    let rr = record::decode(&buf).map_err(io::Error::from)?;
    if rr.header.record_len() != loc.len as usize {
        return Err(corrupt(
            &file_path(dir, loc.file_id),
            &format!(
                "located len {} != record len {}",
                loc.len,
                rr.header.record_len()
            ),
        ));
    }
    owned_from(&rr)
}

/// How many steps (a file, or a directory run of files) a forward walk's
/// lookup takes from its hint before the search from the newest file takes
/// over ([`QLog::locate_forward`]).
const FORWARD_STEPS: usize = 4;

/// One record of a walk planned under the log's lock ([`QLog::walk_plan`]).
pub(crate) struct WalkStep {
    file: Arc<File>,
    file_id: u64,
    pub(crate) rec: index::Record,
}

/// Resolution of one planned `claim_frames` step ([`QLog::claim_plan`]).
pub(crate) enum ClaimHashes {
    Empty,
    Hit(Arc<[u8]>),
    Miss(u64, Option<Arc<File>>),
}

/// One record of a `claim_frames` walk planned under the log's read lock so
/// cache misses read from disk with the lock released.
pub(crate) struct ClaimStep {
    pub(crate) rec: index::Record,
    pub(crate) hashes: ClaimHashes,
}

/// One record's read planned under the log's lock ([`QLog::plan_read`]).
pub(crate) struct ReadStep {
    file: Arc<File>,
    /// For the directory in a read error's message.
    cache: Arc<ReadCache>,
    loc: Located,
}

impl ReadStep {
    /// The whole record, checksum-verified, read with no lock held.
    pub(crate) fn read(&self) -> io::Result<OwnedRecord> {
        read_located_in(&self.file, &self.cache.dir, &self.loc)
    }

    /// Read this record's first byte and nothing else. How long that takes
    /// tells a caller whether the record is in the page cache (microseconds)
    /// or waits for the disk ([`set::QLogReader::read_owned_ahead`] times
    /// it). The byte itself is not looked at: [`ReadStep::read`] reads the
    /// record and reports what is wrong with it.
    pub(crate) fn peek(&self) -> io::Result<()> {
        let mut first = [0u8; 1];
        self.file.read_exact_at(&mut first, self.loc.offset)
    }
}

impl WalkStep {
    /// Have the kernel start reading this step's whole record
    /// ([`fadvise_willneed`]): its ids for the walk, its payload for the pop
    /// that renders it next.
    pub(crate) fn will_need(&self) {
        fadvise_willneed(&self.file, self.rec.offset, u64::from(self.rec.len));
    }
}

/// Advise the kernel to prefetch a missed `claim_frames` record (hashes +
/// payload for the upcoming pop render).
pub(crate) fn fadvise_claim_step(file: &File, rec: &index::Record) {
    fadvise_willneed(file, rec.offset, u64::from(rec.len));
}

/// Read the hash block of a missed `claim_frames` step with no log lock held.
pub(crate) fn read_claim_miss(
    cache: &ReadCache,
    file_id: u64,
    file: &File,
    rec: &index::Record,
    scratch: &mut Vec<u8>,
) -> io::Result<Arc<[u8]>> {
    pread_hashes(file, &cache.dir, file_id, rec, scratch)
}

/// The hash block of a planned walk step, read with no lock held.
pub(crate) fn read_walk_hashes(
    dir: &Path,
    step: &WalkStep,
    scratch: &mut Vec<u8>,
) -> io::Result<Vec<u8>> {
    if step.rec.count == 0 {
        return Ok(Vec::new());
    }
    Ok(pread_hashes(&step.file, dir, step.file_id, &step.rec, scratch)?.to_vec())
}

/// PLAN_RAFT_DRAIN_FIX P3.2: the hash block of one located record from ONLY its
/// header + hash block — one `pread` of [`record::hashes_prefix_len`] bytes, the
/// payload is never read. The record checksum covers the payload and so cannot
/// be checked here; instead the header is cross-checked against the index entry
/// that located it (`len`, `pid`, `base_offset`, `count`, `created_at`) — the
/// position guard the full read's `len`-match gives. The records this serves
/// are committed: fsync'd, and either scanned + verified at open or written by
/// this process. A txn-envelope record (Phase B) falls back to the full,
/// checksum-verified read.
fn pread_hashes(
    f: &File,
    dir: &Path,
    file_id: u64,
    rec: &index::Record,
    scratch: &mut Vec<u8>,
) -> io::Result<Arc<[u8]>> {
    let want = hashes_prefix_of(dir, file_id, rec)?;
    scratch.clear();
    scratch.resize(want, 0);
    f.read_exact_at(&mut scratch[..], rec.offset)?;
    match checked_prefix_hashes(dir, file_id, rec, &scratch[..])? {
        Some(hashes) => Ok(Arc::from(hashes)),
        None => Ok(Arc::from(read_whole_hashes(f, dir, file_id, rec)?)),
    }
}

/// How many leading bytes of `rec` hold its header and hash block, refused
/// when the index says the record is shorter than that.
fn hashes_prefix_of(dir: &Path, file_id: u64, rec: &index::Record) -> io::Result<usize> {
    let want = record::hashes_prefix_len(rec.count);
    if (rec.len as usize) < want {
        return Err(corrupt(
            &file_path(dir, file_id),
            "located len is shorter than its header + hashes",
        ));
    }
    Ok(want)
}

/// The hash block in `prefix` (the record's leading [`hashes_prefix_of`]
/// bytes), its header cross-checked against the index entry that located it.
/// `None`: a txn-envelope record, read whole by [`read_whole_hashes`].
fn checked_prefix_hashes<'a>(
    dir: &Path,
    file_id: u64,
    rec: &index::Record,
    prefix: &'a [u8],
) -> io::Result<Option<&'a [u8]>> {
    match record::hashes_from_prefix(prefix).map_err(io::Error::from)? {
        Some((h, hashes)) => {
            if h.record_len() != rec.len as usize
                || h.pid != rec.pid
                || h.base_offset != rec.base_offset
                || h.count != rec.count
                || h.created_at_us != rec.created_at_us
            {
                return Err(corrupt(
                    &file_path(dir, file_id),
                    &format!(
                        "record header at byte {} disagrees with its index entry",
                        rec.offset
                    ),
                ));
            }
            Ok(Some(hashes))
        }
        None => Ok(None),
    }
}

/// The hash block of a txn-envelope record: the full, checksum-verified read.
fn read_whole_hashes(
    f: &File,
    dir: &Path,
    file_id: u64,
    rec: &index::Record,
) -> io::Result<Vec<u8>> {
    let loc = Located {
        file_id,
        offset: rec.offset,
        len: rec.len,
        count: rec.count,
    };
    Ok(read_located_in(f, dir, &loc)?.hashes)
}

/// Records closer than this share one read in [`FileReads::read`]: on a
/// network disk a read through the hole costs less than another request.
const REFILL_READ_GAP: u64 = 256 << 10;

/// The longest single read of [`FileReads::read`] (a record longer than this
/// is still read whole, alone).
const REFILL_READ_MAX: u64 = 8 << 20;

/// Spans per piece of [`QLog::refill_reads`]: each piece walks every file once.
const REFILL_PIECE: usize = 1 << 18;

/// Threads of the boot's CPU-bound steps: the boot serves nobody yet.
fn boot_threads() -> usize {
    std::thread::available_parallelism()
        .map_or(1, std::num::NonZeroUsize::get)
        .min(16)
}

/// `f(0..n)` on [`boot_threads`] threads, the answers in order. A panic in one
/// is this call's.
pub(crate) fn in_parallel<T: Send>(n: usize, f: impl Fn(usize) -> T + Sync) -> Vec<T> {
    let threads = boot_threads().min(n);
    if threads <= 1 {
        return (0..n).map(f).collect();
    }
    let next = std::sync::atomic::AtomicUsize::new(0);
    let mut out: Vec<(usize, T)> = std::thread::scope(|s| {
        let workers: Vec<_> = (0..threads)
            .map(|_| {
                s.spawn(|| {
                    let mut mine = Vec::new();
                    loop {
                        let i = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        if i >= n {
                            return mine;
                        }
                        mine.push((i, f(i)));
                    }
                })
            })
            .collect();
        workers
            .into_iter()
            .flat_map(|w| w.join().unwrap_or_else(|p| std::panic::resume_unwind(p)))
            .collect()
    });
    out.sort_unstable_by_key(|(i, _)| *i);
    out.into_iter().map(|(_, t)| t).collect()
}

/// One `.qlog` file's share of the boot refill ([`QLog::refill_reads`]): the
/// committed records whose hash blocks it needs, ascending by byte offset.
pub(crate) struct FileReads {
    dir: PathBuf,
    file_id: u64,
    records: Vec<index::Record>,
    /// The file's length when it is sealed: a hash sidecar ([`hashside`])
    /// naming that length answers in its place. `None` for the active file.
    sealed_bytes: Option<u64>,
    /// Where a sealed file the refill had to read itself is queued for a
    /// sidecar, so the next boot reads that instead.
    hashside_todo: Option<HashsideTodo>,
}

/// What [`FileReads::read`] answered.
pub(crate) struct FileRead {
    /// Every record's hash block, as `(pid, frame)` in file order.
    pub(crate) frames: Vec<(u64, CommittedFrame)>,
    /// Bytes read: the sidecar's, or the file's.
    pub(crate) bytes: u64,
    /// Whether the hash sidecar answered.
    pub(crate) sidecar: bool,
}

impl FileReads {
    /// Every record's hash block. A sealed file's hash sidecar answers when it
    /// is whole, names this file's length and every record the refill wants
    /// with the header its index entry has ([`hashside::Side::frames_for`]);
    /// otherwise the file itself is read ([`FileReads::read_file`]), and a
    /// sealed one is queued for a sidecar (an unusable one is removed first).
    pub(crate) fn read(&self, buf: &mut Vec<u8>) -> io::Result<FileRead> {
        if let Some(bytes) = self.sealed_bytes.filter(|_| hashside::enabled()) {
            if let Some(side) = hashside::load(&self.dir, self.file_id, bytes) {
                if let Some(frames) = side.frames_for(&self.records) {
                    return Ok(FileRead {
                        frames,
                        bytes: side.len(),
                        sidecar: true,
                    });
                }
            }
            let _ = hashside::remove(&self.dir, self.file_id);
            if let Some(todo) = &self.hashside_todo {
                hashside_push(todo, self.file_id);
            }
        }
        let (frames, bytes) = self.read_file(buf)?;
        Ok(FileRead {
            frames,
            bytes,
            sidecar: false,
        })
    }

    /// Every record's hash block from the file itself, as `(pid, frame)` in
    /// file order (one frame a record, in `records`' order), and the bytes
    /// read. The file is read once front to back: records less than
    /// [`REFILL_READ_GAP`] apart share one `pread` of at most
    /// [`REFILL_READ_MAX`] bytes. Each block is cross-checked against its
    /// index entry exactly as the one-record read ([`pread_hashes`]) does.
    fn read_file(&self, buf: &mut Vec<u8>) -> io::Result<(Vec<(u64, CommittedFrame)>, u64)> {
        let f = File::open(file_path(&self.dir, self.file_id))?;
        let recs = &self.records;
        let mut out = Vec::with_capacity(recs.len());
        let mut read = 0u64;
        let mut i = 0;
        while i < recs.len() {
            let start = recs[i].offset;
            let mut end = start + hashes_prefix_of(&self.dir, self.file_id, &recs[i])? as u64;
            let mut j = i + 1;
            while let Some(r) = recs.get(j) {
                let r_end = r.offset + hashes_prefix_of(&self.dir, self.file_id, r)? as u64;
                if r.offset > end.saturating_add(REFILL_READ_GAP) || r_end - start > REFILL_READ_MAX
                {
                    break;
                }
                end = end.max(r_end);
                j += 1;
            }
            buf.clear();
            buf.resize((end - start) as usize, 0);
            f.read_exact_at(&mut buf[..], start)?;
            read += end - start;
            for r in &recs[i..j] {
                let at = (r.offset - start) as usize;
                let prefix = &buf[at..at + record::hashes_prefix_len(r.count)];
                let hashes = match checked_prefix_hashes(&self.dir, self.file_id, r, prefix)? {
                    Some(h) => h.to_vec(),
                    None => read_whole_hashes(&f, &self.dir, self.file_id, r)?,
                };
                out.push((
                    r.pid,
                    CommittedFrame {
                        base_offset: r.base_offset,
                        end: r.end,
                        created_at_us: r.created_at_us,
                        hashes,
                    },
                ));
            }
            i = j;
        }
        Ok((out, read))
    }
}

/// A sealed file's hash sidecar to build ([`QLog::hashside_plan`]): the file
/// and its mapped index, taken under the log's READ lock in a few
/// microseconds; everything else runs OUTSIDE the lock ([`HashsidePlan::run`]).
pub(crate) struct HashsidePlan {
    owed: HashsideTodo,
    dir: PathBuf,
    file_id: u64,
    file_bytes: u64,
    view: Arc<index::View>,
}

impl Drop for HashsidePlan {
    /// Built or failed: the file is not held in the page cache any more
    /// ([`QLog::take_cold_ranges`]).
    fn drop(&mut self) {
        let mut owed = self.owed.lock_unpoisoned();
        if let Some(i) = owed.building.iter().position(|id| *id == self.file_id) {
            owed.building.swap_remove(i);
        }
    }
}

impl HashsidePlan {
    /// Read the file's hash blocks (each checked against its index entry, the
    /// refill's own read) and write its sidecar. Returns the sidecar's length.
    /// A file reclaimed or rewritten meanwhile fails a check or gives a
    /// sidecar naming the old length, which nothing uses.
    pub(crate) fn run(&self) -> io::Result<u64> {
        let mut records: Vec<index::Record> = self.view.records().filter(|r| r.count > 0).collect();
        records.sort_unstable_by_key(|r| r.offset);
        let reads = FileReads {
            dir: self.dir.clone(),
            file_id: self.file_id,
            records,
            sealed_bytes: None,
            hashside_todo: None,
        };
        let mut buf = Vec::new();
        let (frames, _) = reads.read_file(&mut buf)?;
        if frames.len() != reads.records.len() {
            return Err(io::Error::other(format!(
                "file {}: {} frames for {} records",
                self.file_id,
                frames.len(),
                reads.records.len()
            )));
        }
        let entries: Vec<(index::Record, &[u8])> = reads
            .records
            .iter()
            .zip(&frames)
            .map(|(r, (_, f))| (*r, f.hashes.as_slice()))
            .collect();
        hashside::write(&self.dir, self.file_id, self.file_bytes, &entries)
    }
}

// ---------------------------------------------------------------------------
// Read caches (PLAN_RAFT_DRAIN_FIX P3.2 / P3.3)
// ---------------------------------------------------------------------------

/// Default process-wide cap on cached read fds (`QUEEN_RAFT_QLOG_FD_CACHE`; 0
/// disables the fd cache). Global FIFO eviction across all queue logs ensures
/// active queues are never starved by idle queues' sealed files.
const FD_CACHE_DEFAULT: usize = 1024;

/// Default process-wide budget for cached hash blocks, in MiB
/// (`QUEEN_RAFT_QLOG_HASH_CACHE_MB`; 0 disables the hash cache).
/// Leader-only (followers never populate it on apply): 256 MiB holds ~16M
/// committed hashes (~16 s at 1M msg/s), keeping steady-state pops off disk.
const HASH_CACHE_DEFAULT_MB: usize = 256;

/// What one cached hash block is charged beyond its bytes (key, metadata,
/// table slot, `Arc` header) — rough, so the budget tracks RAM.
const HASH_CACHE_ENTRY_OVERHEAD: usize = 80;

/// Unique id per [`ReadCache`] instance so multiple queue logs (and multiple
/// test sets) share one truly global FIFO cache without key collisions and
/// cleanly purge only their own entries on retention/drop.
static NEXT_READ_CACHE_ID: AtomicU64 = AtomicU64::new(1);

// Read-side knobs: they bound fds and RAM, never a byte on disk (I2 is the
// writer's, and the writer still reads no environment). Read once.

fn fd_cache_cap() -> usize {
    static V: OnceLock<usize> = OnceLock::new();
    *V.get_or_init(|| {
        crate::config::env_usize("QUEEN_RAFT_QLOG_FD_CACHE").unwrap_or(FD_CACHE_DEFAULT)
    })
}

fn hash_cache_cap() -> usize {
    static V: OnceLock<usize> = OnceLock::new();
    *V.get_or_init(|| {
        crate::config::env_usize("QUEEN_RAFT_QLOG_HASH_CACHE_MB")
            .unwrap_or(HASH_CACHE_DEFAULT_MB)
            .saturating_mul(1 << 20)
    })
}

/// How a read may spend the hash-cache budget (P3.3).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CachePut {
    /// Insert, evicting oldest entries FIFO across ALL queue logs when full.
    Evict,
    /// Insert only while there is room.
    IfRoom,
}

/// One committed append cached in the global hash cache: carries `end`
/// (exclusive) and `created_at_us` alongside `hashes` so steady-state `segment`
/// pops serve straight from RAM without acquiring the queue log's `RwLock`.
#[derive(Clone)]
pub(crate) struct CachedFrame {
    pub(crate) end: u64,
    pub(crate) created_at_us: i64,
    pub(crate) hashes: Arc<[u8]>,
}

/// Global hash-cache shards across the whole process. 64 shards keep planner
/// lanes, apply, and pop workers contention-free across multiple active queues
/// while allowing any new queue to evict oldest blocks from idle queues.
const HASH_SHARDS: usize = 64;

/// Global read-fd shards across the whole process.
const FD_SHARDS: usize = 16;

#[inline]
fn hash_shard_idx(cache_id: u64, pid: u64) -> usize {
    let mix = pid ^ cache_id.wrapping_mul(0x9E37_79B9_7F4A_7C15);
    (mix % HASH_SHARDS as u64) as usize
}

#[inline]
fn fd_shard_idx(cache_id: u64, file_id: u64) -> usize {
    let mix = file_id ^ cache_id.wrapping_mul(0x9E37_79B9_7F4A_7C15);
    (mix % FD_SHARDS as u64) as usize
}

#[derive(Default)]
struct HashCache {
    map: HashMap<(u64, u64, u64), CachedFrame>,
    /// Insertion order `(seq, key, charged_bytes)` for exact global oldest-first
    /// FIFO eviction across all shards and all queues.
    order: std::collections::VecDeque<(u64, (u64, u64, u64), usize)>,
    /// Charged bytes (blocks + per-entry overhead), mirrored in
    /// [`GlobalHashCache::total_bytes`].
    bytes: usize,
}

struct GlobalHashCache {
    shards: Vec<Mutex<HashCache>>,
    /// Lock-free mirror of each shard's `order.front().seq` (`u64::MAX` when
    /// empty) so eviction always picks the globally oldest entry across all
    /// queues in ~40 ns without scanning locked shards blindly.
    oldest: Vec<AtomicU64>,
    total_bytes: AtomicUsize,
    seq: AtomicU64,
}

impl GlobalHashCache {
    fn new() -> GlobalHashCache {
        GlobalHashCache {
            shards: (0..HASH_SHARDS)
                .map(|_| Mutex::new(HashCache::default()))
                .collect(),
            oldest: (0..HASH_SHARDS).map(|_| AtomicU64::new(u64::MAX)).collect(),
            total_bytes: AtomicUsize::new(0),
            seq: AtomicU64::new(1),
        }
    }

    fn shard(&self, cache_id: u64, pid: u64) -> &Mutex<HashCache> {
        &self.shards[hash_shard_idx(cache_id, pid)]
    }

    #[inline]
    fn sync_oldest(&self, si: usize, hc: &HashCache) {
        let head = hc.order.front().map_or(u64::MAX, |(s, _, _)| *s);
        self.oldest[si].store(head, Ordering::Relaxed);
    }

    /// Evict globally oldest entries across ALL shards (and ALL queue logs)
    /// until `add` fits under `cap`. Never holds two shard locks at once.
    fn evict_globally(&self, cap: usize, add: usize, evicted: &mut Vec<Arc<[u8]>>) {
        for _ in 0..(HASH_SHARDS * 4) {
            if self.total_bytes.load(Ordering::Relaxed) + add <= cap {
                return;
            }
            let mut best_idx = None;
            let mut best_seq = u64::MAX;
            for (idx, o) in self.oldest.iter().enumerate() {
                let s = o.load(Ordering::Relaxed);
                if s < best_seq {
                    best_seq = s;
                    best_idx = Some(idx);
                }
            }
            let Some(idx) = best_idx else {
                return;
            };
            let mut hc = self.shards[idx].lock_unpoisoned();
            // Evict a small burst from the oldest shard (up to 4 entries or
            // until we fit) to amortize lock acquisition while keeping global
            // FIFO order tight.
            let mut popped = 0usize;
            while self.total_bytes.load(Ordering::Relaxed) + add > cap && popped < 4 {
                let Some((_, old_k, old_sz)) = hc.order.pop_front() else {
                    break;
                };
                if let Some(old_v) = hc.map.remove(&old_k) {
                    hc.bytes = hc.bytes.saturating_sub(old_sz);
                    self.total_bytes.fetch_sub(old_sz, Ordering::Relaxed);
                    evicted.push(old_v.hashes);
                    popped += 1;
                }
            }
            self.sync_oldest(idx, &hc);
        }
    }

    fn put_many(
        &self,
        cache_id: u64,
        blocks: &[(u64, u64, CachedFrame)],
        put: CachePut,
        cap: usize,
    ) {
        if blocks.is_empty() || cap == 0 {
            return;
        }
        let mut evicted: Vec<Arc<[u8]>> = Vec::new();
        for (pid, base, fr) in blocks {
            let add = fr.hashes.len() + HASH_CACHE_ENTRY_OVERHEAD;
            if add > cap {
                continue;
            }
            let key = (cache_id, *pid, *base);
            let si = hash_shard_idx(cache_id, *pid);
            let mut hc = self.shards[si].lock_unpoisoned();
            if hc.map.contains_key(&key) {
                continue;
            }
            let mut room = self.total_bytes.load(Ordering::Relaxed) + add <= cap;
            if !room && put == CachePut::Evict {
                // Drop lock and evict the globally oldest entries across ALL
                // queues/shards so idle queues always yield before active ones.
                drop(hc);
                self.evict_globally(cap, add, &mut evicted);
                hc = self.shards[si].lock_unpoisoned();
                if hc.map.contains_key(&key) {
                    continue;
                }
                room = self.total_bytes.load(Ordering::Relaxed) + add <= cap;
            }
            if !room {
                continue;
            }
            let seq = self.seq.fetch_add(1, Ordering::Relaxed);
            hc.map.insert(key, fr.clone());
            hc.order.push_back((seq, key, add));
            hc.bytes += add;
            self.sync_oldest(si, &hc);
            self.total_bytes.fetch_add(add, Ordering::Relaxed);
        }
        drop(evicted);
    }

    /// Purge every cached entry belonging to `cache_id` (retention / drop).
    fn purge_cache(&self, cache_id: u64) {
        let mut evicted: Vec<Arc<[u8]>> = Vec::new();
        for (si, shard) in self.shards.iter().enumerate() {
            let mut hc = shard.lock_unpoisoned();
            if hc.map.is_empty() {
                continue;
            }
            let mut removed_bytes = 0usize;
            let mut i = 0;
            while i < hc.order.len() {
                if hc.order[i].1 .0 == cache_id {
                    let (_, k, sz) = hc.order.remove(i).expect("in bounds");
                    if let Some(v) = hc.map.remove(&k) {
                        removed_bytes += sz;
                        evicted.push(v.hashes);
                    }
                } else {
                    i += 1;
                }
            }
            if removed_bytes > 0 {
                hc.bytes = hc.bytes.saturating_sub(removed_bytes);
                self.total_bytes.fetch_sub(removed_bytes, Ordering::Relaxed);
                self.sync_oldest(si, &hc);
            }
        }
        drop(evicted);
    }

    #[cfg(test)]
    fn count_for(&self, cache_id: u64) -> usize {
        self.shards
            .iter()
            .map(|s| {
                s.lock_unpoisoned()
                    .map
                    .keys()
                    .filter(|k| k.0 == cache_id)
                    .count()
            })
            .sum()
    }
}

fn global_hash_cache() -> &'static GlobalHashCache {
    static G: OnceLock<GlobalHashCache> = OnceLock::new();
    G.get_or_init(GlobalHashCache::new)
}

#[derive(Default)]
struct FdShard {
    map: HashMap<(u64, u64), Arc<File>>,
    order: std::collections::VecDeque<(u64, (u64, u64))>,
}

struct GlobalFdCache {
    shards: Vec<Mutex<FdShard>>,
    oldest: Vec<AtomicU64>,
    total_fds: AtomicUsize,
    seq: AtomicU64,
}

impl GlobalFdCache {
    fn new() -> GlobalFdCache {
        GlobalFdCache {
            shards: (0..FD_SHARDS)
                .map(|_| Mutex::new(FdShard::default()))
                .collect(),
            oldest: (0..FD_SHARDS).map(|_| AtomicU64::new(u64::MAX)).collect(),
            total_fds: AtomicUsize::new(0),
            seq: AtomicU64::new(1),
        }
    }

    fn shard(&self, cache_id: u64, file_id: u64) -> &Mutex<FdShard> {
        &self.shards[fd_shard_idx(cache_id, file_id)]
    }

    #[inline]
    fn sync_oldest(&self, si: usize, sh: &FdShard) {
        let head = sh.order.front().map_or(u64::MAX, |(s, _)| *s);
        self.oldest[si].store(head, Ordering::Relaxed);
    }

    fn evict_oldest(&self, cap: usize) -> Option<Arc<File>> {
        for _ in 0..(FD_SHARDS * 2) {
            if self.total_fds.load(Ordering::Relaxed) < cap {
                return None;
            }
            let mut best_idx = None;
            let mut best_seq = u64::MAX;
            for (idx, o) in self.oldest.iter().enumerate() {
                let s = o.load(Ordering::Relaxed);
                if s < best_seq {
                    best_seq = s;
                    best_idx = Some(idx);
                }
            }
            let idx = best_idx?;
            let mut sh = self.shards[idx].lock_unpoisoned();
            while let Some((_, old_k)) = sh.order.pop_front() {
                if let Some(old_f) = sh.map.remove(&old_k) {
                    self.total_fds.fetch_sub(1, Ordering::Relaxed);
                    self.sync_oldest(idx, &sh);
                    return Some(old_f);
                }
            }
            self.sync_oldest(idx, &sh);
        }
        None
    }

    fn purge_cache(&self, cache_id: u64) {
        let mut evicted: Vec<Arc<File>> = Vec::new();
        for (si, shard) in self.shards.iter().enumerate() {
            let mut sh = shard.lock_unpoisoned();
            if sh.map.is_empty() {
                continue;
            }
            let mut removed = 0usize;
            let mut i = 0;
            while i < sh.order.len() {
                if sh.order[i].1 .0 == cache_id {
                    let (_, k) = sh.order.remove(i).expect("in bounds");
                    if let Some(f) = sh.map.remove(&k) {
                        removed += 1;
                        evicted.push(f);
                    }
                } else {
                    i += 1;
                }
            }
            if removed > 0 {
                self.total_fds.fetch_sub(removed, Ordering::Relaxed);
                self.sync_oldest(si, &sh);
            }
        }
        drop(evicted);
    }

    #[cfg(test)]
    fn count_for(&self, cache_id: u64) -> usize {
        self.shards
            .iter()
            .map(|s| {
                s.lock_unpoisoned()
                    .map
                    .keys()
                    .filter(|k| k.0 == cache_id)
                    .count()
            })
            .sum()
    }
}

fn global_fd_cache() -> &'static GlobalFdCache {
    static G: OnceLock<GlobalFdCache> = OnceLock::new();
    G.get_or_init(GlobalFdCache::new)
}

/// Handle to the process-wide bounded FIFO read caches ([`GlobalFdCache`] and
/// [`GlobalHashCache`]) scoped to one queue log (`id`). Shared via `Arc` with
/// in-flight readers so reads finish after dropping `QLog`'s `RwLock`; dropping
/// the last handle purges only this log's entries from the global caches.
pub(crate) struct ReadCache {
    id: u64,
    dir: PathBuf,
}

impl ReadCache {
    fn new(dir: PathBuf) -> ReadCache {
        ReadCache {
            id: NEXT_READ_CACHE_ID.fetch_add(1, Ordering::Relaxed),
            dir,
        }
    }

    /// A read fd for `file_id`: from the global sharded fd cache, or opened
    /// outside all locks and inserted (evicting the globally oldest cached fd
    /// across ALL queue logs when the global cap is full).
    fn file(&self, file_id: u64) -> io::Result<Arc<File>> {
        let cap = fd_cache_cap();
        let key = (self.id, file_id);
        let g = global_fd_cache();
        let si = fd_shard_idx(self.id, file_id);
        if cap > 0 {
            if let Some(f) = g.shards[si].lock_unpoisoned().map.get(&key).cloned() {
                return Ok(f);
            }
        }
        let f = Arc::new(File::open(file_path(&self.dir, file_id))?);
        if cap == 0 {
            return Ok(f);
        }
        let mut evicted: Option<Arc<File>> = None;
        {
            if g.total_fds.load(Ordering::Relaxed) >= cap {
                evicted = g.evict_oldest(cap);
            }
            let mut sh = g.shards[si].lock_unpoisoned();
            if let Some(won) = sh.map.get(&key).cloned() {
                drop(sh);
                drop(evicted);
                return Ok(won);
            }
            if g.total_fds.load(Ordering::Relaxed) < cap {
                let seq = g.seq.fetch_add(1, Ordering::Relaxed);
                sh.map.insert(key, f.clone());
                sh.order.push_back((seq, key));
                g.sync_oldest(si, &sh);
                g.total_fds.fetch_add(1, Ordering::Relaxed);
            }
        }
        drop(evicted);
        Ok(f)
    }

    /// Forget the fd of a file retention unlinked.
    fn forget_file(&self, file_id: u64) {
        let key = (self.id, file_id);
        let g = global_fd_cache();
        let si = fd_shard_idx(self.id, file_id);
        let mut evicted = None;
        {
            let mut sh = g.shards[si].lock_unpoisoned();
            if let Some(f) = sh.map.remove(&key) {
                sh.order.retain(|(_, k)| *k != key);
                g.total_fds.fetch_sub(1, Ordering::Relaxed);
                g.sync_oldest(si, &sh);
                evicted = Some(f);
            }
        }
        drop(evicted);
    }

    /// The global hash-cache shard holding `(self.id, pid)`.
    fn hash_shard(&self, pid: u64) -> &'static Mutex<HashCache> {
        global_hash_cache().shard(self.id, pid)
    }

    fn hash_get(&self, pid: u64, base_offset: u64) -> Option<Arc<[u8]>> {
        self.hash_shard(pid)
            .lock_unpoisoned()
            .map
            .get(&(self.id, pid, base_offset))
            .map(|fr| fr.hashes.clone())
    }

    /// Look up a full cached committed frame `(end, created_at_us, hashes)` by
    /// exact `(pid, base_offset)` without acquiring `QLog`'s `RwLock`.
    pub(crate) fn frame_get(&self, pid: u64, base_offset: u64) -> Option<CachedFrame> {
        self.hash_shard(pid)
            .lock_unpoisoned()
            .map
            .get(&(self.id, pid, base_offset))
            .cloned()
    }

    /// Cache freshly read or committed frames `(pid, base_offset, frame)`,
    /// evicting globally oldest entries FIFO across ALL queue logs when
    /// `put == CachePut::Evict`.
    fn hash_put_many(&self, blocks: &[(u64, u64, CachedFrame)], put: CachePut) {
        global_hash_cache().put_many(self.id, blocks, put, hash_cache_cap());
    }

    /// Cache freshly read committed frames with global FIFO eviction.
    pub(crate) fn cache_evict_many(&self, blocks: &[(u64, u64, CachedFrame)]) {
        if !blocks.is_empty() {
            self.hash_put_many(blocks, CachePut::Evict);
        }
    }

    /// Cache one committed append's frame (used by apply in `segment` mode so
    /// immediate pops read straight from RAM without `QLog` lock or `pread`).
    pub(crate) fn cache_committed_frame(
        &self,
        pid: u64,
        base_offset: u64,
        end: u64,
        created_at_us: i64,
        hashes: &[u8],
    ) {
        if hashes.is_empty() || hash_cache_cap() == 0 {
            return;
        }
        let fr = CachedFrame {
            end,
            created_at_us,
            hashes: Arc::from(hashes),
        };
        self.hash_put_many(&[(pid, base_offset, fr)], CachePut::Evict);
    }

    /// Free every cached hash block of this log (retention).
    fn clear_hashes(&self) {
        global_hash_cache().purge_cache(self.id);
    }

    /// Hash blocks this log holds in the global cache (tests).
    #[cfg(test)]
    fn cached_blocks(&self) -> usize {
        global_hash_cache().count_for(self.id)
    }

    /// Read fds this log holds in the global fd cache (tests).
    #[cfg(test)]
    fn cached_fds(&self) -> usize {
        global_fd_cache().count_for(self.id)
    }
}

impl Drop for ReadCache {
    fn drop(&mut self) {
        global_fd_cache().purge_cache(self.id);
        global_hash_cache().purge_cache(self.id);
    }
}

/// One candidate's hash block, as [`QLog::hash_plan`] resolved it.
enum Slot {
    /// No block wanted (a shape-only read) or none exists (`count == 0`).
    Shape,
    /// Served from the cache (P3.3).
    Hit(Arc<[u8]>),
    /// To `pread` from file `.0` through the fd resolved under the read guard.
    Miss(u64, Option<Arc<File>>),
}

/// PLAN_RAFT_DRAIN_FIX P3: a committed-hashes read split in two. The PLAN (the
/// index walk, the cache probes, an fd per miss) is built under the queue's read
/// guard; [`HashPlan::finish`] runs the misses' hashes-only `pread`s, which may
/// happen AFTER the guard is dropped — the records are committed (immutable) and
/// each miss holds its own fd — so a cold read never holds the applier's append
/// behind its I/O.
struct HashPlan {
    cache: Arc<ReadCache>,
    put: CachePut,
    /// Ascending by base offset (the candidate map's order).
    items: Vec<(index::Record, Slot)>,
}

impl HashPlan {
    fn finish(self) -> io::Result<Vec<BandFrame>> {
        // When a dedup band misses ReadCache on dropped `.qlog` pages, submit
        // all hash-prefix reads in parallel before the first blocking pread so
        // a multi-record band pays ~1 RTT instead of N serial PD-SSD RTTs.
        let mut miss_count = 0usize;
        for (_, slot) in &self.items {
            if matches!(slot, Slot::Miss(_, _)) {
                miss_count += 1;
            }
        }
        if miss_count > 1 {
            for (rec, slot) in &self.items {
                if let Slot::Miss(_, Some(f)) = slot {
                    let len = record::hashes_prefix_len(rec.count) as u64;
                    fadvise_willneed(f, rec.offset, len);
                }
            }
        }
        let empty: Arc<[u8]> = Arc::from(&[][..]);
        let mut scratch: Vec<u8> = Vec::new();
        let mut fresh: Vec<(u64, u64, CachedFrame)> = Vec::new();
        let mut out: Vec<BandFrame> = Vec::with_capacity(self.items.len());
        for (rec, slot) in self.items {
            let hashes = match slot {
                Slot::Shape => empty.clone(),
                Slot::Hit(h) => h,
                Slot::Miss(file_id, fd) => {
                    let f = fd.expect("hash_plan resolves every miss's fd");
                    let h = pread_hashes(&f, &self.cache.dir, file_id, &rec, &mut scratch)?;
                    fresh.push((
                        rec.pid,
                        rec.base_offset,
                        CachedFrame {
                            end: rec.end,
                            created_at_us: rec.created_at_us,
                            hashes: h.clone(),
                        },
                    ));
                    h
                }
            };
            out.push(BandFrame {
                base_offset: rec.base_offset,
                end: rec.end,
                created_at_us: rec.created_at_us,
                hashes,
            });
        }
        self.cache.hash_put_many(&fresh, self.put);
        Ok(out)
    }
}

// ---------------------------------------------------------------------------
// Scanning a file (torn-tail detection, index rebuild)
// ---------------------------------------------------------------------------

/// The outcome of scanning one `.qlog` file's records.
struct ScanOut {
    /// The verified MESSAGE records, in file order. Entry records (Phase C,
    /// [`record::REC_ENTRY`]) are verified and counted in `max_seq` but never
    /// indexed: they hold no partition's messages.
    records: Vec<index::Record>,
    /// The absolute byte offset just past the last verified record — what a
    /// torn active file is truncated to.
    valid_bytes: u64,
    /// The first record that did not verify, if any: `(byte offset, why)`. For
    /// the active file this is the torn tail; for a sealed file it is
    /// corruption.
    torn: Option<(u64, record::RecordError)>,
    /// The highest `seq` (the leader's order stamp) among the verified records,
    /// or `0` when none verified. The index (`.qidx`) is keyed by `(pid,
    /// base_offset)` and does not carry `seq`, so it is captured here from the
    /// record headers this scan already parses — it is what recovery uses to
    /// report the queue's durable tail (A3a).
    max_seq: u64,
}

/// Scan a file's records from its header to `upto`, verifying each. The engine
/// behind both "rebuild a `.qidx`" and "is this tail torn". Stops at the first
/// record that is short, has an implausible header, would overrun `upto`, or
/// fails its checksum — everything after the last verified record is the torn
/// tail (or corruption).
fn scan_file(path: &Path, upto: u64) -> io::Result<ScanOut> {
    let mut records: Vec<index::Record> = Vec::new();
    let mut max_seq = 0u64;
    let (valid_bytes, torn) = scan_records(path, upto, |header, pos, _bytes| {
        max_seq = max_seq.max(header.seq);
        if !record::is_entry_kind(header.kind()) {
            records.push(index::Record::of_header(header, pos));
        }
        Ok(())
    })?;
    Ok(ScanOut {
        records,
        valid_bytes,
        torn,
        max_seq,
    })
}

/// After a damaged record at byte `from`: the first record at or before
/// `upto` that verifies, as `(its byte offset, its seq)` — found by skipping
/// the damaged record by its own length word when that survived, else by
/// trying every later offset (a record's length word is never zero, so a
/// zero-filled run is jumped). `None`: nothing verifies after it, a torn tail.
fn first_verified_after(path: &Path, from: u64, upto: u64) -> io::Result<Option<(u64, u64)>> {
    let mut buf = Vec::new();
    {
        let mut f = File::open(path)?;
        f.seek(SeekFrom::Start(from))?;
        f.take(upto.saturating_sub(from)).read_to_end(&mut buf)?;
    }
    let verified_at = |off: usize| -> Option<u64> {
        let rest = buf.get(off..)?;
        let header = record::parse_header(rest.get(..record::FIXED_PREFIX)?).ok()?;
        let frame = rest.get(..header.record_len())?;
        record::verify(frame, &header).ok()?;
        Some(header.seq)
    };
    if let Some(len) = buf.get(..4) {
        let skip = 4 + u32::from_le_bytes(len.try_into().expect("4 bytes")) as usize;
        if let Some(seq) = verified_at(skip) {
            return Ok(Some((from + skip as u64, seq)));
        }
    }
    let mut off = 1;
    while off < buf.len() {
        match buf[off..].iter().position(|b| *b != 0) {
            None => break,
            Some(p) => off = (off + p).saturating_sub(3).max(off),
        }
        if let Some(seq) = verified_at(off) {
            return Ok(Some((from + off as u64, seq)));
        }
        off += 1;
    }
    Ok(None)
}

/// The scan engine: walk a file's records from its header to `upto`, verify
/// each, and hand every VERIFIED record to `visit(header, byte_offset,
/// record_bytes)`. Stops at the first record that is short, has an implausible
/// header, would overrun `upto`, or fails its checksum, and returns `(the byte
/// offset just past the last verified record, that first failure if any)`.
/// Everything after the last verified record is the torn tail (or, in a sealed
/// file, corruption). An error from `visit` aborts the scan.
fn scan_records(
    path: &Path,
    upto: u64,
    mut visit: impl FnMut(&record::Header, u64, &[u8]) -> io::Result<()>,
) -> io::Result<(u64, Option<(u64, record::RecordError)>)> {
    scan_records_at(path, FILE_HEADER_LEN, upto, |h, pos, bytes| {
        visit(h, pos, bytes)?;
        Ok(true)
    })
}

/// [`scan_records`] from byte `start` (a record boundary), stopping early
/// once `visit` answers `false`.
fn scan_records_at(
    path: &Path,
    start: u64,
    upto: u64,
    mut visit: impl FnMut(&record::Header, u64, &[u8]) -> io::Result<bool>,
) -> io::Result<(u64, Option<(u64, record::RecordError)>)> {
    let f = File::open(path)?;
    let mut r = BufReader::with_capacity(1 << 16, f);
    let start = start.max(FILE_HEADER_LEN);
    r.seek(SeekFrom::Start(start))?;
    let mut valid_bytes = start;
    let mut torn: Option<(u64, record::RecordError)> = None;
    let mut prefix = [0u8; record::FIXED_PREFIX];
    let mut body: Vec<u8> = Vec::new();
    let mut pos = start;
    while pos < upto {
        match read_exact_or_less(&mut r, &mut prefix)? {
            0 => break, // clean EOF at a record boundary
            n if n < record::FIXED_PREFIX => {
                torn = Some((
                    pos,
                    record::RecordError::Truncated {
                        need: record::FIXED_PREFIX,
                        have: n,
                    },
                ));
                break;
            }
            _ => {}
        }
        let header = match record::parse_header(&prefix) {
            Ok(h) => h,
            Err(e) => {
                torn = Some((pos, e));
                break;
            }
        };
        let total = header.record_len();
        if pos + total as u64 > upto {
            torn = Some((
                pos,
                record::RecordError::Truncated {
                    need: total,
                    have: (upto - pos) as usize,
                },
            ));
            break;
        }
        // Grow the buffer, never re-zero it: `resize` on a cleared Vec would
        // write `total` zero bytes per record, a second full pass over the data.
        if body.len() < total {
            body.resize(total, 0);
        }
        let body = &mut body[..total];
        body[..record::FIXED_PREFIX].copy_from_slice(&prefix);
        let rest = total - record::FIXED_PREFIX;
        if read_exact_or_less(&mut r, &mut body[record::FIXED_PREFIX..])? < rest {
            torn = Some((
                pos,
                record::RecordError::Truncated {
                    need: total,
                    have: record::FIXED_PREFIX,
                },
            ));
            break;
        }
        if let Err(e) = record::verify(body, &header) {
            torn = Some((pos, e));
            break;
        }
        let more = visit(&header, pos, body)?;
        pos += total as u64;
        valid_bytes = pos;
        if !more {
            break;
        }
    }
    Ok((valid_bytes, torn))
}

// ---------------------------------------------------------------------------
// Feed reads (`POST /api/v1/feed`)
// ---------------------------------------------------------------------------

/// One file of a queue log that a feed read walks, planned under the log's
/// read lock ([`QLog::feed_plan`]) and walked after it ([`feed_scan`]), so a
/// long walk never holds up the writer.
#[derive(Clone, Debug)]
pub struct FeedFile {
    pub id: u64,
    pub path: PathBuf,
    /// Where the walk starts: the file's last seq point at or below the read's
    /// first seq, else its first record.
    pub start: u64,
    /// The seq the record at `start` must carry when `start` is a seq point.
    pub start_seq: Option<u64>,
    /// The file's valid bytes when the plan was made. Nothing past them is
    /// read: a record the writer is still appending is the next read's.
    pub bytes: u64,
    /// The file's index, when the plan was asked for it and the index answers
    /// for the file ([`QLog::feed_plan`]): the file is read through it once
    /// [`QLog::feed_index`] gives a handle on the file. `None`: the file is
    /// walked from `start` ([`feed_scan`]).
    pub view: Option<Arc<index::View>>,
}

/// A sealed file's index and a handle on the very file it indexes, taken
/// together under the log's lock ([`QLog::feed_index`]), so the offsets the
/// index gives are only ever read in the file they were written for.
/// Retention rewrites a sealed file under the same name with records at new
/// offsets and a new index ([`copy_forward`], [`QLog::reclaim_apply`]): a
/// read holding this keeps reading the old file through the handle (the
/// replaced file stays readable while it is open), and a read planned before
/// the rewrite that reaches the file after it gets no handle, and scans it.
#[derive(Clone, Debug)]
pub struct FeedIndex {
    pub view: Arc<index::View>,
    file: Arc<File>,
}

/// One message record of a sealed file as the index gives it: where it is in
/// the file, its length, its partition and its stamp. The index holds no seq:
/// that is in the record's own header.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FeedSlot {
    pub offset: u64,
    pub pid: u64,
    pub created_at_us: i64,
    pub len: u32,
}

/// The records of `view` whose partition `keep` takes, in file order, which is
/// seq order. The index is sorted by partition, so `keep` is asked once per
/// partition the file holds.
pub fn feed_slots(view: &index::View, keep: &mut dyn FnMut(u64) -> bool) -> Vec<FeedSlot> {
    let mut out = Vec::new();
    let mut last: Option<(u64, bool)> = None;
    for r in view.records() {
        let take = match last {
            Some((pid, take)) if pid == r.pid => take,
            _ => {
                let take = keep(r.pid);
                last = Some((r.pid, take));
                take
            }
        };
        if take {
            out.push(FeedSlot {
                offset: r.offset,
                pid: r.pid,
                created_at_us: r.created_at_us,
                len: r.len,
            });
        }
    }
    out.sort_unstable_by_key(|s| s.offset);
    out
}

/// Every partition `view` holds a record of, once each, ascending.
pub fn feed_pids(view: &index::View) -> Vec<u64> {
    let mut out: Vec<u64> = Vec::new();
    for r in view.records() {
        if out.last() != Some(&r.pid) {
            out.push(r.pid);
        }
    }
    out
}

impl FeedIndex {
    /// The record that starts at byte `offset` of the file, checksum-verified,
    /// with its bytes. `None` when the bytes there are not a whole record (the
    /// file ends, or they are damaged).
    pub fn record_at(&self, offset: u64) -> io::Result<Option<(record::Header, Vec<u8>)>> {
        let mut prefix = [0u8; record::FIXED_PREFIX];
        if !read_all_at(&self.file, &mut prefix, offset)? {
            return Ok(None);
        }
        let Ok(h) = record::parse_header(&prefix) else {
            return Ok(None);
        };
        let mut buf = vec![0u8; h.record_len()];
        if !read_all_at(&self.file, &mut buf, offset)? || record::verify(&buf, &h).is_err() {
            return Ok(None);
        }
        Ok(Some((h, buf)))
    }

    /// Where a walk of `file` through this index starts: its planned start
    /// when the record there still carries the planned seq, else the file's
    /// first record, as [`feed_scan`] does with a point that no longer holds.
    pub fn start(&self, file: &FeedFile) -> io::Result<u64> {
        let Some(seq) = file.start_seq else {
            return Ok(file.start);
        };
        Ok(match self.record_at(file.start)? {
            Some((h, _)) if h.seq == seq => file.start,
            _ => FILE_HEADER_LEN,
        })
    }
}

/// `read_exact_at`, answering `false` when the file ends first.
fn read_all_at(f: &File, buf: &mut [u8], offset: u64) -> io::Result<bool> {
    match f.read_exact_at(buf, offset) {
        Ok(()) => Ok(true),
        Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => Ok(false),
        Err(e) => Err(e),
    }
}

/// Records closer than this to the one before them are read with it, in one
/// `pread`: a system call costs about what copying a few kilobytes does.
const SLOT_GAP: u64 = 4 << 10;

/// The most one `pread` of [`SlotReader`] takes, unless one record is larger.
const SLOT_RUN: u64 = 256 << 10;

/// Reads the records a list of slots names (ascending by offset) from a
/// [`FeedIndex`]'s file: a record with the ones after it that lie close
/// together, in one `pread`.
pub struct SlotReader<'a> {
    ix: &'a FeedIndex,
    /// Grown, never shrunk or zeroed again: its first `len` bytes are the
    /// file's from offset `at`.
    buf: Vec<u8>,
    len: usize,
    at: u64,
}

impl<'a> SlotReader<'a> {
    pub fn new(ix: &'a FeedIndex) -> SlotReader<'a> {
        SlotReader {
            ix,
            buf: Vec::new(),
            len: 0,
            at: 0,
        }
    }

    /// Read `len` bytes of the file from `at` into the buffer: `false` when
    /// the file ends first.
    fn fill(&mut self, at: u64, len: usize) -> io::Result<bool> {
        if self.buf.len() < len {
            self.buf.resize(len, 0);
        }
        self.at = at;
        self.len = 0;
        if !read_all_at(&self.ix.file, &mut self.buf[..len], at)? {
            return Ok(false);
        }
        self.len = len;
        Ok(true)
    }

    /// The record `slots[i]` names, checksum-verified and matching what the
    /// index says of it, with its bytes. `None` when the bytes there are not
    /// that record (damaged, or the file ends first).
    pub fn read(
        &mut self,
        slots: &[FeedSlot],
        i: usize,
    ) -> io::Result<Option<(record::Header, &[u8])>> {
        let s = slots[i];
        let end = s.offset + u64::from(s.len);
        let held = s.offset >= self.at && end <= self.at + self.len as u64;
        if !held {
            // This record and those after it that lie close, up to a run.
            let mut run_end = end;
            for next in &slots[i + 1..] {
                let next_end = next.offset + u64::from(next.len);
                if next.offset > run_end + SLOT_GAP || next_end - s.offset > SLOT_RUN {
                    break;
                }
                run_end = run_end.max(next_end);
            }
            // A file shorter than its index says: the record alone, so a
            // damaged tail costs only the records in it.
            if !self.fill(s.offset, (run_end - s.offset) as usize)?
                && !self.fill(s.offset, s.len as usize)?
            {
                return Ok(None);
            }
        }
        let from = (s.offset - self.at) as usize;
        let raw = &self.buf[from..from + s.len as usize];
        let Ok(h) = record::parse_header(raw) else {
            return Ok(None);
        };
        if h.record_len() != raw.len()
            || h.pid != s.pid
            || h.created_at_us != s.created_at_us
            || record::verify(raw, &h).is_err()
        {
            return Ok(None);
        }
        Ok(Some((h, raw)))
    }
}

impl QLog {
    /// The files that may hold MESSAGE records with a seq in
    /// `from_seq..=upto_seq`, oldest first, each with where to start reading.
    /// A file with no message record, one whose seqs are all below `from_seq`,
    /// and one whose messages were all created before `since_us` are left
    /// out. Metadata and seq points only: no file is opened. With `indexed`,
    /// each file whose index answers for it ([`QLog::feed_view`]) comes with
    /// that index.
    pub fn feed_plan(
        &self,
        from_seq: u64,
        upto_seq: u64,
        since_us: Option<i64>,
        indexed: bool,
    ) -> Vec<FeedFile> {
        let points = self.seq_points.lock_unpoisoned();
        let mut out = Vec::new();
        for m in &self.files {
            if m.records == 0 || m.bytes <= FILE_HEADER_LEN || m.max_seq < from_seq {
                continue;
            }
            // Seqs never decrease in a queue log: a file created for a seq
            // past the end holds nothing at or below it, nor does a later one.
            if m.first_seq > upto_seq {
                break;
            }
            // A file whose index the boot mapped and nobody has read yet has
            // no time range yet: it is kept.
            if m.checked && since_us.is_some_and(|since| m.max_created_at_us < since) {
                continue;
            }
            let point = points
                .start(m.id, from_seq)
                .filter(|(_, off)| *off >= FILE_HEADER_LEN && *off < m.bytes);
            out.push(FeedFile {
                id: m.id,
                path: file_path(&self.dir, m.id),
                start: point.map_or(FILE_HEADER_LEN, |(_, off)| off),
                start_seq: point.map(|(seq, _)| seq),
                bytes: m.bytes,
                view: if indexed {
                    self.feed_view(m, upto_seq)
                } else {
                    None
                },
            });
        }
        out
    }

    /// The index of file `m` when it answers for the file up to seq
    /// `upto_seq`: the file sealed, its index read and checked in this
    /// process (the boot maps indexes without reading them), the index for
    /// exactly the file's bytes, and no record in the file above `upto_seq`
    /// (one this node has not applied may be of a partition the reader cannot
    /// place yet). `None`: the file is scanned.
    fn feed_view(&self, m: &FileMeta, upto_seq: u64) -> Option<Arc<index::View>> {
        if !m.sealed || !m.checked || m.max_seq > upto_seq {
            return None;
        }
        self.sealed
            .get(&m.id)
            .filter(|v| v.file_bytes() == m.bytes)
            .cloned()
    }

    /// Planned `file`'s index with a handle on the file, for a read through
    /// the index: only while the index is still the one the plan took (no
    /// rewrite or rebuild since). Under the log's lock, so the handle opens
    /// the file the index is of. Taken when a walk reaches the file, so a
    /// plan holds no handle on the files its read never gets to. `None`: scan
    /// the file.
    pub fn feed_index(&self, file: &FeedFile) -> Option<FeedIndex> {
        let view = file.view.as_ref()?;
        if !self
            .sealed
            .get(&file.id)
            .is_some_and(|v| Arc::ptr_eq(v, view))
        {
            return None;
        }
        Some(FeedIndex {
            view: view.clone(),
            file: self.cache.file(file.id).ok()?,
        })
    }
}

/// Walk `file` from its planned start and hand `visit` every MESSAGE record
/// with a seq in `from_seq..=upto_seq` created at or after `since_us`, in
/// file order, which is seq order. `visit` gets the header and the record's
/// bytes as stored ([`decode_message`] reads them) and answers whether to go
/// on. Entry records are skipped, and the walk stops at the first record
/// above `upto_seq`. A start point whose record no longer carries its seq
/// (the file was rewritten) is dropped and the file read from its start.
pub fn feed_scan(
    file: &FeedFile,
    from_seq: u64,
    upto_seq: u64,
    since_us: Option<i64>,
    visit: &mut dyn FnMut(&record::Header, &[u8]) -> io::Result<bool>,
) -> io::Result<()> {
    let mut walk = |start: u64, expect: Option<u64>| -> io::Result<bool> {
        let mut first = true;
        let mut stale = false;
        scan_records_at(&file.path, start, file.bytes, |h, _pos, raw| {
            if first {
                first = false;
                if expect.is_some_and(|seq| seq != h.seq) {
                    stale = true;
                    return Ok(false);
                }
            }
            if h.seq > upto_seq {
                return Ok(false);
            }
            let kind = h.kind();
            let message = kind == 0 || kind == record::TXN_CROSS_QUEUE;
            if !message || h.seq < from_seq || since_us.is_some_and(|s| h.created_at_us < s) {
                return Ok(true);
            }
            visit(h, raw)
        })?;
        Ok(stale)
    };
    // A point at the file's first record goes stale as well (a rewrite that
    // dropped that record): the file is read from its start all the same.
    if walk(file.start, file.start_seq)? {
        walk(FILE_HEADER_LEN, None)?;
    }
    Ok(())
}

/// A message record's bytes as [`feed_scan`] handed them, decoded, with its
/// payload decompressed.
pub fn decode_message(raw: &[u8]) -> io::Result<OwnedRecord> {
    let rr = record::decode(raw).map_err(io::Error::from)?;
    owned_from(&rr)
}

// ---------------------------------------------------------------------------
// Files
// ---------------------------------------------------------------------------

fn queue_dir(root: &Path, queue_id: u64) -> PathBuf {
    root.join(format!("q{queue_id}"))
}

fn file_name(id: u64) -> String {
    format!("r{id:08}.qlog")
}

fn file_path(dir: &Path, id: u64) -> PathBuf {
    dir.join(file_name(id))
}

fn qidx_path(dir: &Path, id: u64) -> PathBuf {
    dir.join(format!("r{id:08}.qidx"))
}

fn qidx_tmp_path(dir: &Path, id: u64) -> PathBuf {
    dir.join(format!("r{id:08}.qidx.tmp"))
}

fn compact_path(dir: &Path, id: u64) -> PathBuf {
    dir.join(format!("r{id:08}.qlog.compact.tmp"))
}

/// A dropped file's name until it is unlinked ([`QLog::take_dead_files`]):
/// not a `.qlog`, so an open between the drop and the unlink (a live
/// truncation reopens the log) never reads it back; open removes it.
fn dead_path(path: &Path) -> PathBuf {
    let mut name = path.file_name().unwrap_or_default().to_os_string();
    name.push(".dead");
    path.with_file_name(name)
}

/// The directory runs of a log directory ([`dirx`]), ascending by the files
/// they cover and disjoint. A run that does not open (torn, damaged) or that
/// overlaps one already taken (a merge interrupted between its rename and
/// the removal of what it replaced) is removed: maintenance builds what is
/// missing again from the `.qidx` files, and the lookups probe those files
/// directly until then.
fn load_dirx(dir: &Path, newest_sealed: Option<u64>) -> Vec<dirx::Run> {
    let mut found: Vec<(u64, u64, PathBuf)> = Vec::new();
    let Ok(entries) = std::fs::read_dir(dir) else {
        return Vec::new();
    };
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        if name.starts_with("dirx-") && name.ends_with(".tmp") {
            let _ = std::fs::remove_file(entry.path());
        } else if let Some((lo, hi)) = dirx::parse_name(name) {
            found.push((lo, hi, entry.path()));
        }
    }
    // Among runs that begin together the widest first: the merged run wins
    // over the runs it was made from.
    found.sort_by(|a, b| a.0.cmp(&b.0).then(b.1.cmp(&a.1)));
    let mut out: Vec<dirx::Run> = Vec::new();
    for (lo, hi, path) in found {
        // A run describes sealed files, which never change but to lose
        // records. One that reaches past the newest sealed file names a file
        // that was cut back and opened for appends again (a follower's log
        // after a snapshot or a leader change,
        // [`QLog::truncate_seq_from_across`]), or files that are gone and
        // whose ids will be used again: it would miss what is written there
        // next. It goes; the files get a run again once they are sealed.
        if newest_sealed.is_none_or(|newest| hi > newest)
            || out.last().is_some_and(|r| r.files().1 >= lo)
        {
            let _ = std::fs::remove_file(&path);
            continue;
        }
        match dirx::Run::open(&path) {
            Ok(run) if run.files() == (lo, hi) => out.push(run),
            _ => {
                let _ = std::fs::remove_file(&path);
            }
        }
    }
    out
}

/// Remove the files a retention pass dropped but had not unlinked yet.
fn remove_graveyard(dir: &Path) -> io::Result<()> {
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        if entry
            .file_name()
            .to_str()
            .is_some_and(|n| n.ends_with(".dead"))
        {
            remove_if_present(&entry.path())?;
        }
    }
    Ok(())
}

/// Every `rNNNNNNNN.qlog` id in `dir`.
fn scan_ids(dir: &Path) -> io::Result<Vec<u64>> {
    let mut ids = Vec::new();
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        if let Some(rest) = name.strip_prefix('r') {
            if let Some(num) = rest.strip_suffix(".qlog") {
                if let Ok(id) = num.parse::<u64>() {
                    ids.push(id);
                }
            }
        }
    }
    Ok(ids)
}

/// Create file `id` ahead of its roll: its header carries [`PRECREATED`],
/// and it and its directory entry are fsynced before it is handed over.
fn create_precreated(dir: &Path, id: u64, fsync: Fsync) -> io::Result<File> {
    let path = file_path(dir, id);
    let mut f = OpenOptions::new()
        .create_new(true)
        .write(true)
        .read(true)
        .open(&path)?;
    let mut h = [0u8; FILE_HEADER_LEN as usize];
    h[0..8].copy_from_slice(&FILE_MAGIC);
    h[8..16].copy_from_slice(&id.to_le_bytes());
    h[16..24].copy_from_slice(&PRECREATED.to_le_bytes());
    f.write_all(&h)?;
    if fsync != Fsync::Off {
        f.sync_all()?;
        sync_dir(dir)?;
    }
    Ok(f)
}

/// Whether `path` is a queue-log file created ahead of its roll and not
/// taken (yet): it holds no record, and a roll may still write its header.
/// A snapshot leaves such a file out ([`crate::rsm::replicator::raft`]).
pub(crate) fn is_precreated_file(path: &Path) -> io::Result<bool> {
    let mut h = [0u8; FILE_HEADER_LEN as usize];
    match File::open(path).and_then(|mut f| f.read_exact(&mut h)) {
        Ok(()) => Ok(h[0..8] == FILE_MAGIC
            && u64::from_le_bytes(h[16..24].try_into().expect("8 bytes")) == PRECREATED),
        Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => Ok(false),
        Err(e) => Err(e),
    }
}

/// Remove `path` if it is a file created ahead and never taken.
fn remove_if_precreated(path: &Path) -> io::Result<()> {
    let mut h = [0u8; FILE_HEADER_LEN as usize];
    match File::open(path).and_then(|mut f| f.read_exact(&mut h)) {
        Ok(()) => {}
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
        // Shorter than a header: never taken either.
        Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => {
            return remove_if_present(path);
        }
        Err(e) => return Err(e),
    }
    let never_used = h.iter().all(|b| *b == 0)
        || (h[0..8] == FILE_MAGIC
            && u64::from_le_bytes(h[16..24].try_into().expect("8 bytes")) == PRECREATED);
    if never_used {
        remove_if_present(path)?;
    }
    Ok(())
}

/// Read and validate a file's 32-byte header, returning its `first_seq`.
fn read_file_header(path: &Path, id: u64) -> io::Result<u64> {
    let mut f = File::open(path)?;
    let mut h = [0u8; FILE_HEADER_LEN as usize];
    f.read_exact(&mut h)?;
    if h[0..8] != FILE_MAGIC {
        return Err(corrupt(path, "bad magic"));
    }
    let hdr_id = u64::from_le_bytes(h[8..16].try_into().expect("8 bytes"));
    if hdr_id != id {
        return Err(corrupt(path, "file id in header does not match its name"));
    }
    Ok(u64::from_le_bytes(h[16..24].try_into().expect("8 bytes")))
}

/// [`write_qidx`] without the fsyncs (the roll's): the file and its rename
/// reach the disk when the kernel writes them back. Sound because an index is
/// only ever trusted after [`index::View::open`] verified its checksums, its
/// file id and the length it indexes; anything else is rebuilt by a scan.
fn write_qidx_lazy(
    dir: &Path,
    id: u64,
    file_bytes: u64,
    records: &[index::Record],
) -> io::Result<()> {
    let bytes = index::encode(id, file_bytes, records);
    let tmp = qidx_tmp_path(dir, id);
    {
        let mut f = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&tmp)?;
        f.write_all(&bytes)?;
    }
    std::fs::rename(&tmp, qidx_path(dir, id))
}

/// Write a sealed file's `.qidx` atomically (temp + rename + directory fsync).
/// `records` must be in [`index::sort_records`] order.
fn write_qidx(dir: &Path, id: u64, file_bytes: u64, records: &[index::Record]) -> io::Result<()> {
    let bytes = index::encode(id, file_bytes, records);
    let tmp = qidx_tmp_path(dir, id);
    let dst = qidx_path(dir, id);
    {
        let mut f = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&tmp)?;
        f.write_all(&bytes)?;
        f.sync_all()?;
    }
    std::fs::rename(&tmp, &dst)?;
    sync_dir(dir)?;
    Ok(())
}

fn remove_if_present(path: &Path) -> io::Result<()> {
    match std::fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
    }
}

/// Fill `buf`, or report EOF/short read as the number of bytes read (a torn
/// tail) rather than an error.
fn read_exact_or_less<R: Read>(rdr: &mut R, buf: &mut [u8]) -> io::Result<usize> {
    let mut read = 0;
    while read < buf.len() {
        match rdr.read(&mut buf[read..]) {
            Ok(0) => break,
            Ok(n) => read += n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    Ok(read)
}

fn sync_dir(dir: &Path) -> io::Result<()> {
    // A directory fsync makes a create/unlink/rename durable. Best-effort on
    // platforms that refuse to open a directory for this.
    match File::open(dir) {
        Ok(f) => f.sync_all(),
        Err(e) if e.kind() == io::ErrorKind::PermissionDenied => Ok(()),
        Err(e) => Err(e),
    }
}

fn corrupt(path: &Path, what: &str) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        format!("rsm qlog corrupt ({}): {what}", path.display()),
    )
}

// ---------------------------------------------------------------------------
// Drop-behind: the page cache keeps the hot tail, not the whole log
// ---------------------------------------------------------------------------

/// Default hot tail per log, in MiB ([`drop_behind_bytes`]).
const DROP_BEHIND_DEFAULT_MB: usize = 256;

/// `QUEEN_QLOG_DROP_BEHIND_MB` (default 256; 0 = off): after an fsync, the
/// bytes of a log more than this far behind its end are dropped from the page
/// cache. Without it a node writing ~200-300 MB/s of queue log filled the page
/// cache in ~100 s, then kswapd reclaimed under the writes and the fsyncs
/// slowed: a ~20 s throughput dip, a follower stalling 2-4 s (3x16 vCPU, 1M
/// msg/s). What pops read — consumers near the head — stays in the tail; a
/// consumer further behind reads from disk. Linux only (a no-op elsewhere);
/// never with `Fsync::Off` (dropping dirty pages would start writeback).
pub fn drop_behind_bytes() -> u64 {
    static V: OnceLock<u64> = OnceLock::new();
    *V.get_or_init(|| {
        (crate::config::env_usize("QUEEN_QLOG_DROP_BEHIND_MB").unwrap_or(DROP_BEHIND_DEFAULT_MB)
            as u64)
            .saturating_mul(1 << 20)
    })
}

/// Default of [`hashside_hold_bytes`], in MiB.
const HASHSIDE_HOLD_DEFAULT_MB: usize = 1024;

/// `QUEEN_QLOG_HASH_SIDECARS_HOLD_MB` (default 1024; 0 = off): how much more of
/// a log than its hot tail ([`drop_behind_bytes`]) may stay in the page cache
/// while a sealed file waits for its hash sidecar ([`hashside`]). Clean pages
/// the kernel can take back; a builder further behind reads from the disk.
///
/// Without it a file left the page cache once 256 MiB were written after it,
/// about 0.8 s at 4M msg/s of 256 bytes, and the builder looks for work every
/// half second. From the first file it met too late it read the log from the
/// disk as fast as it was written, and never caught up: 0 MB/s read at 3M
/// msg/s, 250 to 330 MB/s beside 600 MB/s of writes from 3.5M on, and pushes
/// that stalled for seconds (three GCP nodes, 2026-12-22).
pub fn hashside_hold_bytes() -> u64 {
    static V: OnceLock<u64> = OnceLock::new();
    *V.get_or_init(|| {
        if !hashside::enabled() {
            return 0;
        }
        (crate::config::env_usize("QUEEN_QLOG_HASH_SIDECARS_HOLD_MB")
            .unwrap_or(HASHSIDE_HOLD_DEFAULT_MB) as u64)
            .saturating_mul(1 << 20)
    })
}

/// Default read-ahead of a reader behind its log's hot tail, in MiB
/// ([`read_ahead_bytes`]).
const READ_AHEAD_DEFAULT_MB: usize = 1;

/// `QUEEN_QLOG_READ_AHEAD_MB` (default 1; 0 = off): when a fetch finds a
/// record out of the page cache, the kernel is asked for that record and for
/// this many bytes of the partition's records after it
/// ([`set::QLogReader::read_owned_ahead`]). A reader further behind than
/// [`drop_behind_bytes`] finds nothing in memory, and a partition's records
/// are not next to each other in the file (the log holds every partition of
/// its lane, interleaved), so the kernel's own read-ahead brings the wrong
/// bytes: read one at a time, every record waits for the disk in turn. Not
/// measured yet (2026-10-13).
pub fn read_ahead_bytes() -> u64 {
    static V: OnceLock<u64> = OnceLock::new();
    *V.get_or_init(|| {
        (crate::config::env_usize("QUEEN_QLOG_READ_AHEAD_MB").unwrap_or(READ_AHEAD_DEFAULT_MB)
            as u64)
            .saturating_mul(1 << 20)
    })
}

/// Ask the kernel to start reading `len` bytes of `f` at `from` into the page
/// cache (`POSIX_FADV_WILLNEED`). It returns at once: the reads it starts
/// overlap, and a `pread` of those bytes then finds them or waits for them. A
/// hint only, so a failure is ignored. Linux; a no-op elsewhere.
pub(crate) fn fadvise_willneed(f: &File, from: u64, len: u64) {
    if len == 0 {
        return;
    }
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::io::AsRawFd;
        // SAFETY: a plain syscall on an fd `f` keeps open for the call.
        let _ = unsafe {
            libc::posix_fadvise(
                f.as_raw_fd(),
                from as libc::off_t,
                len as libc::off_t,
                libc::POSIX_FADV_WILLNEED,
            )
        };
    }
    #[cfg(not(target_os = "linux"))]
    let _ = (f, from);
}

/// Ask the kernel to drop `[from, to)` of `f` from the page cache
/// (`POSIX_FADV_DONTNEED`: clean pages only). Linux; a no-op elsewhere.
pub(crate) fn fadvise_dontneed(f: &File, from: u64, to: u64) -> io::Result<()> {
    if to <= from {
        return Ok(());
    }
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::io::AsRawFd;
        // SAFETY: a plain syscall on an fd `f` keeps open for the call.
        let rc = unsafe {
            libc::posix_fadvise(
                f.as_raw_fd(),
                from as libc::off_t,
                (to - from) as libc::off_t,
                libc::POSIX_FADV_DONTNEED,
            )
        };
        if rc != 0 {
            return Err(io::Error::from_raw_os_error(rc));
        }
    }
    #[cfg(not(target_os = "linux"))]
    let _ = f;
    Ok(())
}

/// One range to drop: the fd, `from`, `to`.
pub(crate) type DropJob = (Arc<File>, u64, u64);

/// Drop `jobs` from the page cache on the drop-behind thread, off the sync
/// path (the fsync's answer never waits for it). Best effort: a job the
/// thread cannot take is dropped.
pub(crate) fn drop_behind_async(jobs: Vec<DropJob>) {
    static TX: OnceLock<Mutex<std::sync::mpsc::Sender<Vec<DropJob>>>> = OnceLock::new();
    if jobs.is_empty() {
        return;
    }
    let tx = TX.get_or_init(|| {
        let (tx, rx) = std::sync::mpsc::channel::<Vec<DropJob>>();
        let spawned = std::thread::Builder::new()
            .name("queen-qlog-drop".into())
            .spawn(move || {
                while let Ok(jobs) = rx.recv() {
                    for (f, from, to) in jobs {
                        if let Err(e) = fadvise_dontneed(&f, from, to) {
                            tracing::debug!(target: "rsm", error = %e, "qlog drop-behind");
                        }
                    }
                }
            });
        if let Err(e) = spawned {
            tracing::warn!(target: "rsm", error = %e, "qlog drop-behind thread did not start");
        }
        Mutex::new(tx)
    });
    let _ = tx.lock_unpoisoned().send(jobs);
}

// ---------------------------------------------------------------------------
// Fsync: F_FULLFSYNC on macOS, fdatasync elsewhere
// ---------------------------------------------------------------------------

pub(crate) fn fsync_file(f: &File, mode: Fsync) -> io::Result<()> {
    match mode {
        Fsync::Off => Ok(()),
        Fsync::Data => f.sync_data(),
        Fsync::Full => full_fsync(f),
    }
}

#[cfg(target_os = "macos")]
fn full_fsync(f: &File) -> io::Result<()> {
    use std::os::unix::io::AsRawFd;
    // F_FULLFSYNC = 51. sync_all() on macOS is fsync(2), which does NOT flush
    // the drive's own cache; the durable barrier is F_FULLFSYNC.
    let rc = unsafe { libc_fcntl(f.as_raw_fd(), 51) };
    if rc == -1 {
        return f.sync_all();
    }
    Ok(())
}

#[cfg(target_os = "macos")]
extern "C" {
    #[link_name = "fcntl"]
    fn libc_fcntl(fd: i32, cmd: i32, ...) -> i32;
}

#[cfg(not(target_os = "macos"))]
fn full_fsync(f: &File) -> io::Result<()> {
    // fdatasync: still commits what reading the data back needs (size, block
    // allocation) but not mtime/ctime — with a preallocated run, a sync that
    // only overwrites existing blocks commits no journal transaction.
    f.sync_data()
}

/// Write zeros over `[from, to)` with positional writes (the file cursor is
/// untouched).
fn zero_fill(f: &File, from: u64, to: u64) -> io::Result<()> {
    static ZEROS: [u8; 64 * 1024] = [0u8; 64 * 1024];
    let mut at = from;
    while at < to {
        let n = ((to - at) as usize).min(ZEROS.len());
        f.write_all_at(&ZEROS[..n], at)?;
        at += n as u64;
    }
    Ok(())
}
