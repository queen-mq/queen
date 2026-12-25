//! The heed (LMDB) adapter, with the four pins of D9 — and, since Phase C, an
//! in-RAM write-back cache over the hot keyspaces.
//!
//! Every pin is implemented here and named at its implementation:
//!
//! | pin | where |
//! |---|---|
//! | 1 `MDB_NOSYNC` | [`HeedStore::open`] |
//! | 2 a read-transaction handle, never free-standing get/scan | [`HeedStore::read`] and [`ReadGuard`] |
//! | 3 `max_readers` ≥ the blocking pool, `MDB_READERS_FULL` a refusal | [`HeedStore::open`], [`map_err`] |
//! | 4 the map-size rule, `MDB_MAP_FULL` typed and counted | [`HeedStore::open`], [`HeedStore::map_usage`], [`err`] |
//!
//! And one rule that is not a pin but an invariant: I1 gives the apply thread
//! the ONLY write handle, and [`HeedStore::write`] enforces it with
//! `writer_out`. LMDB queues writers on a process-shared mutex that has no
//! timeout, so a second caller would block with no deadline, which is what
//! I15 forbids; it is refused with [`StoreError::WriterBusy`] instead.
//!
//! The environment is opened with `MDB_NOTLS` (heed's `WithoutTls`): an LMDB
//! read transaction takes a reader slot when it begins and gives it back when
//! it ends. In heed's default mode (`WithTls`) a slot stays on every thread
//! that ever read, and LMDB registers a pthread key whose destructor clears
//! that slot, in the lock file's mmap, when the thread exits. `mdb_env_close`
//! deletes the key and then unmaps the lock file, and nothing orders that
//! against a destructor that is already running: a thread that exited while
//! the store closed wrote to unmapped memory, and the process died of SIGSEGV
//! in `mdb_env_reader_dest` (the broker's test binaries, which open and close
//! hundreds of stores, 2026-10-13 to 11-19).
//!
//! What `MDB_NOTLS` costs is a turn on LMDB's reader mutex each time a read
//! transaction begins (R-06: 2.06/1.97/2.08 M gets/s at 1/4/8 threads, against
//! 2.10/8.18/9.96 M with thread-local slots). [`HeedStore::read`] does not pay
//! it: while every keyspace is in RAM (all of them, [`Keyspace::is_ram`]) it
//! opens no LMDB transaction at all. The ones left are the load at open, the
//! scrub and a checkpoint copy. [`HeedStore::read`]'s closure keeps pin 2: the
//! handle is borrowed for the length of one blocking call and cannot escape
//! it.
//!
//! # Phase C: RAM keyspaces over an LMDB checkpoint
//!
//! LMDB's per-op copy-on-write churn on the hot keyspaces was the measured
//! write floor (~34 MB/s on small-message shapes). In Phase C the per-queue
//! logs are the write-ahead log — every entry is written, payload-free, into
//! the queue logs it touches and fsynced before the answer — so LMDB no longer
//! has to carry the latest value of every hot row on every commit: for those
//! rows it is a CHECKPOINT store.
//!
//! - **RAM keyspaces** ([`Keyspace::is_ram`]: every keyspace since the final
//!   Phase C split) are served from one table each ([`RamTable`], in the
//!   container [`super::ram::layout`] picks), loaded IN FULL at
//!   [`HeedStore::open`] with no dirty key. A write mutates the table under
//!   the lock of the row's stripe and marks the key dirty (a dirty key whose
//!   value is absent is a delete). A read — from the apply thread's write
//!   handle, a shard writer or any read handle — sees the table LIVE.
//! - **LMDB-direct keyspaces** (none today) would be exactly what they were:
//!   rows in the open write transaction, committed on the §11.3 cadence.
//!
//! ## Commit semantics
//!
//! - [`super::Writes::commit`] (§11.3, `cycle(false)`) commits the LMDB
//!   transaction — the LMDB-direct keyspaces ONLY. RAM keys stay dirty.
//! - [`super::Writes::durable_commit`] (§11.4, `cycle(true)`; and every commit
//!   when the store is opened `sync_every_commit`) FIRST writes every dirty RAM
//!   key into the open transaction (its current value, or a delete), THEN
//!   commits and syncs. Since the apply thread is the only writer and calls it
//!   between entries, the LMDB image of the RAM keyspaces is a consistent
//!   checkpoint as of that call.
//!
//! So after a crash the RAM keyspaces — `meta` included, which is where
//! `applied_index` and `durable_index` live — reopen EXACTLY at the last
//! durable checkpoint, and the replicator replays the entries after
//! `durable_index` from the WAL. The LMDB-direct keyspaces can reopen AHEAD of
//! that index (a non-durable commit that reached the page cache survives a
//! `kill -9`), which the replay has to tolerate.
//!
//! ## Isolation
//!
//! RAM keyspaces are READ-UNCOMMITTED and live: a write by the apply thread is
//! visible to every reader at once, before any commit, and a reader can
//! observe an entry half-applied. LMDB-direct keyspaces keep their MVCC
//! snapshot semantics (a read handle sees the last commit before it opened).
//! A reader that mixes both — the planner — is correct because the batcher
//! folds every not-yet-applied entry into its overlay (§7.2).
//!
//! ## Abort does NOT roll RAM back
//!
//! [`super::Writes::abort`] and dropping a [`HeedWrite`] throw the LMDB
//! transaction away; they do not undo RAM writes, which stay dirty and reach
//! the next checkpoint. Nothing relies on the rollback: apply POISONS itself
//! on any failure and the process restarts, and recovery rebuilds from the
//! checkpoint plus the WAL. A durable cycle that fails puts the keys it had
//! taken back into the dirty sets, so nothing is ever silently dropped from
//! the next checkpoint.
//!
//! # Format 1: sealed values ([`super::integrity`])
//!
//! A RAM table holds every value in its STORED form, `value ‖ checksum`,
//! sealed once by `put_raw`; the checkpoint copies those bytes to LMDB as they
//! are, VERIFYING each one on the way (a value damaged in RAM never reaches
//! the file), and the load at open reads them back into the tables, verifying
//! every one (plus the key order and each B-tree's row count). The scrub walks
//! both. A read hands out the logical bytes only; it verifies the checksum
//! only with [`StoreOpts::verify_reads`] — the bytes it reads were sealed in
//! this process a moment ago, and two xxh3 passes per read were a measured
//! share of every planning lane. The first mismatch found at runtime poisons
//! the store ([`HeedStore::poisoned`]): from then on every read, write,
//! commit, checkpoint and copy refuses with it, so nothing more is served from,
//! or checkpointed over, a store known to be damaged.
//!
//! # The RAM tables ([`super::ram`])
//!
//! Each keyspace's container is picked by [`super::ram::layout`]: the
//! pid-keyed keyspaces live in a pid-indexed table striped over many locks,
//! the rest in one B-tree each. Reads copy small values out under the table's
//! read lock (or decode them there, [`super::Reads::get_with`]) rather than
//! sharing them, so the writer can rewrite a value in its own allocation.
//!
//! # Concurrent writers ([`ShardWrite`])
//!
//! Besides the one write handle, any number of shard writers
//! ([`HeedStore::shard_writer`]) may write the RAM tables at once, each a
//! DIFFERENT set of keys: every mutation happens under the lock of the stripe
//! or table that holds the row, dirty set included. The checkpoint cut is
//! taken with no shard writer alive — the sharded apply's coordinator joins
//! its shards before it commits — and a debug build asserts it.

use std::cell::{Cell, RefCell};
use std::io::Write as _;
use std::ops::Bound;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};

use heed::types::Bytes;
use heed::{Database, Env, EnvFlags, EnvOpenOptions, RwTxn, WithoutTls};

use super::integrity::{
    self, CorruptHook, Mismatch, ScrubCursor, ScrubPhase, ScrubReport, StoreFormat, CHECKSUM_LEN,
    FORMAT_KEY,
};
pub(crate) use super::ram::RamKey;
use super::ram::{
    range_is_walkable, Arena, DirtyMap, EvictPos, Evicted, PooledBuf, Probe, RamTable, RamVal,
    RepackPos, Repacked, ScanBuf, DIRTY_ENTRY_OVERHEAD, ROW_OVERHEAD,
};
use super::sigbus::{self, MapWatch};
use super::{
    CheckpointCut, EntryGate, Keyspace, MapUsage, Result, Scope, Store, StoreError, StoreMetrics,
    StoreOpts, UpsertFn, MAX_DBS,
};

/// Every keyspace's checksum seed, by slot ([`integrity::seeds`]).
type Seeds = [u64; Keyspace::ALL.len()];

/// The unit the map size is rounded up to. A multiple of every page size this
/// broker runs on (4 KiB on x86-64 Linux, 16 KiB on Apple silicon), so the
/// rule never hands LMDB a size it silently rounds down.
pub const MAP_ROUND: usize = 1 << 16;

/// How many rows a RAM scan copies out ([`ScanBuf`]) under the table's locks
/// at a time. The callback NEVER runs under a lock, so a slow callback cannot
/// stall the writers, and a callback that reads — or, on a write handle,
/// writes — the same keyspace cannot deadlock against it (`std`'s `RwLock` may
/// block a recursive read behind a waiting writer).
const RAM_SCAN_CHUNK: usize = 256;

/// [`ram_scan`]'s chunks grow from [`RAM_SCAN_FIRST`] rows to this many: a
/// scan whose callback stops after a few rows copies few, and a long walk (the
/// digest, a retention round) pays a dense table's per-window locks once per
/// thousand rows rather than once per sixty-four.
const RAM_SCAN_MAX_CHUNK: usize = 1024;
const RAM_SCAN_FIRST: usize = 64;

thread_local! {
    /// Pin 2. True while this thread is inside [`HeedStore::read`]: a nested
    /// read is refused before it begins ([`StoreError::NestedRead`]).
    static READ_OPEN: Cell<bool> = const { Cell::new(false) };
    /// Per-thread sampling counter for updating [`HeedStore::avg_val`] and
    /// [`HeedStore::cache_over_cap`] with near-zero hot-path overhead.
    static CACHE_SAMPLE_TICK: Cell<u16> = const { Cell::new(0) };
}

/// Sets the thread's "a read is open" flag and clears it on the way out,
/// including on a panic — a poisoned flag would refuse every later read on
/// that worker.
struct ReadGuard;

impl ReadGuard {
    fn acquire(metrics: &StoreMetrics) -> Result<ReadGuard> {
        if READ_OPEN.with(|c| c.get()) {
            StoreMetrics::inc(&metrics.nested_read, 1);
            return Err(StoreError::NestedRead);
        }
        READ_OPEN.with(|c| c.set(true));
        Ok(ReadGuard)
    }
}

impl Drop for ReadGuard {
    fn drop(&mut self) {
        READ_OPEN.with(|c| c.set(false));
    }
}

/// Map an LMDB error to the store's vocabulary AND count it. Pins 2, 3 and 4
/// live in the three named arms: none is a panic, none is an anonymous string,
/// and each raises the metric §11.8 and `Status` report it by.
///
/// It is a free function taking the store so that every call site can pass it
/// as `|e| err(store, e)`: the map usage it needs is only read when something
/// actually failed, never on the hot path of a `get`.
pub(crate) fn err(store: &HeedStore, e: heed::Error) -> StoreError {
    let m = &store.metrics;
    match e {
        heed::Error::Mdb(heed::MdbError::MapFull) => {
            let u = store.map_usage();
            StoreMetrics::inc(&m.map_full, 1);
            StoreError::MapFull {
                used_bytes: u.used_bytes,
                map_bytes: u.map_bytes,
            }
        }
        heed::Error::Mdb(heed::MdbError::ReadersFull) => {
            StoreMetrics::inc(&m.readers_full, 1);
            StoreError::ReadersFull {
                max_readers: store.max_readers,
            }
        }
        // Pin 2's LMDB-side symptom. It should be unreachable — [`ReadGuard`]
        // refuses first — so if it ever arrives it means a read transaction
        // was opened outside this adapter.
        heed::Error::Mdb(heed::MdbError::BadRslot) => {
            StoreMetrics::inc(&m.nested_read, 1);
            StoreError::NestedRead
        }
        // The one code LMDB raises to say the environment is DEAD ("update of
        // meta page failed or environment had fatal error"). Every later
        // transaction answers it too, so it must never fall into the anonymous
        // arm below, where it would be neither retryable nor fatal and the
        // apply thread would carry on against a store that can no longer
        // commit.
        heed::Error::Mdb(heed::MdbError::Panic) => StoreError::EnvDead {
            detail: heed::MdbError::Panic.to_string(),
        },
        heed::Error::Io(io) => StoreError::Io(io.to_string()),
        other => StoreError::Mdb(other.to_string()),
    }
}

// ---------------------------------------------------------------------------
// RAM keyspaces (Phase C): the tables are in `super::ram`
// ---------------------------------------------------------------------------

/// Hand out, borrowed for as long as the handle that owns `arena`, the bytes
/// the arena keeps for one read ([`Arena::hold`]).
///
/// This is how `get_raw` keeps its `Option<&[u8]>` signature over a RAM row
/// that a writer can replace or delete at any moment: the reader owns a copy
/// (or a reference) of the value it was given.
#[inline]
fn arena_slice(_arena: &RefCell<Arena>, p: *const [u8]) -> &[u8] {
    // SAFETY: `p` points into bytes `arena` keeps — a block it allocated and
    // never moves, or the heap allocation of an `Arc` it holds (an `Arc`'s
    // pointee never moves). The arena only ever lets go of them when (a) the
    // handle that owns it is dropped, or (b) a `&mut self` method of the handle
    // clears it through `RefCell::get_mut`. Both need every `&self` borrow of
    // the handle to have ended, and the returned slice is bounded by exactly
    // such a borrow (the lifetime of `_arena` here), so it can never outlive
    // the bytes.
    unsafe { &*p }
}

// ---------------------------------------------------------------------------
// The store
// ---------------------------------------------------------------------------

/// `QUEEN_RAFT_CHECKPOINT_FLUSH_STEP_MB` (default 8; 0 = off): write a
/// checkpoint out in steps of this many megabytes of `data.mdb` before its
/// sync ([`HeedStore::flush_in_steps`]). Linux only.
///
/// A checkpoint's commit leaves all its pages in the page cache, and the
/// environment sync then hands them to the device in one go: tens of megabytes
/// at the default cadence. While the device works through them, every other
/// sync on the same filesystem waits behind them, the raft log's among them:
/// its `fdatasync` took 20 to 130 ms instead of one or two for as long as the
/// checkpoint's lasted (three 16-vCPU machines, 1M msg/s, 2026-10-10), on
/// every node at once, and nothing committed meanwhile. Written a range at a
/// time, the device never holds more than one range's pages, and another sync
/// waits for that much.
///
/// 8 MB is the measured choice (one voter, 900,000 msg/s, 2026-10-12): the
/// checkpoint's own sync fell from 21-35 ms to 0.5-1 ms and the push p99 from
/// 41.5 to 18.7 ms; with steps of 32 MB the p99 was 46 ms. The walk covers the
/// whole file, so it costs one call for every 8 MB of `data.mdb` at each
/// checkpoint, written or not.
// Read once, and node-local: how a checkpoint is flushed (I2).
#[allow(clippy::disallowed_methods)]
static CKPT_FLUSH_STEP: std::sync::LazyLock<u64> = std::sync::LazyLock::new(|| {
    crate::config::env_u64("QUEEN_RAFT_CHECKPOINT_FLUSH_STEP_MB").unwrap_or(8) << 20
});

/// `QUEEN_RAFT_CHECKPOINT_TXNS` (default `log`): `whole` writes the `txns`
/// rows into the checkpoint with their hash lists, as earlier builds did;
/// anything else leaves the hashes in the queue log, where every message
/// record holds them already, and the boot refills them
/// ([`HeedStore::txns_without_hashes_in_checkpoint`]).
// Read once, and node-local: what a checkpoint leaves to the queue log (I2).
#[allow(clippy::disallowed_methods)]
static CKPT_TXNS_WITHOUT_HASHES: std::sync::LazyLock<bool> = std::sync::LazyLock::new(|| {
    !matches!(
        std::env::var("QUEEN_RAFT_CHECKPOINT_TXNS")
            .unwrap_or_default()
            .trim()
            .to_ascii_lowercase()
            .as_str(),
        "whole"
    )
});

/// Where a repack pass is ([`HeedStore::repack_step`]): the keyspace, the
/// place in its table, and what the pass has copied so far.
#[derive(Default)]
pub struct RepackCursor {
    /// Index into [`Keyspace::ALL`].
    ks: usize,
    pos: RepackPos,
    /// Rows and value bytes copied by this pass.
    pub rows: u64,
    pub bytes: u64,
}

pub struct HeedStore {
    env: Env<WithoutTls>,
    /// Indexed by [`Keyspace::slot`].
    dbs: Vec<Database<Bytes, Bytes>>,
    /// Indexed by [`Keyspace::slot`]; `Some` exactly for the RAM keyspaces
    /// ([`Keyspace::is_ram`]). See the module header.
    ram: Vec<Option<RamTable>>,
    dir: PathBuf,
    metrics: StoreMetrics,
    /// Writes followed for a move between groups ([`super::watch`]).
    watches: std::sync::Arc<super::watch::WriteWatches>,
    /// What a move wrote ([`super::Writes::note_arrival`]), one pid per block
    /// of the retention scanner: bounded by the blocks when nobody reads it.
    arrivals: std::sync::Mutex<std::collections::BTreeMap<u64, u64>>,
    max_key: usize,
    /// [`super::StoreOpts::pid_floor`].
    pid_floor: u64,
    max_readers: u32,
    sync_every_commit: bool,
    /// Every keyspace is RAM ([`Keyspace::is_ram`], true since Phase C). Then
    /// the write handle holds NO LMDB transaction between durable points —
    /// nothing but a checkpoint writes LMDB — and a checkpoint can be written
    /// on another thread ([`Store::write_cut`]) while apply carries on.
    all_ram: bool,
    /// I1/I15. True while a [`HeedWrite`] is out. LMDB serializes writers on a
    /// process-shared mutex with NO timeout and no typed error, so a second
    /// caller must never reach it: [`HeedStore::write`] refuses first, and the
    /// handle clears the flag when it drops.
    writer_out: AtomicBool,
    /// The entry boundaries of the RAM keyspaces ([`EntryGate`]).
    gate: EntryGate,
    /// The store format ([`integrity`]): format 1 carries a checksum in every
    /// value; a legacy (format 0) store runs unverified.
    format: StoreFormat,
    /// `format.checksummed()`, read on every value access.
    checksummed: bool,
    /// [`StoreOpts::verify_reads`]: every RAM read verifies its value's
    /// checksum, not only the checkpoint, the load and the scrub.
    verify_reads: bool,
    /// Every keyspace's checksum seed, by slot.
    seeds: Seeds,
    /// Shard writers alive ([`HeedStore::shard_writer`]). A checkpoint cut is
    /// taken with none (the contract of [`ShardWrite`]); debug builds assert
    /// it.
    shards: AtomicUsize,
    /// Set by the first corrupt value found at RUNTIME ([`HeedStore::poisoned`]):
    /// from then on every read, write, checkpoint and copy answers `poison`,
    /// so a node never serves a store it knows to be damaged.
    poisoned: AtomicBool,
    poison: OnceLock<StoreError>,
    /// Called once, with that first corruption ([`StoreOpts::on_corrupt`]).
    on_corrupt: Option<CorruptHook>,
    /// What a bus error inside a walk of `data.mdb` prints ([`sigbus`]).
    sigbus: sigbus::Notice,
    /// TEST ONLY. Set by [`HeedStore::fail_next_sync`]: the next environment
    /// sync answers as a failing `fsync` does. A durable point whose sync
    /// fails is the one condition §11.4 cannot be checked against on real
    /// hardware without a broken disk, and it is the condition that decides
    /// whether the store's error taxonomy has a slot for "the durable point
    /// did not happen".
    #[cfg(test)]
    fail_sync: AtomicBool,
    /// TEST ONLY ([`StoreOpts::txns_without_hashes`]): force the checkpoint's
    /// form of the `txns` rows, whatever the process-wide dedup mode and the
    /// cluster version say.
    #[cfg(test)]
    txns_without_hashes: Option<bool>,
    /// [`StoreOpts::qlog_holds_hashes`].
    qlog_holds_hashes: bool,
    /// Phase 5, by keyspace slot: the table is a CACHE of LMDB
    /// ([`Keyspace::cacheable`] and [`StoreOpts::cache`]; [`super::ram`]'s
    /// "Partial tables").
    partial: Vec<bool>,
    /// By slot: a cache that holds EVERY row of its keyspace — loaded whole
    /// at open, nothing dropped since. Its miss is no row, read from nowhere,
    /// and its scans read RAM only, as a full table's. Cleared for good
    /// before its first eviction, and read AFTER a probe found nothing, so a
    /// reader that missed a dropped row sees it cleared.
    complete: Vec<AtomicBool>,
    /// Checkpoint cuts settled (written, or handed back to the dirty sets). A
    /// miss caches what it read from LMDB only when none settled since the
    /// read began: a settle is what lets a row LMDB just took be dropped, and
    /// a slow miss must not put back the row it replaced.
    settled: AtomicU64,
    /// [`StoreOpts::cache_bytes`] (0: no limit), changed at runtime by
    /// [`HeedStore::set_cache_budget`].
    cache_budget: AtomicU64,
    /// Per-keyspace EMA of stored value length (bytes), updated from writes,
    /// fills, and eviction sweeps so [`HeedStore::cache_used`] reflects real
    /// value sizes before the first eviction sweep.
    avg_val: Vec<AtomicU64>,
    /// True when this store's process-wide cache usage exceeds its effective
    /// budget (for budgets ≥ 1 MiB); checked on cold misses so scans stop
    /// filling clean rows while a slow checkpoint or eviction is catching up.
    cache_over_cap: AtomicBool,
    /// The eviction sweeps ([`HeedStore::trim_cache`]).
    evictor: Mutex<Evictor>,
    /// This store's share of the process's cache budget.
    cache_slot: CacheSlot,
    /// Linux `data.mdb` mmap `(addr, len)` for toggling `MADV_RANDOM` (live
    /// point lookups: 4 KB reads instead of 128 KB kernel read-ahead) vs
    /// `MADV_NORMAL` (bulk sequential scans like consumer-group loads).
    #[cfg(target_os = "linux")]
    map_range: Option<(usize, usize)>,
    #[cfg(target_os = "linux")]
    madv_random: AtomicBool,
    #[cfg(target_os = "linux")]
    seq_scans: AtomicUsize,
    #[cfg(target_os = "linux")]
    madv_lock: Mutex<()>,
}

/// Keeps `data.mdb`'s mmap in `MADV_NORMAL` for the lifetime of a bulk
/// sequential scan (e.g. consumer-group loading), then restores `MADV_RANDOM`
/// once the last concurrent scan finishes.
pub struct SeqHintGuard<'a> {
    #[cfg(target_os = "linux")]
    store: &'a HeedStore,
    #[cfg(not(target_os = "linux"))]
    _store: std::marker::PhantomData<&'a HeedStore>,
}

impl Drop for SeqHintGuard<'_> {
    fn drop(&mut self) {
        #[cfg(target_os = "linux")]
        self.store.end_sequential_hint();
    }
}

/// Parse `/proc/self/maps` text for the largest mapping whose pathname equals
/// `want`. Anonymous mappings have only five fields, so every non-matching or
/// short line is skipped rather than aborting the scan.
#[cfg(any(target_os = "linux", test))]
pub(super) fn parse_proc_maps_for_path(maps: &str, want: &str) -> Option<(usize, usize)> {
    let mut best: Option<(usize, usize)> = None;
    for line in maps.lines() {
        // Format: start-end perms offset dev inode [pathname...]
        let mut parts = line.splitn(6, ' ');
        let Some(range) = parts.next() else {
            continue;
        };
        let Some(_perms) = parts.next() else {
            continue;
        };
        let Some(_off) = parts.next() else {
            continue;
        };
        let Some(_dev) = parts.next() else {
            continue;
        };
        let Some(_ino) = parts.next() else {
            continue;
        };
        let Some(path) = parts.next().map(str::trim) else {
            continue;
        };
        if path != want {
            continue;
        }
        let Some((s, e)) = range.split_once('-') else {
            continue;
        };
        let (Ok(start), Ok(end)) = (usize::from_str_radix(s, 16), usize::from_str_radix(e, 16))
        else {
            continue;
        };
        if end > start {
            let len = end - start;
            if best.is_none_or(|(_, blen)| len > blen) {
                best = Some((start, len));
            }
        }
    }
    best
}

/// Discover the `(addr, len)` of `dir/data.mdb`'s mmap VMA from
/// `/proc/self/maps` so `HeedStore` can toggle `MADV_RANDOM` / `MADV_NORMAL`
/// without affecting sequential `qlog` I/O.
#[cfg(target_os = "linux")]
fn find_data_mdb_map(dir: &Path) -> Option<(usize, usize)> {
    let raw_path = dir.join("data.mdb");
    let canon = std::fs::canonicalize(&raw_path).unwrap_or(raw_path);
    let want = canon.to_str()?;
    let maps = std::fs::read_to_string("/proc/self/maps").ok()?;
    parse_proc_maps_for_path(&maps, want)
}

/// A short-lived LMDB read transaction reused across one bounded warm batch
/// (never across a full read/scan call, so it never pins pages across
/// checkpoints). Reopens if a checkpoint cut settled since it opened so
/// `t.fill`'s settle tag stays current.
struct WarmTxn<'s> {
    store: &'s HeedStore,
    txn: Option<(u64, heed::RoTxn<'s, WithoutTls>)>,
}

impl<'s> WarmTxn<'s> {
    fn new(store: &'s HeedStore) -> WarmTxn<'s> {
        WarmTxn { store, txn: None }
    }

    fn load_into(&mut self, ks: Keyspace, key: &[u8]) -> Result<Option<RamVal>> {
        let Some(t) = self.store.ram(ks) else {
            return Ok(None);
        };
        match t.probe(key, |v| self.store.logical(ks, key, v).map(RamVal::from)) {
            Probe::Hit(Ok(v)) => return Ok(Some(v)),
            Probe::Hit(Err(m)) => {
                return Err(self.store.corrupt_found(integrity::mismatch_error(
                    ks,
                    key,
                    m,
                    "by a read",
                )));
            }
            Probe::Gone => return Ok(None),
            Probe::Miss if !self.store.is_partial(ks) || self.store.is_complete(ks) => {
                return Ok(None);
            }
            Probe::Miss => {}
        }
        StoreMetrics::inc(&self.store.metrics.cache_misses, 1);
        let now_settled = self.store.settled.load(Ordering::Acquire);
        let need_open = match &self.txn {
            Some((tag, _)) => *tag != now_settled,
            None => true,
        };
        if need_open {
            // Drop any older transaction before opening a new one.
            self.txn = None;
            let tag = self.store.settled.load(Ordering::Acquire);
            let txn = self.store.env.read_txn().map_err(|e| err(self.store, e))?;
            self.txn = Some((tag, txn));
        }
        let (seen, txn) = self.txn.as_ref().expect("opened above");
        let seen = *seen;
        let stored = {
            let _watch = MapWatch::new(&self.store.sigbus);
            self.store
                .db(ks)
                .get(txn, key)
                .map_err(|e| err(self.store, e))?
        };
        let Some(stored) = stored else {
            return Ok(None);
        };
        let logical = RamVal::from(self.store.open_value(ks, key, stored)?);
        let stored_len = stored.len();
        #[cfg(test)]
        run_hook(&AFTER_MISS_READ);
        if self.store.should_fill_cache() {
            let val = RamVal::from(stored);
            if t.fill(key, val, || {
                self.store.settled.load(Ordering::Acquire) == seen
            }) {
                self.store.note_cached_val(ks, stored_len);
            }
        }
        Ok(Some(logical))
    }
}

/// Where the eviction sweeps are: one position per keyspace slot and the next
/// keyspace to sweep.
struct Evictor {
    pos: Vec<EvictPos>,
    next: usize,
}

/// A cached keyspace's mean value size before anything measured it.
const DEFAULT_AVG_VAL: u64 = 128;

/// Maximum number of `sync_file_range` barriers [`HeedStore::flush_in_steps`]
/// issues per checkpoint. On small stores (≤ 2 GiB at the default 8 MiB step)
/// every step stays 8 MiB; on 100 GiB stores with scattered dirty leaves this
/// avoids >12,000 sequential QD=1 disk barriers per checkpoint.
const MAX_FLUSH_STEPS: u64 = 256;

/// Step size [`HeedStore::flush_in_steps`] uses for a `data.mdb` of `len`
/// bytes given `QUEEN_RAFT_CHECKPOINT_FLUSH_STEP_MB` (`step` bytes).
#[cfg(any(target_os = "linux", test))]
pub(super) fn effective_flush_step(step: u64, len: u64) -> u64 {
    if step == 0 || len == 0 {
        return step;
    }
    step.max(len.div_ceil(MAX_FLUSH_STEPS))
}

/// Effective store-cache budget given the configured `budget` (`0` = unlimited),
/// all open stores' estimated cache bytes `all_used`, the process's `rss` and
/// `limit` (`0` = guard off), `level` (`LEVEL_OK`/`LEVEL_SOFT`/`LEVEL_HARD`),
/// and `soft_pct` (default 70).
///
/// Below `LEVEL_SOFT`, the cache shrinks smoothly once non-cache anonymous
/// memory plus the cache would approach 5 percentage points below `soft_pct`
/// (e.g. 65% = 52 GiB on an 80 GiB node), preserving OS page cache for
/// `data.mdb`. At `LEVEL_SOFT` it drops to at most a quarter of `budget` (and
/// never above remaining room); at `LEVEL_HARD` it drops to 1 byte so every
/// clean row is evicted immediately.
pub(crate) fn effective_cache_budget_for(
    budget: u64,
    all_used: u64,
    rss: u64,
    limit: u64,
    level: u8,
    soft_pct: u64,
) -> u64 {
    if budget == 0 || limit == 0 {
        return budget;
    }
    if level >= crate::memguard::LEVEL_HARD {
        return 1;
    }
    let target_pct = soft_pct.saturating_sub(5).max(1);
    let target = (u128::from(limit) * u128::from(target_pct) / 100) as u64;
    let non_cache = rss.saturating_sub(all_used);
    let room = target.saturating_sub(non_cache);
    let floor = (64u64 << 20).min(budget).max(1);
    if level >= crate::memguard::LEVEL_SOFT {
        let soft_cap = (budget / 4).max(floor);
        return room.min(soft_cap).max(1);
    }
    room.min(budget).max(floor)
}

/// Where a miss gets its LMDB snapshot: a FRESH read transaction for each,
/// which sees every commit before it, so the row it reads is current
/// ([`super::ram`]'s "Partial tables").
///
/// Keeping one per read handle while no cut settled is sound — a cut's keys
/// stay visible in RAM from before its commit until its settle — and takes
/// LMDB's reader-table mutex (`MDB_NOTLS`) once instead of once a miss. It
/// made cold pushes 12 times slower on 3 VMs (2026-12-17: 81k pushes a minute
/// against 1.64M, 1M partitions, a 256 MB cache): every read then held a
/// reader slot and a snapshot for its whole call, with up to 512 blocking
/// threads reading at once. The type stays the one place a miss's snapshot
/// comes from (`a_kept_miss_snapshot_is_not_read_after_a_cut_settles` holds
/// any reuse to the settle rule).
pub(crate) struct MissTxn<'s> {
    _store: std::marker::PhantomData<&'s HeedStore>,
}

impl<'s> MissTxn<'s> {
    pub(crate) fn new() -> MissTxn<'s> {
        MissTxn {
            _store: std::marker::PhantomData,
        }
    }

    /// `f` over a fresh read transaction and the settle count read before it
    /// opened (the `seen` a fill of what it read is checked against).
    fn with<R>(
        &self,
        store: &'s HeedStore,
        f: impl FnOnce(&heed::RoTxn<'s, WithoutTls>, u64) -> Result<R>,
    ) -> Result<R> {
        let tag = store.settled.load(Ordering::Acquire);
        let txn = store.env.read_txn().map_err(|e| err(store, e))?;
        f(&txn, tag)
    }
}

/// TEST ONLY: a hook a test arms for this thread ([`AFTER_MISS_READ`]).
#[cfg(test)]
pub(crate) type Hook = std::cell::RefCell<Option<Box<dyn FnOnce()>>>;

#[cfg(test)]
thread_local! {
    /// TEST ONLY: run once on this thread between a miss's LMDB read and its
    /// fill — the window in which a newer row can land, settle and be dropped.
    pub(crate) static AFTER_MISS_READ: Hook = const { std::cell::RefCell::new(None) };
    /// TEST ONLY: run once on this thread between a merged scan chunk's LMDB
    /// read and its look into RAM — the window in which a cut can settle.
    pub(crate) static AFTER_SCAN_READ: Hook = const { std::cell::RefCell::new(None) };
}

/// TEST ONLY: run a hook a test armed, once.
#[cfg(test)]
fn run_hook(hook: &'static std::thread::LocalKey<Hook>) {
    if let Some(f) = hook.with(|h| h.borrow_mut().take()) {
        f();
    }
}

/// Every open store's cached bytes, by store: the stores of one process (one
/// per namespace group) share the one budget ([`StoreOpts::cache_bytes`]),
/// each trimming its share in proportion to what it holds.
static CACHES: Mutex<Vec<(u64, u64)>> = Mutex::new(Vec::new());
static CACHE_IDS: AtomicU64 = AtomicU64::new(1);

/// A store's entry in [`CACHES`], let go of with the store.
struct CacheSlot(u64);

impl CacheSlot {
    fn new() -> CacheSlot {
        let id = CACHE_IDS.fetch_add(1, Ordering::Relaxed);
        CACHES
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push((id, 0));
        CacheSlot(id)
    }

    /// Record what this store's cache holds; answer what every store's
    /// holds together.
    fn report(&self, used: u64) -> u64 {
        let mut all = CACHES.lock().unwrap_or_else(PoisonError::into_inner);
        let mut total = 0u64;
        for e in all.iter_mut() {
            if e.0 == self.0 {
                e.1 = used;
            }
            total = total.saturating_add(e.1);
        }
        total
    }
}

impl Drop for CacheSlot {
    fn drop(&mut self) {
        CACHES
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .retain(|e| e.0 != self.0);
    }
}

impl HeedStore {
    /// See [`super::Writes::note_arrival`].
    fn note_arrival(&self, pid: u64) {
        self.arrivals
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(pid / crate::rsm::retention_due::BLOCK, pid);
    }

    /// The writes followed for a move between groups ([`super::watch`]).
    pub fn watches(&self) -> &std::sync::Arc<super::watch::WriteWatches> {
        &self.watches
    }

    /// Open (or create) the store under `dir`.
    ///
    /// `dir` is the `store/` directory of the live state directory
    /// (`$QUEEN_RAFT_DIR/sm-<index>-<term>/store/`, §11.1). The map size comes
    /// from the rule of §11.8 ([`StoreOpts::map_size_for`]) applied to what the
    /// data file already holds, so a store that has grown reopens with room to
    /// apply what the Raft log still holds.
    ///
    /// Every RAM keyspace is then read IN FULL into its [`RamTable`] (one read
    /// transaction), which is the checkpoint the WAL replays on top of.
    ///
    /// Format 1 ([`integrity`]): that load VERIFIES every value, the key order
    /// and each B-tree's row count, so a damaged store refuses to open with a
    /// [`StoreError::CorruptValue`] naming the keyspace and the key. A new
    /// store is created in format 1; a legacy one is migrated first
    /// ([`StoreOpts::migrate_legacy`]) or opened unverified with one warning;
    /// [`StoreOpts::verify_at_open`] scrubs the whole image before the load.
    pub fn open(dir: &Path, opts: &StoreOpts) -> Result<HeedStore> {
        std::fs::create_dir_all(dir)
            .map_err(|e| StoreError::Io(format!("{}: {e}", dir.display())))?;
        // A file shorter than its B-tree faults wherever LMDB first touches a
        // missing page, most often right here: the open or the load.
        let notice = sigbus::Notice::for_dir(dir);
        let _watch = MapWatch::new(&notice);

        // LMDB does not pre-allocate the map: with no `MDB_WRITEMAP` the data
        // file is exactly the pages in use, so its length is what the rule
        // needs and no environment has to be opened to learn it.
        let used = std::fs::metadata(dir.join("data.mdb"))
            .map(|m| m.len())
            .unwrap_or(0);
        let map_bytes = opts.map_size_for(used, MAP_ROUND);

        let mut o = EnvOpenOptions::new().read_txn_without_tls();
        o.map_size(map_bytes);
        o.max_dbs(MAX_DBS);
        o.max_readers(opts.max_readers);
        let flags = if opts.sync_every_commit {
            EnvFlags::empty()
        } else {
            // PIN 1. `MDB_NOSYNC`, never `MDB_NOMETASYNC` (measured: 87% of
            // the rate, 1.8× the kernel writes, a 123 ms store-commit p99 —
            // R-05). The Raft log is the write-ahead log; the store reaches
            // the platter at a durable point (§11.4) and nowhere else.
            EnvFlags::NO_SYNC
        };
        // SAFETY: heed marks `flags` unsafe because some LMDB flags change the
        // durability contract. That is exactly the point: §11.4 decides when
        // bytes reach the platter, not every commit.
        unsafe { o.flags(flags) };

        let env: Env<WithoutTls> = unsafe { o.open(dir) }.map_err(|e| match e {
            heed::Error::EnvAlreadyOpened => StoreError::Io(format!(
                "{} is already open in this process (one store per data dir)",
                dir.display()
            )),
            other => StoreError::Mdb(format!("open {}: {other}", dir.display())),
        })?;

        // Everything below can refuse (a damaged store refuses to open), and
        // an environment that is merely dropped is not guaranteed to have let
        // go of the path before the caller retries: close it and wait.
        match Self::open_env(env.clone(), dir, opts, notice) {
            Ok(store) => Ok(store),
            Err(e) => {
                env.prepare_for_closing().wait();
                Err(e)
            }
        }
    }

    /// [`HeedStore::open`] from the open environment on: the keyspaces, the
    /// format, the migration, the scrub and the verified load.
    fn open_env(
        env: Env<WithoutTls>,
        dir: &Path,
        opts: &StoreOpts,
        sigbus: sigbus::Notice,
    ) -> Result<HeedStore> {
        let seeds = integrity::seeds();
        #[cfg(test)]
        let (create_legacy, fail_migration) = (opts.create_legacy, opts.fail_migration);
        #[cfg(not(test))]
        let (create_legacy, fail_migration) = (false, false);

        let mut w = env
            .write_txn()
            .map_err(|e| StoreError::Mdb(format!("open write txn: {e}")))?;
        let mut dbs = Vec::with_capacity(Keyspace::ALL.len());
        for ks in Keyspace::ALL {
            let db = env
                .create_database::<Bytes, Bytes>(&mut w, Some(ks.name()))
                .map_err(|e| StoreError::Mdb(format!("create {}: {e}", ks.name())))?;
            dbs.push(db);
        }
        // Format 1: what this store is — and a NEW store's format row, in the
        // same transaction that creates its keyspaces.
        let mut format = detect_format(&mut w, &dbs, &seeds, create_legacy)?;
        w.commit()
            .map_err(|e| StoreError::Mdb(format!("commit keyspaces: {e}")))?;
        // The keyspace table itself is durable before anything else runs.
        env.force_sync()
            .map_err(|e| StoreError::Mdb(format!("sync keyspaces: {e}")))?;

        if format == StoreFormat::Legacy && opts.migrate_legacy && !create_legacy {
            match migrate_to_v1(&env, &dbs, &seeds, fail_migration) {
                Migration::Done(rows) => {
                    format = StoreFormat::V1;
                    tracing::warn!(
                        target: "rsm",
                        dir = %dir.display(),
                        rows,
                        "store: migrated a format-0 store (no value checksums) to format 1; \
                         every value is verified from now on, and a build before format 1 \
                         can no longer open it",
                    );
                }
                // It lost its format row (never re-sealed), or the migration
                // landed without its sync.
                Migration::Refused(e) => return Err(e),
                Migration::NotDone(e) => tracing::warn!(
                    target: "rsm",
                    dir = %dir.display(),
                    error = %e,
                    "store: the migration to format 1 did not happen; the store stays format 0",
                ),
            }
        }

        if opts.verify_at_open {
            let report = {
                let r = env
                    .read_txn()
                    .map_err(|e| StoreError::Mdb(format!("open scrub txn: {e}")))?;
                scrub_image(&r, &dbs, format, &seeds, "by the scrub at open")
            };
            match &report.first_corrupt {
                None => tracing::info!(
                    target: "rsm",
                    dir = %dir.display(),
                    format = format.version(),
                    keyspaces = report.keyspaces,
                    rows = report.rows,
                    bytes = report.bytes,
                    "store: QUEEN_STORE_VERIFY: every row verified",
                ),
                Some(first) => tracing::error!(
                    target: "rsm",
                    dir = %dir.display(),
                    format = format.version(),
                    rows = report.rows,
                    corrupt = report.corrupt,
                    first = %first,
                    "store: QUEEN_STORE_VERIFY: the store is damaged",
                ),
            }
            report.into_result()?;
        }

        // Phase C: load the checkpoint of every RAM keyspace, VERIFYING it
        // (format 1). No key is dirty afterwards — the RAM image IS the LMDB
        // image, sealed values included.
        let mut ram: Vec<Option<RamTable>> = (0..dbs.len()).map(|_| None).collect();
        // Phase 5: the cached keyspaces load whole when they fit in half the
        // cache budget (or there is none), and are then complete; otherwise
        // none of their rows is loaded, and each is read when first asked for.
        let partial: Vec<bool> = Keyspace::ALL
            .iter()
            .map(|ks| opts.cache && ks.cacheable())
            .collect();
        let complete: Vec<AtomicBool> = (0..dbs.len()).map(|_| AtomicBool::new(false)).collect();
        let mut avg_val: Vec<u64> = vec![DEFAULT_AVG_VAL; dbs.len()];
        let lazy;
        {
            let r = env
                .read_txn()
                .map_err(|e| StoreError::Mdb(format!("open load txn: {e}")))?;
            let mut on_disk = 0u64;
            for ks in Keyspace::ALL {
                if partial[ks.slot()] {
                    let st = dbs[ks.slot()]
                        .stat(&r)
                        .map_err(|e| StoreError::Mdb(format!("stat {}: {e}", ks.name())))?;
                    on_disk += (st.leaf_pages + st.overflow_pages) as u64 * u64::from(st.page_size);
                }
            }
            lazy = opts.cache_bytes > 0 && on_disk > opts.cache_bytes / 2;
            if partial.iter().any(|p| *p) {
                tracing::info!(
                    target: "rsm",
                    dir = %dir.display(),
                    cached_keyspaces_on_disk = on_disk,
                    cache_bytes = opts.cache_bytes,
                    loaded = !lazy,
                    "store: the cached keyspaces are {}",
                    if lazy {
                        "read from LMDB as they are asked for"
                    } else {
                        "loaded whole"
                    },
                );
            }
            for ks in Keyspace::ALL {
                if !ks.is_ram() {
                    continue;
                }
                if partial[ks.slot()] && lazy {
                    ram[ks.slot()] = Some(RamTable::new(ks));
                    continue;
                }
                let rows = load_keyspace(&r, dbs[ks.slot()], ks, format, seeds[ks.slot()])?;
                if partial[ks.slot()] {
                    complete[ks.slot()].store(true, Ordering::Relaxed);
                    if !rows.is_empty() {
                        let bytes: u64 = rows.iter().map(|(_, v)| v.len() as u64).sum();
                        avg_val[ks.slot()] = (bytes / rows.len() as u64).max(1);
                    }
                }
                ram[ks.slot()] = Some(RamTable::load(ks, rows));
            }
        }
        if format == StoreFormat::Legacy {
            // The one warning a format-0 store gets (integrity module header).
            tracing::warn!(
                target: "rsm",
                dir = %dir.display(),
                "store: format 0 (written before value checksums): this store runs UNVERIFIED — \
                 a damaged value is served as it is. It is migrated at the next open with \
                 migration on, or replaced by a snapshot",
            );
        }

        let max_key = env.max_key_size();
        let max_readers = env.max_readers();
        #[cfg(target_os = "linux")]
        let map_range = find_data_mdb_map(dir);
        let store = HeedStore {
            env,
            dbs,
            ram,
            dir: dir.to_path_buf(),
            metrics: StoreMetrics::default(),
            watches: Default::default(),
            arrivals: Default::default(),
            max_key,
            pid_floor: opts.pid_floor.max(1),
            max_readers,
            sync_every_commit: opts.sync_every_commit,
            all_ram: Keyspace::ALL.iter().all(|k| k.is_ram()),
            writer_out: AtomicBool::new(false),
            gate: EntryGate::new(),
            format,
            checksummed: format.checksummed(),
            verify_reads: opts.verify_reads,
            seeds,
            shards: AtomicUsize::new(0),
            poisoned: AtomicBool::new(false),
            poison: OnceLock::new(),
            on_corrupt: opts.on_corrupt.clone(),
            sigbus,
            #[cfg(test)]
            fail_sync: AtomicBool::new(false),
            #[cfg(test)]
            txns_without_hashes: opts.txns_without_hashes,
            qlog_holds_hashes: opts.qlog_holds_hashes,
            evictor: Mutex::new(Evictor {
                pos: (0..partial.len()).map(|_| EvictPos::default()).collect(),
                next: 0,
            }),
            partial,
            complete,
            settled: AtomicU64::new(0),
            cache_budget: AtomicU64::new(opts.cache_bytes),
            avg_val: avg_val.into_iter().map(AtomicU64::new).collect(),
            cache_over_cap: AtomicBool::new(false),
            cache_slot: CacheSlot::new(),
            #[cfg(target_os = "linux")]
            map_range,
            #[cfg(target_os = "linux")]
            madv_random: AtomicBool::new(false),
            #[cfg(target_os = "linux")]
            seq_scans: AtomicUsize::new(0),
            #[cfg(target_os = "linux")]
            madv_lock: Mutex::new(()),
        };
        #[cfg(target_os = "linux")]
        if lazy {
            store.enable_madv_random();
        }
        Ok(store)
    }

    /// TEST ONLY: make the NEXT environment sync fail, the way a disk
    /// answering `EIO` to the fsync of a durable point does.
    #[cfg(test)]
    pub fn fail_next_sync(&self) {
        self.fail_sync.store(true, Ordering::Relaxed);
    }

    /// TEST ONLY: how many keys of a RAM keyspace are dirty (changed since the
    /// last checkpoint). 0 for an LMDB-direct keyspace.
    #[cfg(test)]
    pub fn dirty_len(&self, ks: Keyspace) -> usize {
        self.ram(ks).map(|t| t.dirty_len()).unwrap_or(0)
    }

    /// TEST ONLY: the row as the LMDB image holds it — for a RAM keyspace, the
    /// CHECKPOINT, bypassing the live table. Opens its own read transaction,
    /// so call it from a thread that holds no other one. The LOGICAL bytes,
    /// verified in format 1 (a mismatch is the error, without poisoning).
    #[cfg(test)]
    pub fn checkpoint_get(&self, ks: Keyspace, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let Some(stored) = self.checkpoint_get_stored(ks, key)? else {
            return Ok(None);
        };
        if !self.checksummed {
            return Ok(Some(stored));
        }
        integrity::open(self.seeds[ks.slot()], key, &stored)
            .map(|v| Some(v.to_vec()))
            .map_err(|m| integrity::mismatch_error(ks, key, m, "in the checkpoint"))
    }

    /// TEST ONLY: [`HeedStore::checkpoint_get`] without the check: the STORED
    /// bytes (the checksum included in format 1).
    #[cfg(test)]
    pub fn checkpoint_get_stored(&self, ks: Keyspace, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let _guard = ReadGuard::acquire(&self.metrics)?;
        let txn = self.env.read_txn().map_err(|e| err(self, e))?;
        let v = self
            .db(ks)
            .get(&txn, key)
            .map_err(|e| err(self, e))?
            .map(|v| v.to_vec());
        Ok(v)
    }

    /// TEST ONLY: the stored bytes of a row in the LIVE (RAM) table, checksum
    /// included — what a read verifies.
    #[cfg(test)]
    pub fn ram_get_stored(&self, ks: Keyspace, key: &[u8]) -> Option<Vec<u8>> {
        self.ram(ks).and_then(|t| t.get(key)).map(|v| v.to_vec())
    }

    /// TEST ONLY: replace the stored bytes of a row in the LIVE table as they
    /// are, bypassing the seal — memory damage, as a read will meet it.
    #[cfg(test)]
    pub fn ram_put_stored(&self, ks: Keyspace, key: &[u8], stored: &[u8]) {
        if let Some(t) = self.ram(ks) {
            let old = t.put_arc(key, Arc::from(stored));
            drop(old);
        }
    }

    /// `mdb_env_sync(env, 1)`, with the test hook above in front of it. This is
    /// the leg of the durable point that actually reaches the platter; its
    /// failure is classified by the caller as
    /// [`StoreError::CommitFailed`] `{ durable: true }`.
    fn sync_now(&self) -> Result<()> {
        #[cfg(test)]
        if self.fail_sync.swap(false, Ordering::Relaxed) {
            return Err(err(
                self,
                heed::Error::Io(std::io::Error::other("injected fsync failure (EIO)")),
            ));
        }
        self.env.force_sync().map_err(|e| err(self, e))
    }

    pub fn path(&self) -> &Path {
        &self.dir
    }

    /// TEST ONLY: run `f` inside one LMDB read transaction, which holds a
    /// reader slot until `f` returns: what the load, the scrub and a
    /// checkpoint copy open, and what [`HeedStore::read`] does not open while
    /// every keyspace is in RAM. Pin 3's refusal comes back as theirs does.
    #[cfg(test)]
    pub fn with_lmdb_read<R>(&self, f: impl FnOnce() -> R) -> Result<R> {
        let _guard = ReadGuard::acquire(&self.metrics)?;
        let _txn = self.env.read_txn().map_err(|e| err(self, e))?;
        Ok(f())
    }

    /// Copy the committed LMDB image into `dir/data.mdb` — one read
    /// transaction, so the copy is consistent — fsync it, and return the
    /// copy's checkpoint `(applied_index, applied_term)`: the state another
    /// node reopens at from this copy (the snapshot of a Raft cluster). The
    /// RAM keyspaces are in the image as of the last durable point, the
    /// LMDB-direct ones possibly ahead of it, exactly as after a crash.
    ///
    /// Format 1: the copy is VERIFIED before it is handed over — every row,
    /// the key order, every B-tree's row count ([`scrub_dir`]). A copy is what
    /// a peer will boot from, so damage stops HERE, on the node it belongs to:
    /// the copy is refused and this store poisoned, instead of a follower
    /// refusing to boot from it and asking again.
    pub fn copy_checkpoint(&self, dir: &Path) -> Result<(u64, u64)> {
        self.check_poison()?;
        std::fs::create_dir_all(dir)
            .map_err(|e| StoreError::Io(format!("{}: {e}", dir.display())))?;
        let path = dir.join("data.mdb");
        let _ = std::fs::remove_file(&path);
        // COMPACTING: LMDB's plain copy takes the writer mutex to read the meta
        // pages, and the apply thread holds a write transaction almost always,
        // so it would starve. The compacting copy walks one read transaction.
        let copied = {
            let _watch = MapWatch::new(&self.sigbus);
            self.env
                .copy_to_path(&path, heed::CompactionOption::Enabled)
        };
        let file = copied
            .map_err(|e| StoreError::Mdb(format!("copy the store to {}: {e}", path.display())))?;
        file.sync_all()
            .map_err(|e| StoreError::Io(format!("sync {}: {e}", path.display())))?;
        drop(file);
        if let Ok(d) = std::fs::File::open(dir) {
            let _ = d.sync_all();
        }
        let (applied, term, report) = inspect_image(dir, true).map_err(|e| {
            if e.corrupt_store() {
                self.corrupt_found(e)
            } else {
                e
            }
        })?;
        if let Some(report) = report {
            StoreMetrics::inc(&self.metrics.scrubbed_rows, report.rows);
            if let Some(first) = report.first_corrupt {
                return Err(self.corrupt_found(first));
            }
        }
        Ok((applied, term))
    }

    /// Close the environment and wait until LMDB has really let go of the
    /// directory.
    ///
    /// heed keeps a process-wide registry of open environments and refuses a
    /// second open of the same path ([`heed::Error::EnvAlreadyOpened`]), so a
    /// REOPEN inside one process — recovery tests, and the snapshot install of
    /// §11.6 which replaces the live state directory — has to go through here
    /// rather than through `drop`, which does not wait.
    ///
    /// RAM rows still dirty are NOT written: closing is a crash as far as the
    /// RAM keyspaces are concerned, and they reopen at the last checkpoint.
    pub fn close(self) {
        let HeedStore { env, dbs, .. } = self;
        drop(dbs);
        env.prepare_for_closing().wait();
    }

    /// The bytes LMDB's data file occupies. The NUMERATOR of write
    /// amplification when a caller measures it across a run.
    pub fn disk_bytes(&self) -> u64 {
        std::fs::metadata(self.dir.join("data.mdb"))
            .map(|m| m.len())
            .unwrap_or(0)
    }

    fn db(&self, ks: Keyspace) -> &Database<Bytes, Bytes> {
        &self.dbs[ks.slot()]
    }

    /// The live table of a RAM keyspace, `None` for an LMDB-direct one.
    fn ram(&self, ks: Keyspace) -> Option<&RamTable> {
        self.ram[ks.slot()].as_ref()
    }

    /// The stored bytes of a RAM keyspace's values right now, checksums
    /// included (0 for an LMDB-direct one). A tree keyspace (the dead letters
    /// among them) keeps the count as it changes, so this is a read; a dense
    /// or prefixed one is walked under its read locks, O(rows), for a count
    /// now and then.
    pub fn ram_value_bytes(&self, ks: Keyspace) -> u64 {
        self.ram(ks).map_or(0, RamTable::value_bytes)
    }

    /// The live rows of a RAM keyspace (0 for an LMDB-direct one): O(1) for a
    /// tree keyspace (the dead letters among them), a walk of the stripes for
    /// a dense or prefixed one. The dead-letter budget's row count.
    pub fn ram_rows(&self, ks: Keyspace) -> u64 {
        self.ram(ks).map_or(0, |t| t.len() as u64)
    }

    // -----------------------------------------------------------------------
    // Value integrity (format 1, see `integrity`)
    // -----------------------------------------------------------------------

    /// The format this store is in ([`integrity`]).
    pub fn format(&self) -> StoreFormat {
        self.format
    }

    /// The first corrupt value this store found at runtime, once it has
    /// found one: from then on it refuses every call with it.
    pub fn poisoned(&self) -> Option<StoreError> {
        if self.poisoned.load(Ordering::Acquire) {
            Some(self.poison_error())
        } else {
            None
        }
    }

    /// `put_raw` into a RAM table. Format 1: sealed HERE, where the value is
    /// born — the checksum computed before the table's lock is taken, the lock
    /// held for a copy — and the checkpoint carries these bytes to the file
    /// unchanged. The ONE place a RAM value's checksum is computed.
    #[inline]
    fn ram_put(&self, t: &RamTable, ks: Keyspace, key: &[u8], val: &[u8]) {
        let (sum, n) = self.trailer(ks, key, val);
        // A value the put could not rewrite in place is freed here, outside
        // the table's lock.
        let replaced = t.put(key, val, &sum[..n]);
        drop(replaced);
        self.note_cached_val(ks, val.len() + n);
    }

    /// `upsert_raw` into a RAM table: under the row's write lock, `f` gets the
    /// logical bytes and writes the new logical value, sealed right there (the
    /// checksum depends on it). Returns `(existed, logical bytes written)`, or
    /// the corruption a stored value too short for its checksum is.
    fn ram_upsert(
        &self,
        t: &RamTable,
        ks: Keyspace,
        key: &[u8],
        scratch: &mut Vec<u8>,
        f: &mut UpsertFn<'_>,
    ) -> Result<(bool, Option<usize>)> {
        let mut bad: Option<Mismatch> = None;
        let mut written: Option<usize> = None;
        let seed = self.seeds[ks.slot()];
        // A cached keyspace's key with no row in RAM and no unsettled change:
        // the upsert starts from LMDB's row, read on the first try's miss.
        let mut base: Option<Option<RamVal>> = if self.is_partial(ks) {
            None
        } else {
            Some(None)
        };
        let u = loop {
            let got = t.upsert_base(
                key,
                base.as_ref().map(|b| b.as_deref()),
                scratch,
                |stored, out| {
                    let cur = match stored.map(|s| self.logical(ks, key, s)) {
                        None => None,
                        Some(Ok(v)) => Some(v),
                        Some(Err(m)) => {
                            bad = Some(m);
                            return false;
                        }
                    };
                    if !f(cur, out) {
                        return false;
                    }
                    written = Some(out.len());
                    if self.checksummed {
                        let sum = integrity::checksum(seed, key, out);
                        out.extend_from_slice(&sum.to_le_bytes());
                    }
                    true
                },
            );
            match got {
                Some(u) => break u,
                None if self.is_complete(ks) => base = Some(None),
                None => {
                    StoreMetrics::inc(&self.metrics.cache_misses, 1);
                    base = Some(self.lmdb_row(&MissTxn::new(), ks, key)?.0);
                    #[cfg(test)]
                    crate::rsm::faults::test_point("store.upsert.after_lmdb_read");
                }
            }
        };
        // A value the rewrite could not reuse is freed here, outside the lock.
        drop(u.replaced);
        if let Some(m) = bad {
            return Err(self.corrupt_found(integrity::mismatch_error(ks, key, m, "by a read")));
        }
        if let Some(n) = written {
            let stored = n + if self.checksummed { CHECKSUM_LEN } else { 0 };
            self.note_cached_val(ks, stored);
        }
        Ok((u.existed, written))
    }

    /// Verify a stored value and return its logical bytes (format 1), or the
    /// bytes as they are (format 0). A mismatch poisons the store.
    #[inline]
    fn open_value<'v>(&self, ks: Keyspace, key: &[u8], stored: &'v [u8]) -> Result<&'v [u8]> {
        if !self.checksummed {
            return Ok(stored);
        }
        match integrity::open(self.seeds[ks.slot()], key, stored) {
            Ok(v) => Ok(v),
            Err(m) => Err(self.corrupt_found(integrity::mismatch_error(ks, key, m, "by a read"))),
        }
    }

    /// The logical bytes of a value read from a RAM table (format 1: the
    /// stored bytes without their checksum).
    ///
    /// NOT verified unless [`StoreOpts::verify_reads`]: the value was sealed in
    /// this process at its put, and the checksum is verified where the bytes
    /// leave RAM or enter it — every checkpoint write, the load, the scrub.
    /// What a read still refuses is a value too short to carry a checksum at
    /// all, which is damage no slice can be cut from.
    #[inline]
    fn ram_value<'v>(&self, ks: Keyspace, key: &[u8], stored: &'v [u8]) -> Result<&'v [u8]> {
        self.logical(ks, key, stored)
            .map_err(|m| self.corrupt_found(integrity::mismatch_error(ks, key, m, "by a read")))
    }

    /// [`HeedStore::ram_value`] without its side effect: what a closure under
    /// a table's lock may call (the poison and the hook run after the lock).
    #[inline]
    fn logical<'v>(
        &self,
        ks: Keyspace,
        key: &[u8],
        stored: &'v [u8],
    ) -> std::result::Result<&'v [u8], Mismatch> {
        if !self.checksummed {
            return Ok(stored);
        }
        if self.verify_reads {
            return integrity::open(self.seeds[ks.slot()], key, stored);
        }
        match stored.len().checked_sub(CHECKSUM_LEN) {
            Some(n) => Ok(&stored[..n]),
            None => Err(Mismatch::Short(stored.len())),
        }
    }

    /// The trailer `put_raw` stores after `val` under `key`: its checksum in
    /// format 1, nothing in format 0. Computed BEFORE the table's lock is
    /// taken, so the lock covers a copy only.
    #[inline]
    fn trailer(&self, ks: Keyspace, key: &[u8], val: &[u8]) -> ([u8; CHECKSUM_LEN], usize) {
        if self.checksummed {
            (
                integrity::checksum(self.seeds[ks.slot()], key, val).to_le_bytes(),
                CHECKSUM_LEN,
            )
        } else {
            ([0u8; CHECKSUM_LEN], 0)
        }
    }

    /// A corrupt value found at RUNTIME: count it, latch the poison (every
    /// later call answers the first corruption), log it and call the hook —
    /// once. Returns `e` for the caller that found it.
    ///
    /// The latch is what keeps a corruption NODE-LOCAL: a caller that swallows
    /// the error cannot read on, plan on or checkpoint on a store known to be
    /// damaged, and the binary's hook ends the process before it can.
    #[cold]
    #[inline(never)]
    fn corrupt_found(&self, e: StoreError) -> StoreError {
        StoreMetrics::inc(&self.metrics.corrupt_values, 1);
        let _ = self.poison.set(e.clone());
        if !self.poisoned.swap(true, Ordering::AcqRel) {
            tracing::error!(
                target: "rsm",
                dir = %self.dir.display(),
                error = %e,
                "store: a corrupt value; this store now refuses every read and write",
            );
            if let Some(hook) = &self.on_corrupt {
                (hook.0)(&e);
            }
        }
        e
    }

    /// Refuse when the store is poisoned. One relaxed load on the hot path.
    #[inline]
    fn check_poison(&self) -> Result<()> {
        if self.poisoned.load(Ordering::Relaxed) {
            return Err(self.poison_error());
        }
        Ok(())
    }

    #[cold]
    fn poison_error(&self) -> StoreError {
        self.poison.get().cloned().unwrap_or_else(|| {
            StoreError::corrupt_value(Keyspace::Meta, &[], "this store found a corrupt value")
        })
    }

    /// A full scrub of the store: every row of the LMDB image in ONE read
    /// transaction (the value checksums, the key order, each B-tree's row
    /// count), then every RAM table's values. Counts every failure and names
    /// the first; a failure poisons the store like a read's does.
    ///
    /// For a test, a tool, or a quiet moment: the one transaction holds pages
    /// for the length of the walk. A live node's background pass runs
    /// [`HeedStore::scrub_step`] instead.
    pub fn scrub(&self) -> Result<ScrubReport> {
        self.check_poison()?;
        let mut report = {
            let _guard = ReadGuard::acquire(&self.metrics)?;
            let _watch = MapWatch::new(&self.sigbus);
            let txn = self.env.read_txn().map_err(|e| err(self, e))?;
            scrub_image(&txn, &self.dbs, self.format, &self.seeds, "by the scrub")
        };
        if self.checksummed {
            let mut buf = ScanBuf::new();
            let mut after: Vec<u8> = Vec::new();
            for ks in Keyspace::ALL {
                let Some(t) = self.ram(ks) else { continue };
                let seed = self.seeds[ks.slot()];
                let mut first = true;
                loop {
                    buf.clear();
                    let lo = if first {
                        Bound::Unbounded
                    } else {
                        Bound::Excluded(&after[..])
                    };
                    t.copy_range(lo, Bound::Unbounded, false, RAM_SCAN_CHUNK, &mut buf);
                    for i in 0..buf.len() {
                        let (k, v) = (buf.key(i), buf.stored(i));
                        if let Err(m) = integrity::open(seed, k, v) {
                            report.fail(integrity::mismatch_error(ks, k, m, "in RAM by the scrub"));
                        }
                    }
                    if buf.len() < RAM_SCAN_CHUNK {
                        break;
                    }
                    after.clear();
                    after.extend_from_slice(buf.key(buf.len() - 1));
                    first = false;
                }
            }
        }
        StoreMetrics::inc(&self.metrics.scrubbed_rows, report.rows);
        if let Some(first) = &report.first_corrupt {
            return Err(self.corrupt_found(first.clone()));
        }
        Ok(report)
    }

    /// One bounded step of a repack pass ([`crate::rsm::repack`]): about
    /// `budget` rows of the RAM tables copied into fresh allocations and their
    /// containers rebuilt the way the load at open builds them, resuming where
    /// `cur` stopped ([`RamTable::repack_step`]). Returns whether the pass has
    /// walked every RAM keyspace (`cur` then restarts). It changes no row, no
    /// dirty set and nothing in the file: a reader and the next checkpoint see
    /// the same bytes.
    ///
    /// No clock here (I2): the caller paces the steps and times them.
    pub fn repack_step(&self, cur: &mut RepackCursor, budget: usize) -> Result<bool> {
        self.check_poison()?;
        let budget = budget.max(1) as u64;
        let mut n = Repacked::default();
        while cur.ks < Keyspace::ALL.len() {
            if let Some(t) = self.ram(Keyspace::ALL[cur.ks]) {
                if n.rows >= budget {
                    break;
                }
                let left = usize::try_from(budget - n.rows).unwrap_or(usize::MAX);
                if !t.repack_step(&mut cur.pos, left, &mut n) {
                    break;
                }
            }
            cur.ks += 1;
            cur.pos = RepackPos::default();
        }
        StoreMetrics::inc(&self.metrics.repacked_rows, n.rows);
        StoreMetrics::inc(&self.metrics.repacked_bytes, n.bytes);
        cur.rows += n.rows;
        cur.bytes += n.bytes;
        let done = cur.ks >= Keyspace::ALL.len();
        if done {
            StoreMetrics::inc(&self.metrics.repack_passes, 1);
        }
        Ok(done)
    }

    /// One bounded step of the background scrub: at most `budget` rows, the
    /// LMDB image in ONE short read transaction (what the next boot and a
    /// snapshot will read), then the RAM tables (what reads are served from),
    /// resuming where `cur` stopped. Returns whether a whole pass completed
    /// (`cur` then restarts). The first corrupt row is the error — naming its
    /// keyspace and key — and poisons the store, as a read that found it
    /// would.
    ///
    /// No clock here (I2): the caller paces the steps (`QUEEN_STORE_VERIFY`
    /// covers boot; a maintenance loop calls this with a pause between steps,
    /// on every node, since the damage it looks for is node-local).
    pub fn scrub_step(&self, cur: &mut ScrubCursor, budget: usize) -> Result<bool> {
        self.check_poison()?;
        let mut left = budget.max(1);
        let n = Keyspace::ALL.len();
        if cur.phase == ScrubPhase::Image {
            let _guard = ReadGuard::acquire(&self.metrics)?;
            let _watch = MapWatch::new(&self.sigbus);
            let txn = self.env.read_txn().map_err(|e| err(self, e))?;
            while left > 0 && cur.slot < n {
                let ks = Keyspace::ALL[cur.slot];
                let walked = scrub_image_chunk(
                    &txn,
                    self.dbs[cur.slot],
                    ks,
                    self.format,
                    self.seeds[cur.slot],
                    cur.after.as_deref(),
                    left,
                )
                .map_err(|e| {
                    if e.corrupt_store() {
                        self.corrupt_found(e)
                    } else {
                        e
                    }
                })?;
                left -= walked.rows;
                cur.rows += walked.rows as u64;
                StoreMetrics::inc(&self.metrics.scrubbed_rows, walked.rows as u64);
                match walked.last {
                    Some(last) if !walked.exhausted => cur.after = Some(last),
                    _ => {
                        cur.slot += 1;
                        cur.after = None;
                    }
                }
            }
            if cur.slot < n {
                return Ok(false);
            }
            cur.phase = ScrubPhase::Ram;
            cur.slot = 0;
            cur.after = None;
        }
        // The RAM tables. A format-0 store has no checksum to verify there.
        while self.checksummed && left > 0 && cur.slot < n {
            let ks = Keyspace::ALL[cur.slot];
            let Some(t) = self.ram(ks) else {
                cur.slot += 1;
                continue;
            };
            let take = left.min(RAM_SCAN_CHUNK);
            let mut buf = ScanBuf::new();
            {
                let lo = match &cur.after {
                    Some(a) => Bound::Excluded(&a[..]),
                    None => Bound::Unbounded,
                };
                t.copy_range(lo, Bound::Unbounded, false, take, &mut buf);
            }
            let seed = self.seeds[ks.slot()];
            for i in 0..buf.len() {
                let (k, v) = (buf.key(i), buf.stored(i));
                if let Err(m) = integrity::open(seed, k, v) {
                    let e = integrity::mismatch_error(ks, k, m, "in RAM by the scrub");
                    return Err(self.corrupt_found(e));
                }
            }
            let got = buf.len();
            left -= got;
            cur.rows += got as u64;
            StoreMetrics::inc(&self.metrics.scrubbed_rows, got as u64);
            if got == take && got > 0 {
                cur.after = Some(buf.key(got - 1).to_vec());
            } else {
                cur.slot += 1;
                cur.after = None;
            }
        }
        if self.checksummed && cur.slot < n {
            return Ok(false);
        }
        // A whole pass: start over.
        cur.phase = ScrubPhase::Image;
        cur.slot = 0;
        cur.after = None;
        cur.rows = 0;
        cur.passes += 1;
        Ok(true)
    }

    fn check_key(&self, ks: Keyspace, key: &[u8]) -> Result<()> {
        if key.len() > self.max_key {
            StoreMetrics::inc(&self.metrics.key_too_long, 1);
            return Err(StoreError::KeyTooLong {
                keyspace: ks.name(),
                len: key.len(),
                max: self.max_key,
            });
        }
        Ok(())
    }

    /// The checkpoint half of a durable cycle: write every dirty RAM key into
    /// `txn` — its current value, or a delete when it is gone — in key order,
    /// each value VERIFIED on its way to the file.
    ///
    /// The keys taken are appended to `taken` BEFORE they are written, so a
    /// caller whose cycle fails at any later step (a put here, the commit, the
    /// sync) can hand them back with [`HeedStore::restore_dirty`].
    fn drain_dirty(
        &self,
        txn: &mut RwTxn<'_>,
        taken: &mut Vec<(usize, Vec<RamKey>)>,
    ) -> Result<()> {
        self.assert_no_shard("a durable cycle");
        let mut maps: Vec<DirtyMap> = Vec::new();
        for ks in Keyspace::ALL {
            let Some(t) = self.ram(ks) else { continue };
            maps.clear();
            t.take_dirty(&mut maps);
            let mut pairs: Vec<(RamKey, Option<RamVal>)> =
                maps.drain(..).flat_map(|m| m.into_iter()).collect();
            if pairs.is_empty() {
                continue;
            }
            // Key order: LMDB's B-tree is written leaf after leaf, not at
            // random.
            pairs.sort_unstable_by(|a, b| a.0.cmp(&b.0));
            taken.push((ks.slot(), pairs.iter().map(|(k, _)| k.clone()).collect()));
            let db = *self.db(ks);
            for (k, v) in &pairs {
                match v {
                    Some(v) => {
                        self.check_for_file(ks, k, v)?;
                        db.put(txn, k, v).map_err(|e| err(self, e))?
                    }
                    None => {
                        db.delete(txn, k).map_err(|e| err(self, e))?;
                    }
                }
            }
        }
        Ok(())
    }

    /// Hand the keys a failed durable cycle had taken back to their dirty
    /// sets, so the next checkpoint still carries them.
    fn restore_dirty(&self, taken: Vec<(usize, Vec<RamKey>)>) {
        for (slot, keys) in taken {
            if let Some(t) = self.ram[slot].as_ref() {
                t.restore_dirty(keys);
            }
        }
    }

    /// A value on its way to the file (format 1): VERIFIED, since a read no
    /// longer checks every value it serves. A value damaged in RAM since its
    /// put stops here: the store is poisoned and the checkpoint fails, so the
    /// file keeps its last good image and the next boot reloads it.
    #[inline]
    fn check_for_file(&self, ks: Keyspace, k: &[u8], v: &[u8]) -> Result<()> {
        if !self.checksummed {
            return Ok(());
        }
        match integrity::open(self.seeds[ks.slot()], k, v) {
            Ok(_) => Ok(()),
            Err(m) => Err(self.corrupt_found(integrity::mismatch_error(
                ks,
                k,
                m,
                "in RAM by the checkpoint",
            ))),
        }
    }

    /// Debug builds: the checkpoint cut is taken with no shard writer alive
    /// (the contract of [`ShardWrite`]).
    #[inline]
    fn assert_no_shard(&self, what: &str) {
        debug_assert_eq!(
            self.shards.load(Ordering::Acquire),
            0,
            "{what} with a shard writer alive: the sharded apply joins its shards first"
        );
        let _ = what;
    }

    /// The checkpoint CUT: every RAM keyspace's dirty rows, each with its
    /// value as of its last write. Taken between entries, with no shard writer
    /// alive, so those values ARE the store's image at this point; taking them
    /// is a swap of each dirty set (O(stripes) under the locks), and the sort
    /// into key order is left to the checkpoint thread.
    fn cut_dirty(&self) -> CheckpointCut {
        self.assert_no_shard("a checkpoint cut");
        let mut rows = Vec::new();
        let mut keys_total = 0usize;
        for ks in Keyspace::ALL {
            let Some(t) = self.ram(ks) else { continue };
            let mut maps: Vec<Arc<DirtyMap>> = Vec::new();
            t.take_dirty_flying(&mut maps);
            if maps.is_empty() {
                continue;
            }
            keys_total += maps.iter().map(|m| m.len()).sum::<usize>();
            rows.push((ks, maps));
        }
        CheckpointCut {
            rows,
            keys: keys_total,
        }
    }

    /// Write a cut: ONE LMDB write transaction with every row (a put, or a
    /// delete, each value verified on its way), its commit, then the
    /// environment sync. Any error leaves LMDB at the previous checkpoint (the
    /// transaction aborts on drop, or the commit is not synced and is
    /// superseded by the next one).
    fn write_cut_inner(&self, cut: &CheckpointCut) -> Result<()> {
        // The transaction walks the B-tree through the map to find each leaf.
        let _watch = MapWatch::new(&self.sigbus);
        let strip = self.txns_without_hashes_in_checkpoint();
        let mut txn = self.env.write_txn().map_err(|e| err(self, e))?;
        for (ks, maps) in &cut.rows {
            // Key order: LMDB's B-tree is written leaf after leaf, not at
            // random.
            let mut pairs: Vec<(&RamKey, &Option<RamVal>)> =
                maps.iter().flat_map(|m| m.iter()).collect();
            pairs.sort_unstable_by(|a, b| a.0.cmp(b.0));
            let db = *self.db(*ks);
            let strip_rows = strip && *ks == Keyspace::Txns;
            let seed = self.seeds[ks.slot()];
            for (k, v) in pairs {
                match v {
                    Some(v) => {
                        self.check_for_file(*ks, k, v)?;
                        // A `txns` row goes to the file without its hashes
                        // (they are in its queue log; the boot refills them),
                        // sealed again for the bytes it holds there.
                        let without = if strip_rows {
                            integrity::open(seed, k, v)
                                .ok()
                                .and_then(crate::rsm::dedup::txns_without_hashes)
                        } else {
                            None
                        };
                        match without {
                            Some(row) => {
                                let sealed = integrity::seal_vec(seed, k, &row);
                                db.put(&mut txn, k, &sealed[..]).map_err(|e| err(self, e))?
                            }
                            None => db.put(&mut txn, k, v).map_err(|e| err(self, e))?,
                        }
                    }
                    None => {
                        db.delete(&mut txn, k).map_err(|e| err(self, e))?;
                    }
                }
            }
        }
        txn.commit().map_err(|e| err(self, e))?;
        self.flush_in_steps()
            .map_err(|e| err(self, heed::Error::Io(e)))?;
        self.sync_now()
    }

    /// Whether this checkpoint writes the `txns` rows without their hash lists
    /// ([`crate::rsm::dedup::txns_without_hashes`]): a format-1 store (the
    /// stripped row is sealed again), the `txns` dedup authority (in `rows`
    /// mode apply deletes a row's `dedup` occurrences BY ITS HASHES, so a row
    /// must stay whole there), `QUEEN_RAFT_CHECKPOINT_TXNS` not `whole`, and a
    /// cluster version at which every member refills them at boot (D20: an
    /// image this node checkpoints may install on any member as a snapshot).
    fn txns_without_hashes_in_checkpoint(&self) -> bool {
        if !self.checksummed {
            return false;
        }
        #[cfg(test)]
        if let Some(forced) = self.txns_without_hashes {
            return forced;
        }
        if !self.qlog_holds_hashes || !*CKPT_TXNS_WITHOUT_HASHES {
            return false;
        }
        if crate::rsm::dedup::record_index_mode() != crate::rsm::dedup::IndexMode::Txns {
            return false;
        }
        let key = super::meta::CLUSTER_VERSION;
        let cluster = self
            .ram(Keyspace::Meta)
            .and_then(|t| t.get(key))
            .and_then(|stored| {
                integrity::open(self.seeds[Keyspace::Meta.slot()], key, &stored)
                    .ok()
                    .and_then(|v| super::rows::u32_decode(v).ok())
            })
            .unwrap_or(crate::rsm::effect::BASELINE_KINDS_VERSION);
        crate::rsm::effect::cluster_allows(cluster, crate::rsm::effect::VERSION_7)
    }

    /// The `txns` rows held without their hash lists (loaded from a
    /// checkpoint that left them out), per partition in key order:
    /// `(pid, [(base_offset, end)])` with `end` inclusive. A boot step: the
    /// caller refills them ([`HeedStore::refill_txns`]) before anything reads
    /// them ([`crate::rsm::txns_refill`]).
    pub fn txns_without_hashes(&self) -> Result<Vec<(u64, Vec<(u64, u64)>)>> {
        self.check_poison()?;
        let Some(t) = self.ram(Keyspace::Txns) else {
            return Ok(Vec::new());
        };
        let seed = self.seeds[Keyspace::Txns.slot()];
        let mut out: Vec<(u64, Vec<(u64, u64)>)> = Vec::new();
        let mut buf = ScanBuf::new();
        let mut after: Vec<u8> = Vec::new();
        let mut first = true;
        loop {
            buf.clear();
            let lo = if first {
                Bound::Unbounded
            } else {
                Bound::Excluded(&after[..])
            };
            t.copy_range(lo, Bound::Unbounded, false, RAM_SCAN_CHUNK, &mut buf);
            for i in 0..buf.len() {
                let (k, stored) = (buf.key(i), buf.stored(i));
                let v = if self.checksummed {
                    integrity::open(seed, k, stored).map_err(|m| {
                        self.corrupt_found(integrity::mismatch_error(
                            Keyspace::Txns,
                            k,
                            m,
                            "at the txns refill",
                        ))
                    })?
                } else {
                    stored
                };
                if !crate::rsm::dedup::txns_lacks_hashes(v) {
                    continue;
                }
                let (Some(pid), Some(base)) =
                    (super::keys::pid_of(k), super::keys::txns_base_of(k))
                else {
                    return Err(StoreError::corrupt(Keyspace::Txns, "txns key"));
                };
                let end = u64::from_le_bytes(v[0..8].try_into().expect("8 bytes"));
                match out.last_mut() {
                    Some((p, rows)) if *p == pid => rows.push((base, end)),
                    _ => out.push((pid, vec![(base, end)])),
                }
            }
            if buf.len() < RAM_SCAN_CHUNK {
                break;
            }
            after.clear();
            after.extend_from_slice(buf.key(buf.len() - 1));
            first = false;
        }
        Ok(out)
    }

    /// Put the hash lists back into rows [`HeedStore::txns_without_hashes`]
    /// listed: `(base_offset, hashes)` for partition `pid`. In RAM only and
    /// NOT dirty: the checkpoint keeps them out on purpose. A boot step, before
    /// apply or any reader runs; a row that has its hashes already, or is gone,
    /// is left as it is. Returns how many rows took their hashes.
    pub fn refill_txns(&self, pid: u64, rows: &[(u64, Vec<u8>)]) -> Result<usize> {
        self.check_poison()?;
        let mut n = 0usize;
        for (base, hashes) in rows {
            if self.refill_txns_row(pid, *base, hashes)? {
                n += 1;
            }
        }
        Ok(n)
    }

    /// The row of [`HeedStore::refill_txns`] at `base`: whether it took
    /// `hashes`, which are one per message it covers. Also for the messages of
    /// a move, which can come after the boot ([`super::Writes::refill_arrived`]):
    /// the shard of the partition calls it then, and is the only one that
    /// writes its rows.
    fn refill_txns_row(&self, pid: u64, base: u64, hashes: &[u8]) -> Result<bool> {
        let Some(t) = self.ram(Keyspace::Txns) else {
            return Ok(false);
        };
        let seed = self.seeds[Keyspace::Txns.slot()];
        let k = super::keys::txns(pid, base);
        let Some(stored) = t.get(&k) else {
            return Ok(false);
        };
        let v = if self.checksummed {
            integrity::open(seed, &k, &stored).map_err(|m| {
                self.corrupt_found(integrity::mismatch_error(
                    Keyspace::Txns,
                    &k,
                    m,
                    "at the txns refill",
                ))
            })?
        } else {
            &stored[..]
        };
        if !crate::rsm::dedup::txns_lacks_hashes(v) {
            return Ok(false);
        }
        let end = u64::from_le_bytes(v[0..8].try_into().expect("8 bytes"));
        let count = end.saturating_add(1).saturating_sub(base);
        if hashes.len() as u64 != count.saturating_mul(16) {
            return Ok(false);
        }
        let whole = crate::rsm::dedup::txns_with_hashes(v, hashes);
        let sealed: RamVal = if self.checksummed {
            integrity::seal_vec(seed, &k, &whole).into()
        } else {
            whole.into()
        };
        Ok(t.refill(&k, sealed).is_some())
    }

    /// Push the pages the cut's commit left in the page cache to the device a
    /// range of `data.mdb` at a time, each range waited for, so the sync that
    /// follows finds them written (`QUEEN_RAFT_CHECKPOINT_FLUSH_STEP_MB`,
    /// [`CKPT_FLUSH_STEP`]). It makes nothing durable and is not the durable
    /// step: the environment sync after it is, and reports as before.
    #[cfg(target_os = "linux")]
    fn flush_in_steps(&self) -> std::io::Result<()> {
        use std::os::fd::AsRawFd;
        if crate::rsm::facade::warm::is_shutting_down() {
            return Ok(());
        }
        let step = *CKPT_FLUSH_STEP;
        if step == 0 {
            return Ok(());
        }
        let file = std::fs::File::open(self.dir.join("data.mdb"))?;
        let len = file.metadata()?.len();
        if len == 0 {
            return Ok(());
        }
        let step = effective_flush_step(step, len);
        let fd = file.as_raw_fd();
        let mut off = 0u64;
        while off < len {
            if crate::rsm::facade::warm::is_shutting_down() {
                return Ok(());
            }
            let n = step.min(len - off);
            // SAFETY: a plain system call on a descriptor this function holds
            // open; it takes no pointer.
            let r = unsafe {
                libc::sync_file_range(
                    fd,
                    off as libc::off64_t,
                    n as libc::off64_t,
                    libc::SYNC_FILE_RANGE_WAIT_BEFORE
                        | libc::SYNC_FILE_RANGE_WRITE
                        | libc::SYNC_FILE_RANGE_WAIT_AFTER,
                )
            };
            if r != 0 {
                return Err(std::io::Error::last_os_error());
            }
            off += n;
        }
        Ok(())
    }

    #[cfg(not(target_os = "linux"))]
    fn flush_in_steps(&self) -> std::io::Result<()> {
        Ok(())
    }

    /// A cut that was not written: its keys go back to their dirty sets, and
    /// then the cut settles.
    fn restore_cut_inner(&self, cut: CheckpointCut) {
        for (ks, maps) in &cut.rows {
            if let Some(t) = self.ram(*ks) {
                t.restore_dirty(maps.iter().flat_map(|m| m.keys().cloned()));
            }
        }
        self.settle_cut();
        drop(cut);
    }

    /// The cut in flight settled — in LMDB and synced, or handed back to the
    /// dirty sets: count it, then let every table drop its sets. Counted
    /// FIRST: a miss that read LMDB before the cut's commit and caches after
    /// its sets are gone sees the count move, and does not cache what it read.
    fn settle_cut(&self) {
        self.settled.fetch_add(1, Ordering::AcqRel);
        #[cfg(test)]
        crate::rsm::faults::test_point("store.settle_cut.after_count");
        for t in self.ram.iter().flatten() {
            t.settle();
        }
    }

    #[inline]
    fn is_partial(&self, ks: Keyspace) -> bool {
        self.partial[ks.slot()]
    }

    /// A cached keyspace whose table holds every row (see `complete`).
    #[inline]
    fn is_complete(&self, ks: Keyspace) -> bool {
        self.complete[ks.slot()].load(Ordering::Acquire)
    }

    /// One row straight from LMDB through `miss`'s transaction ([`MissTxn`]:
    /// current for a key that misses), VERIFIED (format 1); and the tag of
    /// that transaction, the `seen` of a fill.
    fn lmdb_row<'s>(
        &'s self,
        miss: &MissTxn<'s>,
        ks: Keyspace,
        key: &[u8],
    ) -> Result<(Option<RamVal>, u64)> {
        miss.with(self, |txn, tag| {
            let Some(stored) = self.db(ks).get(txn, key).map_err(|e| err(self, e))? else {
                return Ok((None, tag));
            };
            self.open_value(ks, key, stored)?;
            Ok((Some(RamVal::from(stored)), tag))
        })
    }

    /// A cached keyspace's miss ([`Probe::Miss`]): the row LMDB holds now,
    /// cached clean unless a cut settled since the read began. A complete
    /// table's miss is no row.
    fn load_row<'s>(
        &'s self,
        miss: &MissTxn<'s>,
        t: &RamTable,
        ks: Keyspace,
        key: &[u8],
    ) -> Result<Option<RamVal>> {
        if self.is_complete(ks) {
            return Ok(None);
        }
        StoreMetrics::inc(&self.metrics.cache_misses, 1);
        let (v, seen) = self.lmdb_row(miss, ks, key)?;
        let Some(v) = v else {
            return Ok(None);
        };
        #[cfg(test)]
        run_hook(&AFTER_MISS_READ);
        if self.should_fill_cache() {
            let stored_len = v.len();
            if t.fill(key, v.clone(), || {
                self.settled.load(Ordering::Acquire) == seen
            }) {
                self.note_cached_val(ks, stored_len);
            }
        }
        Ok(Some(v))
    }

    /// Up to `take` rows of `(lo, hi)` straight from LMDB, in walk order, in
    /// a fresh read transaction: keys and STORED values (verified when they
    /// are handed out).
    #[allow(clippy::too_many_arguments)]
    fn lmdb_range_in(
        &self,
        txn: &heed::RoTxn<'_, WithoutTls>,
        ks: Keyspace,
        lo: Bound<&[u8]>,
        hi: Bound<&[u8]>,
        rev: bool,
        take: usize,
        out: &mut Vec<(Vec<u8>, Vec<u8>)>,
    ) -> Result<()> {
        let db = self.db(ks);
        let range = (lo, hi);
        macro_rules! walk {
            ($it:expr) => {{
                for row in $it {
                    let (k, v) = row.map_err(|e| err(self, e))?;
                    if is_format_row(ks, k) {
                        continue;
                    }
                    out.push((k.to_vec(), v.to_vec()));
                    if out.len() >= take {
                        break;
                    }
                }
            }};
        }
        if rev {
            walk!(db.rev_range(txn, &range).map_err(|e| err(self, e))?);
        } else {
            walk!(db.range(txn, &range).map_err(|e| err(self, e))?);
        }
        Ok(())
    }

    /// `del_raw` of a RAM table: whether there was a row. A cached keyspace
    /// marks the delete even when it caches no row, since LMDB may hold one,
    /// and asks LMDB whether there was one when RAM cannot tell.
    fn table_remove(&self, t: &RamTable, ks: Keyspace, key: &[u8]) -> Result<bool> {
        if !self.is_partial(ks) {
            return Ok(t.remove(key).is_some());
        }
        match t.probe(key, |_| ()) {
            Probe::Hit(()) => {
                drop(t.remove_marking(key));
                Ok(true)
            }
            Probe::Gone => Ok(false),
            Probe::Miss if self.is_complete(ks) => Ok(false),
            Probe::Miss => {
                if self.lmdb_row(&MissTxn::new(), ks, key)?.0.is_some() {
                    drop(t.remove_marking(key));
                    Ok(true)
                } else {
                    Ok(false)
                }
            }
        }
    }

    /// Empty a cached keyspace: its cached rows and every row LMDB holds
    /// become dirty deletes.
    fn clear_partial(&self, t: &RamTable, ks: Keyspace) -> Result<()> {
        t.clear();
        let mut keys: Vec<Vec<u8>> = Vec::new();
        {
            let txn = self.env.read_txn().map_err(|e| err(self, e))?;
            for row in self.db(ks).iter(&txn).map_err(|e| err(self, e))? {
                let (k, _) = row.map_err(|e| err(self, e))?;
                keys.push(k.to_vec());
            }
        }
        for k in keys {
            drop(t.remove_marking(&k));
        }
        Ok(())
    }

    /// What the cached keyspaces' rows hold in RAM: a tree's value bytes as
    /// it counts them, a dense or prefixed table's rows times their mean
    /// value, plus [`ROW_OVERHEAD`] a row and [`DIRTY_ENTRY_OVERHEAD`] per
    /// pending (dirty/flying) map entry.
    fn cache_used(&self) -> u64 {
        let mut used = 0u64;
        for ks in Keyspace::ALL {
            if !self.is_partial(ks) {
                continue;
            }
            let Some(t) = self.ram(ks) else { continue };
            let rows = t.len() as u64;
            let values = match t {
                RamTable::Tree(_) => t.value_bytes(),
                _ => rows * self.avg_val[ks.slot()].load(Ordering::Relaxed),
            };
            let pending = t.pending_len() as u64;
            used += values + rows * ROW_OVERHEAD + pending * DIRTY_ENTRY_OVERHEAD;
        }
        used
    }

    #[inline]
    fn should_fill_cache(&self) -> bool {
        if crate::memguard::under_pressure() {
            return false;
        }
        !self.cache_over_cap.load(Ordering::Relaxed)
    }

    #[inline]
    fn update_avg_val(&self, slot: usize, sample: u64) {
        let prev = self.avg_val[slot].load(Ordering::Relaxed);
        let next = (prev * 3 + sample.max(1)) / 4;
        self.avg_val[slot].store(next.max(1), Ordering::Relaxed);
    }

    #[inline]
    fn note_cached_val(&self, ks: Keyspace, stored_len: usize) {
        if !self.is_partial(ks) {
            return;
        }
        let tick = CACHE_SAMPLE_TICK.with(|c| {
            let n = c.get().wrapping_add(1);
            c.set(n);
            n
        });
        if (tick & 0xFF) == 0 {
            self.update_avg_val(ks.slot(), stored_len as u64);
        }
        if (tick & 0x0FFF) == 0 {
            self.refresh_cache_over_cap();
        }
    }

    fn effective_cache_budget(&self, all_used: u64) -> u64 {
        let budget = self.cache_budget.load(Ordering::Relaxed);
        effective_cache_budget_for(
            budget,
            all_used,
            crate::memguard::rss_bytes(),
            crate::memguard::limit_bytes(),
            crate::memguard::level(),
            crate::memguard::soft_pct(),
        )
    }

    #[inline]
    fn set_over_cap(&self, all_used: u64, eff_budget: u64) {
        // Only bypass fills for production-sized budgets (≥ 1 MiB) so tiny
        // test budgets like `1` or `4_096` still exercise the fill path.
        let over = eff_budget >= (1 << 20) && all_used > eff_budget;
        self.cache_over_cap.store(over, Ordering::Relaxed);
    }

    fn refresh_cache_over_cap(&self) {
        let budget = self.cache_budget.load(Ordering::Relaxed);
        if budget == 0 {
            self.cache_over_cap.store(false, Ordering::Relaxed);
            return;
        }
        let used = self.cache_used();
        let all = self.cache_slot.report(used);
        let eff = self.effective_cache_budget(all);
        self.set_over_cap(all, eff);
    }

    /// Whether this store's cache exceeds its current effective budget (taking
    /// `memguard` pressure into account) and should be trimmed.
    pub fn cache_needs_trim(&self) -> bool {
        let budget = self.cache_budget.load(Ordering::Relaxed);
        if budget == 0 || self.check_poison().is_err() {
            self.cache_over_cap.store(false, Ordering::Relaxed);
            return false;
        }
        let used = self.cache_used();
        let all = self.cache_slot.report(used);
        let eff = self.effective_cache_budget(all);
        self.set_over_cap(all, eff);
        used > 0 && all > eff
    }

    /// Phase 5: every cached keyspace holds every row (each table loaded whole
    /// and nothing dropped since): nothing is ever read from LMDB.
    pub fn cache_whole(&self) -> bool {
        Keyspace::ALL
            .iter()
            .all(|ks| !self.is_partial(*ks) || self.is_complete(*ks))
    }

    /// Whether RAM alone can answer `key` in `ks` without touching LMDB.
    pub fn is_cached(&self, ks: Keyspace, key: &[u8]) -> bool {
        if !self.is_partial(ks) || self.is_complete(ks) {
            return true;
        }
        let Some(t) = self.ram(ks) else {
            return true;
        };
        !matches!(t.probe(key, |_| ()), Probe::Miss)
    }

    /// Advise the Linux kernel that `data.mdb` accesses are random (`MADV_RANDOM`)
    /// so each 4 KB B-tree page miss does not trigger 128 KB kernel read-ahead.
    #[cfg(target_os = "linux")]
    fn enable_madv_random(&self) {
        if self.madv_random.load(Ordering::Acquire) {
            return;
        }
        let _g = self
            .madv_lock
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if self.madv_random.swap(true, Ordering::AcqRel) {
            return;
        }
        let Some((addr, len)) = self.map_range else {
            tracing::warn!(
                target: "rsm",
                dir = %self.dir.display(),
                "store: data.mdb mmap not found in /proc/self/maps; cannot set MADV_RANDOM",
            );
            return;
        };
        if self.seq_scans.load(Ordering::Acquire) == 0 {
            // SAFETY: `self.env` owns the mapping at `(addr, len)` for the
            // lifetime of `&self`, and `MADV_RANDOM` is strictly advisory.
            let rc = unsafe { libc::madvise(addr as *mut libc::c_void, len, libc::MADV_RANDOM) };
            if rc == 0 {
                tracing::info!(
                    target: "rsm",
                    dir = %self.dir.display(),
                    map_gb = len >> 30,
                    "store: data.mdb mmap set to MADV_RANDOM for cached point lookups",
                );
            }
        }
    }

    #[cfg(target_os = "linux")]
    fn end_sequential_hint(&self) {
        let _g = self
            .madv_lock
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if self.seq_scans.fetch_sub(1, Ordering::AcqRel) == 1
            && self.madv_random.load(Ordering::Acquire)
        {
            if let Some((addr, len)) = self.map_range {
                let _ = unsafe { libc::madvise(addr as *mut libc::c_void, len, libc::MADV_RANDOM) };
            }
        }
    }

    /// Switch `data.mdb`'s mmap to `MADV_NORMAL` while a bulk sequential scan
    /// runs (e.g. consumer-group loading), then restore `MADV_RANDOM` when the
    /// last concurrent guard drops.
    pub fn sequential_hint(&self) -> SeqHintGuard<'_> {
        #[cfg(target_os = "linux")]
        {
            let _g = self
                .madv_lock
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if self.seq_scans.fetch_add(1, Ordering::AcqRel) == 0
                && self.madv_random.load(Ordering::Acquire)
            {
                if let Some((addr, len)) = self.map_range {
                    let _ =
                        unsafe { libc::madvise(addr as *mut libc::c_void, len, libc::MADV_NORMAL) };
                }
            }
            SeqHintGuard { store: self }
        }
        #[cfg(not(target_os = "linux"))]
        {
            SeqHintGuard {
                _store: std::marker::PhantomData,
            }
        }
    }

    /// Warm a command's rows using ONE short LMDB read transaction for the
    /// whole batch (refreshed only if a cut settles), stopping early whenever
    /// `should_stop()` returns true (deadline elapsed or shutdown started).
    pub fn warm_with_session(
        &self,
        mut should_stop: impl FnMut() -> bool,
        mut f: impl FnMut(&mut dyn FnMut(Keyspace, &[u8]) -> Result<Option<RamVal>>) -> Result<()>,
    ) -> Result<()> {
        if self.cache_whole() || should_stop() {
            return Ok(());
        }
        self.check_poison()?;
        let mut wt = WarmTxn::new(self);
        let mut touch = |ks: Keyspace, k: &[u8]| -> Result<Option<RamVal>> {
            if should_stop() {
                return Ok(None);
            }
            wt.load_into(ks, k)
        };
        f(&mut touch)
    }

    /// Pre-load `(pid, warm_append_counters)` rows into the Phase 5 cache in
    /// one short LMDB read transaction.
    pub fn warm_apply_pids(&self, items: &[(crate::rsm::effect::Pid, bool)]) {
        use super::keys::{self, Counter};
        // Only `RetainedBytes` is partition-scoped on `Append` (`apply::partition_scoped`).
        const APPEND_COUNTERS: [Counter; 1] = [Counter::RetainedBytes];
        if items.is_empty() || self.cache_whole() || self.check_poison().is_err() {
            return;
        }
        let mut wt = WarmTxn::new(self);
        for &(pid, with_counters) in items {
            let pk = keys::pid_key(pid);
            let _ = wt.load_into(Keyspace::Partitions, &pk);
            if with_counters {
                for c in APPEND_COUNTERS {
                    let ck = keys::counter_partition_key(pid, c);
                    let _ = wt.load_into(Keyspace::Counters, &ck);
                }
            }
        }
    }

    /// Resolve `pid -> queue_id` for a batch of partitions and pre-load their
    /// rows (plus `Counter::RetainedBytes` when `with_counters` is true) into
    /// the Phase 5 cache in one short LMDB read transaction (`WarmTxn`).
    pub fn resolve_qids_and_warm(
        &self,
        items: &[(crate::rsm::effect::Pid, bool)],
    ) -> Result<Vec<(crate::rsm::effect::Pid, Option<u64>)>> {
        use super::keys::{self, Counter};
        use super::rows;
        use super::typed::TypedReads;
        use crate::rsm::qlog::set::QLogSet;
        if items.is_empty() {
            return Ok(Vec::new());
        }
        if self.cache_whole() || self.ram(Keyspace::Partitions).is_none() {
            return self.read(|r| {
                let mut out = Vec::with_capacity(items.len());
                for &(pid, _) in items {
                    let qid = r
                        .partition(pid)?
                        .map(|p| QLogSet::queue_id_of(&p.tenant, &p.queue));
                    out.push((pid, qid));
                }
                Ok(out)
            });
        }
        self.check_poison()?;
        let mut wt = WarmTxn::new(self);
        let mut out = Vec::with_capacity(items.len());
        for &(pid, with_counters) in items {
            let pk = keys::pid_key(pid);
            let qid = match wt.load_into(Keyspace::Partitions, &pk)? {
                Some(v) => {
                    let (tenant, queue) =
                        rows::partition_tenant_queue(&v).map_err(|e| StoreError::Corrupt {
                            keyspace: Keyspace::Partitions.name(),
                            detail: format!("partition row for pid {pid}: {e}"),
                        })?;
                    Some(QLogSet::queue_id_of(tenant, queue))
                }
                None => None,
            };
            if with_counters && qid.is_some() {
                let ck = keys::counter_partition_key(pid, Counter::RetainedBytes);
                let _ = wt.load_into(Keyspace::Counters, &ck);
            }
            out.push((pid, qid));
        }
        Ok(out)
    }

    /// A read of `key` that never leaves RAM: `Some(row or none)` when RAM
    /// can answer, `None` when only LMDB can (a cached keyspace's miss). The
    /// logical bytes.
    pub fn peek(&self, ks: Keyspace, key: &[u8]) -> Option<Option<Vec<u8>>> {
        let t = self.ram(ks)?;
        let got = t.probe(key, |v| self.logical(ks, key, v).map(<[u8]>::to_vec));
        match got {
            Probe::Hit(Ok(v)) => Some(Some(v)),
            // A damaged value: the read that meets it reports it.
            Probe::Hit(Err(_)) => None,
            Probe::Gone => Some(None),
            Probe::Miss if !self.is_partial(ks) || self.is_complete(ks) => Some(None),
            Probe::Miss => None,
        }
    }

    /// The cache's budget now (0: none) and what its rows hold, estimated.
    pub fn cache_usage(&self) -> (u64, u64) {
        (self.cache_budget.load(Ordering::Relaxed), self.cache_used())
    }

    /// Change the cache's budget (0: none). The next [`HeedStore::trim_cache`]
    /// applies it.
    pub fn set_cache_budget(&self, bytes: u64) {
        self.cache_budget.store(bytes, Ordering::Relaxed);
        if bytes == 0 {
            self.cache_over_cap.store(false, Ordering::Relaxed);
        }
    }

    /// Bring the cached keyspaces back under their effective budget (which
    /// shrinks under `memguard` pressure), down to 90% of it so the next point
    /// does not sweep again: a stripe (or a run of a tree) of each cached table
    /// in turn, dropping the rows LMDB holds as they are, until enough is gone
    /// or every table was swept once. The budget is the process's: with several
    /// stores open, each trims in proportion to what it holds. Returns what
    /// went.
    pub fn trim_cache(&self) -> Evicted {
        let mut total = Evicted::default();
        let raw_budget = self.cache_budget.load(Ordering::Relaxed);
        if raw_budget == 0 || self.check_poison().is_err() {
            self.cache_over_cap.store(false, Ordering::Relaxed);
            return total;
        }
        let mut guard = self.evictor.lock().unwrap_or_else(PoisonError::into_inner);
        let ev = &mut *guard;
        let used = self.cache_used();
        let all = self.cache_slot.report(used);
        let budget = self.effective_cache_budget(all);
        if all <= budget || used == 0 {
            self.set_over_cap(all, budget);
            return total;
        }
        // This store's share of the budget, as its share of what is held.
        let share = (u128::from(used) * u128::from(budget) / u128::from(all)) as u64;
        let target_keep = share / 10 * 9;
        let mut want = used.saturating_sub(target_keep);
        let slots: Vec<usize> = Keyspace::ALL
            .iter()
            .filter(|ks| self.is_partial(**ks))
            .map(|ks| ks.slot())
            .collect();
        if slots.is_empty() {
            return total;
        }
        let mut lapped = vec![false; slots.len()];
        while lapped.iter().any(|l| !l) {
            if total.bytes + total.rows * ROW_OVERHEAD >= want {
                // `avg_val` may have been refined upward during the sweep; only
                // stop once estimated usage is genuinely at or below target.
                let now_used = self.cache_used();
                if now_used <= target_keep {
                    break;
                }
                want = total.bytes + total.rows * ROW_OVERHEAD + (now_used - target_keep);
            }
            let i = ev.next % slots.len();
            ev.next = ev.next.wrapping_add(1);
            if lapped[i] {
                continue;
            }
            let slot = slots[i];
            let Some(t) = self.ram[slot].as_ref() else {
                lapped[i] = true;
                continue;
            };
            // Before the first row goes (see `complete`).
            self.complete[slot].store(false, Ordering::Release);
            let mut one = Evicted::default();
            // One stripe, or one run of a tree: the tables take turns.
            t.evict(&mut ev.pos[slot], 1, &mut one);
            if let Some(avg) = one.bytes.checked_div(one.rows) {
                self.update_avg_val(slot, avg);
            }
            lapped[i] = one.lap;
            total.rows += one.rows;
            total.bytes += one.bytes;
            total.walked += one.walked;
        }
        StoreMetrics::inc(&self.metrics.cache_evicted_rows, total.rows);
        let after = self.cache_used();
        let all_after = self.cache_slot.report(after);
        let eff_after = self.effective_cache_budget(all_after);
        self.set_over_cap(all_after, eff_after);
        #[cfg(target_os = "linux")]
        if total.rows > 0 {
            self.enable_madv_random();
        }
        total
    }
}

// `HeedStore` is `Send + Sync` by its fields — heed's `Env` and `Database` are
// both, and so is an `RwLock` over maps of `Arc<[u8]>` — so the AUTO impls are
// what `Store: Send + Sync` is satisfied by, and there is deliberately no
// `unsafe impl` here: one would keep compiling (and keep asserting thread
// safety) if a field that is not `Sync` were ever added. The transactions are
// the ones that are not `Send`, which is what keeps a read inside one blocking
// call (pin 2).

impl Store for HeedStore {
    type Read<'s> = HeedRead<'s>;
    type Write<'s> = HeedWrite<'s>;
    type Shard<'s> = ShardWrite<'s>;

    fn shard_writer(&self) -> Result<ShardWrite<'_>> {
        HeedStore::shard_writer(self)
    }

    fn read<R>(&self, f: impl FnOnce(&HeedRead<'_>) -> Result<R>) -> Result<R> {
        // Format 1: a store that found a corrupt value serves nothing more.
        self.check_poison()?;
        // PIN 2: one read per thread, beginning and ending inside this call.
        let _guard = ReadGuard::acquire(&self.metrics)?;
        // Every keyspace in RAM: nothing is read from LMDB, so no LMDB
        // transaction, no reader slot and no turn on the reader mutex that
        // `MDB_NOTLS` takes at every begin.
        let txn = if self.all_ram {
            None
        } else {
            Some(self.env.read_txn().map_err(|e| err(self, e))?)
        };
        StoreMetrics::inc(&self.metrics.read_txns, 1);
        let handle = HeedRead {
            store: self,
            txn,
            arena: RefCell::new(Arena::new()),
            miss: MissTxn::new(),
        };
        f(&handle)
    }

    fn write(&self) -> Result<HeedWrite<'_>> {
        self.check_poison()?;
        // I1 and I15, enforced rather than assumed. Without this the second
        // caller would block inside LMDB's writer mutex — no deadline, no
        // typed error, and on a tokio worker no way back.
        if self
            .writer_out
            .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
            .is_err()
        {
            StoreMetrics::inc(&self.metrics.writer_busy, 1);
            return Err(StoreError::WriterBusy);
        }
        if self.all_ram {
            // Every keyspace is RAM: the handle holds no LMDB transaction (the
            // checkpoint opens its own), so the LMDB writer lock stays free for
            // the checkpoint thread.
            return Ok(HeedWrite {
                store: self,
                txn: None,
                poison: None,
                arena: RefCell::new(Arena::new()),
                scratch: Vec::new(),
            });
        }
        let txn = match self.env.write_txn() {
            Ok(t) => t,
            Err(e) => {
                self.writer_out.store(false, Ordering::Release);
                return Err(err(self, e));
            }
        };
        StoreMetrics::inc(&self.metrics.write_txns, 1);
        Ok(HeedWrite {
            store: self,
            txn: Some(txn),
            poison: None,
            arena: RefCell::new(Arena::new()),
            scratch: Vec::new(),
        })
    }

    fn entry_gate(&self) -> &EntryGate {
        &self.gate
    }

    fn take_arrivals(&self) -> Vec<u64> {
        let mut a = self.arrivals.lock().unwrap_or_else(|e| e.into_inner());
        std::mem::take(&mut *a).into_values().collect()
    }

    fn metrics(&self) -> &StoreMetrics {
        &self.metrics
    }

    fn map_usage(&self) -> MapUsage {
        let info = self.env.info();
        let page = self.env.stat().page_size as u64;
        MapUsage {
            map_bytes: info.map_size as u64,
            used_bytes: (info.last_page_number as u64 + 1) * page,
            readers_in_use: info.number_of_readers,
            max_readers: info.maximum_number_of_readers,
        }
    }

    fn ram_stats(&self) -> Vec<(&'static str, usize, usize)> {
        Keyspace::ALL
            .iter()
            .filter_map(|ks| self.ram(*ks).map(|t| (ks.name(), t.len(), t.dirty_len())))
            .collect()
    }

    fn max_key_len(&self) -> usize {
        self.max_key
    }

    fn force_sync(&self) -> Result<()> {
        // A standalone sync is a durable point's other half (§11.4 step 1–2):
        // if it fails, the bytes are not on the platter and the caller must
        // report no durable index. Same classification as
        // [`super::Writes::durable_commit`], for the same reason.
        //
        // It syncs what LMDB has COMMITTED; it does not checkpoint the RAM
        // keyspaces (only a durable cycle of the write handle does).
        self.sync_now().map_err(|e| {
            StoreMetrics::inc(&self.metrics.commit_failed, 1);
            StoreError::CommitFailed {
                durable: true,
                detail: e.to_string(),
            }
        })
    }

    fn copy_checkpoint(&self, dir: &Path) -> Result<(u64, u64)> {
        HeedStore::copy_checkpoint(self, dir)
    }

    fn txns_without_hashes(&self) -> Result<Vec<(u64, Vec<(u64, u64)>)>> {
        HeedStore::txns_without_hashes(self)
    }

    fn refill_txns(&self, pid: u64, rows: &[(u64, Vec<u8>)]) -> Result<usize> {
        HeedStore::refill_txns(self, pid, rows)
    }

    fn write_cut(&self, cut: &mut CheckpointCut) -> Result<()> {
        // A poisoned store writes no checkpoint: its last good one is what a
        // restart must find.
        let written = self.check_poison().and_then(|()| self.write_cut_inner(cut));
        match written {
            Ok(()) => {
                self.settle_cut();
                StoreMetrics::inc(&self.metrics.durable_commits, 1);
                Ok(())
            }
            Err(inner) => {
                StoreMetrics::inc(&self.metrics.commit_failed, 1);
                Err(StoreError::CommitFailed {
                    durable: true,
                    detail: inner.to_string(),
                })
            }
        }
    }

    fn restore_cut(&self, cut: CheckpointCut) {
        self.restore_cut_inner(cut)
    }

    fn trim_cache(&self) {
        HeedStore::trim_cache(self);
    }

    fn cache_whole(&self) -> bool {
        HeedStore::cache_whole(self)
    }

    fn is_cached(&self, ks: Keyspace, key: &[u8]) -> bool {
        HeedStore::is_cached(self, ks, key)
    }

    fn warm_apply_pids(&self, items: &[(crate::rsm::effect::Pid, bool)]) {
        HeedStore::warm_apply_pids(self, items);
    }

    fn resolve_qids_and_warm(
        &self,
        items: &[(crate::rsm::effect::Pid, bool)],
    ) -> Result<Vec<(crate::rsm::effect::Pid, Option<u64>)>> {
        HeedStore::resolve_qids_and_warm(self, items)
    }
}

// ---------------------------------------------------------------------------
// Range scans
// ---------------------------------------------------------------------------

/// The two ends of a range scan, shared by the LMDB walk and the RAM walk so a
/// scan behaves identically over either kind of keyspace.
///
/// THE PREFIX IS A RANGE, not just a stop condition. Walking from one end of
/// the whole keyspace and breaking at the first key that does not match is
/// right only when the prefix's rows happen to sit at that end: a reverse scan
/// for tenant `t1`'s newest dead letters would otherwise start on `t2`'s last
/// row and answer an EMPTY list. So both ends of the range are bounded by the
/// prefix, and `from` is CLAMPED into it; the walks keep a `break` as a belt
/// over the bounds.
///
/// `end` is [`super::prefix_end`] of a non-empty prefix (`None` for an empty
/// prefix, or one that is all `0xFF`).
fn scan_bounds<'a>(
    from: &'a [u8],
    prefix: &'a [u8],
    end: Option<&'a [u8]>,
    rev: bool,
) -> (Bound<&'a [u8]>, Bound<&'a [u8]>) {
    let lo: Bound<&[u8]> = match (from.is_empty(), prefix.is_empty()) {
        (true, true) => Bound::Unbounded,
        (true, false) => Bound::Included(prefix),
        // In reverse, `from` is the HIGH end (see `hi`); the walk runs down to
        // the start of the keyspace. Bounding the low end at `from` too made
        // the range `[from, from]`: a reverse scan returned at most the one row
        // AT `from` (pre-existing; found by the Phase C reference-walk test).
        (false, true) if rev => Bound::Unbounded,
        (false, true) => Bound::Included(from),
        // Forward with a resume point below the prefix range starts at the
        // prefix; in reverse, `from` bounds the other end and the low end is
        // the prefix itself.
        (false, false) => {
            if rev || from < prefix {
                Bound::Included(prefix)
            } else {
                Bound::Included(from)
            }
        }
    };
    let hi: Bound<&[u8]> = if rev && !from.is_empty() {
        match end {
            // A `from` at or past the end of the prefix range is clamped to
            // it, so the walk begins on the prefix's last row.
            Some(e) if from >= e => Bound::Excluded(e),
            _ => Bound::Included(from),
        }
    } else {
        match end {
            Some(e) => Bound::Excluded(e),
            None => Bound::Unbounded,
        }
    };
    (lo, hi)
}

/// One walk over an LMDB-direct keyspace, shared by the read and the write
/// handle so a scan behaves identically whether the apply thread or a reader
/// runs it.
///
/// Eight arguments because that is the range contract of [`super::Reads`] —
/// keyspace, start, prefix, limit, direction and the callback — plus the store
/// and the transaction the two handles hold differently. Splitting it into a
/// struct would only move the same six knobs.
#[allow(clippy::too_many_arguments)]
fn scan_with<'t>(
    store: &HeedStore,
    txn: &'t heed::RoTxn<'t>,
    ks: Keyspace,
    from: &[u8],
    prefix: &[u8],
    limit: usize,
    rev: bool,
    cb: &mut dyn FnMut(&[u8], &[u8]) -> bool,
) -> Result<usize> {
    if !from.is_empty() {
        store.check_key(ks, from)?;
    }
    let db = store.db(ks);
    let mut n = 0usize;

    let end = if prefix.is_empty() {
        None
    } else {
        super::prefix_end(prefix)
    };
    let range = scan_bounds(from, prefix, end.as_deref(), rev);

    macro_rules! walk {
        ($it:expr) => {{
            for row in $it {
                let (k, v) = row.map_err(|e| err(store, e))?;
                if !prefix.is_empty() && !k.starts_with(prefix) {
                    break;
                }
                // The adapter's own format row is not a row of `meta`.
                if ks == Keyspace::Meta && k == FORMAT_KEY {
                    continue;
                }
                let v = store.open_value(ks, k, v)?;
                n += 1;
                if !cb(k, v) {
                    break;
                }
                if n >= limit {
                    break;
                }
            }
        }};
    }

    if rev {
        walk!(db.rev_range(txn, &range).map_err(|e| err(store, e))?);
    } else {
        walk!(db.range(txn, &range).map_err(|e| err(store, e))?);
    }
    Ok(n)
}

/// The same walk over a RAM keyspace, with EXACTLY [`scan_with`]'s bounds,
/// prefix belt, `limit` (a limit of 0 still hands over the first row, as the
/// LMDB walk does) and early stop.
///
/// The rows are copied out in chunks of [`RAM_SCAN_FIRST`] to
/// [`RAM_SCAN_MAX_CHUNK`] rows under the table's locks
/// ([`RamTable::copy_range`]) and handed to `cb` with no lock held; the
/// next chunk resumes strictly past the last key handed over. Every key is
/// therefore seen at most once and in order, each with its value as of its
/// chunk — the live, read-uncommitted view the module header describes.
#[allow(clippy::too_many_arguments)]
fn ram_scan(
    store: &HeedStore,
    table: &RamTable,
    ks: Keyspace,
    from: &[u8],
    prefix: &[u8],
    limit: usize,
    rev: bool,
    cb: &mut dyn FnMut(&[u8], &[u8]) -> bool,
) -> Result<usize> {
    if !from.is_empty() {
        store.check_key(ks, from)?;
    }
    let end = if prefix.is_empty() {
        None
    } else {
        super::prefix_end(prefix)
    };
    let (lo, hi) = scan_bounds(from, prefix, end.as_deref(), rev);
    let want = limit.max(1);
    let mut n = 0usize;
    let mut buf = PooledBuf::take();
    let mut last: Vec<u8> = Vec::new();
    let mut have_last = false;
    let mut chunk = RAM_SCAN_FIRST;
    loop {
        let take = (want - n).min(chunk);
        chunk = (chunk * 2).min(RAM_SCAN_MAX_CHUNK);
        {
            let (clo, chi) = match (have_last, rev) {
                (false, _) => (lo, hi),
                (true, false) => (Bound::Excluded(&last[..]), hi),
                (true, true) => (lo, Bound::Excluded(&last[..])),
            };
            if !range_is_walkable(clo, chi) {
                break;
            }
            buf.clear();
            table.copy_range(clo, chi, rev, take, &mut buf);
        }
        let got = buf.len();
        for i in 0..got {
            let k = buf.key(i);
            if !prefix.is_empty() && !k.starts_with(prefix) {
                return Ok(n);
            }
            // The logical bytes (verified too with `verify_reads`), off the
            // table's locks, before the callback sees them.
            let val = store.ram_value(ks, k, buf.stored(i))?;
            n += 1;
            if !cb(k, val) || n >= want {
                return Ok(n);
            }
        }
        if got < take {
            break;
        }
        last.clear();
        last.extend_from_slice(buf.key(got - 1));
        have_last = true;
    }
    Ok(n)
}

// ---------------------------------------------------------------------------
// The read handle
// ---------------------------------------------------------------------------

/// `get_raw` over a RAM table: the stored value copied (or, when large,
/// pinned) into the handle's `arena` under the table's read lock, and its
/// logical bytes handed out, borrowed for as long as the handle.
#[inline]
fn ram_get<'a>(
    store: &HeedStore,
    t: &RamTable,
    arena: &'a RefCell<Arena>,
    ks: Keyspace,
    key: &[u8],
) -> Result<Option<&'a [u8]>> {
    let held = {
        let mut a = arena.borrow_mut();
        t.with(key, |v| a.hold(v))
    };
    match held {
        None => Ok(None),
        Some(p) => store.ram_value(ks, key, arena_slice(arena, p)).map(Some),
    }
}

/// `get_with` over a RAM table: `f` over the logical bytes, under the table's
/// read lock — no copy, no reference count, nothing kept by the handle.
#[inline]
fn ram_get_with(
    store: &HeedStore,
    t: &RamTable,
    ks: Keyspace,
    key: &[u8],
    f: &mut dyn FnMut(&[u8]),
) -> Result<bool> {
    let got = t.with(key, |v| match store.logical(ks, key, v) {
        Ok(b) => {
            f(b);
            Ok(())
        }
        Err(m) => Err(m),
    });
    match got {
        None => Ok(false),
        Some(Ok(())) => Ok(true),
        // The hook runs here, with the table's lock released.
        Some(Err(m)) => {
            Err(store.corrupt_found(integrity::mismatch_error(ks, key, m, "by a read")))
        }
    }
}

/// `get_raw` of any RAM table: [`ram_get`], or over a cached keyspace the
/// probe and, on a miss, LMDB.
#[inline]
fn table_get<'a, 's>(
    store: &'s HeedStore,
    miss: &MissTxn<'s>,
    t: &RamTable,
    arena: &'a RefCell<Arena>,
    ks: Keyspace,
    key: &[u8],
) -> Result<Option<&'a [u8]>> {
    if !store.is_partial(ks) {
        return ram_get(store, t, arena, ks, key);
    }
    let held = {
        let mut a = arena.borrow_mut();
        t.probe(key, |v| a.hold(v))
    };
    let p = match held {
        Probe::Hit(p) => p,
        Probe::Gone => return Ok(None),
        Probe::Miss => match store.load_row(miss, t, ks, key)? {
            None => return Ok(None),
            Some(v) => arena.borrow_mut().hold(&v),
        },
    };
    store.ram_value(ks, key, arena_slice(arena, p)).map(Some)
}

/// `get_with` of any RAM table ([`ram_get_with`], or the cached path).
#[inline]
fn table_get_with<'s>(
    store: &'s HeedStore,
    miss: &MissTxn<'s>,
    t: &RamTable,
    ks: Keyspace,
    key: &[u8],
    f: &mut dyn FnMut(&[u8]),
) -> Result<bool> {
    if !store.is_partial(ks) {
        return ram_get_with(store, t, ks, key, f);
    }
    let got = t.probe(key, |v| match store.logical(ks, key, v) {
        Ok(b) => {
            f(b);
            Ok(())
        }
        Err(m) => Err(m),
    });
    match got {
        Probe::Hit(Ok(())) => Ok(true),
        Probe::Hit(Err(m)) => {
            Err(store.corrupt_found(integrity::mismatch_error(ks, key, m, "by a read")))
        }
        Probe::Gone => Ok(false),
        Probe::Miss => match store.load_row(miss, t, ks, key)? {
            None => Ok(false),
            Some(v) => {
                f(store.ram_value(ks, key, &v)?);
                Ok(true)
            }
        },
    }
}

/// A scan of any RAM table ([`ram_scan`], or the merged walk of a cached one).
#[allow(clippy::too_many_arguments)]
#[inline]
fn table_scan<'s>(
    store: &'s HeedStore,
    miss: &MissTxn<'s>,
    t: &RamTable,
    ks: Keyspace,
    from: &[u8],
    prefix: &[u8],
    limit: usize,
    rev: bool,
    cb: &mut dyn FnMut(&[u8], &[u8]) -> bool,
) -> Result<usize> {
    if !store.is_partial(ks) {
        return ram_scan(store, t, ks, from, prefix, limit, rev, cb);
    }
    partial_scan(store, miss, t, ks, from, prefix, limit, rev, cb)
}

/// `count` of any RAM table: its row count, or a cached keyspace's walk.
fn table_count<'s>(
    store: &'s HeedStore,
    miss: &MissTxn<'s>,
    t: &RamTable,
    ks: Keyspace,
) -> Result<u64> {
    if !store.is_partial(ks) || store.is_complete(ks) {
        return Ok(t.len() as u64);
    }
    let mut n = 0u64;
    partial_scan(
        store,
        miss,
        t,
        ks,
        &[],
        &[],
        usize::MAX,
        false,
        &mut |_k, _v| {
            n += 1;
            true
        },
    )?;
    Ok(n)
}

/// One row of a merged chunk ([`partial_scan`]).
enum Pick {
    /// The chunk's RAM copy, at this index.
    Ram(usize),
    /// LMDB's row, at this index of the disk list.
    Disk(usize),
    /// A row of the disk list's key that RAM holds NOW (written or cached
    /// after the copy): its value now.
    Live(usize, RamVal),
}

/// The scan of a cached keyspace: [`ram_scan`]'s bounds, limit, order and
/// chunks, each chunk the RAM copy merged with LMDB's rows of the same range.
///
/// The two lists are cut at the nearer of their last keys (when one is full,
/// the other may hold keys past it). RAM wins a key both hold; a key only
/// LMDB holds is looked up in RAM again — written or cached since the copy:
/// that row; an unsettled delete: no row; neither: LMDB's row, which is then
/// the row, PROVIDED no cut settled meanwhile (one could have taken a delete
/// out of RAM's sight after LMDB's read): the chunk is read again when one did.
/// A complete table's chunk is its RAM copy alone, as a full table's.
#[allow(clippy::too_many_arguments)]
fn partial_scan<'s>(
    store: &'s HeedStore,
    miss: &MissTxn<'s>,
    table: &RamTable,
    ks: Keyspace,
    from: &[u8],
    prefix: &[u8],
    limit: usize,
    rev: bool,
    cb: &mut dyn FnMut(&[u8], &[u8]) -> bool,
) -> Result<usize> {
    if !from.is_empty() {
        store.check_key(ks, from)?;
    }
    let end = if prefix.is_empty() {
        None
    } else {
        super::prefix_end(prefix)
    };
    let (lo, hi) = scan_bounds(from, prefix, end.as_deref(), rev);
    let want = limit.max(1);
    let mut n = 0usize;
    let mut buf = PooledBuf::take();
    let mut disk: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
    let mut picks: Vec<Pick> = Vec::new();
    let mut last: Vec<u8> = Vec::new();
    let mut have_last = false;
    let mut chunk = RAM_SCAN_FIRST;
    loop {
        let take = (want - n).min(chunk).max(1);
        chunk = (chunk * 2).min(RAM_SCAN_MAX_CHUNK);
        let (clo, chi) = match (have_last, rev) {
            (false, _) => (lo, hi),
            (true, false) => (Bound::Excluded(&last[..]), hi),
            (true, true) => (lo, Bound::Excluded(&last[..])),
        };
        if !range_is_walkable(clo, chi) {
            break;
        }
        // The last key this chunk covers; `None`: the rest of the range.
        let front: Option<Vec<u8>> = loop {
            let mut seen = store.settled.load(Ordering::Acquire);
            buf.clear();
            table.copy_range(clo, chi, rev, take, &mut buf);
            let ram_full = buf.len() == take;
            picks.clear();
            disk.clear();
            if store.is_complete(ks) {
                picks.extend((0..buf.len()).map(Pick::Ram));
                break ram_full.then(|| buf.key(buf.len() - 1).to_vec());
            }
            // A kept snapshot may be older than `seen`: the check below is
            // then against its own tag.
            miss.with(store, |txn, tag| {
                seen = seen.min(tag);
                store.lmdb_range_in(txn, ks, clo, chi, rev, take, &mut disk)
            })?;
            #[cfg(test)]
            run_hook(&AFTER_SCAN_READ);
            let disk_full = disk.len() == take;
            let ram_end = ram_full.then(|| buf.key(buf.len() - 1));
            let disk_end = disk_full.then(|| &disk[disk.len() - 1].0[..]);
            let front: Option<Vec<u8>> = match (ram_end, disk_end) {
                (None, None) => None,
                (Some(a), None) => Some(a.to_vec()),
                (None, Some(b)) => Some(b.to_vec()),
                // The nearer in walk order.
                (Some(a), Some(b)) => Some(if (a <= b) != rev { a } else { b }.to_vec()),
            };
            let within = |k: &[u8]| match &front {
                None => true,
                Some(f) if rev => k >= &f[..],
                Some(f) => k <= &f[..],
            };
            let (mut i, mut j) = (0usize, 0usize);
            loop {
                let ki = (i < buf.len()).then(|| buf.key(i)).filter(|k| within(k));
                let kj = (j < disk.len())
                    .then(|| &disk[j].0[..])
                    .filter(|k| within(k));
                let take_disk = match (ki, kj) {
                    (None, None) => break,
                    (Some(_), None) => false,
                    (None, Some(_)) => true,
                    (Some(a), Some(b)) => {
                        let ord = if rev { b.cmp(a) } else { a.cmp(b) };
                        match ord {
                            std::cmp::Ordering::Less => false,
                            std::cmp::Ordering::Equal => {
                                // RAM's row wins.
                                j += 1;
                                false
                            }
                            std::cmp::Ordering::Greater => true,
                        }
                    }
                };
                if !take_disk {
                    picks.push(Pick::Ram(i));
                    i += 1;
                    continue;
                }
                match table.probe(&disk[j].0, |v| v.clone()) {
                    Probe::Hit(v) => picks.push(Pick::Live(j, v)),
                    Probe::Gone => {}
                    Probe::Miss => picks.push(Pick::Disk(j)),
                }
                j += 1;
            }
            if store.settled.load(Ordering::Acquire) == seen {
                break front;
            }
        };
        for p in &picks {
            let (k, val) = match p {
                Pick::Ram(i) => {
                    let k = buf.key(*i);
                    (k, store.ram_value(ks, k, buf.stored(*i))?)
                }
                Pick::Disk(j) => {
                    let (k, v) = &disk[*j];
                    (&k[..], store.open_value(ks, k, v)?)
                }
                Pick::Live(j, v) => {
                    let k = &disk[*j].0[..];
                    (k, store.ram_value(ks, k, v)?)
                }
            };
            if !prefix.is_empty() && !k.starts_with(prefix) {
                return Ok(n);
            }
            n += 1;
            if !cb(k, val) || n >= want {
                return Ok(n);
            }
        }
        let Some(f) = front else { break };
        last = f;
        have_last = true;
    }
    Ok(n)
}

/// A read transaction. It cannot outlive the [`Store::read`] call that made
/// it.
///
/// LMDB-direct keyspaces are read from the transaction's snapshot; RAM
/// keyspaces from the live tables (module header).
pub struct HeedRead<'s> {
    store: &'s HeedStore,
    /// `None` while every keyspace is in RAM: there is nothing to read from
    /// LMDB ([`Store::read`]).
    txn: Option<heed::RoTxn<'s, WithoutTls>>,
    /// The RAM values this handle has returned from `get_raw`, kept for as
    /// long as the handle ([`Arena`], [`arena_slice`]).
    arena: RefCell<Arena>,
    /// Its misses' LMDB snapshot ([`MissTxn`]), for its one call.
    miss: MissTxn<'s>,
}

impl<'s> HeedRead<'s> {
    /// The LMDB snapshot an LMDB-direct keyspace is read from.
    fn lmdb(&self) -> Result<&heed::RoTxn<'s, WithoutTls>> {
        self.txn.as_ref().ok_or_else(|| {
            StoreError::Io("no LMDB read transaction is open (every keyspace is RAM)".into())
        })
    }
}

impl super::Reads for HeedRead<'_> {
    fn max_key_len(&self) -> usize {
        self.store.max_key
    }

    fn pid_floor(&self) -> u64 {
        self.store.pid_floor
    }

    fn ram_value_bytes(&self, ks: Keyspace) -> Option<u64> {
        self.store.ram(ks).map(RamTable::value_bytes)
    }

    fn get_raw(&self, ks: Keyspace, key: &[u8]) -> Result<Option<&[u8]>> {
        self.store.check_key(ks, key)?;
        self.store.check_poison()?;
        if let Some(t) = self.store.ram(ks) {
            return table_get(self.store, &self.miss, t, &self.arena, ks, key);
        }
        if is_format_row(ks, key) {
            return Ok(None);
        }
        match self
            .store
            .db(ks)
            .get(self.lmdb()?, key)
            .map_err(|e| err(self.store, e))?
        {
            None => Ok(None),
            Some(stored) => self.store.open_value(ks, key, stored).map(Some),
        }
    }

    fn get_with(&self, ks: Keyspace, key: &[u8], f: &mut dyn FnMut(&[u8])) -> Result<bool> {
        self.store.check_key(ks, key)?;
        self.store.check_poison()?;
        if let Some(t) = self.store.ram(ks) {
            return table_get_with(self.store, &self.miss, t, ks, key, f);
        }
        match self.get_raw(ks, key)? {
            Some(v) => {
                f(v);
                Ok(true)
            }
            None => Ok(false),
        }
    }

    fn scan_raw(
        &self,
        ks: Keyspace,
        from: &[u8],
        prefix: &[u8],
        limit: usize,
        cb: &mut dyn FnMut(&[u8], &[u8]) -> bool,
    ) -> Result<usize> {
        self.store.check_poison()?;
        if let Some(t) = self.store.ram(ks) {
            return table_scan(
                self.store, &self.miss, t, ks, from, prefix, limit, false, cb,
            );
        }
        scan_with(self.store, self.lmdb()?, ks, from, prefix, limit, false, cb)
    }

    fn scan_rev_raw(
        &self,
        ks: Keyspace,
        from: &[u8],
        prefix: &[u8],
        limit: usize,
        cb: &mut dyn FnMut(&[u8], &[u8]) -> bool,
    ) -> Result<usize> {
        self.store.check_poison()?;
        if let Some(t) = self.store.ram(ks) {
            return table_scan(self.store, &self.miss, t, ks, from, prefix, limit, true, cb);
        }
        scan_with(self.store, self.lmdb()?, ks, from, prefix, limit, true, cb)
    }

    fn count(&self, ks: Keyspace) -> Result<u64> {
        self.store.check_poison()?;
        match self.store.ram(ks) {
            // The table's own row counts, not a walk of every row.
            Some(t) => table_count(self.store, &self.miss, t, ks),
            None => ram_count_by_scan(self, ks),
        }
    }
}

/// [`super::Reads::count`]'s walk, for a keyspace outside RAM.
fn ram_count_by_scan<R: super::Reads + ?Sized>(r: &R, ks: Keyspace) -> Result<u64> {
    let mut n = 0u64;
    r.scan_raw(ks, &[], &[], usize::MAX, &mut |_k, _v| {
        n += 1;
        true
    })?;
    Ok(n)
}

/// The adapter's own format row ([`integrity::FORMAT_KEY`] in `meta`), which
/// the keyspace API neither reads, writes nor deletes.
#[inline]
fn is_format_row(ks: Keyspace, key: &[u8]) -> bool {
    ks == Keyspace::Meta && key == FORMAT_KEY
}

/// The refusal of a write or a delete of the format row through the keyspace
/// API: it describes this node's file, and a caller that rewrote it could make
/// the store unreadable at the next open.
fn format_row_refused() -> StoreError {
    StoreError::Io(format!(
        "`meta/{}` is the store's own format row and is not written through the keyspace API",
        String::from_utf8_lossy(FORMAT_KEY)
    ))
}

// ---------------------------------------------------------------------------
// The write handle
// ---------------------------------------------------------------------------

/// The apply thread's open write transaction (I1: nothing else has one).
///
/// It stays open ACROSS entries and is committed on the cadence of §11.3, so
/// [`super::Writes::commit`] ends one transaction and opens the next rather
/// than consuming the handle.
///
/// RAM keyspaces are written straight into the live tables; see the module
/// header for what a commit, a durable commit and an abort mean for them.
pub struct HeedWrite<'s> {
    store: &'s HeedStore,
    /// The open LMDB transaction. On an all-RAM store (`HeedStore::all_ram`)
    /// it is `None` between durable points: nothing but a checkpoint writes
    /// LMDB. Otherwise `None` only when the handle is poisoned (a commit that
    /// did not happen, or a transaction that could not be opened).
    txn: Option<RwTxn<'s>>,
    /// What ended this handle. Once a commit has failed there is no
    /// transaction to go back to and nothing to retry, so every later call
    /// answers the SAME fatal error instead of a vague "the write transaction
    /// is closed", which `fatal()` would read as continuable.
    poison: Option<StoreError>,
    /// The RAM values `get_raw` has returned since the last `&mut self` call,
    /// kept for the `&self` borrows they were returned under ([`Arena`],
    /// [`arena_slice`]). Every `&mut self` method clears it first — no borrow
    /// can be outstanding then — so it never grows past one run of reads.
    arena: RefCell<Arena>,
    /// `upsert_raw`'s buffer, kept between calls.
    scratch: Vec<u8>,
}

impl Drop for HeedWrite<'_> {
    fn drop(&mut self) {
        // Abort FIRST, then give the write right back. `Drop::drop` runs
        // before the fields are dropped, so releasing the right here would
        // open a window in which the next caller passes the guard and then
        // blocks inside LMDB's writer mutex on this very transaction — the
        // deadline-less wait the guard exists to prevent.
        //
        // RAM writes are NOT undone: they stay dirty for the next checkpoint
        // (module header).
        if let Some(txn) = self.txn.take() {
            txn.abort();
        }
        self.store.writer_out.store(false, Ordering::Release);
    }
}

impl<'s> HeedWrite<'s> {
    fn txn(&self) -> Result<&RwTxn<'s>> {
        self.usable()?;
        self.txn.as_ref().ok_or_else(|| {
            StoreError::Io("no LMDB write transaction is open (every keyspace is RAM)".into())
        })
    }

    fn txn_mut(&mut self) -> Result<&mut RwTxn<'s>> {
        self.usable()?;
        if self.txn.is_none() {
            // An all-RAM handle opens none up front; an LMDB-direct write (no
            // keyspace is one today) opens it on demand.
            let t = self.store.env.write_txn().map_err(|e| err(self.store, e))?;
            StoreMetrics::inc(&self.store.metrics.write_txns, 1);
            self.txn = Some(t);
        }
        // The borrow checker will not let `poisoned()` run while `txn` is
        // borrowed mutably, so the error is built first.
        let e = self.poisoned();
        self.txn.as_mut().ok_or(e)
    }

    /// The poison check a RAM access makes in place of borrowing the
    /// transaction: a dead handle answers its fatal error for every keyspace,
    /// and so does a handle on a store that found a corrupt value.
    fn usable(&self) -> Result<()> {
        if self.poison.is_some() || (!self.store.all_ram && self.txn.is_none()) {
            return Err(self.poisoned());
        }
        self.store.check_poison()
    }

    /// Drop every value `get_raw` handed out. Only callable with `&mut self`,
    /// i.e. when no slice borrowed from `&self` can still be alive.
    fn release_arena(&mut self) {
        self.arena.get_mut().clear();
    }

    /// TEST ONLY: how many RAM values the arena is holding.
    #[cfg(test)]
    pub fn arena_len(&self) -> usize {
        self.arena.borrow().len()
    }

    /// What a poisoned handle answers. Never `None` in practice: `txn` is only
    /// taken with a poison recorded.
    fn poisoned(&self) -> StoreError {
        self.poison
            .clone()
            .unwrap_or_else(|| StoreError::Io("the write transaction is closed".into()))
    }

    /// Record why this handle ended, and answer it.
    fn poison(&mut self, e: StoreError) -> StoreError {
        if self.poison.is_none() {
            self.poison = Some(e);
        }
        self.poisoned()
    }

    /// A commit that DID NOT HAPPEN (§11.3, or the durable point of §11.4).
    /// Fatal, counted, and it poisons the handle: the transaction is gone and
    /// there is nothing to retry on.
    fn commit_failed(&mut self, durable: bool, inner: StoreError) -> StoreError {
        StoreMetrics::inc(&self.store.metrics.commit_failed, 1);
        self.poison(StoreError::CommitFailed {
            durable,
            detail: inner.to_string(),
        })
    }

    /// End the open transaction and start the next one.
    ///
    /// NON-DURABLE (`durable == false`, and the store not opened
    /// `sync_every_commit`): commit the LMDB transaction, which carries the
    /// LMDB-direct keyspaces only. RAM keys stay dirty.
    ///
    /// DURABLE: first drain every dirty RAM key into the transaction, then
    /// commit, then sync — the checkpoint (module header). Both legs of a
    /// durable point are checked: `mdb_txn_commit` and then
    /// `mdb_env_sync(env, 1)`. A failure in either one (or in the drain)
    /// means the durable point did not happen, and the caller must NOT report
    /// a durable index for it (§11.4 step 3) — reporting one lets the
    /// replicator truncate its log behind a point that is not on the platter,
    /// which a later crash turns into acknowledged effects no replay can bring
    /// back (I4, I11). On Linux the kernel consumes the fsync error and drops
    /// the dirty pages, so the next sync succeeds silently: this return value
    /// is the only notice. The drained keys go back to their dirty sets on any
    /// failure.
    fn cycle(&mut self, durable: bool) -> Result<()> {
        self.release_arena();
        // A store that found a corrupt value commits nothing more: its last
        // good checkpoint is what a restart must find.
        self.store.check_poison()?;
        if self.store.all_ram {
            return self.cycle_ram(durable);
        }
        let durable_leg = durable || self.store.sync_every_commit;
        let Some(mut txn) = self.txn.take() else {
            return Err(self.poisoned());
        };
        let mut taken: Vec<(usize, Vec<RamKey>)> = Vec::new();
        if durable_leg {
            if let Err(inner) = self.store.drain_dirty(&mut txn, &mut taken) {
                txn.abort();
                self.store.restore_dirty(taken);
                return Err(self.commit_failed(true, inner));
            }
        }
        if let Err(e) = txn.commit() {
            let inner = err(self.store, e);
            self.store.restore_dirty(taken);
            return Err(self.commit_failed(durable_leg, inner));
        }
        if durable_leg {
            if let Err(inner) = self.store.sync_now() {
                self.store.restore_dirty(taken);
                return Err(self.commit_failed(true, inner));
            }
            StoreMetrics::inc(&self.store.metrics.durable_commits, 1);
        } else {
            StoreMetrics::inc(&self.store.metrics.commits, 1);
        }
        drop(taken);
        let next = match self.store.env.write_txn() {
            Ok(t) => t,
            Err(e) => {
                let inner = err(self.store, e);
                return Err(self.poison(inner));
            }
        };
        StoreMetrics::inc(&self.store.metrics.write_txns, 1);
        self.txn = Some(next);
        Ok(())
    }

    /// [`HeedWrite::cycle`] on an all-RAM store. A plain commit has nothing to
    /// write — every row is RAM, and LMDB is only ever a checkpoint — so it
    /// only counts. A durable one writes the checkpoint inline: the cut, one
    /// transaction, its commit and the sync (the same work the checkpoint
    /// thread does for [`super::Writes::take_cut`]). A failure hands the cut
    /// back to the dirty sets and poisons the handle, exactly as the drain of
    /// the LMDB-transaction path does.
    fn cycle_ram(&mut self, durable: bool) -> Result<()> {
        self.usable()?;
        // A stray LMDB-direct transaction (none exists while every keyspace is
        // RAM) is committed with the cycle, never left open across it.
        if let Some(txn) = self.txn.take() {
            if let Err(e) = txn.commit() {
                let inner = err(self.store, e);
                return Err(self.commit_failed(durable, inner));
            }
        }
        let durable_leg = durable || self.store.sync_every_commit;
        if !durable_leg {
            StoreMetrics::inc(&self.store.metrics.commits, 1);
            return Ok(());
        }
        let cut = self.store.cut_dirty();
        match self.store.write_cut_inner(&cut) {
            Ok(()) => {
                self.store.settle_cut();
                drop(cut);
                StoreMetrics::inc(&self.store.metrics.durable_commits, 1);
                self.store.trim_cache();
                Ok(())
            }
            Err(inner) => {
                self.store.restore_cut_inner(cut);
                Err(self.commit_failed(true, inner))
            }
        }
    }

    /// Empty one keyspace. LMDB-direct: `mdb_drop` with `del = 0`, O(1). RAM:
    /// the table empties at once and every row it held becomes a dirty delete,
    /// so the checkpoint loses them at the next durable cycle. Used by
    /// [`super::Writes::clear_node_local`].
    fn clear(&mut self, ks: Keyspace) -> Result<()> {
        self.release_arena();
        let store = self.store;
        if let Some(t) = store.ram(ks) {
            self.usable()?;
            if store.is_partial(ks) {
                return store.clear_partial(t, ks);
            }
            t.clear();
            return Ok(());
        }
        let db = *store.db(ks);
        let txn = self.txn_mut()?;
        db.clear(txn).map_err(|e| err(store, e))
    }
}

impl super::Reads for HeedWrite<'_> {
    fn max_key_len(&self) -> usize {
        self.store.max_key
    }

    fn pid_floor(&self) -> u64 {
        self.store.pid_floor
    }

    fn ram_value_bytes(&self, ks: Keyspace) -> Option<u64> {
        self.store.ram(ks).map(RamTable::value_bytes)
    }

    fn get_raw(&self, ks: Keyspace, key: &[u8]) -> Result<Option<&[u8]>> {
        self.store.check_key(ks, key)?;
        if let Some(t) = self.store.ram(ks) {
            self.usable()?;
            return table_get(self.store, &MissTxn::new(), t, &self.arena, ks, key);
        }
        if is_format_row(ks, key) {
            return Ok(None);
        }
        match self
            .store
            .db(ks)
            .get(self.txn()?, key)
            .map_err(|e| err(self.store, e))?
        {
            None => Ok(None),
            Some(stored) => self.store.open_value(ks, key, stored).map(Some),
        }
    }

    fn get_with(&self, ks: Keyspace, key: &[u8], f: &mut dyn FnMut(&[u8])) -> Result<bool> {
        self.store.check_key(ks, key)?;
        if let Some(t) = self.store.ram(ks) {
            self.usable()?;
            return table_get_with(self.store, &MissTxn::new(), t, ks, key, f);
        }
        match self.get_raw(ks, key)? {
            Some(v) => {
                f(v);
                Ok(true)
            }
            None => Ok(false),
        }
    }

    fn scan_raw(
        &self,
        ks: Keyspace,
        from: &[u8],
        prefix: &[u8],
        limit: usize,
        cb: &mut dyn FnMut(&[u8], &[u8]) -> bool,
    ) -> Result<usize> {
        if let Some(t) = self.store.ram(ks) {
            self.usable()?;
            return table_scan(
                self.store,
                &MissTxn::new(),
                t,
                ks,
                from,
                prefix,
                limit,
                false,
                cb,
            );
        }
        let txn = self.txn()?;
        scan_with(self.store, txn, ks, from, prefix, limit, false, cb)
    }

    fn scan_rev_raw(
        &self,
        ks: Keyspace,
        from: &[u8],
        prefix: &[u8],
        limit: usize,
        cb: &mut dyn FnMut(&[u8], &[u8]) -> bool,
    ) -> Result<usize> {
        if let Some(t) = self.store.ram(ks) {
            self.usable()?;
            return table_scan(
                self.store,
                &MissTxn::new(),
                t,
                ks,
                from,
                prefix,
                limit,
                true,
                cb,
            );
        }
        let txn = self.txn()?;
        scan_with(self.store, txn, ks, from, prefix, limit, true, cb)
    }

    fn count(&self, ks: Keyspace) -> Result<u64> {
        match self.store.ram(ks) {
            Some(t) => {
                self.usable()?;
                table_count(self.store, &MissTxn::new(), t, ks)
            }
            None => ram_count_by_scan(self, ks),
        }
    }
}

impl super::Writes for HeedWrite<'_> {
    fn note_arrival(&self, pid: crate::rsm::effect::Pid) {
        self.store.note_arrival(pid);
    }

    fn refill_arrived(
        &self,
        pid: crate::rsm::effect::Pid,
        base: u64,
        hashes: &[u8],
    ) -> Result<bool> {
        self.store.refill_txns_row(pid, base, hashes)
    }

    fn put_raw(&mut self, ks: Keyspace, key: &[u8], val: &[u8]) -> Result<()> {
        self.release_arena();
        self.store.check_key(ks, key)?;
        if is_format_row(ks, key) {
            return Err(format_row_refused());
        }
        let store = self.store;
        // Held until the row has landed.
        let _noted = (store.watches.on()).then(|| store.watches.note(&*self, ks, key, Some(val)));
        let n = (key.len() + val.len()) as u64;
        if let Some(t) = store.ram(ks) {
            self.usable()?;
            store.ram_put(t, ks, key, val);
        } else {
            let db = *store.db(ks);
            let (checksummed, seed) = (store.checksummed, store.seeds[ks.slot()]);
            let txn = self.txn_mut()?;
            if checksummed {
                db.put_reserved(txn, key, val.len() + CHECKSUM_LEN, |space| {
                    space.write_all(val)?;
                    space.write_all(&integrity::checksum(seed, key, val).to_le_bytes())
                })
                .map_err(|e| err(store, e))?;
            } else {
                db.put(txn, key, val).map_err(|e| err(store, e))?;
            }
        }
        StoreMetrics::inc(&store.metrics.rows_put, 1);
        StoreMetrics::inc(&store.metrics.logical_bytes, n);
        Ok(())
    }

    fn upsert_raw(&mut self, ks: Keyspace, key: &[u8], f: &mut UpsertFn<'_>) -> Result<bool> {
        self.release_arena();
        self.store.check_key(ks, key)?;
        if is_format_row(ks, key) {
            return Err(format_row_refused());
        }
        let store = self.store;
        let Some(t) = store.ram(ks) else {
            // No keyspace is outside RAM today: the read-then-write default.
            let cur = super::Reads::get_raw(self, ks, key)?.map(<[u8]>::to_vec);
            let mut out = Vec::new();
            if f(cur.as_deref(), &mut out) {
                self.put_raw(ks, key, &out)?;
            }
            return Ok(cur.is_some());
        };
        self.usable()?;
        let (existed, written) = store.ram_upsert(t, ks, key, &mut self.scratch, f)?;
        if let Some(n) = written {
            StoreMetrics::inc(&store.metrics.rows_put, 1);
            StoreMetrics::inc(&store.metrics.logical_bytes, (key.len() + n) as u64);
            if store.watches.on() {
                let now = super::Reads::get_raw(&*self, ks, key)?.map(<[u8]>::to_vec);
                drop(store.watches.note(&*self, ks, key, now.as_deref()));
            }
        }
        Ok(existed)
    }

    fn del_raw(&mut self, ks: Keyspace, key: &[u8]) -> Result<bool> {
        self.release_arena();
        self.store.check_key(ks, key)?;
        if is_format_row(ks, key) {
            return Err(format_row_refused());
        }
        let store = self.store;
        // Held until the row is gone.
        let _noted = (store.watches.on()).then(|| store.watches.note(&*self, ks, key, None));
        let had = if let Some(t) = store.ram(ks) {
            self.usable()?;
            // The removed value is freed here, outside the table's lock.
            store.table_remove(t, ks, key)?
        } else {
            let db = *store.db(ks);
            let txn = self.txn_mut()?;
            db.delete(txn, key).map_err(|e| err(store, e))?
        };
        if had {
            StoreMetrics::inc(&store.metrics.rows_deleted, 1);
        }
        Ok(had)
    }

    fn delete_range(
        &mut self,
        ks: Keyspace,
        from: &[u8],
        prefix: &[u8],
        limit: usize,
    ) -> Result<(usize, Option<Vec<u8>>)> {
        self.release_arena();
        delete_range_via(self, self.store.max_key, ks, from, prefix, limit)
    }

    fn commit(&mut self) -> Result<()> {
        self.cycle(false)
    }

    fn durable_commit(&mut self) -> Result<()> {
        self.cycle(true)
    }

    fn can_cut(&self) -> bool {
        self.store.all_ram && !self.store.sync_every_commit && self.poison.is_none()
    }

    fn take_cut(&mut self) -> Result<Option<CheckpointCut>> {
        self.release_arena();
        self.usable()?;
        if !self.can_cut() {
            return Ok(None);
        }
        // A stray LMDB-direct transaction (none exists while every keyspace is
        // RAM) must not stay open: the checkpoint thread needs the LMDB writer
        // lock. Committing it is the plain commit it would have had.
        if let Some(txn) = self.txn.take() {
            if let Err(e) = txn.commit() {
                let inner = err(self.store, e);
                return Err(self.commit_failed(false, inner));
            }
        }
        StoreMetrics::inc(&self.store.metrics.commits, 1);
        Ok(Some(self.store.cut_dirty()))
    }

    fn abort(&mut self) -> Result<()> {
        self.release_arena();
        if self.poison.is_some() {
            // Nothing to throw away, and the next transaction must not make a
            // failed commit look survivable.
            return Err(self.poisoned());
        }
        // Throws away the LMDB-direct writes only: RAM writes are not undone
        // (module header).
        if let Some(txn) = self.txn.take() {
            txn.abort();
        }
        if self.store.all_ram {
            // No transaction is held between durable points (see `txn`).
            return Ok(());
        }
        let next = match self.store.env.write_txn() {
            Ok(t) => t,
            Err(e) => {
                let inner = err(self.store, e);
                return Err(self.poison(inner));
            }
        };
        StoreMetrics::inc(&self.store.metrics.write_txns, 1);
        self.txn = Some(next);
        Ok(())
    }

    fn clear_node_local(&mut self) -> Result<()> {
        self.release_arena();
        // Every row of a keyspace at once: no other writer may be in it.
        self.store
            .assert_no_shard("clearing the node-local keyspaces");
        for ks in Keyspace::ALL {
            if ks.scope() == Scope::NodeLocal {
                self.clear(ks)?;
            }
        }
        Ok(())
    }
}

/// `delete_range` of both writing handles: collect first, delete second (the
/// scan hands out keys the deletes then need). `limit` bounds the buffer,
/// which is what makes a `DeleteChunk` bounded (§5.2 rules).
fn delete_range_via<W: super::Writes + ?Sized>(
    w: &mut W,
    max_key: usize,
    ks: Keyspace,
    from: &[u8],
    prefix: &[u8],
    limit: usize,
) -> Result<(usize, Option<Vec<u8>>)> {
    let mut victims: Vec<Vec<u8>> = Vec::with_capacity(limit.min(4096));
    w.scan_raw(ks, from, prefix, limit, &mut |k, _v| {
        victims.push(k.to_vec());
        true
    })?;
    let mut resume: Option<Vec<u8>> = None;
    if victims.len() == limit {
        // One past the last deleted key. NOT `last ‖ 0x00`: for a key at the
        // engine's limit that is a key the engine cannot hold, and every later
        // chunk would be refused with `KeyTooLong` — see
        // [`super::resume_after`]. `None` means no storable key is greater, so
        // the range is exhausted.
        if let Some(last) = victims.last() {
            resume = super::resume_after(last, max_key);
        }
    }
    for k in &victims {
        w.del_raw(ks, k)?;
    }
    Ok((victims.len(), resume))
}

// ---------------------------------------------------------------------------
// Shard writers (the sharded apply)
// ---------------------------------------------------------------------------

/// A concurrent writer of the RAM keyspaces ([`HeedStore::shard_writer`]).
///
/// The sharded apply runs the effects of different partitions on different
/// threads, each with one of these, while its coordinator keeps the write
/// handle. A shard writer reads and writes the live RAM tables exactly as the
/// write handle does — `put_raw` seals the value, every write marks its key
/// dirty, a read sees every writer's rows at once — so the next checkpoint
/// carries what it wrote. The typed reads and writes are its too
/// ([`super::TypedReads`], [`super::TypedWrites`]).
///
/// # The contract
///
/// - No two writers — shard writers, or one and the write handle — write the
///   same KEY at once. Different keys of one keyspace are fine, in every
///   keyspace (the name-keyed ones included): each mutation holds the write
///   lock of the stripe or table that holds its row, dirty set included.
///   [`super::Writes::upsert_raw`] — and so `add_counter` and
///   `update_partition_tail` — is atomic even on ONE key shared by writers;
///   the other read-then-write helpers (`put_dlq`'s position list, `put_kv`,
///   `put_timer`, `set_file_len`) are not, so a row two shards would both
///   update through them belongs to the coordinator.
/// - No engine transaction: `commit` and `durable_commit` refuse, `take_cut`
///   has nothing to cut, `abort` is a no-op (RAM writes are never undone, as
///   on the write handle) and `clear_node_local` refuses.
/// - The coordinator commits, takes a checkpoint cut or runs a durable cycle
///   on the write handle only once every shard writer is DROPPED — its shards
///   joined — so the cut is the image between two entries. Debug builds assert
///   it: the store counts the shard writers alive.
/// - `Send`, not `Sync`: one thread uses a handle at a time. `get_raw` keeps
///   what it hands out until the handle's next `&mut` call, as the write
///   handle does.
pub struct ShardWrite<'s> {
    store: &'s HeedStore,
    arena: RefCell<Arena>,
    /// `upsert_raw`'s buffer, kept between calls.
    scratch: Vec<u8>,
    /// Counted here and added to the store's metrics at the drop: N shards
    /// bumping shared counters per row would meet on their cache line.
    rows_put: u64,
    rows_deleted: u64,
    logical_bytes: u64,
}

impl HeedStore {
    /// A shard writer (see [`ShardWrite`]). Refused on a poisoned store, and
    /// on a store with a keyspace outside RAM (none today: a shard writer has
    /// no engine transaction to write one through).
    pub fn shard_writer(&self) -> Result<ShardWrite<'_>> {
        self.check_poison()?;
        if !self.all_ram {
            return Err(StoreError::Io(
                "a shard writer needs every keyspace in RAM".into(),
            ));
        }
        self.shards.fetch_add(1, Ordering::AcqRel);
        Ok(ShardWrite {
            store: self,
            arena: RefCell::new(Arena::new()),
            scratch: Vec::new(),
            rows_put: 0,
            rows_deleted: 0,
            logical_bytes: 0,
        })
    }

    /// Shard writers alive now.
    pub fn shard_writers(&self) -> usize {
        self.shards.load(Ordering::Acquire)
    }
}

impl Drop for ShardWrite<'_> {
    fn drop(&mut self) {
        let m = &self.store.metrics;
        StoreMetrics::inc(&m.rows_put, self.rows_put);
        StoreMetrics::inc(&m.rows_deleted, self.rows_deleted);
        StoreMetrics::inc(&m.logical_bytes, self.logical_bytes);
        self.store.shards.fetch_sub(1, Ordering::AcqRel);
    }
}

impl ShardWrite<'_> {
    /// The RAM table of `ks` (every keyspace has one: `shard_writer` refuses
    /// a store where one does not).
    fn table(&self, ks: Keyspace) -> Result<&RamTable> {
        self.store.check_poison()?;
        self.store
            .ram(ks)
            .ok_or_else(|| StoreError::Io(format!("{} is not a RAM keyspace", ks.name())))
    }

    /// TEST ONLY: how many values the arena is holding.
    #[cfg(test)]
    pub fn arena_len(&self) -> usize {
        self.arena.borrow().len()
    }

    fn refused(what: &str) -> StoreError {
        StoreError::Io(format!(
            "a shard writer does not {what}: the coordinator does, on the write handle, \
             with every shard writer dropped"
        ))
    }
}

impl super::Reads for ShardWrite<'_> {
    fn max_key_len(&self) -> usize {
        self.store.max_key
    }

    fn pid_floor(&self) -> u64 {
        self.store.pid_floor
    }

    fn ram_value_bytes(&self, ks: Keyspace) -> Option<u64> {
        self.store.ram(ks).map(RamTable::value_bytes)
    }

    fn get_raw(&self, ks: Keyspace, key: &[u8]) -> Result<Option<&[u8]>> {
        self.store.check_key(ks, key)?;
        let t = self.table(ks)?;
        table_get(self.store, &MissTxn::new(), t, &self.arena, ks, key)
    }

    fn get_with(&self, ks: Keyspace, key: &[u8], f: &mut dyn FnMut(&[u8])) -> Result<bool> {
        self.store.check_key(ks, key)?;
        let t = self.table(ks)?;
        table_get_with(self.store, &MissTxn::new(), t, ks, key, f)
    }

    fn scan_raw(
        &self,
        ks: Keyspace,
        from: &[u8],
        prefix: &[u8],
        limit: usize,
        cb: &mut dyn FnMut(&[u8], &[u8]) -> bool,
    ) -> Result<usize> {
        let t = self.table(ks)?;
        table_scan(
            self.store,
            &MissTxn::new(),
            t,
            ks,
            from,
            prefix,
            limit,
            false,
            cb,
        )
    }

    fn scan_rev_raw(
        &self,
        ks: Keyspace,
        from: &[u8],
        prefix: &[u8],
        limit: usize,
        cb: &mut dyn FnMut(&[u8], &[u8]) -> bool,
    ) -> Result<usize> {
        let t = self.table(ks)?;
        table_scan(
            self.store,
            &MissTxn::new(),
            t,
            ks,
            from,
            prefix,
            limit,
            true,
            cb,
        )
    }

    fn count(&self, ks: Keyspace) -> Result<u64> {
        let t = self.table(ks)?;
        table_count(self.store, &MissTxn::new(), t, ks)
    }
}

impl super::Writes for ShardWrite<'_> {
    fn note_arrival(&self, pid: crate::rsm::effect::Pid) {
        self.store.note_arrival(pid);
    }

    fn refill_arrived(
        &self,
        pid: crate::rsm::effect::Pid,
        base: u64,
        hashes: &[u8],
    ) -> Result<bool> {
        self.store.refill_txns_row(pid, base, hashes)
    }

    fn put_raw(&mut self, ks: Keyspace, key: &[u8], val: &[u8]) -> Result<()> {
        self.arena.get_mut().clear();
        self.store.check_key(ks, key)?;
        if is_format_row(ks, key) {
            return Err(format_row_refused());
        }
        let t = self.table(ks)?;
        let store = self.store;
        // Held until the row has landed.
        let _noted = (store.watches.on()).then(|| store.watches.note(&*self, ks, key, Some(val)));
        store.ram_put(t, ks, key, val);
        self.rows_put += 1;
        self.logical_bytes += (key.len() + val.len()) as u64;
        Ok(())
    }

    fn upsert_raw(&mut self, ks: Keyspace, key: &[u8], f: &mut UpsertFn<'_>) -> Result<bool> {
        self.arena.get_mut().clear();
        self.store.check_key(ks, key)?;
        if is_format_row(ks, key) {
            return Err(format_row_refused());
        }
        let store = self.store;
        store.check_poison()?;
        let t = store
            .ram(ks)
            .ok_or_else(|| StoreError::Io(format!("{} is not a RAM keyspace", ks.name())))?;
        let (existed, written) = store.ram_upsert(t, ks, key, &mut self.scratch, f)?;
        if let Some(n) = written {
            self.rows_put += 1;
            self.logical_bytes += (key.len() + n) as u64;
            if store.watches.on() {
                let now = super::Reads::get_raw(&*self, ks, key)?.map(<[u8]>::to_vec);
                drop(store.watches.note(&*self, ks, key, now.as_deref()));
            }
        }
        Ok(existed)
    }

    fn del_raw(&mut self, ks: Keyspace, key: &[u8]) -> Result<bool> {
        self.arena.get_mut().clear();
        self.store.check_key(ks, key)?;
        if is_format_row(ks, key) {
            return Err(format_row_refused());
        }
        let t = self.table(ks)?;
        let store = self.store;
        // Held until the row is gone.
        let _noted = (store.watches.on()).then(|| store.watches.note(&*self, ks, key, None));
        // The removed value is freed here, outside the table's lock.
        let had = store.table_remove(t, ks, key)?;
        if had {
            self.rows_deleted += 1;
        }
        Ok(had)
    }

    fn delete_range(
        &mut self,
        ks: Keyspace,
        from: &[u8],
        prefix: &[u8],
        limit: usize,
    ) -> Result<(usize, Option<Vec<u8>>)> {
        self.arena.get_mut().clear();
        let max_key = self.store.max_key;
        delete_range_via(self, max_key, ks, from, prefix, limit)
    }

    fn commit(&mut self) -> Result<()> {
        Err(ShardWrite::refused("commit"))
    }

    fn durable_commit(&mut self) -> Result<()> {
        Err(ShardWrite::refused("run a durable cycle"))
    }

    fn abort(&mut self) -> Result<()> {
        // Nothing to throw away: RAM writes are never undone (module header).
        self.arena.get_mut().clear();
        Ok(())
    }

    fn clear_node_local(&mut self) -> Result<()> {
        Err(ShardWrite::refused("clear the node-local keyspaces"))
    }
}

// ---------------------------------------------------------------------------
// Format 1: the format row, the migration, the verified load, the scrub
// ---------------------------------------------------------------------------

/// An LMDB error met while WALKING a keyspace: a page LMDB could not read
/// (`MDB_CORRUPTED`, `MDB_PAGE_NOTFOUND`, `MDB_INVALID`) is damage to this
/// node's file and answers [`StoreError::CorruptValue`] at the last key walked;
/// anything else keeps its ordinary meaning.
fn walk_error(ks: Keyspace, after: Option<&[u8]>, e: heed::Error) -> StoreError {
    use heed::MdbError;
    match e {
        heed::Error::Mdb(MdbError::Corrupted | MdbError::PageNotFound | MdbError::Invalid) => {
            let detail = format!("LMDB could not read a page of this keyspace ({e})");
            match after {
                Some(k) => StoreError::corrupt_value(ks, k, format!("{detail}, after this key")),
                None => StoreError::corrupt_value(ks, &[], detail),
            }
        }
        other => StoreError::Mdb(format!("walk {}: {other}", ks.name())),
    }
}

/// A key that does not sort after the one before it: the walk left the
/// B-tree's order, which only a damaged page does.
fn order_error(ks: Keyspace, prev: &[u8], k: &[u8]) -> StoreError {
    StoreError::corrupt_value(
        ks,
        k,
        format!(
            "key out of order: it follows {} in the B-tree walk",
            integrity::render_key(prev)
        ),
    )
}

/// A B-tree whose walk and whose own header disagree about its row count: a
/// damaged branch page skipped or repeated a subtree.
fn count_error(ks: Keyspace, walked: u64, header: u64) -> StoreError {
    StoreError::corrupt_value(
        ks,
        &[],
        format!("the B-tree walk found {walked} rows but its header counts {header}"),
    )
}

/// The format row of `meta`, decoded and VERIFIED; `None` when there is none.
fn read_format_row(
    txn: &heed::RoTxn<'_>,
    meta: Database<Bytes, Bytes>,
    seed: u64,
) -> Result<Option<StoreFormat>> {
    let stored = meta
        .get(txn, FORMAT_KEY)
        .map_err(|e| StoreError::Mdb(format!("read the format row: {e}")))?;
    let Some(stored) = stored else {
        return Ok(None);
    };
    let v = integrity::open(seed, FORMAT_KEY, stored).map_err(|m| {
        integrity::mismatch_error(Keyspace::Meta, FORMAT_KEY, m, "at open (the format row)")
    })?;
    let version = match <[u8; 4]>::try_from(v) {
        Ok(b) => u32::from_le_bytes(b),
        Err(_) => {
            return Err(StoreError::corrupt_value(
                Keyspace::Meta,
                FORMAT_KEY,
                format!("the format row holds {} B, not a u32", v.len()),
            ))
        }
    };
    match version {
        1 => Ok(Some(StoreFormat::V1)),
        n if n > 1 => Err(StoreError::Io(format!(
            "store format {n} was written by a newer build (this one reads formats 0 and 1): \
             refusing to open it"
        ))),
        n => Err(StoreError::corrupt_value(
            Keyspace::Meta,
            FORMAT_KEY,
            format!("the format row says {n}, which no build writes"),
        )),
    }
}

/// Which format the store just opened is in; a NEW store (no row anywhere) is
/// given its format-1 row here, in the transaction that creates its keyspaces.
/// A store with rows and no format row is format 0 (legacy).
fn detect_format(
    w: &mut RwTxn<'_>,
    dbs: &[Database<Bytes, Bytes>],
    seeds: &Seeds,
    create_legacy: bool,
) -> Result<StoreFormat> {
    let meta = dbs[Keyspace::Meta.slot()];
    let seed = seeds[Keyspace::Meta.slot()];
    if let Some(format) = read_format_row(w, meta, seed)? {
        return Ok(format);
    }
    let mut rows = 0u64;
    for (db, ks) in dbs.iter().zip(Keyspace::ALL) {
        rows += db
            .len(w)
            .map_err(|e| StoreError::Mdb(format!("count {}: {e}", ks.name())))?;
    }
    if rows > 0 || create_legacy {
        return Ok(StoreFormat::Legacy);
    }
    let row = integrity::seal_vec(seed, FORMAT_KEY, &StoreFormat::V1.version().to_le_bytes());
    meta.put(w, FORMAT_KEY, &row)
        .map_err(|e| StoreError::Mdb(format!("write the format row: {e}")))?;
    Ok(StoreFormat::V1)
}

/// The refusal of a store that looks like format 0 (no format row) but holds a
/// value that verifies as format 1: it LOST its format row. Serving it as
/// format 0 would hand every caller its checksums as data, and migrating it
/// would seal it twice.
fn lost_format_row(ks: Keyspace, k: &[u8]) -> StoreError {
    StoreError::corrupt_value(
        ks,
        k,
        "this store has no format row, yet this value carries a format-1 checksum: \
         the format row was lost",
    )
}

/// What [`migrate_to_v1`] did.
enum Migration {
    /// Committed and synced: the store is format 1. The rows rewritten.
    Done(u64),
    /// Nothing landed (the transaction aborted before or at its commit): the
    /// store is the format-0 store it was.
    NotDone(StoreError),
    /// The store must not be opened: it lost its format row, or the migration
    /// committed and its sync failed (the file is format 1 in the page cache
    /// and nobody knows what reached the platter).
    Refused(StoreError),
}

/// Format 0 → format 1, once and atomically: ONE write transaction rewrites
/// every row of every keyspace sealed and adds the format row, then commit and
/// sync. A crash anywhere before the commit leaves the store format 0, and the
/// next open migrates again.
fn migrate_to_v1(
    env: &Env<WithoutTls>,
    dbs: &[Database<Bytes, Bytes>],
    seeds: &Seeds,
    fail_before_commit: bool,
) -> Migration {
    let mut w = match env.write_txn() {
        Ok(w) => w,
        Err(e) => {
            return Migration::NotDone(StoreError::Mdb(format!(
                "open the migration transaction: {e}"
            )))
        }
    };
    let mut total = 0u64;
    for ks in Keyspace::ALL {
        let db = dbs[ks.slot()];
        let seed = seeds[ks.slot()];
        // Collect first: the iterator borrows the transaction the puts need.
        let mut rows: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
        let it = match db.iter(&w) {
            Ok(it) => it,
            Err(e) => return Migration::NotDone(walk_error(ks, None, e)),
        };
        for row in it {
            let (k, v) = match row {
                Ok(r) => r,
                Err(e) => return Migration::NotDone(walk_error(ks, None, e)),
            };
            if integrity::verifies(seed, k, v) {
                return Migration::Refused(lost_format_row(ks, k));
            }
            rows.push((k.to_vec(), v.to_vec()));
        }
        for (k, v) in &rows {
            let put = db.put_reserved(&mut w, k, v.len() + CHECKSUM_LEN, |space| {
                space.write_all(v)?;
                space.write_all(&integrity::checksum(seed, k, v).to_le_bytes())
            });
            if let Err(e) = put {
                return Migration::NotDone(StoreError::Mdb(format!("migrate {}: {e}", ks.name())));
            }
        }
        total += rows.len() as u64;
    }
    let meta_seed = seeds[Keyspace::Meta.slot()];
    let row = integrity::seal_vec(
        meta_seed,
        FORMAT_KEY,
        &StoreFormat::V1.version().to_le_bytes(),
    );
    if let Err(e) = dbs[Keyspace::Meta.slot()].put(&mut w, FORMAT_KEY, &row) {
        return Migration::NotDone(StoreError::Mdb(format!("write the format row: {e}")));
    }
    if fail_before_commit {
        // TEST ONLY: every row was rewritten inside the transaction; dropping
        // it must leave the file exactly as it was.
        return Migration::NotDone(StoreError::Io("injected migration failure".into()));
    }
    if let Err(e) = w.commit() {
        return Migration::NotDone(StoreError::Mdb(format!("commit the migration: {e}")));
    }
    match env.force_sync() {
        Ok(()) => Migration::Done(total),
        Err(e) => Migration::Refused(StoreError::CommitFailed {
            durable: true,
            detail: format!("the migration to format 1 committed but did not sync: {e}"),
        }),
    }
}

/// Load one RAM keyspace from the LMDB image, VERIFYING it on the way: the key
/// order, every value (format 1), and the walk's row count against the
/// B-tree's own header. The format row stays out of the table (it is the
/// adapter's). In a format-0 store every row is checked for a format-1
/// checksum instead, so a store that lost its format row is refused rather
/// than served. The RAM table keeps the stored bytes, checksum included.
fn load_keyspace(
    txn: &heed::RoTxn<'_>,
    db: Database<Bytes, Bytes>,
    ks: Keyspace,
    format: StoreFormat,
    seed: u64,
) -> Result<Vec<(RamKey, RamVal)>> {
    let mut rows: Vec<(RamKey, RamVal)> = Vec::new();
    let mut walked = 0u64;
    let mut prev: Option<&[u8]> = None;
    let it = db.iter(txn).map_err(|e| walk_error(ks, None, e))?;
    for row in it {
        let (k, v) = row.map_err(|e| walk_error(ks, prev, e))?;
        walked += 1;
        if let Some(p) = prev {
            if p >= k {
                return Err(order_error(ks, p, k));
            }
        }
        prev = Some(k);
        if ks == Keyspace::Meta && k == FORMAT_KEY {
            continue;
        }
        if format.checksummed() {
            if let Err(m) = integrity::open(seed, k, v) {
                return Err(integrity::mismatch_error(
                    ks,
                    k,
                    m,
                    "at the load (in the store file)",
                ));
            }
        } else if integrity::verifies(seed, k, v) {
            return Err(lost_format_row(ks, k));
        }
        rows.push((RamKey::from(k), Arc::from(v)));
    }
    let header = db
        .len(txn)
        .map_err(|e| StoreError::Mdb(format!("count {}: {e}", ks.name())))?;
    if header != walked {
        return Err(count_error(ks, walked, header));
    }
    Ok(rows)
}

/// Walk EVERY keyspace of an LMDB image inside one read transaction: the key
/// order, every value's checksum (format 1) and each B-tree's row count,
/// counting every failure and naming the first. `dbs` is indexed by slot;
/// `None` is a keyspace the image does not have (an image older than it).
fn scrub_image_opt(
    txn: &heed::RoTxn<'_>,
    dbs: &[Option<Database<Bytes, Bytes>>],
    format: StoreFormat,
    seeds: &Seeds,
    site: &str,
) -> ScrubReport {
    let mut report = ScrubReport::new(format);
    for ks in Keyspace::ALL {
        let Some(db) = dbs[ks.slot()] else { continue };
        let seed = seeds[ks.slot()];
        report.keyspaces += 1;
        let mut walked = 0u64;
        let mut prev: Option<&[u8]> = None;
        let it = match db.iter(txn) {
            Ok(it) => it,
            Err(e) => {
                report.fail(walk_error(ks, None, e));
                continue;
            }
        };
        let mut broke = false;
        for row in it {
            let (k, v) = match row {
                Ok(r) => r,
                Err(e) => {
                    report.fail(walk_error(ks, prev, e));
                    broke = true;
                    break;
                }
            };
            walked += 1;
            report.rows += 1;
            report.bytes += (k.len() + v.len()) as u64;
            if let Some(p) = prev {
                if p >= k {
                    report.fail(order_error(ks, p, k));
                }
            }
            prev = Some(k);
            if format.checksummed() {
                if let Err(m) = integrity::open(seed, k, v) {
                    report.fail(integrity::mismatch_error(ks, k, m, site));
                }
            }
        }
        if !broke {
            match db.len(txn) {
                Ok(header) if header != walked => report.fail(count_error(ks, walked, header)),
                Ok(_) => {}
                Err(e) => report.fail(walk_error(ks, prev, e)),
            }
        }
    }
    report
}

/// [`scrub_image_opt`] over an open store's keyspaces.
fn scrub_image(
    txn: &heed::RoTxn<'_>,
    dbs: &[Database<Bytes, Bytes>],
    format: StoreFormat,
    seeds: &Seeds,
    site: &str,
) -> ScrubReport {
    let dbs: Vec<Option<Database<Bytes, Bytes>>> = dbs.iter().copied().map(Some).collect();
    scrub_image_opt(txn, &dbs, format, seeds, site)
}

/// What one keyspace chunk of the incremental scrub walked.
struct Chunk {
    rows: usize,
    /// The last key verified.
    last: Option<Vec<u8>>,
    /// The keyspace has no row after `last`.
    exhausted: bool,
}

/// At most `limit` rows of one keyspace of the image, after `after`: the key
/// order within the chunk and every value's checksum (format 1). The first
/// failure is the error. A chunk spans one read transaction, so the B-tree's
/// row count is checked only by the whole-image walks (open, [`HeedStore::scrub`]).
fn scrub_image_chunk(
    txn: &heed::RoTxn<'_>,
    db: Database<Bytes, Bytes>,
    ks: Keyspace,
    format: StoreFormat,
    seed: u64,
    after: Option<&[u8]>,
    limit: usize,
) -> Result<Chunk> {
    let range = match after {
        Some(a) => (Bound::Excluded(a), Bound::Unbounded),
        None => (Bound::Unbounded, Bound::Unbounded),
    };
    let it = db
        .range(txn, &range)
        .map_err(|e| walk_error(ks, after, e))?;
    let mut rows = 0usize;
    let mut prev: Option<&[u8]> = None;
    for row in it {
        if rows >= limit {
            return Ok(Chunk {
                rows,
                last: prev.map(|p| p.to_vec()),
                exhausted: false,
            });
        }
        let (k, v) = row.map_err(|e| walk_error(ks, prev.or(after), e))?;
        if let Some(p) = prev.or(after) {
            if p >= k {
                return Err(order_error(ks, p, k));
            }
        }
        if format.checksummed() {
            integrity::open(seed, k, v)
                .map_err(|m| integrity::mismatch_error(ks, k, m, "by the background scrub"))?;
        }
        prev = Some(k);
        rows += 1;
    }
    Ok(Chunk {
        rows,
        last: prev.map(|p| p.to_vec()),
        exhausted: true,
    })
}

/// A store image that is NOT open in this process (a copy about to be sent, a
/// staged snapshot, a live directory before its store opens), opened
/// read-only: its checkpoint `(applied_index, applied_term)` read in its own
/// format, and — with `scrub` — every row verified ([`scrub_image_opt`]).
/// `(0, 0, None)` when there is no image.
fn inspect_image(dir: &Path, scrub: bool) -> Result<(u64, u64, Option<ScrubReport>)> {
    let data = dir.join("data.mdb");
    let used = match std::fs::metadata(&data) {
        Ok(m) => m.len() as usize,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok((0, 0, None)),
        Err(e) => return Err(StoreError::Io(format!("{}: {e}", data.display()))),
    };
    // A received snapshot or a copy can be short too.
    let notice = sigbus::Notice::for_dir(dir);
    let _watch = MapWatch::new(&notice);
    let map = (used + 2 * MAP_ROUND).div_ceil(MAP_ROUND) * MAP_ROUND;
    let mut o = EnvOpenOptions::new().read_txn_without_tls();
    o.map_size(map);
    o.max_dbs(MAX_DBS);
    // SAFETY: a read-only, lock-free open of a copy nobody else writes.
    unsafe { o.flags(EnvFlags::READ_ONLY | EnvFlags::NO_LOCK) };
    let env: Env<WithoutTls> = unsafe { o.open(dir) }
        .map_err(|e| StoreError::Mdb(format!("open {} read-only: {e}", dir.display())))?;
    let seeds = integrity::seeds();
    let out = (|| {
        let r = env
            .read_txn()
            .map_err(|e| StoreError::Mdb(format!("read {}: {e}", dir.display())))?;
        let db: Option<Database<Bytes, Bytes>> = env
            .open_database(&r, Some(Keyspace::Meta.name()))
            .map_err(|e| StoreError::Mdb(format!("open meta in {}: {e}", dir.display())))?;
        let Some(meta) = db else {
            return Ok((0, 0, None));
        };
        let meta_seed = seeds[Keyspace::Meta.slot()];
        let format = read_format_row(&r, meta, meta_seed)?.unwrap_or(StoreFormat::Legacy);
        let get = |key: &[u8]| -> Result<u64> {
            let stored = meta
                .get(&r, key)
                .map_err(|e| StoreError::Mdb(format!("read meta in {}: {e}", dir.display())))?;
            let Some(stored) = stored else { return Ok(0) };
            let v = if format.checksummed() {
                integrity::open(meta_seed, key, stored).map_err(|m| {
                    integrity::mismatch_error(Keyspace::Meta, key, m, "in a store image")
                })?
            } else {
                stored
            };
            super::rows::u64_decode(v).map_err(|_| StoreError::corrupt(Keyspace::Meta, "u64"))
        };
        let applied = get(super::meta::APPLIED_INDEX)?;
        let term = get(super::meta::APPLIED_TERM)?;
        if !scrub {
            return Ok((applied, term, None));
        }
        let mut dbs: Vec<Option<Database<Bytes, Bytes>>> = Vec::with_capacity(Keyspace::ALL.len());
        for ks in Keyspace::ALL {
            let db = env.open_database(&r, Some(ks.name())).map_err(|e| {
                StoreError::Mdb(format!("open {} in {}: {e}", ks.name(), dir.display()))
            })?;
            dbs.push(db);
        }
        let report = scrub_image_opt(&r, &dbs, format, &seeds, "in a store image");
        Ok((applied, term, Some(report)))
    })();
    env.prepare_for_closing().wait();
    out
}

/// The `(applied_index, applied_term)` of the LMDB image in `dir` (a store
/// directory that is NOT open in this process), read without loading it: a
/// read-only environment and two `meta` keys, in the image's own format
/// (verified in format 1). `(0, 0)` when there is no image.
pub fn read_checkpoint_meta(dir: &Path) -> Result<(u64, u64)> {
    let (applied, term, _) = inspect_image(dir, false)?;
    Ok((applied, term))
}

/// Verify EVERY row of the LMDB image in `dir` (a store directory that is NOT
/// open in this process: a copy, a staged snapshot, a stopped node's store):
/// the whole-image walk of [`HeedStore::scrub`], without opening the store.
/// The report counts every failure; [`ScrubReport::into_result`] turns the
/// first into the error.
pub fn scrub_dir(dir: &Path) -> Result<ScrubReport> {
    let (_, _, report) = inspect_image(dir, true)?;
    Ok(report.unwrap_or_else(|| ScrubReport::new(StoreFormat::Legacy)))
}
