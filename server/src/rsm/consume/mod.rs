//! The consumption engine: the ONE writer of every consumer group's cursors and
//! leases. Pops, acks, nacks, renews, DLQ heads, positional acks, seeks,
//! positions and the consumption half of a transaction are served here, on the
//! leader, from memory; the log carries pushes, the catalog and the engine's
//! CHECKPOINTS (whole cursor rows with their leases, DLQ rows, the group
//! registrations). Design contract: `scratchpad/consume/DESIGN.md`
//! (2026-09-30).
//!
//! # Shape
//!
//! * One [`Engine`] per facade ([`Engine::new`]); it serves only while its
//!   node leads and the replicator confirmed a quorum recently
//!   ([`Engine::set_leader_lease`]). Everything else answers `Retry`.
//! * State ([`state`]): the groups the engine holds, their partitions ("parts")
//!   sharded by `pid % 16` behind one mutex each, per group and shard a ready
//!   list (oldest ready first), per shard a timer heap (lease expiries, delay
//!   and window holds) and a per-worker lease index. Loaded LAZILY from the
//!   committed store rows: a group's first contact reads its cursor rows,
//!   partition heads, queue config and group row ([`load`]).
//! * Semantics ([`pop`], [`ack`], [`txn`]): the planner's 004/005 port, moved
//!   here verbatim in behaviour — the budget across a pop, the width, the
//!   subscription seeding, conflation, delayed processing and the window
//!   buffer, lease time, auto-ack, delivery attempts, the ack by transaction
//!   hash inside the leased batch with the O16 fast path, partial acks, the
//!   retry budget, the DLQ, positional acks, nacks, renews, the DLQ head,
//!   positions.
//! * Durability ([`checkpoint`]): a change marks its part dirty; every
//!   `QUEEN_CONSUME_CHECKPOINT_MS` the ticker takes a checkpoint (one
//!   `Effects` command per (tenant, lane) of whole `CursorSet` rows and their
//!   `DlqInsert`s, one per tenant for the catalog) and an answer is released
//!   only once every row it depends on committed ([`Engine::checkpoint_resolved`]);
//!   `QUEEN_CONSUME_FAST=1` answers at once.
//! * Long polls ([`wait`]): a `wait` pop that finds nothing is HELD here until a
//!   partition of its group becomes claimable or its deadline (minus the reply
//!   margin) comes; the engine's serve thread answers it.
//! * Apply hooks ([`hooks`]): every node's apply reports appends and catalog
//!   effects; only the leader's engine holds anything to update.
//! * Memory ([`unload`]): a whole-queue group's part that holds nothing (no
//!   lease, nothing to deliver, everything durable) and stayed so for
//!   `QUEEN_CONSUME_IDLE_UNLOAD_S` is dropped; its partition keeps the group as
//!   a watcher, and the next append there loads the part back from its cursor
//!   row, the way a new leader loads it.

mod ack;
mod checkpoint;
pub(crate) mod dlq_budget;
mod frames;
mod hooks;
mod idle;
mod load;
mod pop;
mod state;
pub(crate) mod steps;
mod txn;
mod unload;
mod wait;
/// `QUEEN_MAX_PARKED_POPS`, for the health score's waiting pops.
pub(crate) use wait::max_parked_pops;

#[cfg(test)]
mod tests;
#[cfg(test)]
mod tests_ack;
#[cfg(test)]
mod tests_filters;
#[cfg(test)]
mod tests_light;
#[cfg(test)]
mod tests_load;
#[cfg(test)]
mod tests_pop;
#[cfg(test)]
mod tests_steps;
#[cfg(test)]
mod tests_stress;
#[cfg(test)]
mod tests_unload;

use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock, Weak};
use std::time::Duration;

use tokio::sync::oneshot;

use crate::rsm::batcher::{Command, Reply};
use crate::rsm::dedup::IndexMode;
use crate::rsm::effect::Effect;
use crate::rsm::entry::{AckOutcome, Outcome, PopOutcome, RequestId};
use crate::rsm::planner::txn::TxnCommand;
use crate::rsm::planner::{EffectsCommand, Refusal};
use crate::rsm::qlog::set::QLogReader;
use crate::rsm::replicator::raft::Progress;
use crate::rsm::store::{HeedStore, Reads, Result as StoreResult};

pub use idle::{IdleClaim, IdleClaimCommand};
use state::{lock, read, write, Answers, Held, Registry, Shard, Tickets, SHARDS};
pub use unload::EngineStats;

/// The engines of this process (one per facade), for the Prometheus families
/// of the 2.12 light loads ([`engines_stats`]).
static ENGINES: Mutex<Vec<Weak<Engine>>> = Mutex::new(Vec::new());

/// The stats of every live engine of this process, summed (only a leader's
/// holds anything).
pub fn engines_stats() -> EngineStats {
    let engines: Vec<Arc<Engine>> = {
        let mut v = ENGINES.lock().unwrap_or_else(|p| p.into_inner());
        v.retain(|w| w.strong_count() > 0);
        v.iter().filter_map(|w| w.upgrade()).collect()
    };
    let mut all = EngineStats::default();
    for e in engines {
        let s = e.engine_stats();
        all.cold += s.cold;
        all.loads_running += s.loads_running;
        all.loads_waiting += s.loads_waiting;
        all.loads_refused_total += s.loads_refused_total;
        all.load_refusals_total += s.load_refusals_total;
    }
    all
}

/// What a command touches, for the guard ([`Engine::guard`]).
enum Touched<'c> {
    /// A queue, by its tenant and name.
    Queue(&'c str, &'c str),
    Pid(crate::rsm::effect::Pid),
    /// A namespace, by its tenant and name.
    Namespace(&'c str, &'c str),
}

/// What the engine did with a command.
pub enum Served {
    /// Answered now.
    Now(Reply),
    /// Answered later: a long-poll pop held until data or its deadline, or a
    /// claim/ack whose checkpoint must commit first.
    Later(oneshot::Receiver<Reply>),
    /// Not a consumption command: the planner's.
    NotMine,
}

/// One checkpoint: the commands that carry it, and the ticket its answers wait
/// on ([`Engine::checkpoint_resolved`]).
pub struct Checkpoint {
    pub ticket: u64,
    pub commands: Vec<EffectsCommand>,
}

/// The consumption half of a transaction: the effects its entry must carry
/// (whole cursor rows after the acks, DLQ rows, a first position's group
/// registration) and the per-target results.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TxnPart {
    pub effects: Vec<Effect>,
    pub acks: AckOutcome,
    /// Positions on partition names that do not exist yet: the planner
    /// creates those partitions (their pids are its to allocate) and writes
    /// their cursor rows in the same entry; the engine learns them when the
    /// entry applies.
    pub planner_positions: Vec<crate::rsm::planner::positions::PositionOp>,
}

/// The first bytes of every checkpoint command's request id. A request id
/// the receiver mints is a uuidv7 (these bytes are its millisecond clock, in
/// the 2020s near `0x0199`): no client command carries this prefix.
const CHECKPOINT_MARK: [u8; 4] = [0xFF, 0x51, 0x43, 0x4B];

/// A request id for one checkpoint command.
pub(crate) fn checkpoint_id() -> RequestId {
    let mut id = crate::util::uuidv7_bytes();
    id[..4].copy_from_slice(&CHECKPOINT_MARK);
    id
}

/// Whether a command's request id is a consumption engine checkpoint's. The
/// batcher plans one only while the engine that took it still has it in
/// flight ([`Engine::answers_at_commit`]): a checkpoint of an incarnation that
/// is gone — its node stopped leading, then led again before its queue was
/// answered — carries that engine's whole cursor rows, older than what a
/// leader in between may have written (acks undone, leases revived).
pub fn is_checkpoint_id(id: &RequestId) -> bool {
    id[..4] == CHECKPOINT_MARK
}

/// The refusal code of an answer in doubt ([`in_doubt`]).
pub const IN_DOUBT: &str = "in_doubt";

/// The refusal code of a command that meets a cursor somebody else holds: a
/// transaction whose cursor another transaction has reserved, or whose last
/// change a checkpoint still carries; an ack, a nack or a DLQ head on a
/// cursor a transaction has reserved. Retryable, and nothing of the command
/// moved: the hold lasts one commit. The leader's intake prepares a
/// transaction refused so again until its deadline
/// ([`crate::rsm::facade::intake`]).
pub const RESERVED: &str = "reserved";

/// The answer to a command whose change may or may not be in the log when
/// this node stops leading: a checkpoint carrying it was on its way. Not
/// retryable — the next leader would run the command again on a state that
/// may already hold it (an ack would find its lease released and call its
/// messages stale); the caller learns the outcome is unknown (the facade's
/// `503 outcome_unknown`), as it would from a lost reply.
pub fn in_doubt() -> Refusal {
    Refusal::client(
        IN_DOUBT,
        "the leader changed while this change was being made durable: it may or may not have \
         applied",
    )
}

/// The leader lease probe: the age of the last quorum ack (`None` when this
/// node does not lead; `ZERO` for a single voter).
pub type LeaderLease = Arc<dyn Fn() -> Option<Duration> + Send + Sync>;

/// The memory probe of the group loads: the bytes the node may still grow
/// before the memory guard's hard level (`None`: unknown, nothing checked).
/// [`crate::memguard::headroom_bytes`] unless a test sets one.
pub type MemProbe = Arc<dyn Fn() -> Option<u64> + Send + Sync>;

/// Wakes the pops a facade parked itself on `(tenant, queue, group)`.
pub type Waker = Arc<dyn Fn(&str, &str, &str) + Send + Sync>;

/// The knobs, read once when the engine is built.
#[derive(Clone, Debug)]
pub(crate) struct Knobs {
    /// `QUEEN_PLANNER_THREADS` (default 8; `QUEEN_LANES`, its old name, when
    /// unset): a checkpoint is one command per (tenant, lane), `lane = pid %
    /// lanes`, so the footprint scheduler plans the lanes' rows in parallel.
    pub lanes: u64,
    /// `QUEEN_CONSUME_CHECKPOINT_MS` (default 5).
    pub ckpt_ms: u64,
    /// `QUEEN_CONSUME_FAST` (default off): answer before the checkpoint.
    pub fast: bool,
    /// `QUEEN_CONSUME_CHECKPOINT_EAGER` (default on; `0` = off): when an answer
    /// begins to wait on a row and no checkpoint is in flight, one is taken at
    /// once instead of at the next `QUEEN_CONSUME_CHECKPOINT_MS` tick
    /// ([`Engine::want_checkpoint`]). The tick stays as the upper bound.
    pub eager: bool,
    /// `QUEEN_CONSUME_LEADER_LEASE_MS` (default 400).
    pub lease_ms: u64,
    /// `QUEEN_RAFT_MAX_CLOCK_SKEW_MS` (default 500), in µs: a lease another
    /// node's clock timed is held this much past its expiry, and a new
    /// leader serves nothing for the checkpoint interval plus this.
    pub skew_us: i64,
    /// `QUEEN_RAFT_POP_REPLY_MARGIN_MS` (default 50), in µs: a pop whose
    /// deadline is closer than this is answered empty, never claimed for.
    pub margin_us: i64,
    /// `QUEEN_CONSUME_ROWS_PER_COMMAND` (default 4096): the most cursor rows
    /// one checkpoint command carries.
    pub rows_per_cmd: usize,
    /// Half of `QUEEN_RAFT_ENTRY_MAX_BYTES` (default 96 MiB): the size at which
    /// a checkpoint command is cut. The planner refuses a command over the
    /// whole of it, and may still encrypt the dead letters of this one
    /// (`Planner::encrypt_dead_letters`), which makes none twice as long.
    pub bytes_per_cmd: usize,
    /// `QUEEN_CONSUME_TXN_TTL_MS` (default 30000), in µs: a transaction
    /// reservation nobody resolves is released after this.
    pub txn_ttl_us: i64,
    /// `QUEEN_CONSUME_IDLE_UNLOAD_S` (default 600; `0` keeps every part), in
    /// µs: how long a whole-queue group's part must have held nothing before
    /// it is dropped from memory ([`unload`]).
    pub idle_unload_us: i64,
    /// `QUEEN_DLQ_MAX_BYTES_TOTAL` (default 512 MiB, `0` off): what the dead
    /// letters may hold in each node's memory, each counted at its value plus
    /// its row overhead. Past it a new one is filed without its body, or, when
    /// not even its bare row fits, not filed ([`dlq_budget`]). Cost: past it,
    /// dead letters lose their bodies, then are not kept at all (the message
    /// stays in its queue until retention).
    pub dlq_max_bytes: u64,
    /// `QUEEN_DLQ_MAX_ROWS_PER_QUEUE` (default 100,000, `0` off), read where
    /// the maintenance passes read it: a queue already holding twice this many
    /// dead letters files no new one ([`dlq_budget`]). Cost: past it, the
    /// message of a `dlq` ack stays in its queue until retention, with no
    /// dead letter to list or replay.
    pub dlq_max_rows_per_queue: u64,
    /// `QUEEN_CONSUME_LOADS_MAX` (default 2, at least 1): how many group loads
    /// (a group's first wildcard pop on this leader) run at once; the others
    /// wait their turn, their pops held as during a load. Why: every group of
    /// a new leader used to load at once, each on its own thread with its own
    /// memory (2026-11-30: two groups of a 2.3 M-partition queue killed a 6 GiB
    /// leader, then the next one). Cost: a group waits for the loads ahead
    /// of it (seconds on a queue of millions of partitions).
    pub loads_max: usize,
    /// `QUEEN_CONSUME_LOAD_RESERVE_MB` (default 0 = the larger of 64 MiB and
    /// 5% of the memory limit): the memory a group load leaves free below the
    /// guard's hard level. A load stops, and its group's pops are refused
    /// with `429 overloaded`, when the rest of it would not fit above this
    /// ([`load`]). Cost: that group cannot read until memory is back.
    pub load_reserve_bytes: u64,
}

impl Knobs {
    pub fn from_env() -> Knobs {
        use crate::config::{env_int, env_u64};
        Knobs {
            lanes: env_u64("QUEEN_PLANNER_THREADS")
                .or_else(|| env_u64("QUEEN_LANES"))
                .unwrap_or(8)
                .max(1),
            ckpt_ms: env_u64("QUEEN_CONSUME_CHECKPOINT_MS").unwrap_or(5).max(1),
            fast: crate::config::env_bool("QUEEN_CONSUME_FAST", false),
            eager: crate::config::env_bool("QUEEN_CONSUME_CHECKPOINT_EAGER", true),
            lease_ms: env_u64("QUEEN_CONSUME_LEADER_LEASE_MS").unwrap_or(400),
            skew_us: env_u64("QUEEN_RAFT_MAX_CLOCK_SKEW_MS").unwrap_or(500) as i64 * 1000,
            margin_us: env_int("QUEEN_RAFT_POP_REPLY_MARGIN_MS", 50).max(0) * 1000,
            rows_per_cmd: env_u64("QUEEN_CONSUME_ROWS_PER_COMMAND")
                .unwrap_or(4096)
                .max(1) as usize,
            bytes_per_cmd: crate::config::env_positive(
                "QUEEN_RAFT_ENTRY_MAX_BYTES",
                crate::rsm::entry::ENTRY_MAX_BYTES_DEFAULT,
            ) / 2,
            txn_ttl_us: env_u64("QUEEN_CONSUME_TXN_TTL_MS").unwrap_or(30_000) as i64 * 1000,
            idle_unload_us: env_u64("QUEEN_CONSUME_IDLE_UNLOAD_S").unwrap_or(600) as i64 * SEC_US,
            dlq_max_bytes: env_u64("QUEEN_DLQ_MAX_BYTES_TOTAL").unwrap_or(512 << 20),
            dlq_max_rows_per_queue: crate::rsm::maintenance::DlqCaps::from_env().max_rows,
            loads_max: env_u64("QUEEN_CONSUME_LOADS_MAX").unwrap_or(2).max(1) as usize,
            load_reserve_bytes: env_u64("QUEEN_CONSUME_LOAD_RESERVE_MB").unwrap_or(0) << 20,
        }
    }
}

/// The wall clock in µs.
pub(crate) fn wall_us() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_micros() as i64)
}

/// This process's monotonic clock in µs (from an arbitrary origin).
fn mono_us() -> i64 {
    static ORIGIN: std::sync::LazyLock<std::time::Instant> =
        std::sync::LazyLock::new(std::time::Instant::now);
    ORIGIN.elapsed().as_micros().min(i64::MAX as u128) as i64
}

pub(crate) const SEC_US: i64 = 1_000_000;

/// What apply could not tell a shard while it was busy
/// ([`Engine::hook_append`]), for its next holder ([`Engine::shard`]). On cache
/// lines of its own: every holder of the shard reads `owed`.
#[repr(align(128))]
#[derive(Default)]
pub(crate) struct QueuedAppends {
    /// Appends wait here, or groups they made claimable wait in the shard to
    /// be woken, which the serve thread does. Written under `queue`'s lock.
    pub owed: AtomicBool,
    /// `(pid, last offset)`.
    pub queue: Mutex<Vec<(crate::rsm::effect::Pid, i64)>>,
}

/// The engine. One per facade; it serves only while this node leads.
pub struct Engine {
    me: Weak<Engine>,
    pub(crate) store: Arc<HeedStore>,
    pub(crate) k: Knobs,
    /// This raft group's place among the node's groups (`crate::namespaces`):
    /// what the pop path's namespace fence judges by. Set once by the facade
    /// that opens the group ([`Engine::set_place`]); the single group's until.
    place: RwLock<crate::namespaces::GroupPlace>,
    /// This group's namespaces that are not plainly active
    /// (`crate::rsm::moving::OwnerStates`): the guard's list, shared with the
    /// planner and kept by apply. The engine serves none of them.
    owners: Arc<crate::rsm::moving::OwnerStates>,
    /// The operator's switch over the timers of this raft group
    /// (`crate::switches`, flag `timers_fire_enabled`), as this node applied
    /// it: read from the store when the group opens, then kept by apply on
    /// every member, as `owners` is. The leader's batcher asks it before every
    /// fire step.
    timers_fire: AtomicBool,
    lease: RwLock<Option<LeaderLease>>,
    /// What this node knows committed and has not applied
    /// ([`Engine::set_progress`]).
    progress: std::sync::OnceLock<Progress>,
    waker: RwLock<Option<Waker>>,
    /// This node's queue logs ([`Engine::set_log_reader`]).
    qlog: RwLock<Option<QLogReader>>,
    /// Test override of the dedup authority (`None`: the process's).
    mode_override: RwLock<Option<IndexMode>>,
    /// Test: runs once, in the next pop that found nothing and is about to
    /// park.
    #[cfg(test)]
    pub(crate) at_park: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    /// Test: runs once, in the next group load that has read the rows of a
    /// chunk and not placed them yet.
    #[cfg(test)]
    pub(crate) at_look: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    pub(crate) leader: AtomicBool,
    /// This node leads a STANDBY cluster ([`crate::rsm::link`]): it takes no
    /// client command, and this engine is not told it leads until the cluster
    /// is promoted. Set by the batcher, read by the leader's intake.
    standby: AtomicBool,
    /// Bumped at every leadership change: work begun under an older one is
    /// dropped.
    pub(crate) gen: AtomicU64,
    /// Serve nothing before this instant (a new leader's pause).
    pub(crate) serve_after_us: AtomicI64,
    /// Take no new command before this instant: the leader drains before it
    /// hands its leadership over ([`Engine::begin_drain`]).
    pub(crate) drain_until_us: AtomicI64,
    /// Held SHARED by whatever changes the state and registers answers — a
    /// command's run (`run`, a parked pop's `retry_waiter`), a checkpoint's
    /// `take`, a transaction's `prepare` — and EXCLUSIVELY by `reset`: a
    /// step-down never lands between a command's change and its answer's
    /// registration. Without it, an ack whose parts a reset wiped before its
    /// answer waited on them was answered `Done` (the parts looked durable)
    /// for a change that never reached the log, and one a checkpoint had
    /// already carried could be answered `Retry` before it was marked sent.
    /// EXCLUSIVELY too while a namespace's groups are forgotten
    /// ([`Engine::forget_namespace`]).
    pub(crate) serving: RwLock<()>,
    /// When this node's term began (leases acquired before it are foreign).
    pub(crate) term_start_us: AtomicI64,
    /// The engine's clock is `mono_us() + clock_offset` ([`Engine::now_us`]).
    pub(crate) clock_offset: AtomicI64,
    /// The log's last index when this node began to lead: every entry past it
    /// is this term's, and a cursor row such an entry writes is the engine's
    /// own (a checkpoint, a transaction's rows, a seek it served) or one for a
    /// partition it cannot hold yet (the planner's positions on a partition
    /// the same entry creates). Only rows of earlier terms — another leader's
    /// checkpoints this node applies late — are adopted ([`hooks`]).
    /// `u64::MAX` until known: every row is looked at.
    pub(crate) own_from: AtomicU64,
    /// The committed cluster version (§12.8, D20) this engine writes under:
    /// read from the store when it begins to lead, then moved by the batcher
    /// as its planning reads it ([`Engine::note_cluster_version`]) — never
    /// ahead of what the batcher checks every entry against, so a row this
    /// engine writes is never one the batcher refuses. The rows it logs are
    /// [`CursorRow::admit`]ted to it, and an ack keeps no released lease
    /// below [`crate::rsm::effect::VERSION_3`] ([`Engine::cluster_allows`]).
    ///
    /// [`CursorRow::admit`]: crate::rsm::effect::CursorRow::admit
    pub(crate) cluster: AtomicU32,
    pub(crate) reg: RwLock<Registry>,
    pub(crate) shards: Box<[Mutex<Shard>]>,
    /// Per shard: appends apply reported while the shard was busy, for its
    /// next holder ([`Engine::shard`]); `appends_pending` calls the serve
    /// thread for them ([`Engine::drain_appends`]).
    pub(crate) appends: Box<[QueuedAppends]>,
    pub(crate) appends_pending: AtomicBool,
    pub(crate) answers: Mutex<Answers>,
    pub(crate) tickets: Mutex<Tickets>,
    /// An answer waits on a row no checkpoint has taken yet
    /// ([`Engine::want_checkpoint`]); cleared by every take.
    pub(crate) ckpt_want: AtomicBool,
    /// Wakes the checkpoint ticker ahead of its tick
    /// ([`Engine::checkpoint_wanted`]).
    pub(crate) ckpt_wake: tokio::sync::Notify,
    /// Groups whose catalog effects (registration, implicit queue) are owed.
    pub(crate) cat_dirty: Mutex<Vec<Arc<state::Group>>>,
    pub(crate) txns: Mutex<txn::Reservations>,
    /// The parts steps across namespaces hold since an earlier leader
    /// ([`steps`]).
    pub(crate) pins: Mutex<steps::Pins>,
    /// Whether [`Engine::pins`] holds anything: read without its lock.
    pub(crate) pinned: AtomicBool,
    /// Commands held through a new leader's pause.
    pub(crate) paused: Mutex<Vec<Held>>,
    /// The serve thread's queue and its condition (shared with the thread,
    /// which holds the engine only by a `Weak` while it waits).
    pub(crate) waking: Arc<wait::Waking>,
    thread: Mutex<Option<std::thread::JoinHandle<()>>>,
    /// Group loads running (each re-runs the commands it held when it ends),
    /// plus those waiting their turn in `load_wait`... counted apart: this is
    /// the running ones only, at most `QUEEN_CONSUME_LOADS_MAX`.
    pub(crate) loading: std::sync::atomic::AtomicUsize,
    /// Group loads waiting for a free run ([`Knobs::loads_max`]); taken in
    /// order by the load threads as they end.
    pub(crate) load_wait: Mutex<std::collections::VecDeque<Arc<state::Group>>>,
    /// The memory probe of the loads ([`MemProbe`]; `None`: the guard's).
    mem_probe: RwLock<Option<MemProbe>>,
    /// The memory guard's level probe (`None`: the guard's), for the idle
    /// windows under pressure ([`Engine::idle_window_now`]).
    level_probe: RwLock<Option<Arc<dyn Fn() -> u8 + Send + Sync>>>,
    /// Loads stopped short of memory, and the commands they held that were
    /// refused `overloaded` (the gauges).
    pub(crate) loads_refused: AtomicU64,
    /// Numbers the loads ([`state::Shard::loads`]).
    pub(crate) load_no: AtomicU64,
    pub(crate) load_refusals: AtomicU64,
    /// The idle-part unloader's pacing and counters ([`unload`]).
    pub(crate) unload: unload::Unload,
    /// The dead-letter budget's count and its drops ([`dlq_budget`]).
    pub(crate) dlq_budget: dlq_budget::Budget,
}

impl Drop for Engine {
    fn drop(&mut self) {
        {
            let mut w = lock(&self.waking.q);
            w.stop = true;
        }
        self.waking.cv.notify_all();
    }
}

impl Engine {
    /// The engine of one facade (every node builds one; it serves only while
    /// its node leads).
    pub fn new(store: Arc<HeedStore>) -> Arc<Engine> {
        let e = Engine::with_knobs(store, Knobs::from_env());
        ENGINES
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .push(Arc::downgrade(&e));
        e
    }

    pub(crate) fn with_knobs(store: Arc<HeedStore>, k: Knobs) -> Arc<Engine> {
        let idle_us = k.idle_unload_us.max(0);
        let (dlq_max, dlq_rows) = (k.dlq_max_bytes, k.dlq_max_rows_per_queue);
        Arc::new_cyclic(|me| Engine {
            me: me.clone(),
            store,
            k,
            place: RwLock::new(crate::namespaces::GroupPlace::single()),
            owners: Arc::new(crate::rsm::moving::OwnerStates::new()),
            timers_fire: AtomicBool::new(true),
            lease: RwLock::new(None),
            progress: std::sync::OnceLock::new(),
            waker: RwLock::new(None),
            qlog: RwLock::new(None),
            #[cfg(test)]
            at_park: Mutex::new(None),
            #[cfg(test)]
            at_look: Mutex::new(None),
            mode_override: RwLock::new(None),
            leader: AtomicBool::new(false),
            standby: AtomicBool::new(false),
            gen: AtomicU64::new(0),
            serve_after_us: AtomicI64::new(0),
            drain_until_us: AtomicI64::new(0),
            serving: RwLock::new(()),
            term_start_us: AtomicI64::new(0),
            clock_offset: AtomicI64::new(wall_us() - mono_us()),
            own_from: AtomicU64::new(u64::MAX),
            cluster: AtomicU32::new(crate::rsm::effect::BASELINE_KINDS_VERSION),
            reg: RwLock::new(Registry::default()),
            shards: (0..SHARDS)
                .map(|_| {
                    Mutex::new(Shard {
                        idle_us,
                        ..Shard::default()
                    })
                })
                .collect(),
            appends: (0..SHARDS).map(|_| QueuedAppends::default()).collect(),
            appends_pending: AtomicBool::new(false),
            answers: Mutex::new(Answers::default()),
            tickets: Mutex::new(Tickets {
                next: 1,
                ..Tickets::default()
            }),
            ckpt_want: AtomicBool::new(false),
            ckpt_wake: tokio::sync::Notify::new(),
            cat_dirty: Mutex::new(Vec::new()),
            txns: Mutex::new(txn::Reservations::default()),
            pins: Mutex::new(steps::Pins::default()),
            pinned: AtomicBool::new(false),
            paused: Mutex::new(Vec::new()),
            waking: Arc::new(wait::Waking::default()),
            thread: Mutex::new(None),
            loading: std::sync::atomic::AtomicUsize::new(0),
            load_wait: Mutex::new(std::collections::VecDeque::new()),
            mem_probe: RwLock::new(None),
            level_probe: RwLock::new(None),
            loads_refused: AtomicU64::new(0),
            load_no: AtomicU64::new(0),
            load_refusals: AtomicU64::new(0),
            unload: unload::Unload::default(),
            dlq_budget: dlq_budget::Budget::new(dlq_max, dlq_rows),
        })
    }

    /// Install the leader lease probe (right after [`Engine::new`]): the engine
    /// serves only while it answers an age within `QUEEN_CONSUME_LEADER_LEASE_MS`.
    pub fn set_leader_lease(&self, f: LeaderLease) {
        *write(&self.lease) = Some(f);
    }

    /// Install this node's progress (right after [`Engine::new`]). An engine
    /// without one runs where a write is answered after it applied.
    pub fn set_progress(&self, p: Progress) {
        let _ = self.progress.set(p);
    }

    /// [`Progress::unapplied`]: the last entry this node knows committed,
    /// while it is not applied here. The engine and the store know nothing of
    /// it, though its writers may have been answered.
    pub(crate) fn unapplied(&self) -> Option<u64> {
        self.progress.get().and_then(Progress::unapplied)
    }

    /// [`Progress::wait_applied`].
    pub(crate) async fn wait_applied(&self, index: u64, deadline: std::time::Instant) -> bool {
        match self.progress.get() {
            Some(p) => p.wait_applied(index, deadline).await,
            None => true,
        }
    }

    /// Replace the memory probe of the group loads (tests: the guard is off
    /// where they run, and its level is the whole process's).
    #[cfg(test)]
    pub(crate) fn set_mem_probe(&self, f: MemProbe) {
        *write(&self.mem_probe) = Some(f);
    }

    /// The bytes the node may still grow (the loads' memory check).
    pub(crate) fn headroom(&self) -> Option<u64> {
        let probe = read(&self.mem_probe).clone();
        match probe {
            Some(f) => f(),
            None => crate::memguard::headroom_bytes(),
        }
    }

    /// The memory guard's level (0 ok, 1 soft, 2 hard), the guard's unless a
    /// test sets a probe.
    pub(crate) fn mem_level(&self) -> u8 {
        let probe = read(&self.level_probe).clone();
        match probe {
            Some(f) => f(),
            None => crate::memguard::level(),
        }
    }

    #[cfg(test)]
    pub(crate) fn parking(&self) {
        let f = lock(&self.at_park).take();
        if let Some(f) = f {
            f();
        }
    }

    #[cfg(test)]
    pub(crate) fn set_level_probe(&self, f: Arc<dyn Fn() -> u8 + Send + Sync>) {
        *write(&self.level_probe) = Some(f);
    }

    /// The idle window that applies now (L5): `QUEEN_CONSUME_IDLE_UNLOAD_S`,
    /// at most 30 s at the guard's soft level, none at the hard level (a part
    /// that holds nothing goes, and one waiting unclaimed turns cold, at the
    /// next tick). Why: the window is memory a node short of it gives back.
    pub(crate) fn idle_window_now(&self) -> i64 {
        let full = self.k.idle_unload_us.max(0);
        if full == 0 {
            return 0;
        }
        match self.mem_level() {
            0 => full,
            1 => full.min(30 * SEC_US),
            _ => 0,
        }
    }

    /// The memory a load leaves free ([`Knobs::load_reserve_bytes`]).
    pub(crate) fn load_reserve(&self) -> u64 {
        if self.k.load_reserve_bytes > 0 {
            return self.k.load_reserve_bytes;
        }
        (64u64 << 20).max(crate::memguard::limit_bytes() / 20)
    }

    /// Install the waker of the pops a facade parks itself (the engine calls
    /// it when a partition of a group becomes claimable).
    pub fn set_waker(&self, w: Waker) {
        *write(&self.waker) = Some(w);
    }

    /// This node's queue-log reader: the claims and the ack resolution read
    /// through it the frames that have no `txns` row.
    pub fn set_log_reader(&self, reader: QLogReader) {
        *write(&self.qlog) = Some(reader);
    }

    #[cfg(test)]
    pub(crate) fn set_mode(&self, m: IndexMode) {
        *write(&self.mode_override) = Some(m);
    }

    /// Wait until no group load runs (tests: loads run on their own thread).
    #[cfg(test)]
    pub(crate) fn wait_loads(&self) {
        for _ in 0..10_000 {
            if self.loading.load(Ordering::Acquire) == 0 {
                return;
            }
            std::thread::sleep(Duration::from_micros(200));
        }
        panic!("a group load never ended");
    }

    pub(crate) fn mode(&self) -> IndexMode {
        (*read(&self.mode_override)).unwrap_or_else(crate::rsm::dedup::record_index_mode)
    }

    pub(crate) fn arc(&self) -> Option<Arc<Engine>> {
        self.me.upgrade()
    }

    pub(crate) fn log_reader(&self) -> Option<QLogReader> {
        read(&self.qlog).clone()
    }

    pub(crate) fn wake_facade(&self, tenant: &str, queue: &str, group: &str) {
        let w = read(&self.waker).clone();
        if let Some(w) = w {
            w(tenant, queue, group);
        }
    }

    /// The skew grace a foreign lease is held for.
    pub(crate) fn grace(&self) -> i64 {
        self.k.skew_us
    }

    /// The batcher read this cluster's place in a link
    /// ([`crate::rsm::link`]): a standby (`true`) or not.
    pub fn set_standby(&self, on: bool) {
        self.standby.store(on, Ordering::Release);
    }

    /// Whether this node leads a standby cluster: the leader's intake then
    /// answers every client command with the standby refusal.
    pub fn is_standby(&self) -> bool {
        self.standby.load(Ordering::Acquire)
    }

    /// The batcher planned a cycle under committed cluster version `version`
    /// (D20): from now on this engine may write what it admits. Never down.
    /// Not from apply's hook: apply reports an effect before the store commits
    /// it, and the batcher checks each entry against what its read of the
    /// store says.
    pub fn note_cluster_version(&self, version: u32) {
        self.cluster.fetch_max(version, Ordering::AcqRel);
    }

    /// Whether the cluster this engine leads lets it write what was minted at
    /// catalogue `version` (D20, [`crate::rsm::effect::cluster_allows`]).
    pub(crate) fn cluster_allows(&self, version: u16) -> bool {
        crate::rsm::effect::cluster_allows(self.cluster.load(Ordering::Acquire), version)
    }

    /// The cursor row this engine logs for `cur`: its whole row, admitted to
    /// the cluster version ([`crate::rsm::effect::CursorRow::admit`]). Every
    /// `CursorSet` the engine writes — a checkpoint's, a transaction's — is
    /// one of these.
    pub(crate) fn logged_row(&self, cur: &state::Cur) -> crate::rsm::effect::CursorRow {
        let mut row = cur.row();
        row.admit(self.cluster.load(Ordering::Acquire));
        row
    }

    /// Why this node may not serve now (`None`: it may).
    fn gate(&self) -> Option<Reply> {
        if !self.leader.load(Ordering::Acquire) {
            return Some(Reply::Retry { hint: None });
        }
        // Draining to hand the leadership over: a command that never ran here
        // runs on the next leader.
        if self.now_us() < self.drain_until_us.load(Ordering::Acquire) {
            return Some(Reply::Retry { hint: None });
        }
        let probe = read(&self.lease).clone();
        if let Some(f) = probe {
            match f() {
                Some(age) if age <= Duration::from_millis(self.k.lease_ms) => {}
                _ => return Some(Reply::Retry { hint: None }),
            }
        }
        None
    }

    /// Whether a command is the engine's.
    fn mine(cmd: &Command) -> bool {
        match cmd {
            Command::PopWildcard(_)
            | Command::PopPinned(_)
            | Command::PopDiscover(_)
            | Command::Ack(_)
            | Command::AckPositional(_)
            | Command::Nack(_)
            | Command::Renew(_)
            | Command::DlqHead(_) => true,
            Command::Effects(c) => ack::is_seek(c),
            _ => false,
        }
    }

    /// Serve a consumption command on the leader (local or forwarded).
    /// This engine's raft group's place (`crate::namespaces`): the facade
    /// that opens a group of several says which it is.
    pub fn set_place(&self, place: crate::namespaces::GroupPlace) {
        *write(&self.place) = place;
    }

    /// [`Engine::set_place`]'s value.
    pub(crate) fn place(&self) -> crate::namespaces::GroupPlace {
        read(&self.place).clone()
    }

    /// The guard's list of this group (`crate::rsm::moving::OwnerStates`).
    pub fn owners(&self) -> &Arc<crate::rsm::moving::OwnerStates> {
        &self.owners
    }

    /// Whether this group's timers may fire: the operator's switch
    /// (`POST /api/v1/system/kv-timers`, `timersFire`) as this node applied
    /// it. On until a row says otherwise.
    pub fn timers_fire(&self) -> bool {
        self.timers_fire.load(Ordering::Acquire)
    }

    /// Keep [`Engine::timers_fire`]: the facade when it opens the group, from
    /// the store, and apply at each entry that writes the flag.
    pub fn set_timers_fire(&self, on: bool) {
        self.timers_fire.store(on, Ordering::Release);
    }

    /// Forget every group this engine holds of namespace `k`, which is not
    /// active here any more (apply, when its flag lists it), and for a
    /// tenant's home those of every namespace that no row of `r` places
    /// ([`crate::rsm::moving::judged_by`]): its parts, its
    /// waiters (answered empty), what it holds. What it changed and did not
    /// checkpoint goes with it, unanswered, as on a change of leader: the
    /// answers waiting on it say retry, or in doubt once a checkpoint carrying
    /// it was sent. Its committed rows are what the move copies. Until
    /// 2026-12-21 those answers were released: a claim and an ack whose
    /// checkpoint the freeze refused were answered done, so an acked message
    /// came back from the sub-cluster the namespace went to, and two workers
    /// held one message (Jepsen mv-queue-step, mv-queue-move, 2026-12-20).
    ///
    /// Every command running now ends first ([`Engine::serving`]): one that
    /// passed the guard a moment before the flag leaves no group behind, and
    /// its answer waits with the others before they end here. Until 2026-12-23
    /// it found its parts gone and answered done. (A command waits for nothing
    /// apply does: it reads the store live, never behind its entry gate.)
    pub fn forget_namespace<R: Reads + ?Sized>(
        &self,
        r: &R,
        k: &crate::rsm::owner::NsKey,
    ) -> StoreResult<usize> {
        use crate::rsm::owner;
        let _fence = write(&self.serving);
        let home = k.namespace.is_empty();
        let placed = match home {
            true => owner::placed_namespaces(r, &k.tenant)?,
            false => Default::default(),
        };
        let groups: Vec<Arc<state::Group>> = read(&self.reg)
            .by_id
            .values()
            .filter(|g| g.tenant == k.tenant)
            .filter(|g| {
                let cfg = read(&g.cfg).clone();
                let ns = if g.queue.is_empty() {
                    cfg.meta
                        .as_ref()
                        .map(|m| m.namespace.clone())
                        .unwrap_or_default()
                } else {
                    cfg.queue.namespace.clone().unwrap_or_default()
                };
                ns == k.namespace || (home && owner::is_unplaced(&placed, &ns))
            })
            .cloned()
            .collect();
        for g in &groups {
            self.drop_group_with(g, hooks::Waiting::Abandon);
        }
        Ok(groups.len())
    }

    /// The guard (PLAN_GROUPS_AND_MOVES.md, rule 2) for a consumption
    /// command: the namespace of every queue it touches is active here.
    /// `None` when it may run; else the refusal. One atomic load while
    /// nothing moves.
    fn owner_guard(&self, cmd: &Command) -> Option<Refusal> {
        self.guard(|| match cmd {
            Command::PopWildcard(c) | Command::PopPinned(c) => {
                vec![Touched::Queue(&c.tenant, &c.queue)]
            }
            Command::PopDiscover(c) => vec![Touched::Namespace(&c.tenant, &c.namespace)],
            Command::Ack(c) => c.targets.iter().map(|t| Touched::Pid(t.pid)).collect(),
            Command::AckPositional(c) => vec![Touched::Pid(c.pid)],
            Command::Nack(c) => vec![Touched::Pid(c.pid)],
            Command::DlqHead(c) => vec![Touched::Queue(&c.tenant, &c.queue)],
            // A seek: cursor rows alone ([`ack::is_seek`]).
            Command::Effects(c) => {
                let pids = c.effects.iter().filter_map(|e| match e {
                    Effect::CursorSet { pid, .. } => Some(Touched::Pid(*pid)),
                    _ => None,
                });
                pids.collect()
            }
            // A renew names a worker, not a queue: each lease of it is judged
            // as it is found (`Engine::renew_cmd`).
            _ => Vec::new(),
        })
    }

    /// [`Engine::owner_guard`] for a transaction's consumption half (its
    /// acks, positional acks and positions): validated here only in a group
    /// that serves their namespaces. Until 2026-12-20 a transaction sent to
    /// the group its namespace had left was judged on that group's kept
    /// copy, and its acks were refused as not leased (a final rollback)
    /// rather than sent where the namespace went.
    fn txn_owner_guard(&self, txn: &TxnCommand) -> Option<Refusal> {
        self.guard(|| {
            let acks = txn.acks.iter().map(|t| (&t.tenant, &t.queue));
            let positional = txn.positional_acks.iter().map(|a| (&a.tenant, &a.queue));
            let positions = txn.positions.iter().map(|p| (&txn.tenant, &p.queue));
            acks.chain(positional)
                .chain(positions)
                .map(|(tenant, queue)| Touched::Queue(tenant, queue))
                .collect()
        })
    }

    /// The refusal of the first of what a command touches that is not served
    /// here.
    fn guard<'c>(&self, touched: impl FnOnce() -> Vec<Touched<'c>>) -> Option<Refusal> {
        if !self.owners.any() {
            return None;
        }
        // The restore hold (rule 4): nothing is served until the catalog's
        // moves were checked.
        if self.owners.held() {
            return Some(Refusal::retry(
                "unavailable",
                "this sub-cluster was restored or recovered: it serves no namespace until it has \
                 checked the catalog's moves",
            ));
        }
        use crate::rsm::store::{Store, TypedReads};
        let judged = self.store.read(|r| {
            for t in touched() {
                let not_here = match t {
                    Touched::Queue(tenant, queue) => self.queue_not_here(r, tenant, queue)?,
                    Touched::Pid(pid) => match r.partition(pid)? {
                        Some(p) => self.queue_not_here(r, &p.tenant, &p.queue)?,
                        None => None,
                    },
                    Touched::Namespace(tenant, ns) => {
                        self.not_here(r, crate::rsm::owner::NsKey::new(tenant, ns), None)?
                    }
                };
                if not_here.is_some() {
                    return Ok(not_here);
                }
            }
            Ok(None)
        });
        judged.unwrap_or_else(|e| {
            Some(Refusal::retry(
                "unavailable",
                format!("where this call is served could not be read: {e}"),
            ))
        })
    }

    /// [`Engine::not_here`] for the namespace of queue `queue`.
    pub(crate) fn queue_not_here<R: Reads + ?Sized>(
        &self,
        r: &R,
        tenant: &str,
        queue: &str,
    ) -> StoreResult<Option<Refusal>> {
        use crate::rsm::store::TypedReads;
        let cfg = r.queue(tenant, queue)?;
        let ns = cfg.as_ref().map(crate::rsm::owner::namespace_of_config);
        let k = crate::rsm::owner::NsKey::new(tenant, ns.unwrap_or(crate::namespaces::DEFAULT));
        self.not_here(r, k, Some(queue))
    }

    /// Why what this group has of namespace `k` is not served now, by its
    /// applied state ([`crate::rsm::moving::judged_by`]): `None` when it is.
    fn not_here<R: Reads + ?Sized>(
        &self,
        r: &R,
        k: crate::rsm::owner::NsKey,
        queue: Option<&str>,
    ) -> StoreResult<Option<Refusal>> {
        use crate::rsm::moving::{judged_by, OwnerState};
        use crate::rsm::owner::{OwnerReads, StoreOwner};
        if self.owners.quiesced(&k) {
            return Ok(Some(Refusal::retry(
                "unavailable",
                format!(
                    "namespace {:?} is pausing while it moves to another sub-cluster",
                    k.namespace
                ),
            )));
        }
        // Another sub-cluster may have taken it back while this node was down.
        if self.owners.unconfirmed(&k) {
            let refused = crate::rsm::planner::moving::waits_for_the_catalog(&k.namespace);
            return Ok(Some(refused));
        }
        let judged = judged_by(
            k,
            |k| self.owners.applied_state(k),
            |k| StoreOwner(r).has_placement(&k.tenant, &k.namespace),
        );
        let Some((k, state)) = judged else {
            return Ok(None);
        };
        // Moved away, or arriving: the owner row names the group that serves
        // it, and the refusal sends the call there (with the queue, so a
        // router learns which namespace it is in).
        if matches!(state, OwnerState::Moved | OwnerState::Arriving) {
            if let Some(w) = self.elsewhere(r, &k, state, queue)? {
                return Ok(Some(Refusal::client(
                    crate::namespaces::WRONG_GROUP,
                    w.message(),
                )));
            }
        }
        Ok((state != OwnerState::Active).then(|| {
            Refusal::retry(
                "unavailable",
                format!(
                    "namespace {:?} is not served by this sub-cluster now ({state:?})",
                    k.namespace
                ),
            )
        }))
    }

    /// Where namespace `k` is served while this group's row says `state`
    /// (moved: the row's group; arriving: the group it comes from), read off
    /// its owner row; `None` when there is none to read.
    fn elsewhere<R: Reads + ?Sized>(
        &self,
        r: &R,
        k: &crate::rsm::owner::NsKey,
        state: crate::rsm::moving::OwnerState,
        queue: Option<&str>,
    ) -> StoreResult<Option<crate::namespaces::WrongGroup>> {
        use crate::rsm::moving::OwnerState;
        let row = crate::rsm::planner::catalog::owner_row_committed(r, &k.tenant, &k.namespace)?;
        Ok(row.map(|row| crate::namespaces::WrongGroup {
            group: match state {
                OwnerState::Arriving => row.from.unwrap_or(row.group),
                _ => row.group,
            },
            namespace: Some(k.namespace.clone()),
            queue: queue.map(str::to_string),
            placed: true,
            version: Some(row.version),
        }))
    }

    pub fn serve(&self, cmd: &Command, now_us: i64) -> Served {
        if !Engine::mine(cmd) {
            return Served::NotMine;
        }
        if let Some(r) = self.gate() {
            return Served::Now(r);
        }
        let (tx, rx) = oneshot::channel();
        let mut sink = Some(tx);
        match self.run(cmd, now_us, &mut sink) {
            Some(reply) => Served::Now(reply),
            None => Served::Later(rx),
        }
    }

    /// Run a command: `Some(reply)` answers it now; `None` means the sink was
    /// taken (the answer comes later through it).
    pub(crate) fn run(
        &self,
        cmd: &Command,
        now_us: i64,
        sink: &mut Option<oneshot::Sender<Reply>>,
    ) -> Option<Reply> {
        let _serving = read(&self.serving);
        // The gate again, under the guard: a command that passed it just
        // before a step-down or a drain began must not run now (a drain that
        // already saw no exact answer pending would hand off under it).
        if !self.leader.load(Ordering::Acquire)
            || self.now_us() < self.drain_until_us.load(Ordering::Acquire)
        {
            return Some(Reply::Retry { hint: None });
        }
        if now_us < self.serve_after_us.load(Ordering::Acquire) {
            // A new leader's pause: held, served when it ends.
            if let Some(tx) = sink.take() {
                lock(&self.paused).push(Held {
                    cmd: cmd.clone(),
                    sink: tx,
                    at_us: now_us,
                });
                self.nudge();
                return None;
            }
        }
        if let Some(refusal) = self.owner_guard(cmd) {
            return Some(Reply::Refused(refusal));
        }
        let out = match cmd {
            Command::PopWildcard(c) => self.pop(c, pop::Kind::Wildcard, now_us, sink),
            Command::PopPinned(c) => self.pop(c, pop::Kind::Pinned, now_us, sink),
            Command::PopDiscover(c) => self.pop(c, pop::Kind::Discover, now_us, sink),
            Command::Ack(c) => self.ack_cmd(c, now_us, sink),
            Command::AckPositional(c) => self.positional_cmd(c, now_us, sink),
            Command::Nack(c) => self.nack_cmd(c, now_us, sink),
            Command::Renew(c) => self.renew_cmd(c, now_us, sink),
            Command::DlqHead(c) => self.dlq_head_cmd(c, now_us, sink),
            Command::Effects(c) => self.seek_cmd(c, now_us, sink),
            _ => Err(Refusal::client("internal", "not a consumption command")),
        };
        match out {
            Ok(r) => r,
            Err(refusal) => Some(Reply::Refused(refusal)),
        }
    }

    /// Run a held command and deliver its answer through its own sink.
    pub(crate) fn run_held(&self, h: Held, now_us: i64) {
        if let Some(r) = self.gate() {
            let _ = h.sink.send(r);
            return;
        }
        let mut sink = Some(h.sink);
        let now_us = now_us.max(h.at_us);
        if let Some(reply) = self.run(&h.cmd, now_us, &mut sink) {
            if let Some(tx) = sink.take() {
                let _ = tx.send(reply);
            }
        }
    }

    /// Validate and reserve the consumption half of a transaction.
    pub fn txn_prepare(&self, txn: &TxnCommand, now_us: i64) -> Result<Option<TxnPart>, Refusal> {
        if txn.acks.is_empty() && txn.positional_acks.is_empty() && txn.positions.is_empty() {
            return Ok(None);
        }
        if let Some(Reply::Retry { .. }) = self.gate() {
            return Err(Refusal::retry("not_leader", "this node does not lead"));
        }
        if let Some(refusal) = self.txn_owner_guard(txn) {
            return Err(refusal);
        }
        self.prepare(txn, now_us).map(Some)
    }

    /// Whether a logged command with this request id committed and is still
    /// in the request-id window (D6): a retry of it is answered from that
    /// record, never prepared again.
    pub fn recorded(&self, id: &RequestId) -> bool {
        use crate::rsm::store::{Store, TypedReads};
        self.store
            .read(|r| r.request_outcome(id))
            .ok()
            .flatten()
            .is_some()
    }

    /// Whether this engine holds the reservation of a transaction it
    /// prepared ([`Engine::txn_prepare`]): the batcher plans an engine-prepared
    /// transaction only then (a step-down, or the reservation's TTL, drops it,
    /// and with it the validity of the rows the transaction carries).
    pub fn holds_reservation(&self, id: &RequestId) -> bool {
        lock(&self.txns).map.contains_key(id)
    }

    /// The transaction's entry committed (`true`) or never will (`false`).
    pub fn txn_resolve(&self, id: RequestId, committed: bool) {
        self.resolve_txn(id, committed, self.now_us());
    }

    /// Write-through a committed append's frame (`end`, `created_at_us`,
    /// `hashes`) into the queue log's global bounded FIFO cache on the leader
    /// (`DEDUP_INDEX=segment`). Followers return immediately (zero RAM / CPU).
    pub fn cache_committed_hashes(
        &self,
        tenant: &str,
        queue: &str,
        pid: crate::rsm::effect::Pid,
        base_offset: u64,
        end: u64,
        created_at_us: i64,
        hashes: &[u8],
    ) {
        if hashes.is_empty() || !self.leader.load(Ordering::Acquire) {
            return;
        }
        if let Some(qlog) = self.log_reader() {
            let qid = QLogReader::queue_id_of(tenant, queue);
            qlog.cache_committed_hashes(qid, pid, base_offset, end, created_at_us, hashes);
        }
    }

    /// Apply appended to `pid` up to `last_offset` (every node).
    pub fn on_append(&self, pid: crate::rsm::effect::Pid, last_offset: i64) {
        if !self.leader.load(Ordering::Acquire) {
            return;
        }
        let t = std::time::Instant::now();
        self.hook_append(pid, last_offset);
        hooks::note_hook(t.elapsed());
    }

    /// Apply applied a catalog or cursor effect of the entry at `index`
    /// (every node).
    pub fn on_effect(&self, e: &Effect, index: u64) {
        if !self.leader.load(Ordering::Acquire) {
            return;
        }
        // The rows a step's finish writes on parts it pinned under an earlier
        // leader: kept for its finished mark, later in the same entry
        // ([`steps`]).
        if self.pinned.load(Ordering::Acquire) {
            if let Effect::CursorSet { pid, group, row } = e {
                self.step_row(*pid, group, row);
            }
        }
        // This term's cursor rows are the engine's own: nothing to adopt, and
        // no shard lock taken on apply's thread for the ~2 rows a message
        // batch writes (its lease, its ack).
        if matches!(e, Effect::CursorSet { .. }) && index > self.own_from.load(Ordering::Acquire) {
            return;
        }
        let t = std::time::Instant::now();
        self.hook_effect(e);
        hooks::note_hook(t.elapsed());
    }

    /// The engine's clock (µs): the wall clock as it read when this node
    /// began to lead — never behind the log's own clock, never behind this
    /// engine's earlier reading — carried forward by the monotonic clock. A
    /// lease is timed on it, so a wall clock that jumps while this node leads
    /// cannot cut one short: with the raw wall clock, a leader whose clock
    /// flipped between true time and +59 s every millisecond (Jepsen's clock
    /// strobe) expired 3 s leases at once and handed their messages out again
    /// while their holders still worked on them (2026-09-30, p11-w2-clock:
    /// 223 lease overlaps).
    pub fn now_us(&self) -> i64 {
        mono_us().saturating_add(self.clock_offset.load(Ordering::Acquire))
    }

    /// Re-anchor the clock to the wall clock, never below `floor_us` (the
    /// log's clock) nor below what it already reads.
    fn anchor_clock(&self, floor_us: i64) {
        let target = wall_us().max(floor_us).max(self.now_us());
        self.clock_offset
            .store(target.saturating_sub(mono_us()), Ordering::Release);
    }

    /// This node leads (again): forget everything, pause, load lazily. The
    /// pause (the checkpoint interval plus the clock skew) covers answers and
    /// leases another leader may still have given; a single voter (the lease
    /// probe reports an age of zero) has had no other leader, and does not.
    ///
    /// `last_index`: the log's last index as this node begins to lead (every
    /// later entry is this term's, [`Engine::own_from`]).
    pub fn on_leader(&self, _term: u64, last_index: u64) {
        // Nothing runs on the incarnation being replaced while it is (a term
        // change without a step-down in between: the batcher's first look).
        self.leader.store(false, Ordering::Release);
        // What an earlier leadership of this node planned of a move is
        // applied (and listed) by now, or gone (`rsm/moving.rs`).
        self.owners.clear_planned();
        // The cluster version as the store has it now: never above the
        // cluster's (the batcher's cycles move it up as their reads see more,
        // `note_cluster_version`); the baseline if the read fails.
        let (floor, cluster) = {
            use crate::rsm::store::{Store, TypedReads};
            self.store
                .read(|r| Ok((r.last_now_us()?, r.cluster_version()?)))
                .unwrap_or((0, crate::rsm::effect::BASELINE_KINDS_VERSION))
        };
        self.cluster.store(cluster, Ordering::Release);
        self.anchor_clock(floor);
        let now = self.now_us();
        self.reset(Reply::Retry { hint: None });
        // The parts steps across namespaces prepared under an earlier leader
        // hold: read before anything is served (every entry before this term
        // is applied, its pins with it).
        self.read_pins();
        self.own_from.store(last_index, Ordering::Release);
        self.term_start_us.store(now, Ordering::Release);
        let probe = read(&self.lease).clone();
        let single = probe.is_some_and(|f| f().is_some_and(|age| age.is_zero()));
        let pause = if single {
            0
        } else {
            now + self.k.ckpt_ms as i64 * 1000 + self.k.skew_us
        };
        self.serve_after_us.store(pause, Ordering::Release);
        // (The generation moved inside the reset's fence: a take or a load
        // of the incarnation before sees it change, none of this one does.)
        self.leader.store(true, Ordering::Release);
        self.start_thread();
        self.nudge();
    }

    /// This leader is about to hand its leadership over (a graceful stop):
    /// for at most `max`, every new command is answered `Retry` (it never ran
    /// here: the next leader runs it), while the ticker keeps checkpointing
    /// what was already served. The caller waits until no exact answer is
    /// pending ([`Engine::exact_pending`]) and then hands off: an ack answered
    /// from memory before the stop reaches the log and its client, instead of
    /// being answered in doubt ([`in_doubt`]) at the step-down. The drain
    /// ends by itself after `max` should the caller never end it.
    pub fn begin_drain(&self, max: Duration) {
        let until = self
            .now_us()
            .saturating_add(max.as_micros().min(i64::MAX as u128) as i64);
        self.drain_until_us.store(until, Ordering::Release);
        // A command that passed the gate before the drain began ends before
        // this returns: its exact answer is then one `exact_pending` sees.
        drop(write(&self.serving));
    }

    /// The drain is over (the hand-off happened, or did not and this node
    /// serves on).
    pub fn end_drain(&self) {
        self.drain_until_us.store(0, Ordering::Release);
    }

    /// Whether an exact command (an ack, a nack, a positional ack, a DLQ head)
    /// still waits for its checkpoint to commit.
    pub fn exact_pending(&self) -> bool {
        lock(&self.answers).map.values().any(|a| a.exact)
    }

    /// This node no longer leads: every held answer gets `Retry` — but for
    /// an exact command's whose change a checkpoint carried ([`in_doubt`]).
    pub fn on_step_down(&self) {
        self.leader.store(false, Ordering::Release);
        self.own_from.store(u64::MAX, Ordering::Release);
        self.reset(Reply::Retry { hint: None });
    }

    /// Whether `id` is a checkpoint command in flight: the batcher answers it
    /// when its entry commits ([`state::Tickets::ids`]).
    pub fn answers_at_commit(&self, id: &crate::rsm::entry::RequestId) -> bool {
        lock(&self.tickets).ids.contains(id)
    }

    /// An answer began to wait on a row that no checkpoint carries yet. With
    /// no checkpoint in flight the ticker is woken to take one now; with one
    /// in flight, the ticker is woken when the last of them resolves
    /// ([`Engine::resolve_ticket`]). Either way the tick still comes, so this
    /// only ever makes a checkpoint earlier.
    ///
    /// Why: an answer used to wait for the next tick whatever the load, 2.5 ms
    /// on average at the default 5 ms, before its replicated round even began.
    /// Under load a checkpoint is nearly always in flight and the ticks
    /// overlap, so this changes little there; at low load it removes the wait.
    pub(crate) fn want_checkpoint(&self) {
        if !self.k.eager {
            return;
        }
        if self.ckpt_want.swap(true, Ordering::SeqCst) {
            // Asked already: the ticker is awake, or a resolve will wake it.
            return;
        }
        if lock(&self.tickets).inflight.is_empty() {
            self.ckpt_wake.notify_one();
        }
    }

    /// Resolves when a checkpoint is wanted ahead of the tick
    /// ([`Engine::want_checkpoint`]): the ticker's second clock.
    pub async fn checkpoint_wanted(&self) {
        self.ckpt_wake.notified().await;
    }

    /// The checkpoint the ticker submits (leader).
    pub fn take_checkpoint(&self, now_us: i64) -> Option<Checkpoint> {
        if !self.leader.load(Ordering::Acquire) {
            return None;
        }
        self.take(now_us)
    }

    /// The checkpoint's commands ALL committed (`true`), or at least one was
    /// refused (`false`: its rows are written again, from the state as it is
    /// then, by a later checkpoint).
    pub fn checkpoint_resolved(&self, ticket: u64, committed: bool) {
        self.resolve_ticket(ticket, committed);
    }

    /// Deadlines, lease expiries, delayed readiness, reservation TTLs.
    pub fn tick(&self, now_us: i64) {
        if !self.leader.load(Ordering::Acquire) {
            return;
        }
        self.tick_inner(now_us);
    }

    /// How many partitions of the group are claimable now; `None` when the
    /// engine does not hold the group. (The autopilot's width reads the same
    /// count inside the claim, [`pop::width`].)
    #[cfg(test)]
    pub fn ready_count(&self, tenant: &str, queue: &str, group: &str) -> Option<usize> {
        let g = read(&self.reg).get(tenant, queue, group)?;
        Some(g.ready_n.load(Ordering::Acquire))
    }

    /// Drop every piece of state, answering what waits with `reply`.
    fn reset(&self, reply: Reply) {
        // Every command, take and prepare in progress ends first; none starts
        // until this reset is done ([`Engine::serving`]).
        let _fence = write(&self.serving);
        // A checkpoint being taken now is of the incarnation that ends here:
        // it must not register (checkpoint.rs `take`).
        self.gen.fetch_add(1, Ordering::AcqRel);
        // Held commands (the pause).
        for h in std::mem::take(&mut *lock(&self.paused)) {
            let _ = h.sink.send(reply.clone());
        }
        // Groups: their waiters and the commands their loads held.
        let groups: Vec<Arc<state::Group>> = {
            let mut reg = write(&self.reg);
            let gs = reg.by_id.values().cloned().collect();
            // Ids are never reused: a load of the old state still running
            // must not land under a new group's id.
            let next = reg.next;
            *reg = Registry::default();
            reg.next = next;
            gs
        };
        for g in groups {
            g.dead.store(true, Ordering::Release);
            let (waiters, held) = {
                let mut st = lock(&g.st);
                st.dropped = true;
                g.sync_whole(&st);
                (
                    std::mem::take(&mut st.waiters),
                    std::mem::take(&mut st.held),
                )
            };
            g.waiting.store(0, Ordering::Release);
            for w in waiters {
                let _ = w.sink.send(reply.clone());
            }
            for h in held {
                let _ = h.sink.send(reply.clone());
            }
        }
        for s in self.shards.iter() {
            // Everything goes but the idle window, a knob of the engine.
            let kept = Shard {
                idle_us: self.k.idle_unload_us.max(0),
                ..Shard::default()
            };
            let old = std::mem::replace(&mut *lock(s), kept);
            for w in old.groups.into_values().flat_map(|gs| gs.pinned) {
                for w in w.1 {
                    let _ = w.sink.send(reply.clone());
                }
            }
        }
        for a in self.appends.iter() {
            let mut queue = lock(&a.queue);
            queue.clear();
            a.owed.store(false, Ordering::Release);
        }
        // Their groups are dead and their held commands answered above.
        lock(&self.load_wait).clear();
        self.appends_pending.store(false, Ordering::Release);
        lock(&self.cat_dirty).clear();
        {
            let mut ts = lock(&self.tickets);
            ts.inflight.clear();
            ts.ids.clear();
        }
        let answers = std::mem::take(&mut lock(&self.answers).map);
        for (_, a) in answers {
            // A retry of an exact command whose change may be in the log
            // would run it a second time: in doubt instead.
            let r = if a.exact && a.sent {
                Reply::Refused(in_doubt())
            } else {
                reply.clone()
            };
            let _ = a.sink.send(r);
        }
        *lock(&self.txns) = txn::Reservations::default();
        self.clear_pins();
        lock(&self.waking.q).clear();
    }

    /// The empty pop answer, of a group that conflates or not
    /// ([`PopOutcome::conflation`]).
    pub(crate) fn empty_pop(conflation: bool) -> Reply {
        Reply::Done {
            outcome: Outcome::Pop(PopOutcome {
                claims: Vec::new(),
                conflation: Some(conflation),
            }),
            at: None,
        }
    }
}
