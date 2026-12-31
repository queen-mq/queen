//! The cycle driver (PLAN_RAFT.md §7.1, WP-1.6b): the one place on the leader
//! that turns queued client commands into log entries and answers their
//! receivers. It owns the bounded pipeline (D4: `QUEEN_RAFT_PIPELINE`, default
//! 8 entries in flight), the [`Overlay`] across that pipeline, and the request-id
//! expiry step of §10.1.
//!
//! # The cycle (§7.1)
//!
//! One cycle is: drain the command channel up to the caps and the planning
//! budget (O17); bring the overlay to committed bases plus the entries still
//! in flight, in index order — the one the planner thread KEPT from the last
//! cycle, minus the entries that have landed since (KEEP_OVERLAY,
//! [`crate::rsm::planner::kept`]), or one rebuilt from scratch
//! ([`Overlay::ingest_entry`]) when there is none to advance; mark
//! the cycle start so the entry gets the `pid_base`/`kv_version_base` apply
//! will assert against `meta` (I18); for each command look the request id up
//! (§5.4, I6) and,
//! on a miss, plan it, folding its effects into the overlay so the next command
//! in the cycle sees them; build ONE [`Entry`], encode it (a fallible step:
//! [`encode_entry`] re-runs [`Entry::validate`], so an entry that cannot encode
//! fails its waiters with a refusal and is never proposed); propose through the
//! [`Replicator`] seam; and answer each command's receiver from the outcome once
//! the entry is committed AND applied on this node (I4, D7).
//!
//! # What the overlay covers, and the drop gate
//!
//! The planner reads COMMITTED state through a store read transaction. Apply
//! commits the store on a cadence (`QUEEN_RAFT_STORE_COMMIT_MS`, ≤ 4 ms), so
//! an entry that has already been executed — even one whose `propose` has
//! resolved — is not visible to a fresh read until the next store commit. The
//! overlay closes exactly that gap: the batcher folds every in-flight entry
//! whose index is ABOVE the committed `applied_index` the planning read
//! reports, and drops one from its list only once that committed index has
//! passed it. This is engine-agnostic: on the real apply thread the committed
//! index advances and the overlay stays shallow; against a store that never
//! applies (the [`FakeReplicator`](super::replicator::fake) tests) it holds
//! everything, which is correct, because committed state never absorbs it.
//!
//! # The pipeline and the §7.1 error semantics (I3)
//!
//! Up to [`BatcherConfig::pipeline`] entries are proposed before the earliest
//! is applied. An entry leaves the pipeline only when it is applied locally (its
//! `propose` resolved `Ok`) or leadership is lost — a [`ProposeError::Timeout`]
//! does NOT remove it (I3):
//!
//! - [`ProposeError::NotLeader`] / [`ProposeError::OutcomeUnknown`]: drop the
//!   whole overlay together, fail every waiter with `Retry` (plus the hint), and
//!   stop planning until this node is leader again and has applied the first
//!   entry of its term (I13). The retry (same request id) finds the outcome if
//!   the entry committed, or plans anew (§5.4). While ANOTHER node is known to
//!   lead, every queued command and every one that arrives is answered `Retry`
//!   at once, never parked: it would wait for this node to lead again (a
//!   leadership transfer cost each such caller its whole deadline).
//! - [`ProposeError::Timeout`] while still leader: answer the entry's waiters
//!   `Retry` but keep the entry IN FLIGHT and plan NOTHING until it applies
//!   locally or the role changes. Dropping the overlay here would plan the next
//!   cycle without an entry that can still commit: duplicate offsets, double
//!   claims, two CAS winners.
//! - [`ProposeError::Unwritable`]: still leader, and the log took no entry.
//!   The overlay goes as on `NotLeader` (every later entry was planned on this
//!   one), but no change of role follows, so the driver starts itself again:
//!   from the log's end, once everything logged has applied
//!   ([`RunState::check_start`]). The same restart, five seconds late, is what
//!   a driver gets that dropped its pipeline for any other reason and then
//!   sees the role watch go on naming it the leader of the term it planned in
//!   ([`RunState::check_stranded`]): waiting for a change of role that never
//!   came is how a node led for minutes and answered nothing.
//! - [`ProposeError::Refused`] / [`ProposeError::Fatal`]: a malformed proposal
//!   or a log/apply failure. The node is broken; fail every waiter `Retry` and
//!   stop the driver.
//!
//! # Threads (I15)
//!
//! `run` is one tokio task. The planning step — a store read transaction and
//! the pure planner — runs on ONE dedicated thread (`queen-planner`), so no
//! store call ever blocks a tokio worker; that thread also owns what planning
//! keeps between cycles (KEEP_OVERLAY), with no lock. Each entry's `propose` is
//! SUBMITTED to the replicator inline, on this one driver task and in plan
//! order (so the log index follows the `now_us` stamp order — WP-1.11 F-1,
//! I5), and only its wait for local apply is spawned, so up to `pipeline`
//! entries are in flight at once without the driver blocking on any. No
//! `std::sync::Mutex` is held across an `.await`.

use std::collections::VecDeque;
use std::future::Future;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use tokio::sync::{mpsc, oneshot, watch, Notify};
use tokio::time::MissedTickBehavior;

use crate::rsm::dedup::DedupFront;
use crate::rsm::effect::Effect;
use crate::rsm::entry::{encode_entry, Entry, Outcome, RequestId};
use crate::rsm::planner::kept::KeptOverlay;
use crate::rsm::planner::timers::{sets_fire_flag, TimerFireConfig, TimersCommand};
pub use crate::rsm::planner::txn::{TxnCommand, TxnOutcome};
use crate::rsm::planner::Refusal;
use crate::rsm::planner::{
    AckCommand, AckPositionalCommand, CommandKind, DlqHeadCommand, EffectsCommand, KvCommand,
    Links, NackCommand, Overlay, Plan, PlanConfig, Planned, Planner, PopCommand, PushCommand,
    RenewCommand,
};
use crate::rsm::qlog::set::QLogReader;
use crate::rsm::replicator::{AppliedAt, NodeId, PlannedAt, ProposeError, Replicator, Role};
use crate::rsm::state::Committed;
use crate::rsm::store::{Reads, Store, TypedReads};

#[path = "batcher_scheduler.rs"]
mod scheduler;
#[cfg(test)]
pub(crate) use scheduler::{
    bins_planned, fall_back_at, spread_planned, steps_planned_alone, take_planned_order, Forced,
};

/// The driver while its cluster is a standby ([`crate::rsm::link`]).
#[path = "batcher_link.rs"]
mod link_mode;
pub use link_mode::{
    LinkBoot, LinkOp, LinkSubmission, LinkTx, DIVERGED_CODE, MEMBER_BEHIND_CODE, NOT_STANDBY_CODE,
    OUT_OF_SEQUENCE_CODE,
};

/// How often the driver polls the applied index while it holds the pipeline on
/// a [`ProposeError::Timeout`] (I3). Node-local timing, never state.
const HOLD_POLL_MS: u64 = 2;

/// How long a driver that dropped its pipeline waits for the role watch to
/// change before it starts again by itself ([`RunState::check_stranded`]).
/// Longer than a change of leadership takes to show on the watch: a leader
/// that handed its leadership to a node which never took it (the quorum-loss
/// hand-off of a leader cut off from that node) refuses writes and stops
/// heartbeating until the others elect, 3.5 s later in the Jepsen run this
/// was read from (`fo-repro-primaries-2`, 2026-10-08).
const STRANDED_AFTER: Duration = Duration::from_secs(5);

/// How often a driver that may be stranded looks again.
const STRANDED_POLL: Duration = Duration::from_millis(250);

/// How many recorded outcomes must have left the request-id window before the
/// look between two ticks asks for an expiry step
/// ([`BatcherConfig::request_expire_fast_ms`]); fewer wait for the tick.
///
/// A step is an entry, and its own minted id is an outcome like any other: it
/// leaves the window a minute later. Asked for as soon as ONE outcome had
/// left, each outcome of an idle cluster bought a step and each step the
/// next, for good: a staging cluster with 5 commands a second wrote 37
/// entries a second, a few more every minute, and twice the CPU of the
/// release before (2026-10-13). Under the load the look is for, this many
/// leave the window in a few milliseconds.
pub(crate) const REQUEST_EXPIRE_FAST_MIN: usize = 256;

// ---------------------------------------------------------------------------
// Configuration (Appendix H)
// ---------------------------------------------------------------------------

/// The batcher's knobs (§5.1, §7.1, §10.1, D4, D6, D13). Resolved once at boot
/// (WP-1.7); nothing here is read from the environment on the hot path.
#[derive(Clone, Debug)]
pub struct BatcherConfig {
    /// `QUEEN_RAFT_PIPELINE` (D4, I3): at most this many entries in flight
    /// (default 8). A slot frees only when its entry applies here, ~30-50 ms
    /// after its proposal on three nodes at 1M msg/s, so 4 capped the leader at
    /// ~100 cycles/s: with each cycle at the 4 MiB drain cap, just 1M msg/s,
    /// and the queue never drained after the first retention wave (2026-09-29).
    pub pipeline: usize,
    /// `QUEEN_LINK_PIPELINE` (default 64): the same bound while this cluster
    /// is a standby ([`crate::rsm::link`]). A standby's leader replays its
    /// source's entries one for one, so with the source's own depth it could
    /// commit them exactly as fast as the source does and never faster — a
    /// standby that fell behind stayed behind for as long as the source was
    /// busy. A replayed entry is planned on nothing in flight (no overlay to
    /// fold it into), so the depth costs only the memory of the entries.
    pub link_pipeline: usize,
    /// `QUEEN_RAFT_BATCH_MAX_CMDS` (§5.1).
    pub batch_max_cmds: usize,
    /// `QUEEN_RAFT_BATCH_MAX_BYTES` (§5.1): the estimated size at which the
    /// drain is cut. The exact bound is the codec's, enforced by
    /// [`encode_entry`].
    pub batch_max_bytes: usize,
    /// `QUEEN_RAFT_PROPOSE_MS` (D13): the deadline handed to every `propose`.
    pub propose_ms: u64,
    /// `QUEEN_RAFT_REQUEST_ID_WINDOW_S` (D6): how long outcomes live, and the
    /// age past which the expiry step retires them. Default 60 s: the ids are
    /// minted by the receiver and serve its own forwarding and leader-change
    /// retries, which end within seconds. At 600 s the outcomes of ~5,900
    /// commands/s (200k msg/s) held ~4 GB of RAM (measured 2026-09-23).
    pub request_id_window_s: u64,
    /// The cadence of the §10.1 request-id expiry step. A step that finds a
    /// full [`crate::rsm::apply::REQUEST_EXPIRE_LIMIT`] past the cutoff runs
    /// again in the next cycle rather than at the next tick.
    pub request_expire_every_ms: u64,
    /// `QUEEN_RAFT_REQUEST_EXPIRE_FAST_MS` (10 when the settings are read from
    /// the environment; `0` = off): this often, between two ticks of
    /// [`Self::request_expire_every_ms`], look whether
    /// [`REQUEST_EXPIRE_FAST_MIN`] recorded outcomes have left the window, and
    /// if they have, run the expiry step in the next cycle. Only the leader's
    /// cadence changes; what a step retires does not (I2).
    ///
    /// Why: with the tick alone, ten seconds of outcomes left the window
    /// together. The steps then ran back to back, 4,096 rows each
    /// ([`crate::rsm::apply::REQUEST_EXPIRE_LIMIT`]), and the apply thread did
    /// little else until they were gone: at 1.5M msg/s (15,000 pushes a
    /// second) its longest stall went from 7 ms to 50-86 ms and the end to end
    /// p99 from 35 ms to 95 ms, from the 70th second of every load (the 60 s
    /// window plus the tick) on (three machines, 2026-10-12). Asked every few
    /// milliseconds, a step retires the few hundred rows that left the window
    /// since the last one.
    pub request_expire_fast_ms: u64,
    /// The channel depth the facade feeds (§9.1). Back-pressure lands on the
    /// receiver, which holds or refuses per D13.
    pub command_queue_depth: usize,
    /// The planner's own budget and slow-command threshold (O17, O18).
    pub plan: PlanConfig,
    /// `QUEEN_RAFT_KV_SWEEP_MS` (WP-2.2, 026's cadence role): how often the
    /// leader plans one bounded KV expiry step. Reads never wait for it — an
    /// expired key reads as absent at once (§5.7) — so this only bounds how
    /// long a dead row keeps its RAM.
    pub kv_sweep_every_ms: u64,
    /// `QUEEN_RAFT_KV_SWEEP_LIMIT`: the most rows one step deletes.
    pub kv_sweep_limit: usize,
    /// `QUEEN_RAFT_TIMER_TICK_MS` (WP-2.3): the cadence of the leader's timer
    /// fire step (025's sweeper, as a leader loop). `0` = timers never fire.
    /// The step also runs in any cycle that planned a timers command, so a
    /// timer scheduled already due fires in the entry that schedules it.
    /// The programmatic default is OFF so the batcher's own tests plan exactly
    /// as before; [`BatcherConfig::from_env`] (every real node) turns it on.
    /// It never stops for maintenance: 025's fire does not either. An operator
    /// stops the fire of a running group (`crate::switches`, `timersFire`;
    /// [`RunState::may_fire`]).
    pub timer_tick_ms: u64,
    /// The fire step's bounds and backoff.
    pub timer_fire: TimerFireConfig,
    /// Leader-only retention, trace-expiry and delete-resume cadence. `0`
    /// disables it (the programmatic test default); real nodes enable it from
    /// `RETENTION_INTERVAL`. The background retention scanner starts a round
    /// at most this often too ([`crate::rsm::retention_scan::round_wait`]).
    pub maintenance_every_ms: u64,
    pub maintenance: crate::rsm::maintenance::Config,
    /// `QUEEN_RAFT_KEEP_OVERLAY_VERIFY` (default off): also rebuild the
    /// overlay the planner thread keeps between cycles
    /// ([`crate::rsm::planner::kept`]) from the entries in flight, every
    /// cycle, and compare. A difference is logged and counted
    /// (`queen_raft_keep_overlay_total{outcome="mismatch"}`) and the rebuild is
    /// what plans. A diagnostic: it costs the rebuild it exists to save.
    pub keep_overlay_verify: bool,
    /// `QUEEN_PLANNER_THREADS` (default 8; `QUEEN_LANES`, its old name, is
    /// read when it is unset): how many threads plan a cycle's commands, the
    /// cycle's own included ([`scheduler`], the footprint scheduler). 1 is the
    /// single planner.
    pub planner_threads: u64,
    /// `QUEEN_RAFT_CLOCK` (default `monotonic`): within a term the RSM clock
    /// runs on the leader's monotonic clock from where the term began
    /// ([`RunState::plan_wall`]); `wall` stamps the wall clock every cycle, as
    /// before.
    pub monotonic_clock: bool,
    /// The retention walk runs on a background thread
    /// ([`crate::rsm::retention_scan`]) and the planner only judges what it
    /// proposes. `None`, the programmatic default, keeps the walk on the
    /// planning thread, where a node whose scanner did not start keeps it too.
    pub retention_scan: Option<crate::rsm::retention_scan::ScanConfig>,
    /// `QUEEN_RAFT_CLUSTER_VERSION_MS` (default 1000 on real nodes; `0` = off,
    /// the programmatic default): how often the leader compares the cluster
    /// version (§12.8) with what every member reads, and raises it
    /// ([`RunState::raise_cluster_version`], D20). A membership change, or a
    /// member restarted on a new release, is seen within one period.
    pub cluster_version_every_ms: u64,
}

impl Default for BatcherConfig {
    fn default() -> BatcherConfig {
        BatcherConfig {
            pipeline: 8,
            link_pipeline: 64,
            batch_max_cmds: crate::rsm::entry::BATCH_MAX_CMDS_DEFAULT,
            batch_max_bytes: crate::rsm::entry::BATCH_MAX_BYTES_DEFAULT,
            propose_ms: 5000,
            request_id_window_s: 60,
            request_expire_every_ms: 10_000,
            // Off by default: the tests drive the expiry step themselves.
            request_expire_fast_ms: 0,
            // The channel is only the hand-off: admission bounds what waits
            // (and the drain is by bytes and commands). At 1024 the facade's
            // senders blocked once a cycle's worth was queued, capping intake
            // at ~1024 per plan window with one command per message.
            command_queue_depth: 16_384,
            plan: PlanConfig::default(),
            kv_sweep_every_ms: 1_000,
            kv_sweep_limit: crate::rsm::planner::kv::SWEEP_LIMIT_DEFAULT,
            timer_tick_ms: 0,
            timer_fire: TimerFireConfig::default(),
            maintenance_every_ms: 0,
            maintenance: crate::rsm::maintenance::Config::default(),
            keep_overlay_verify: false,
            planner_threads: 8,
            monotonic_clock: true,
            retention_scan: None,
            cluster_version_every_ms: 0,
        }
    }
}

/// The production timer tick (`QUEEN_RAFT_TIMER_TICK_MS` unset): the bound on
/// how late a due timer fires on an idle node, and the cost of one cheap
/// planning cycle (one fire-order seek) when nothing is due.
pub const TIMER_TICK_MS_DEFAULT: u64 = 50;

/// Say so, at most every ten minutes, while the sealed-file indexes this
/// process maps are past 70% of what the kernel allows it
/// (`vm.max_map_count`): past the cap an index is held in memory instead,
/// megabytes for a full file. Small indexes are not mapped
/// ([`crate::rsm::qlog::index::SMALL_INDEX`]), so this is about a node that
/// retains a great deal: about 4 TB of log at 64 MiB a file and 65,530 maps.
fn warn_near_map_limit() {
    use crate::rsm::qlog::index::{mapped_views, max_map_count};
    static LAST: std::sync::Mutex<Option<std::time::Instant>> = std::sync::Mutex::new(None);
    let Some(limit) = max_map_count() else {
        return;
    };
    let mapped = mapped_views();
    if mapped.saturating_mul(10) < limit.saturating_mul(7) {
        return;
    }
    let mut last = LAST
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if last.is_some_and(|at| at.elapsed() < Duration::from_secs(600)) {
        return;
    }
    *last = Some(std::time::Instant::now());
    tracing::warn!(
        target: "rsm",
        mapped,
        limit,
        "rsm qlog: the sealed log files' indexes use most of the memory maps the kernel allows \
         this process (vm.max_map_count); raise it, or QUEEN_RAFT_SEGMENT_BYTES: past the limit \
         an index is held in memory instead",
    );
}

/// `QUEEN_QLOG_DIRX` (default on): whether the node keeps the cross-file
/// directory of its queue logs (`qlog/dirx.rs`). Off: no run is built, and a
/// lookup probes the sealed files one by one, newest first (runs already on
/// disk are still used).
fn qlog_dirx_from_env() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| crate::config::env_bool("QUEEN_QLOG_DIRX", true))
}

/// The wall time one directory pass may take before it leaves the rest to
/// the next maintenance tick.
const QLOG_DIRX_PASS_BUDGET: Duration = Duration::from_millis(500);

impl BatcherConfig {
    /// Resolve from the environment. Called ONCE at boot by the storage seam
    /// (WP-1.7).
    pub fn from_env() -> BatcherConfig {
        // PERF-E: the dedup index authority the planner reads. The apply-side
        // `record` global is set separately at the production boot seam
        // (`real_builder`), NOT here — the facade's own unit tests build
        // `RaftFacade` directly and must NOT flip a process-wide `record` mode
        // that concurrent apply/store tests depend on. In production both come
        // from the same `QUEEN_RAFT_DEDUP_INDEX`, so they agree; in a facade
        // test the planner runs `txns` while `record` stays `rows` (writes both
        // keyspaces), which the txns reader handles correctly.
        use crate::config::{env_bool, env_positive, env_u64};
        let index_mode = crate::rsm::dedup::IndexMode::from_env();
        let d = BatcherConfig::default();
        BatcherConfig {
            pipeline: env_positive("QUEEN_RAFT_PIPELINE", d.pipeline),
            link_pipeline: env_positive("QUEEN_LINK_PIPELINE", d.link_pipeline),
            batch_max_cmds: env_positive("QUEEN_RAFT_BATCH_MAX_CMDS", d.batch_max_cmds),
            batch_max_bytes: env_positive("QUEEN_RAFT_BATCH_MAX_BYTES", d.batch_max_bytes),
            propose_ms: env_positive("QUEEN_RAFT_PROPOSE_MS", d.propose_ms),
            request_id_window_s: env_positive(
                "QUEEN_RAFT_REQUEST_ID_WINDOW_S",
                d.request_id_window_s,
            ),
            request_expire_every_ms: d.request_expire_every_ms,
            // `0` is this setting's off.
            request_expire_fast_ms: env_u64("QUEEN_RAFT_REQUEST_EXPIRE_FAST_MS").unwrap_or(10),
            command_queue_depth: env_positive(
                "QUEEN_RAFT_COMMAND_QUEUE_DEPTH",
                d.command_queue_depth,
            ),
            plan: PlanConfig {
                entry_max_bytes: env_positive("QUEEN_RAFT_ENTRY_MAX_BYTES", d.plan.entry_max_bytes),
                plan_budget_ms: env_positive("QUEEN_RAFT_PLAN_MAX_MS", d.plan.plan_budget_ms),
                slow_command_ms: env_positive("QUEEN_RAFT_SLOW_COMMAND_MS", d.plan.slow_command_ms),
                index_mode,
                cycle_cluster_version: None,
                deleting: std::sync::Arc::new(crate::rsm::planner::deleting::Deleting::new(
                    env_positive(
                        "QUEEN_QUEUE_DELETE_HOLD_MS",
                        crate::rsm::planner::deleting::HOLD_MS_DEFAULT,
                    ),
                )),
                // The group's own: the facade sets it when it opens the group.
                place: Default::default(),
                step_done_keep_s: env_positive(
                    "QUEEN_RAFT_REQUEST_ID_WINDOW_S",
                    d.request_id_window_s,
                ),
                step_part_max_bytes: env_positive(
                    "QUEEN_CROSS_STEP_PART_MAX_BYTES",
                    d.plan.step_part_max_bytes,
                ),
                owners: Default::default(),
                encryption: crate::encryption::Encryption::from_env(),
            },
            kv_sweep_every_ms: env_positive("QUEEN_RAFT_KV_SWEEP_MS", d.kv_sweep_every_ms),
            kv_sweep_limit: env_positive("QUEEN_RAFT_KV_SWEEP_LIMIT", d.kv_sweep_limit),
            // `0` is honoured here (firing off), unlike the other numeric knobs.
            timer_tick_ms: env_u64("QUEEN_RAFT_TIMER_TICK_MS").unwrap_or(TIMER_TICK_MS_DEFAULT),
            timer_fire: TimerFireConfig::from_env(),
            maintenance_every_ms: env_u64("RETENTION_INTERVAL").unwrap_or(5_000).max(1),
            maintenance: crate::rsm::maintenance::Config {
                row_limit: env_positive("RETENTION_BATCH_SIZE", d.maintenance.row_limit),
                trace_retention_s: env_positive(
                    "QUEEN_RAFT_TRACE_RETENTION_S",
                    d.maintenance.trace_retention_s,
                ),
                partition_cleanup_enabled: env_bool(
                    "QUEEN_PARTITION_CLEANUP_ENABLED",
                    d.maintenance.partition_cleanup_enabled,
                ),
                partition_cleanup_s: crate::rsm::maintenance::cleanup_age_s(
                    env_u64("PARTITION_CLEANUP_SECONDS"),
                    env_u64("PARTITION_CLEANUP_DAYS"),
                ),
                visit_cap: env_positive("QUEEN_RAFT_RETENTION_VISIT", d.maintenance.visit_cap),
                walk: Default::default(),
                visit_total: env_positive(
                    "QUEEN_RAFT_RETENTION_VISIT_TOTAL",
                    d.maintenance.visit_total,
                ),
                walk_queue: Default::default(),
                txn_window_min_s: env_positive(
                    "QUEEN_RAFT_TXN_WINDOW_MIN_S",
                    d.maintenance.txn_window_min_s,
                ),
                partition_walk: true,
                // The facade names its data directory's trace environment.
                traces_dir: None,
                trace_trim_limit: env_positive(
                    "QUEEN_RAFT_TRACE_TRIM_LIMIT",
                    d.maintenance.trace_trim_limit,
                ),
                rows_window: env_bool("QUEEN_RAFT_ROWS_WINDOW", d.maintenance.rows_window),
                // The driver hands over its queue-log reader when it starts.
                qlog: None,
                dlq: crate::rsm::maintenance::DlqCaps::from_env(),
                dlq_walk: Default::default(),
                streams_state_ttl_s: crate::rsm::maintenance::streams_state_ttl_s(),
                streams_walk: Default::default(),
            },
            planner_threads: env_u64("QUEEN_PLANNER_THREADS")
                .or_else(|| env_u64("QUEEN_LANES"))
                .unwrap_or(d.planner_threads)
                .clamp(1, 64),
            monotonic_clock: std::env::var("QUEEN_RAFT_CLOCK")
                .map(|v| !v.trim().eq_ignore_ascii_case("wall"))
                .unwrap_or(d.monotonic_clock),
            retention_scan: Some(crate::rsm::retention_scan::ScanConfig::from_env()),
            // `0` is honoured here (off), as for the timer tick.
            cluster_version_every_ms: env_u64("QUEEN_RAFT_CLUSTER_VERSION_MS").unwrap_or(1_000),
            keep_overlay_verify: env_bool("QUEEN_RAFT_KEEP_OVERLAY_VERIFY", false),
        }
    }
}

// ---------------------------------------------------------------------------
// Commands and replies (the seam the facade feeds, §9.1)
// ---------------------------------------------------------------------------

/// A client command the batcher plans — the phase-1 subset of §9.1. WP-1.7's
/// receiver maps HTTP requests and forwarded frames onto these; the batcher is
/// their only consumer, and the planner has already been written against the
/// per-kind structs (`PushCommand`, `PopCommand`, …).
///
/// A follower forwards these to the leader as postcard (`facade/remote.rs`),
/// across releases in a rolling upgrade: a new variant goes last, and a node
/// sends a new variant or a new shape only once the cluster version admits it
/// (D20, [`crate::rsm::effect::cluster_allows`]).
#[derive(serde::Serialize, serde::Deserialize, Clone, Debug)]
pub enum Command {
    Push(PushCommand),
    PopPinned(PopCommand),
    PopWildcard(PopCommand),
    PopDiscover(PopCommand),
    Ack(AckCommand),
    AckPositional(AckPositionalCommand),
    Nack(NackCommand),
    Renew(RenewCommand),
    DlqHead(DlqHeadCommand),
    /// Phase B: push + ack all-or-nothing in ONE entry.
    Transaction(TxnCommand),
    /// A KV call carrying at least one write (024, WP-2.2).
    Kv(KvCommand),
    /// Timer schedules and cancels (025 `log_timers_apply_v1`, WP-2.3). The
    /// FIRE is not a command: it is the driver's own leader-loop step.
    Timers(TimersCommand),
    /// Deterministic Phase-2 metadata/control effects.
    Effects(EffectsCommand),
    /// One HTTP push that names several partitions: ONE command, ONE request
    /// id, ONE outcome (every item's verdict, in input order), instead of one
    /// command per (queue, partition) group. The lanes plan its groups in
    /// parallel, each in its partition's lane, and the merge logs it as one
    /// command. Not atomic across partitions (neither was a push request):
    /// each group is a plain push. After every older variant so the forward
    /// codec keeps their indices.
    MultiPush(MultiPushCommand),
    /// A change of a tenant's namespace catalog (`crate::namespaces`,
    /// [`crate::rsm::planner::catalog`]): planned alone. Catalogue version 9:
    /// sent only where the cluster reads it. Last in the enum so the forward
    /// codec keeps the indices of every older variant.
    Catalog(crate::rsm::planner::catalog::CatalogCommand),
}

/// A push request's per-(queue, partition) groups as one command
/// ([`Command::MultiPush`]). Each group is a whole [`PushCommand`] (its own
/// derived request id is not recorded: the parent's is).
#[derive(serde::Serialize, serde::Deserialize, Clone, Debug)]
pub struct MultiPushCommand {
    pub request_id: RequestId,
    /// In input order: the outcome's verdicts are these groups' items, group
    /// after group.
    pub pushes: Vec<PushCommand>,
}

impl MultiPushCommand {
    /// Plan every group against one overlay, in order, as ONE command: the
    /// single planner's reference for what the lanes produce in parallel.
    /// The only group's refusal is the command's; one of several answers its
    /// items with a per-item refusal and the others are planned. Whether a
    /// refused group is an answer or to be sent again is its code's to say
    /// ([`crate::rsm::planner::PUSH_AGAIN_CODES`]): the push path sends it
    /// again, alone, and the groups that were written stay written.
    pub(crate) fn plan<R: Reads + ?Sized>(&self, p: &Planner<'_, R>, ov: &mut Overlay) -> Planned {
        let mut effects: Vec<Effect> = Vec::new();
        let mut items: Vec<crate::rsm::entry::PushVerdict> = Vec::new();
        for push in &self.pushes {
            match p.plan_push(ov, push) {
                Ok(Plan::Logged {
                    effects: e,
                    outcome,
                }) => {
                    effects.extend(e);
                    items.extend(push_items(outcome, push.items.len()));
                }
                Ok(Plan::Empty(outcome)) => items.extend(push_items(outcome, push.items.len())),
                Ok(Plan::Refused(refusal)) | Err(refusal) => {
                    if effects.is_empty() && items.is_empty() && self.pushes.len() == 1 {
                        return Err(refusal);
                    }
                    items.extend(refused_items(&refusal, push.items.len()));
                }
            }
        }
        // Version 7 writes the verdicts as runs where that is smaller (D20:
        // once every member reads it), on the gate the lanes' merge asks.
        let runs =
            crate::rsm::effect::cluster_allows(p.cluster_version()?, crate::rsm::effect::VERSION_7);
        let outcome = Outcome::Push(crate::rsm::entry::PushOutcome::planned(items, runs));
        if effects.is_empty() {
            Ok(Plan::Empty(outcome))
        } else {
            Ok(Plan::Logged { effects, outcome })
        }
    }
}

/// A push group's verdicts out of its outcome (a push outcome always carries
/// one per item; anything else is answered as a refusal of each item).
pub(crate) fn push_items(outcome: Outcome, n: usize) -> Vec<crate::rsm::entry::PushVerdict> {
    match outcome {
        Outcome::Push(o) if o.items.len() == n => o.items,
        _ => refused_items(
            &Refusal::retry("internal", "a push planned a non-push outcome"),
            n,
        ),
    }
}

/// `n` per-item refusals carrying `refusal`'s code and message. Whoever reads
/// them tells from the code whether the items are to be sent again
/// ([`crate::rsm::planner::PUSH_AGAIN_CODES`]).
pub(crate) fn refused_items(refusal: &Refusal, n: usize) -> Vec<crate::rsm::entry::PushVerdict> {
    debug_assert_eq!(
        refusal.retryable,
        Refusal::of_push_verdict(&refusal.code, &refusal.message).retryable,
        "PUSH_AGAIN_CODES and the refusal {refusal:?} disagree"
    );
    (0..n)
        .map(|_| crate::rsm::entry::PushVerdict::Refused {
            code: refusal.code.to_string(),
            message: refusal.message.to_string(),
        })
        .collect()
}

impl Command {
    /// Whether this is a consumption command: the consumption engine's
    /// ([`crate::rsm::consume`]) to serve on the leader, never the planner's.
    pub(crate) fn is_consumption(&self) -> bool {
        matches!(
            self,
            Command::PopWildcard(_)
                | Command::PopPinned(_)
                | Command::PopDiscover(_)
                | Command::Ack(_)
                | Command::AckPositional(_)
                | Command::Nack(_)
                | Command::Renew(_)
                | Command::DlqHead(_)
        )
    }

    /// Whether this command must not run a second time once it may have run:
    /// the engine serves it from memory, so no request-id record answers a
    /// retry of it (I6 covers what the batcher logs), and a second run could
    /// answer differently from the first — an ack or a DLQ head would find
    /// the lease its first run released, a positional ack or a nack the
    /// cursor it moved. A pop runs again safely (its first claim's lease
    /// expires and the messages come back), and so does a renew.
    pub(crate) fn runs_once(&self) -> bool {
        matches!(
            self,
            Command::Ack(_) | Command::AckPositional(_) | Command::Nack(_) | Command::DlqHead(_)
        )
    }

    /// Set [`PushCommand::links`] on every push this command carries, read
    /// from its frames: for a command decoded off the wire (a follower's), on
    /// the thread that just decoded them, not on the cycle thread.
    pub(crate) fn learn_links(&mut self) {
        let learn = |p: &mut PushCommand| p.links = Links::of(&p.items);
        match self {
            Command::Push(p) => learn(p),
            Command::MultiPush(m) => m.pushes.iter_mut().for_each(learn),
            Command::Transaction(t) => t.pushes.iter_mut().for_each(learn),
            _ => {}
        }
    }

    /// Whether §11.8 must refuse this command while a node is above the disk
    /// high-water mark. Deletes, acknowledgements and admin cleanup continue.
    pub(crate) fn grows_storage(&self) -> bool {
        use crate::rsm::planner::timers::TimerOp;
        use crate::rsm::planner::KvOp;
        let kv_grows = |ops: &[KvOp]| {
            ops.iter()
                .any(|op| matches!(op, KvOp::Put { .. } | KvOp::Incr { .. }))
        };
        let timers_grow = |ops: &[TimerOp]| ops.iter().any(|op| matches!(op, TimerOp::Schedule(_)));
        // A streams state write grows storage too: a `/streams/v1/cycle` that
        // only writes state (up to 16 MiB a cell) skipped admission and the
        // disk gate (§11.8) when only its pushes counted.
        let effects_grow = |effects: &[Effect]| {
            effects.iter().any(|e| {
                matches!(
                    e,
                    Effect::TraceAppend { .. }
                        | Effect::TraceRecord { .. }
                        | Effect::StreamsStatePut { .. }
                )
            })
        };
        match self {
            Command::Push(_) | Command::MultiPush(_) => true,
            Command::Transaction(c) => {
                !c.pushes.is_empty()
                    || kv_grows(&c.kv)
                    || timers_grow(&c.timers)
                    || effects_grow(&c.extra_effects)
            }
            Command::Kv(c) => kv_grows(&c.ops),
            Command::Timers(c) => timers_grow(&c.ops),
            Command::Effects(c) => effects_grow(&c.effects),
            _ => false,
        }
    }

    /// The request id the receiver minted once (D6), reused across forwarding
    /// retries.
    pub fn request_id(&self) -> RequestId {
        match self {
            Command::Push(c) => c.request_id,
            Command::PopPinned(c) | Command::PopWildcard(c) | Command::PopDiscover(c) => {
                c.request_id
            }
            Command::Ack(c) => c.request_id,
            Command::AckPositional(c) => c.request_id,
            Command::Nack(c) => c.request_id,
            Command::Renew(c) => c.request_id,
            Command::DlqHead(c) => c.request_id,
            Command::Transaction(c) => c.request_id,
            Command::Kv(c) => c.request_id,
            Command::Timers(c) => c.request_id,
            Command::Effects(c) => c.request_id,
            Command::MultiPush(c) => c.request_id,
            Command::Catalog(c) => c.request_id,
        }
    }

    /// The kind, for the O18 per-kind planner metrics and the slow-command log.
    pub fn kind(&self) -> CommandKind {
        match self {
            Command::Push(_) | Command::MultiPush(_) => CommandKind::Push,
            Command::PopPinned(_) => CommandKind::PopPinned,
            Command::PopWildcard(_) => CommandKind::PopWildcard,
            Command::PopDiscover(_) => CommandKind::PopDiscover,
            Command::Ack(_) => CommandKind::Ack,
            Command::AckPositional(_) => CommandKind::AckPositional,
            Command::Nack(_) => CommandKind::Nack,
            Command::Renew(_) => CommandKind::Renew,
            Command::DlqHead(_) => CommandKind::DlqHead,
            Command::Transaction(_) => CommandKind::Transaction,
            Command::Kv(_) => CommandKind::Kv,
            Command::Timers(_) => CommandKind::Timers,
            Command::Effects(_) | Command::Catalog(_) => CommandKind::Effects,
        }
    }

    /// A cheap upper estimate of the bytes this command will add to an entry,
    /// for cutting the drain at `batch_max_bytes` BEFORE planning. The exact
    /// bound is the codec's ([`encode_entry`]); this only decides how many
    /// commands share one cycle.
    pub(crate) fn size_hint(&self) -> usize {
        match self {
            Command::Push(c) => c.items.iter().map(|i| i.frame.len() + 16).sum::<usize>() + 64,
            Command::MultiPush(c) => c
                .pushes
                .iter()
                .map(|p| p.items.iter().map(|i| i.frame.len() + 16).sum::<usize>() + 64)
                .sum::<usize>(),
            Command::Ack(c) => {
                c.targets
                    .iter()
                    .map(|t| t.items.len() * 48 + 64)
                    .sum::<usize>()
                    + 32
            }
            Command::DlqHead(c) => c.snapshot.payload.len() + 128,
            Command::Transaction(c) => {
                c.pushes
                    .iter()
                    .map(|p| p.items.iter().map(|i| i.frame.len() + 16).sum::<usize>() + 64)
                    .sum::<usize>()
                    + c.acks
                        .iter()
                        .map(|t| t.items.len() * 48 + 64)
                        .sum::<usize>()
                    + c.kv.len() * 128
                    + c.timers.iter().map(|t| t.size_hint()).sum::<usize>()
                    + c.extra_effects
                        .iter()
                        .map(|e| e.encoded_len() + 8)
                        .sum::<usize>()
                    + c.positions
                        .iter()
                        .map(|p| p.group.len() + p.metadata.len() + 112)
                        .sum::<usize>()
                    + 64
            }
            Command::Kv(c) => {
                c.ops
                    .iter()
                    .map(|op| match op {
                        crate::rsm::planner::KvOp::Put { value, key, .. } => {
                            value.len() + key.len() + 96
                        }
                        _ => 96,
                    })
                    .sum::<usize>()
                    + 64
            }
            Command::Timers(c) => c.ops.iter().map(|o| o.size_hint()).sum::<usize>() + 64,
            Command::Effects(c) => {
                c.effects.iter().map(|e| e.encoded_len() + 8).sum::<usize>() + 64
            }
            _ => 128,
        }
    }

    /// How many messages this command carries, for the `drain_messages`
    /// histogram (PERF-1): a push's items, an ack's items, a timers call's
    /// ops, one for the rest.
    fn message_count(&self) -> u64 {
        match self {
            Command::Push(c) => c.items.len() as u64,
            Command::MultiPush(c) => c.pushes.iter().map(|p| p.items.len() as u64).sum(),
            Command::Ack(c) => c.targets.iter().map(|t| t.items.len() as u64).sum(),
            Command::Transaction(c) => {
                c.pushes.iter().map(|p| p.items.len() as u64).sum::<u64>()
                    + c.acks.iter().map(|t| t.items.len() as u64).sum::<u64>()
                    + c.extra_effects.len() as u64
                    + c.positions.len() as u64
            }
            Command::Timers(c) => c.ops.len().max(1) as u64,
            Command::Effects(c) => c.effects.len().max(1) as u64,
            _ => 1,
        }
    }

    /// The `(tenant, queue)` for the O18 slow-command log. Renew is
    /// worker-scoped and has no queue.
    fn label(&self) -> (&str, &str) {
        match self {
            Command::Push(c) => (&c.tenant, &c.queue),
            Command::MultiPush(c) => c
                .pushes
                .first()
                .map(|p| (p.tenant.as_str(), p.queue.as_str()))
                .unwrap_or(("", "")),
            Command::PopPinned(c) | Command::PopWildcard(c) | Command::PopDiscover(c) => {
                (&c.tenant, &c.queue)
            }
            Command::Ack(c) => c
                .targets
                .first()
                .map(|t| (t.tenant.as_str(), t.queue.as_str()))
                .unwrap_or(("", "")),
            Command::AckPositional(c) => (&c.tenant, &c.queue),
            Command::Nack(c) => (&c.tenant, &c.queue),
            Command::Renew(_) => ("", ""),
            Command::DlqHead(c) => (&c.tenant, &c.queue),
            Command::Transaction(c) => c
                .pushes
                .first()
                .map(|p| (p.tenant.as_str(), p.queue.as_str()))
                .unwrap_or((c.tenant.as_str(), "")),
            // No queue; never a namespace or a key either — names stay out of
            // shared logs (024 §13.5).
            Command::Kv(c) => (&c.tenant, ""),
            Command::Timers(c) => (&c.tenant, c.ops.first().map_or("", |o| o.queue())),
            Command::Effects(c) => (&c.tenant, ""),
            Command::Catalog(c) => (&c.tenant, ""),
        }
    }

    /// Whether planning this command ends its entry: a move's take raises the
    /// KV version counter for the entries after it (`planner/moving.rs`).
    pub(crate) fn cuts_entry(&self) -> bool {
        matches!(
            self,
            Command::Catalog(c) if matches!(
                c.op,
                crate::rsm::planner::catalog::CatalogOp::Move(
                    crate::rsm::moving::MoveOp::Take { .. }
                )
            )
        )
    }

    /// The guard of [`Command::plan`]: every namespace the command writes is
    /// active here. A move's own commands pass, and so do the steps across
    /// namespaces: a part is judged by this guard at its prepare, and a freeze
    /// waits for the parts open on its namespace, so a finish only writes
    /// into a namespace active here (`planner/cross.rs`).
    pub(crate) fn guard<R: Reads + ?Sized>(
        &self,
        p: &Planner<'_, R>,
        ov: &Overlay,
    ) -> Result<(), Refusal> {
        match self {
            Command::Push(c) => p.guard_queue(ov, &c.tenant, &c.queue, Some(&c.create_cfg)),
            Command::MultiPush(m) => {
                for c in &m.pushes {
                    p.guard_queue(ov, &c.tenant, &c.queue, Some(&c.create_cfg))?;
                }
                Ok(())
            }
            Command::Transaction(t) => p.guard_txn(ov, t),
            Command::Kv(c) => {
                for op in &c.ops {
                    p.guard_kv(ov, &c.tenant, op.ns(), op.first_key())?;
                }
                Ok(())
            }
            Command::Timers(c) => {
                for op in &c.ops {
                    p.guard_queue(ov, &c.tenant, op.queue(), None)?;
                }
                Ok(())
            }
            Command::Effects(c) => p.guard_effects(ov, &c.effects),
            Command::Catalog(_)
            | Command::PopPinned(_)
            | Command::PopWildcard(_)
            | Command::PopDiscover(_)
            | Command::Ack(_)
            | Command::AckPositional(_)
            | Command::Nack(_)
            | Command::Renew(_)
            | Command::DlqHead(_) => Ok(()),
        }
    }

    /// Dispatch to the matching `plan_*`. The planner folds a `Logged` plan's
    /// effects into the overlay before returning, so the next command in the
    /// cycle sees them (§7.2). Consumption is the engine's
    /// ([`crate::rsm::consume`]) and never reaches a planner: one that does is
    /// refused.
    fn plan<R: Reads + ?Sized>(&self, p: &Planner<'_, R>, ov: &mut Overlay) -> Planned {
        // The guard (PLAN_GROUPS_AND_MOVES.md, rule 2): nothing writes a
        // namespace that is not active in this group. One atomic load while
        // nothing moves.
        let active_moves = p.owners().any();
        if active_moves {
            self.guard(p, ov)?;
        }
        // A move's own commands change who owns what, all but its imports:
        // those bring rows as another group sent them.
        let check_backstop = active_moves
            && match self {
                Command::Catalog(c) => match &c.op {
                    crate::rsm::planner::catalog::CatalogOp::Move(op) => {
                        matches!(op, crate::rsm::moving::MoveOp::Import { .. })
                    }
                    _ => true,
                },
                _ => true,
            };
        let saved = check_backstop.then(|| ov.save());
        let res = match self {
            Command::Push(c) => p.plan_push(ov, c),
            Command::PopPinned(_)
            | Command::PopWildcard(_)
            | Command::PopDiscover(_)
            | Command::Ack(_)
            | Command::AckPositional(_)
            | Command::Nack(_)
            | Command::Renew(_)
            | Command::DlqHead(_) => Err(Refusal::retry(
                "internal",
                "consumption commands are served by the engine",
            )),
            Command::Transaction(c) => p.plan_transaction(ov, c),
            Command::Kv(c) => p.plan_kv(ov, c),
            Command::Timers(c) => p.plan_timers(ov, c),
            Command::Effects(c) => p.plan_effects(ov, c),
            Command::MultiPush(c) => c.plan(p, ov),
            Command::Catalog(c) => p.plan_catalog(ov, c),
        };
        if let Some(saved) = saved {
            match &res {
                Ok(Plan::Logged { effects, .. }) => {
                    if let Some(detail) = p.pre_propose_backstop(ov, &saved, effects) {
                        ov.restore(saved);
                        p.owners().note_backstop_hit();
                        tracing::error!(
                            target: "rsm",
                            detail,
                            "pre-propose namespace guard backstop refused a command"
                        );
                        return Err(Refusal::retry(
                            "unavailable",
                            format!("namespace guard backstop: {detail}"),
                        ));
                    }
                    ov.commit(saved);
                }
                _ => ov.restore(saved),
            }
        }
        res
    }
}

/// The answer the batcher returns to a command's receiver (§5.4, §7.5). The
/// receiver renders the wire reply from it; a pop reads its payload bytes from
/// this node's own files once its applied index has reached `at.index` (D7).
#[derive(Clone, Debug)]
pub enum Reply {
    /// Committed and applied on this node. `at` is the commit index it landed
    /// at, or `None` for an answer served from committed state alone (a
    /// request-id hit, I6).
    Done {
        outcome: Outcome,
        at: Option<AppliedAt>,
    },
    /// A whole-command refusal (§5.4, I14): the receiver turns a retryable one
    /// into a 5xx the SDK retries with the same request id, a non-retryable one
    /// into a 4xx it does not.
    Refused(Refusal),
    /// The entry could not commit here (§7.1). Retry against the hinted leader.
    Retry { hint: Option<NodeId> },
}

/// One submission on the batcher's channel: a command and where its answer
/// goes. The receiver awaits `reply`.
/// Fired once by the batcher when the entry carrying a submission's command
/// is proposed: the command's place in the log is fixed, so anything submitted
/// after it lands after it. A submission refused, answered at once, failed or
/// dropped never fires it, and neither does a push with a partition still to be
/// sent again ([`crate::rsm::planner::PUSH_AGAIN_CODES`]): that partition's
/// messages have no place yet. The Kafka facade's pipelined produce uses it to send
/// a connection's next push before this one commits, in order
/// ([`crate::rsm::facade::OrderedPush`]).
#[derive(Clone)]
pub struct ProposedHook(pub std::sync::Arc<dyn Fn() + Send + Sync>);

impl ProposedHook {
    pub fn fire(&self) {
        (self.0)()
    }
}

impl std::fmt::Debug for ProposedHook {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ProposedHook")
    }
}

pub struct Submission {
    pub command: Command,
    pub reply: oneshot::Sender<Reply>,
    /// When the facade FIRST handed this to the channel (PERF-1, O18): the
    /// arrival stamp `arrival_to_proposed` measures from. PERF-J: this is the
    /// TRUE facade arrival and is NEVER restamped — a budget-cut command
    /// re-queued for the next cycle keeps its original value, so
    /// `arrival_to_proposed` measures the whole facade→proposed wait across
    /// every defer cycle. (Rounds 1-3 restamped it on defer, so the histogram
    /// measured only the final re-plan leg and hid the real ~270 ms C1000 wait
    /// — the artifact that invented the nonexistent "per-partition propose
    /// lock". The per-cycle slot wait is measured separately by `enqueued_at`.)
    ///
    /// `None` when the instrumentation is off (`QUEEN_RAFT_METRICS=0`): this is
    /// the highest-frequency timing read (one per COMMAND, at facade ingress),
    /// so it is taken through [`crate::rsm::timing::stamp`] like every other
    /// hot-path clock read — the knob removes the `Instant::now()` itself, not
    /// just the histogram write, so the VM ablation prices the whole lever (the
    /// PERF-1 refutation: a bare `Instant::now()` here left the arrival clock on
    /// even with the knob off). Its only consumer, the `arrivals` collection,
    /// already runs only when metrics are on, so every stamp there is `Some`.
    pub received_at: Option<Instant>,
    /// PERF-J: when this submission was LAST enqueued for a cycle — set at
    /// ingress and RESTAMPED every time a budget-cut command is re-queued. This
    /// is the per-cycle "slot wait" leg the `queue_wait` histogram (PERF-G's
    /// first leg) measures, kept distinct from `received_at` so fixing the
    /// arrival clock does not change what `queue_wait` reports. Follows the same
    /// metrics knob.
    pub enqueued_at: Option<Instant>,
    /// Fired when this command's entry is proposed ([`ProposedHook`]). `None`
    /// for every caller but the facade's ordered push.
    pub proposed: Option<ProposedHook>,
}

impl Submission {
    pub fn new(command: Command) -> (Submission, oneshot::Receiver<Reply>) {
        let (tx, rx) = oneshot::channel();
        let at = crate::rsm::timing::stamp();
        (
            Submission {
                command,
                reply: tx,
                received_at: at,
                enqueued_at: at,
                proposed: None,
            },
            rx,
        )
    }
}

/// The sender the facade feeds (§9.1). Bounded, so back-pressure reaches the
/// receiver rather than growing without bound here (I8).
pub type CommandTx = mpsc::Sender<Submission>;

// ---------------------------------------------------------------------------
// In-flight bookkeeping
// ---------------------------------------------------------------------------

/// A command of an entry: its request id and its place among the entry's
/// commands. Whoever waits on it keeps the place, so answering an entry's
/// waiters takes one step each. Looked up by id, each answer walked the entry:
/// one of 4,096 commands took 48 times as long to answer (2026-12-22, a debug
/// build: 88 ms against 1.8).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct InEntry {
    pub(crate) id: RequestId,
    pub(crate) at: u32,
}

impl InEntry {
    /// The command [`Entry::add_command`] just put in `entry`.
    pub(crate) fn last(entry: &Entry) -> InEntry {
        let at = entry.commands.len() - 1;
        InEntry {
            id: entry.commands[at].request_id,
            at: at as u32,
        }
    }

    /// The command of `entry` with this id, when it has one: a retry that
    /// finds its command in flight. The one place that searches.
    fn find(entry: &Entry, id: RequestId) -> Option<InEntry> {
        let at = entry.commands.iter().position(|c| c.request_id == id)?;
        Some(InEntry { id, at: at as u32 })
    }

    /// Its record in `entry`.
    pub(crate) fn of<'e>(&self, entry: &'e Entry) -> Option<&'e crate::rsm::entry::CommandRecord> {
        let c = entry
            .commands
            .get(self.at as usize)
            .filter(|c| c.request_id == self.id);
        debug_assert!(c.is_some(), "a command moved within its entry");
        c
    }
}

/// A waiter attached to an in-flight entry.
enum Waiter {
    /// Answer from the entry's own command outcome — a logged command, a
    /// same-cycle duplicate of one, or a retry whose id is in this in-flight
    /// entry (§5.4).
    Command {
        cmd: InEntry,
        reply: oneshot::Sender<Reply>,
    },
    /// Answer with this fixed outcome — an empty result whose overlay read
    /// depended on this entry (§7.2), so it is answered only after the entry
    /// applies, and `Retry` if it fails.
    Fixed {
        outcome: Outcome,
        reply: oneshot::Sender<Reply>,
    },
    /// Answer with this refusal, which may rest on this entry: only once the
    /// entry is committed. If it fails, the command is to be judged again.
    Refused {
        refusal: Refusal,
        reply: oneshot::Sender<Reply>,
    },
}

/// One entry the batcher has proposed and is tracking.
struct InFlightEntry {
    /// The batcher's own monotone id, to correlate a `propose` result.
    seq: u64,
    /// The log index this entry occupies. Predicted at propose time from the
    /// replicator's log tip (single leader, no interleaving entries in phase 1)
    /// and confirmed by `AppliedAt` on `Ok`; the drop gate compares it against
    /// the committed `applied_index`.
    index: u64,
    /// The term this driver planned the entry in. The applied index passing
    /// `index` proves the entry applied only when the entry applied there is
    /// of this term ([`Replicator::applied_term_at`]): once this node has lost
    /// the term, the new leader's entry sits at that index.
    term: u64,
    entry: Arc<Entry>,
    waiters: Vec<Waiter>,
    /// `Some` once `propose` resolved `Ok` (applied locally) or the hold was
    /// released after a timeout: the entry has left the pipeline (I3).
    resolved: Option<AppliedAt>,
    /// A `Timeout` kept this entry in flight (I3): its waiters were already
    /// answered `Retry`, and it stays folded into the overlay until it applies.
    timed_out: bool,
    /// Known committed ([`Replicator::committed_watch`]) before it applied
    /// here: it no longer holds a pipeline slot, and the waiters whose answer
    /// needs nothing but the outcome were answered ([`InFlightEntry::answer_committed`]).
    /// It stays in flight (folded into the overlay) until it applies.
    committed: bool,
    /// When `propose` was submitted (PERF-1): the `propose_roundtrip`
    /// histogram measures from here to the moment the result arrives. `None`
    /// when the instrumentation is off (`QUEEN_RAFT_METRICS=0`), so the knob
    /// prices the clock read at propose too, not just the histogram write.
    proposed_at: Option<Instant>,
    /// It turns the operator's switch over the timers, on or off: what the
    /// switch says is not known until this entry applies
    /// ([`RunState::may_fire`]).
    sets_fire: bool,
}

impl InFlightEntry {
    /// Answer every waiter from this entry's committed outcome (`Ok`).
    fn resolve_ok(&mut self, at: AppliedAt) {
        self.resolved = Some(at);
        let waiters = std::mem::take(&mut self.waiters);
        for w in waiters {
            let (tx, msg) = match w {
                Waiter::Command { cmd, reply } => {
                    // The command is in this entry by construction: a waiter
                    // is only ever attached to the entry that carries it.
                    let msg = match cmd.of(&self.entry) {
                        Some(c) => Reply::Done {
                            outcome: c.outcome.clone(),
                            at: Some(at),
                        },
                        None => Reply::Retry { hint: None },
                    };
                    (reply, msg)
                }
                Waiter::Fixed { outcome, reply } => (
                    reply,
                    Reply::Done {
                        outcome,
                        at: Some(at),
                    },
                ),
                Waiter::Refused { refusal, reply } => (reply, Reply::Refused(refusal)),
            };
            let _ = tx.send(msg);
        }
    }

    /// The entry is committed (not yet applied here): answer every waiter
    /// whose reply is its outcome alone — a push, a multi-push, an ack, a
    /// nack, an empty read and a refusal that barriered on this entry — and every
    /// command `at_commit` names (the consumption engine's checkpoints: durable
    /// once committed, and the claims and acks they carry wait on them). A pop
    /// keeps waiting for local apply (its answer reads this node's rows and
    /// payload files), as do KV calls (rendered by apply, at their position),
    /// transactions, renews and dead-letter reads.
    fn answer_committed(&mut self, at: AppliedAt, at_commit: &dyn Fn(&RequestId) -> bool) {
        let waiters = std::mem::take(&mut self.waiters);
        for w in waiters {
            match w {
                Waiter::Command { cmd, reply } => match cmd.of(&self.entry).map(|c| &c.outcome) {
                    Some(o) if answerable_at_commit(o) || at_commit(&cmd.id) => {
                        let _ = reply.send(Reply::Done {
                            outcome: o.clone(),
                            at: Some(at),
                        });
                    }
                    _ => self.waiters.push(Waiter::Command { cmd, reply }),
                },
                Waiter::Fixed { outcome, reply } => {
                    if answerable_at_commit(&outcome) {
                        let _ = reply.send(Reply::Done {
                            outcome,
                            at: Some(at),
                        });
                    } else {
                        self.waiters.push(Waiter::Fixed { outcome, reply });
                    }
                }
                Waiter::Refused { refusal, reply } => {
                    let _ = reply.send(Reply::Refused(refusal));
                }
            }
        }
    }

    /// Fail every waiter (`Retry`), dropping this entry's overlay contribution.
    fn fail(&mut self, hint: Option<NodeId>) {
        for w in self.waiters.drain(..) {
            let (tx, msg) = match w {
                Waiter::Command { reply, .. } | Waiter::Fixed { reply, .. } => {
                    (reply, Reply::Retry { hint })
                }
                // Nothing of it is in a log, so it is refused and not in
                // doubt: what it reserved is let go (`facade/intake.rs`), and
                // it is sent again.
                Waiter::Refused { reply, .. } => (
                    reply,
                    Reply::Refused(Refusal::retry(
                        "unavailable",
                        "the entry this command was judged on is not known to be committed; \
                         send it again",
                    )),
                ),
            };
            let _ = tx.send(msg);
        }
    }
}

// ---------------------------------------------------------------------------
// The blocking planning step
// ---------------------------------------------------------------------------

/// The disposition of one drained command after planning.
pub(crate) enum Slot {
    /// Answer at once: a committed request-id hit or a whole-command refusal.
    Immediate(Reply),
    /// Logged into the new entry, there; answered when it applies.
    Logged(InEntry),
    /// A same-cycle duplicate of an already-logged id: attach a second waiter
    /// to that command of the new entry (the entry carries the id once).
    SameCycle(InEntry),
    /// The id is in an entry still in flight (§5.4): wait on that entry.
    InFlightHit {
        request_id: RequestId,
        outcome: Outcome,
    },
    /// An empty result (§5.4): answered at once if nothing was in flight, else
    /// after the entries it read applied.
    Empty(Outcome),
    /// Refused for the state it read ([`Plan::Refused`]): answered as `Empty`
    /// is.
    Refused(Refusal),
    /// The planning budget (O17) was spent before this command was reached;
    /// return it for the next cycle.
    Deferred(Box<Command>),
}

impl Slot {
    /// Whether the command is a push with a partition its caller sends again
    /// ([`crate::rsm::planner::asks_push_again`]); `entry` is the new entry.
    fn asks_push_again(&self, entry: Option<&Entry>) -> bool {
        let outcome = match self {
            Slot::Logged(cmd) | Slot::SameCycle(cmd) => {
                entry.and_then(|e| cmd.of(e)).map(|c| &c.outcome)
            }
            Slot::InFlightHit { outcome, .. } | Slot::Empty(outcome) => Some(outcome),
            Slot::Immediate(_) | Slot::Refused(_) | Slot::Deferred(_) => None,
        };
        outcome.is_some_and(crate::rsm::planner::asks_push_again)
    }

    /// Does this drained command become a waiter on the entry proposed THIS
    /// cycle — i.e. is its answer gated on that entry committing? Only these get
    /// an `arrival_to_proposed` sample (PERF-1): a `Logged` command and a
    /// `SameCycle` retry both wait on the new entry, and an `Empty` read or a
    /// `Refused` command that barriered on it (its `barrier_seq` is this entry's
    /// `seq`) is answered when it commits. Everything else drained this cycle was
    /// NOT proposed here — an `Immediate` answer, a `Deferred` re-queue, an
    /// `InFlightHit` on an OLDER entry, or an `Empty` or a `Refused` barriered on
    /// an older entry — so it must not be priced against this entry's propose (the
    /// metric counted every drained submission before). The caller has confirmed
    /// an entry was proposed, so neither can reach here with no barrier.
    fn waits_on_new_entry(&self, seq: u64, barrier_seq: Option<u64>) -> bool {
        match self {
            Slot::Logged(_) | Slot::SameCycle(_) => true,
            Slot::Empty(_) | Slot::Refused(_) => barrier_seq == Some(seq),
            Slot::Immediate(_) | Slot::InFlightHit { .. } | Slot::Deferred(_) => false,
        }
    }
}

/// The arrival stamps of exactly the drained commands whose round-trip is the
/// entry proposed this cycle (see [`Slot::waits_on_new_entry`]). `slots` and
/// `arrivals` are in the same (plan) order; a shorter `arrivals` (the knob is
/// off, so it is empty) yields nothing.
fn proposed_arrivals(
    slots: &[Slot],
    arrivals: &[Instant],
    seq: u64,
    barrier_seq: Option<u64>,
) -> Vec<Instant> {
    slots
        .iter()
        .zip(arrivals)
        .filter_map(|(slot, at)| slot.waits_on_new_entry(seq, barrier_seq).then_some(*at))
        .collect()
}

/// What one blocking cycle produced.
pub(crate) struct PlanOutput {
    pub(crate) store_applied: u64,
    /// Shared with the kept overlay (KEEP_OVERLAY), which holds the entries it
    /// has folded until they land.
    pub(crate) entry: Option<Arc<Entry>>,
    pub(crate) slots: Vec<Slot>,
    /// The request-id expiry step (§10.1) was included in `entry`.
    expired: bool,
    /// ...and the committed store held a full step's worth past the cutoff:
    /// more are due now.
    expire_more: bool,
    /// The KV expiry sweep (WP-2.2) ran this cycle — whether or not it found
    /// anything due, so the driver clears its flag either way.
    kv_swept: bool,
    /// ...and hit one of its bounds: more keys can have expired by now.
    kv_sweep_more: bool,
    /// The timer fire step ran this cycle (WP-2.3), whatever it found.
    fired: bool,
    /// ...and hit one of its bounds: more timers are due now.
    fire_more: bool,
    maintained: bool,
    maintenance_more: bool,
    /// The committed cluster version (§12.8, D20) the cycle planned under,
    /// read in its own read transaction: `entry` must not carry a
    /// `kinds_version` above it ([`RunState::finish`]).
    pub(crate) cluster_version: u32,
    /// `Some`: a link cycle's entry ([`link_mode`]), and what the driver notes
    /// once it has handed it to the replicator. `None` for every cycle the
    /// planner plans.
    pub(crate) link: Option<link_mode::LinkPlanned>,
}

/// The leader-loop step that fires due timers (WP-2.3): plan it against the
/// committed view plus the overlay — AFTER the cycle's commands, so a cancel or
/// a reschedule drained in the same cycle wins over the fire — and add its
/// effects to the entry as ONE command with its own minted id, answered by
/// nobody, exactly like the request-id expiry step. The message append and the
/// timer's removal (or its backoff) are therefore one entry: they commit, apply
/// and replay together, which is the whole of exactly-once in effect.
///
/// Returns whether the step hit a bound (more is due now).
fn plan_fire_step<R: Reads + ?Sized>(
    planner: &Planner<'_, R>,
    ov: &mut Overlay,
    entry: &mut Entry,
    cfg: &TimerFireConfig,
) -> bool {
    match planner.plan_timer_fire(ov, cfg) {
        Ok((effects, report)) => {
            if !effects.is_empty() {
                let id = crate::util::uuidv7_bytes();
                if let Err(e) = entry.add_command(id, Outcome::Empty, effects) {
                    // Unreachable (the effects are non-empty); the timers stay
                    // due and the next tick plans them again.
                    tracing::error!(target: "rsm", error = ?e, "timer fire step did not fit the entry");
                    return false;
                }
                tracing::debug!(
                    target: "rsm",
                    fired = report.fired,
                    duplicates = report.duplicates,
                    backed_off = report.backed_off,
                    dead_lettered = report.dead_lettered,
                    read = report.read,
                    more = report.more,
                    "timer fire step",
                );
            }
            report.more
        }
        Err(r) => {
            // The candidate read failed before anything was folded (I14):
            // nothing fires this cycle; the next tick retries.
            tracing::warn!(
                target: "rsm",
                code = %r.code,
                message = %r.message,
                "timer fire step refused; retried on the next tick",
            );
            false
        }
    }
}

/// KEEP_OVERLAY: drop the kept state every this many cycles and rebuild it —
/// a bound on how long any drift nothing detected could live (a few seconds
/// at full load; one rebuild each time, the cost every cycle paid before).
pub(crate) const KEEP_RESET_EVERY: u64 = 1 << 14;
/// The most verify mismatches [`KeepStats`] remembers.
const KEEP_MISMATCH_KEEP: usize = 16;

/// How one cycle treats the state the planner thread keeps (KEEP_OVERLAY).
#[derive(Clone, Copy, Debug)]
pub(crate) struct KeepCfg {
    /// The driver's epoch. It moves whenever the in-flight list stops being
    /// "the entries this thread planned, minus the ones that landed" — a lost
    /// leadership drains it, an entry that was planned but never proposed, a
    /// cycle that failed — and a state kept under another epoch is dropped.
    pub(crate) epoch: u64,
    /// [`BatcherConfig::keep_overlay_verify`]: compare with a rebuild every
    /// cycle; plan from the rebuild when they differ.
    pub(crate) verify: bool,
    /// Drop the kept state every this many cycles (`0` = never).
    pub(crate) reset_every: u64,
}

impl KeepCfg {
    /// Nothing is kept: every cycle builds its overlay from the entries in
    /// flight. What the tests hold the kept overlay to.
    #[cfg(test)]
    pub(crate) fn rebuild_every_cycle() -> KeepCfg {
        KeepCfg {
            epoch: 0,
            verify: false,
            reset_every: 1,
        }
    }
}

/// What the kept path did, for the tests and the metrics.
#[derive(Clone, Debug, Default)]
pub(crate) struct KeepStats {
    /// Cycles that advanced a kept overlay.
    pub(crate) kept: u64,
    /// Cycles that built the overlay from scratch with nothing kept (the first
    /// cycle, a new epoch, a periodic reset).
    pub(crate) rebuilt: u64,
    /// Kept overlays that could not be advanced (rebuilt that cycle).
    pub(crate) fallbacks: u64,
    /// Cycles whose own folds did not match their entry: not kept.
    pub(crate) poisoned: u64,
    /// Verify mismatches, the first [`KEEP_MISMATCH_KEEP`].
    pub(crate) mismatches: Vec<String>,
}

impl KeepStats {
    fn mismatch(&mut self, what: String) {
        tracing::error!(target: "rsm", what, "KEEP_OVERLAY verify: the kept state differs from a rebuild");
        crate::rsm::timing::metrics()
            .keep_mismatch
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        if self.mismatches.len() < KEEP_MISMATCH_KEEP {
            self.mismatches.push(what);
        }
    }
}

/// What the `queen-planner` thread keeps between cycles (KEEP_OVERLAY): the
/// overlay with the in-flight entries it folded. Owned by that one thread, so
/// it takes no lock.
#[derive(Default)]
pub(crate) struct PlannerState {
    overlay: Option<KeptOverlay>,
    epoch: u64,
    cycles: u64,
    pub(crate) stats: KeepStats,
    /// The footprint scheduler's planning threads, made on the first cycle
    /// that plans on more than one.
    sched: Option<Box<scheduler::Sched>>,
    /// How the scheduler planned the cycles so far, for the tests.
    pub(crate) planned: PlannedCounts,
    /// Where each partition's in-flight state lives, by its name
    /// ([`crate::rsm::planner::homes`]): made on the first cycle that plans on
    /// more than one thread, and kept for the life of the process (a pid's
    /// shard never changes).
    homes: Option<Arc<crate::rsm::planner::homes::Homes>>,
}

/// Cycles by how the footprint scheduler planned them
/// ([`scheduler::Mode`]).
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct PlannedCounts {
    pub(crate) parallel: u64,
    pub(crate) serial: u64,
    pub(crate) fallback: u64,
}

/// O18: one command's planning time, its kind's counter and the slow log.
fn record_command(cmd: &Command, dur: Duration, slow_ms: u64, batch_len: u64) {
    let kind = cmd.kind();
    let slow = slow_ms > 0 && dur.as_millis() as u64 >= slow_ms;
    let tm = crate::rsm::timing::metrics();
    tm.kinds.record(kind, dur, slow);
    if slow {
        tm.slow_commands
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let (tenant, queue) = cmd.label();
        tracing::warn!(
            target: "rsm",
            kind = kind.name(),
            tenant,
            queue,
            duration_ms = dur.as_millis() as u64,
            batch = batch_len,
            "O18 slow command",
        );
    }
}

/// Plan one cycle inside ONE store read transaction (I15: on the planner
/// thread). `folded` are the in-flight entries, in index order, with the index
/// each occupies; `batch` are the drained commands, in order; `state` is what
/// the planner thread keeps between cycles (KEEP_OVERLAY). With `threads` > 1
/// the commands are planned by the footprint scheduler ([`scheduler`]): in
/// groups, on that many threads, into the same one entry.
// The cycle inputs are the scalars/handles the driver has already gathered;
// bundling them into a struct buys nothing at the single call site.
#[allow(clippy::too_many_arguments)]
pub(crate) fn plan_cycle_blocking<S: Store + 'static>(
    store: &Arc<S>,
    front: &Arc<DedupFront>,
    state: &mut PlannerState,
    keep: KeepCfg,
    threads: usize,
    reader: Option<QLogReader>,
    folded: Vec<(u64, Arc<Entry>)>,
    batch: Vec<Command>,
    cfg: PlanConfig,
    wall_us: i64,
    expire_window_us: Option<i64>,
    kv_sweep_limit: Option<usize>,
    fire: Option<TimerFireConfig>,
    maintenance: Option<crate::rsm::maintenance::Config>,
    scan: Option<Arc<crate::rsm::retention_scan::ScanShared>>,
) -> crate::rsm::store::Result<PlanOutput> {
    // KEEP_OVERLAY: a state kept under another epoch is gone, and every
    // `reset_every` cycles it is rebuilt whatever it says.
    if state.epoch != keep.epoch {
        state.overlay = None;
        state.epoch = keep.epoch;
    }
    state.cycles += 1;
    let cycle_no = state.cycles;
    if keep.reset_every > 0 && cycle_no.is_multiple_of(keep.reset_every) {
        state.overlay = None;
    }
    // Taken OUT for the cycle: only a cycle that reaches its end puts it
    // back, so an error part-way (a store read refused, a panic) leaves
    // nothing half-advanced for the next one — it rebuilds.
    let prior = state.overlay.take();
    // With planning threads, a partition's in-flight state lives in the shard
    // of its name, which one thread owns. An overlay kept by a cycle that
    // planned the other way is laid out the other way: it is rebuilt.
    let homes = (threads > 1).then(|| {
        state
            .homes
            .get_or_insert_with(crate::rsm::planner::homes::Homes::new)
            .clone()
    });
    let prior = prior.filter(|k| k.overlay().homes().is_some() == homes.is_some());
    // The footprint scheduler's planning threads, taken out for the cycle too:
    // the landing below and the commands' groups run on them.
    let sched: Option<Box<scheduler::Sched>> = if threads > 1 {
        Some(
            state
                .sched
                .take()
                .filter(|s| s.threads() == threads)
                .unwrap_or_else(|| Box::new(scheduler::Sched::new(threads))),
        )
    } else {
        None
    };

    let out = store.read(|r| {
        let store_applied = r.applied_index()?;
        let base_pid = r.next_pid()?;
        let base_kv = r.kv_version_next()?;
        let cluster_version = r.cluster_version()?;

        // The overlay (§7.2): every in-flight entry the committed read does not
        // yet reflect, folded. The kept one is advanced past the entries that
        // landed (KEEP_OVERLAY); with none kept, or one that could not be
        // advanced, it is built from the in-flight list. Either way
        // its `Overlay::plan_now` lifts the stamp above every folded `now_us`
        // and `created_at`, so the effects a folded append carries stay
        // monotone (I5).
        let tm = crate::rsm::timing::metrics();
        let metrics_on = crate::rsm::timing::enabled();
        let bump = |c: &std::sync::atomic::AtomicU64| {
            if metrics_on {
                c.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
        };
        // A landing takes the partition state of the landed entries out of
        // the overlay. With planning threads each home does its own shards,
        // as the first thing it does this cycle (`scheduler::land_later`): the
        // thread that owns the rows touches them, and nothing reads that state
        // before. A verified cycle compares the overlay at once, so it lands
        // here.
        let mut landing: Option<scheduler::PendingLanding> = None;
        let verify = keep.verify;
        let advanced = prior.map(|k| match sched.as_deref() {
            Some(_) if !verify => k.advance_with(
                &folded,
                store_applied,
                base_pid,
                base_kv,
                &mut |_ov, gone| {
                    landing = Some(scheduler::land_later(gone));
                    Ok(())
                },
            ),
            Some(_) => k.advance_with(
                &folded,
                store_applied,
                base_pid,
                base_kv,
                &mut |ov, gone| scheduler::land(ov, gone),
            ),
            None => k.advance(&folded, store_applied, base_pid, base_kv),
        });
        if !matches!(advanced, Some(Ok(_))) {
            // The kept overlay is gone (rebuilt below): its shards with it.
            landing = None;
        }
        let mut kept = match advanced {
            Some(Ok(k)) => {
                state.stats.kept += 1;
                bump(&tm.keep_advanced);
                k
            }
            Some(Err(why)) => {
                state.stats.fallbacks += 1;
                bump(&tm.keep_fallback);
                tracing::debug!(target: "rsm", why, "KEEP_OVERLAY: the kept overlay is rebuilt");
                KeptOverlay::rebuild_homed(homes.clone(), &folded, store_applied, base_pid, base_kv)
            }
            None => {
                state.stats.rebuilt += 1;
                bump(&tm.keep_rebuilt);
                KeptOverlay::rebuild_homed(homes.clone(), &folded, store_applied, base_pid, base_kv)
            }
        };
        if verify {
            let reference = KeptOverlay::rebuild_homed(
                homes.clone(),
                &folded,
                store_applied,
                base_pid,
                base_kv,
            );
            if let Some(what) = kept.diff(&reference) {
                state
                    .stats
                    .mismatch(format!("cycle {cycle_no}: overlay: {what}"));
                kept = reference;
            }
        }

        let committed = Committed::new(r);

        // The cycle's own folds carry its tag; each step below checks it folded
        // exactly the effects it added to the entry, so the kept overlay is the
        // fold of the entry and nothing else (`poisoned` otherwise: not kept).
        let cycle_tag = kept.begin_cycle();
        let mut poisoned = false;
        let now_us = kept
            .overlay()
            .plan_now(&committed, wall_us)
            // A store error under the clock read: fail the whole cycle
            // retryably (I14).
            .map_err(|_| crate::rsm::store::StoreError::Io("clock read".into()))?;
        kept.overlay_mut().mark_cycle_start();
        let cycle_folds0 = kept.overlay().folds();
        // D20: every gate of the cycle answers from the version the entry is
        // checked against below.
        let cfg = PlanConfig {
            cycle_cluster_version: Some(cluster_version),
            ..cfg.clone()
        };
        let mut planner = Planner::new(committed, now_us, cfg.clone(), front, reader.clone());
        planner.set_base_pid(base_pid);

        let mut entry = Entry::with_capacity(
            now_us,
            kept.overlay().cycle_pid_base(),
            kept.overlay().cycle_kv_base(),
            batch.len(),
        );
        let start = Instant::now();
        let loop_cpu0 = crate::rsm::timing::thread_cpu_ns();
        let budget = Duration::from_millis(cfg.plan_budget_ms);
        let cx = scheduler::Cx {
            now_us,
            cfg: &cfg,
            reader: &reader,
            started: start,
            budget,
            base_pid,
        };
        let slots = if let Some(sched) = sched.as_deref() {
            let landed_late = |why: &'static str| {
                crate::rsm::store::StoreError::Io(format!("kept overlay landing: {why}"))
            };
            let (slots, mode) = scheduler::plan_commands(
                sched,
                store,
                front,
                &planner,
                r,
                &mut kept,
                &mut entry,
                batch,
                &cx,
                &mut poisoned,
                &mut landing,
            )
            .map_err(landed_late)?;
            if let Some(p) = landing.take() {
                p.here(kept.overlay_mut()).map_err(landed_late)?;
            }
            match mode {
                scheduler::Mode::Parallel => state.planned.parallel += 1,
                scheduler::Mode::Serial => state.planned.serial += 1,
                scheduler::Mode::Fallback => state.planned.fallback += 1,
            }
            slots
        } else {
            scheduler::plan_on_one_thread(&planner, kept.overlay_mut(), &mut entry, batch, &cx)
        };
        if crate::rsm::timing::enabled() {
            let tm = crate::rsm::timing::metrics();
            tm.plan.record_dur(start.elapsed());
            tm.plan_cpu
                .record(crate::rsm::timing::thread_cpu_ns().saturating_sub(loop_cpu0));
            tm.plan_deferred.record(
                slots
                    .iter()
                    .filter(|s| matches!(s, Slot::Deferred(_)))
                    .count() as u64,
            );
        }
        let ov = kept.overlay_mut();

        // WP-2.3 timer fire: after the commands (a cancel or a reschedule
        // drained this cycle wins), before the KV sweep and the expiry step.
        // The two leader steps touch disjoint state (timers and the messages
        // they push; KV rows), so their relative order is immaterial.
        let t_tail = Instant::now();
        let fired = fire.is_some();
        let (folds0, effects0) = (ov.folds(), entry.effects.len());
        let fire_more = match fire.as_ref() {
            Some(fcfg) => plan_fire_step(&planner, ov, &mut entry, fcfg),
            None => false,
        };
        poisoned |= ov.folds() - folds0 != (entry.effects.len() - effects0) as u64;

        // WP-2.7/2.8: bounded leader-only retention, trace expiry and
        // crash-resumable admin garbage. It is a normal command in this entry,
        // so every watermark/delete has the same commit and replay guarantees
        // as a client write.
        let maintained = maintenance.is_some();
        let mut maintenance_more = false;
        if let Some(mcfg) = maintenance.as_ref() {
            let mut planned = crate::rsm::maintenance::plan(r, now_us, mcfg)?;
            maintenance_more = planned.more;
            // It read committed state: a queue whose reading of history is
            // changed by an entry in flight is left for a later tick.
            let as_of_us = r.last_now_us()?;
            let mut known = Default::default();
            let mut kept = Vec::with_capacity(planned.effects.len());
            for e in planned.effects {
                let holds = match &e {
                    Effect::Watermark { pid, .. } => {
                        crate::rsm::retention_scan::still_holds(r, ov, as_of_us, *pid, &mut known)?
                    }
                    _ => true,
                };
                if holds {
                    kept.push(e);
                }
            }
            planned.effects = kept;
            // Retention judges a partition dead from committed state alone. One
            // a push wrote this cycle or in an entry still in flight is not
            // dead: deleting it would drop the message that push was answered
            // for. A later tick judges it again. The same for a streams state
            // cell past its TTL whose partition is being written.
            planned.effects.retain(|e| match e {
                Effect::PartitionDelete { pid } | Effect::StreamsStateDelete { pid, .. } => {
                    !ov.touches_partition(*pid)
                }
                _ => true,
            });
            // Nothing of a namespace that is not active here: it moves
            // (PLAN_GROUPS_AND_MOVES.md, the guard).
            if planner.owners().any() {
                planned
                    .effects
                    .retain(|e| planner.guard_effects(ov, std::slice::from_ref(e)).is_ok());
            }
            if !planned.effects.is_empty() {
                let id = crate::util::uuidv7_bytes();
                if entry
                    .add_command(id, Outcome::Empty, planned.effects.clone())
                    .is_ok()
                {
                    ov.apply_effects(&planned.effects);
                }
            }
        }

        // Background retention ([`crate::rsm::retention_scan`]): what the scanner
        // proposed, judged again against committed state and everything in
        // flight — its snapshot may be old — and logged like the walk's own.
        if let Some(scan) = scan.as_ref() {
            let taken = scan.take(crate::rsm::retention_scan::TAKE_PER_CYCLE);
            let proposals = crate::rsm::retention_scan::still_good(r, ov, scan, taken)?;
            if !proposals.is_empty() {
                let (mut effects, _dropped) =
                    crate::rsm::retention_scan::judge(r, ov, now_us, scan, &proposals)?;
                // Nothing of a namespace that is not active here, as for the
                // walk's own above: a frozen or arriving namespace's
                // watermark would stop this group at apply's backstop.
                if planner.owners().any() {
                    effects.retain(|e| planner.guard_effects(ov, std::slice::from_ref(e)).is_ok());
                }
                if !effects.is_empty() {
                    let id = crate::util::uuidv7_bytes();
                    if entry
                        .add_command(id, Outcome::Empty, effects.clone())
                        .is_ok()
                    {
                        ov.apply_effects(&effects);
                    }
                }
            }
        }

        // WP-2.2 KV expiry sweep (026's `kv_expire_step_v1` as a leader loop):
        // one bounded step, planned AFTER this cycle's commands so it sees
        // their writes in the overlay (a key a command just rewrote is not
        // swept), and one command with its own minted id, answered by nobody.
        // A store refusal skips the step until the next tick.
        let mut kv_swept = false;
        let mut kv_sweep_more = false;
        if let Some(limit) = kv_sweep_limit {
            kv_swept = true;
            if let Ok((effects, more)) = planner.plan_kv_sweep(ov, limit) {
                kv_sweep_more = more;
                if !effects.is_empty() {
                    let id = crate::util::uuidv7_bytes();
                    if entry
                        .add_command(id, Outcome::Empty, effects.clone())
                        .is_ok()
                    {
                        ov.apply_effects(&effects);
                    }
                }
            }
        }

        // §10.1 request-id expiry: a leader-loop step is one command with its
        // own minted id (see `Entry::validate`), answered by nobody. Its one
        // effect is folded too — the fold reads nothing from it; it only keeps
        // the count of folded effects equal to the entry's.
        let mut expired = false;
        let mut expire_more = false;
        if let Some(window_us) = expire_window_us {
            let cutoff = now_us.saturating_sub(window_us);
            let id = crate::util::uuidv7_bytes();
            let effects = vec![Effect::RequestIdsExpire { cutoff_us: cutoff }];
            if entry
                .add_command(id, Outcome::Empty, effects.clone())
                .is_ok()
            {
                ov.apply_effects(&effects);
                expired = true;
                // One step retires at most REQUEST_EXPIRE_LIMIT outcomes. When
                // the committed store holds that many past the cutoff, the next
                // step runs in the next cycle, not at the next tick: one step
                // per 10 s tick (~410 outcomes/s) never caught up with ~5,900
                // commands/s, and the table grew without bound (measured
                // 2026-09-23). Only the leader's cadence changes; what a step
                // retires does not (I2). Steps still in flight are not seen
                // here, so up to a pipeline's worth may find nothing.
                let limit = crate::rsm::apply::REQUEST_EXPIRE_LIMIT;
                let mut past = 0usize;
                r.scan_request_expiry(limit, &mut |at, _| {
                    if at >= cutoff {
                        return false;
                    }
                    past += 1;
                    true
                })?;
                expire_more = past >= limit;
            }
        }
        scheduler::note_tail(t_tail);
        // The cycle as a whole: its overlay holds the fold of its entry, and
        // nothing else (the per-step checks above make this the sum of them).
        poisoned |= ov.folds() - cycle_folds0 != entry.effects.len() as u64;
        drop(planner);

        let entry = if entry.commands.is_empty() {
            None
        } else {
            entry.fit();
            Some(Arc::new(entry))
        };

        // KEEP_OVERLAY: keep the overlay — now carrying this cycle's entry as in
        // flight — for the next cycle. An overlay that folded anything its
        // entry does not carry, or whose build met a request id twice, is
        // dropped: the next cycle rebuilds.
        let mut keep_it = !poisoned && kept.exact();
        if keep_it {
            if let Some(e) = &entry {
                keep_it = kept.push_entry(e.clone(), cycle_tag).is_ok();
            }
        }
        if keep_it {
            state.overlay = Some(kept);
        } else {
            state.stats.poisoned += 1;
            bump(&tm.keep_poisoned);
        }
        Ok(PlanOutput {
            store_applied,
            entry,
            slots,
            expired,
            expire_more,
            kv_swept,
            kv_sweep_more,
            fired,
            fire_more,
            maintained,
            maintenance_more,
            cluster_version,
            link: None,
        })
    });
    state.sched = sched;
    out
}

// ---------------------------------------------------------------------------
// The batcher
// ---------------------------------------------------------------------------

/// A membership change's request to the driver
/// (`rsm::replicator::raft::admin::change_on_leader`). openraft appends the
/// change's config entries itself while this node leads, and every entry in
/// flight was proposed at a PREDICTED index that those entries would shift —
/// the overlay fold, the drop gate and the applied-index wake all trust it, and
/// so does the check openraft makes of each entry's place: an entry of
/// openraft's own at an index the driver predicted would pass for the driver's
/// (`rsm::replicator::raft::Submitter`). So the driver stops planning, answers
/// `drained` once nothing of its own can reach the log any more, and plans
/// again from the log's end once `resume` resolves (or is dropped), not before:
/// also when this node loses its leadership meanwhile and leads again.
pub struct QuiesceReq {
    pub drained: oneshot::Sender<()>,
    pub resume: oneshot::Receiver<()>,
}

/// Resumes the driver when dropped ([`quiesce_hook`]).
pub struct QuiesceGuard {
    _resume: oneshot::Sender<()>,
}

/// The hook a membership change pauses the driver behind `tx` with: it
/// resolves once nothing is in flight, to a guard that resumes the driver when
/// dropped; `None` when the driver is gone. The replicator has it from its open
/// on, before there is a driver: a request waits in the channel for the one that
/// will read it.
pub fn quiesce_hook(
    tx: mpsc::UnboundedSender<QuiesceReq>,
) -> crate::rsm::replicator::raft::QuiesceHook {
    Arc::new(move || {
        let tx = tx.clone();
        Box::pin(async move {
            let (drained, drained_rx) = oneshot::channel();
            let (resume_tx, resume) = oneshot::channel();
            tx.send(QuiesceReq { drained, resume }).ok()?;
            drained_rx.await.ok()?;
            Some(Box::new(QuiesceGuard { _resume: resume_tx }) as Box<dyn Send>)
        })
    })
}

/// A driver pausing for a [`QuiesceReq`].
struct Quiescing {
    /// Until the change is told that the driver has stopped.
    drained: Option<oneshot::Sender<()>>,
    /// Where the log ends behind everything this driver proposed, asked once
    /// nothing is in flight ([`RunState::check_quiesced`]).
    behind: Option<oneshot::Receiver<AppliedAt>>,
    resume: oneshot::Receiver<()>,
}

/// A pipeline about to start ([`RunState::check_start`]).
enum Start {
    /// The replicator was asked where its log ends ([`Replicator::log_end`]).
    Asked(oneshot::Receiver<AppliedAt>),
    /// It ends here: the pipeline starts once this has applied.
    At(AppliedAt),
}

/// The leader-side cycle driver. Build one with [`Batcher::new`] and start it
/// with [`Batcher::spawn`], which returns the channel the facade feeds and a
/// join handle for the driver task.
pub struct Batcher<S: Store, R: Replicator> {
    store: Arc<S>,
    repl: Arc<R>,
    cfg: BatcherConfig,
    /// The persistent dedup front (PERF-B), shared with the blocking planner
    /// each cycle. One per broker; reset on leadership regain.
    front: Arc<DedupFront>,
    /// This node's queue-log reader ([`Batcher::with_reader`]): the planner's,
    /// retention's and the queue logs' reclaim pass. `None` in a driver test
    /// without queue logs.
    reader: Option<QLogReader>,
    /// Membership changes pausing the driver ([`QuiesceReq`]).
    quiesce_rx: Option<mpsc::UnboundedReceiver<QuiesceReq>>,
    /// The facade's consumption engine ([`crate::rsm::consume`]): told when
    /// this driver starts and stops planning as leader, and when a
    /// transaction's entry lands; it serves any consumption command that
    /// still reaches this driver. `None`: no engine (driver tests).
    engine: Option<Arc<crate::rsm::consume::Engine>>,
    /// The cluster link's submissions ([`link_mode`]), when the node has a
    /// link.
    link_rx: Option<mpsc::Receiver<LinkSubmission>>,
    /// What makes this cluster a standby at its first leadership.
    link_boot: Option<LinkBoot>,
}

/// `QUEEN_RAFT_ANSWER_AT_COMMIT` (default on): free pipeline slots and answer
/// pushes and acks when their entry commits, not when it applies here
/// ([`Replicator::committed_watch`]).
static ANSWER_AT_COMMIT: std::sync::LazyLock<bool> =
    std::sync::LazyLock::new(|| crate::config::env_bool("QUEEN_RAFT_ANSWER_AT_COMMIT", true));

/// `QUEEN_RAFT_COMMIT_LAG_MAX` (default 64): how many entries past the pipeline
/// may be committed and not yet applied here before planning waits for apply.
/// Each is folded into every planning overlay until it applies, and holds its
/// entry in RAM.
static COMMIT_LAG_MAX: std::sync::LazyLock<usize> = std::sync::LazyLock::new(|| {
    crate::config::env_usize("QUEEN_RAFT_COMMIT_LAG_MAX").unwrap_or(64)
});

/// A cycle handed to the planner thread and not finished yet: everything
/// the second half needs ([`RunState::finish`]).
struct Launched {
    rx: tokio::sync::oneshot::Receiver<crate::rsm::store::Result<PlanOutput>>,
    replies: Vec<oneshot::Sender<Reply>>,
    /// Each drained submission's [`ProposedHook`], by batch position.
    hooks: Vec<Option<ProposedHook>>,
    received: Vec<Option<Instant>>,
    arrivals: Vec<Instant>,
    /// The request id of each drained transaction, by batch position (the
    /// engine releases the reservation of one this cycle does not log).
    txn_ids: Vec<Option<RequestId>>,
    epoch0: u64,
    hold0: bool,
    expire: bool,
    kv_sweep: bool,
    fire: bool,
    /// One of its commands turns the operator's switch over the timers
    /// ([`InFlightEntry::sets_fire`]).
    sets_fire: bool,
    maintenance: bool,
    scanned: bool,
    trace: bool,
    tr: (usize, usize, usize, u64, usize),
    timing_on: bool,
    drain_started: Option<Instant>,
}

/// Whether a reply is its outcome alone, rendered with no read of this
/// node's state: an ack, or a push none of whose items is a duplicate. A
/// duplicate's answer carries the ORIGINAL message id, read from the original
/// frame in this node's queue log, which a commit reached by the followers'
/// acks may precede here; a pop reads rows and payloads. Those wait for apply.
fn answerable_at_commit(o: &Outcome) -> bool {
    match o {
        Outcome::Ack(_) => true,
        Outcome::Push(p) => !p
            .items
            .iter()
            .any(|v| matches!(v, crate::rsm::entry::PushVerdict::Duplicate { .. })),
        _ => false,
    }
}

/// Resolves when the watch changes; never when there is none (a disabled
/// `select!` arm must still type-check).
async fn watch_changed(rx: &mut Option<watch::Receiver<(u64, u64)>>) {
    match rx.as_mut() {
        Some(rx) => {
            if rx.changed().await.is_err() {
                std::future::pending::<()>().await
            }
        }
        None => std::future::pending::<()>().await,
    }
}

impl<S: Store + 'static, R: Replicator> Batcher<S, R> {
    pub fn new(store: Arc<S>, repl: Arc<R>, cfg: BatcherConfig) -> Batcher<S, R> {
        let front = Arc::new(DedupFront::from_env());
        DedupFront::spawn_sweeper(&front);
        Batcher {
            store,
            repl,
            cfg,
            front,
            reader: None,
            quiesce_rx: None,
            engine: None,
            link_rx: None,
            link_boot: None,
        }
    }

    /// Let membership changes pause this driver around openraft's own config
    /// entries ([`QuiesceReq`]).
    pub fn with_quiesce(mut self, rx: mpsc::UnboundedReceiver<QuiesceReq>) -> Batcher<S, R> {
        self.quiesce_rx = Some(rx);
        self
    }

    /// Hand the driver a cluster link's submissions, and what makes this
    /// cluster a standby at its first leadership, if anything
    /// ([`link_mode`]). A driver without the channel still honours a standby
    /// role in committed state: it refuses every command.
    pub fn with_link(
        mut self,
        rx: mpsc::Receiver<LinkSubmission>,
        boot: Option<LinkBoot>,
    ) -> Batcher<S, R> {
        self.link_rx = Some(rx);
        self.link_boot = boot;
        self
    }

    /// Hand the driver the facade's consumption engine (see [`Batcher::engine`]).
    /// Use `front` as this batcher's dedup front: the facade's, which apply
    /// also feeds (warm followers, 2026-12-18). The one `new` made goes, with
    /// its sweeper.
    pub fn with_front(mut self, front: Arc<DedupFront>) -> Batcher<S, R> {
        self.front = front;
        self
    }

    pub fn with_engine(mut self, engine: Arc<crate::rsm::consume::Engine>) -> Batcher<S, R> {
        self.engine = Some(engine);
        self
    }

    /// Hand the batcher this node's queue-log reader.
    pub fn with_reader(mut self, reader: QLogReader) -> Batcher<S, R> {
        self.reader = Some(reader);
        self
    }

    /// Start the driver on the current runtime. Returns the command sender and
    /// the task handle; dropping every sender drains the driver and exits it.
    pub fn spawn(self) -> (CommandTx, tokio::task::JoinHandle<()>) {
        let (cmd_tx, cmd_rx) = mpsc::channel(self.cfg.command_queue_depth);
        // Leading already (a single node, a restart that won its election
        // before this driver starts): the engine serves this term from now on,
        // not from the driver's first poll — a command sent the moment the
        // facade opened would be answered `Retry` in between.
        let role = *self.repl.watch_role().borrow();
        // The cluster's place in a link, read with the role: a standby's
        // engine is never told it leads ([`link_mode`]).
        let link0 = match role {
            Role::Leader { term } => Some((
                term,
                link_mode::read_mode(&*self.store, self.link_boot.as_ref()),
            )),
            _ => None,
        };
        let told = match (role, &self.engine, &link0) {
            (Role::Leader { term }, Some(e), Some((_, link_mode::LinkMode::Primary { .. }))) => {
                e.on_leader(term, self.repl.metrics().last_log_index);
                Some(term)
            }
            _ => None,
        };
        // W1: the driver is core. It is a task on the caller's runtime, not a
        // named thread, so the `core` wrapper (not the thread name) is what
        // makes a panic in it abort instead of silently wedging every write.
        let handle = tokio::spawn(crate::obs::panic_policy::core(
            self.run(cmd_rx, told, link0),
        ));
        (cmd_tx, handle)
    }

    /// The driver. `told`: the term the engine was told it leads at spawn.
    /// `link0`: the link state read at spawn, with the term it was read in.
    async fn run(
        self,
        cmd_rx: mpsc::Receiver<Submission>,
        told: Option<u64>,
        link0: Option<(u64, link_mode::LinkMode)>,
    ) {
        let (result_tx, result_rx) = mpsc::unbounded_channel();
        let mut expire =
            tokio::time::interval(Duration::from_millis(self.cfg.request_expire_every_ms));
        expire.set_missed_tick_behavior(MissedTickBehavior::Delay);
        // The first tick fires immediately; swallow it so the driver does not
        // propose an expiry step before it has done any work.
        expire.tick().await;
        // The look between two ticks ([`BatcherConfig::request_expire_fast_ms`]).
        let expire_fast_on = self.cfg.request_expire_fast_ms > 0;
        let mut expire_fast = tokio::time::interval(Duration::from_millis(
            self.cfg.request_expire_fast_ms.max(1),
        ));
        expire_fast.set_missed_tick_behavior(MissedTickBehavior::Delay);
        expire_fast.tick().await;
        // WP-2.2: the KV expiry sweep's cadence, on the same pattern.
        let mut kv_sweep =
            tokio::time::interval(Duration::from_millis(self.cfg.kv_sweep_every_ms.max(1)));
        kv_sweep.set_missed_tick_behavior(MissedTickBehavior::Delay);
        kv_sweep.tick().await;
        // WP-2.3: the timer fire cadence. Off (`0`) keeps the arm disabled. Its
        // first tick is NOT swallowed: timers already due at boot (a restart
        // after downtime) fire in the first cycle.
        let timers_on = self.cfg.timer_tick_ms > 0;
        let mut timer_tick =
            tokio::time::interval(Duration::from_millis(self.cfg.timer_tick_ms.max(1)));
        timer_tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let maintenance_on = self.cfg.maintenance_every_ms > 0;
        let mut maintenance_tick =
            tokio::time::interval(Duration::from_millis(self.cfg.maintenance_every_ms.max(1)));
        maintenance_tick.set_missed_tick_behavior(MissedTickBehavior::Delay);

        // Capture what the watch says BEFORE the fields move into `RunState`.
        let role_rx = self.repl.watch_role();
        let role = *role_rx.borrow();
        // PERF-G: the applied-index wake, when the backend offers it. `None`
        // disables its select arm and leaves the per-propose await path.
        let applied_notify = self.repl.applied_notify();
        // Background retention: the partition walk leaves the planning thread.
        // With lanes, each watermark proposal is judged by its partition's
        // lane, in parallel, and only partition deletes go to control: the walk
        // left in control covered 819 partitions/s (a round took 20 min at 1M
        // partitions, 3.4 h at 10M), and judging every proposal in control cost
        // ~2 ms of each serial cycle (2026-09-29).
        let mut cfg = self.cfg;
        // Retention reads the queue log's index for the messages that have no
        // row any more (catalogue version 6, `maintenance::Config::qlog`).
        cfg.maintenance.qlog = self.reader.clone();
        let scan = match cfg.retention_scan {
            Some(scan_cfg) if maintenance_on => {
                let shared = crate::rsm::retention_scan::ScanShared::new(&cfg.maintenance);
                // A round per maintenance interval at most, the walk's own
                // cadence before it left the planner (`RETENTION_INTERVAL`).
                match crate::rsm::retention_scan::spawn(
                    self.store.clone(),
                    cfg.maintenance.clone(),
                    scan_cfg,
                    Duration::from_millis(cfg.maintenance_every_ms.max(1)),
                    shared.clone(),
                ) {
                    Ok(()) => {
                        cfg.maintenance.partition_walk = false;
                        Some(shared)
                    }
                    Err(e) => {
                        tracing::warn!(
                            target: "rsm",
                            error = %e,
                            "rsm retention scanner did not start; the walk stays on the planner",
                        );
                        None
                    }
                }
            }
            _ => None,
        };
        let scan_on = scan.is_some();
        let mut scan_tick = tokio::time::interval(Duration::from_millis(200));
        scan_tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
        // D20: the cluster version's cadence.
        let version_on = cfg.cluster_version_every_ms > 0;
        let mut version_tick =
            tokio::time::interval(Duration::from_millis(cfg.cluster_version_every_ms.max(1)));
        version_tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let committed_rx = if *ANSWER_AT_COMMIT {
            self.repl.committed_watch()
        } else {
            None
        };
        let mut st = RunState {
            planner_thread: PlannerThread::spawn(),
            scan,
            scan_due: false,
            store: self.store,
            repl: self.repl,
            cfg,
            front: self.front,
            reader: self.reader,
            role_rx,
            cmd_rx,
            result_tx,
            result_rx,
            applied_notify,
            committed_rx,
            queue: VecDeque::new(),
            lane: VecDeque::new(),
            inflight: VecDeque::new(),
            next_seq: 1,
            // Set by the first start ([`RunState::check_start`]).
            next_index: 1,
            holding_until: None,
            hold_end: None,
            paused: !role.is_leader(),
            planning_term: match role {
                Role::Leader { term } => Some(term),
                _ => None,
            },
            closing: false,
            expire_due: false,
            kv_sweep_due: false,
            timers_due: false,
            maintenance_due: maintenance_on,
            qlog_gc_running: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            stopped: false,
            wake_reason: "init",
            wake_seq: 0,
            last_cycle_at: None,
            plan_epoch: 0,
            quiesce_rx: self.quiesce_rx,
            engine: self.engine,
            prefetch: None,
            quiescing: None,
            start: None,
            stranded_since: None,
            clock_anchor: None,
            version_raise: None,
            link_rx: self.link_rx,
            link_boot: self.link_boot,
            link: link_mode::LinkMode::Unknown,
            link_queue: VecDeque::new(),
        };
        // Warm followers (2026-12-18): apply skips the entries of the term this
        // node plans in (`DedupFront::apply_append`).
        st.sync_front_term();
        if let Role::Leader { term } = role {
            st.begin_term_clock();
            // The link state read at spawn, unless the term changed since.
            match link0 {
                Some((t0, mode)) if t0 == term => st.adopt_link(mode),
                _ => st.load_link(),
            }
            // Leading from the start: the engine serves this term (it was
            // told at spawn, unless the term changed since) — on an ordinary
            // cluster.
            if let Some(e) = &st.engine {
                if told != Some(term) && st.link_primary() {
                    e.on_leader(term, st.repl.metrics().last_log_index);
                }
            }
            st.start_pipeline();
        } else if let (Some(_), Some(e)) = (told, &st.engine) {
            // Leadership went between the spawn and this first look.
            e.on_step_down();
        }

        // Since when link entries have waited with none planned, and the
        // index the next entry would have had then.
        let mut link_stall: Option<(Instant, u64)> = None;
        loop {
            // Take every command that has already arrived BEFORE planning. The
            // biased select below reaches the command channel last, so without
            // this a cycle plans on a partial queue while the channel fills:
            // faster cycles → smaller entries → more result wakes → even less
            // intake (measured: 1024-deep channel full, submit waits 6-110 ms).
            while let Ok(more) = st.cmd_rx.try_recv() {
                st.enqueue(more);
            }
            // A hold that ends, a pipeline that starts: here, between two
            // cycles, for both decide where the next entry goes.
            st.check_hold();
            st.check_start();
            // The cluster link ([`link_mode`]): a link state still to read, a
            // promotion that has applied, and what the link sent.
            st.sync_link();
            st.check_promotion();
            st.take_link();
            st.sync_scan();
            st.check_stranded();
            // A cycle launched early by the last one is always finished, even
            // when nothing else is left to plan (it may have drained the queue).
            while st.prefetch.is_some() || st.can_plan() {
                st.plan_cycle().await;
                // Take what arrived while that cycle planned before the next
                // one drains (the channel is otherwise read only at the top of
                // this loop, and back-to-back cycles would leave it full).
                while let Ok(more) = st.cmd_rx.try_recv() {
                    st.enqueue(more);
                }
                st.take_link();
            }
            // Link entries that wait while none is planned for two seconds:
            // the driver says what it waits for ([`RunState::note_link_wait`]).
            if st.link_queue.is_empty() || link_stall.is_some_and(|(_, next)| next != st.next_index)
            {
                link_stall = None;
            }
            if !st.link_queue.is_empty() {
                let (since, _) = *link_stall.get_or_insert((Instant::now(), st.next_index));
                if since.elapsed() >= Duration::from_secs(2) {
                    st.note_link_wait("link entries wait in the queue and none is planned");
                }
            }
            if st.should_exit() {
                break;
            }

            tokio::select! {
                biased;
                _ = st.role_rx.changed() => {
                    st.note_wake("role");
                    let role = *st.role_rx.borrow();
                    st.on_role(role);
                }
                Some((seq, res)) = st.result_rx.recv() => {
                    st.note_wake("result");
                    st.on_result(seq, res);
                }
                Some(req) = recv_quiesce(&mut st.quiesce_rx) => {
                    st.note_wake("quiesce");
                    st.on_quiesce(req);
                }
                _ = quiesce_resumed(&mut st.quiescing), if st.quiescing.is_some() => {
                    st.note_wake("resume");
                    st.on_resume();
                }
                // PERF-G: the applied index advanced. Resolve every in-flight entry the apply has now passed, so the
                // freed pipeline slot is reused on this one wake rather than
                // waiting for each entry's forwarding task.
                _ = wait_notify(&st.applied_notify), if st.applied_notify.is_some() => {
                    st.note_wake("applied_notify");
                    st.on_applied_wake();
                }
                // The commit index advanced: free the slots of this leader's
                // entries it covers and answer what needs no local apply.
                _ = watch_changed(&mut st.committed_rx), if st.committed_rx.is_some() => {
                    st.note_wake("committed");
                    st.on_committed();
                }
                _ = expire.tick() => {
                    st.note_wake("expire");
                    st.expire_due = true;
                }
                _ = expire_fast.tick(), if expire_fast_on => {
                    if !st.expire_due && st.outcomes_past_window() {
                        st.note_wake("expire");
                        st.expire_due = true;
                    }
                }
                _ = kv_sweep.tick() => {
                    st.note_wake("kv_sweep");
                    st.kv_sweep_due = true;
                }
                _ = timer_tick.tick(), if timers_on => {
                    st.note_wake("timers");
                    st.timers_due = true;
                }
                _ = maintenance_tick.tick(), if maintenance_on => {
                    st.note_wake("maintenance");
                    st.maintenance_due = true;
                    st.start_qlog_gc();
                }
                _ = scan_tick.tick(), if scan_on => {
                    if st.scan.as_ref().is_some_and(|s| s.queued() > 0) {
                        st.note_wake("retention_scan");
                        st.scan_due = true;
                    }
                }
                _ = version_tick.tick(), if version_on => {
                    st.note_wake("cluster_version");
                    st.raise_cluster_version();
                }
                _ = tokio::time::sleep(Duration::from_millis(HOLD_POLL_MS)),
                    if st.holding_until.is_some()
                        || st.start.is_some()
                        || st.quiescing.is_some()
                        || st.link_promoting() =>
                {
                    // The top of the loop looks ([`RunState::check_hold`],
                    // [`RunState::check_start`]).
                    st.note_wake("hold");
                }
                // Paused, leading by the watch, nothing set to resume it: the
                // top of the loop decides ([`RunState::check_stranded`]).
                _ = tokio::time::sleep(STRANDED_POLL), if st.stranded_since.is_some() => {
                    st.note_wake("stranded");
                }
                Some(sub) = recv_link(&mut st.link_rx) => {
                    st.note_wake("link");
                    st.on_link(sub);
                }
                // Not once it closed: a closed channel answers at once, every
                // time, and the driver would spin on it while it waits for
                // what is in flight.
                maybe = st.cmd_rx.recv(), if !st.closing => {
                    st.note_wake("arrival");
                    match maybe {
                        Some(sub) => {
                            st.enqueue(sub);
                            // PERF-L level-1 fusion: pull everything already
                            // queued in the channel into this cycle's batch so
                            // one log entry (hence one fsync) carries many
                            // commands, instead of ~one per select wake. Order
                            // preserved; drain_batch still applies the caps.
                            while let Ok(more) = st.cmd_rx.try_recv() {
                                st.enqueue(more);
                            }
                        }
                        None => st.closing = true,
                    }
                }
            }

            st.check_quiesced();
            if st.stopped {
                break;
            }
        }

        if let Some(scan) = &st.scan {
            scan.stop();
        }
        // On a Fatal exit, nothing else will answer the stragglers.
        st.fail_all(None);
    }
}

// The driver's live state. A struct so the `select!` arms borrow disjoint
// channel fields while the handlers take `&mut self` afterwards.
/// ONE dedicated OS thread (`queen-planner`) that runs every planning cycle, in
/// place of a hop onto the shared blocking pool (where the planner ran on a
/// different pool thread almost every cycle — 53 threads in a 20 s profile —
/// and shared the pool with every facade store read). A fixed thread gives it
/// warm caches, its own scheduler statistics, and a home for state kept
/// between cycles: the [`PlannerState`] lives on its stack and every job gets
/// it by `&mut` (KEEP_OVERLAY). Jobs run strictly one at a time, in submission
/// order.
struct PlannerThread {
    tx: std::sync::mpsc::Sender<PlannerJob>,
}

type PlannerJob = Box<dyn FnOnce(&mut PlannerState) + Send>;

/// `QUEEN_RAFT_PLAN_NICE` (default -10; 0 = leave it): the nice value the
/// planner and lane threads ask for. A cycle forks eight lane jobs and waits
/// for the slowest; on a leader running ~10 of its 16 cores (HTTP workers,
/// replication, compression) the last lane thread started ~2 ms after its
/// job was handed over, a fifth of the cycle (2026-09-29). Without the
/// privilege (most containers) the call fails and nothing changes.
static PLAN_NICE: std::sync::LazyLock<i32> = std::sync::LazyLock::new(|| {
    crate::config::env_int("QUEEN_RAFT_PLAN_NICE", -10).clamp(-20, 19) as i32
});

/// Give the calling thread [`PLAN_NICE`] (Linux; best effort).
pub(crate) fn raise_planning_thread_priority() {
    #[cfg(target_os = "linux")]
    {
        let nice = *PLAN_NICE;
        if nice == 0 {
            return;
        }
        // SAFETY: gettid takes no arguments; setpriority reads only its
        // integer arguments. A refusal (EPERM/EACCES) leaves the thread as it was.
        unsafe {
            let tid = libc::syscall(libc::SYS_gettid) as libc::id_t;
            if libc::setpriority(libc::PRIO_PROCESS, tid, nice) != 0 {
                tracing::debug!(target: "rsm", nice, "planning thread priority unchanged (no privilege)");
            }
        }
    }
}

impl PlannerThread {
    fn spawn() -> PlannerThread {
        let (tx, rx) = std::sync::mpsc::channel::<PlannerJob>();
        std::thread::Builder::new()
            .name("queen-planner".into())
            .spawn(move || {
                raise_planning_thread_priority();
                let mut state = PlannerState::default();
                // The wait between two jobs: how long the planner thread sat
                // idle for the driver's next batch.
                let mut done_at: Option<Instant> = None;
                while let Ok(job) = rx.recv() {
                    if let Some(t) = done_at {
                        scheduler::note_idle(t.elapsed().as_micros() as u64);
                    }
                    job(&mut state);
                    done_at = Some(Instant::now());
                }
            })
            .expect("spawn the queen-planner thread");
        PlannerThread { tx }
    }

    /// Run `f` on the planner thread, with its kept state; the result comes
    /// back on the returned channel (closed without a value if the thread is
    /// gone).
    fn run<T: Send + 'static>(
        &self,
        f: impl FnOnce(&mut PlannerState) -> T + Send + 'static,
    ) -> tokio::sync::oneshot::Receiver<T> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let _ = self.tx.send(Box::new(move |state: &mut PlannerState| {
            let _ = tx.send(f(state));
        }));
        rx
    }
}

struct RunState<S: Store, R: Replicator> {
    planner_thread: PlannerThread,
    /// The background retention scanner's handle ([`crate::rsm::retention_scan`]),
    /// when it runs; `scan_due` asks a cycle to plan what it queued.
    scan: Option<Arc<crate::rsm::retention_scan::ScanShared>>,
    scan_due: bool,
    store: Arc<S>,
    repl: Arc<R>,
    cfg: BatcherConfig,
    front: Arc<DedupFront>,
    /// [`Batcher::reader`], cloned into each blocking plan cycle.
    reader: Option<QLogReader>,
    role_rx: watch::Receiver<Role>,
    cmd_rx: mpsc::Receiver<Submission>,
    result_tx: mpsc::UnboundedSender<(u64, Result<AppliedAt, ProposeError>)>,
    result_rx: mpsc::UnboundedReceiver<(u64, Result<AppliedAt, ProposeError>)>,
    /// PERF-G: the replicator's applied-index wake
    /// ([`Replicator::applied_notify`]): an entry in flight is resolved on
    /// this one cross-thread wake, instead of once its forwarding task has
    /// delivered the propose's result. The propose future still runs, so
    /// `Timeout` and `Fatal` arrive as ever, and the answer still waits for
    /// commit and local apply (D7, I4). `None` on a backend that does not
    /// offer it: the forwarding task alone.
    applied_notify: Option<Arc<Notify>>,
    /// The replicator's committed log id ([`Replicator::committed_watch`]),
    /// `None` when `QUEEN_RAFT_ANSWER_AT_COMMIT=0` or the backend reports
    /// commits only through apply.
    committed_rx: Option<watch::Receiver<(u64, u64)>>,
    queue: VecDeque<Submission>,
    /// The priority lane: every command that is not a push (acks, pops,
    /// renewals, nacks, transactions, timers, KV) waits here, each cycle
    /// drains it BEFORE any push, and a budget-cut command returns to the
    /// front of its own lane. With one queue for both, at 200k msg/s
    /// (2026-09-23), budget-cut pushes went back to its front and each 4 MB
    /// drain filled with them: pops waited behind them past their long-poll
    /// deadline, and consumption fell to zero while pushes kept landing.
    /// Draining this first keeps the work that empties the system ahead of
    /// the work that fills it.
    lane: VecDeque<Submission>,
    inflight: VecDeque<InFlightEntry>,
    next_seq: u64,
    next_index: u64,
    /// `Some(index)` while the pipeline is held on a timeout (I3): plan nothing
    /// until the committed apply reaches this index, the entry turns out never
    /// to have been logged, or the role changes.
    holding_until: Option<u64>,
    /// Where the log ends behind the entry held on, asked when it timed out
    /// ([`RunState::check_hold`]).
    hold_end: Option<oneshot::Receiver<AppliedAt>>,
    /// This node is not the leader (a `NotLeader`/`OutcomeUnknown`, or a role
    /// watch that reported a follower): plan nothing until it is leader again.
    paused: bool,
    /// The term the planning base belongs to. A `Leader` role of another term
    /// is a regain even when no non-leader role was observed in between (the
    /// role watch keeps only the latest value): another leader may have
    /// committed entries this node never planned.
    planning_term: Option<u64>,
    closing: bool,
    expire_due: bool,
    /// WP-2.2: the KV expiry sweep is due (set by its tick, cleared once a
    /// cycle has run it).
    kv_sweep_due: bool,
    /// WP-2.3: the timer tick fired (or the last fire step hit a bound), so
    /// the next cycle runs the fire step even with no command to plan.
    timers_due: bool,
    /// WP-2.7: retention / trace expiry / garbage continuation is due.
    maintenance_due: bool,
    /// The node-local qlog sweep runs independently of serialized command
    /// planning. The flag coalesces ticks while one bounded step is active.
    qlog_gc_running: Arc<std::sync::atomic::AtomicBool>,
    stopped: bool,
    /// PERF-K trace: what the last `select!` wake was (`arrival` / `result` /
    /// `applied_notify` / `expire` / `kv_sweep` / `timers` / `hold` / `role`), for the
    /// `CYCLETRACE` "reason" field. Cheap `&'static str`, always maintained.
    wake_reason: &'static str,
    /// PERF-K trace: a monotone counter bumped on each `select!` wake, so the
    /// analysis can group the burst of cycles that ran after one wake.
    wake_seq: u64,
    /// PERF-K trace: when the previous cycle ran, for the inter-cycle gap.
    last_cycle_at: Option<Instant>,
    /// KEEP_OVERLAY ([`KeepCfg::epoch`]): moved by everything that makes the
    /// in-flight list stop being "what the planner thread planned, minus what
    /// landed" — a lost leadership (the pipeline is drained), a planned entry
    /// that is never proposed (it failed to encode), a failed cycle. The
    /// planner thread drops a state kept under an older epoch.
    plan_epoch: u64,
    /// Membership changes pausing the driver ([`QuiesceReq`]), and the one
    /// pausing it now.
    quiesce_rx: Option<mpsc::UnboundedReceiver<QuiesceReq>>,
    /// See [`Batcher::engine`].
    engine: Option<Arc<crate::rsm::consume::Engine>>,
    /// The next cycle, launched by the one being finished as soon as that
    /// one's entry is known good, before it routes its answers and proposes;
    /// finished by the next `plan_cycle`.
    prefetch: Option<Launched>,
    quiescing: Option<Quiescing>,
    /// A pipeline is about to start: nothing is planned until it has
    /// ([`RunState::check_start`]).
    start: Option<Start>,
    /// Since when this driver has been paused with nothing to resume it
    /// although the role watch names it the leader of the term it planned in
    /// ([`RunState::check_stranded`]).
    stranded_since: Option<Instant>,
    /// The RSM clock when this node's leadership began planning, and the
    /// monotonic instant it was read at ([`RunState::plan_wall`]).
    clock_anchor: Option<(i64, Instant)>,
    /// The `ClusterVersionSet` this driver proposed and whose answer it has
    /// not seen ([`RunState::raise_cluster_version`]): one at a time.
    version_raise: Option<(u32, oneshot::Receiver<Reply>)>,
    /// The cluster link ([`link_mode`]): its channel, the boot directive, what
    /// this driver knows of the cluster's place in a link, and the submissions
    /// waiting for a cycle.
    link_rx: Option<mpsc::Receiver<LinkSubmission>>,
    link_boot: Option<LinkBoot>,
    link: link_mode::LinkMode,
    link_queue: VecDeque<LinkSubmission>,
}

/// The next link submission, or never when the node has no link.
async fn recv_link(rx: &mut Option<mpsc::Receiver<LinkSubmission>>) -> Option<LinkSubmission> {
    match rx {
        Some(rx) => rx.recv().await,
        None => std::future::pending().await,
    }
}

/// The next [`QuiesceReq`], or never when no channel was handed in.
async fn recv_quiesce(rx: &mut Option<mpsc::UnboundedReceiver<QuiesceReq>>) -> Option<QuiesceReq> {
    match rx {
        Some(rx) => rx.recv().await,
        None => std::future::pending().await,
    }
}

/// The pausing change resumed the driver (or went away).
async fn quiesce_resumed(q: &mut Option<Quiescing>) {
    match q {
        Some(q) => {
            let _ = (&mut q.resume).await;
        }
        None => std::future::pending().await,
    }
}

impl<S: Store + 'static, R: Replicator> RunState<S, R> {
    /// KEEP_OVERLAY: whatever the planner thread kept is no longer about the
    /// in-flight list the next cycle will hand it.
    fn invalidate_kept(&mut self) {
        self.plan_epoch = self.plan_epoch.wrapping_add(1);
    }

    fn start_qlog_gc(&self) {
        use std::sync::atomic::Ordering;

        // Node-local: every node of a cluster reclaims its own queue logs, the
        // followers included (the retention floor keeps what the log needs).
        if self.closing {
            return;
        }
        let Some(qlogs) = self.reader.clone() else {
            return;
        };
        if self
            .qlog_gc_running
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return;
        }
        let store = self.store.clone();
        let running = self.qlog_gc_running.clone();
        tokio::task::spawn_blocking(move || {
            // W1: core. The pass compacts and unlinks under a qlog WRITE lock
            // that the log writer, syncers and planner `.expect()`: it is
            // crash-safe (replay redoes it) but not unwind-safe (a panic between
            // the rename and the index swap leaves the in-memory log pointing
            // into the new file). So a panic here aborts, on this shared
            // blocking-pool thread, through a scope rather than a thread mark.
            // The flag still drops on any exit, or GC would never run again.
            struct Reset(Arc<std::sync::atomic::AtomicBool>);
            impl Drop for Reset {
                fn drop(&mut self) {
                    self.0.store(false, Ordering::Release);
                }
            }
            let _reset = Reset(running);
            let t0 = std::time::Instant::now();
            let result = crate::obs::panic_policy::core_scope(|| {
                store.read(|r| crate::rsm::maintenance::reclaim_qlogs(r, &qlogs))
            });
            let took = t0.elapsed();
            if took >= Duration::from_millis(20) {
                tracing::info!(
                    target: "rsm",
                    ms = took.as_millis() as u64,
                    "rsm qlog retention pass"
                );
            }
            match result {
                Ok(n) if n > 0 => tracing::info!(
                    target: "rsm",
                    files = n,
                    "rsm qlog retention reclaimed sealed files"
                ),
                Ok(_) => {}
                Err(e) => tracing::warn!(
                    target: "rsm",
                    error = %e,
                    "rsm qlog retention will retry"
                ),
            }
            warn_near_map_limit();
            // The cross-file directory of each log (`qlog/dirx.rs`): runs for
            // the files sealed since the last pass, merged as they pile up.
            if qlog_dirx_from_env() {
                let t0 = std::time::Instant::now();
                let steps = qlogs.dirx_maintain(t0 + QLOG_DIRX_PASS_BUDGET);
                let took = t0.elapsed();
                if steps > 0 && took >= Duration::from_millis(50) {
                    tracing::info!(
                        target: "rsm",
                        steps,
                        ms = took.as_millis() as u64,
                        "rsm qlog directory pass"
                    );
                }
            }
        });
    }

    /// Entries proposed but not yet applied locally: a `Timeout` does NOT
    /// decrement it until the entry applies.
    fn unresolved(&self) -> usize {
        self.inflight
            .iter()
            .filter(|e| e.resolved.is_none())
            .count()
    }

    /// The pipeline count (I3): entries proposed and neither applied here nor
    /// known committed. A slot frees at COMMIT when the backend reports it
    /// ([`Replicator::committed_watch`]): the planner already folds every
    /// entry up to the store's applied index into its overlay, committed or
    /// not, so what a committed entry still costs here is only its place in
    /// that overlay — bounded apart by [`COMMIT_LAG_MAX`]. With apply clocking
    /// every slot (a batch of entries applied, then the next handed over) the
    /// pipeline ran at 8 entries per commit-plus-apply round (2026-09-30).
    fn uncommitted(&self) -> usize {
        self.inflight
            .iter()
            .filter(|e| e.resolved.is_none() && !e.committed && !e.timed_out)
            .count()
            + self
                .inflight
                .iter()
                .filter(|e| e.resolved.is_none() && e.timed_out)
                .count()
    }

    /// While another node is known to lead (this one follows it, or is a
    /// learner), the hint every command reaching this batcher is answered
    /// with: nothing will be planned here until this node leads again, which
    /// may be never. `None` while this node leads, or while no leader is known
    /// (an election: what is queued waits for its outcome).
    fn bounce_hint(&self) -> Option<Option<NodeId>> {
        if !self.paused {
            return None;
        }
        match *self.role_rx.borrow() {
            Role::Follower {
                leader: Some(leader),
            } => Some(Some(leader)),
            Role::Learner => Some(None),
            _ => None,
        }
    }

    /// Answer every queued command `Retry` (with the leader's hint): another
    /// node leads, and each caller retries there — the offloading facade takes
    /// it to the new leader under the same request id.
    fn bounce_queued(&mut self, hint: Option<NodeId>) {
        while let Some(sub) = self.lane.pop_front().or_else(|| self.queue.pop_front()) {
            let _ = sub.reply.send(Reply::Retry { hint });
        }
    }

    /// Queue a submission at the back of its lane: pushes in `queue`, every
    /// other command in the priority `lane`. While
    /// another node leads, answer it `Retry` instead ([`Self::bounce_hint`]):
    /// a command parked here would wait for this node to lead again — its
    /// caller's whole deadline, or for ever — though the leader could plan it
    /// at once (a follower still forwarding to a node that just handed
    /// leadership away, a local command that passed the role check a moment
    /// before the step-down).
    fn enqueue(&mut self, sub: Submission) {
        // The cluster link's own ([`link_mode`]): a promotion is asked for by
        // a command, so that a follower forwards it like any write, and is
        // never planned as one; and nothing else may write the link's rows.
        if let Command::Effects(c) = &sub.command {
            if crate::rsm::link::is_promote_command(c) {
                self.on_link(LinkSubmission {
                    op: LinkOp::Promote,
                    reply: sub.reply,
                });
                return;
            }
            if crate::rsm::link::writes_link_rows(c) {
                let _ = sub.reply.send(Reply::Refused(Refusal::client(
                    "link_rows",
                    "the cluster link's rows are written by the link alone",
                )));
                return;
            }
        }
        if let Some(hint) = self.bounce_hint() {
            let _ = sub.reply.send(Reply::Retry { hint });
            return;
        }
        // A standby plans nothing of its own: a command is answered at once,
        // whoever sent it — a client, a follower, the engine's ticker, a
        // subsystem of this node ([`link_mode`]). Not while this node is
        // paused: what it will lead is not read yet, so the command waits
        // below for the election's outcome and is answered when the node
        // begins to lead ([`RunState::refuse_queued`]).
        if !self.paused {
            if let Some(refusal) = self.link_refusal() {
                let _ = sub.reply.send(Reply::Refused(refusal));
                return;
            }
        }
        // Consumption is the engine's, served before the driver
        // (`facade::intake`). One that still reaches it (a path that submits
        // here directly) is served by the engine too, never planned: this is
        // the backstop.
        if sub.command.is_consumption() {
            if let Some(engine) = &self.engine {
                match engine.serve(&sub.command, engine.now_us()) {
                    crate::rsm::consume::Served::Now(reply) => {
                        let _ = sub.reply.send(reply);
                        return;
                    }
                    crate::rsm::consume::Served::Later(rx) => {
                        let reply = sub.reply;
                        tokio::spawn(async move {
                            let answer = rx.await.unwrap_or(Reply::Retry { hint: None });
                            let _ = reply.send(answer);
                        });
                        return;
                    }
                    crate::rsm::consume::Served::NotMine => {}
                }
            }
        }
        if matches!(sub.command, Command::Push(_) | Command::MultiPush(_)) {
            self.queue.push_back(sub);
        } else {
            self.lane.push_back(sub);
        }
    }

    /// Put a submission back at the FRONT of its lane (a budget-cut
    /// deferral): it is the next of its kind to be planned.
    fn requeue_front(&mut self, sub: Submission) {
        if matches!(sub.command, Command::Push(_) | Command::MultiPush(_)) {
            self.queue.push_front(sub);
        } else {
            self.lane.push_front(sub);
        }
    }

    /// Commands waiting in both lanes.
    fn queued(&self) -> usize {
        self.queue.len() + self.lane.len()
    }

    fn can_plan(&self) -> bool {
        // A standby replays through a pipeline of its own depth
        // ([`BatcherConfig::link_pipeline`]).
        let depth = match self.link_due() {
            Some(_) => self.cfg.link_pipeline,
            None => self.cfg.pipeline,
        };
        !self.stopped
            && !self.paused
            && self.start.is_none()
            && self.holding_until.is_none()
            && self.quiescing.is_none()
            && self.uncommitted() < depth
            && self.unresolved() < depth + *COMMIT_LAG_MAX
            && match self.link_due() {
                // A standby: the link's entries, and nothing else.
                Some(due) => due,
                None => {
                    self.queued() > 0
                        || ((self.expire_due
                            || self.kv_sweep_due
                            || (self.timers_due && self.may_fire())
                            || self.maintenance_due
                            || self.scan_due)
                            && !self.closing)
                }
            }
    }

    /// Whether a fire step may run now: the operator's switch over the timers
    /// (`crate::switches`, `timersFire`) as this group last applied it, and no
    /// entry in flight that turns it. A fire planned after that entry would
    /// land after it in the log, so after the operator was answered that the
    /// timers stopped.
    ///
    /// [`Self::can_plan`] and [`Self::launch`] both ask it. With the switch
    /// off the timers stay due (`timers_due`): a driver that found a cycle to
    /// plan for them and then launched none would go round without ever
    /// waiting, and answer nobody. Once the entry that turns it on has applied
    /// the backlog fires at once, on the same `timers_due`.
    fn may_fire(&self) -> bool {
        self.engine.as_ref().is_none_or(|e| e.timers_fire())
            && !self
                .inflight
                .iter()
                .any(|e| e.sets_fire && e.resolved.is_none())
    }

    /// A closing driver (its command channel closed: the node is stopping)
    /// leaves once nobody waits on an entry in flight and nothing queued can
    /// still be planned.
    ///
    /// An entry that timed out has answered its waiters `Retry` (I3). It is
    /// kept in flight so that nothing is planned over it, and this driver
    /// plans nothing more: waiting for it to apply would wait for a quorum
    /// that may never come back — the last node of a cluster to stop, leading
    /// with an entry in its log, never stopped. What is still queued behind
    /// such an entry, or on a node that does not lead, is answered `Retry` on
    /// the way out ([`Self::fail_all`]).
    fn should_exit(&self) -> bool {
        if self.stopped {
            return true;
        }
        if !self.closing {
            return false;
        }
        let answered = self
            .inflight
            .iter()
            .all(|e| e.resolved.is_some() || e.timed_out);
        let plans = !self.paused
            && self.start.is_none()
            && self.holding_until.is_none()
            && self.quiescing.is_none();
        answered && (self.queued() == 0 || !plans)
    }

    /// Drain up to the caps (§5.1) into one batch, leaving the rest queued.
    fn drain_batch(&mut self) -> Vec<Submission> {
        let mut batch = Vec::new();
        let mut bytes = 0usize;
        let (max_cmds, max_bytes) = (self.cfg.batch_max_cmds, self.cfg.batch_max_bytes);
        // The priority lane first, then pushes.
        for q in [&mut self.lane, &mut self.queue] {
            while let Some(front) = q.front() {
                if batch.len() >= max_cmds {
                    break;
                }
                // An engine checkpoint whose engine is gone (this node stopped
                // leading while it waited here, and leads again): never
                // planned — its rows are that engine's, older than what a
                // leader in between may have written.
                // The same for a transaction whose consumption half that
                // engine prepared (its cursor rows ride in `extra_effects`):
                // planned only while the engine still holds its reservation.
                // Answered `Retry`, the facade prepares it again, on whoever
                // leads (a reservation that outlived its TTL is stale too).
                let stale = match (&front.command, &self.engine) {
                    (Command::Effects(c), Some(e)) => {
                        crate::rsm::consume::is_checkpoint_id(&c.request_id)
                            && !e.answers_at_commit(&c.request_id)
                    }
                    (Command::Transaction(t), Some(e)) => {
                        t.extra_effects.iter().any(|x| {
                            matches!(x, Effect::CursorSet { .. } | Effect::CursorDelete { .. })
                        }) && !e.holds_reservation(&t.request_id)
                    }
                    _ => false,
                };
                if stale {
                    let sub = q.pop_front().unwrap();
                    let _ = sub.reply.send(Reply::Retry { hint: None });
                    continue;
                }
                let hint = front.command.size_hint();
                if !batch.is_empty() && bytes + hint > max_bytes {
                    break;
                }
                bytes += hint;
                batch.push(q.pop_front().unwrap());
            }
        }
        batch
    }

    /// One cycle: drain, plan on the planner thread, propose, route answers.
    /// A cycle launched early by the one before it ([`RunState::prefetch`])
    /// is finished here instead of launching a new one.
    async fn plan_cycle(&mut self) {
        let launched = match self.prefetch.take() {
            Some(l) => Some(l),
            // A standby's cycle is one link entry ([`link_mode`]).
            None if self.link_due().is_some() => {
                if let Some(l) = self.launch_link() {
                    self.finish(l).await;
                }
                self.link_settle();
                return;
            }
            None => self.launch(None, true),
        };
        if let Some(l) = launched {
            self.finish(l).await;
        }
    }

    /// Whether the cycle being finished may launch the next one before its own
    /// entry is proposed ([`RunState::prefetch`]): what [`Self::can_plan`] asks,
    /// with that entry counted in flight, and commands waiting.
    ///
    /// On an ordinary cluster only. The cycle launched early is an ordinary
    /// one, and a standby plans the link's entries and nothing else: one that
    /// finished a link cycle with a client's command in its queue planned it
    /// here, and held an entry of its own, stamped with its own clock, that
    /// its source never logged. Every node refused the next entry it replayed
    /// (I5) and stopped for good (Jepsen `fo-crash-lz-kill`, 2026-10-08).
    fn can_prefetch(&self) -> bool {
        self.prefetch.is_none()
            && !self.stopped
            && !self.paused
            && !self.closing
            && self.start.is_none()
            && self.holding_until.is_none()
            && self.quiescing.is_none()
            && self.link_due().is_none()
            && self.uncommitted() + 1 < self.cfg.pipeline
            && self.unresolved() + 1 < self.cfg.pipeline + *COMMIT_LAG_MAX
            && self.queued() > 0
    }

    /// The first half of a cycle: drain the queue and hand the batch to the
    /// planner thread. `extra` is an entry about to be proposed at that index
    /// (the cycle launching this one): it is planned on as if in flight. With
    /// `steps` off the cycle plans commands only — the leader steps (expiry,
    /// sweep, maintenance, scanner) run in cycles that launch on their own,
    /// because the maintenance walk judges committed state alone and would
    /// plan the previous cycle's watermarks again.
    ///
    /// An ordinary cycle, so on an ordinary cluster only, whoever asks: a
    /// standby's cycles are the link's ([`Self::launch_link`]), and nothing
    /// is drained here while the cluster's place in a link is not read.
    fn launch(&mut self, extra: Option<(u64, Arc<Entry>)>, steps: bool) -> Option<Launched> {
        if self.link_due().is_some() {
            return None;
        }
        let batch = self.drain_batch();
        let expire = steps && self.expire_due && !self.closing;
        let kv_sweep = steps && self.kv_sweep_due && !self.closing;
        // The operator's switch over the timers turns in this cycle's entry:
        // no timer fires in it, nor after it until it applies.
        let sets_fire = batch.iter().any(
            |s| matches!(&s.command, Command::Effects(c) if c.effects.iter().any(sets_fire_flag)),
        );
        // WP-2.3: the fire step runs on its tick, and in any cycle that plans a
        // timers command (a timer scheduled already due fires in its own
        // entry), never while the operator holds the timers back.
        let fire = self.cfg.timer_tick_ms > 0
            && !self.closing
            && !sets_fire
            && ((steps && self.timers_due)
                || batch
                    .iter()
                    .any(|s| matches!(s.command, Command::Timers(_))))
            && self.may_fire();
        let maintenance = steps && self.maintenance_due && !self.closing;
        let scanned = steps && self.scan_due && !self.closing;
        if batch.is_empty() && !expire && !kv_sweep && !fire && !maintenance && !scanned {
            return None;
        }
        // PERF-K trace: capture the before-state and the inter-cycle gap now
        // (before draining/proposing changes the counts). Gated on
        // QUEEN_RAFT_CYCLE_TRACE; the whole block is a single cached-bool branch
        // when off.
        let trace = crate::rsm::timing::cycle_trace_enabled();
        let (tr_drained, tr_unresolved0, tr_inflight0, tr_gap_us, tr_qbefore) = if trace {
            let now = Instant::now();
            let gap = self
                .last_cycle_at
                .map(|t| now.saturating_duration_since(t).as_micros() as u64)
                .unwrap_or(0);
            self.last_cycle_at = Some(now);
            (
                batch.len(),
                self.unresolved(),
                self.inflight.len(),
                gap,
                self.queued(),
            )
        } else {
            (0, 0, 0, 0, 0)
        };
        // §13.5 `batcher.drained`: commands are out of the channel and in the
        // cycle; nothing is planned. A crash here loses only unanswered work.
        if !batch.is_empty() {
            crate::rsm::faults::hit("batcher.drained");
        }

        // PERF-1 drain sizes and the arrival stamps (the unzip below drops
        // `received_at`, so capture it first). All of it — the per-cycle
        // `message_count` sum AND the `arrivals` allocation — is behind the knob,
        // so `QUEEN_RAFT_METRICS=0` pays for none of it (`arrivals` stays empty,
        // and the arrival→proposed selection below is skipped in step with it).
        // Each `received_at` is itself the gated `timing::stamp()` taken at
        // ingress, so with the knob off it is `None` and no arrival clock was
        // ever read; with it on every submission in the batch stamped `Some`
        // (the knob is a process-global constant), so `filter_map` keeps them all
        // and `arrivals` stays index-aligned with `slots`.
        let timing_on = crate::rsm::timing::enabled();
        // PERF-G: `drain_to_propose` measures from here (the moment the cycle
        // has the batch in hand) to the entry's inline submit below, isolating
        // the plan + `spawn_blocking` hop + encode from the queue wait.
        let drain_started = timing_on.then(Instant::now);
        let arrivals: Vec<Instant> = if timing_on {
            let drain_cmds = batch.len() as u64;
            if drain_cmds > 0 {
                let drain_msgs: u64 = batch.iter().map(|s| s.command.message_count()).sum();
                let tm = crate::rsm::timing::metrics();
                tm.drain_commands.record(drain_cmds);
                tm.drain_messages.record(drain_msgs);
                // PERF-G leg 1: how long each drained command sat in the queue
                // before this cycle (the pipeline-slot wait). PERF-J: measured
                // from `enqueued_at` (restamped on every defer), NOT
                // `received_at` (the arrival, now preserved across defers), so
                // this stays the PER-CYCLE slot wait while `arrival_to_proposed`
                // becomes the true whole wait.
                if let Some(now) = drain_started {
                    let qw = &crate::rsm::timing::metrics().queue_wait;
                    for s in &batch {
                        if let Some(at) = s.enqueued_at {
                            qw.record_dur(now.saturating_duration_since(at));
                        }
                    }
                }
            }
            batch.iter().filter_map(|s| s.received_at).collect()
        } else {
            Vec::new()
        };

        // PERF-J: carry each drained command's ORIGINAL arrival stamp past the
        // unzip so a budget-cut command re-queued below keeps it (never
        // restamped). Index-aligned with `slots`/`replies`; empty (and unused)
        // when the metrics knob is off, since `received_at` is then `None`.
        let received: Vec<Option<Instant>> = batch.iter().map(|s| s.received_at).collect();

        // The request id of each drained transaction, by batch position:
        // taken before the commands move.
        let txn_ids: Vec<Option<RequestId>> = batch
            .iter()
            .map(|s| match &s.command {
                Command::Transaction(c) => Some(c.request_id),
                _ => None,
            })
            .collect();

        // Split the submissions: commands go to the blocking planner, reply
        // senders stay here in the same order.
        let mut hooks: Vec<Option<ProposedHook>> = Vec::with_capacity(batch.len());
        let (commands, replies): (Vec<Command>, Vec<oneshot::Sender<Reply>>) = batch
            .into_iter()
            .map(|s| {
                hooks.push(s.proposed);
                (s.command, s.reply)
            })
            .unzip();

        let folded: Vec<(u64, Arc<Entry>)> = self
            .inflight
            .iter()
            .map(|e| (e.index, e.entry.clone()))
            .chain(extra)
            .collect();

        let wall_us = self.plan_wall();
        self.front.set_clock(wall_us);
        let expire_window_us = expire.then(|| self.cfg.request_id_window_s as i64 * 1_000_000);
        let kv_sweep_limit = kv_sweep.then_some(self.cfg.kv_sweep_limit);
        let store = self.store.clone();
        let cfg = self.cfg.plan.clone();
        let front = self.front.clone();
        let reader = self.reader.clone();
        let fire_cfg = fire.then(|| self.cfg.timer_fire.clone());
        let maintenance_cfg = maintenance.then(|| self.cfg.maintenance.clone());
        let scan = self.scan.clone();
        let keep = KeepCfg {
            epoch: self.plan_epoch,
            verify: self.cfg.keep_overlay_verify,
            reset_every: KEEP_RESET_EVERY,
        };

        let threads = self.cfg.planner_threads as usize;
        let epoch0 = self.plan_epoch;
        let hold0 = self.holding_until.is_some();
        let rx = self.planner_thread.run(move |state| {
            let w0 = Instant::now();
            let c0 = crate::rsm::timing::thread_cpu_ns();
            let r = plan_cycle_blocking(
                &store,
                &front,
                state,
                keep,
                threads,
                reader,
                folded,
                commands,
                cfg,
                wall_us,
                expire_window_us,
                kv_sweep_limit,
                fire_cfg,
                maintenance_cfg,
                scan,
            );
            scheduler::note_cycle(w0);
            if crate::rsm::timing::enabled() {
                let tm = crate::rsm::timing::metrics();
                tm.plan_whole_wall.record_dur(w0.elapsed());
                tm.plan_whole_cpu
                    .record(crate::rsm::timing::thread_cpu_ns().saturating_sub(c0));
            }
            r
        });
        Some(Launched {
            rx,
            replies,
            hooks,
            received,
            arrivals,
            txn_ids,
            epoch0,
            hold0,
            expire,
            kv_sweep,
            fire,
            sets_fire,
            maintenance,
            scanned,
            trace,
            tr: (
                tr_drained,
                tr_unresolved0,
                tr_inflight0,
                tr_gap_us,
                tr_qbefore,
            ),
            timing_on,
            drain_started,
        })
    }

    /// The second half of a cycle: wait for the plan, then encode, route the
    /// answers and propose. Once the entry is known good it launches the next
    /// cycle before proposing it ([`Self::can_prefetch`]), so the planner
    /// thread plans while this task routes and proposes.
    async fn finish(&mut self, l: Launched) {
        let Launched {
            rx,
            replies,
            hooks,
            received,
            arrivals,
            txn_ids,
            epoch0,
            hold0,
            expire: _,
            kv_sweep,
            fire,
            sets_fire,
            maintenance,
            scanned: _,
            trace,
            tr,
            timing_on,
            drain_started,
        } = l;
        let (tr_drained, tr_unresolved0, tr_inflight0, tr_gap_us, tr_qbefore) = tr;
        // While the planner thread plans, keep answering the entries that
        // landed: a slot freed now is reused by the next cycle at once, rather
        // than after this one (each cycle used to wait out the planning of the
        // ones before it — measured: 12 of a 19.5 ms round trip at 370k/s).
        tokio::pin!(rx);
        let planned = loop {
            tokio::select! {
                biased;
                r = &mut rx => {
                    break r.map_err(|_| "the queen-planner thread is gone".to_string());
                }
                Some((seq, res)) = self.result_rx.recv() => {
                    self.note_wake("result");
                    self.on_result(seq, res);
                }
                _ = wait_notify(&self.applied_notify), if self.applied_notify.is_some() => {
                    self.note_wake("applied_notify");
                    self.on_applied_wake();
                }
                _ = watch_changed(&mut self.committed_rx), if self.committed_rx.is_some() => {
                    self.note_wake("committed");
                    self.on_committed();
                }
                // Keep taking arrivals while the planner thread plans: they
                // wait in the queue for the next cycle instead of blocking
                // their senders on a full channel.
                Some(sub) = self.cmd_rx.recv() => {
                    self.enqueue(sub);
                    while let Ok(more) = self.cmd_rx.try_recv() {
                        self.enqueue(more);
                    }
                }
            }
        };

        // The KV sweep and the timer fire are best-effort and self-rescheduling:
        // a cycle that could not plan leaves them to their next tick rather
        // than spinning on a store that cannot answer.
        if !matches!(planned, Ok(Ok(_))) {
            if kv_sweep {
                self.kv_sweep_due = false;
            }
            if fire {
                self.timers_due = false;
            }
            if maintenance {
                self.maintenance_due = false;
            }
            self.scan_due = false;
        }
        // A result handled during planning dropped the pipeline (a lost
        // leadership moves the epoch) or started a hold (a timed-out propose):
        // this cycle was planned on entries that may never commit, so it is
        // not proposed. Its commands are refused retryably; the SDK retries
        // with the same request ids. When leadership was lost (this driver is
        // paused) the answer is `Retry` with the leader's hint, as for every
        // command a node that does not lead cannot plan: an offloading facade
        // then takes the command to the new leader itself instead of failing
        // its caller.
        if matches!(planned, Ok(Ok(_)))
            && (self.plan_epoch != epoch0 || (!hold0 && self.holding_until.is_some()))
        {
            self.invalidate_kept();
            for id in &txn_ids {
                self.txn_not_logged(*id);
            }
            let lost = self.paused.then(|| self.role_rx.borrow().leader_hint());
            for reply in replies {
                let _ = match lost {
                    Some(hint) => reply.send(Reply::Retry { hint }),
                    None => reply.send(Reply::Refused(Refusal::retry(
                        "unavailable",
                        "the pipeline changed while this cycle planned",
                    ))),
                };
            }
            return;
        }
        let out = match planned {
            Ok(Ok(out)) => out,
            Ok(Err(e)) => {
                // The store could not answer: refuse the whole batch retryably
                // (I14) and try again next tick. The expiry step, if it was
                // due, stays due. (The planner thread kept nothing from a cycle
                // that failed; the epoch says so too.)
                self.invalidate_kept();
                for id in &txn_ids {
                    self.txn_not_logged(*id);
                }
                for reply in replies {
                    let _ =
                        reply.send(Reply::Refused(Refusal::retry("unavailable", e.to_string())));
                }
                return;
            }
            Err(join) => {
                self.invalidate_kept();
                for id in &txn_ids {
                    self.txn_not_logged(*id);
                }
                for reply in replies {
                    let _ = reply.send(Reply::Refused(Refusal::retry(
                        "unavailable",
                        format!("planner task: {join}"),
                    )));
                }
                return;
            }
        };

        if out.expired {
            // A step that found a full limit's worth runs again at once.
            self.expire_due = out.expire_more;
        }
        if out.kv_swept {
            // A step that hit a bound leaves the sweep due, so the next cycle
            // sweeps again at once, as the timer fire and the request-id
            // expiry do: at one step a tick, keys with a TTL written faster
            // than the limit a second (a `once()` gate per message) were never
            // all swept, and piled up in RAM.
            self.kv_sweep_due = out.kv_sweep_more;
        }
        if out.fired {
            // A step that hit a bound runs again at once; otherwise the next
            // tick does.
            self.timers_due = out.fire_more;
        }
        if out.maintained {
            self.maintenance_due = out.maintenance_more;
        }
        // Proposals still queued keep the cycles coming (the pipeline bound
        // still paces them); the scan tick re-arms this otherwise.
        self.scan_due = self.scan.as_ref().is_some_and(|s| s.queued() > 0);

        // §13.5 `planner.planned`: effects and outcomes exist in the overlay;
        // nothing is proposed. A crash here has committed nothing (I1): the
        // overlay is RAM, the store was only read.
        if out.entry.is_some() {
            crate::rsm::faults::hit("planner.planned");
        }

        // Drop the in-flight entries the committed read now reflects (§7.2).
        self.drop_landed(out.store_applied);

        // A link cycle's entry ([`link_mode`]): noted once it is proposed.
        let link_planned = out.link;

        // D20: the engine writes under the cluster version this cycle read,
        // which every later cycle's read is at least (it never goes down).
        // Not a link cycle's: its version counts entries still in flight, and
        // a standby's engine writes nothing.
        if let (Some(e), None) = (&self.engine, &link_planned) {
            e.note_cluster_version(out.cluster_version);
        }
        // D20: never an entry above the cluster version. Every writer of a
        // newer shape asks `effect::cluster_allows` first; one that did not
        // fails the commands it planned here, as an entry that cannot encode
        // does, instead of stopping every member that cannot read it (I16).
        if let Some(entry) = out
            .entry
            .as_ref()
            .filter(|e| e.kinds_version > out.cluster_version)
        {
            tracing::error!(
                target: "rsm",
                kinds_version = entry.kinds_version,
                cluster_version = out.cluster_version,
                "rsm: an entry above the cluster version was planned (a writer that does not \
                 consult effect::cluster_allows); refusing its commands",
            );
            let e = crate::rsm::effect::CodecError::UnknownCatalogue(entry.kinds_version);
            self.route_encode_failure(out.slots, replies, received, &txn_ids, &e);
            return;
        }

        // Encode the entry BEFORE routing any answer, so an entry that cannot
        // encode fails only the commands that went into it, and nothing is
        // half-answered. `encode_entry` re-runs `Entry::validate` (§5.1).
        let encoded = match &out.entry {
            // The backend takes the planned entry (queue-log path): validate it
            // instead of encoding every payload byte on this serial task.
            Some(entry) if !self.repl.wants_bytes() => match entry.validate() {
                Ok(()) => Some(Bytes::new()),
                Err(e) => {
                    self.route_encode_failure(out.slots, replies, received, &txn_ids, &e);
                    return;
                }
            },
            Some(entry) => match encode_entry(entry) {
                Ok(bytes) => Some(Bytes::from(bytes)),
                Err(e) => {
                    self.route_encode_failure(out.slots, replies, received, &txn_ids, &e);
                    return;
                }
            },
            None => None,
        };

        let (index, seq, has_entry) = if encoded.is_some() {
            let index = self.next_index;
            let seq = self.next_seq;
            self.next_index += 1;
            self.next_seq += 1;
            (index, seq, true)
        } else {
            (0, 0, false)
        };
        // Launch the next cycle now, with this entry counted in flight at its
        // index: the planner thread is free, and routing and proposing this one
        // no longer idles it. Not after a cycle that deferred commands: those
        // go back to the front of the queue and must be planned before later
        // arrivals. Not after one that turns the operator's switch over the
        // timers either: this entry is in flight only once it is proposed, and
        // [`Self::may_fire`] would not see it yet.
        if has_entry
            && !sets_fire
            && !out.slots.iter().any(|s| matches!(s, Slot::Deferred(_)))
            && self.can_prefetch()
        {
            if let Some(entry) = out.entry.clone() {
                self.prefetch = self.launch(Some((index, entry)), false);
            }
        }
        // PERF-K trace: the command count that went into this cycle's entry.
        let tr_entry_cmds = if trace {
            out.entry.as_ref().map(|e| e.commands.len()).unwrap_or(0)
        } else {
            0
        };

        // The barrier entry for an empty answer or a refusal that read the
        // overlay (§7.2): the new entry if one was built, else the newest
        // UNRESOLVED in-flight entry; if neither exists the read was of
        // committed state alone and is answered at once.
        let barrier_seq: Option<u64> = if has_entry {
            Some(seq)
        } else {
            self.inflight
                .iter()
                .rev()
                .find(|e| e.resolved.is_none())
                .map(|e| e.seq)
        };

        // PERF-1: capture the arrivals of the commands that will wait on THIS
        // entry BEFORE the routing loop consumes `out.slots`; they are recorded
        // against the propose instant below. Empty unless an entry is being
        // proposed and the knob is on (`arrivals` is otherwise empty too).
        let proposed_arr = if timing_on && has_entry {
            proposed_arrivals(&out.slots, &arrivals, seq, barrier_seq)
        } else {
            Vec::new()
        };

        let mut waiters: Vec<Waiter> = Vec::new();
        let mut deferred: Vec<Submission> = Vec::new();
        // The hooks of the commands that wait on the entry proposed below.
        let mut fire_after: Vec<ProposedHook> = Vec::new();
        let mut hooks = hooks.into_iter();

        for (((slot, reply), arrived), txn_id) in out
            .slots
            .into_iter()
            .zip(replies.into_iter())
            .zip(received.into_iter())
            .zip(txn_ids.into_iter())
        {
            // A push with a partition to send again has no place in the log to
            // keep yet: the push path sends that partition again with the same
            // hook, and what the caller has behind this push waits for it.
            let hook = hooks
                .next()
                .flatten()
                .filter(|_| !slot.asks_push_again(out.entry.as_deref()));
            // A command planned to nothing writes nothing: there is no place
            // in the log to keep, so what follows it may go now.
            if matches!(slot, Slot::Empty(_)) {
                if let Some(h) = &hook {
                    h.fire();
                }
            }
            // A transaction this cycle did not log — refused, planned empty (a
            // lost KV precondition), or answered from an earlier commit of its
            // id: the reservation of its consumption half, if any, is released.
            if matches!(slot, Slot::Immediate(_) | Slot::Empty(_) | Slot::Refused(_)) {
                self.txn_not_logged(txn_id);
            }
            match slot {
                Slot::Immediate(r) => {
                    let _ = reply.send(r);
                }
                // PERF-J: preserve the ORIGINAL arrival (`arrived`), restamp only
                // the per-cycle `enqueued_at`, so a command deferred several
                // cycles reports its true whole wait in `arrival_to_proposed`.
                Slot::Deferred(command) => deferred.push(Submission {
                    command: *command,
                    reply,
                    received_at: arrived,
                    enqueued_at: crate::rsm::timing::stamp(),
                    proposed: hook,
                }),
                Slot::Logged(cmd) | Slot::SameCycle(cmd) => {
                    waiters.push(Waiter::Command { cmd, reply });
                    if let Some(h) = hook {
                        fire_after.push(h);
                    }
                }
                Slot::InFlightHit {
                    request_id,
                    outcome,
                } => {
                    // Its entry was proposed in an earlier cycle.
                    if let Some(h) = hook {
                        h.fire();
                    }
                    self.attach_inflight_hit(request_id, outcome, reply)
                }
                Slot::Empty(outcome) => match barrier_seq {
                    None => {
                        let _ = reply.send(Reply::Done { outcome, at: None });
                    }
                    Some(bseq) if bseq == seq && has_entry => {
                        waiters.push(Waiter::Fixed { outcome, reply });
                    }
                    Some(bseq) => {
                        if let Some(e) = self.inflight.iter_mut().find(|e| e.seq == bseq) {
                            e.waiters.push(Waiter::Fixed { outcome, reply });
                        } else {
                            let _ = reply.send(Reply::Done { outcome, at: None });
                        }
                    }
                },
                Slot::Refused(refusal) => match barrier_seq {
                    None => {
                        let _ = reply.send(Reply::Refused(refusal));
                    }
                    Some(bseq) if bseq == seq && has_entry => {
                        waiters.push(Waiter::Refused { refusal, reply });
                    }
                    Some(bseq) => {
                        if let Some(e) = self.inflight.iter_mut().find(|e| e.seq == bseq) {
                            e.waiters.push(Waiter::Refused { refusal, reply });
                        } else {
                            let _ = reply.send(Reply::Refused(refusal));
                        }
                    }
                },
            }
        }

        // Return budget-cut commands to the front of the queue, in order.
        for sub in deferred.into_iter().rev() {
            self.requeue_front(sub);
        }

        if let (Some(bytes), Some(entry)) = (encoded, out.entry) {
            // PERF-1: arrival → proposed, for the commands actually proposed in
            // THIS entry (`proposed_arrivals`) — not every drained submission,
            // which over-counted `Immediate`/`Deferred`/`InFlightHit`/older-
            // barrier reads that never went into this entry. The selection tracks
            // this entry's waiter set exactly.
            debug_assert!(
                !timing_on || proposed_arr.len() == waiters.len(),
                "arrival_to_proposed selection ({}) must match this entry's waiters ({})",
                proposed_arr.len(),
                waiters.len(),
            );
            if !proposed_arr.is_empty() {
                let now = Instant::now();
                let hist = &crate::rsm::timing::metrics().arrival_to_proposed;
                for a in &proposed_arr {
                    hist.record_dur(now.saturating_duration_since(*a));
                }
            }
            // PERF-G leg 2: this cycle's drain → its entry proposed.
            if let Some(started) = drain_started {
                crate::rsm::timing::metrics()
                    .drain_to_propose
                    .record_dur(started.elapsed());
            }
            self.propose(seq, index, entry, waiters, bytes, sets_fire);
            for h in fire_after.drain(..) {
                h.fire();
            }
            if let Some(planned) = link_planned {
                self.link_proposed(planned, index);
            }
        } else {
            debug_assert!(waiters.is_empty(), "no entry but waiters were attached");
        }

        // PERF-K trace: one line per cycle. The before-state was captured at
        // entry; the after-state is read now (post-propose). `reason` is the
        // wake that led here; `wake_seq` groups the burst of cycles a single
        // wake produced (the drain shape's lockstep bursts show as several
        // cycles sharing one `wake_seq`).
        if trace {
            crate::rsm::timing::cycle_trace_line(format!(
                "CYCLETRACE t={} wake={} reason={} gap_us={} drained={} entry={} \
                 cmds={} qbefore={} qafter={} unresolved={}->{} inflight={}->{}",
                crate::rsm::timing::trace_now_us(),
                self.wake_seq,
                self.wake_reason,
                tr_gap_us,
                tr_drained,
                if has_entry { 1 } else { 0 },
                tr_entry_cmds,
                tr_qbefore,
                self.queued(),
                tr_unresolved0,
                self.unresolved(),
                tr_inflight0,
                self.inflight.len(),
            ));
        }
    }

    /// An entry that could not encode ([`encode_entry`], §5.1): a should-never
    /// happen bug once the planner and the batch caps hold. Fail every waiter
    /// this cycle with a non-retryable refusal, requeue the budget-cut tail,
    /// and propose nothing.
    fn route_encode_failure(
        &mut self,
        slots: Vec<Slot>,
        replies: Vec<oneshot::Sender<Reply>>,
        received: Vec<Option<Instant>>,
        txn_ids: &[Option<RequestId>],
        err: &crate::rsm::effect::CodecError,
    ) {
        tracing::error!(target: "rsm", error = ?err, "batcher entry failed to encode; refusing its commands");
        // The planner thread kept this entry as in flight; it never will be.
        self.invalidate_kept();
        for (pos, ((slot, reply), arrived)) in slots
            .into_iter()
            .zip(replies.into_iter())
            .zip(received.into_iter())
            .enumerate()
        {
            // Nothing of this cycle is logged: a refused transaction's
            // reservation is released (a requeued one keeps it: it is planned
            // again as it is).
            if !matches!(slot, Slot::InFlightHit { .. } | Slot::Deferred(_)) {
                self.txn_not_logged(txn_ids.get(pos).copied().flatten());
            }
            match slot {
                // PERF-J: keep the original arrival on the requeued tail.
                Slot::Deferred(command) => self.requeue_front(Submission {
                    command: *command,
                    reply,
                    received_at: arrived,
                    enqueued_at: crate::rsm::timing::stamp(),
                    proposed: None,
                }),
                Slot::Immediate(r) => {
                    let _ = reply.send(r);
                }
                _ => {
                    let _ = reply.send(Reply::Refused(Refusal::client(
                        "entry_encode_failed",
                        format!("{err:?}"),
                    )));
                }
            }
        }
    }

    /// Submit the `propose` for one entry, IN PLAN ORDER, and record it in
    /// flight.
    ///
    /// The submission — the part of [`Replicator::propose`] that hands the entry
    /// to the log and fixes the index it will occupy — runs INLINE here, on the
    /// single driver task, in the same order the cycle stamped `now_us`. Only
    /// the wait for local apply is spawned, so up to `pipeline` entries are
    /// still in flight at once (D4). This is the fix for WP-1.11 F-1: spawning
    /// the whole `propose` per entry let the [`LocalReplicator`] writer assign
    /// the log index in the order the spawned tasks happened to reach its
    /// channel — which tokio does not order by spawn order — so two entries
    /// stamped `now_a < now_b` in plan order could land as index `n = b`,
    /// `n+1 = a`; apply then saw `now_us` go backwards with the index and
    /// refused (I5, `apply::gates` → `TimeWentBackwards`), poisoning the node.
    /// Driving the submission from the one driver task, in plan order, makes the
    /// log index follow the stamp order, so I5 holds under the pipeline.
    ///
    /// This relies on the [`Replicator::propose`] submission-ordering contract:
    /// the backend assigns log indexes in the order the driver first-polls the
    /// proposes. Driving each first poll INLINE here, in plan order, therefore
    /// pins the index order to plan order. ([`LocalReplicator`] meets that
    /// contract by performing the submission in the future's first-poll
    /// synchronous prefix, before its first suspension.) The no-op waker here
    /// only advances the future to that first suspension; the spawned task
    /// re-polls with a real waker, which oneshot/timer re-register, so no wake
    /// is lost.
    fn propose(
        &mut self,
        seq: u64,
        index: u64,
        entry: Arc<Entry>,
        waiters: Vec<Waiter>,
        bytes: Bytes,
        sets_fire: bool,
    ) {
        let planned = entry.clone();
        let term = self.planning_term.unwrap_or(0);
        self.inflight.push_back(InFlightEntry {
            seq,
            index,
            term,
            entry,
            waiters,
            resolved: None,
            timed_out: false,
            committed: false,
            proposed_at: crate::rsm::timing::stamp(),
            sets_fire,
        });
        // §13.5 `propose.sent`: the entry is about to reach the replicator; the
        // client is still waiting and the outcome is UNKNOWN (D6, I6). A crash
        // here has put nothing in the log, so the write is unanswered and
        // at-most-once: the retry with the same request id finds nothing
        // committed and plans anew (§5.4).
        crate::rsm::faults::hit("propose.sent");

        let repl = self.repl.clone();
        let deadline = Instant::now() + Duration::from_millis(self.cfg.propose_ms);
        // Own the replicator inside the future so it is `'static`; `propose`
        // borrows `&self` only for the length of the call.
        // Where it was planned to land: a log that ends anywhere else refuses it
        // ([`ProposeError::Unwritable`]).
        let at = self.planning_term.map(|term| PlannedAt { index, term });
        let mut fut =
            Box::pin(async move { repl.propose_entry(bytes, planned, at, deadline).await });

        // Drive the future to its first suspension INLINE, so the log submission
        // happens now, in plan order, on this one task. The no-op waker never
        // needs to fire: the spawned task below re-polls with a real one.
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);
        match fut.as_mut().poll(&mut cx) {
            Poll::Ready(res) => {
                // Resolved on the first poll: a poisoned or refused backend, or
                // a deadline already past. Route it like any other result; the
                // entry was still submitted (I3), so `on_result` handles it.
                let _ = self.result_tx.send((seq, res));
            }
            Poll::Pending => {
                // Submitted and now awaiting local apply: finish off the driver
                // task so the next entry can be planned and submitted (D4).
                let result_tx = self.result_tx.clone();
                // W1: core — a completion that dies unsent leaves the entry
                // unresolved and the pipeline stuck behind it.
                tokio::spawn(crate::obs::panic_policy::core(async move {
                    let res = fut.await;
                    let _ = result_tx.send((seq, res));
                }));
            }
        }
    }

    /// Attach a retry whose id is in an entry still in flight (§5.4): answer at
    /// once if that entry has already applied, else wait on it.
    fn attach_inflight_hit(
        &mut self,
        request_id: RequestId,
        outcome: Outcome,
        reply: oneshot::Sender<Reply>,
    ) {
        let hit = self
            .inflight
            .iter_mut()
            .find_map(|e| InEntry::find(&e.entry, request_id).map(|cmd| (e, cmd)));
        if let Some((e, cmd)) = hit {
            match e.resolved {
                Some(at) => {
                    let _ = reply.send(Reply::Done {
                        outcome,
                        at: Some(at),
                    });
                }
                None => e.waiters.push(Waiter::Command { cmd, reply }),
            }
        } else {
            // It was dropped between planning and here (it applied and the
            // committed read passed it): answer from the looked-up outcome.
            let _ = reply.send(Reply::Done { outcome, at: None });
        }
    }

    /// Drop in-flight entries the committed apply has passed (§7.2). Their
    /// waiters were already answered on `Ok` (or `Retry` on a timeout).
    fn drop_landed(&mut self, store_applied: u64) {
        while let Some(front) = self.inflight.front() {
            if front.index <= store_applied && front.resolved.is_some() {
                self.inflight.pop_front();
            } else {
                break;
            }
        }
    }

    /// A `propose` resolved.
    fn on_result(&mut self, seq: u64, res: Result<AppliedAt, ProposeError>) {
        match res {
            Ok(at) => {
                if let Some(e) = self.inflight.iter_mut().find(|e| e.seq == seq) {
                    // The overlay fold, the drop gate and the applied-index
                    // wake all use the index this driver predicted for the
                    // entry. openraft appends it there or refuses it
                    // ([`PlannedAt`]). Any other backend that put it elsewhere
                    // makes them wrong: never a fix-up of the pipeline, but a
                    // restart of it from the log's end once apply has caught
                    // up, the reset a leadership regain does.
                    if e.index != at.index {
                        tracing::error!(
                            target: "rsm",
                            predicted = e.index,
                            actual = at.index,
                            "an entry landed at another index than planned; the pipeline restarts from the log's end",
                        );
                        self.lose_leadership(None);
                        self.restart_while_leading("an entry landed at another index than planned");
                        return;
                    }
                    // PERF-G: the applied-index wake may already have resolved
                    // this entry (driver-notify). The forwarding task's late Ok
                    // is then a no-op.
                    if e.resolved.is_some() {
                        return;
                    }
                    if let Some(at0) = e.proposed_at {
                        crate::rsm::timing::metrics()
                            .propose_roundtrip
                            .record_dur(at0.elapsed());
                    }
                    // The engine first: an answered caller's next command
                    // finds the transaction's rows live.
                    txns_landed(&self.engine, &e.entry);
                    e.resolve_ok(at);
                }
            }
            Err(ProposeError::Timeout) => {
                // I3: keep the entry in flight, answer its waiters Retry, and
                // hold the pipeline until it applies or the role changes.
                if let Some(e) = self.inflight.iter_mut().find(|e| e.seq == seq) {
                    // Already resolved by the applied-index wake: an entry that
                    // committed cannot also have genuinely timed out, so ignore
                    // a stale Timeout (PERF-G).
                    if e.resolved.is_some() {
                        return;
                    }
                    e.timed_out = true;
                    e.fail(None);
                    let idx = e.index;
                    self.holding_until = Some(self.holding_until.map_or(idx, |h| h.max(idx)));
                    // Nobody hears its answer any more, and a refusal is one:
                    // the log's end behind it says whether it got there.
                    self.hold_end = Some(self.repl.log_end());
                }
            }
            // An entry this driver no longer holds was answered already, by
            // the loss that dropped its pipeline: its own answer comes late
            // (it waited for the submitter, or for openraft to say so), and
            // must not drop the pipeline of a driver that has started again
            // since. Paused by such an answer while it led a new term, with no
            // change of role left to come, a driver planned nothing more.
            Err(ProposeError::NotLeader { hint }) => {
                if self.awaits(seq) {
                    self.lose_leadership(hint);
                }
            }
            Err(ProposeError::OutcomeUnknown) => {
                if self.awaits(seq) {
                    self.lose_leadership(None);
                }
            }
            // The log took no entry and this node still leads: the pipeline
            // goes, as every later entry was planned on this one, and nothing
            // but this driver will start it again.
            Err(ProposeError::Unwritable) => {
                if self.awaits(seq) {
                    self.lose_leadership(None);
                    self.restart_while_leading(
                        "the log took no entry: it does not end where the entry was planned, or \
                         no quorum acknowledged this leader within its lease",
                    );
                }
            }
            Err(ProposeError::Refused(why)) | Err(ProposeError::Fatal(why)) => {
                tracing::error!(target: "rsm", why, "batcher propose failed fatally; driver stops");
                self.stopped = true;
            }
        }
    }

    /// Warm followers (2026-12-18): tell the front the term whose appends the
    /// push planner adds itself, so apply skips them. Only while this cluster
    /// takes client commands: a standby's leader proposes the entries it copies
    /// without planning them, and before its link role is read it plans
    /// nothing, so there apply adds every entry, on every node.
    pub(super) fn sync_front_term(&self) {
        let plans = matches!(self.link, link_mode::LinkMode::Primary { .. });
        self.front
            .set_planning_term(if plans { self.planning_term } else { None });
    }

    /// Drop the dedup front before planning again ([`Self::check_start`]): a
    /// prior leader may have committed appends it never planned.
    /// Not under `DEDUP_INDEX=segment` (warm followers, 2026-12-18): there
    /// apply adds every committed append's ids on every node
    /// ([`DedupFront::apply_append`]) and this node applied every earlier
    /// term before it plans (I13), so the front is already whole; dropping it
    /// made a new leader read each partition's window from disk on its first
    /// push (a ~70 s stall after a leader kill at 300k msg/s, 2026-12-18).
    fn reset_front(&self) {
        if self.cfg.plan.index_mode != crate::rsm::dedup::IndexMode::Segment {
            self.front.reset();
        }
    }

    /// §7.1: drop the whole overlay, fail every waiter `Retry`, and stop
    /// planning until this node is leader again (I13).
    fn lose_leadership(&mut self, hint: Option<NodeId>) {
        // Warm followers (2026-12-18): from here apply adds every entry's ids,
        // this node's own late ones included (added twice: harmless).
        self.front.set_planning_term(None);
        // The consumption engine stops serving with the pipeline: whatever
        // it held answers `Retry`, and what it reserved or leased is loaded
        // again from committed state if this node plans again.
        if let Some(e) = &self.engine {
            e.on_step_down();
        }
        // What was proposed and is not in the log yet never gets there: it was
        // planned on entries this driver no longer counts on. Before anyone
        // is told to retry.
        self.repl.drop_unlogged();
        for mut e in self.inflight.drain(..) {
            e.fail(hint);
        }
        self.holding_until = None;
        self.hold_end = None;
        self.start = None;
        self.paused = true;
        // A membership change this driver paused for (`self.quiescing`) keeps
        // it paused: the change ends on a task of its own, and when this node
        // leads again before it has, openraft may still take the change's
        // second step, in the new term. A driver planning by then would have
        // an entry that is not its own among the ones it predicted.
        // The pipeline is gone, and with it every entry the kept overlay holds.
        self.invalidate_kept();
        // The cluster link: its queue is answered, and its state is read
        // again by whoever leads next ([`link_mode`]).
        self.lose_link(hint);
    }

    /// Whether the entry proposed as `seq` is still in flight and unanswered.
    fn awaits(&self, seq: u64) -> bool {
        self.inflight
            .iter()
            .any(|e| e.seq == seq && e.resolved.is_none())
    }

    /// The pipeline was dropped ([`Self::lose_leadership`]) and the role watch
    /// still names this node the leader of the term it planned in: no change
    /// of role will come to start it again ([`Self::on_role`]). Plan again,
    /// from the log's end ([`Self::start_pipeline`]). Anything else on the
    /// watch is a change of role on its way, and that restarts the driver as it
    /// always did.
    fn restart_while_leading(&mut self, why: &'static str) {
        let Role::Leader { term } = *self.role_rx.borrow() else {
            return;
        };
        if !self.paused || self.stopped || self.planning_term != Some(term) {
            return;
        }
        self.start_pipeline();
        tracing::warn!(
            target: "rsm",
            why,
            term,
            applied = self.repl.applied_index(),
            "this node still leads: the pipeline restarts from the log's end",
        );
    }

    /// A driver that dropped its pipeline on `NotLeader` or `OutcomeUnknown`
    /// waits for the role watch to change. When the watch goes on naming this
    /// node the leader of the term it planned in for [`STRANDED_AFTER`], no
    /// change is coming, and nothing else resumes a paused driver: it starts
    /// again by itself ([`Self::restart_while_leading`]). A write refused
    /// while a leadership is handed over is the case that resolves by itself
    /// (the other node is elected within that time, and the watch moves).
    fn check_stranded(&mut self) {
        let stranded = self.paused
            && !self.stopped
            && self.start.is_none()
            && matches!(*self.role_rx.borrow(), Role::Leader { term } if self.planning_term == Some(term));
        if !stranded {
            self.stranded_since = None;
            return;
        }
        let since = *self.stranded_since.get_or_insert_with(Instant::now);
        if since.elapsed() >= STRANDED_AFTER {
            self.stranded_since = None;
            self.restart_while_leading("the driver waited for a change of role that did not come");
        }
    }

    /// The role watch changed.
    fn on_role(&mut self, role: Role) {
        match role {
            Role::Leader { term } => {
                if !self.paused && self.planning_term != Some(term) {
                    // Leadership was lost and regained between two looks at
                    // the role: everything in flight belongs to the old term.
                    self.lose_leadership(None);
                }
                if self.paused {
                    self.planning_term = Some(term);
                    self.sync_front_term();
                    self.begin_term_clock();
                    // I13: a new leader plans only after applying the first
                    // entry of its own term, which this role says it has. The
                    // rest of the start waits for the log's end.
                    self.start_pipeline();
                }
            }
            Role::Stopped => {
                self.stopped = true;
                self.invalidate_kept();
                if let Some(e) = &self.engine {
                    e.on_step_down();
                }
            }
            _ => {
                // Follower / Learner / Candidate: drop the overlay, fail
                // waiters, and wait for leadership.
                self.lose_leadership(role.leader_hint());
                // Another node leads: what is queued here would wait for this
                // node to lead again. Answer it now; its caller retries on the
                // leader (an election in progress keeps the queue: this node
                // may win it).
                if let Some(hint) = self.bounce_hint() {
                    self.bounce_queued(hint);
                }
            }
        }
    }

    /// Plan from the log's end, once the replicator has said where that is and
    /// everything up to there has applied ([`Self::check_start`]). Nothing is
    /// planned until then.
    fn start_pipeline(&mut self) {
        self.start = Some(Start::Asked(self.repl.log_end()));
    }

    /// Start the pipeline that [`Self::start_pipeline`] asked for, when it can.
    ///
    /// Every index of a pipeline is counted from this one, and an entry's
    /// callers are answered once the applied or the committed index passes it
    /// in this driver's term ([`Self::resolve_applied`],
    /// [`Self::on_committed`]). Counted from one entry too low, the entry that
    /// really stands at an index answers `Done` for a write that is nowhere. So
    /// the end is the one the replicator gives, behind everything this driver
    /// proposed before; the metrics may not show the newest entry yet. From
    /// then on nobody else appends in this term: a membership change pauses the
    /// driver first ([`QuiesceReq`]).
    ///
    /// Only between two cycles, at the top of the driver's loop: the one being
    /// finished counts on its index.
    fn check_start(&mut self) {
        let end = match &mut self.start {
            None => return,
            Some(Start::At(end)) => *end,
            // Not answered yet; or never, by a replicator that has stopped, and
            // then the role watch says so.
            Some(Start::Asked(rx)) => match rx.try_recv() {
                Ok(end) => end,
                Err(_) => return,
            },
        };
        self.start = Some(Start::At(end));
        let Role::Leader { term } = *self.role_rx.borrow() else {
            return;
        };
        // An entry of another term: the change of role that brought it is on
        // its way to this driver, and asks again.
        if self.planning_term != Some(term) || end.term != term {
            return;
        }
        if self.repl.applied_index() < end.index {
            return;
        }
        debug_assert!(self.inflight.is_empty(), "a pipeline starts empty");
        self.start = None;
        self.next_index = end.index + 1;
        // A prior leader may have committed appends this front never planned,
        // so drop it: every partition is seeded again from the committed
        // snapshot, which is complete.
        self.reset_front();
        // KEEP_OVERLAY: and plan from state rebuilt from there.
        self.invalidate_kept();
        if self.paused {
            self.paused = false;
            // Everything logged has applied: the cluster's place in a link is
            // what the store says now.
            self.load_link();
            // The consumption engine serves from now on, in this term: it
            // starts from the committed cursor rows (their leases live on)
            // after its failover pause. Not a standby's: it serves once the
            // cluster is promoted.
            if let Some(e) = &self.engine {
                if self.link_primary() {
                    e.on_leader(term, end.index);
                }
            }
        }
    }

    /// The RSM clock now: this node's wall clock, never behind the last
    /// applied entry's (D5).
    fn rsm_now(&self) -> i64 {
        let last = self.store.read(|r| r.last_now_us()).unwrap_or(0);
        now_micros().max(last)
    }

    /// A term begins planning: the RSM clock is read once, here, from the
    /// wall ([`RunState::rsm_now`]: never behind the last applied entry) —
    /// the clock's anchor.
    fn begin_term_clock(&mut self) {
        let now = self.rsm_now();
        self.clock_anchor = Some((now, Instant::now()));
    }

    /// The wall clock a cycle plans from ([`paced_wall`]).
    fn plan_wall(&mut self) -> i64 {
        let wall = now_micros();
        if !self.cfg.monotonic_clock {
            return wall;
        }
        paced_wall(self.clock_anchor, wall, Instant::now())
    }

    /// A membership change asks to pause ([`QuiesceReq`]).
    fn on_quiesce(&mut self, req: QuiesceReq) {
        // Changes come one at a time: one still noted here is over, and its
        // resume, sent before this request, has not been read yet.
        if self.quiescing.is_some() {
            self.on_resume();
        }
        self.quiescing = Some(Quiescing {
            drained: Some(req.drained),
            behind: None,
            resume: req.resume,
        });
        self.check_quiesced();
    }

    /// While pausing: tell the change once nothing of this driver's can reach
    /// the log any more. Nothing in flight is not enough: of a pipeline that
    /// was dropped an entry may still be on its way there, and it would be
    /// logged behind an entry of the change's that stands where the one before
    /// it was to be. The replicator's answer about the log's end comes behind
    /// it ([`Replicator::log_end`]).
    fn check_quiesced(&mut self) {
        if self.quiescing.as_ref().is_none_or(|q| q.drained.is_none()) {
            return;
        }
        self.drop_landed(self.repl.applied_index());
        if !self.inflight.is_empty() || self.holding_until.is_some() {
            return;
        }
        let Some(q) = self.quiescing.as_mut() else {
            return;
        };
        let behind = q.behind.get_or_insert_with(|| self.repl.log_end());
        match behind.try_recv() {
            Ok(_) => {
                if let Some(tx) = q.drained.take() {
                    let _ = tx.send(());
                }
            }
            // The replicator has stopped: the change hears that nobody pauses
            // ([`quiesce_hook`]).
            Err(oneshot::error::TryRecvError::Closed) => q.drained = None,
            Err(oneshot::error::TryRecvError::Empty) => {}
        }
    }

    /// The change is done (or gave up). Its config entries sit between the last
    /// planned entry and the next: plan from the log's end.
    fn on_resume(&mut self) {
        // It gave up before it was told that the driver had stopped: it wrote
        // nothing, and the pipeline goes on where it is.
        let told = self.quiescing.take().is_some_and(|q| q.drained.is_none());
        // A driver that waits for its role starts when that comes. One about to
        // start asks again: the end it was given may lie before the change's
        // entries.
        if told && (!self.paused || self.start.is_some()) {
            self.start_pipeline();
        }
    }

    /// While holding on a timeout (I3): plan again once the entry has applied.
    ///
    /// Or once it is known that it never will: the replicator may refuse it
    /// after its deadline, with nobody left to hear, and nothing would ever
    /// apply at its index. A log that ends before it, asked behind it, says so
    /// ([`Replicator::log_end`]).
    fn check_hold(&mut self) {
        let Some(until) = self.holding_until else {
            return;
        };
        let applied = self.repl.applied_index();
        if applied < until {
            match self.hold_end.as_mut().map(|rx| rx.try_recv()) {
                Some(Ok(end)) if end.index < until => {
                    self.lose_leadership(None);
                    self.restart_while_leading("an entry that timed out never reached the log");
                }
                Some(Ok(_)) | Some(Err(oneshot::error::TryRecvError::Closed)) => {
                    self.hold_end = None;
                }
                Some(Err(oneshot::error::TryRecvError::Empty)) | None => {}
            }
            return;
        }
        // The held entries applied locally; they leave the pipeline. Mark
        // every timed-out entry at or below the applied index resolved so
        // it no longer counts, and resume planning.
        let mut superseded = false;
        for e in self.inflight.iter_mut() {
            if e.timed_out && e.resolved.is_none() && e.index <= applied {
                if self.repl.applied_term_at(e.index) != Some(e.term) {
                    // Another term's entry applied at its index: it never
                    // committed, and neither did anything planned after it.
                    superseded = true;
                    break;
                }
                e.resolved = Some(AppliedAt {
                    index: e.index,
                    term: e.term,
                });
                txns_landed(&self.engine, &e.entry);
            }
        }
        if superseded {
            let hint = self.role_rx.borrow().leader_hint();
            self.lose_leadership(hint);
            return;
        }
        self.holding_until = None;
        self.hold_end = None;
    }

    /// D20, §12.8: raise the cluster version to what every member reads. The
    /// replicator says what that is ([`Replicator::kinds_floor`]: every member
    /// heard from recently, each at what it said on this leader's appends, one
    /// that said nothing at the baseline); when it is above the committed
    /// version, this leader plans ONE `ClusterVersionSet` — a version-1 effect,
    /// which every node applies — as a command of its own, and plans no other
    /// until that one is answered. The version never goes down: only a higher
    /// one than committed is proposed, and apply writes what was proposed.
    /// From the entry it commits in, the writers that ask
    /// [`crate::rsm::effect::cluster_allows`] may use the new formats.
    fn raise_cluster_version(&mut self) {
        if let Some((to, rx)) = self.version_raise.as_mut() {
            match rx.try_recv() {
                Err(oneshot::error::TryRecvError::Empty) => return,
                Ok(Reply::Done { .. }) => {}
                Ok(other) => {
                    tracing::warn!(target: "rsm", to = *to, reply = ?other, "rsm: the cluster version was not raised; trying again");
                }
                Err(oneshot::error::TryRecvError::Closed) => {}
            }
            self.version_raise = None;
        }
        if self.paused || self.stopped || self.closing || self.quiescing.is_some() {
            return;
        }
        // A standby's cluster version follows its source's: the raises arrive
        // as entries ([`link_mode`]).
        if !self.link_primary() {
            return;
        }
        let Some(floor) = self.repl.kinds_floor() else {
            return;
        };
        let committed = match self.store.read(|r| r.cluster_version()) {
            Ok(v) => v,
            Err(_) => return,
        };
        if floor <= committed {
            return;
        }
        tracing::info!(
            target: "rsm",
            from = committed,
            to = floor,
            "rsm: every member reads effect catalogue version {floor}: raising the cluster version",
        );
        let (sub, rx) = Submission::new(Command::Effects(crate::rsm::planner::EffectsCommand {
            request_id: crate::util::uuidv7_bytes(),
            tenant: String::new(),
            effects: vec![Effect::ClusterVersionSet { version: floor }],
        }));
        self.enqueue(sub);
        self.version_raise = Some((floor, rx));
    }

    /// PERF-K trace: record which `select!` arm woke the driver, and bump the
    /// per-wake sequence so the analysis can group the cycles that ran after it.
    /// Background retention walks only while this node plans as leader.
    fn sync_scan(&self) {
        if let Some(scan) = &self.scan {
            // An ordinary cluster's leader only: a standby's retention is its
            // source's, replayed.
            scan.set_leading(!self.paused && !self.stopped && !self.closing && self.link_primary());
        }
    }

    /// Whether [`REQUEST_EXPIRE_FAST_MIN`] recorded outcomes have left the
    /// request-id window: an expiry step now would retire that many
    /// ([`BatcherConfig::request_expire_fast_ms`]). One read of the expiry
    /// index's first keys, which stops at the first outcome still inside.
    fn outcomes_past_window(&self) -> bool {
        let cutoff = now_micros().saturating_sub(self.cfg.request_id_window_s as i64 * 1_000_000);
        let mut past = 0usize;
        let _ = self.store.read(|r| {
            r.scan_request_expiry(REQUEST_EXPIRE_FAST_MIN, &mut |at, _| {
                if at >= cutoff {
                    return false;
                }
                past += 1;
                true
            })?;
            Ok(())
        });
        past >= REQUEST_EXPIRE_FAST_MIN
    }

    fn note_wake(&mut self, reason: &'static str) {
        self.wake_reason = reason;
        self.wake_seq = self.wake_seq.wrapping_add(1);
    }

    /// PERF-G: the applied index advanced. Resolve
    /// every in-flight entry the apply has now passed, so the freed pipeline
    /// slot is reused on this one wake instead of each entry's forwarding task.
    fn on_applied_wake(&mut self) {
        let applied = self.repl.applied_index();
        self.resolve_applied(applied);
    }

    /// The replicator's committed log id moved to `(c, t)`: every in-flight
    /// entry at or below `c` that this node proposed in term `t` is committed
    /// (see [`Replicator::committed_watch`] for why only term `t`'s), so it
    /// leaves the pipeline and its outcome-only waiters are answered. The rest
    /// of its lifecycle — the overlay, the waiters that need local rows, a
    /// transaction's landing in the engine, the term check — stays at apply.
    fn on_committed(&mut self) {
        let Some(rx) = self.committed_rx.as_mut() else {
            return;
        };
        let (c, t) = *rx.borrow_and_update();
        let engine = self.engine.clone();
        let at_commit = |id: &RequestId| engine.as_ref().is_some_and(|en| en.answers_at_commit(id));
        for e in self.inflight.iter_mut() {
            if e.index > c {
                break;
            }
            if e.resolved.is_some() || e.committed || e.timed_out || e.term != t {
                continue;
            }
            e.committed = true;
            e.answer_committed(
                AppliedAt {
                    index: e.index,
                    term: e.term,
                },
                &at_commit,
            );
        }
    }

    /// Resolve, in index order, every in-flight entry whose index the applied
    /// index has passed. D7/I4 hold: `applied_index` only advances past an
    /// entry AFTER it committed and applied locally, so answering here is
    /// answering after local apply. Idempotent with the per-propose result
    /// path (both guard on `resolved`): whichever reaches an entry first
    /// resolves it, the other is a no-op.
    fn resolve_applied(&mut self, applied: u64) {
        let mut superseded = false;
        for e in self.inflight.iter_mut() {
            // In-flight entries are pushed in index order and never reordered,
            // so the first one above the applied index bounds the rest.
            if e.index > applied {
                break;
            }
            if e.resolved.is_some() {
                continue;
            }
            // The index passing proves nothing by itself: after a term change
            // it holds the new leader's entry, and this one never committed
            // (Jepsen W3c pause: a stale leader answered its claims `Done`
            // off the new leader's noop). Unknown: the propose result decides.
            let term = e.term;
            match self.repl.applied_term_at(e.index) {
                Some(t) if t == term => {}
                Some(_) => {
                    superseded = true;
                    break;
                }
                None => break,
            }
            // The engine first: an answered caller's next command finds the
            // transaction's rows live.
            txns_landed(&self.engine, &e.entry);
            if e.timed_out {
                // Its waiters were already answered `Retry` (I3); mark it
                // resolved so it leaves the pipeline (mirrors `check_hold`).
                e.resolved = Some(AppliedAt {
                    index: e.index,
                    term,
                });
            } else {
                if let Some(at0) = e.proposed_at {
                    crate::rsm::timing::metrics()
                        .propose_roundtrip
                        .record_dur(at0.elapsed());
                }
                e.resolve_ok(AppliedAt {
                    index: e.index,
                    term,
                });
            }
        }
        if superseded {
            // Every waiter `Retry`: the facade takes each command, under its
            // request id, to the node that leads now.
            let hint = self.role_rx.borrow().leader_hint();
            self.lose_leadership(hint);
            return;
        }
        // Release a pipeline hold whose held entries have now applied (mirrors
        // `check_hold`, so a timeout followed by an applied-index wake still
        // resumes planning).
        if let Some(until) = self.holding_until {
            if applied >= until {
                self.holding_until = None;
                self.hold_end = None;
            }
        }
    }

    /// A transaction this driver did not log (refused, planned empty, its
    /// cycle dropped): the engine releases the reservation of its consumption
    /// half — unless an earlier attempt of the same id is still in flight,
    /// whose landing decides ([`txns_landed`]).
    fn txn_not_logged(&self, id: Option<RequestId>) {
        let (Some(engine), Some(id)) = (&self.engine, id) else {
            return;
        };
        if self
            .inflight
            .iter()
            .any(|e| e.entry.commands.iter().any(|c| c.request_id == id))
        {
            return;
        }
        engine.txn_resolve(id, false);
    }

    /// Fail every remaining waiter (`Retry`) — the driver is exiting.
    fn fail_all(&mut self, hint: Option<NodeId>) {
        for mut e in self.inflight.drain(..) {
            e.fail(hint);
        }
        while let Some(sub) = self.lane.pop_front().or_else(|| self.queue.pop_front()) {
            let _ = sub.reply.send(Reply::Retry { hint });
        }
        self.fail_link(hint);
    }
}

/// Every transaction of `entry`, which applied on this leader: the engine
/// makes the rows its consumption half reserved the live state
/// ([`crate::rsm::consume::Engine::txn_resolve`]; ids it never reserved are
/// ignored).
fn txns_landed(engine: &Option<Arc<crate::rsm::consume::Engine>>, entry: &Entry) {
    let Some(engine) = engine else {
        return;
    };
    for c in &entry.commands {
        if matches!(&c.outcome, Outcome::Placeholder(p) if p.tag() == crate::rsm::planner::txn::TXN_OUTCOME_TAG)
        {
            engine.txn_resolve(c.request_id, true);
        }
    }
}

/// Await the applied-index wake, when one is present (PERF-G). The guard on the
/// select arm ensures `n` is `Some` before this is polled; the `unwrap` runs
/// only under that guard. When absent the arm is disabled, so this never awaits
/// `None`.
async fn wait_notify(n: &Option<Arc<Notify>>) {
    match n {
        Some(n) => n.notified().await,
        // Unreachable under the select guard; park forever so a stray poll is
        // inert rather than a busy spin.
        None => std::future::pending::<()>().await,
    }
}

/// The clock a leader's cycle plans from: the RSM clock where its term
/// began, moved on by the MONOTONIC time since (`wall` before any term).
///
/// The planner stamps each entry above this and the RSM clock's high-water
/// mark (D5: never back). Following the wall clock every cycle, a step of it —
/// NTP, a paused VM, Jepsen's clock nemesis — moved the RSM clock with it:
///  - forward, and every lease ended early by the size of the step (P9 W2: the
///    leader's clock leapt ~300 s and a second worker got a message 10 ms
///    after the first);
///  - back, and the stamp stood still at its high-water mark, every lease,
///    delay and TTL with it, until the wall caught up; while it stood ahead of
///    every node's wall clock, their pops' deadlines (wall + timeout) had all
///    passed (P9 W5, W2: a 150-170 s excursion answered every pop empty for
///    minutes).
///
/// On the monotonic clock neither happens: a lease lasts its real duration,
/// and the RSM clock stays with real time through a leader's excursions. The
/// wall is read once per term ([`RunState::begin_term_clock`]); a step of it
/// reaches the RSM clock at the next term, as a jump the lease grace covers up
/// to `QUEEN_RAFT_MAX_CLOCK_SKEW_MS`. Between steps, the wall and the
/// monotonic clock advance at the same NTP-disciplined rate.
fn paced_wall(anchor: Option<(i64, Instant)>, wall: i64, now: Instant) -> i64 {
    match anchor {
        Some((at_us, at)) => {
            at_us.saturating_add(now.saturating_duration_since(at).as_micros() as i64)
        }
        None => wall,
    }
}

/// µs since the Unix epoch, the wall clock the planner stamps `now` from (D5).
/// The planner is exempt from the I2 clock ban; apply is not.
fn now_micros() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_micros() as i64)
        .unwrap_or(0)
}

#[cfg(test)]
mod waiter_tests {
    //! Each waiter of an entry gets its own command's outcome, whatever the
    //! order they wait in, and an entry of many commands is answered in the
    //! time of its waiters, not of their square.
    use super::{AppliedAt, Entry, InEntry, InFlightEntry, Outcome, Refusal, Reply, Waiter};
    use crate::rsm::effect::{Effect, VERSION_10};
    use crate::rsm::entry::{PushOutcome, PushVerdict, RenewOutcome, RequestId};
    use std::sync::Arc;
    use tokio::sync::oneshot;

    const COMMANDS: usize = 4096;
    const AT: AppliedAt = AppliedAt { index: 7, term: 3 };

    /// Command `n`: every third is a renew (answered once applied), the others
    /// push one message at offset `n` (answered once committed).
    fn outcome(n: usize) -> Outcome {
        if n % 3 == 0 {
            return Outcome::Renew(RenewOutcome {
                renewed: n as u32,
                min_expires_at_us: None,
            });
        }
        Outcome::Push(PushOutcome {
            items: vec![PushVerdict::Created {
                pid: 1,
                offset: n as u64,
                created_at_us: 0,
            }],
            ..PushOutcome::default()
        })
    }

    type Answer = (usize, oneshot::Receiver<Reply>);

    /// The entry in flight, its waiters in an order that is not the log's, and
    /// a second one (a retry) on every fifth command.
    fn in_flight() -> (InFlightEntry, Vec<Answer>) {
        let mut entry = Entry::new(0, 0, 0);
        let mut cmds = Vec::new();
        for n in 0..COMMANDS {
            let mut id: RequestId = [0u8; 16];
            id[..8].copy_from_slice(&(n as u64).to_be_bytes());
            let effects = vec![Effect::ClusterVersionSet {
                version: u32::from(VERSION_10),
            }];
            entry.add_command(id, outcome(n), effects).expect("logged");
            cmds.push(InEntry::last(&entry));
        }
        let (mut waiters, mut answers) = (Vec::new(), Vec::new());
        for k in 0..COMMANDS {
            let n = k * 1021 % COMMANDS;
            for _ in 0..1 + usize::from(n % 5 == 0) {
                let (reply, rx) = oneshot::channel();
                waiters.push(Waiter::Command {
                    cmd: cmds[n],
                    reply,
                });
                answers.push((n, rx));
            }
        }
        let e = InFlightEntry {
            seq: 1,
            index: AT.index,
            term: AT.term,
            entry: Arc::new(entry),
            waiters,
            resolved: None,
            timed_out: false,
            committed: false,
            proposed_at: None,
            sets_fire: false,
        };
        (e, answers)
    }

    /// Those answered so far, each checked; the others come back.
    fn answered(answers: Vec<Answer>) -> (usize, Vec<Answer>) {
        let (mut done, mut left) = (0, Vec::new());
        for (n, mut rx) in answers {
            match rx.try_recv() {
                Ok(Reply::Done { outcome: got, at }) => {
                    assert_eq!((got, at), (outcome(n), Some(AT)), "command {n}");
                    done += 1;
                }
                Ok(other) => panic!("command {n}: {other:?}"),
                Err(oneshot::error::TryRecvError::Empty) => left.push((n, rx)),
                Err(e) => panic!("command {n} was dropped: {e}"),
            }
        }
        (done, left)
    }

    #[test]
    fn every_waiter_gets_its_own_commands_outcome() {
        // Applied at once.
        let (mut e, answers) = in_flight();
        let all = answers.len();
        e.resolve_ok(AT);
        let (done, left) = answered(answers);
        assert_eq!((done, left.len()), (all, 0));

        // Committed first: the pushes, and what the caller names besides.
        let (mut e, answers) = in_flight();
        let renews = answers.iter().filter(|(n, _)| n % 3 == 0).count();
        let named = answers.iter().filter(|(n, _)| *n == 3).count();
        e.answer_committed(AT, &|id| id[7] == 3 && id[6] == 0);
        let (done, left) = answered(answers);
        assert_eq!((done, left.len()), (all - renews + named, renews - named));
        // ...and the rest once applied.
        e.resolve_ok(AT);
        let (done, left) = answered(left);
        assert_eq!((done, left.len()), (renews - named, 0));
    }

    /// A refusal that may rest on the entry is told as it is once the entry is
    /// committed, or applied when nothing said so before. An entry that fails
    /// says nothing of it: the command is to be sent again, and is refused
    /// rather than in doubt, for nothing of it can be in a log.
    #[test]
    fn a_refusal_is_told_once_its_entry_is_committed_and_judged_again_if_it_fails() {
        let after = |ends: fn(&mut InFlightEntry)| {
            let (mut e, _answers) = in_flight();
            let (reply, mut rx) = oneshot::channel();
            let refusal = Refusal::client("not_that_one", "the row is another's");
            e.waiters.push(Waiter::Refused { refusal, reply });
            ends(&mut e);
            match rx.try_recv() {
                Ok(Reply::Refused(r)) => r,
                other => panic!("{other:?}"),
            }
        };
        let told = Refusal::client("not_that_one", "the row is another's");
        assert_eq!(after(|e| e.answer_committed(AT, &|_| false)), told);
        assert_eq!(after(|e| e.resolve_ok(AT)), told);
        let again = after(|e| e.fail(Some(2)));
        assert_eq!(
            (again.code.as_str(), again.retryable),
            ("unavailable", true)
        );
    }

    /// `cargo test --release --lib waiter_tests -- --ignored --nocapture`
    #[test]
    #[ignore = "a timing, read by a person"]
    fn time_to_answer_an_entry_of_4096_commands() {
        let mut us: Vec<u128> = (0..21)
            .map(|_| {
                let (mut e, answers) = in_flight();
                let t = std::time::Instant::now();
                e.resolve_ok(AT);
                let us = t.elapsed().as_micros();
                drop(answers);
                us
            })
            .collect();
        us.sort_unstable();
        println!(
            "{COMMANDS} commands answered in {} us (median of 21)",
            us[10]
        );
    }
}

#[cfg(test)]
mod perf1_arrival_tests {
    //! PERF-1 refutation: `arrival_to_proposed` must price only the commands
    //! actually proposed in the new entry, not every drained submission. This
    //! pins [`Slot::waits_on_new_entry`] / [`proposed_arrivals`], the selection
    //! the leader cycle uses, over a mixed batch. It reads no global metric
    //! registry (that singleton is shared across the whole parallel test binary,
    //! so an exact count on it is not observable), it exercises the selection
    //! directly. Reverting the selection to "every drained submission" makes the
    //! `assert_eq!`s below read 6 instead of 4 / 2, so the test fails.
    use super::{proposed_arrivals, Command, InEntry, Outcome, Refusal, Reply, Slot, Submission};
    use crate::rsm::planner::RenewCommand;
    use std::time::Instant;

    #[test]
    fn received_at_follows_the_metrics_knob() {
        // PERF-1 refutation: the arrival stamp `Submission.received_at` is the
        // highest-frequency timing read (one per COMMAND, at facade ingress), so
        // it must be gated by the SAME knob every other timing read is — taken
        // through `timing::stamp()`, `None` when `QUEEN_RAFT_METRICS=0`. Before
        // the fix it was a bare `Instant::now()` in `Submission::new`, an
        // ungated clock read the off path still paid, so the VM ablation could
        // not price it. The stamp is present exactly when the instrumentation is
        // on. (Reverting the fix to a bare `Instant` breaks this at compile.)
        let cmd = Command::Renew(RenewCommand {
            request_id: [7u8; 16],
            tenant: None,
            worker: "w".into(),
            seconds: 30,
        });
        let (sub, _rx) = Submission::new(cmd);
        assert_eq!(
            sub.received_at.is_some(),
            crate::rsm::timing::enabled(),
            "the arrival stamp must follow the QUEEN_RAFT_METRICS knob, \
             like every other hot-path clock read",
        );
    }

    fn mixed_batch() -> Vec<Slot> {
        // One logged command, one same-cycle retry of it (both wait on the new
        // entry), one duplicate answered at once, one hit on an OLDER in-flight
        // entry, and one empty read and one refusal for what was read (their
        // disposition depends on the barrier).
        vec![
            Slot::Logged(InEntry {
                id: [1u8; 16],
                at: 0,
            }),
            Slot::SameCycle(InEntry {
                id: [1u8; 16],
                at: 0,
            }),
            Slot::Immediate(Reply::Retry { hint: None }),
            Slot::InFlightHit {
                request_id: [2u8; 16],
                outcome: Outcome::Empty,
            },
            Slot::Empty(Outcome::Empty),
            Slot::Refused(Refusal::client("no", "")),
        ]
    }

    #[test]
    fn arrival_to_proposed_prices_only_the_proposed_commands() {
        let slots = mixed_batch();
        let now = Instant::now();
        let arrivals = vec![now; slots.len()];
        let seq = 9u64;

        // The empty read and the refusal barriered on THIS entry (barrier_seq ==
        // seq): Logged, SameCycle, Empty and Refused are the four that wait on it
        // — not the Immediate answer nor the older-entry InFlightHit.
        let on_this = proposed_arrivals(&slots, &arrivals, seq, Some(seq));
        assert_eq!(
            on_this.len(),
            4,
            "only the commands proposed in THIS entry are priced (not all 6 drained)",
        );

        // Both barriered on an OLDER in-flight entry: they are answered by that
        // entry's commit, so they are NOT this entry's arrival→proposed samples.
        let on_older = proposed_arrivals(&slots, &arrivals, seq, Some(seq - 1));
        assert_eq!(
            on_older.len(),
            2,
            "what waits on an older barrier is not priced against this entry",
        );
    }

    #[test]
    fn waits_on_new_entry_classifies_every_slot() {
        let seq = 4u64;
        let cmd = InEntry {
            id: [0u8; 16],
            at: 0,
        };
        assert!(Slot::Logged(cmd).waits_on_new_entry(seq, Some(seq)));
        assert!(Slot::SameCycle(cmd).waits_on_new_entry(seq, Some(seq)));
        assert!(Slot::Empty(Outcome::Empty).waits_on_new_entry(seq, Some(seq)));
        let refused = Slot::Refused(Refusal::client("no", ""));
        assert!(refused.waits_on_new_entry(seq, Some(seq)));
        // Not proposed in this entry:
        assert!(!Slot::Empty(Outcome::Empty).waits_on_new_entry(seq, Some(seq - 1)));
        assert!(!refused.waits_on_new_entry(seq, Some(seq - 1)));
        assert!(!Slot::Immediate(Reply::Retry { hint: None }).waits_on_new_entry(seq, Some(seq)));
        assert!(!Slot::InFlightHit {
            request_id: [0u8; 16],
            outcome: Outcome::Empty,
        }
        .waits_on_new_entry(seq, Some(seq)));
    }
}

#[cfg(test)]
mod perf_j_tests {
    //! PERF-J: the split arrival/enqueue stamps on [`Submission`].
    use super::{Command, Submission};
    use crate::rsm::entry::RequestId;
    use crate::rsm::planner::RenewCommand;

    fn rid(n: u8) -> RequestId {
        let mut id = [0u8; 16];
        id[0] = n;
        id
    }

    #[test]
    fn submission_new_sets_both_the_arrival_and_the_enqueue_stamp() {
        // PERF-J: `received_at` (arrival, never restamped) and `enqueued_at`
        // (per-cycle) are both set at ingress, both following the metrics knob.
        let (sub, _rx) = Submission::new(Command::Renew(RenewCommand {
            request_id: rid(7),
            tenant: None,
            worker: "w".into(),
            seconds: 30,
        }));
        let on = crate::rsm::timing::enabled();
        assert_eq!(sub.received_at.is_some(), on);
        assert_eq!(sub.enqueued_at.is_some(), on);
        // They are the SAME instant at ingress (one stamp read).
        assert_eq!(sub.received_at, sub.enqueued_at);
    }
}

#[cfg(test)]
mod clock_tests {
    use std::time::{Duration, Instant};

    use super::paced_wall;

    const S: i64 = 1_000_000;

    #[test]
    fn before_any_term_it_is_the_wall() {
        assert_eq!(paced_wall(None, 42 * S, Instant::now()), 42 * S);
    }

    /// P9 W2 / W5 under the clock nemesis: the leader's wall clock leapt
    /// forward and back; the RSM clock went with it, ending leases early and
    /// then standing still. It moves on real time only.
    #[test]
    fn within_a_term_it_moves_on_real_time_whatever_the_wall_does() {
        let t0 = Instant::now();
        let anchor = Some((1_000 * S, t0));
        let t1 = t0 + Duration::from_secs(10);
        assert_eq!(
            paced_wall(anchor, 1_010 * S, t1),
            1_010 * S,
            "in step with the wall"
        );
        assert_eq!(
            paced_wall(anchor, 1_310 * S, t1),
            1_010 * S,
            "a 300 s leap: ignored"
        );
        assert_eq!(
            paced_wall(anchor, 840 * S, t1),
            1_010 * S,
            "a 170 s drop: ignored"
        );
        let t2 = t0 + Duration::from_secs(13);
        assert_eq!(
            paced_wall(anchor, 0, t2),
            1_013 * S,
            "3 s of real time is 3 s"
        );
    }
}
