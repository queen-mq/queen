//! Background retention (2026-09-28): the partition walk leaves the planner
//! thread.
//!
//! The walk ([`maintenance::judge_partition`]) used to run inside a planning
//! cycle every 5 s, about 1 µs per partition. With many partitions the planner
//! stopped planning client commands for the whole walk: 100k partitions cost
//! ~100 ms, 1M ~1 s, and p99 followed. Here a thread walks every partition of
//! the node in pid order against its own store snapshot, at a set pace
//! (`QUEEN_RAFT_RETENTION_SCAN_PER_S`), and queues what it finds. The planner
//! takes a bounded batch per cycle and judges each proposal again against
//! committed state and every entry in flight ([`judge`]), because what the
//! scanner saw may be old:
//!
//! - a watermark never moves back: apply refuses that on every node, so a stale
//!   proposal keeps the greater of what it says and what the planner sees, or
//!   is dropped;
//! - an idle partition is deleted only if it is still idle now: the whole
//!   [`maintenance::partition_dead`] test runs again on committed state, and a
//!   partition anything in flight touches is kept, as before.
//!
//! Watermarks from an old snapshot are otherwise safe: they only cover data
//! older than the snapshot, and consumer positions in it are behind the current
//! ones. Leader only; a group per batcher, so every raft group has its own.
//! A node that cannot start the thread keeps the walk on the planner thread.
//!
//! # Rounds (2026-10-01)
//!
//! A round — every partition once — starts at most once per maintenance
//! interval (`RETENTION_INTERVAL`, the batcher's `maintenance_every_ms`), as
//! the walk on the planner thread did: [`round_wait`]. Within a round the
//! slices keep their pace, so a big store is still walked at `per_s`, and a
//! round longer than the interval is followed by the next one at once. Before
//! this, the next round began the moment one wrapped: a store smaller than one
//! slice was walked every 41 ms, ~24 times a second, and the prod leader
//! (129 partitions, retention off) spent 0.22 of a core on this thread idle.
//! A new leadership starts its first round at once.
//!
//! # What a round looks at (2026-12-23)
//!
//! Not every partition any more: only the blocks of partitions that can have
//! work ([`crate::rsm::retention_due`]), in two walks with a pace each, the
//! `txns` rows (RAM) and the partition rows (disk, in a big store).

use std::collections::{HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::rsm::effect::{Effect, Pid};
use crate::rsm::maintenance;
use crate::rsm::planner::Overlay;
use crate::rsm::retention_due::{Dues, Pace};
use crate::rsm::store::{Reads, Result, Store, TypedReads};

/// What the scanner found for one partition.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Proposal {
    /// Move the partition's watermarks (never back: [`judge`]).
    Watermark {
        pid: Pid,
        log_start: u64,
        txns_start: u64,
        /// The version-6 tail, as the scanner judged it
        /// ([`maintenance::Verdict::Watermark`]).
        rows: Option<crate::rsm::effect::RowsMark>,
    },
    /// The partition looked dead (idle past the cleanup age).
    Delete { pid: Pid },
}

impl Proposal {
    pub(crate) fn pid(&self) -> Pid {
        match *self {
            Proposal::Watermark { pid, .. } | Proposal::Delete { pid } => pid,
        }
    }
}

/// The scanner's pace. The rounds' cadence
/// is the batcher's maintenance interval, handed to [`spawn`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ScanConfig {
    /// `QUEEN_RAFT_RETENTION_SCAN_PER_S` (default 50,000): partitions walked per
    /// second within a round. A round over 1M partitions takes 20 s, over 10M
    /// ~3.5 min; one over a store smaller than a slice, a few milliseconds.
    pub per_s: u64,
    /// Partitions per store snapshot.
    pub slice: usize,
}

impl ScanConfig {
    pub fn from_env() -> ScanConfig {
        let per_s = crate::config::env_u64("QUEEN_RAFT_RETENTION_SCAN_PER_S")
            .unwrap_or(50_000)
            .max(1);
        ScanConfig {
            per_s,
            slice: 2_048,
        }
    }
}

/// Most proposals the planner takes in one cycle.
pub(crate) const TAKE_PER_CYCLE: usize = 1_024;

/// Shared by the scanner thread and the batcher.
pub(crate) struct ScanShared {
    /// This node plans as leader (the batcher's planning gate is open).
    leading: AtomicBool,
    /// Bumped each time [`ScanShared::set_leading`] opens the gate: the
    /// scanner starts a new leadership's first round at once, however briefly
    /// the gate was shut ([`round_wait`]).
    leaderships: AtomicU64,
    stop: AtomicBool,
    queue: Mutex<VecDeque<Proposal>>,
    /// Most proposals waiting: the scanner pauses while the planner catches up.
    cap: usize,
    /// The partition-cleanup settings [`judge`] runs `partition_dead` with:
    /// the age in seconds, and the node's floor of a queue's dedup window,
    /// which bounds the age from below ([`maintenance::idle_cutoff`]).
    cleanup_enabled: bool,
    cleanup_s: i64,
    txn_window_min_s: i64,
    pub(crate) visited: AtomicU64,
    pub(crate) proposed: AtomicU64,
    pub(crate) planned: AtomicU64,
    pub(crate) dropped: AtomicU64,
    pub(crate) rounds: AtomicU64,
}

impl ScanShared {
    pub(crate) fn new(cfg: &maintenance::Config) -> Arc<ScanShared> {
        Arc::new(ScanShared {
            leading: AtomicBool::new(false),
            leaderships: AtomicU64::new(0),
            stop: AtomicBool::new(false),
            queue: Mutex::new(VecDeque::new()),
            cap: 8 * TAKE_PER_CYCLE,
            cleanup_enabled: cfg.partition_cleanup_enabled,
            cleanup_s: cfg.partition_cleanup_s,
            txn_window_min_s: cfg.txn_window_min_s,
            visited: AtomicU64::new(0),
            proposed: AtomicU64::new(0),
            planned: AtomicU64::new(0),
            dropped: AtomicU64::new(0),
            rounds: AtomicU64::new(0),
        })
    }

    /// Open or close the scan with the batcher's planning gate. Closing drops
    /// what is queued: a follower plans nothing, and a later leadership scans
    /// again from its own committed state.
    pub(crate) fn set_leading(&self, on: bool) {
        // The count moves BEFORE the gate opens, so a scanner that sees the
        // gate open sees the new leadership too: counted after, a scanner
        // between the two started a round under the old count, then a second
        // one at once under the new. (One caller: the batcher's driver.)
        if on && !self.leading.load(Ordering::Acquire) {
            self.leaderships.fetch_add(1, Ordering::AcqRel);
        }
        self.leading.store(on, Ordering::Release);
        if !on {
            self.lock().clear();
        }
    }

    pub(crate) fn stop(&self) {
        self.stop.store(true, Ordering::Release);
    }

    pub(crate) fn queued(&self) -> usize {
        self.lock().len()
    }

    /// Up to `max` proposals, oldest first.
    pub(crate) fn take(&self, max: usize) -> Vec<Proposal> {
        let mut q = self.lock();
        let n = max.min(q.len());
        q.drain(..n).collect()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, VecDeque<Proposal>> {
        self.queue
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

/// Start the scanner thread for this batcher's store. It runs until
/// [`ScanShared::stop`], walking only while [`ScanShared::set_leading`] is on,
/// a round at most every `every` (the maintenance interval, [`round_wait`]).
pub(crate) fn spawn<S: Store + Send + Sync + 'static>(
    store: Arc<S>,
    cfg: maintenance::Config,
    scan: ScanConfig,
    every: Duration,
    shared: Arc<ScanShared>,
) -> std::io::Result<()> {
    std::thread::Builder::new()
        .name("queen-rsm-retscan".into())
        .spawn(move || run(store, cfg, scan, every, shared))
        .map(|_| ())
}

/// How long the scanner waits before it starts a round: rounds begin at most
/// `every` apart (`last`: when the previous one of this leadership began), so
/// a store smaller than a slice is walked once per maintenance interval, not
/// once per slice pace. A round that ran longer than `every` is followed at
/// once (the wait is zero), and a leadership's first round (`last` = `None`)
/// starts at once.
pub(crate) fn round_wait(last: Option<Instant>, now: Instant, every: Duration) -> Duration {
    last.map_or(Duration::ZERO, |began| {
        (began + every).saturating_duration_since(now)
    })
}

/// The steps a round is spread over when the store is small enough to be
/// walked in less than the interval ([`spread`]).
const ROUND_STEPS: u32 = 100;

/// The slice and the pace of the next step of a round, from the size of the
/// last finished round: a store that could be walked in a fraction of the
/// interval is walked over the whole of it, in [`ROUND_STEPS`] equal steps.
///
/// Why: a round over a small store used to be one slice. Every partition's
/// watermark then reached the planner together, once an interval, and went
/// into one entry: with 1,000 partitions at a million messages a second that
/// entry retired 50,000 rows, and apply did nothing else while it did (the
/// rows of five seconds, deleted in one go, every five seconds). Spread over
/// the interval, an entry carries the watermarks of ten partitions. A store
/// too big for that (the walk at `per_s` already takes the interval or more),
/// a first round, and an interval too short to be cut in steps keep the full
/// slice at the `per_s` pace.
pub(crate) fn spread(
    last_round: u64,
    every: Duration,
    full_slice: usize,
    per_s: u64,
) -> (usize, Duration) {
    let per_s = per_s.max(1) as f64;
    let full_pace = Duration::from_secs_f64(full_slice as f64 / per_s);
    let step = every / ROUND_STEPS;
    if last_round == 0 || step <= full_pace {
        return (full_slice, full_pace);
    }
    let slice = last_round.div_ceil(u64::from(ROUND_STEPS)).max(1);
    if slice >= full_slice as u64 {
        return (full_slice, full_pace);
    }
    let slice = slice as usize;
    (
        slice,
        step.max(Duration::from_secs_f64(slice as f64 / per_s)),
    )
}

/// How often a scanner with nothing to do looks again: at the stop flag, the
/// leadership gate, room in the queue, and the next round's start.
const IDLE_POLL: Duration = Duration::from_millis(100);

/// How long after a full step a hot partition is judged again: time for the
/// step to be planned, committed and applied, so the next judgment starts
/// where it ended (one that comes early proposes the same step, which the
/// planner drops).
const HOT_DELAY: Duration = Duration::from_millis(40);

/// The most hot partitions remembered; past it the rounds alone carry on.
const HOT_MAX: usize = 65_536;

/// The `txns` rows' walk reads RAM: it may look at this many times the
/// partitions a second the partition rows' walk does (and never takes more
/// than half of a core).
const TXNS_PACE: u64 = 20;

/// One of the two walks of a round ([`Dues::step_txns`], [`Dues::step_rows`]):
/// its pace, and where it is in its round.
struct Walk {
    per_s: u64,
    /// It has a round to finish.
    on: bool,
    next_at: Instant,
    /// What its last finished round looked at (0: none yet): the next one is
    /// spread over the interval by it ([`spread`]).
    last_size: u64,
    visited: u64,
    proposed: u64,
    began: Instant,
}

impl Walk {
    fn new(per_s: u64) -> Walk {
        let now = Instant::now();
        Walk {
            per_s,
            on: false,
            next_at: now,
            last_size: 0,
            visited: 0,
            proposed: 0,
            began: now,
        }
    }

    /// Begin a round, unless the last one is still walked.
    fn begin(&mut self, now: Instant) {
        if !self.on {
            *self = Walk {
                on: true,
                last_size: self.last_size,
                ..Walk::new(self.per_s)
            };
            self.next_at = now;
        }
    }

    /// The slice and the pace of its next step. Paced from the bigger of the
    /// last finished round and what this round has visited so far: with the
    /// last round alone, partitions created faster than a step's share of it
    /// kept a round from ever ending (2026-10-23: 1k new partitions/s, 594k
    /// partitions, no round finished, +120 MB/min). A leadership's first round
    /// keeps the full pace (`last_size` 0).
    fn step(&self, every: Duration, full_slice: usize) -> (usize, Duration) {
        let basis = if self.last_size == 0 {
            0
        } else {
            self.last_size.max(self.visited)
        };
        spread(basis, every, full_slice, self.per_s)
    }
}

/// The scanner's loop: [`Dues`] says what each round looks at.
fn run<S: Store>(
    store: Arc<S>,
    cfg: maintenance::Config,
    scan: ScanConfig,
    every: Duration,
    shared: Arc<ScanShared>,
) {
    let full_slice = scan.slice.max(1);
    let pace = Pace::new(every, scan.per_s);
    let mut dues = Dues::default();
    // The round gate: when this leadership's last round began (`None` before
    // its first), and which leadership that was.
    let mut last_round: Option<Instant> = None;
    let mut leadership = shared.leaderships.load(Ordering::Acquire);
    let mut txns = Walk::new(scan.per_s.saturating_mul(TXNS_PACE));
    let mut rows = Walk::new(scan.per_s);
    // Partitions whose last step stopped at its row limit, and when each is
    // due again ([`HOT_DELAY`] after the step was proposed). One step moves at
    // most `row_limit` rows, and a round visits a partition once: without
    // this a partition written faster than `row_limit` rows per round would
    // never catch up, and its rows would pile up in RAM.
    let mut hot: VecDeque<(Pid, Instant)> = VecDeque::new();
    while !shared.stop.load(Ordering::Acquire) {
        if !shared.leading.load(Ordering::Acquire) {
            hot.clear();
            std::thread::sleep(IDLE_POLL);
            continue;
        }
        if shared.queued() + full_slice > shared.cap {
            std::thread::sleep(IDLE_POLL);
            continue;
        }
        // After the gate: the count it was opened under is visible
        // ([`ScanShared::set_leading`]).
        let now_leadership = shared.leaderships.load(Ordering::Acquire);
        if now_leadership != leadership {
            leadership = now_leadership;
            last_round = None;
            // A leadership's first round is walked at the full pace, not
            // spread over an interval that has not begun, and knows nothing
            // of what an earlier one saw.
            dues = Dues::default();
            txns = Walk::new(txns.per_s);
            rows = Walk::new(rows.per_s);
            hot.clear();
        }
        // The hot partitions that are due, before the round's next slice.
        let now = Instant::now();
        let mut due: Vec<Pid> = Vec::new();
        while due.len() < full_slice && hot.front().is_some_and(|(_, at)| *at <= now) {
            due.push(hot.pop_front().expect("front").0);
        }
        if !due.is_empty() {
            let result = store.read(|r| {
                let now_us = wall_now_us().max(r.last_now_us()?);
                maintenance::scan_pids(r, now_us, &cfg, &due)
            });
            match result {
                Ok(found) => {
                    shared
                        .proposed
                        .fetch_add(found.proposals.len() as u64, Ordering::Relaxed);
                    if !found.proposals.is_empty() && shared.leading.load(Ordering::Acquire) {
                        shared.lock().extend(found.proposals);
                    }
                    let again = Instant::now() + HOT_DELAY;
                    hot.extend(found.more.into_iter().map(|pid| (pid, again)));
                }
                Err(e) => {
                    tracing::warn!(target: "rsm", error = %e, "rsm retention scan (hot partitions) failed");
                }
            }
        }
        // A round: both walks, each when its last round is over. The rows'
        // walk of a big store outlives the interval; the `txns` rows' does
        // not wait for it.
        if round_wait(last_round, Instant::now(), every).is_zero() && !(txns.on && rows.on) {
            dues.arrived(store.take_arrivals());
            if let Err(e) = store.read(|r| dues.refresh_queues(r, &cfg)) {
                tracing::warn!(target: "rsm", error = %e, "rsm retention scan failed; retrying");
                std::thread::sleep(Duration::from_secs(1));
                continue;
            }
            let now = Instant::now();
            last_round = Some(now);
            txns.begin(now);
            rows.begin(now);
        }
        let mut failed = false;
        for (walk, is_rows) in [(&mut txns, false), (&mut rows, true)] {
            let started = Instant::now();
            if !walk.on || walk.next_at > started {
                continue;
            }
            let (slice, wait) = walk.step(every, full_slice);
            let result = store.read(|r| {
                // The RSM clock: this node's wall clock, never behind the last
                // applied entry's (D5), as the planner's.
                let now_us = wall_now_us().max(r.last_now_us()?);
                if is_rows {
                    dues.step_rows(r, now_us, &cfg, pace, slice)
                } else {
                    dues.step_txns(r, now_us, &cfg, pace, slice)
                }
            });
            let found = match result {
                Ok(found) => found,
                Err(e) => {
                    tracing::warn!(target: "rsm", error = %e, "rsm retention scan failed; retrying");
                    failed = true;
                    break;
                }
            };
            let took = started.elapsed();
            walk.next_at = started + if is_rows { wait } else { wait.max(took * 2) };
            walk.visited += found.visited as u64;
            walk.proposed += found.proposals.len() as u64;
            shared
                .visited
                .fetch_add(found.visited as u64, Ordering::Relaxed);
            shared
                .proposed
                .fetch_add(found.proposals.len() as u64, Ordering::Relaxed);
            if !found.proposals.is_empty() && shared.leading.load(Ordering::Acquire) {
                shared.lock().extend(found.proposals);
            }
            if hot.len() < HOT_MAX {
                let again = Instant::now() + HOT_DELAY;
                hot.extend(found.more.iter().map(|pid| (*pid, again)));
            }
            if found.done {
                walk.on = false;
                walk.last_size = walk.visited;
                // A small store finishes a round in a few ms: only a big
                // or slow round is worth a line. `secs` is the walk, from
                // the round's first slice to its last.
                let secs = walk.began.elapsed().as_secs_f64();
                if walk.visited >= 100_000 || secs >= 10.0 {
                    tracing::info!(
                        target: "rsm",
                        walk = if is_rows { "partitions" } else { "txns" },
                        partitions = walk.visited,
                        of = dues.partitions(),
                        proposals = walk.proposed,
                        secs,
                        "rsm retention scan round",
                    );
                }
                if is_rows {
                    shared.rounds.fetch_add(1, Ordering::Relaxed);
                }
            }
        }
        if failed {
            // Whatever the step was in the middle of is looked at afresh.
            dues = Dues::default();
            std::thread::sleep(Duration::from_secs(1));
            continue;
        }
        // Until the next step, hot partition or round is due.
        let now = Instant::now();
        let wait = [&txns, &rows]
            .into_iter()
            .filter(|w| w.on)
            .map(|w| w.next_at.saturating_duration_since(now))
            .chain(hot.front().map(|(_, at)| at.saturating_duration_since(now)))
            .chain((!txns.on || !rows.on).then(|| round_wait(last_round, now, every)))
            .min()
            .unwrap_or(IDLE_POLL)
            .min(IDLE_POLL);
        if !wait.is_zero() {
            std::thread::sleep(wait);
        }
    }
}

fn wall_now_us() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_micros() as i64)
        .unwrap_or(0)
}

/// The effects to plan for `proposals`, judged again against committed state
/// (`r`) and every entry in flight or planned earlier this cycle (`ov`), and
/// how many were dropped. See the module doc for the two rules.
pub(crate) fn judge<R: Reads + ?Sized>(
    r: &R,
    ov: &Overlay,
    now_us: i64,
    scan: &ScanShared,
    proposals: &[Proposal],
) -> Result<(Vec<Effect>, usize)> {
    let mut effects = Vec::new();
    let mut dropped = 0usize;
    let mut seen: HashSet<Pid> = HashSet::with_capacity(proposals.len());
    for p in proposals {
        let pid = p.pid();
        // One effect per partition per entry: a second one would be judged
        // against state that does not hold the first yet.
        if !seen.insert(pid) || r.garbage(pid)?.is_some() {
            dropped += 1;
            continue;
        }
        let Some(part) = r.partition(pid)? else {
            dropped += 1;
            continue;
        };
        let Some(in_flight) = ov.retention_view(pid, &part.tenant, &part.queue) else {
            dropped += 1;
            continue;
        };
        match *p {
            Proposal::Watermark {
                log_start,
                txns_start,
                rows,
                ..
            } => {
                // The rows of a version-1 watermark in flight follow its
                // hash-list watermark (apply's rule).
                let committed_rows = part.rows_start.max(part.txns_start);
                let (cur_log, cur_txns, cur_rows) = match in_flight {
                    Some((log, txns, rows)) => {
                        (log, txns, rows.unwrap_or(committed_rows).max(txns))
                    }
                    None => (part.log_start, part.txns_start, committed_rows),
                };
                let log = log_start.max(cur_log);
                match rows {
                    None => {
                        let txns = txns_start.max(cur_txns).min(log);
                        if log > cur_log || txns > cur_txns {
                            effects.push(Effect::Watermark {
                                pid,
                                log_start: log,
                                txns_start: txns,
                                rows: None,
                            });
                        } else {
                            dropped += 1;
                        }
                    }
                    Some(m) => {
                        let rows_start = m.rows_start.max(cur_rows);
                        let txns = txns_start.max(cur_txns).min(log).min(rows_start);
                        if log > cur_log || txns > cur_txns || rows_start > cur_rows {
                            effects.push(Effect::Watermark {
                                pid,
                                log_start: log,
                                txns_start: txns,
                                rows: Some(crate::rsm::effect::RowsMark {
                                    rows_start,
                                    // The stamp the scanner read belongs to
                                    // ITS log target: another one in flight
                                    // makes it somebody else's frame.
                                    oldest_live_at_us: m
                                        .oldest_live_at_us
                                        .filter(|_| log == log_start),
                                }),
                            });
                        } else {
                            dropped += 1;
                        }
                    }
                }
            }
            Proposal::Delete { .. } => {
                // Not inside the queue's dedup window, as in the walk; a
                // partition whose queue row is gone has the node's floor.
                let dead = scan.cleanup_enabled && !ov.touches_partition(pid) && {
                    let window_s = r
                        .queue(&part.tenant, &part.queue)?
                        .map_or(0, |q| q.dedup_window_seconds);
                    let txns_cut =
                        maintenance::txns_cutoff(now_us, scan.txn_window_min_s, window_s);
                    let cutoff = maintenance::idle_cutoff(now_us, scan.cleanup_s, txns_cut);
                    maintenance::partition_dead(r, pid, &part, cutoff, now_us)?
                };
                if dead {
                    effects.push(Effect::PartitionDelete { pid });
                } else {
                    dropped += 1;
                }
            }
        }
    }
    scan.planned
        .fetch_add(effects.len() as u64, Ordering::Relaxed);
    scan.dropped.fetch_add(dropped as u64, Ordering::Relaxed);
    Ok((effects, dropped))
}
