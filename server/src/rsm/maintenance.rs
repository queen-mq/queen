//! Leader-only Phase-2 maintenance planning.
//!
//! The clock is supplied by the batcher and every result is an ordinary
//! replicated effect. Nothing in this module mutates the store: followers run
//! the same deterministic apply path as for client commands.

use crate::rsm::dedup::TxnsRow;
use crate::rsm::effect::{Effect, Pid, RowsMark};
use crate::rsm::qlog::set::QLogReader;
use crate::rsm::store::keys;
use crate::rsm::store::rows;
use crate::rsm::store::{Keyspace, Reads, Result, StoreError, TypedReads};

#[derive(Clone, Debug)]
pub struct Config {
    /// Maximum append/garbage rows considered in one entry.
    pub row_limit: usize,
    pub trace_retention_s: i64,
    pub partition_cleanup_enabled: bool,
    /// How long a partition goes unwritten before the cleanup may delete it,
    /// in seconds ([`cleanup_age_s`]: `PARTITION_CLEANUP_SECONDS`, else
    /// `PARTITION_CLEANUP_DAYS`). Never less than its queue's dedup window
    /// ([`idle_cutoff`]).
    pub partition_cleanup_s: i64,
    /// `QUEEN_RAFT_RETENTION_VISIT` (default 8192): partitions of ONE queue a
    /// pass visits at most. The walk resumes where the last pass stopped
    /// ([`Config::walk`]) and wraps, so a queue with more partitions is swept
    /// over several passes. `row_limit` bounds the work a pass FINDS; this
    /// bounds the partitions it LOOKS AT — without it every pass read every
    /// partition's rows on the planning thread (1M partitions: a pause of
    /// hundreds of ms every 5 s, push p99 416 ms against 55 ms without).
    pub visit_cap: usize,
    /// Where each queue's walk resumes, `(tenant, queue)` -> first pid of the
    /// next pass. Leader-local and advisory: it only orders which partitions a
    /// pass looks at first; every effect is still judged from committed state.
    pub walk: std::sync::Arc<std::sync::Mutex<std::collections::HashMap<(String, String), Pid>>>,
    /// `QUEEN_RAFT_RETENTION_VISIT_TOTAL` (default 4096): partitions a pass
    /// looks at over ALL queues. `visit_cap` bounds one queue; with it alone a
    /// pass over 1,000 queues of 10 partitions judged all 10,000 in one cycle
    /// (13.7% of the planning thread at 1M msg/s, 2026-09-29). A pass that
    /// runs out resumes at the next queue ([`Config::walk_queue`]).
    pub visit_total: usize,
    /// The queue the next pass starts at, `None` = the first.
    pub walk_queue: std::sync::Arc<std::sync::Mutex<Option<(String, String)>>>,
    /// `QUEEN_RAFT_TXN_WINDOW_MIN_S` (default 900): the least time a message's
    /// hash list — and so its queue-log record — is kept, however short the
    /// queue's dedup window. The physical reclaim of a queue log follows this
    /// watermark, so nothing is freed before it.
    pub txn_window_min_s: i64,
    /// Walk the partitions here, on the planning thread (the old way). Off
    /// when the background scanner ([`crate::rsm::retention_scan`]) walks them:
    /// then [`plan`] keeps only the garbage and trace steps.
    pub partition_walk: bool,
    /// The node's trace environment (`<data_dir>/traces`, `rsm/traces.rs`),
    /// looked up in the process's registry when a step is planned. `None`
    /// (a batcher without a facade): only the legacy RAM traces are judged.
    pub traces_dir: Option<std::path::PathBuf>,
    /// `QUEEN_RAFT_TRACE_TRIM_LIMIT` (default 512): the most traces one
    /// `TraceTrim` deletes from each of the legacy RAM keyspaces and the trace
    /// environment. It travels in the effect, so every node deletes the same
    /// rows; more due than this sets [`Planned::more`] and the next step runs
    /// at once.
    pub trace_trim_limit: usize,
    /// `QUEEN_RAFT_ROWS_WINDOW` (default on): where the cluster reads
    /// catalogue version 6, a partition's `txns` rows leave the store when
    /// they leave the queue's txns window, whether or not their messages are
    /// still retained ([`Cutoffs::rows_past_log`]). Off: rows keep following
    /// `log_start`, as before version 6, so a queue holds one row in RAM per
    /// retained push.
    pub rows_window: bool,
    /// This node's queue-log reader: where retention finds the appends of
    /// messages that have no row any more (`[log_start, rows_start)`). `None`
    /// (a batcher without a facade): rows are never let past `log_start` by
    /// this leader, and such messages are not judged.
    pub qlog: Option<QLogReader>,
    /// The dead-letter caps per queue ([`DlqCaps`]): past them the oldest
    /// dead letters are deleted, at most [`DLQ_DELETES_PER_PASS`] a pass
    /// ([`plan_dlq_caps`]). Off in `Default`; the batcher's environment
    /// config reads them ([`DlqCaps::from_env`]).
    pub dlq: DlqCaps,
    /// Where the dead-letter walk resumes, and the dead letters it planned
    /// lately. Leader-local and advisory, like [`Config::walk`].
    pub dlq_walk: std::sync::Arc<std::sync::Mutex<DlqWalk>>,
    /// `QUEEN_STREAMS_STATE_TTL_S` (0 = off, the default): a streams state
    /// cell not updated for this long is deleted, at most
    /// [`STREAMS_TTL_DELETES_PER_PASS`] a pass ([`plan_streams_state_ttl`]).
    pub streams_state_ttl_s: i64,
    /// Where the streams-state walk resumes (`None`: at the first cell).
    pub streams_walk: std::sync::Arc<std::sync::Mutex<Option<Vec<u8>>>>,
}

/// Dead letters kept per queue. Each is a full copy of its message's payload,
/// in RAM on every node and reloaded at boot, and until these caps nothing but
/// an admin delete removed one: a consumer that failed every message filled the
/// nodes' memory at its failure rate. `0` turns a cap off.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DlqCaps {
    /// `QUEEN_DLQ_MAX_ROWS_PER_QUEUE` (default 100,000).
    pub max_rows: u64,
    /// `QUEEN_DLQ_MAX_BYTES_PER_QUEUE` (default 1 GiB), estimated from the
    /// average size of the queue's oldest dead letters, and never more than
    /// every dead letter holds together.
    pub max_bytes: u64,
    /// `QUEEN_DLQ_MAX_AGE_S` (default 1,209,600 = 14 days).
    pub max_age_s: i64,
}

impl DlqCaps {
    /// The caps from the environment, read once per process.
    pub fn from_env() -> DlqCaps {
        static V: std::sync::OnceLock<DlqCaps> = std::sync::OnceLock::new();
        *V.get_or_init(|| {
            use crate::config::env_u64;
            DlqCaps {
                max_rows: env_u64("QUEEN_DLQ_MAX_ROWS_PER_QUEUE").unwrap_or(100_000),
                max_bytes: env_u64("QUEEN_DLQ_MAX_BYTES_PER_QUEUE").unwrap_or(1 << 30),
                max_age_s: env_u64("QUEEN_DLQ_MAX_AGE_S")
                    .unwrap_or(1_209_600)
                    .min(i64::MAX as u64 / 1_000_000) as i64,
            }
        })
    }

    fn on(&self) -> bool {
        self.max_rows > 0 || self.max_bytes > 0 || self.max_age_s > 0
    }
}

/// The dead-letter walk's leader-local state ([`plan_dlq_caps`]).
#[derive(Debug, Default)]
pub struct DlqWalk {
    /// The key the next pass starts at (empty: the first queue).
    from: Vec<u8>,
    /// Dead letters this leader planned to delete lately, and when: a pass
    /// that runs before their entry is applied steps over them instead of
    /// planning them twice, and counts them as gone.
    recent: std::collections::HashMap<[u8; 16], i64>,
    /// Deletes planned since the last log line: `(past a count or byte cap,
    /// past the age cap)`, and when that line was written.
    unlogged: (u64, u64),
    logged_at_us: i64,
}

/// `QUEEN_STREAMS_STATE_TTL_S` (default 0 = off), read once per process.
pub fn streams_state_ttl_s() -> i64 {
    static V: std::sync::OnceLock<i64> = std::sync::OnceLock::new();
    *V.get_or_init(|| {
        crate::config::env_int("QUEEN_STREAMS_STATE_TTL_S", 0).clamp(0, i64::MAX / 1_000_000)
    })
}

/// `QUEEN_MAX_DEDUP_WINDOW_S` (default 604,800 = 7 days): the longest dedup
/// window maintenance honours, whatever a queue was configured with. A window
/// of years kept every push's row, and every idle partition, for years.
pub fn max_dedup_window_s() -> i64 {
    static V: std::sync::OnceLock<i64> = std::sync::OnceLock::new();
    *V.get_or_init(|| crate::config::env_positive("QUEEN_MAX_DEDUP_WINDOW_S", 604_800))
}

/// The cleanup age when neither setting is given: 30 days.
pub const DEFAULT_PARTITION_CLEANUP_S: i64 = 30 * 86_400;

/// The shortest cleanup age `PARTITION_CLEANUP_SECONDS` takes.
pub const MIN_PARTITION_CLEANUP_S: i64 = 60;

/// The cleanup age from its two settings: `PARTITION_CLEANUP_SECONDS` unless it
/// is unset or 0 (at least [`MIN_PARTITION_CLEANUP_S`]), else
/// `PARTITION_CLEANUP_DAYS` unless it is unset or 0, else
/// [`DEFAULT_PARTITION_CLEANUP_S`].
pub fn cleanup_age_s(seconds: Option<u64>, days: Option<u64>) -> i64 {
    let positive = |v: Option<u64>| v.and_then(|v| i64::try_from(v).ok()).filter(|v| *v > 0);
    match (positive(seconds), positive(days)) {
        (Some(s), _) => s.max(MIN_PARTITION_CLEANUP_S),
        (None, Some(d)) => d.saturating_mul(86_400),
        (None, None) => DEFAULT_PARTITION_CLEANUP_S,
    }
}

/// A queue's txns cutoff: how long a push keeps its row, and so its hashes —
/// its dedup window (`dedup_window_s`), never under the node's floor
/// (`txn_window_min_s`).
pub(crate) fn txns_cutoff(now_us: i64, txn_window_min_s: i64, dedup_window_s: i32) -> i64 {
    // Clamped at use, so queues configured before the ceiling existed are
    // held to it too ([`max_dedup_window_s`]).
    let window_s = i64::from(dedup_window_s)
        .min(max_dedup_window_s())
        .max(txn_window_min_s.max(0));
    now_us.saturating_sub(window_s.saturating_mul(1_000_000))
}

/// The newest write an idle partition may have had and still be deleted: the
/// cleanup age ago, and never inside its queue's dedup window (`txns_cut`,
/// [`txns_cutoff`]). The partition's rows hold the hashes a repeated push is
/// checked against; deleted inside the window, a retried push would be
/// stored twice.
pub(crate) fn idle_cutoff(now_us: i64, cleanup_s: i64, txns_cut: i64) -> i64 {
    now_us
        .saturating_sub(
            cleanup_s
                .max(MIN_PARTITION_CLEANUP_S)
                .saturating_mul(1_000_000),
        )
        .min(txns_cut)
}

impl Default for Config {
    fn default() -> Self {
        Self {
            row_limit: 1_000,
            trace_retention_s: 7 * 24 * 60 * 60,
            partition_cleanup_enabled: true,
            partition_cleanup_s: DEFAULT_PARTITION_CLEANUP_S,
            visit_cap: 8_192,
            walk: Default::default(),
            visit_total: 4_096,
            walk_queue: Default::default(),
            txn_window_min_s: 900,
            partition_walk: true,
            traces_dir: None,
            trace_trim_limit: 512,
            rows_window: true,
            qlog: None,
            dlq: DlqCaps::default(),
            dlq_walk: Default::default(),
            streams_state_ttl_s: 0,
            streams_walk: Default::default(),
        }
    }
}

#[derive(Default)]
pub struct Planned {
    pub effects: Vec<Effect>,
    /// More bounded garbage work is known to remain and should run without
    /// waiting for the next periodic tick.
    pub more: bool,
}

/// Reclaim sealed queue-log files made dead by already-committed txns
/// watermarks. This is intentionally node-local: the positions and file
/// boundaries differ per replica. It runs from the blocking maintenance
/// cycle, never on a Tokio worker, and is safe to repeat after a crash.
///
/// Per file: a pass judges sealed files one at a time and looks up only the
/// partitions that have records in them ([`QLogReader::reclaim_log`]). It used
/// to read EVERY partition row on every pass to build each log's watermark
/// map: about 0.5 µs a partition, so ~0.5 s a pass at 1M partitions and 4-5 s
/// at 10M, repeated every 5 s on every node whatever the files held.
pub fn reclaim_qlogs<R: Reads + ?Sized>(r: &R, qlogs: &QLogReader) -> Result<usize> {
    let mut known = PassRows::default();
    // Shared with the lookup closure, which outlives one `reclaim_log` call.
    let failed: std::cell::RefCell<Option<StoreError>> = std::cell::RefCell::new(None);

    let mut logs = qlogs.log_ids();
    logs.sort_unstable();
    let cursor = qlogs.reclaim_queue_cursor();
    let split = logs.partition_point(|id| *id < cursor);
    logs.rotate_left(split);

    // A bounded pass: up to `RECLAIM_EXAMINE_PER_PASS` sealed files judged and
    // `RECLAIM_LOOKUPS_PER_PASS` partitions looked up, every dead file
    // unlinked (cheap), but at most ONE copy-forward rewrite (it can touch tens
    // of MiB), all within `RECLAIM_PASS_BUDGET`. A file's judging resumes where
    // the last pass stopped, so a big file is judged over several passes.
    //
    // While the last pass left work (it ran out of budget, or rewrote a file
    // and may find more), every bound is `QUEEN_QLOG_RECLAIM_BOOST` times
    // bigger, rewrites included. A shared log mixing queues that die within
    // the hour with queues kept for days has no file that ever dies whole: it
    // is reclaimed only by rewrites, and one a pass fell behind its writes
    // (prod, 2026-10-22: about 1 file a minute reclaimed against 3 of 65 MB
    // written, 83 GB dead in one shard). Judging and the copy happen off the
    // log's write lock, so a bigger pass costs background CPU and reads, not
    // append latency.
    let boost = if qlogs.reclaim_backlog() {
        reclaim_boost()
    } else {
        1
    };
    let mut budget = crate::rsm::qlog::set::ReclaimBudget {
        files: RECLAIM_EXAMINE_PER_PASS * boost,
        lookups: RECLAIM_LOOKUPS_PER_PASS * boost,
        deadline: std::time::Instant::now() + RECLAIM_PASS_BUDGET * boost as u32,
        rewrites: boost,
        rewrite_grace: reclaim_rewrite_grace(),
    };
    let mut removed = 0usize;
    let mut backlog = false;
    for log_id in logs {
        if budget.spent() {
            backlog = true;
            break;
        }
        // The log that holds a partition's records is its lane's log of its
        // queue. A record in any other log is dead: the key must be exactly
        // the log the writer routed the partition to.
        let mut live_start = |pid: u64| -> std::io::Result<Option<u64>> {
            let at = known.get_or_read(pid, || match r.partition(pid) {
                Ok(row) => Ok(row.map(|row| {
                    let queue_id = QLogReader::queue_id_of(&row.tenant, &row.queue);
                    (qlogs.log_id_for(queue_id, pid), row.txns_start)
                })),
                Err(e) => {
                    *failed.borrow_mut() = Some(e);
                    Err(std::io::Error::other("partition read failed"))
                }
            })?;
            Ok(at.and_then(|(log, start)| (log == log_id).then_some(start)))
        };
        // One rewrite a call: call again while this log rewrote a file and the
        // pass may do more.
        loop {
            let progress = qlogs.reclaim_log(log_id, &mut live_start, &mut budget);
            if let Some(e) = failed.borrow_mut().take() {
                return Err(e);
            }
            let progress = progress.map_err(|e| StoreError::Io(format!("qlog retention: {e}")))?;
            removed += progress.changed;
            backlog |= progress.more || progress.compacted > 0;
            if progress.compacted == 0 || budget.rewrites == 0 || budget.spent() {
                break;
            }
        }
        qlogs.advance_reclaim_queue_cursor(log_id);
    }
    qlogs.set_reclaim_backlog(backlog);
    Ok(removed)
}

/// The partition rows one retention pass found: pid -> (the log its records go
/// to, its `txns_start`). One store read per pid per pass, shared by every file
/// and log ([`reclaim_qlogs`]).
///
/// Only a row found is kept. No row usually means the partition is gone for
/// good, but it can also mean its entry is not applied yet: the active file
/// holds records ahead of apply, and the pass looks at it too
/// (`QLogReader::judge_active`). Kept, that answer would outlive its moment:
/// after a rewrite a boosted pass lists the log's sealed files again, by then
/// the file may be sealed and under the recovery floor, and its records would
/// be judged dead for good. So a missing row is read again each time.
#[derive(Default)]
pub(crate) struct PassRows(std::collections::HashMap<Pid, (u64, u64)>);

impl PassRows {
    /// The row of `pid`: from this pass's finds, else from `read`.
    pub(crate) fn get_or_read<E>(
        &mut self,
        pid: Pid,
        read: impl FnOnce() -> std::result::Result<Option<(u64, u64)>, E>,
    ) -> std::result::Result<Option<(u64, u64)>, E> {
        if let Some(at) = self.0.get(&pid) {
            return Ok(Some(*at));
        }
        let at = read()?;
        if let Some(at) = at {
            self.0.insert(pid, at);
        }
        Ok(at)
    }
}

/// `QUEEN_QLOG_RECLAIM_BOOST` (default 4, 1 to 64; 1 turns it off): how many
/// times bigger a retention pass is, rewrites included, while the last pass
/// left work ([`reclaim_qlogs`]).
fn reclaim_boost() -> usize {
    static BOOST: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *BOOST.get_or_init(|| {
        crate::config::env_usize("QUEEN_QLOG_RECLAIM_BOOST").map_or(4, |b| b.clamp(1, 64))
    })
}

/// The most sealed queue-log files one retention pass judges.
const RECLAIM_EXAMINE_PER_PASS: usize = 256;

/// `QUEEN_QLOG_REWRITE_GRACE_MS` (default 60,000): how long a queue-log file
/// must stay worth rewriting before retention copies its live records forward
/// ([`crate::rsm::qlog::set::ReclaimBudget::rewrite_grace`]). `0` copies as
/// soon as a file is worth it (before 2026-12-18). Cost of the default: a file
/// mixed for good gives its dead bytes back one minute later.
fn reclaim_rewrite_grace() -> std::time::Duration {
    static GRACE: std::sync::OnceLock<std::time::Duration> = std::sync::OnceLock::new();
    *GRACE.get_or_init(|| {
        std::time::Duration::from_millis(
            crate::config::env_u64("QUEEN_QLOG_REWRITE_GRACE_MS").unwrap_or(60_000),
        )
    })
}

/// The most partitions one retention pass looks up (one per partition run in a
/// judged file; a file bigger than this is judged over several passes).
const RECLAIM_LOOKUPS_PER_PASS: usize = 262_144;

/// The wall time one retention pass may take before it stops looking.
const RECLAIM_PASS_BUDGET: std::time::Duration = std::time::Duration::from_millis(200);

pub fn plan<R: Reads + ?Sized>(r: &R, now_us: i64, cfg: &Config) -> Result<Planned> {
    let mut out = Planned::default();
    let mut budget = cfg.row_limit.max(1);

    // Resume deletes that survived a crash/restart or an endpoint deadline.
    // One effect per marker preserves its exact scope (especially group
    // deletes, which must never widen to a queue delete).
    let mut garbage = Vec::new();
    r.scan_raw(
        Keyspace::Garbage,
        &[],
        &[],
        budget + 1,
        &mut |key, value| {
            if let (Some(pid), Ok(row)) = (keys::pid_of(key), rows::garbage_decode(value)) {
                garbage.push((pid, row.scope));
            }
            true
        },
    )?;
    out.more = garbage.len() > budget;
    garbage.truncate(budget);
    for (pid, scope) in garbage {
        out.effects.push(Effect::DeleteChunk {
            pids: vec![pid],
            scope,
            resume: Vec::new(),
            limit: cfg.row_limit.max(1).min(u32::MAX as usize) as u32,
        });
        budget = budget.saturating_sub(1);
    }

    let mut queues = Vec::new();
    // The queue keyspace has no all-tenants typed iterator. Decode its
    // self-delimiting key and retain the config row. Only for the walk: with
    // the background scanner on, decoding every queue row here every pass was
    // pure cost on the planning thread (1M queues: about 1 s a pass).
    let mut bad_queue = false;
    if cfg.partition_walk {
        r.scan_raw(Keyspace::Queues, &[], &[], usize::MAX, &mut |key, value| {
            let parsed = (|| {
                let (tenant, at) = keys::read_name(key, 0)?;
                let (queue, end) = keys::read_name(key, at)?;
                (end == key.len()).then_some((tenant, queue))
            })();
            match (parsed, rows::queue_decode(value)) {
                (Some((tenant, queue)), Ok(config)) => {
                    queues.push((tenant, queue, config));
                    true
                }
                _ => {
                    bad_queue = true;
                    false
                }
            }
        })?;
    }
    if bad_queue {
        return Err(crate::rsm::store::StoreError::corrupt(
            Keyspace::Queues,
            "queue row",
        ));
    }

    let queues = if cfg.partition_walk {
        queues
    } else {
        Vec::new()
    };
    let resume = cfg.walk_queue.lock().expect("retention walk").take();
    let mut visits_left = cfg.visit_total.max(1);
    let mut stopped_at: Option<(String, String)> = None;
    for (tenant, queue, qcfg) in queues {
        if resume
            .as_ref()
            .is_some_and(|(t, q)| (tenant.as_str(), queue.as_str()) < (t.as_str(), q.as_str()))
        {
            continue;
        }
        if budget == 0 {
            out.more = true;
            break;
        }
        if visits_left == 0 {
            // The rest of the queues wait for the next pass.
            stopped_at = Some((tenant.clone(), queue.clone()));
            break;
        }
        let cut = queue_cutoffs(r, now_us, cfg, &tenant, &queue, &qcfg);

        // A bounded window of the queue's partitions, resuming where the last
        // pass stopped and wrapping to the first ones (see `visit_cap`).
        let cap = cfg.visit_cap.max(1).min(visits_left);
        let walk_key = (tenant.clone(), queue.clone());
        let start = cfg
            .walk
            .lock()
            .expect("retention walk")
            .get(&walk_key)
            .copied();
        let mut pids = Vec::new();
        r.scan_queue_partitions(&tenant, &queue, start, cap, &mut |pid| {
            pids.push(pid);
            true
        })?;
        // `None`: the next pass starts from the first partition again.
        let mut next: Option<Pid> = None;
        if pids.len() >= cap {
            next = pids.last().map(|p| p.saturating_add(1));
        } else if let Some(s) = start {
            // The tail ran out: wrap, up to the partition this pass began at.
            let room = cap - pids.len();
            let mut head = Vec::new();
            r.scan_queue_partitions(&tenant, &queue, None, room, &mut |pid| {
                if pid >= s {
                    return false;
                }
                head.push(pid);
                true
            })?;
            if head.len() >= room {
                next = head.last().map(|p| p.saturating_add(1));
            }
            pids.extend(head);
        }
        for pid in pids {
            if budget == 0 {
                out.more = true;
                // The next pass resumes at the first partition not looked at.
                next = Some(pid);
                break;
            }
            visits_left = visits_left.saturating_sub(1);
            if r.garbage(pid)?.is_some() {
                continue;
            }
            let Some(part) = r.partition(pid)? else {
                continue;
            };
            match judge_partition(r, now_us, cfg, pid, &part, &cut)? {
                Some(Verdict::Watermark {
                    log_start,
                    txns_start,
                    rows,
                    more,
                }) => {
                    out.effects.push(Effect::Watermark {
                        pid,
                        log_start,
                        txns_start,
                        rows,
                    });
                    out.more |= more;
                    budget = budget.saturating_sub(1);
                }
                Some(Verdict::Delete) => {
                    out.effects.push(Effect::PartitionDelete { pid });
                    budget = budget.saturating_sub(1);
                }
                None => {}
            }
        }
        {
            let mut walk = cfg.walk.lock().expect("retention walk");
            match next {
                Some(p) => {
                    walk.insert(walk_key, p);
                }
                None => {
                    walk.remove(&walk_key);
                }
            }
        }
        if visits_left == 0 && next.is_some() {
            // This queue is not done: the next pass starts here.
            stopped_at = Some((tenant.clone(), queue.clone()));
            break;
        }
    }
    *cfg.walk_queue.lock().expect("retention walk") = stopped_at;

    // Bounded growth: dead letters past their queue's caps, streams states
    // past their TTL.
    plan_dlq_caps(r, now_us, cfg, &mut out)?;
    plan_streams_state_ttl(r, now_us, cfg, &mut out)?;

    // D18: only log an expiry command when the oldest index row is due.
    let trace_cutoff = now_us.saturating_sub(cfg.trace_retention_s.max(1) * 1_000_000);
    if crate::rsm::effect::cluster_allows(r.cluster_version()?, crate::rsm::effect::VERSION_4) {
        plan_trace_trim(r, cfg, trace_cutoff, &mut out)?;
        return Ok(out);
    }
    let mut trace_due = false;
    r.scan_raw(Keyspace::TraceExpiry, &[], &[], 1, &mut |key, _| {
        trace_due = keys::trace_expiry_created_of(key).is_some_and(|at| at < trace_cutoff);
        false
    })?;
    if trace_due {
        out.effects.push(Effect::TraceExpire {
            cutoff_us: trace_cutoff,
        });
    }
    Ok(out)
}

/// The most dead letters one maintenance pass deletes.
pub const DLQ_DELETES_PER_PASS: usize = 1024;
/// The most queues holding dead letters one pass looks at.
const DLQ_QUEUES_PER_PASS: usize = 64;
/// The most dead letters one pass reads, over every queue it looks at.
const DLQ_VISITS_PER_PASS: usize = 16_384;
/// The oldest dead letters of a queue read to estimate its bytes and age.
const DLQ_SAMPLE_ROWS: usize = 64;
/// How long a planned delete is remembered ([`DlqWalk::recent`]): far longer
/// than an entry takes to apply.
const DLQ_RECENT_US: i64 = 60_000_000;
/// The most planned deletes remembered; past it a pass plans no more.
const DLQ_RECENT_MAX: usize = 65_536;
/// The least time between two log lines of the dead-letter caps.
const DLQ_LOG_EVERY_US: i64 = 10_000_000;

/// The milliseconds a UUIDv7 dead-letter id was minted at (its first 48 bits):
/// when the message was dead-lettered, without decoding the row.
fn uuidv7_ms(id: &[u8; 16]) -> i64 {
    id[..6]
        .iter()
        .fold(0u64, |acc, b| (acc << 8) | u64::from(*b)) as i64
}

/// Delete the oldest dead letters of the queues over their caps
/// ([`Config::dlq`]): past the row cap, past the byte cap (estimated from the
/// average size of the queue's oldest [`DLQ_SAMPLE_ROWS`] and its
/// `DlqCount`, bounded by what every dead letter holds, then the oldest by
/// their own sizes until the rest fits), and older than the age cap.
/// Bounded: [`DLQ_QUEUES_PER_PASS`] queues, [`DLQ_VISITS_PER_PASS`] rows read
/// and [`DLQ_DELETES_PER_PASS`] deletes a pass, resuming where the last pass
/// stopped. A dead letter's id is a UUIDv7, so a queue's rows come oldest
/// first and the id says its age.
fn plan_dlq_caps<R: Reads + ?Sized>(
    r: &R,
    now_us: i64,
    cfg: &Config,
    out: &mut Planned,
) -> Result<()> {
    use crate::rsm::store::keys::Counter;
    let caps = cfg.dlq;
    if !caps.on() {
        return Ok(());
    }
    let mut guard = cfg.dlq_walk.lock().unwrap_or_else(|p| p.into_inner());
    let walk = &mut *guard;
    walk.recent
        .retain(|_, at| now_us.saturating_sub(*at) < DLQ_RECENT_US);
    let age_cut_ms = (caps.max_age_s > 0)
        .then(|| (now_us / 1000).saturating_sub(caps.max_age_s.saturating_mul(1000)));
    let mut deletes: Vec<Effect> = Vec::new();
    let (mut over_cap, mut over_age) = (0u64, 0u64);
    let mut visits = 0usize;
    let mut queues = 0usize;
    let mut from = std::mem::take(&mut walk.from);
    // What every dead letter's value holds together, when the store can tell.
    let held = r.ram_value_bytes(Keyspace::Dlq).unwrap_or(u64::MAX);
    loop {
        if queues >= DLQ_QUEUES_PER_PASS
            || visits >= DLQ_VISITS_PER_PASS
            || deletes.len() >= DLQ_DELETES_PER_PASS
            || walk.recent.len() >= DLQ_RECENT_MAX
        {
            break;
        }
        // The next queue holding dead letters: the first key at or past `from`.
        let mut first: Option<Vec<u8>> = None;
        r.scan_raw(Keyspace::Dlq, &from, &[], 1, &mut |k, _| {
            first = Some(k.to_vec());
            false
        })?;
        let Some(first) = first else {
            // The end: the next pass starts again at the first queue.
            from.clear();
            break;
        };
        let Some((tenant, queue, _)) = keys::dlq_parts(&first) else {
            // Not a dead letter's key: step over it.
            match crate::rsm::store::resume_after(&first, r.max_key_len()) {
                Some(next) => {
                    from = next;
                    continue;
                }
                None => {
                    from.clear();
                    break;
                }
            }
        };
        queues += 1;
        let prefix = keys::dlq_prefix(&tenant, &queue);
        // The next queue's rows start past this one's prefix range.
        let next_queue = crate::rsm::store::prefix_end(&prefix);
        let count = r.queue_counter(&tenant, &queue, Counter::DlqCount)?.max(0) as u64;
        let (mut sample_n, mut sample_bytes, mut sample_keys, mut oldest_ms) =
            (0u64, 0u64, 0u64, None::<i64>);
        r.scan_raw(Keyspace::Dlq, &[], &prefix, DLQ_SAMPLE_ROWS, &mut |k, v| {
            if oldest_ms.is_none() {
                oldest_ms = keys::dlq_parts(k).map(|(_, _, id)| uuidv7_ms(&id));
            }
            sample_n += 1;
            sample_bytes += (k.len() + v.len()) as u64;
            sample_keys += k.len() as u64;
            true
        })?;
        visits += sample_n as usize;
        // A deleted queue's dead letters are not in the live queue's counter:
        // never fewer than the sample saw.
        let count = count.max(sample_n);
        let avg = (sample_bytes / sample_n.max(1)).max(1);
        // Past the row cap: the oldest `over_rows`.
        let over_rows = if caps.max_rows > 0 {
            count.saturating_sub(caps.max_rows)
        } else {
            0
        };
        // Past the byte cap: the queue's bytes as its oldest rows say, never
        // more than its keys and every dead letter's value together. Its
        // oldest may have kept large bodies and its newer ones been filed
        // without them (`consume::dlq_budget`): judged by its oldest alone, a
        // queue holding 70 MB read as 3 GB. The oldest then go, each by its
        // own size, until the rest fits.
        let mut over_bytes = if caps.max_bytes > 0 {
            let keys_bytes = (sample_keys / sample_n.max(1)).saturating_mul(count);
            avg.saturating_mul(count)
                .min(held.saturating_add(keys_bytes))
                .saturating_sub(caps.max_bytes)
        } else {
            0
        };
        let aged = matches!((age_cut_ms, oldest_ms), (Some(cut), Some(ms)) if ms < cut);
        let mut stopped_inside = false;
        if over_rows > 0 || over_bytes > 0 || aged {
            let visit_room = DLQ_VISITS_PER_PASS.saturating_sub(visits).max(1);
            let mut i = 0u64;
            let mut seen = 0usize;
            r.scan_raw(Keyspace::Dlq, &[], &prefix, visit_room, &mut |k, v| {
                seen += 1;
                let Some((_, _, id)) = keys::dlq_parts(k) else {
                    i += 1;
                    return true;
                };
                let capped = i < over_rows || over_bytes > 0;
                let expired = age_cut_ms.is_some_and(|cut| uuidv7_ms(&id) < cut);
                i += 1;
                if !capped && !expired {
                    // Oldest first: nothing after this one is due.
                    return false;
                }
                // This one goes, now or by a delete planned before: what is
                // left is smaller by its size.
                over_bytes = over_bytes.saturating_sub((k.len() + v.len()) as u64);
                if walk.recent.contains_key(&id) {
                    // Planned already, its entry not applied yet.
                    return true;
                }
                if capped {
                    over_cap += 1;
                } else {
                    over_age += 1;
                }
                deletes.push(Effect::DlqDelete {
                    dlq_id: id,
                    tenant: tenant.clone(),
                    queue: queue.clone(),
                });
                walk.recent.insert(id, now_us);
                if deletes.len() >= DLQ_DELETES_PER_PASS || walk.recent.len() >= DLQ_RECENT_MAX {
                    stopped_inside = true;
                    return false;
                }
                true
            })?;
            visits += seen;
        }
        if stopped_inside {
            // More of this queue is due: the next pass starts with it.
            from = prefix;
            break;
        }
        match next_queue {
            Some(next) => from = next,
            None => {
                from.clear();
                break;
            }
        }
    }
    walk.from = from;
    if !deletes.is_empty() {
        out.more |= deletes.len() >= DLQ_DELETES_PER_PASS;
        walk.unlogged.0 += over_cap;
        walk.unlogged.1 += over_age;
        if now_us.saturating_sub(walk.logged_at_us) >= DLQ_LOG_EVERY_US {
            tracing::info!(
                target: "rsm",
                over_cap = walk.unlogged.0,
                over_age = walk.unlogged.1,
                max_rows = caps.max_rows,
                max_bytes = caps.max_bytes,
                max_age_s = caps.max_age_s,
                "maintenance: deleting the oldest dead letters of queues past their caps \
                 (QUEEN_DLQ_MAX_ROWS_PER_QUEUE, QUEEN_DLQ_MAX_BYTES_PER_QUEUE, QUEEN_DLQ_MAX_AGE_S)"
            );
            walk.unlogged = (0, 0);
            walk.logged_at_us = now_us;
        }
        out.effects.extend(deletes);
    }
    Ok(())
}

/// The most streams state cells one maintenance pass reads for the TTL.
const STREAMS_TTL_VISITS_PER_PASS: usize = 4096;
/// The most streams state cells one pass deletes for the TTL.
pub const STREAMS_TTL_DELETES_PER_PASS: usize = 1024;

/// Delete the streams state cells not updated for
/// [`Config::streams_state_ttl_s`] (off at 0): a window that never closes (a
/// partition that stopped receiving, a query nobody runs any more) kept its
/// state in every node's RAM for ever. Bounded: [`STREAMS_TTL_VISITS_PER_PASS`]
/// cells read and [`STREAMS_TTL_DELETES_PER_PASS`] deleted a pass, resuming
/// where the last pass stopped.
fn plan_streams_state_ttl<R: Reads + ?Sized>(
    r: &R,
    now_us: i64,
    cfg: &Config,
    out: &mut Planned,
) -> Result<()> {
    if cfg.streams_state_ttl_s <= 0 {
        return Ok(());
    }
    let cut = now_us.saturating_sub(cfg.streams_state_ttl_s.saturating_mul(1_000_000));
    let mut guard = cfg.streams_walk.lock().unwrap_or_else(|p| p.into_inner());
    let from = guard.take().unwrap_or_default();
    let mut deletes: Vec<Effect> = Vec::new();
    let mut last: Option<Vec<u8>> = None;
    let mut seen = 0usize;
    r.scan_raw(
        Keyspace::StreamsState,
        &from,
        &[],
        STREAMS_TTL_VISITS_PER_PASS,
        &mut |k, v| {
            seen += 1;
            last = Some(k.to_vec());
            let Ok((_, updated_at_us)) = rows::streams_state_view(v) else {
                return true;
            };
            if updated_at_us >= cut {
                return true;
            }
            if let Some((query_id, pid, key)) = keys::streams_state_parts(k) {
                deletes.push(Effect::StreamsStateDelete { query_id, pid, key });
            }
            deletes.len() < STREAMS_TTL_DELETES_PER_PASS
        },
    )?;
    // A pass that read to the end starts the next one at the first cell.
    let ended = seen < STREAMS_TTL_VISITS_PER_PASS && deletes.len() < STREAMS_TTL_DELETES_PER_PASS;
    *guard = if ended {
        None
    } else {
        last.and_then(|k| crate::rsm::store::resume_after(&k, r.max_key_len()))
    };
    if !deletes.is_empty() {
        tracing::debug!(
            target: "rsm",
            deleted = deletes.len(),
            ttl_s = cfg.streams_state_ttl_s,
            "maintenance: deleting streams state cells past QUEEN_STREAMS_STATE_TTL_S"
        );
        out.effects.extend(deletes);
    }
    Ok(())
}

/// Catalogue version 4 (traces on disk): one BOUNDED trim step when a legacy
/// RAM trace or a trace in the trace environment is past retention, instead
/// of a `TraceExpire` that deletes every one of them in one apply step. More
/// due than one step deletes asks for the next step at once (`more`).
fn plan_trace_trim<R: Reads + ?Sized>(
    r: &R,
    cfg: &Config,
    cutoff_us: i64,
    out: &mut Planned,
) -> Result<()> {
    let limit = cfg.trace_trim_limit.clamp(1, u32::MAX as usize);
    let mut ram_due = 0usize;
    r.scan_raw(Keyspace::TraceExpiry, &[], &[], limit + 1, &mut |key, _| {
        if keys::trace_expiry_created_of(key).is_some_and(|at| at < cutoff_us) {
            ram_due += 1;
            true
        } else {
            false
        }
    })?;
    let disk_due = match cfg
        .traces_dir
        .as_deref()
        .and_then(crate::rsm::traces::lookup)
    {
        Some(t) => t.read(|t| t.due(cutoff_us, limit + 1))?,
        None => 0,
    };
    if ram_due > 0 || disk_due > 0 {
        out.effects.push(Effect::TraceTrim {
            cutoff_us,
            limit: limit as u32,
        });
        if ram_due > limit || disk_due > limit {
            out.more = true;
        }
    }
    Ok(())
}

/// A queue's retention cutoffs at `now_us` ([`judge_partition`]).
#[derive(Clone, Copy, Debug)]
pub(crate) struct Cutoffs {
    all: Option<i64>,
    completed: Option<i64>,
    max_wait: Option<i64>,
    txns: i64,
    /// The cluster reads catalogue version 6: a watermark carries its rows
    /// tail ([`RowsMark`]).
    v6: bool,
    /// Rows may leave the store past `log_start` (version 6, the
    /// `rows_window` switch on, and this node has a queue-log reader to judge
    /// the messages they leave behind).
    rows_past_log: bool,
}

impl Cutoffs {
    /// The newest cutoff that can move a partition's LOG watermark (`None`: no
    /// rule can — retention off and no max wait). The txns watermark never
    /// passes the log one ([`judge_partition`]'s `.min(log_target)`), so with
    /// none of these it can only catch up to where the log already starts.
    pub(crate) fn log_cut(&self) -> Option<i64> {
        [self.all, self.max_wait, self.completed]
            .into_iter()
            .flatten()
            .max()
    }
}

/// Retention cutoffs straight from their parts, for the tests of
/// [`judge_partition`] (a queue's are [`queue_cutoffs`]).
#[cfg(test)]
pub(crate) fn cutoffs_for_test(
    all: Option<i64>,
    completed: Option<i64>,
    max_wait: Option<i64>,
    txns: i64,
) -> Cutoffs {
    Cutoffs {
        all,
        completed,
        max_wait,
        txns,
        v6: false,
        rows_past_log: false,
    }
}

/// [`cutoffs_for_test`] on a cluster at catalogue version 6, rows free to
/// pass `log_start` when `rows_past_log`.
#[cfg(test)]
pub(crate) fn cutoffs_v6_for_test(
    all: Option<i64>,
    completed: Option<i64>,
    max_wait: Option<i64>,
    txns: i64,
    rows_past_log: bool,
) -> Cutoffs {
    Cutoffs {
        all,
        completed,
        max_wait,
        txns,
        v6: true,
        rows_past_log,
    }
}

/// The cutoffs `qcfg` sets for queue `(tenant, queue)` at `now_us`.
pub(crate) fn queue_cutoffs<R: Reads + ?Sized>(
    r: &R,
    now_us: i64,
    cfg: &Config,
    tenant: &str,
    queue: &str,
    qcfg: &crate::rsm::effect::QueueConfig,
) -> Cutoffs {
    let sink_floor = sink_floor(r, now_us, tenant, queue, qcfg);
    let all = (qcfg.retention_enabled && qcfg.retention_seconds > 0)
        .then(|| now_us.saturating_sub(qcfg.retention_seconds as i64 * 1_000_000))
        .map(|v| v.min(sink_floor));
    // A queue others read (PLAN_ROUTING.md §3.5): the queues that keep links
    // to its messages count as consumer groups of it, so its completed
    // retention waits for them. Its time limits (`all`, `max_wait`) bind them
    // as they bind a lagging group.
    let holder_floor = holder_floor(r, now_us, tenant, queue, qcfg);
    let completed = (qcfg.retention_enabled && qcfg.completed_retention_seconds > 0)
        .then(|| now_us.saturating_sub(qcfg.completed_retention_seconds as i64 * 1_000_000))
        .map(|v| v.min(sink_floor).min(holder_floor));
    let max_wait = (qcfg.max_wait_time_seconds > 0)
        .then(|| now_us.saturating_sub(qcfg.max_wait_time_seconds as i64 * 1_000_000));
    // The txns window, how long a push keeps its row: the dedup window, and
    // never under the node's floor. Completed retention was part of it until
    // 2.2.0 and is not: it says when a consumed message leaves the LOG
    // (`completed` above), and nothing reads a row older than the dedup window
    // but an ack repeated after it (a probe ignores an older row, dedup.rs).
    // With it, a queue that keeps its consumed messages for a month kept a
    // month of rows in every node's memory.
    let txns = txns_cutoff(now_us, cfg.txn_window_min_s, qcfg.dedup_window_seconds);
    // Catalogue version 6, read from committed state as every gate is (D20).
    // A store that cannot say reads as below it: the old shape is always safe.
    let v6 = r
        .cluster_version()
        .is_ok_and(|v| crate::rsm::effect::cluster_allows(v, crate::rsm::effect::VERSION_6));
    Cutoffs {
        all,
        completed,
        max_wait,
        txns,
        v6,
        rows_past_log: v6
            && cfg.rows_window
            && cfg.qlog.is_some()
            && crate::rsm::dedup::record_index_mode() != crate::rsm::dedup::IndexMode::Segment,
    }
}

/// A queue's limits as lengths of time: what [`queue_cutoffs`] judges its
/// partitions by, for [`crate::rsm::retention_due`] to tell when one can next
/// have work. A floor (a sink, a queue that reads this one) only delays work,
/// so it is not part of them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct QueueLimits {
    /// The shortest limit that can move the log (`None`: none can).
    pub log_us: Option<i64>,
    /// How long a push keeps its `txns` row.
    pub window_us: i64,
    /// How long an empty partition is kept (`None`: for good).
    pub idle_us: Option<i64>,
}

impl QueueLimits {
    /// The shorter of each limit.
    pub(crate) fn shortest(self, o: QueueLimits) -> QueueLimits {
        let min = |a: Option<i64>, b: Option<i64>| a.into_iter().chain(b).min();
        QueueLimits {
            log_us: min(self.log_us, o.log_us),
            window_us: self.window_us.min(o.window_us),
            idle_us: min(self.idle_us, o.idle_us),
        }
    }

    /// The shortest limit judged from the partition row. In `segment` mode the
    /// window is one too: no `txns` row says when it passes.
    pub(crate) fn rows_us(&self) -> i64 {
        let us = self
            .log_us
            .into_iter()
            .chain(self.idle_us)
            .min()
            .unwrap_or(i64::MAX);
        if crate::rsm::dedup::record_index_mode() == crate::rsm::dedup::IndexMode::Segment {
            us.min(self.window_us)
        } else {
            us
        }
    }
}

/// The limits `qcfg` sets ([`queue_cutoffs`] turns them into cutoffs).
pub(crate) fn queue_limits(cfg: &Config, qcfg: &crate::rsm::effect::QueueConfig) -> QueueLimits {
    let us = |on: bool, s: i32| (on && s > 0).then(|| i64::from(s) * 1_000_000);
    // Both read back from a clock at 0: the one rule each has stays theirs.
    let window_us = -txns_cutoff(0, cfg.txn_window_min_s, qcfg.dedup_window_seconds);
    QueueLimits {
        log_us: [
            us(qcfg.retention_enabled, qcfg.retention_seconds),
            us(qcfg.retention_enabled, qcfg.completed_retention_seconds),
            us(true, qcfg.max_wait_time_seconds),
        ]
        .into_iter()
        .flatten()
        .min(),
        window_us,
        idle_us: cfg
            .partition_cleanup_enabled
            .then(|| -idle_cutoff(0, cfg.partition_cleanup_s, -window_us)),
    }
}

/// When partition row `part`, as it is, can next have work its `txns` rows do
/// not tell of (µs; `i64::MIN`: now, or nothing says when), and the limit that
/// says so.
pub(crate) fn partition_due(part: &rows::PartitionRow, limits: &QueueLimits) -> (i64, i64) {
    let end = part.last_offset.saturating_add(1).max(0) as u64;
    let (mut due, mut limit) = (i64::MAX, limits.rows_us());
    let mut at = |t: i64, l: i64| {
        if t < due {
            (due, limit) = (t, l);
        }
    };
    if part.log_start < end {
        if let Some(l) = limits.log_us {
            at(
                part.oldest_live_at_us
                    .map_or(i64::MIN, |at| at.saturating_add(l)),
                l,
            );
        }
    } else if let Some(l) = limits.idle_us {
        // `partition_dead` wants both stamps strictly older than the cutoff.
        let last = part.created_at_us.max(part.last_write_at_us);
        at(last.saturating_add(l).saturating_add(1), l);
    }
    if part.txns_start < part.log_start
        && crate::rsm::dedup::record_index_mode() == crate::rsm::dedup::IndexMode::Segment
    {
        at(i64::MIN, limits.window_us);
    }
    (due, limit)
}

/// The cutoffs and limits of the queues one step meets, each read once.
#[derive(Default)]
pub(crate) struct QueueCuts(
    std::collections::HashMap<(String, String), Option<(Cutoffs, QueueLimits)>>,
);

impl QueueCuts {
    /// `None`: the queue has no row (its partitions are the garbage path's).
    pub(crate) fn of<R: Reads + ?Sized>(
        &mut self,
        r: &R,
        now_us: i64,
        cfg: &Config,
        tenant: &str,
        queue: &str,
    ) -> Result<Option<(Cutoffs, QueueLimits)>> {
        let key = (tenant.to_string(), queue.to_string());
        if let Some(known) = self.0.get(&key) {
            return Ok(*known);
        }
        let read = r.queue(tenant, queue)?.map(|q| {
            (
                queue_cutoffs(r, now_us, cfg, tenant, queue, &q),
                queue_limits(cfg, &q),
            )
        });
        self.0.insert(key, read);
        Ok(read)
    }
}

/// What retention does to one partition now ([`judge_partition`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Verdict {
    Watermark {
        log_start: u64,
        txns_start: u64,
        /// The version-6 tail ([`Cutoffs::v6`]); `None` below it.
        rows: Option<RowsMark>,
        /// A step stopped at its row limit: more is due for this partition
        /// now, without waiting for the next round.
        more: bool,
    },
    Delete,
}

/// Retention's judgment of partition `pid` (row `part`) under its queue's
/// cutoffs: move its watermarks, delete it (idle past the cleanup age), or
/// nothing. Shared by the walk on the planning thread ([`plan`]) and the
/// background scanner ([`scan_slice`]).
pub(crate) fn judge_partition<R: Reads + ?Sized>(
    r: &R,
    now_us: i64,
    cfg: &Config,
    pid: Pid,
    part: &rows::PartitionRow,
    cut: &Cutoffs,
) -> Result<Option<Verdict>> {
    judge_with(r, now_us, cfg, pid, part, cut, true)
}

/// [`judge_partition`] without its two shortcuts for a partition nothing can
/// move: the walk as it ran until 2026-10-01, the reference the tests hold
/// the shortcuts to.
#[cfg(test)]
pub(crate) fn judge_partition_unskipped<R: Reads + ?Sized>(
    r: &R,
    now_us: i64,
    cfg: &Config,
    pid: Pid,
    part: &rows::PartitionRow,
    cut: &Cutoffs,
) -> Result<Option<Verdict>> {
    judge_with(r, now_us, cfg, pid, part, cut, false)
}

/// See [`judge_partition`]; `skip` takes the shortcuts.
///
/// # When nothing can move (2026-10-01)
///
/// The judgment ends in a watermark only when `log_target > log_start` or
/// `txn_target > txns_start`, and `txn_target` is capped at `log_target`.
/// `log_target` rises above `log_start` only through a LOG cutoff (`all`,
/// `max_wait`, `completed`) that a row at or past `log_start` is older than.
/// So when no log cutoff can move the log, `log_target == log_start <=
/// txns_start` and neither watermark moves: the verdict is [`idle_verdict`]'s,
/// whatever the rows say. Two cases make that knowable early:
///
/// - **no log cutoff at all** (retention off, no max wait — every queue on
///   prod, 2026-10-01) and `txns_start >= log_start`: decided before any txns
///   row is read. The dedup window alone (`cut.txns`) used to send every such
///   partition whose oldest row was older than an hour through the
///   `row_limit + 1` scan, ~70 µs a visit for nothing.
/// - **the oldest row is no older than any log cutoff**: rows are in created
///   order, so every row at or past `log_start` (they all come after the
///   oldest, `txns_start <= log_start`) is too, and no log cutoff moves the
///   log; with `txns_start >= log_start` the full scan is skipped as well.
///
/// # Rows below the log (2026-11-14)
///
/// A message that retention removed keeps its row for the txns window (the
/// dedup window, 15 minutes at least), so a queue whose messages leave sooner
/// (`maxWaitTimeSeconds`, a short `retentionSeconds`) has rows below
/// `log_start`: `[rows_at, log_start)`. The log is judged from the first row
/// at or past `log_start`, and that row's stamp says whether it can move.
/// Until this date both read from `rows_at`: a step reads `row_limit + 1`
/// rows, so once more than that many lay below the log it met no retained
/// message and the log stopped, until those rows left with the txns window.
/// A message then outlived its queue's limit by the whole dedup window
/// (Jepsen W24: `maxWaitTimeSeconds` 4, delivered 10 s after its push; all
/// 26,210 messages of the run were delivered, none removed).
///
/// Same verdict in every case, then. The one thing the first shortcut gives
/// up is noticing an oldest txns row that does not decode (the second reads
/// that row, and one that does not decode takes the full scan, as before).
/// The walk was never the corruption check — it reads at most
/// `row_limit + 1` rows, and none past an oldest one that is fresh — and
/// every reader of the row still refuses it.
fn judge_with<R: Reads + ?Sized>(
    r: &R,
    now_us: i64,
    cfg: &Config,
    pid: Pid,
    part: &rows::PartitionRow,
    cut: &Cutoffs,
    skip: bool,
) -> Result<Option<Verdict>> {
    if crate::rsm::dedup::record_index_mode() == crate::rsm::dedup::IndexMode::Segment {
        return judge_segment(r, now_us, cfg, pid, part, cut);
    }
    let log_cut = cut.log_cut();
    // Where the partition's rows begin (catalogue version 6: at or above
    // `txns_start`, and past `log_start` when retained messages already lost
    // theirs). Below version 6 it IS `txns_start`.
    let rows_at = part.rows_start.max(part.txns_start);
    // Retained messages without a row: `[log_start, rows_at)`.
    let unrowed = part.log_start < rows_at;
    // Rows of messages that already left the log: `[rows_at, log_start)`.
    let below_log = part.log_start > rows_at;
    // The partition holds no row at all (everything it has is unrowed, or it
    // is empty): nothing to scan, nothing to expire.
    let no_rows = rows_at as i64 > part.last_offset;
    // Rows that can never pass the log (below version 6, or the switch off)
    // and already start at or past it cannot move without the log.
    let rows_capped = !cut.rows_past_log && rows_at >= part.log_start;
    if skip && log_cut.is_none() && (no_rows || rows_capped) {
        return idle_verdict(r, now_us, cfg, pid, part, cut.txns);
    }

    let prefix = keys::txns_prefix(pid);
    let from = keys::txns(pid, rows_at);
    // The oldest row's stamp (`None`: no row). One that does not decode is
    // fresh for no cutoff, so the scan below meets it and reports it.
    let mut oldest_at: Option<i64> = None;
    let mut oldest_bad = false;
    if !no_rows {
        r.scan_raw(Keyspace::Txns, &from, &prefix, 1, &mut |_key, value| {
            match TxnsRow::decode(value) {
                Ok(row) => oldest_at = Some(row.created_at_us),
                Err(_) => oldest_bad = true,
            }
            false
        })?;
    }
    let fresh = |cutoff: i64| !oldest_bad && oldest_at.is_none_or(|at| at >= cutoff);

    // The first RETAINED message's row, when rows lie below the log (see
    // "Rows below the log" above): its stamp says whether the log can move.
    // The oldest row is then the row of a message that already left, and
    // says nothing of what is retained.
    let live_from = keys::txns(pid, part.log_start);
    let mut live_at: Option<i64> = None;
    let mut live_bad = false;
    if below_log && !no_rows && log_cut.is_some() {
        r.scan_raw(
            Keyspace::Txns,
            &live_from,
            &prefix,
            1,
            &mut |_key, value| {
                match TxnsRow::decode(value) {
                    Ok(row) => live_at = Some(row.created_at_us),
                    Err(_) => live_bad = true,
                }
                false
            },
        )?;
    }

    // Can the LOG move? Only through a log cutoff the oldest retained message
    // is older than. With the rows starting at `log_start` the oldest row
    // bounds it (rows are in created order and none starts above the first
    // retained frame); with rows below the log, the first row at or past it
    // does (none: nothing is retained); without a row the partition row's
    // own stamp does, and an unknown stamp lets the queue-log walk below
    // decide.
    let log_may_move = match log_cut {
        None => false,
        Some(c) if unrowed => part.oldest_live_at_us.is_none_or(|at| at < c),
        Some(c) if below_log => live_bad || live_at.is_some_and(|at| at < c),
        Some(c) => !fresh(c),
    };
    // Can the ROWS move? Only with a row older than the txns cutoff, and, where
    // they cannot pass the log, only up to where the log goes.
    let rows_may_move = !no_rows && !fresh(cut.txns) && (!rows_capped || log_may_move);
    if skip && !log_may_move && !rows_may_move {
        return idle_verdict(r, now_us, cfg, pid, part, cut.txns);
    }
    // Rows are in created order: when the oldest is newer than every cutoff,
    // nothing here is stale, and the full scan below would move no watermark.
    let newest_cut = log_cut.map_or(cut.txns, |c| c.max(cut.txns));
    if !unrowed && fresh(newest_cut) {
        return idle_verdict(r, now_us, cfg, pid, part, cut.txns);
    }

    // The rows themselves, from `rows_at`, when a judgment below reads them:
    // the rows part, and the log part of a partition whose rows begin at its
    // log.
    let need_rows = !no_rows
        && (!skip || oldest_bad || rows_may_move || (!unrowed && !below_log && log_may_move));
    let mut segments = Vec::new();
    let mut corrupt = false;
    if need_rows {
        r.scan_raw(
            Keyspace::Txns,
            &from,
            &prefix,
            cfg.row_limit + 1,
            &mut |key, value| match (keys::txns_base_of(key), TxnsRow::decode(value)) {
                (Some(base), Ok(row)) => {
                    segments.push((base, row));
                    true
                }
                _ => {
                    corrupt = true;
                    false
                }
            },
        )?;
    }
    // The rows from `log_start`, for the log part of a partition with rows
    // below its log. They end at the first row no log cutoff can take: rows
    // are in created order, so none after it is stale either.
    let need_live = below_log && !no_rows && log_cut.is_some() && (!skip || log_may_move);
    let mut live = Vec::new();
    if need_live {
        let newest_log_cut = log_cut.unwrap_or(i64::MIN);
        r.scan_raw(
            Keyspace::Txns,
            &live_from,
            &prefix,
            cfg.row_limit + 1,
            &mut |key, value| match (keys::txns_base_of(key), TxnsRow::decode(value)) {
                (Some(base), Ok(row)) => {
                    let stale = row.created_at_us < newest_log_cut;
                    live.push((base, row));
                    stale
                }
                _ => {
                    corrupt = true;
                    false
                }
            },
        )?;
    }
    if corrupt {
        return Err(crate::rsm::store::StoreError::corrupt(
            Keyspace::Txns,
            "txns row",
        ));
    }

    // The cap of the completed-retention cutoff: one past the lowest
    // committed cursor (`None`: no group reads the partition, nothing is
    // "completed").
    let mut completed_cap: Option<u64> = None;
    if cut.completed.is_some() {
        let mut min_committed: Option<i64> = None;
        r.scan_cursors(pid, usize::MAX, &mut |_group, cursor| {
            min_committed =
                Some(min_committed.map_or(cursor.committed, |old| old.min(cursor.committed)));
            true
        })?;
        completed_cap = min_committed.map(|v| v.saturating_add(1).max(0) as u64);
    }
    // The log target over one list of appends (rows, or the queue log's
    // records for the unrowed range), and whether a cutoff stopped at its
    // row limit.
    let log_over = |appends: &[(u64, TxnsRow)]| -> (u64, bool) {
        let mut target = part.log_start;
        let mut full = false;
        let mut take = |cutoff: i64, cap: Option<u64>| {
            let (t, n) = stale_boundary_n(appends, part.log_start, cutoff, cap, cfg.row_limit);
            full |= n >= cfg.row_limit.max(1);
            target = target.max(t);
        };
        if let Some(cutoff) = cut.all {
            take(cutoff, None);
        }
        if let Some(cutoff) = cut.max_wait {
            take(cutoff, None);
        }
        if let (Some(cutoff), Some(cap)) = (cut.completed, completed_cap) {
            take(cutoff, Some(cap));
        }
        (target, full)
    };

    let mut log_target = part.log_start;
    let mut more = false;
    // The stamp of the oldest message left, when the new `log_start` stays
    // inside the unrowed range: apply has no row to read it from.
    let mut oldest_carry: Option<i64> = None;
    if unrowed {
        // The messages in `[log_start, rows_at)` have no row: their appends
        // come from this node's queue-log index. A node without one (or
        // without those files) judges nothing here; the rows part still runs.
        if let (true, Some(q)) = (log_may_move || !skip, cfg.qlog.as_ref()) {
            let found = unrowed_appends(q, part, pid, rows_at, cfg.row_limit + 1)?;
            let (target, full) = log_over(&found);
            // Never past the rows: the frames from `rows_at` on are judged
            // from their rows, at the next step.
            log_target = target.min(rows_at);
            more |= full || (log_target == rows_at && log_target > part.log_start);
            if log_target > part.log_start && log_target < rows_at {
                oldest_carry = found
                    .iter()
                    .find(|(base, _)| *base >= log_target)
                    .map(|(_, row)| row.created_at_us);
            }
        }
    } else if log_cut.is_some() {
        let (target, full) = log_over(if below_log { &live } else { &segments });
        log_target = target;
        more |= full;
    }

    // The rows: every row older than the txns cutoff — capped at the log
    // where rows cannot pass it (the version-1 rule).
    let rows_target = if no_rows {
        rows_at
    } else if cut.rows_past_log {
        let (t, n) = stale_boundary_n(&segments, rows_at, cut.txns, None, cfg.row_limit);
        more |= n >= cfg.row_limit.max(1);
        t
    } else {
        let (t, n) = stale_boundary_n(
            &segments,
            rows_at,
            cut.txns,
            Some(log_target),
            cfg.row_limit,
        );
        more |= n >= cfg.row_limit.max(1);
        t.min(log_target).max(rows_at)
    };
    // The hash-list watermark, which gates the queue log's reclaim: below it
    // a record has neither its payload nor its row.
    let txn_target = rows_target.min(log_target).max(part.txns_start);
    if log_target > part.log_start || txn_target > part.txns_start || rows_target > rows_at {
        return Ok(Some(Verdict::Watermark {
            log_start: log_target,
            txns_start: txn_target,
            rows: cut.v6.then_some(RowsMark {
                rows_start: rows_target,
                oldest_live_at_us: oldest_carry,
            }),
            more,
        }));
    }
    idle_verdict(r, now_us, cfg, pid, part, cut.txns)
}

/// The appends of the messages `part` retains without a row,
/// `[log_start, rows_at)`, oldest first and at most `limit`, read from this
/// node's queue-log index: `(base, end, created_at)` in a [`TxnsRow`] with no
/// hashes, the shape [`stale_boundary`] judges.
fn unrowed_appends(
    q: &QLogReader,
    part: &rows::PartitionRow,
    pid: Pid,
    rows_at: u64,
    limit: usize,
) -> Result<Vec<(u64, TxnsRow)>> {
    qlog_appends(q, part, pid, part.log_start, rows_at, limit)
}

/// [`judge_partition`] under `DEDUP_INDEX=segment` (2026-12-18). That mode
/// writes no `txns` row and never moves `rows_start`, so [`judge_with`], which
/// reads a message's age from its row, found none: every partition read as
/// fresh, no watermark moved and no queue-log file was reclaimed (VM run
/// 2026-12-18: 1,000 partitions still at `log_start` 0 after 31 minutes of a
/// 5-minute completed retention, the disk growing 2.4 GB a minute).
///
/// Here every age comes from this node's queue-log index, as it does for
/// messages without a row ([`unrowed_appends`]). The LOG moves by the log
/// cutoffs as in `txns` mode (`all`, `max_wait`, and `completed` up to the
/// slowest group's cursor). The hash watermark `txns_start` — below which a
/// record may be reclaimed, and the hashes dedup reads go with it — moves by
/// the dedup window and never past the log, so a repeat of a message
/// retention removed is still found while it is in the window.
fn judge_segment<R: Reads + ?Sized>(
    r: &R,
    now_us: i64,
    cfg: &Config,
    pid: Pid,
    part: &rows::PartitionRow,
    cut: &Cutoffs,
) -> Result<Option<Verdict>> {
    // A node without a queue-log reader has nothing to read ages from.
    let Some(q) = cfg.qlog.as_ref() else {
        return idle_verdict(r, now_us, cfg, pid, part, cut.txns);
    };
    let end = part.last_offset.saturating_add(1).max(0) as u64;
    let log_cut = cut.log_cut();
    // The log moves only through a log cutoff its oldest retained message is
    // older than (an unknown stamp lets the walk below decide).
    let log_may_move = part.log_start < end
        && log_cut.is_some_and(|c| part.oldest_live_at_us.is_none_or(|at| at < c));
    // Hashes of messages that already left the log, `[txns_start,
    // log_start)`, leave by the dedup window; with none, they only follow the
    // log.
    if !log_may_move && part.txns_start >= part.log_start {
        return idle_verdict(r, now_us, cfg, pid, part, cut.txns);
    }
    let mut more = false;
    let mut log_target = part.log_start;
    // The stamp of the oldest message left: apply has no row to read it from.
    let mut oldest_carry: Option<i64> = None;
    if log_may_move {
        // The cap of the completed-retention cutoff: one past the lowest
        // committed cursor (`None`: no group reads the partition, nothing is
        // "completed").
        let mut completed_cap: Option<u64> = None;
        if cut.completed.is_some() {
            let mut min_committed: Option<i64> = None;
            r.scan_cursors(pid, usize::MAX, &mut |_group, cursor| {
                min_committed =
                    Some(min_committed.map_or(cursor.committed, |old| old.min(cursor.committed)));
                true
            })?;
            completed_cap = min_committed.map(|v| v.saturating_add(1).max(0) as u64);
        }
        // `row_limit + 1`: the append right after a full step is read too, so
        // its stamp is the one carried.
        let found = qlog_appends(q, part, pid, part.log_start, end, cfg.row_limit + 1)?;
        let mut take = |cutoff: i64, cap: Option<u64>| {
            let (t, n) = stale_boundary_n(&found, part.log_start, cutoff, cap, cfg.row_limit);
            more |= n >= cfg.row_limit.max(1);
            log_target = log_target.max(t);
        };
        if let Some(cutoff) = cut.all {
            take(cutoff, None);
        }
        if let Some(cutoff) = cut.max_wait {
            take(cutoff, None);
        }
        if let (Some(cutoff), Some(cap)) = (cut.completed, completed_cap) {
            take(cutoff, Some(cap));
        }
        if log_target > part.log_start {
            oldest_carry = found
                .iter()
                .find(|(base, _)| *base >= log_target)
                .map(|(_, row)| row.created_at_us);
        }
    }
    let mut txn_target = part.txns_start;
    if part.txns_start < log_target {
        let found = qlog_appends(q, part, pid, part.txns_start, log_target, cfg.row_limit + 1)?;
        let (t, n) = stale_boundary_n(
            &found,
            part.txns_start,
            cut.txns,
            Some(log_target),
            cfg.row_limit,
        );
        more |= n >= cfg.row_limit.max(1);
        txn_target = t.min(log_target).max(part.txns_start);
    }
    if log_target > part.log_start || txn_target > part.txns_start {
        return Ok(Some(Verdict::Watermark {
            log_start: log_target,
            txns_start: txn_target,
            rows: cut.v6.then_some(RowsMark {
                rows_start: part.rows_start.max(txn_target),
                oldest_live_at_us: oldest_carry,
            }),
            more,
        }));
    }
    idle_verdict(r, now_us, cfg, pid, part, cut.txns)
}

/// The appends of `part` in `[from, to)`, oldest first and at most `limit`,
/// read from this node's queue-log index: `(base, end, created_at)` in a
/// [`TxnsRow`] with no hashes, the shape [`stale_boundary`] judges.
fn qlog_appends(
    q: &QLogReader,
    part: &rows::PartitionRow,
    pid: Pid,
    from: u64,
    to: u64,
    limit: usize,
) -> Result<Vec<(u64, TxnsRow)>> {
    let queue_id = QLogReader::queue_id_of(&part.tenant, &part.queue);
    let mut out: Vec<(u64, TxnsRow)> = Vec::new();
    q.claim_frames(
        queue_id,
        pid,
        from,
        to,
        false,
        &mut |base, end, created_at_us, _hashes| {
            out.push((
                base,
                TxnsRow {
                    end,
                    created_at_us,
                    hashes: Vec::new(),
                },
            ));
            out.len() < limit.max(1)
        },
    )
    .map_err(|e| StoreError::Io(format!("qlog retention walk: {e}")))?;
    Ok(out)
}

/// The partition-cleanup half of [`judge_partition`]: delete a partition idle
/// past the cleanup age and its queue's dedup window (`txns_cut`).
fn idle_verdict<R: Reads + ?Sized>(
    r: &R,
    now_us: i64,
    cfg: &Config,
    pid: Pid,
    part: &rows::PartitionRow,
    txns_cut: i64,
) -> Result<Option<Verdict>> {
    if cfg.partition_cleanup_enabled
        && partition_dead(
            r,
            pid,
            part,
            idle_cutoff(now_us, cfg.partition_cleanup_s, txns_cut),
            now_us,
        )?
    {
        return Ok(Some(Verdict::Delete));
    }
    Ok(None)
}

/// One slice of the background retention walk
/// ([`crate::rsm::retention_scan`]).
pub(crate) struct Slice {
    pub proposals: Vec<crate::rsm::retention_scan::Proposal>,
    /// Partitions looked at.
    pub visited: usize,
    /// The slice reached the last partition: the cursor is back at the first.
    pub wrapped: bool,
    /// Partitions whose step stopped at its row limit ([`Verdict::Watermark`]'s
    /// `more`): they are due again as soon as the step has landed.
    pub more: Vec<Pid>,
}

/// The full walk the scanner ran until 2026-12-23, the reference the tests hold
/// [`crate::rsm::retention_due`] to.
///
/// Up to `limit` partitions in pid order from `*cursor` — every partition of
/// the node in turn, whatever queue it is in — judged as [`plan`]'s walk judges
/// them. Advances `*cursor`, wrapping to the first partition after the last.
#[cfg(test)]
pub(crate) fn scan_slice<R: Reads + ?Sized>(
    r: &R,
    now_us: i64,
    cfg: &Config,
    cursor: &mut Pid,
    limit: usize,
) -> Result<Slice> {
    use crate::rsm::retention_scan::Proposal;
    use std::collections::hash_map::Entry;
    use std::collections::HashMap;

    let limit = limit.max(1);
    let mut parts = Vec::with_capacity(limit);
    let mut corrupt = false;
    r.scan_raw(
        Keyspace::Partitions,
        &keys::pid(*cursor),
        &[],
        limit,
        &mut |key, value| match (keys::pid_of(key), rows::partition_decode(value)) {
            (Some(pid), Ok(row)) => {
                parts.push((pid, row));
                true
            }
            _ => {
                corrupt = true;
                false
            }
        },
    )?;
    if corrupt {
        return Err(StoreError::corrupt(Keyspace::Partitions, "partition row"));
    }
    let wrapped = parts.len() < limit;
    *cursor = match parts.last() {
        Some((pid, _)) if !wrapped => pid.saturating_add(1),
        _ => 0,
    };
    let mut out = Slice {
        proposals: Vec::new(),
        visited: parts.len(),
        wrapped,
        more: Vec::new(),
    };
    let mut queues: HashMap<(String, String), Option<Cutoffs>> = HashMap::new();
    for (pid, part) in parts {
        if r.garbage(pid)?.is_some() {
            continue;
        }
        let cut = match queues.entry((part.tenant.clone(), part.queue.clone())) {
            Entry::Occupied(e) => e.into_mut(),
            Entry::Vacant(v) => {
                let cut = r
                    .queue(&part.tenant, &part.queue)?
                    .map(|qcfg| queue_cutoffs(r, now_us, cfg, &part.tenant, &part.queue, &qcfg));
                v.insert(cut)
            }
        };
        // A partition whose queue row is gone is the garbage path's, as in
        // the walk over queue rows.
        let Some(cut) = cut.as_ref() else {
            continue;
        };
        match judge_partition(r, now_us, cfg, pid, &part, cut)? {
            Some(Verdict::Watermark {
                log_start,
                txns_start,
                rows,
                more,
            }) => {
                out.proposals.push(Proposal::Watermark {
                    pid,
                    log_start,
                    txns_start,
                    rows,
                });
                if more {
                    out.more.push(pid);
                }
            }
            Some(Verdict::Delete) => out.proposals.push(Proposal::Delete { pid }),
            None => {}
        }
    }
    Ok(out)
}

/// [`scan_slice`] for the partitions named in `pids` (the hot ones of
/// [`crate::rsm::retention_scan`], whose last step was full): each judged as
/// the walk judges it.
pub(crate) fn scan_pids<R: Reads + ?Sized>(
    r: &R,
    now_us: i64,
    cfg: &Config,
    pids: &[Pid],
) -> Result<Slice> {
    use crate::rsm::retention_scan::Proposal;
    use std::collections::hash_map::Entry;
    use std::collections::HashMap;

    let mut out = Slice {
        proposals: Vec::new(),
        visited: pids.len(),
        wrapped: false,
        more: Vec::new(),
    };
    let mut queues: HashMap<(String, String), Option<Cutoffs>> = HashMap::new();
    for &pid in pids {
        if r.garbage(pid)?.is_some() {
            continue;
        }
        let Some(part) = r.partition(pid)? else {
            continue;
        };
        let cut = match queues.entry((part.tenant.clone(), part.queue.clone())) {
            Entry::Occupied(e) => e.into_mut(),
            Entry::Vacant(v) => {
                let cut = r
                    .queue(&part.tenant, &part.queue)?
                    .map(|qcfg| queue_cutoffs(r, now_us, cfg, &part.tenant, &part.queue, &qcfg));
                v.insert(cut)
            }
        };
        let Some(cut) = cut.as_ref() else {
            continue;
        };
        if let Some(Verdict::Watermark {
            log_start,
            txns_start,
            rows,
            more,
        }) = judge_partition(r, now_us, cfg, pid, &part, cut)?
        {
            out.proposals.push(Proposal::Watermark {
                pid,
                log_start,
                txns_start,
                rows,
            });
            if more {
                out.more.push(pid);
            }
        }
    }
    Ok(out)
}

/// [`stale_boundary_n`]'s target alone.
#[cfg(test)]
fn stale_boundary(
    rows: &[(u64, TxnsRow)],
    from: u64,
    cutoff_us: i64,
    cap: Option<u64>,
    limit: usize,
) -> u64 {
    stale_boundary_n(rows, from, cutoff_us, cap, limit).0
}

/// How far the appends of `rows` at or past `from` are stale — older than
/// `cutoff_us`, and wholly below `cap` — taking at most `limit` of them: one
/// past the last stale append's end, and how many were taken.
fn stale_boundary_n(
    rows: &[(u64, TxnsRow)],
    from: u64,
    cutoff_us: i64,
    cap: Option<u64>,
    limit: usize,
) -> (u64, usize) {
    let mut target = from;
    let mut taken = 0usize;
    for (base, row) in rows {
        if *base < from {
            continue;
        }
        if row.created_at_us >= cutoff_us || cap.is_some_and(|cap| row.end >= cap) {
            break;
        }
        target = row.end.saturating_add(1);
        taken += 1;
        if taken >= limit.max(1) {
            break;
        }
    }
    (target, taken)
}

/// How long a computed holder floor is used before it is read again, when
/// nothing says sooner that it is out of date ([`HolderFloor`]).
const HOLDER_FLOOR_TTL: std::time::Duration = std::time::Duration::from_secs(2);

/// How much later than its message a link can be stamped that was written in
/// the message's own entry: each append's stamp is at least a microsecond past
/// the one before it in its partition.
const LINK_STAMP_SLACK_US: i64 = 1_000_000;

/// The floor that keeps every message.
const HOLD_ALL: i64 = i64::MIN + 1;

/// A floor as it was read once. The links a queue had then only go, so its
/// floor only rises. What was linked since is not in it, so an old floor is
/// used only where it also covers that:
///
/// - a message pushed since is younger than `applied_us`, and the floor used
///   is never past that;
/// - a reading of history changes `keepers`, as a new reader does;
/// - a transaction's `link` can name a message of any age: the leader notes
///   each one as it plans it ([`note_late_link`]), and a floor whose snapshot
///   is from before the last one is read again;
/// - another leader planned what this node did not: `leadership`.
struct HolderFloor {
    at: std::time::Instant,
    leadership: u64,
    keepers: Vec<crate::rsm::route::Keeper>,
    /// The clock of the last entry in the snapshot it was read from.
    applied_us: i64,
    floor: i64,
}

/// When the leader last planned a transaction's `link` into a queue, by the
/// entry's clock, in one of a few slots: two queues that share one only have
/// their floors read more often. No lock, as it is in the way of a push.
static LATE_LINKS: [std::sync::atomic::AtomicI64; 1024] =
    [const { std::sync::atomic::AtomicI64::new(0) }; 1024];

fn late_links(tenant: &str, queue: &str) -> &'static std::sync::atomic::AtomicI64 {
    use std::hash::{Hash, Hasher};
    let mut h = std::collections::hash_map::DefaultHasher::new();
    (tenant, queue).hash(&mut h);
    &LATE_LINKS[h.finish() as usize % LATE_LINKS.len()]
}

/// The leader plans, in an entry at `now_us`, a link into `queue` that can be
/// younger than its message ([`HolderFloor`]).
pub(crate) fn note_late_link(tenant: &str, queue: &str, now_us: i64) {
    late_links(tenant, queue).fetch_max(now_us, std::sync::atomic::Ordering::AcqRel);
}

/// Counts the times this node began to lead ([`HolderFloor`]).
static LEADERSHIPS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// This node begins to lead: floors from before are not used again.
pub(crate) fn note_leadership() {
    LEADERSHIPS.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
}

/// `(tenant, queue)` -> when its floor was last read, and the age in seconds
/// of the oldest message its readers and holders keep unconsumed.
type HolderAges = std::collections::HashMap<(String, String), (std::time::Instant, u64)>;
static HOLDER_AGES: std::sync::OnceLock<std::sync::Mutex<HolderAges>> = std::sync::OnceLock::new();

/// `queen_holder_floor_age_seconds` (`metrics.rs`): per source queue, the age
/// of the oldest message its readers and holders keep unconsumed, as this
/// node's last floor read found it (the oldest across tenants for one name).
/// A queue whose floor was not read for a minute is left out.
pub fn holder_floor_ages() -> Vec<(String, u64)> {
    let g = HOLDER_AGES
        .get_or_init(Default::default)
        .lock()
        .expect("holder ages");
    let mut out: std::collections::BTreeMap<String, u64> = std::collections::BTreeMap::new();
    for ((_, queue), (at, age)) in g.iter() {
        if at.elapsed() < std::time::Duration::from_secs(60) {
            let a = out.entry(queue.clone()).or_default();
            *a = (*a).max(*age);
        }
    }
    out.into_iter().collect()
}

/// The completed-retention floor of a queue whose messages others keep links to
/// ([`crate::rsm::route::keepers`]): a message is held until every link to it
/// has left its queue. `i64::MAX` when none keeps any.
///
/// A link has a stamp of its own, not its message's, and only a reader's live
/// link is written with the message. So the oldest link of a partition says how
/// old its message is only when it cannot be one of these, and holds every
/// message otherwise:
///
/// - a link that a reading of history wrote: anything stamped up to the end of
///   the reading. While the reading goes on, what it has still to link is held
///   too;
/// - a link that a transaction's `link` made.
///
/// Until 2026-12-31 a reading was not looked at, and a floor was used for two
/// seconds whatever happened meanwhile: completed messages left before a queue
/// that reads them with `start: "all"` had them.
///
/// Leader-side and conservative: what cannot be read holds everything.
fn holder_floor<R: Reads + ?Sized>(
    r: &R,
    now_us: i64,
    tenant: &str,
    queue: &str,
    cfg: &crate::rsm::effect::QueueConfig,
) -> i64 {
    let Some(route) = cfg.route() else {
        return i64::MAX;
    };
    if route.readers.is_empty() && route.holders.is_empty() {
        return i64::MAX;
    }
    read_holder_floor(r, now_us, tenant, queue, route).unwrap_or(HOLD_ALL)
}

/// [`holder_floor`] of a queue that has readers or holders.
fn read_holder_floor<R: Reads + ?Sized>(
    r: &R,
    now_us: i64,
    tenant: &str,
    queue: &str,
    route: &crate::rsm::effect::RouteCfg,
) -> Result<i64> {
    use std::collections::HashMap;
    use std::sync::atomic::Ordering;
    use std::sync::{Mutex, OnceLock};
    type Floors = HashMap<(String, String), HolderFloor>;
    static CACHE: OnceLock<Mutex<Floors>> = OnceLock::new();

    let leadership = LEADERSHIPS.load(Ordering::Acquire);
    let keepers = crate::rsm::route::keepers(route, &mut |q| r.queue(tenant, q))?;
    let cache = CACHE.get_or_init(|| Mutex::new(HashMap::new()));
    let key = (tenant.to_string(), queue.to_string());
    if let Some(had) = cache.lock().expect("holder floor cache").get(&key) {
        let linked_since = || {
            let mut late = had.keepers.iter().filter(|k| k.late);
            late.any(|k| late_links(tenant, &k.queue).load(Ordering::Acquire) > had.applied_us)
        };
        if had.at.elapsed() < HOLDER_FLOOR_TTL
            && had.leadership == leadership
            && had.keepers == keepers
            && !linked_since()
        {
            return Ok(had.floor.min(had.applied_us));
        }
    }
    let mut floor = i64::MAX;
    let mut oldest: Option<i64> = None;
    for k in &keepers {
        if k.reading {
            floor = HOLD_ALL;
        }
        // Links stamped up to here can be younger than their messages. The
        // entry that ends a reading is later than every stamp before it
        // (`Overlay::plan_now`), so all the links of the reading are.
        let unsure = if k.late { i64::MAX } else { k.history_us };
        let mut pids = Vec::new();
        r.scan_queue_partitions(tenant, &k.queue, None, usize::MAX, &mut |pid| {
            pids.push(pid);
            true
        })?;
        for pid in pids {
            let Some(t) = r.partition(pid)?.and_then(|p| p.oldest_live_at_us) else {
                continue;
            };
            oldest = Some(oldest.map_or(t, |o| o.min(t)));
            floor = floor.min(match t <= unsure {
                true => HOLD_ALL,
                false => t.saturating_sub(LINK_STAMP_SLACK_US),
            });
        }
    }
    let age = oldest.map_or(0, |t| (now_us.saturating_sub(t).max(0) / 1_000_000) as u64);
    let at = std::time::Instant::now();
    {
        let mut ages = HOLDER_AGES
            .get_or_init(Default::default)
            .lock()
            .expect("holder ages");
        if ages.len() > 65_536 {
            ages.clear();
        }
        ages.insert(key.clone(), (at, age));
    }
    let read = HolderFloor {
        at,
        leadership,
        keepers,
        applied_us: r.last_now_us()?,
        floor,
    };
    let mut g = cache.lock().expect("holder floor cache");
    if g.len() > 65_536 {
        g.clear();
    }
    g.insert(key, read);
    Ok(floor)
}

fn sink_floor<R: Reads + ?Sized>(
    r: &R,
    now_us: i64,
    tenant: &str,
    queue: &str,
    cfg: &crate::rsm::effect::QueueConfig,
) -> i64 {
    if cfg.retention_sink_hold.is_empty() {
        return i64::MAX;
    }
    let cap =
        now_us.saturating_sub(i64::from(cfg.retention_sink_hold_max_seconds.max(60)) * 1_000_000);
    let escaped = percent_escape(queue);
    let key = format!("s3:{}:{}:committed", cfg.retention_sink_hold, escaped);
    let ns = crate::rsm::owner::namespace_of_config(cfg);
    let read_live = |kv_ns: &str| {
        r.kv(tenant, kv_ns, &key)
            .ok()
            .flatten()
            .filter(|row| row.live(now_us))
    };
    let row = if !ns.is_empty() && crate::namespaces::valid_name(ns) {
        read_live(&crate::namespaces::s3_kv_ns(ns))
            .or_else(|| read_live(crate::namespaces::S3_KV_NS))
    } else {
        read_live(crate::namespaces::S3_KV_NS)
    };
    let committed = row
        .and_then(|row| serde_json::from_slice::<serde_json::Value>(&row.value).ok())
        .and_then(|v| v.get("tEnd").and_then(|x| x.as_str()).map(str::to_string))
        .and_then(|s| crate::util::parse_iso_ms(&s))
        .map(|ms| ms.saturating_mul(1_000).saturating_sub(60_000_000));
    committed.map_or(cap, |at| at.max(cap))
}

fn percent_escape(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for byte in value.as_bytes() {
        if byte.is_ascii_alphanumeric() || matches!(*byte, b'-' | b'.' | b'_') {
            out.push(*byte as char);
        } else {
            use std::fmt::Write;
            let _ = write!(out, "%{byte:02X}");
        }
    }
    out
}

pub(crate) fn partition_dead<R: Reads + ?Sized>(
    r: &R,
    pid: Pid,
    part: &rows::PartitionRow,
    cutoff_us: i64,
    now_us: i64,
) -> Result<bool> {
    if part.created_at_us >= cutoff_us
        || part.last_write_at_us >= cutoff_us
        || part.log_start < part.last_offset.saturating_add(1).max(0) as u64
    {
        return Ok(false);
    }
    let mut veto = false;
    r.scan_raw(
        Keyspace::DlqByPos,
        &keys::dlq_by_pos_pid_prefix(pid),
        &keys::dlq_by_pos_pid_prefix(pid),
        1,
        &mut |_, _| {
            veto = true;
            false
        },
    )?;
    if veto {
        return Ok(false);
    }
    r.scan_cursors(pid, usize::MAX, &mut |_group, cursor| {
        let live_lease = cursor.batch_end.is_some()
            && cursor
                .lease_expires_at_us
                .is_none_or(|expires| expires > now_us);
        let recent = cursor.created_at_us >= cutoff_us
            || cursor
                .lease_acquired_at_us
                .is_some_and(|at| at >= cutoff_us)
            || cursor.lease_expires_at_us.is_some_and(|at| at >= cutoff_us);
        if live_lease || recent {
            veto = true;
            false
        } else {
            true
        }
    })?;
    if veto {
        return Ok(false);
    }
    streams_state_on(r, pid).map(|held| !held)
}

/// Does any stream query hold state on partition `pid`? State is keyed
/// (query id, pid, key), so this seeks each query id the keyspace holds and
/// then that query's rows of `pid`: two seeks per query. It used to walk every
/// query's whole state for each idle partition it judged (1,142 rows on stage,
/// 2026-10-21), on the planner thread for each cleanup proposal, which a short
/// cleanup age makes many. Query ids come from the state rows themselves, not
/// the query rows, so state a query left behind still keeps its partition.
fn streams_state_on<R: Reads + ?Sized>(r: &R, pid: Pid) -> Result<bool> {
    let mut from: Vec<u8> = Vec::new();
    while let Some(query) = r.next_query_with_state(&from)? {
        let prefix = keys::streams_state_prefix(&query, pid);
        let mut held = false;
        r.scan_raw(Keyspace::StreamsState, &prefix, &prefix, 1, &mut |_, _| {
            held = true;
            false
        })?;
        if held {
            return Ok(true);
        }
        match keys::streams_state_after(&query) {
            Some(next) => from = next,
            None => break,
        }
    }
    Ok(false)
}
