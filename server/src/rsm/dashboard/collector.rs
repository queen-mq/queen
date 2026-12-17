//! The raft-mode metrics collector, with the node's
//! [`DashStore`](super::store::DashStore) as its sink (PLAN_RAFT.md §10.2:
//! "metrics collector → local.db").
//!
//! Every `METRICS_FLUSH_MS` (default 60 s) it diffs the process counters the
//! raft facade feeds ([`crate::metrics::global`]) into one [`WorkerRow`], one
//! [`SystemRow`] (CPU, RSS, the raft family, the bytes moved, and how full the
//! data directory's filesystem is), and a [`QueueRow`] /
//! [`ParkedRow`] per queue with activity (a Kafka fetch is activity); and it
//! reads each tenant's backlog through the facades' [`BacklogSampler`]s into
//! one [`BacklogRow`] per tenant.
//!
//! One thread per process, started by the first facade that opens.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::{json, Value};

use super::model::{
    trunc_us, BacklogRow, ParkedRow, QueueRow, SystemRow, WorkerRow, US_PER_MIN, US_PER_SEC,
};
use super::store::{DashStore, Flush};
use super::Traffic;
use crate::rsm::replicator::raft::traffic::Channel;

/// The raft family of a [`SystemRow`]: what this node's log and store look
/// like at flush time (`inflight`, `applied_lag`, `log_bytes`, `log_files`,
/// `map_used_pct`), sampled by the facade that started the collector.
pub type RaftGauges = Arc<dyn Fn() -> Option<[f64; 5]> + Send + Sync>;

/// One facade's backlog reading at `now_us`: `(tenant, queue, pending,
/// processing)` for every tenant of its group (`queue` empty: the tenant's
/// total) and every queue holding a backlog, or `None` when this node does not
/// read it (it does not lead the group, or the facade is gone). The counters
/// cannot stand in for it: a message leaves the backlog by an ack, a
/// transaction, a stream cycle, retention or the DLQ, and several consumer
/// groups ack each message once each.
pub type BacklogSampler = Arc<dyn Fn(i64) -> Option<Vec<(String, String, i64, i64)>> + Send + Sync>;

/// One consumer group's lag on one queue, summed over the queue's partitions:
/// the figures `GET /api/v1/consumer-groups` answers (`totalLag`,
/// `maxTimeLag`, `partitionsWithLag`), for `/metrics/prometheus`
/// (queen-mq/queen#146). Queue mode is the group `__QUEUE_MODE__`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GroupLag {
    pub tenant: String,
    pub queue: String,
    pub group: String,
    /// Messages its cursors have not consumed.
    pub pending: u64,
    /// The age of the oldest message it has not consumed, in seconds; 0 when
    /// it has consumed everything.
    pub lag_seconds: i64,
    /// Partitions where it has messages left to consume.
    pub partitions_behind: u64,
    /// Partitions where it has a cursor: the list's `members`, the "of N" of
    /// a queue page's consumer groups. A partition it has never read is
    /// behind without a cursor, so `partitions_behind` can be the larger.
    pub partitions: u64,
}

/// One queue's partitions, counted as the queue list counts them (a
/// filtered group's hidden queue is part of its group, not a queue), in the
/// walk that reads the group lag.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QueuePartitions {
    pub tenant: String,
    pub queue: String,
    pub partitions: u64,
}

/// What one walk of the group lag reads.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct GroupLagRead {
    /// Every group on every queue.
    pub groups: Vec<GroupLag>,
    /// Every queue, with its partitions.
    pub queues: Vec<QueuePartitions>,
}

/// One facade's group lag reading at `now_us`, walking at most `budget`
/// cursors: `(read, every group's pending count from its counter, cursors
/// walked)`, the read `None` past the budget; `None` altogether when this
/// node does not read it (it does not lead the group, or the facade is gone).
pub type GroupLagSampler =
    Arc<dyn Fn(i64, usize) -> Option<(Option<GroupLagRead>, Vec<GroupLag>, usize)> + Send + Sync>;

/// The last flush's group lag, as `/metrics/prometheus` exports it.
#[derive(Clone, Debug, Default)]
pub struct GroupLagSample {
    /// Every group on every queue, by tenant, queue and group.
    pub groups: Vec<GroupLag>,
    /// Every queue's partitions, by tenant and queue.
    pub queues: Vec<QueuePartitions>,
    /// Cursors walked to read them.
    pub cursors: usize,
    /// False when the cursor budget stopped the walk: `groups` and `queues`
    /// are then empty.
    pub complete: bool,
    /// Phase 5: every group's pending count from its group counter, which
    /// apply keeps on every append and ack — what the export falls back to
    /// when the walk stopped, at a cost that follows the groups, not the
    /// partitions. Only `pending` is filled.
    pub counted: Vec<GroupLag>,
}

static GROUP_LAG_SAMPLERS: std::sync::Mutex<Vec<GroupLagSampler>> =
    std::sync::Mutex::new(Vec::new());
static LAST_GROUP_LAG: std::sync::Mutex<Option<GroupLagSample>> = std::sync::Mutex::new(None);

/// Add a facade's group lag sampler (whether or not it started the collector).
pub fn register_group_lag_sampler(f: GroupLagSampler) {
    GROUP_LAG_SAMPLERS
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .push(f);
}

/// The most cursors one flush walks for the group lag and partition gauges,
/// `QUEEN_METRICS_GROUP_LAG_MAX_CURSORS` (default 200,000; 0 turns them off).
fn group_lag_budget() -> usize {
    std::env::var("QUEEN_METRICS_GROUP_LAG_MAX_CURSORS")
        .ok()
        .and_then(|v| v.trim().parse::<usize>().ok())
        .unwrap_or(200_000)
}

/// Read every facade's group lag into [`LAST_GROUP_LAG`]; a node that reads
/// none (a follower) keeps none, so only the leader exports the families.
fn sample_group_lag(now_us: i64) {
    let budget = group_lag_budget();
    let next = if budget == 0 {
        None
    } else {
        let samplers = GROUP_LAG_SAMPLERS
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        let mut out: Option<GroupLagSample> = None;
        let mut left = budget;
        for f in &samplers {
            let Some((read, counted, walked)) = f(now_us, left) else {
                continue;
            };
            let s = out.get_or_insert_with(|| GroupLagSample {
                complete: true,
                ..Default::default()
            });
            s.cursors += walked;
            s.counted.extend(counted);
            left = left.saturating_sub(walked);
            match read {
                Some(r) if s.complete => {
                    s.groups.extend(r.groups);
                    s.queues.extend(r.queues);
                }
                Some(_) => {}
                None => {
                    s.complete = false;
                    s.groups.clear();
                    s.queues.clear();
                }
            }
        }
        out
    };
    *LAST_GROUP_LAG.lock().unwrap_or_else(|p| p.into_inner()) = next;
}

/// The last flush's group lag, or `None` where this node read none.
pub(crate) fn last_group_lag() -> Option<GroupLagSample> {
    LAST_GROUP_LAG
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .clone()
}

static STARTED: AtomicBool = AtomicBool::new(false);

/// Every facade's sampler: a process runs one facade per raft group, and a
/// tenant lives in exactly one group.
static SAMPLERS: std::sync::Mutex<Vec<BacklogSampler>> = std::sync::Mutex::new(Vec::new());

/// Add a facade's backlog sampler (whether or not it started the collector).
pub fn register_backlog_sampler(f: BacklogSampler) {
    SAMPLERS.lock().unwrap_or_else(|p| p.into_inner()).push(f);
}

/// One facade's committed index, or `None` once the facade is gone.
pub type CommitReader = Arc<dyn Fn() -> Option<u64> + Send + Sync>;

/// Every facade's commit reader, in the order they registered (one per raft
/// group): the minute's commits are the sum of each group's.
static COMMIT_READERS: std::sync::Mutex<Vec<CommitReader>> = std::sync::Mutex::new(Vec::new());

/// Add a facade's commit reader (whether or not it started the collector).
pub fn register_commit_reader(f: CommitReader) {
    COMMIT_READERS
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .push(f);
}

/// Each registered group's committed index now, `None` for a facade gone.
fn committed_indexes() -> Vec<Option<u64>> {
    let readers = COMMIT_READERS
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .clone();
    readers.iter().map(|f| f()).collect()
}

/// Entries committed between two readings of [`committed_indexes`]: a group
/// read both times adds what its index moved; a group first read now (it
/// opened in between) or gone adds nothing, so a new group's whole history
/// never lands in one minute.
fn commits_between(prev: &[Option<u64>], now: &[Option<u64>]) -> u64 {
    now.iter()
        .enumerate()
        .filter_map(|(i, n)| {
            let (n, p) = ((*n)?, prev.get(i).copied().flatten()?);
            Some(n.saturating_sub(p))
        })
        .sum()
}

/// The minute's work and connections, beside the raft gauges in a
/// [`SystemRow`]: a rate a second over the flush, and per listener the
/// connections open at flush time and the most open at once since the last.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct Work {
    pub commits_per_sec: f64,
    /// `None` with `QUEEN_RAFT_METRICS=0` (nothing counts the commands).
    pub commands_per_sec: Option<f64>,
    pub transactions_per_sec: f64,
    /// `(listener, open, peak)`.
    pub connections: Vec<(&'static str, i64, i64)>,
}

/// The backlog rows of one flush.
fn sample_backlog(now_us: i64, bucket_us: i64, at_us: i64) -> Vec<BacklogRow> {
    let samplers = SAMPLERS.lock().unwrap_or_else(|p| p.into_inner()).clone();
    samplers
        .iter()
        .filter_map(|f| f(now_us))
        .flatten()
        .map(|(tenant, queue, pending, processing)| BacklogRow {
            bucket_us,
            at_us,
            tenant,
            queue,
            pending,
            processing,
        })
        .collect()
}

/// Start the collector once per process. `node_id` names the rows.
pub fn spawn_once(store: Arc<DashStore>, node_id: u64, gauges: RaftGauges) {
    if STARTED.swap(true, Ordering::AcqRel) {
        return;
    }
    let interval = Duration::from_millis(
        std::env::var("METRICS_FLUSH_MS")
            .ok()
            .and_then(|v| v.trim().parse::<u64>().ok())
            .filter(|v| *v >= 1000)
            .unwrap_or(60_000),
    );
    let spawned = std::thread::Builder::new()
        .name("queen-dash-collector".into())
        .spawn(move || run(store, node_id, gauges, interval));
    if let Err(e) = spawned {
        STARTED.store(false, Ordering::Release);
        tracing::warn!(target: "metrics", error = %e, "raft metrics collector did not start");
    }
}

fn wall_us() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_micros() as i64)
        .unwrap_or(0)
}

fn run(store: Arc<DashStore>, node_id: u64, gauges: RaftGauges, interval: Duration) {
    // The facade installs the process metrics at boot; wait for them.
    let metrics = loop {
        if let Some(m) = crate::metrics::global() {
            break m.clone();
        }
        std::thread::sleep(Duration::from_millis(200));
    };
    let hostname = super::node_label(node_id);
    let port = super::http_port();
    let pid = std::process::id() as i32;
    let started = Instant::now();
    tracing::info!(
        target: "metrics",
        flush_ms = interval.as_millis() as u64,
        node = %hostname,
        "raft metrics collector started"
    );

    let mut last = metrics.snapshot();
    let mut last_pq = metrics.per_queue.snapshot();
    let (mut last_user_us, mut last_sys_us, _) = crate::syscollect::rusage();
    let mut last_evl_sum = metrics.evl_sum_us.load(Ordering::Relaxed);
    let mut last_evl_cnt = metrics.evl_count.load(Ordering::Relaxed);
    let mut last_bytes = ByteCounters::read();
    let mut last_commits = committed_indexes();
    let mut last_commands = crate::rsm::timing::metrics().kinds.planned_total();

    loop {
        std::thread::sleep(interval);
        let now = wall_us();
        let at_us = trunc_us(now, US_PER_SEC);
        let bucket_us = trunc_us(now, US_PER_MIN);

        // --- worker row (per-flush deltas) -------------------------------
        let snap = metrics.snapshot();
        let d = crate::syscollect::delta(&last, &snap);
        last = snap;
        let evl_sum = metrics.evl_sum_us.load(Ordering::Relaxed);
        let evl_cnt = metrics.evl_count.load(Ordering::Relaxed);
        let (d_sum, d_cnt) = (
            evl_sum.saturating_sub(last_evl_sum),
            evl_cnt.saturating_sub(last_evl_cnt),
        );
        last_evl_sum = evl_sum;
        last_evl_cnt = evl_cnt;
        let avg_evl_ms = if d_cnt > 0 {
            ((d_sum / d_cnt) as f64 / 1000.0).round() as i32
        } else {
            0
        };
        let max_evl_ms = (metrics.evl_max_us.swap(0, Ordering::Relaxed) / 1000) as i32;

        let now_pq = metrics.per_queue.snapshot();
        let lag_max = metrics.per_queue.take_lag_max();
        let (mut w_lag_sum, mut w_lag_n) = (0u64, 0u64);
        for (queue, cur) in &now_pq {
            let prev = last_pq.get(queue).copied().unwrap_or_default();
            w_lag_sum += cur.lag_sum_ms.saturating_sub(prev.lag_sum_ms);
            w_lag_n += cur.lag_count.saturating_sub(prev.lag_count);
        }
        let worker = WorkerRow {
            at_us,
            hostname: hostname.clone(),
            worker_id: 0,
            pid,
            push_requests: d.push_requests as i64,
            push_messages: d.push_messages as i64,
            pop_requests: d.pop_requests as i64,
            pop_messages: d.pop_messages as i64,
            ack_requests: d.ack_requests as i64,
            ack_messages: d.ack_messages as i64,
            ack_success: d.ack_success as i64,
            ack_failed: d.ack_failed as i64,
            transactions: d.transactions as i64,
            dlq: d.dlq_moved as i64,
            db_errors: d.db_errors as i64,
            avg_event_loop_lag_ms: avg_evl_ms,
            max_event_loop_lag_ms: max_evl_ms,
            avg_lag_ms: if w_lag_n > 0 {
                (w_lag_sum / w_lag_n) as i64
            } else {
                0
            },
            max_lag_ms: lag_max.values().copied().max().unwrap_or(0) as i64,
            lag_count: w_lag_n as i64,
        };

        // --- system row ---------------------------------------------------
        let (user_us, sys_us, rss) = crate::syscollect::rusage();
        let secs = interval.as_secs_f64().max(1.0);
        // percent × 100, the unit System.vue divides by 100.
        let cpu_user = user_us.saturating_sub(last_user_us) as f64 / (secs * 100.0);
        let cpu_sys = sys_us.saturating_sub(last_sys_us) as f64 / (secs * 100.0);
        super::set_cpu_pct((cpu_user + cpu_sys) / 100.0, secs.round() as u64);
        last_user_us = user_us;
        last_sys_us = sys_us;
        let bytes = ByteCounters::read();
        let traffic = bytes.since(&last_bytes);
        last_bytes = bytes;
        super::set_traffic(traffic);
        // One statvfs per flush, of the directory the disk gate watches: the
        // history behind the dashboard's "disk used over time".
        let disk_space = super::disk_gate().and_then(|g| disk_usage(&g.dir));
        let commits = committed_indexes();
        let commands = crate::rsm::timing::metrics().kinds.planned_total();
        let work = Work {
            commits_per_sec: commits_between(&last_commits, &commits) as f64 / secs,
            commands_per_sec: crate::rsm::timing::enabled()
                .then(|| commands.saturating_sub(last_commands) as f64 / secs),
            transactions_per_sec: d.transactions as f64 / secs,
            connections: crate::metrics::listeners(true)
                .into_iter()
                .map(|c| (c.name, c.open, c.peak))
                .collect(),
        };
        last_commits = commits;
        last_commands = commands;
        super::set_work(super::WorkRates {
            window_s: secs.round() as u64,
            commits_per_sec: work.commits_per_sec,
            commands_per_sec: work.commands_per_sec,
            transactions_per_sec: work.transactions_per_sec,
        });
        let system = SystemRow {
            at_us,
            hostname: hostname.clone(),
            port,
            worker_id: "worker-0".into(),
            sample_count: interval.as_secs().max(1) as i32,
            metrics_json: system_json(
                started.elapsed().as_secs(),
                cpu_user,
                cpu_sys,
                rss,
                gauges(),
                &traffic,
                disk_space,
                &work,
            )
            .to_string(),
        };

        // --- per-queue rows (only queues with activity) --------------------
        let mut parked = crate::syscollect::drain_parked_avg(&metrics, interval);
        let mut queue_rows = Vec::new();
        let mut conflated_now: Vec<(String, String, i64)> = Vec::new();
        let mut lag_now: Vec<(String, String, i64, i64)> = Vec::new();
        let mut parked_rows = Vec::new();
        for (key, cur) in &now_pq {
            let prev = last_pq.get(key).copied().unwrap_or_default();
            let parked_avg = parked.remove(key.as_str()).unwrap_or(0);
            let (tenant, queue) = crate::handlers::split_tenant_queue(key);
            let row = QueueRow {
                bucket_us,
                tenant: tenant.to_string(),
                queue: queue.to_string(),
                pop_messages: cur.pop_count.saturating_sub(prev.pop_count) as i64,
                push_requests: cur.push_requests.saturating_sub(prev.push_requests) as i64,
                push_messages: cur.push_messages.saturating_sub(prev.push_messages) as i64,
                pop_empty: cur.pop_empty.saturating_sub(prev.pop_empty) as i64,
                transactions: cur.transactions.saturating_sub(prev.transactions) as i64,
                ack_requests: cur.ack_requests.saturating_sub(prev.ack_requests) as i64,
                ack_success: cur.ack_success.saturating_sub(prev.ack_success) as i64,
                ack_failed: cur.ack_failed.saturating_sub(prev.ack_failed) as i64,
                avg_lag_ms: {
                    let n = cur.lag_count.saturating_sub(prev.lag_count);
                    if n > 0 {
                        (cur.lag_sum_ms.saturating_sub(prev.lag_sum_ms) / n) as i64
                    } else {
                        0
                    }
                },
                max_lag_ms: lag_max.get(key.as_str()).copied().unwrap_or(0) as i64,
                lag_count: cur.lag_count.saturating_sub(prev.lag_count) as i64,
                parked_count: parked_avg,
                conflated: cur.conflated.saturating_sub(prev.conflated) as i64,
                fetch_messages: cur.fetched.saturating_sub(prev.fetched) as i64,
            };
            // Every queue this process has served, idle ones at 0: a series
            // that disappears when a queue goes quiet cannot resolve an alert.
            lag_now.push((
                row.tenant.clone(),
                row.queue.clone(),
                row.avg_lag_ms,
                row.max_lag_ms,
            ));
            let active = row.push_requests != 0
                || row.push_messages != 0
                || row.pop_messages != 0
                || row.pop_empty != 0
                || row.transactions != 0
                || row.ack_requests != 0
                || row.ack_success != 0
                || row.ack_failed != 0
                || row.conflated != 0
                // A node that only serves Kafka fetches (the consumers are
                // connected to it, the producers to another) still writes the
                // queue's row, or those reads vanish from the views.
                || row.fetch_messages != 0
                || parked_avg != 0;
            if !active {
                continue;
            }
            if parked_avg > 0 {
                parked_rows.push(ParkedRow {
                    bucket_us,
                    tenant: row.tenant.clone(),
                    queue: row.queue.clone(),
                    hostname: hostname.clone(),
                    worker_id: 0,
                    parked_count: parked_avg,
                });
            }
            if row.conflated > 0 {
                conflated_now.push((row.tenant.clone(), row.queue.clone(), row.conflated));
            }
            queue_rows.push(row);
        }
        *LAST_CONFLATED.lock().unwrap_or_else(|p| p.into_inner()) = conflated_now;
        *LAST_QUEUE_LAG.lock().unwrap_or_else(|p| p.into_inner()) = lag_now;
        // Queues that only had parked long-polls this interval.
        for (key, parked_avg) in parked {
            if parked_avg == 0 {
                continue;
            }
            let (tenant, queue) = crate::handlers::split_tenant_queue(&key);
            // Every counter 0, `fetch_messages` included: the queues with any
            // counted activity were written by the loop above.
            queue_rows.push(QueueRow {
                bucket_us,
                tenant: tenant.to_string(),
                queue: queue.to_string(),
                parked_count: parked_avg,
                fetch_messages: 0,
                ..Default::default()
            });
            parked_rows.push(ParkedRow {
                bucket_us,
                tenant: tenant.to_string(),
                queue: queue.to_string(),
                hostname: hostname.clone(),
                worker_id: 0,
                parked_count: parked_avg,
            });
        }
        last_pq = now_pq;

        // Close the partition-churn minutes apply recorded (RAM until then).
        crate::rsm::local_metrics::flush_all_churn(now);

        // Each consumer group's lag, for /metrics/prometheus (leader only).
        sample_group_lag(now);

        store.append(Flush {
            worker: vec![worker],
            system: vec![system],
            queue: queue_rows,
            parked: parked_rows,
            backlog: sample_backlog(now, bucket_us, at_us),
        });
    }
}

/// The byte counters a flush turns into rates: cumulative, read together.
struct ByteCounters {
    at: Instant,
    /// Storage, `(read, written)` ([`crate::syscollect::disk_io_bytes`]).
    disk: Option<(u64, u64)>,
    /// The network interfaces, `(received, sent)` ([`crate::syscollect::net_bytes`]).
    net: Option<(u64, u64)>,
    /// The Raft RPC port ([`crate::rsm::replicator::raft::traffic::totals`]).
    raft: [[u64; 2]; 5],
}

impl ByteCounters {
    fn read() -> ByteCounters {
        ByteCounters {
            at: Instant::now(),
            disk: crate::syscollect::disk_io_bytes(),
            net: crate::syscollect::net_bytes(),
            raft: crate::rsm::replicator::raft::traffic::totals(),
        }
    }

    /// Bytes per second from `prev` to this read, over the time measured
    /// between the two reads. A counter that went back (an interface that
    /// came up again) gives 0 for that interval.
    fn since(&self, prev: &ByteCounters) -> Traffic {
        let secs = self
            .at
            .saturating_duration_since(prev.at)
            .as_secs_f64()
            .max(1.0);
        let rate = |was: u64, now: u64| (now.saturating_sub(was) as f64 / secs).round();
        let pair = |was: Option<(u64, u64)>, now: Option<(u64, u64)>| {
            let ((a0, b0), (a1, b1)) = (was?, now?);
            Some((rate(a0, a1), rate(b0, b1)))
        };
        let mut raft = [[0.0; 2]; 5];
        for (out, (was, now)) in raft.iter_mut().zip(prev.raft.iter().zip(&self.raft)) {
            *out = [rate(was[0], now[0]), rate(was[1], now[1])];
        }
        Traffic {
            window_s: secs.round() as u64,
            disk: pair(prev.disk, self.disk),
            net: pair(prev.net, self.net),
            raft,
        }
    }
}

/// The filesystem holding `dir` as `(used, total)` bytes, measured the way
/// the disk gate measures it: used is the size less what an unprivileged
/// writer may still take ([`crate::syscollect::filesystem_usage`]), so the
/// blocks reserved for root count as used. The same figures
/// `/api/v1/raft/status` reports as `host.disk`. `None` when statvfs fails.
fn disk_usage(dir: &std::path::Path) -> Option<(u64, u64)> {
    let (total, available) = crate::syscollect::filesystem_usage(dir)?;
    Some((total.saturating_sub(available), total))
}

/// The `metrics` JSON of a [`SystemRow`] (every leaf `{avg,min,max,last}`),
/// plus `raft`, and the bytes per second the node moved: `disk` and `network`
/// where the platform says, and `raft_traffic` (its total and each channel).
/// `disk` also carries `used_bytes` / `total_bytes`, the data directory's
/// filesystem at flush time (`disk_space`, [`disk_usage`]).
fn system_json(
    uptime: u64,
    cpu_user: f64,
    cpu_sys: f64,
    rss: u64,
    raft: Option<[f64; 5]>,
    traffic: &Traffic,
    disk_space: Option<(u64, u64)>,
    work: &Work,
) -> Value {
    fn m(v: f64) -> Value {
        json!({ "avg": v, "min": v, "max": v, "last": v })
    }
    let mut body = json!({
        "cpu": { "user_us": m(cpu_user), "system_us": m(cpu_sys) },
        "memory": { "rss_bytes": m(rss as f64), "virtual_bytes": m(0.0) },
        "registries": { "response": m(0.0) },
        "uptime_seconds": uptime,
    });
    let Some(o) = body.as_object_mut() else {
        return body;
    };
    if let Some([inflight, applied_lag, log_bytes, log_files, map_used_pct]) = raft {
        o.insert(
            "raft".into(),
            json!({
                "inflight": m(inflight),
                "applied_lag": m(applied_lag),
                "log_bytes": m(log_bytes),
                "log_files": m(log_files),
                "map_used_pct": m(map_used_pct),
            }),
        );
    }
    // The rates and the space are measured apart, and each pair is left out
    // on its own when it was not measured: a null leaf in the view, never a 0
    // that would chart as an empty disk.
    let mut disk = serde_json::Map::new();
    if let Some((read, written)) = traffic.disk {
        disk.insert("read_bytes_per_sec".into(), m(read));
        disk.insert("written_bytes_per_sec".into(), m(written));
    }
    if let Some((used, total)) = disk_space {
        disk.insert("used_bytes".into(), m(used as f64));
        disk.insert("total_bytes".into(), m(total as f64));
    }
    if !disk.is_empty() {
        o.insert("disk".into(), Value::Object(disk));
    }
    if let Some((received, sent)) = traffic.net {
        o.insert(
            "network".into(),
            json!({ "received_bytes_per_sec": m(received), "sent_bytes_per_sec": m(sent) }),
        );
    }
    let mut rt = serde_json::Map::new();
    let (mut sent, mut received) = (0.0, 0.0);
    for (ch, [s, r]) in Channel::ALL.into_iter().zip(traffic.raft) {
        sent += s;
        received += r;
        rt.insert(
            ch.as_str().into(),
            json!({ "sent_bytes_per_sec": m(s), "received_bytes_per_sec": m(r) }),
        );
    }
    rt.insert("sent_bytes_per_sec".into(), m(sent));
    rt.insert("received_bytes_per_sec".into(), m(received));
    o.insert("raft_traffic".into(), Value::Object(rt));
    // The minute's work: entries committed to the log (every node of a group
    // says the same), the commands the leader put into them, and the
    // transactions this node answered as committed.
    let mut wk = serde_json::Map::new();
    wk.insert("commits_per_sec".into(), m(work.commits_per_sec));
    if let Some(c) = work.commands_per_sec {
        wk.insert("commands_per_sec".into(), m(c));
    }
    wk.insert("transactions_per_sec".into(), m(work.transactions_per_sec));
    o.insert("work".into(), Value::Object(wk));
    // Connections per listener: open at flush time, and the most open at
    // once since the last flush as the leaf's `max`. A node with no listener
    // (the embedded library) leaves the family out.
    // No total: two listeners' peaks fall at different moments, and their
    // sum would overstate the most open at once.
    if !work.connections.is_empty() {
        let mut cn = serde_json::Map::new();
        for &(name, open, peak) in &work.connections {
            cn.insert(name.into(), conn_leaf(open, peak));
        }
        o.insert("connections".into(), Value::Object(cn));
    }
    body
}

/// A connection count's leaf: `max` is the peak since the last flush, the
/// rest the count at flush time.
fn conn_leaf(open: i64, peak: i64) -> Value {
    let (open, peak) = (open as f64, peak.max(open) as f64);
    json!({ "avg": open, "min": open, "max": peak, "last": open })
}

/// The last bucket's conflated count per (tenant, queue): what
/// `queen_queue_conflated_per_minute` exports on `/metrics/prometheus`.
static LAST_CONFLATED: std::sync::Mutex<Vec<(String, String, i64)>> =
    std::sync::Mutex::new(Vec::new());

pub(crate) fn last_conflated() -> Vec<(String, String, i64)> {
    LAST_CONFLATED
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .clone()
}

/// The last bucket's pop lag per (tenant, queue) on THIS process, as
/// (avg ms, max ms): what `queen_queue_pop_lag_milliseconds` exports.
static LAST_QUEUE_LAG: std::sync::Mutex<Vec<(String, String, i64, i64)>> =
    std::sync::Mutex::new(Vec::new());

pub(crate) fn last_queue_lag() -> Vec<(String, String, i64, i64)> {
    LAST_QUEUE_LAG
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .clone()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn commits_add_what_each_group_moved_and_skip_a_new_or_gone_group() {
        assert_eq!(commits_between(&[Some(10)], &[Some(25)]), 15);
        assert_eq!(
            commits_between(&[Some(10), Some(100)], &[Some(12), Some(130)]),
            32,
            "two groups: the sum"
        );
        assert_eq!(
            commits_between(&[Some(10)], &[Some(12), Some(5_000)]),
            2,
            "a group that opened in between brings none of its history"
        );
        assert_eq!(
            commits_between(&[Some(10), Some(7)], &[None, Some(9)]),
            2,
            "a gone group adds nothing"
        );
        assert_eq!(
            commits_between(&[Some(10)], &[Some(4)]),
            0,
            "never negative"
        );
    }

    #[test]
    fn the_minute_row_carries_the_work_and_the_connections() {
        let t = Traffic::default();
        let work = Work {
            commits_per_sec: 12.5,
            commands_per_sec: Some(400.0),
            transactions_per_sec: 3.0,
            connections: vec![("broker", 40, 52), ("proxy", 9, 9)],
        };
        let v = system_json(10, 1.0, 2.0, 3, None, &t, None, &work);
        assert_eq!(v["work"]["commits_per_sec"]["avg"], 12.5);
        assert_eq!(v["work"]["commands_per_sec"]["avg"], 400.0);
        assert_eq!(v["work"]["transactions_per_sec"]["avg"], 3.0);
        let broker = &v["connections"]["broker"];
        assert_eq!(broker["avg"], 40.0, "open at flush time");
        assert_eq!(broker["last"], 40.0);
        assert_eq!(broker["max"], 52.0, "the most open at once in the minute");
        assert_eq!(v["connections"]["proxy"]["avg"], 9.0);
        assert!(
            v["connections"].get("total").is_none(),
            "no summed peak: {v}"
        );

        // Nothing counts the commands with QUEEN_RAFT_METRICS=0, and a node
        // with no listener has no connections: both leaves are left out.
        let quiet = Work {
            commands_per_sec: None,
            connections: vec![],
            ..work
        };
        let v = system_json(10, 1.0, 2.0, 3, None, &t, None, &quiet);
        assert!(v["work"].get("commands_per_sec").is_none(), "{v}");
        assert!(v.get("connections").is_none(), "{v}");
    }

    #[test]
    fn rates_are_per_second_over_the_time_between_the_reads() {
        let t0 = Instant::now();
        let prev = ByteCounters {
            at: t0,
            disk: Some((1_000, 2_000)),
            net: Some((10, 20)),
            raft: [[0, 0]; 5],
        };
        let mut raft = [[0, 0]; 5];
        raft[0] = [6_000, 600];
        let now = ByteCounters {
            at: t0 + Duration::from_secs(60),
            disk: Some((61_000, 2_000)),
            net: Some((5, 620)),
            raft,
        };
        let t = now.since(&prev);
        assert_eq!(t.window_s, 60);
        assert_eq!(t.disk, Some((1_000.0, 0.0)));
        // Received went back (the interface came up again): 0, not a wrap.
        assert_eq!(t.net, Some((0.0, 10.0)));
        assert_eq!(t.raft[0], [100.0, 10.0]);
        assert_eq!(t.raft[4], [0.0, 0.0]);
        // A platform that does not say, at either read, says nothing.
        let blind = ByteCounters {
            disk: None,
            net: None,
            ..now
        };
        assert_eq!(blind.since(&prev).disk, None);
        assert_eq!(prev.since(&blind).net, None);
    }

    #[test]
    fn the_row_carries_the_traffic_families() {
        let mut t = Traffic {
            window_s: 60,
            disk: Some((1.0, 2.0)),
            net: None,
            raft: [[0.0; 2]; 5],
        };
        t.raft[0] = [100.0, 10.0];
        t.raft[1] = [5.0, 50.0];
        let v = system_json(10, 1.0, 2.0, 3, None, &t, None, &Work::default());
        assert_eq!(v["disk"]["read_bytes_per_sec"]["last"], 1.0);
        assert_eq!(v["disk"]["written_bytes_per_sec"]["avg"], 2.0);
        assert!(
            v.get("network").is_none(),
            "no network family where the platform does not say"
        );
        assert_eq!(v["raft_traffic"]["sent_bytes_per_sec"]["last"], 105.0);
        assert_eq!(v["raft_traffic"]["received_bytes_per_sec"]["last"], 60.0);
        assert_eq!(
            v["raft_traffic"]["replication"]["sent_bytes_per_sec"]["last"],
            100.0
        );
        assert_eq!(
            v["raft_traffic"]["forward"]["received_bytes_per_sec"]["last"],
            50.0
        );
        assert_eq!(v["raft_traffic"]["link"]["sent_bytes_per_sec"]["last"], 0.0);
        // The raft gauges keep their family beside it.
        let with_gauges = system_json(
            10,
            1.0,
            2.0,
            3,
            Some([1.0, 2.0, 3.0, 4.0, 5.0]),
            &t,
            None,
            &Work::default(),
        );
        assert_eq!(with_gauges["raft"]["log_files"]["last"], 4.0);
    }

    #[test]
    fn the_row_carries_the_data_disk_space_when_statvfs_answers() {
        let leaf = |v: f64| json!({ "avg": v, "min": v, "max": v, "last": v });
        let mut t = Traffic {
            window_s: 60,
            disk: Some((1.0, 2.0)),
            net: None,
            raft: [[0.0; 2]; 5],
        };
        let (used, total) = (400_000_000_000u64, 1_000_000_000_000u64);
        let v = system_json(
            10,
            1.0,
            2.0,
            3,
            None,
            &t,
            Some((used, total)),
            &Work::default(),
        );
        assert_eq!(v["disk"]["used_bytes"], leaf(4e11));
        assert_eq!(v["disk"]["total_bytes"], leaf(1e12));
        assert_eq!(
            v["disk"]["read_bytes_per_sec"],
            leaf(1.0),
            "beside the rates"
        );
        // A failed statvfs: no space leaves (the view serves null), never 0.
        let v = system_json(10, 1.0, 2.0, 3, None, &t, None, &Work::default());
        let disk = v["disk"].as_object().expect("the rates still");
        assert!(
            !disk.contains_key("used_bytes") && !disk.contains_key("total_bytes"),
            "{disk:?}"
        );
        // A platform without disk rates still records the space, alone.
        t.disk = None;
        let v = system_json(
            10,
            1.0,
            2.0,
            3,
            None,
            &t,
            Some((used, total)),
            &Work::default(),
        );
        let disk = v["disk"].as_object().expect("the space alone");
        assert_eq!(disk.len(), 2, "{disk:?}");
        assert_eq!(disk["used_bytes"]["last"], 4e11);
        // Neither measured: no `disk` family at all, as before.
        assert!(
            system_json(10, 1.0, 2.0, 3, None, &t, None, &Work::default())
                .get("disk")
                .is_none()
        );
    }

    #[cfg(unix)]
    #[test]
    fn disk_usage_answers_on_a_real_directory_and_none_where_statvfs_fails() {
        let dir = std::env::temp_dir();
        let (used, total) = disk_usage(&dir).expect("statvfs of the temp dir");
        assert!(total > 0 && used <= total, "{used} {total}");
        assert_eq!(disk_usage(&dir.join("queen-no-such-dir/x")), None);
    }
}
