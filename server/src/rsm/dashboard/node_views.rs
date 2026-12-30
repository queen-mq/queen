//! Raft-mode implementations of the dashboard's node-metric views.
//!
//! Raft mode has no database: every node keeps its own [`WorkerRow`] /
//! [`SystemRow`] / [`QueueRow`] rows (see [`super::model`]). A dashboard read
//! asks every node for them, one slice of time after the other
//! ([`super::gather`]), and the sums below ([`Fold`]) take each slice and then
//! write the JSON the dashboard expects (same keys, nesting, types, null / 0 /
//! `[]` semantics, ordering and bucket rules), so the Vue dashboard (app/src)
//! works unchanged.
//!
//! | sums | route |
//! |---|---|
//! | [`SystemMetricsFold`] | `GET /api/v1/analytics/system-metrics` (handlers/analytics.rs:84) |
//! | [`WorkerMetricsFold`] | `GET /api/v1/analytics/worker-metrics` (handlers/analytics.rs:97) |
//! | [`StatusFold`] | `GET /api/v1/status` (handlers/status.rs:106) |
//!
//! None of the three handlers post-processes the result: it is served
//! verbatim, so these write the whole body.
//!
//! Rules shared by the three, kept consistent on purpose:
//!
//! * **Rows in**: the rows of the view's `span`, slice by slice. The range is
//!   applied here once more, because the lifetime totals, `statsAge` and the
//!   2- / 5-minute worker lists read outside it.
//! * **Filters** are the object built with `filters_from_query(params, KEYS)`
//!   (handlers/mod.rs:671, non-empty query values only); the `*_FILTER_KEYS`
//!   constants are those KEYS. A value is read as a JSON string as is, JSON
//!   null or a missing key as null, any other JSON value as its JSON text.
//! * **Range**: `from` / `to` default to `now - 1 h` / `now`, both bounds
//!   inclusive. A value that does not parse (or a `workerId` that is not an
//!   integer) answers `{"error": "<message>"}`: a caller maps a top-level
//!   `error` key to 400.
//! * **Bucket width** from the range length in minutes (`EXTRACT(EPOCH ...) / 60`
//!   assigned to an INTEGER, i.e. rounded half away from zero): `<= 60` gives 1,
//!   `<= 360` gives 5, `<= 1440` gives 15, `<= 10080` gives 60, anything longer
//!   360. A row's bucket is `date_trunc('minute', t) - (minute_of_hour(t) %
//!   width)` minutes in UTC, so the 360-minute width buckets by the HOUR while
//!   the per-second rates still divide by 21 600 s.
//! * **Timestamps**: `timeRange` and the system-metrics points are
//!   `YYYY-MM-DDTHH:MM:SS.mmmZ`, the throughput points and `lastSeen`
//!   `YYYY-MM-DDTHH:MM:SSZ`.
//! * **Numbers**: sums, counts and `ROUND(x)` are JSON integers; `ROUND(x, n)`
//!   and unrounded numeric divisions are JSON floats. Integer arithmetic is
//!   exact (i128) and rounds half away from zero like `numeric`.
//! * **Duplicate rows** collapse the way the tables' unique keys collapse them:
//!   `system_metrics` keeps the LAST row per `(timestamp, hostname, port,
//!   worker_id)` (its insert upserts), `worker_metrics` the FIRST per
//!   `(hostname, worker_id, pid, bucket_time)` (its insert does nothing on
//!   conflict, and neither does the summary trigger).
//! * **Lifetime totals**: the sums over ALL worker rows that came, whatever
//!   the range (the older ones as one row per node,
//!   [`DashStore::rows`](super::store::DashStore::rows)): they cover what the
//!   nodes still retain, not the cell's whole life.
//! * **Not measured in raft mode**: `worker_metrics.db_connections` /
//!   `avg_free_slots` / `min_free_slots` have no [`WorkerRow`] field, so every
//!   key read from them is null; the job-queue and backoff keys are null too.
//!   The `database` gauge family is absent from raft `metrics_json`, so its
//!   leaves and the `dbPool*` points are null.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::OnceLock;

use serde_json::value::{to_raw_value, RawValue};
use serde_json::{json, Map, Number, Value};

use super::gather::{
    open_object, tree_bytes, write_list, Ask, Fold, Out, Point, PointsAsk, Rows, Slice, Span, Stop,
};
use super::model::*;
use super::store::DashStore;

/// Query keys `GET /api/v1/analytics/system-metrics` turns into the filter
/// object (handlers/analytics.rs:88).
pub const SYSTEM_METRICS_FILTER_KEYS: [&str; 4] = ["from", "to", "hostname", "workerId"];

/// Query keys `GET /api/v1/analytics/worker-metrics` turns into the filter
/// object (handlers/analytics.rs:101). `queue` is forwarded, but it is never
/// used to filter.
pub const WORKER_METRICS_FILTER_KEYS: [&str; 5] = ["from", "to", "queue", "hostname", "workerId"];

/// Query keys `GET /api/v1/status` turns into the filter object
/// (handlers/status.rs:110).
pub const STATUS_FILTER_KEYS: [&str; 5] = ["from", "to", "queue", "namespace", "task"];

// ---------------------------------------------------------------------------
// What the status says beside the rows
// ---------------------------------------------------------------------------

/// Everything the status reads that is not a dashboard row: the answering
/// node's store has it. The view is cell-wide: there is no tenant predicate
/// anywhere, so nothing here is tenant-filtered.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct StatusState {
    /// Every queue of every tenant, each with its `queen.stats` 'queue' row
    /// (`queen.queues LEFT JOIN queen.stats`, 019:964). Serves the `queues`
    /// list (filtered by queue / namespace / task, and only queues whose
    /// `total_messages > 0`), the cell-wide `messages.pending` / `processing`
    /// sums (never filtered, 019:979), and the namespace / task lookup of the
    /// queue-scoped throughput branch: that branch's `JOIN queen.queues`, so
    /// rows of a queue that is not listed here are dropped.
    pub queues: Vec<StatusQueue>,
    /// Consumer-group lease rows. Any cursor may be passed: only the rows
    /// whose `lease_expires_us` is set and later than `now_us` count (it does
    /// not look at `worker_id`).
    pub leases: Vec<StatusLease>,
    /// `queen.log_dlq`, aggregated (019:1044).
    pub dlq: StatusDlq,
}

impl StatusState {
    /// What it takes in memory, and what counting its leases and errors takes
    /// on top.
    fn bytes(&self) -> u64 {
        let text = |t: &Option<String>| t.as_ref().map_or(0, String::capacity);
        let queues: usize = self
            .queues
            .iter()
            .map(|q| {
                q.id.capacity()
                    + q.tenant.capacity()
                    + q.name.capacity()
                    + text(&q.namespace)
                    + text(&q.task)
            })
            .sum();
        let errors: usize = self.dlq.errors.iter().map(|e| text(&e.error)).sum();
        let lists = self.queues.capacity() * std::mem::size_of::<StatusQueue>()
            + self.leases.capacity() * std::mem::size_of::<StatusLease>()
            + self.dlq.errors.capacity() * std::mem::size_of::<DlqErrorCount>();
        (queues + errors + lists) as u64
            + tree_bytes::<u64, ()>(self.leases.len())
            + tree_bytes::<&str, i128>(self.dlq.errors.len())
    }
}

/// One queue and its aggregated stats row. A queue with no stats row yet
/// reads as all zeros.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StatusQueue {
    /// `queen.queues.id` as text (raft: the queue's UUID string).
    pub id: String,
    /// The tenant key [`QueueRow::tenant`] / [`ChurnRow::tenant`] carry: joins
    /// those rows to this queue. Not emitted.
    pub tenant: String,
    /// `queen.queues.name`.
    pub name: String,
    /// `queen.queues.namespace`; `None` is emitted as null (matched by no
    /// namespace filter). An empty string is a value, not the same as absent.
    pub namespace: Option<String>,
    /// `queen.queues.task`; `None` is emitted as null.
    pub task: Option<String>,
    /// `stats.child_count`: the queue's live partitions.
    pub partitions: i64,
    /// `stats.total_messages`: retained frames, the sum over the partitions of
    /// `GREATEST(last_offset - log_start + 1, 0)`.
    pub total_messages: i64,
    /// `stats.pending_messages`: the sum over the partitions of
    /// `GREATEST(last_offset - GREATEST(worst, log_start - 1), 0)`, where worst
    /// is `MIN(committed)` over the named consumer groups, else the
    /// `__QUEUE_MODE__` cursor, else -1.
    pub pending_messages: i64,
    /// `stats.processing_messages`: `LEAST(Σ live leases' (batch_end -
    /// committed), pending_messages)`.
    pub processing_messages: i64,
    /// `stats.completed_messages`: `GREATEST(0, total - pending - dlq)`,
    /// emitted as the queue's `totalConsumed`.
    pub completed_messages: i64,
}

/// One consumer-group lease row, reduced to what the lease block reads.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StatusLease {
    /// `partition_id` (raft: the partition's pid). Only compared for equality
    /// (`partitionsWithLeases` is a distinct count).
    pub partition_id: u64,
    /// `committed`: the last acked offset, -1 when nothing is acked.
    pub committed: i64,
    /// `batch_end`: inclusive end of the leased batch; `None` when unset.
    pub batch_end: Option<i64>,
    /// `lease_expires_at` in epoch microseconds; `None` when unset.
    pub lease_expires_us: Option<i64>,
}

/// Dead-letter counts aggregated over every tenant.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StatusDlq {
    /// `SELECT COUNT(*) FROM queen.log_dlq`.
    pub current_messages: i64,
    /// `COUNT(DISTINCT partition_id)` over `queen.log_dlq`.
    pub affected_partitions: i64,
    /// Row counts per distinct `error` text. The view groups them by error
    /// text (defaulting to `"unknown"`), orders by count descending (ties are
    /// unspecified) and keeps five. Entries with a count below 1 are ignored:
    /// a group exists only when it has rows.
    pub errors: Vec<DlqErrorCount>,
}

/// Rows of `queen.log_dlq` carrying one `error` text.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DlqErrorCount {
    /// `error`; `None` reports as `"unknown"`.
    pub error: Option<String>,
    pub count: i64,
}

// ---------------------------------------------------------------------------
// GET /api/v1/analytics/system-metrics
// ---------------------------------------------------------------------------

/// The body of `GET /api/v1/analytics/system-metrics` (handlers/analytics.rs:84).
///
/// Filters ([`SYSTEM_METRICS_FILTER_KEYS`]): `from`, `to`, `hostname` (exact),
/// `workerId` (exact text: the rows' `"worker-0"`). One point per replica
/// `(hostname, port, workerId)` and bucket. Every gauge leaf is `{avg, min,
/// max, last}`: `avg` is `Σ(avg × sample_count) / Σ sample_count` with the
/// denominator over every row of the bucket, `min` / `max` run over the rows
/// that carry the leaf, `last` is the bucket's latest row's value (null when
/// that row lacks it).
///
/// Every path it aggregates is named (`gauges`) rather than found by walking
/// the object: `database` and `threadpool` come out as null leaves
/// (raft rows carry no `database` family and no collector writes
/// `threadpool`), `uptime_seconds` is dropped, and `shared_state` keeps its
/// mixed shape (`enabled` is `bool_or`, the counters are the latest row's
/// `last`, `queue_backoff_summary` the latest value present; the raft
/// collector writes no `shared_state`, so all of it is null there; no view
/// reads it). There is also a `raft.{inflight, applied_lag, log_bytes,
/// log_files, map_used_pct}` family, and the bytes per second the node moved:
/// `disk.{read,written}_bytes_per_sec` and
/// `network.{received,sent}_bytes_per_sec` (null where its platform does not
/// say) and `raft_traffic.{sent,received}_bytes_per_sec`, in total and per
/// channel; and how full the data directory's filesystem was at each flush,
/// `disk.{used,total}_bytes` (the disk gate's measure; null on rows written
/// before the collector recorded it, 2.7.0-beta.1 and older, and where statvfs
/// failed). All aggregated the same way as the other gauges: a chart of the
/// space reads `last` or `max`, since `avg` counts a row without the leaf in
/// its denominator (the bucket a node was upgraded in reads low). Replicas are
/// ordered by `(hostname, port, workerId)`, points by time ascending.
///
/// Each node makes the points of its own rows ([`points_of`]). A node of an
/// older release sends rows, and so does every node for a slice inside a
/// bucket: those are added up here, with the same sums.
#[derive(Clone)]
pub struct SystemMetricsFold {
    range: Range,
    of: PointsAsk,
    replicas: BTreeMap<ReplicaKey, Replica>,
    /// The rows of each node, by its place in a slice.
    open: Vec<OpenPoints>,
}

/// `(hostname, port, workerId)`.
type ReplicaKey = (String, i32, String);

/// The points of one replica.
#[derive(Clone, Default)]
struct Replica {
    /// By bucket: of how many rows the point is made, the place of its node in
    /// a slice, and its text.
    points: BTreeMap<i64, (u32, usize, Box<RawValue>)>,
    texts: u64,
}

/// Rows on their way into points: the bucket of each replica that its latest
/// rows are in.
#[derive(Clone, Default)]
struct OpenPoints(BTreeMap<ReplicaKey, (i64, PointAcc)>);

impl OpenPoints {
    /// Add a row of `bucket`. Rows come oldest first: one of a later bucket
    /// ends the point before it, which is given back.
    fn add(&mut self, bucket: i64, row: &SystemRow) -> Option<Point> {
        let key = (row.hostname.clone(), row.port, row.worker_id.clone());
        let ended = match self.0.get(&key) {
            Some((open, _)) if *open != bucket => self.0.remove_entry(&key),
            _ => None,
        };
        let (_, acc) = self
            .0
            .entry(key)
            .or_insert_with(|| (bucket, PointAcc::new()));
        acc.add(row);
        ended.map(|(key, (bucket, acc))| acc.point(key, bucket))
    }

    fn end(&mut self) -> impl Iterator<Item = Point> {
        std::mem::take(&mut self.0)
            .into_iter()
            .map(|(key, (bucket, acc))| acc.point(key, bucket))
    }

    fn bytes(&self) -> u64 {
        let strings: usize = self
            .0
            .keys()
            .map(|(h, _, w)| h.capacity() + w.capacity())
            .sum();
        tree_bytes::<ReplicaKey, (i64, PointAcc)>(self.0.len())
            + (strings + self.0.len() * std::mem::size_of_val(gauges())) as u64
    }
}

/// The most system rows that one ask makes into points: about a tenth of a
/// second of work, while the asker waits.
const MOST_ROWS: u64 = 4_096;

/// The points of this node's system rows in a slice of whole buckets, or how
/// large they would be when that is more than `most` bytes. The rows are read a
/// minute at a time and parsed one at a time.
pub fn points_of(store: &DashStore, ask: &Ask, of: &PointsAsk, most: u64) -> Rows {
    let too_large = |bytes: i128| Rows {
        too_large: Some(
            u64::try_from(bytes)
                .unwrap_or(u64::MAX)
                .max(most.saturating_add(1)),
        ),
        ..Default::default()
    };
    let count = store.system_count(ask.from_us, ask.to_us);
    if count > MOST_ROWS {
        return too_large(i128::from(most) * i128::from(count) / i128::from(MOST_ROWS));
    }
    let mut open = OpenPoints::default();
    let mut points: Vec<Point> = Vec::new();
    let mut text = Rows::EMPTY_TEXT;
    let mut at = ask.from_us;
    while let Some((rows, next)) = store.system_minute(at, ask.to_us) {
        for row in dedup_systems(&rows) {
            if of.takes(&row.hostname, &row.worker_id) {
                let ended = open.add(bucket_start(row.at_us, of.bucket_minutes), row);
                text += ended.as_ref().map_or(0, Point::text_cost);
                points.extend(ended);
            }
        }
        at = next;
        if text > most {
            // The rest of the slice is taken for as full as this part of it.
            let (all, read) = (span(ask.from_us, ask.to_us), span(ask.from_us, at));
            return too_large(i128::from(text) * all / read.max(1));
        }
    }
    points.extend(open.end());
    let rows = Rows {
        points,
        ..Default::default()
    };
    match rows.text_cost() {
        cost if cost > most => too_large(i128::from(cost)),
        _ => rows,
    }
}

fn span(from_us: i64, to_us: i64) -> i128 {
    i128::from(to_us) - i128::from(from_us)
}

impl SystemMetricsFold {
    pub fn new(filters: &Map<String, Value>, now_us: i64) -> Result<SystemMetricsFold, String> {
        let range = Range::resolve(filters, now_us)?;
        Ok(SystemMetricsFold {
            range,
            of: PointsAsk {
                bucket_minutes: range.bucket_minutes,
                hostname: filter_text(filters, "hostname"),
                worker_id: filter_text(filters, "workerId"),
            },
            replicas: BTreeMap::new(),
            open: Vec::new(),
        })
    }

    /// The window whose system rows it takes.
    pub fn span(&self) -> Span {
        self.range.span()
    }

    /// The points it takes instead of rows.
    pub fn points(&self) -> PointsAsk {
        self.of.clone()
    }

    /// Two nodes have a point of the same replica when one has the data
    /// directory of the other: the point made of more rows counts, and of two
    /// alike the later node's, whichever is ready first.
    fn put(&mut self, node: usize, p: Point) {
        let r = self
            .replicas
            .entry((p.hostname, p.port, p.worker_id))
            .or_default();
        if r.points
            .get(&p.bucket_us)
            .is_some_and(|(rows, of, _)| (*rows, *of) > (p.rows, node))
        {
            return;
        }
        r.texts += p.json.get().len() as u64;
        if let Some((_, _, old)) = r.points.insert(p.bucket_us, (p.rows, node, p.json)) {
            r.texts -= old.get().len() as u64;
        }
    }
}

impl Fold for SystemMetricsFold {
    fn add(&mut self, slice: Slice) {
        if self.open.len() < slice.nodes.len() {
            self.open
                .resize_with(slice.nodes.len(), OpenPoints::default);
        }
        for (node, rows) in slice.nodes.into_iter().enumerate() {
            for p in rows.points {
                self.put(node, p);
            }
            for row in dedup_systems(&rows.system) {
                if self.range.contains(row.at_us) && self.of.takes(&row.hostname, &row.worker_id) {
                    let bucket = self.range.bucket(row.at_us);
                    if let Some(ended) = self.open[node].add(bucket, row) {
                        self.put(node, ended);
                    }
                }
            }
        }
    }

    fn end(&mut self) {
        for (node, mut open) in std::mem::take(&mut self.open).into_iter().enumerate() {
            for p in open.end() {
                self.put(node, p);
            }
        }
    }

    fn held(&self) -> u64 {
        let replicas = self.replicas.iter().map(|((host, _, worker), r)| {
            (host.capacity() + worker.capacity()) as u64
                + tree_bytes::<i64, (u32, usize, Box<RawValue>)>(r.points.len())
                + r.texts
        });
        tree_bytes::<ReplicaKey, Replica>(self.replicas.len())
            + replicas.sum::<u64>()
            + (self.open.capacity() * std::mem::size_of::<OpenPoints>()) as u64
            + self.open.iter().map(OpenPoints::bytes).sum::<u64>()
    }

    fn write(&self, missing: &[u64], out: &mut Out) -> Result<(), Stop> {
        open_object(
            out,
            &json!({
                "timeRange": self.range.time_range_json(),
                "replicaCount": self.replicas.len(),
                "bucketMinutes": self.range.bucket_minutes,
                "pointCount": self.replicas.values().map(|r| r.points.len()).sum::<usize>(),
                "nodesMissing": missing,
            }),
        )?;
        out(",\"replicas\":[")?;
        for (i, ((host, port, worker), r)) in self.replicas.iter().enumerate() {
            if i > 0 {
                out(",")?;
            }
            open_object(
                out,
                &json!({"hostname": host, "port": port, "workerId": worker}),
            )?;
            write_list(
                out,
                "timeSeries",
                r.points.values().map(|(_, _, p)| p.get()),
            )?;
            out("}")?;
        }
        out("]}")
    }
}

/// One value of a point in the making: how the rows of a bucket, oldest first,
/// make it.
#[derive(Clone)]
enum Leaf {
    /// `{avg, min, max, last}` of a gauge.
    Stats {
        /// `Σ(avg × sample_count)` over the rows that carry the gauge.
        weighted: Option<f64>,
        min: Option<(f64, Value)>,
        max: Option<(f64, Value)>,
        last: Value,
    },
    /// `(array_agg((leaf->>'last')::numeric ORDER BY timestamp DESC))[1]`: the
    /// latest row's value, null when that row lacks it (array_agg keeps NULLs,
    /// so an older row never stands in).
    Last(Value),
    /// `bool_or((path)::boolean)`: null when no row carries the flag.
    AnyTrue(Option<bool>),
    /// `(array_agg(path ORDER BY timestamp DESC) FILTER (WHERE path IS NOT
    /// NULL))[1]`: the latest row in which the key is present. A JSON null
    /// still counts as present; only a missing key does not.
    Present(Option<Value>),
}

impl Leaf {
    const STATS: Leaf = Leaf::Stats {
        weighted: None,
        min: None,
        max: None,
        last: Value::Null,
    };

    /// `v` is what the row has at this leaf's path, `samples` what the row
    /// weighs.
    fn add(&mut self, v: Option<&Value>, samples: i64) {
        let of = |key: &str| numeric(v.and_then(|v| v.get(key)));
        let latest = || of("last").map_or(Value::Null, |(_, raw)| raw);
        match self {
            Leaf::Stats {
                weighted,
                min,
                max,
                last,
            } => {
                if let Some((avg, _)) = of("avg") {
                    *weighted.get_or_insert(0.0) += avg * samples as f64;
                }
                if let Some(new) = of("min") {
                    if min.as_ref().is_none_or(|old| new.0 < old.0) {
                        *min = Some(new);
                    }
                }
                if let Some(new) = of("max") {
                    if max.as_ref().is_none_or(|old| new.0 > old.0) {
                        *max = Some(new);
                    }
                }
                *last = latest();
            }
            Leaf::Last(last) => *last = latest(),
            Leaf::AnyTrue(any) => {
                if let Some(b) = boolean(v) {
                    *any = Some(any.unwrap_or(false) || b);
                }
            }
            Leaf::Present(present) => {
                if let Some(v) = v {
                    *present = Some(v.clone());
                }
            }
        }
    }

    /// `weight`: `NULLIF(SUM(sample_count), 0)` over every row of the bucket,
    /// also those without this leaf.
    fn json(self, weight: i64) -> Value {
        match self {
            Leaf::Stats {
                weighted,
                min,
                max,
                last,
            } => json!({
                "avg": match weighted {
                    Some(sum) if weight != 0 => float(sum / weight as f64),
                    _ => Value::Null,
                },
                "min": min.map_or(Value::Null, |(_, raw)| raw),
                "max": max.map_or(Value::Null, |(_, raw)| raw),
                "last": last,
            }),
            Leaf::Last(last) => last,
            Leaf::AnyTrue(any) => any.map_or(Value::Null, Value::Bool),
            Leaf::Present(present) => present.unwrap_or(Value::Null),
        }
    }
}

/// Every value of a point: its path, which is the same in a row's
/// `metrics_json` and in the answer, and what it is before the first row.
fn gauges() -> &'static [(Vec<&'static str>, Leaf)] {
    use crate::rsm::replicator::raft::traffic::Channel;
    static GAUGES: OnceLock<Vec<(Vec<&'static str>, Leaf)>> = OnceLock::new();
    GAUGES.get_or_init(|| {
        const STATS: &[&str] = &[
            "cpu.user_us",
            "cpu.system_us",
            "memory.rss_bytes",
            "memory.virtual_bytes",
            "database.pool_size",
            "database.pool_idle",
            "database.pool_active",
            "threadpool.db.pool_size",
            "threadpool.db.queue_size",
            "threadpool.system.pool_size",
            "threadpool.system.queue_size",
            "registries.response",
            "raft.inflight",
            "raft.applied_lag",
            "raft.log_bytes",
            "raft.log_files",
            "raft.map_used_pct",
            "disk.read_bytes_per_sec",
            "disk.written_bytes_per_sec",
            "disk.used_bytes",
            "disk.total_bytes",
            "network.received_bytes_per_sec",
            "network.sent_bytes_per_sec",
            // The node's total over the Raft RPC port; each channel is below.
            "raft_traffic.sent_bytes_per_sec",
            "raft_traffic.received_bytes_per_sec",
            // The minute's work (collector.rs `Work`): commits into the log,
            // the commands the leader planned, the transactions this node
            // committed.
            "work.commits_per_sec",
            "work.commands_per_sec",
            "work.transactions_per_sec",
        ];
        const LAST: &[&str] = &[
            "shared_state.sidecar_ops.push.count",
            "shared_state.sidecar_ops.push.latency_us",
            "shared_state.sidecar_ops.push.items",
            "shared_state.sidecar_ops.pop.count",
            "shared_state.sidecar_ops.pop.latency_us",
            "shared_state.sidecar_ops.pop.items",
            "shared_state.sidecar_ops.ack.count",
            "shared_state.sidecar_ops.ack.latency_us",
            "shared_state.sidecar_ops.ack.items",
            "shared_state.queue_backoff.queues_with_backoff",
            "shared_state.queue_backoff.total_backed_off_groups",
            "shared_state.queue_backoff.avg_interval_ms",
            "shared_state.queue_config_cache.size",
            "shared_state.queue_config_cache.hits",
            "shared_state.queue_config_cache.misses",
            "shared_state.consumer_presence.queues_tracked",
            "shared_state.consumer_presence.servers_tracked",
            "shared_state.consumer_presence.total_registrations",
            "shared_state.server_health.alive",
            "shared_state.server_health.dead",
            "shared_state.transport.sent",
            "shared_state.transport.received",
            "shared_state.transport.dropped",
        ];
        let path = |p: &'static str| p.split('.').collect::<Vec<_>>();
        let mut all: Vec<(Vec<&'static str>, Leaf)> = Vec::new();
        all.extend(STATS.iter().map(|p| (path(p), Leaf::STATS)));
        for ch in Channel::ALL {
            for way in ["sent_bytes_per_sec", "received_bytes_per_sec"] {
                all.push((vec!["raft_traffic", ch.as_str(), way], Leaf::STATS));
            }
        }
        for name in crate::metrics::LISTENER_NAMES {
            all.push((vec!["connections", name], Leaf::STATS));
        }
        all.extend(LAST.iter().map(|p| (path(p), Leaf::Last(Value::Null))));
        all.push((path("shared_state.enabled"), Leaf::AnyTrue(None)));
        all.push((
            path("shared_state.queue_backoff_summary"),
            Leaf::Present(None),
        ));
        all
    })
}

/// One point in the making: the sums over the rows of one replica and bucket,
/// which come oldest first and once each.
#[derive(Clone)]
struct PointAcc {
    rows: u32,
    /// `Σ sample_count`.
    weight: i64,
    /// In the order of [`gauges`].
    leaves: Vec<Leaf>,
}

impl PointAcc {
    fn new() -> PointAcc {
        PointAcc {
            rows: 0,
            weight: 0,
            leaves: gauges().iter().map(|(_, leaf)| leaf.clone()).collect(),
        }
    }

    /// A `metrics_json` that does not parse reads as JSON null: the row still
    /// counts (its `sample_count` weighs every `avg`), every leaf of it is
    /// missing.
    fn add(&mut self, row: &SystemRow) {
        let metrics: Value = serde_json::from_str(&row.metrics_json).unwrap_or(Value::Null);
        let samples = i64::from(row.sample_count);
        self.rows += 1;
        self.weight += samples;
        for ((path, _), leaf) in gauges().iter().zip(&mut self.leaves) {
            leaf.add(at(&metrics, path), samples);
        }
    }

    /// The element of `timeSeries`.
    fn json(self, bucket: i64) -> Value {
        let mut metrics = Map::new();
        for ((path, _), leaf) in gauges().iter().zip(self.leaves) {
            put_at(&mut metrics, path, leaf.json(self.weight));
        }
        json!({
            "timestamp": ts_ms(bucket),
            "sampleCount": self.weight,
            "metrics": metrics,
        })
    }

    fn point(self, (hostname, port, worker_id): ReplicaKey, bucket_us: i64) -> Point {
        Point {
            hostname,
            port,
            worker_id,
            bucket_us,
            rows: self.rows,
            json: to_raw_value(&self.json(bucket_us)).unwrap_or_default(),
        }
    }
}

/// Set `v` at `path`, with the objects on the way.
fn put_at(object: &mut Map<String, Value>, path: &[&str], v: Value) {
    match path {
        [] => {}
        [key] => {
            object.insert(key.to_string(), v);
        }
        [key, rest @ ..] => {
            let inner = object
                .entry(key.to_string())
                .or_insert_with(|| Value::Object(Map::new()));
            if let Value::Object(inner) = inner {
                put_at(inner, rest, v);
            }
        }
    }
}

// ---------------------------------------------------------------------------
// GET /api/v1/analytics/worker-metrics
// ---------------------------------------------------------------------------

/// The body of `GET /api/v1/analytics/worker-metrics` (handlers/analytics.rs:97).
///
/// Filters ([`WORKER_METRICS_FILTER_KEYS`]): `from`, `to`, `hostname`,
/// `workerId` (cast to integer; not an integer answers with an error) and
/// `queue`, which is ignored. `hostname` / `workerId` narrow `timeSeries`
/// only.
///
/// * `timeSeries`: one point per bucket over the rows of every node, newest
///   first; counters summed, `avgEventLoopLagMs` = `ROUND(AVG(..))`,
///   `avgLagMs` = `ROUND(Σ(avg_lag × lag_count) / Σ lag_count)` (0 when no lag
///   was sampled), per-second rates = `ROUND(sum / (bucketMinutes × 60), 2)`,
///   `jobsDone` = push requests.
/// * `workers`: rows of the last 5 minutes by `(hostname, workerId)`, no
///   filter applied.
/// * `queues`: the [`QueueRow`]s in range grouped by queue NAME (not
///   tenant-filtered: it takes every tenant's rows), `avgLagMs` weighted by
///   `pop_count`, ordered by `popCount`
///   descending (ties by name).
/// * `summary`: the lifetime totals (see the module notes) over every row.
#[derive(Clone)]
pub struct WorkerMetricsFold {
    range: Range,
    hostname: Option<String>,
    worker_id: Option<i32>,
    /// The first moment of `workers`.
    since: i64,
    buckets: BTreeMap<i64, WorkerAcc>,
    /// By `(hostname, workerId)`.
    workers: BTreeMap<(String, i32), WorkerAcc>,
    queues: BTreeMap<String, QueueLagAcc>,
    totals: Totals,
}

impl WorkerMetricsFold {
    pub fn new(filters: &Map<String, Value>, now_us: i64) -> Result<WorkerMetricsFold, String> {
        // Validation order: from, to, hostname, workerId, bucket width.
        let (from_us, to_us) = parse_range(filters, now_us)?;
        let hostname = filter_text(filters, "hostname");
        let worker_id = filter_int(filters, "workerId")?;
        Ok(WorkerMetricsFold {
            range: Range::new(from_us, to_us)?,
            hostname,
            worker_id,
            since: now_us.saturating_sub(5 * US_PER_MIN),
            buckets: BTreeMap::new(),
            workers: BTreeMap::new(),
            queues: BTreeMap::new(),
            totals: Totals::default(),
        })
    }

    /// The window whose worker and queue rows it takes, with the totals. A
    /// range that ends before it begins has no points, but `workers` and
    /// `summary` still read the rows between the two.
    pub fn span(&self) -> Span {
        self.range.span_either_way()
    }

    fn point(&self, bucket: i64, a: &WorkerAcc) -> Value {
        let range = &self.range;
        json!({
            "timestamp": ts_s(bucket),
            "pushMessages": int(a.push_msg),
            "popMessages": int(a.pop_msg),
            "ackMessages": int(a.ack_msg),
            "pushRequests": int(a.push_req),
            "popRequests": int(a.pop_req),
            "ackRequests": int(a.ack_req),
            "jobsDone": int(a.push_req),
            "pushPerSecond": range.rate(a.push_msg),
            "popPerSecond": range.rate(a.pop_msg),
            "ackPerSecond": range.rate(a.ack_msg),
            "avgEventLoopLagMs": a.avg_event_loop(),
            "maxEventLoopLagMs": opt_int(a.el_max),
            "avgFreeSlots": Value::Null,
            "minFreeSlots": Value::Null,
            "dbConnections": Value::Null,
            "avgJobQueueSize": Value::Null,
            "maxJobQueueSize": Value::Null,
            "backoffSize": Value::Null,
            "avgLagMs": if a.lag_count > 0 {
                int(div_round(a.lag_weighted, a.lag_count))
            } else {
                int(0)
            },
            "maxLagMs": opt_int(a.lag_max),
            "lagCount": int(a.lag_count),
            "dbErrors": int(a.db_errors),
            "ackSuccess": int(a.ack_success),
            "ackFailed": int(a.ack_failed),
            "dlqCount": int(a.dlq),
        })
    }
}

impl Fold for WorkerMetricsFold {
    fn add(&mut self, mut slice: Slice) {
        for r in dedup_workers(slice.nodes.iter().flat_map(|n| &n.worker)) {
            self.totals.add(r);
            if self.range.contains(r.at_us)
                && self.hostname.as_ref().is_none_or(|h| *h == r.hostname)
                && self.worker_id.is_none_or(|w| w == r.worker_id)
            {
                self.buckets
                    .entry(self.range.bucket(r.at_us))
                    .or_default()
                    .add(r);
            }
            if r.at_us >= self.since {
                self.workers
                    .entry((r.hostname.clone(), r.worker_id))
                    .or_default()
                    .add(r);
            }
        }
        let queues = slice
            .nodes
            .iter_mut()
            .flat_map(|n| std::mem::take(&mut n.queue));
        for q in merge_queue_rows(queues) {
            if self.range.contains(q.bucket_us) {
                match self.queues.get_mut(&q.queue) {
                    Some(acc) => acc.add(&q),
                    None => self.queues.entry(q.queue.clone()).or_default().add(&q),
                }
            }
        }
    }

    fn held(&self) -> u64 {
        tree_bytes::<i64, WorkerAcc>(self.buckets.len())
            + worker_bytes(&self.workers)
            + tree_bytes::<String, QueueLagAcc>(self.queues.len())
            // Their names, and the list that sorts them.
            + self
                .queues
                .keys()
                .map(|name| name.capacity() as u64 + 32)
                .sum::<u64>()
    }

    fn write(&self, missing: &[u64], out: &mut Out) -> Result<(), Stop> {
        let workers: Vec<Value> = self
            .workers
            .iter()
            .map(|((host, wid), a)| {
                json!({
                    "hostname": host,
                    "workerId": wid,
                    "avgEventLoopLagMs": a.avg_event_loop(),
                    "maxEventLoopLagMs": opt_int(a.el_max),
                    "freeSlots": Value::Null,
                    "dbConnections": Value::Null,
                    "jobQueueSize": Value::Null,
                    "backoffSize": Value::Null,
                    "messagesProcessed": int(a.push_msg + a.ack_msg),
                    "lastSeen": a.last_at_us.map_or(Value::Null, |t| Value::String(ts_s(t))),
                })
            })
            .collect();
        let t = &self.totals;
        open_object(
            out,
            &json!({
                "timeRange": self.range.time_range_json(),
                "bucketMinutes": self.range.bucket_minutes,
                "pointCount": self.buckets.len(),
                "workers": workers,
                "summary": {
                    "totalPushMessages": int(t.push_messages),
                    "totalPopMessages": int(t.pop_messages),
                    "totalAckMessages": int(t.ack_messages),
                    "totalPushRequests": int(t.push_requests),
                    "totalPopRequests": int(t.pop_requests),
                    "totalAckRequests": int(t.ack_requests),
                    "totalDbErrors": int(t.db_errors),
                    "totalAckFailed": int(t.ack_failed),
                    "totalDlq": int(t.dlq),
                    "pendingMessages": int(t.push_messages - t.pop_messages),
                },
                "nodesMissing": missing,
            }),
        )?;
        write_list(
            out,
            "timeSeries",
            self.buckets
                .iter()
                .rev()
                .map(|(bucket, a)| self.point(*bucket, a).to_string()),
        )?;
        let mut queues: Vec<(&String, &QueueLagAcc)> = self.queues.iter().collect();
        // ORDER BY pop_cnt DESC; the BTreeMap order breaks ties by name.
        queues.sort_by(|a, b| b.1.pops.cmp(&a.1.pops));
        write_list(
            out,
            "queues",
            queues.into_iter().map(|(name, a)| {
                json!({
                    "queueName": name,
                    "popCount": int(a.pops),
                    "avgLagMs": if a.pops > 0 {
                        int(div_round(a.lag_weighted, a.pops))
                    } else {
                        int(0)
                    },
                    "maxLagMs": opt_int(a.lag_max),
                })
                .to_string()
            }),
        )?;
        out("}")
    }
}

/// What the sums of a worker list take, and its JSON, which is written whole.
fn worker_bytes(workers: &BTreeMap<(String, i32), WorkerAcc>) -> u64 {
    tree_bytes::<(String, i32), WorkerAcc>(workers.len())
        + workers
            .keys()
            .map(|(host, _)| 2 * host.capacity() as u64 + 2_048)
            .sum::<u64>()
}

// ---------------------------------------------------------------------------
// GET /api/v1/status
// ---------------------------------------------------------------------------

/// The filters of `GET /api/v1/status`, read before anything is asked.
#[derive(Clone)]
pub struct StatusFilters {
    range: Range,
    queue: Option<String>,
    namespace: Option<String>,
    task: Option<String>,
    now_us: i64,
}

impl StatusFilters {
    pub fn of(filters: &Map<String, Value>, now_us: i64) -> Result<StatusFilters, String> {
        Ok(StatusFilters {
            range: Range::resolve(filters, now_us)?,
            queue: filter_text(filters, "queue"),
            namespace: filter_text(filters, "namespace"),
            task: filter_text(filters, "task"),
            now_us,
        })
    }

    /// The window whose worker and system rows the status takes, with the
    /// totals. The last five minutes are always in it: `workers` and
    /// `statsAge` read them.
    pub fn span(&self) -> Span {
        let span = self.range.span_either_way();
        Span {
            from_us: span.from_us.min(self.now_us - 5 * US_PER_MIN),
            to_us: span.to_us.max(self.now_us + 1),
            ..span
        }
    }

    /// Whether `throughput` is of some queues only: then it takes the
    /// tenant's queue rows and churn rows too.
    pub fn of_queues(&self) -> bool {
        self.queue.is_some() || self.namespace.is_some() || self.task.is_some()
    }

    /// The one queue it is about, when a filter names it.
    pub fn queue(&self) -> Option<&str> {
        self.queue.as_deref()
    }

    fn selects(&self, q: &StatusQueue) -> bool {
        let is = |filter: &Option<String>, value: Option<&str>| {
            filter.as_deref().is_none_or(|f| value == Some(f))
        };
        is(&self.queue, Some(&q.name))
            && is(&self.namespace, q.namespace.as_deref())
            && is(&self.task, q.task.as_deref())
    }
}

/// The body of `GET /api/v1/status` (handlers/status.rs:106; the handler adds
/// nothing).
///
/// Filters ([`STATUS_FILTER_KEYS`]): `from`, `to`, `queue`, `namespace`, `task`.
///
/// * `throughput`, newest first. With no queue / namespace / task filter, one
///   point per bucket of the worker rows (every node): counters summed,
///   `avgLagMs` = `Σ(avg_lag × lag_count) / Σ lag_count` UNROUNDED (0 when no
///   lag was sampled). With any of those filters, one point per bucket of the
///   selected queues' [`QueueRow`] / [`ChurnRow`]s (`ingested` = pushed,
///   `processed` = acked, `avgLagMs` weighted by pops), with the worker
///   signals (`avgEventLoopLagMs`, `maxEventLoopLagMs`, `dbErrors`,
///   `dlqCount`) attached by bucket and null where no worker row landed. A
///   bucket that only saw partitions created or deleted is a point too, with
///   every counter 0.
///   Either way `queenCpuUserPct` / `queenCpuSysPct` (`ROUND(AVG(avg / 100), 2)`),
///   `queenRssMb` (`ROUND(AVG(avg / 1 MiB), 1)`) and `dbPool*` are the plain
///   average over every system row of the bucket (all replicas), null where
///   none landed; `minFreeSlots` is null (not measured).
/// * `workers`: worker rows of the last 2 minutes by `(hostname, workerId)`.
/// * `queues`, `messages.pending` / `processing`, `leases` and
///   `deadLetterQueue.currentMessages` / `affectedPartitions` / `topErrors`
///   come from the [`StatusState`]; `messages.total` / `completed` / `failed` /
///   `deadLetter` / `requests` / `batchEfficiency`, `errors` and
///   `deadLetterQueue.totalMessages` are the lifetime totals of the worker rows.
/// * `statsAge`: seconds since the newest worker row, -1 when there is none.
pub struct StatusFold {
    filters: StatusFilters,
    /// Its queues sorted by `(name, tenant, id)`: the order of `queues`.
    state: StatusState,
    state_bytes: u64,
    /// The worker signals per bucket, never scoped to a queue (019:789, :854).
    wm: BTreeMap<i64, WorkerAcc>,
    /// CPU / RSS / pool gauges per bucket across replicas (019:802, :875).
    sm: BTreeMap<i64, SystemAcc>,
    /// The rows of the buckets that are not in `sm` yet. A mean of floats
    /// depends on the order they are added in, and slices bring a bucket's
    /// rows by time, not by replica: they are added once the bucket is whole.
    sm_open: BTreeMap<i64, BTreeMap<SystemKey, SystemAvgs>>,
    /// The selected queues' counters per bucket (019:761).
    qlm: BTreeMap<i64, QueueOpsAcc>,
    workers: BTreeMap<(String, i32), WorkerAcc>,
    totals: Totals,
}

/// `(hostname, port, workerId, at_us)`.
type SystemKey = (String, i32, String, i64);

impl StatusFold {
    pub fn new(filters: StatusFilters, mut state: StatusState) -> StatusFold {
        state
            .queues
            .sort_by(|a, b| (&a.name, &a.tenant, &a.id).cmp(&(&b.name, &b.tenant, &b.id)));
        StatusFold {
            filters,
            state_bytes: state.bytes(),
            state,
            wm: BTreeMap::new(),
            sm: BTreeMap::new(),
            sm_open: BTreeMap::new(),
            qlm: BTreeMap::new(),
            workers: BTreeMap::new(),
            totals: Totals::default(),
        }
    }

    /// The rows of a queue that is not in the list are dropped: this is the
    /// `JOIN queen.queues`.
    fn selected(&self, tenant: &str, name: &str) -> bool {
        self.state
            .queues
            .binary_search_by(|q| (q.name.as_str(), q.tenant.as_str()).cmp(&(name, tenant)))
            .is_ok_and(|i| self.filters.selects(&self.state.queues[i]))
    }

    /// Add up the buckets before `end`: all their rows are here.
    fn close_before(&mut self, end: i64) {
        while let Some(first) = self.sm_open.first_entry() {
            if *first.key() >= end {
                break;
            }
            let (bucket, rows) = first.remove_entry();
            let acc = self.sm.entry(bucket).or_default();
            rows.values().for_each(|avgs| acc.add(avgs));
        }
    }

    fn queue_point(&self, bucket: i64, q: &QueueOpsAcc) -> Value {
        let range = &self.filters.range;
        let w = self.wm.get(&bucket);
        let s = self.sm.get(&bucket);
        json!({
            "timestamp": ts_s(bucket),
            "ingested": int(q.push_msg),
            "processed": int(q.ack_msg),
            "popMessages": int(q.pop_msg),
            "ingestedPerSecond": range.rate(q.push_msg),
            "processedPerSecond": range.rate(q.ack_msg),
            "popPerSecond": range.rate(q.pop_msg),
            "avgLagMs": if q.pop_msg > 0 {
                float(ratio(q.lag_weighted, q.pop_msg))
            } else {
                int(0)
            },
            "maxLagMs": opt_int(q.lag_max),
            "avgEventLoopLagMs": w.map_or(Value::Null, WorkerAcc::avg_event_loop),
            "maxEventLoopLagMs": opt_int(w.and_then(|w| w.el_max)),
            "minFreeSlots": Value::Null,
            "dbErrors": w.map_or(Value::Null, |w| int(w.db_errors)),
            "ackFailed": int(q.ack_failed),
            "dlqCount": w.map_or(Value::Null, |w| int(w.dlq)),
            "queenCpuUserPct": rounded(s.and_then(|s| s.cpu_user.get()), 2),
            "queenCpuSysPct": rounded(s.and_then(|s| s.cpu_sys.get()), 2),
            "queenRssMb": rounded(s.and_then(|s| s.rss_mb.get()), 1),
            "dbPoolActive": rounded(s.and_then(|s| s.pool_active.get()), 1),
            "dbPoolIdle": rounded(s.and_then(|s| s.pool_idle.get()), 1),
            "dbPoolSize": rounded(s.and_then(|s| s.pool_size.get()), 1),
        })
    }

    fn worker_point(&self, bucket: i64, w: &WorkerAcc) -> Value {
        let range = &self.filters.range;
        let s = self.sm.get(&bucket);
        json!({
            "timestamp": ts_s(bucket),
            "ingested": int(w.push_msg),
            "processed": int(w.ack_msg),
            "popMessages": int(w.pop_msg),
            "ingestedPerSecond": range.rate(w.push_msg),
            "processedPerSecond": range.rate(w.ack_msg),
            "popPerSecond": range.rate(w.pop_msg),
            "avgLagMs": if w.lag_count > 0 {
                float(ratio(w.lag_weighted, w.lag_count))
            } else {
                int(0)
            },
            "maxLagMs": opt_int(w.lag_max),
            "avgEventLoopLagMs": w.avg_event_loop(),
            "maxEventLoopLagMs": opt_int(w.el_max),
            "minFreeSlots": Value::Null,
            "dbErrors": int(w.db_errors),
            "ackFailed": int(w.ack_failed),
            "dlqCount": int(w.dlq),
            "queenCpuUserPct": rounded(s.and_then(|s| s.cpu_user.get()), 2),
            "queenCpuSysPct": rounded(s.and_then(|s| s.cpu_sys.get()), 2),
            "queenRssMb": rounded(s.and_then(|s| s.rss_mb.get()), 1),
            "dbPoolActive": rounded(s.and_then(|s| s.pool_active.get()), 1),
            "dbPoolIdle": rounded(s.and_then(|s| s.pool_idle.get()), 1),
            "dbPoolSize": rounded(s.and_then(|s| s.pool_size.get()), 1),
        })
    }

    fn messages(&self) -> Value {
        let t = &self.totals;
        // Live watermarks over every queue, unfiltered (019:979).
        let sum = |of: fn(&StatusQueue) -> i64| -> i128 {
            self.state.queues.iter().map(|q| i128::from(of(q))).sum()
        };
        let pending = sum(|q| q.pending_messages);
        let processing = sum(|q| q.processing_messages);
        json!({
            "total": int(t.push_messages),
            "pending": int((pending - processing).max(0)),
            "processing": int(processing),
            "completed": int(t.ack_success),
            "failed": int(t.ack_failed),
            "deadLetter": int(t.dlq),
            "requests": {
                "push": int(t.push_requests),
                "pop": int(t.pop_requests),
                "ack": int(t.ack_requests),
            },
            "batchEfficiency": {
                "push": per_request(t.push_messages, t.push_requests),
                "pop": per_request(t.pop_messages, t.pop_requests),
                "ack": per_request(t.ack_messages, t.ack_requests),
            },
        })
    }

    /// Leases (019:1026): live leases only; totalAcked is a structural 0.
    fn leases(&self) -> Value {
        let now_us = self.filters.now_us;
        let live = || {
            self.state
                .leases
                .iter()
                .filter(|l| l.lease_expires_us.is_some_and(|e| e > now_us))
        };
        let leased_partitions: BTreeSet<u64> = live().map(|l| l.partition_id).collect();
        let batch: i128 = live()
            .map(|l| {
                let end = i128::from(l.batch_end.unwrap_or(l.committed));
                (end - i128::from(l.committed)).max(0)
            })
            .sum();
        json!({
            "active": live().count(),
            "partitionsWithLeases": leased_partitions.len(),
            "totalBatchSize": int(batch),
            "totalAcked": 0,
        })
    }

    /// DLQ (019:1044): top five errors by row count.
    fn dead_letters(&self) -> Value {
        let mut by_error: BTreeMap<&str, i128> = BTreeMap::new();
        for e in &self.state.dlq.errors {
            if e.count > 0 {
                *by_error
                    .entry(e.error.as_deref().unwrap_or("unknown"))
                    .or_default() += i128::from(e.count);
            }
        }
        let mut top: Vec<(&str, i128)> = by_error.into_iter().collect();
        top.sort_by(|a, b| b.1.cmp(&a.1));
        top.truncate(5);
        json!({
            "totalMessages": int(self.totals.dlq),
            "currentMessages": self.state.dlq.current_messages,
            "affectedPartitions": self.state.dlq.affected_partitions,
            "topErrors": top
                .iter()
                .map(|(error, count)| json!({"error": error, "count": int(*count)}))
                .collect::<Vec<Value>>(),
        })
    }
}

impl Fold for StatusFold {
    fn add(&mut self, mut slice: Slice) {
        let range = self.filters.range;
        // Worker health, last 2 minutes (019:925).
        let since = self.filters.now_us.saturating_sub(2 * US_PER_MIN);
        for r in dedup_workers(slice.nodes.iter().flat_map(|n| &n.worker)) {
            self.totals.add(r);
            if range.contains(r.at_us) {
                self.wm.entry(range.bucket(r.at_us)).or_default().add(r);
            }
            if r.at_us >= since {
                self.workers
                    .entry((r.hostname.clone(), r.worker_id))
                    .or_default()
                    .add(r);
            }
        }
        for row in dedup_systems(slice.nodes.iter().flat_map(|n| &n.system)) {
            if range.contains(row.at_us) {
                let key = (
                    row.hostname.clone(),
                    row.port,
                    row.worker_id.clone(),
                    row.at_us,
                );
                self.sm_open
                    .entry(range.bucket(row.at_us))
                    .or_default()
                    .insert(key, SystemAvgs::of(row));
            }
        }
        self.close_before(range.bucket(slice.to_us));

        if self.filters.of_queues() {
            // qlm (019:761): the selected queues' ops counters.
            let rows = slice
                .nodes
                .iter_mut()
                .flat_map(|n| std::mem::take(&mut n.queue));
            for r in merge_queue_rows(rows) {
                if range.contains(r.bucket_us) && self.selected(&r.tenant, &r.queue) {
                    self.qlm
                        .entry(range.bucket(r.bucket_us))
                        .or_default()
                        .add(&r);
                }
            }
            for c in &slice.churn {
                if range.contains(c.bucket_us) && self.selected(&c.tenant, &c.queue) {
                    self.qlm
                        .entry(range.bucket(c.bucket_us))
                        .or_default()
                        .add_churn();
                }
            }
        }
    }

    fn end(&mut self) {
        self.close_before(i64::MAX);
    }

    fn held(&self) -> u64 {
        self.state_bytes
            + tree_bytes::<i64, WorkerAcc>(self.wm.len())
            + tree_bytes::<i64, SystemAcc>(self.sm.len())
            + tree_bytes::<i64, QueueOpsAcc>(self.qlm.len())
            + worker_bytes(&self.workers)
            + tree_bytes::<i64, BTreeMap<SystemKey, SystemAvgs>>(self.sm_open.len())
            + self
                .sm_open
                .values()
                .map(|rows| {
                    let names = |(host, _, worker, _): &SystemKey| {
                        (host.capacity() + worker.capacity()) as u64
                    };
                    tree_bytes::<SystemKey, SystemAvgs>(rows.len())
                        + rows.keys().map(names).sum::<u64>()
                })
                .sum::<u64>()
    }

    fn write(&self, missing: &[u64], out: &mut Out) -> Result<(), Stop> {
        let by_queue = self.filters.of_queues();
        let workers: Vec<Value> = self
            .workers
            .iter()
            .map(|((host, wid), a)| {
                json!({
                    "hostname": host,
                    "workerId": wid,
                    "avgEventLoopLagMs": a.avg_event_loop(),
                    "maxEventLoopLagMs": opt_int(a.el_max),
                    "freeSlots": Value::Null,
                    "dbConnections": Value::Null,
                    "jobQueueSize": Value::Null,
                    "messagesProcessed": int(a.push_msg + a.ack_msg),
                })
            })
            .collect();
        let t = &self.totals;
        let stats_age = match t.last_at_us {
            Some(last) => int(div_round(
                i128::from(self.filters.now_us) - i128::from(last),
                i128::from(US_PER_SEC),
            )),
            None => int(-1),
        };
        open_object(
            out,
            &json!({
                "engine": "raft",
                "timeRange": self.filters.range.time_range_json(),
                "bucketMinutes": self.filters.range.bucket_minutes,
                "pointCount": if by_queue { self.qlm.len() } else { self.wm.len() },
                "messages": self.messages(),
                "leases": self.leases(),
                "deadLetterQueue": self.dead_letters(),
                "workers": workers,
                "errors": {
                    "dbErrors": int(t.db_errors),
                    "ackFailed": int(t.ack_failed),
                    "dlqMessages": int(t.dlq),
                },
                "statsAge": stats_age,
                "nodesMissing": missing,
            }),
        )?;
        if by_queue {
            let points = self.qlm.iter().rev();
            write_list(
                out,
                "throughput",
                points.map(|(bucket, q)| self.queue_point(*bucket, q).to_string()),
            )?;
        } else {
            let points = self.wm.iter().rev();
            write_list(
                out,
                "throughput",
                points.map(|(bucket, w)| self.worker_point(*bucket, w).to_string()),
            )?;
        }
        // Active queues (019:954): filtered, only queues holding retained
        // frames. jsonb_agg has no ORDER BY there; name order is the
        // deterministic choice.
        let listed = self
            .state
            .queues
            .iter()
            .filter(|q| q.total_messages > 0 && self.filters.selects(q));
        write_list(
            out,
            "queues",
            listed.map(|q| {
                json!({
                    "id": q.id,
                    "name": q.name,
                    "namespace": q.namespace,
                    "task": q.task,
                    "partitions": q.partitions,
                    "totalConsumed": q.completed_messages,
                })
                .to_string()
            }),
        )?;
        out("}")
    }
}

// ---------------------------------------------------------------------------
// Accumulators
// ---------------------------------------------------------------------------

/// The per-group sums the two worker-row views take.
#[derive(Clone, Default)]
struct WorkerAcc {
    rows: i128,
    push_msg: i128,
    pop_msg: i128,
    ack_msg: i128,
    push_req: i128,
    pop_req: i128,
    ack_req: i128,
    el_sum: i128,
    el_max: Option<i32>,
    /// `Σ(avg_lag_ms × lag_count)`.
    lag_weighted: i128,
    lag_count: i128,
    lag_max: Option<i64>,
    db_errors: i128,
    ack_success: i128,
    ack_failed: i128,
    dlq: i128,
    last_at_us: Option<i64>,
}

impl WorkerAcc {
    fn add(&mut self, r: &WorkerRow) {
        self.rows += 1;
        self.push_msg += i128::from(r.push_messages);
        self.pop_msg += i128::from(r.pop_messages);
        self.ack_msg += i128::from(r.ack_messages);
        self.push_req += i128::from(r.push_requests);
        self.pop_req += i128::from(r.pop_requests);
        self.ack_req += i128::from(r.ack_requests);
        self.el_sum += i128::from(r.avg_event_loop_lag_ms);
        self.el_max = Some(
            self.el_max
                .map_or(r.max_event_loop_lag_ms, |m| m.max(r.max_event_loop_lag_ms)),
        );
        self.lag_weighted += i128::from(r.avg_lag_ms) * i128::from(r.lag_count);
        self.lag_count += i128::from(r.lag_count);
        self.lag_max = Some(self.lag_max.map_or(r.max_lag_ms, |m| m.max(r.max_lag_ms)));
        self.db_errors += i128::from(r.db_errors);
        self.ack_success += i128::from(r.ack_success);
        self.ack_failed += i128::from(r.ack_failed);
        self.dlq += i128::from(r.dlq);
        self.last_at_us = Some(self.last_at_us.map_or(r.at_us, |t| t.max(r.at_us)));
    }

    /// `ROUND(AVG(avg_event_loop_lag_ms))`.
    fn avg_event_loop(&self) -> Value {
        if self.rows > 0 {
            int(div_round(self.el_sum, self.rows))
        } else {
            Value::Null
        }
    }
}

/// get_status_v3's per-bucket `queue_lag_metrics` sums (019:761).
#[derive(Default)]
struct QueueOpsAcc {
    pop_msg: i128,
    push_msg: i128,
    /// `Σ(ack_success + ack_failed)`.
    ack_msg: i128,
    ack_failed: i128,
    /// `Σ(avg_lag_ms × pop_count)`.
    lag_weighted: i128,
    lag_max: Option<i64>,
}

impl QueueOpsAcc {
    fn add(&mut self, r: &QueueRow) {
        self.pop_msg += i128::from(r.pop_messages);
        self.push_msg += i128::from(r.push_messages);
        self.ack_msg += i128::from(r.ack_success) + i128::from(r.ack_failed);
        self.ack_failed += i128::from(r.ack_failed);
        self.lag_weighted += i128::from(r.avg_lag_ms) * i128::from(r.pop_messages);
        self.lag_max = Some(self.lag_max.map_or(r.max_lag_ms, |m| m.max(r.max_lag_ms)));
    }

    /// A partition-lifecycle-only row: every counter at its DDL default 0.
    fn add_churn(&mut self) {
        self.lag_max = Some(self.lag_max.map_or(0, |m| m.max(0)));
    }
}

/// get_worker_metrics_timeseries_v1's per-queue lag sums (019:1240).
#[derive(Clone, Default)]
struct QueueLagAcc {
    pops: i128,
    /// `Σ(avg_lag_ms × pop_count)`.
    lag_weighted: i128,
    lag_max: Option<i64>,
}

impl QueueLagAcc {
    fn add(&mut self, r: &QueueRow) {
        self.pops += i128::from(r.pop_messages);
        self.lag_weighted += i128::from(r.avg_lag_ms) * i128::from(r.pop_messages);
        self.lag_max = Some(self.lag_max.map_or(r.max_lag_ms, |m| m.max(r.max_lag_ms)));
    }
}

/// What get_status_v3 averages of one system row (019:802, :875), in the
/// order of [`SystemAcc`]'s means. A value that the row does not have is
/// `None`.
struct SystemAvgs([Option<f64>; 6]);

impl SystemAvgs {
    fn of(row: &SystemRow) -> SystemAvgs {
        let m: Value = serde_json::from_str(&row.metrics_json).unwrap_or(Value::Null);
        let avg = |path: &[&str]| numeric(at(&m, path).and_then(|l| l.get("avg"))).map(|(v, _)| v);
        SystemAvgs([
            avg(&["cpu", "user_us"]).map(|v| v / 100.0),
            avg(&["cpu", "system_us"]).map(|v| v / 100.0),
            avg(&["memory", "rss_bytes"]).map(|v| v / 1_048_576.0),
            avg(&["database", "pool_active"]),
            avg(&["database", "pool_idle"]),
            avg(&["database", "pool_size"]),
        ])
    }
}

/// get_status_v3's per-bucket `system_metrics` averages (019:802, :875).
#[derive(Default)]
struct SystemAcc {
    cpu_user: Mean,
    cpu_sys: Mean,
    rss_mb: Mean,
    pool_active: Mean,
    pool_idle: Mean,
    pool_size: Mean,
}

impl SystemAcc {
    fn add(&mut self, avgs: &SystemAvgs) {
        let means = [
            &mut self.cpu_user,
            &mut self.cpu_sys,
            &mut self.rss_mb,
            &mut self.pool_active,
            &mut self.pool_idle,
            &mut self.pool_size,
        ];
        for (mean, v) in means.into_iter().zip(avgs.0) {
            mean.add(v);
        }
    }
}

/// The average over the present (non-`None`) values.
#[derive(Default)]
struct Mean {
    sum: f64,
    n: u64,
}

impl Mean {
    fn add(&mut self, v: Option<f64>) {
        if let Some(v) = v {
            self.sum += v;
            self.n += 1;
        }
    }

    fn get(&self) -> Option<f64> {
        (self.n > 0).then(|| self.sum / self.n as f64)
    }
}

/// The lifetime summary derived from the rows: every numeric field summed,
/// plus the newest row's timestamp as its `last_updated_at`.
#[derive(Clone, Default)]
struct Totals {
    push_requests: i128,
    pop_requests: i128,
    ack_requests: i128,
    push_messages: i128,
    pop_messages: i128,
    ack_messages: i128,
    ack_success: i128,
    ack_failed: i128,
    db_errors: i128,
    dlq: i128,
    last_at_us: Option<i64>,
}

impl Totals {
    fn add(&mut self, r: &WorkerRow) {
        self.push_requests += i128::from(r.push_requests);
        self.pop_requests += i128::from(r.pop_requests);
        self.ack_requests += i128::from(r.ack_requests);
        self.push_messages += i128::from(r.push_messages);
        self.pop_messages += i128::from(r.pop_messages);
        self.ack_messages += i128::from(r.ack_messages);
        self.ack_success += i128::from(r.ack_success);
        self.ack_failed += i128::from(r.ack_failed);
        self.db_errors += i128::from(r.db_errors);
        self.dlq += i128::from(r.dlq);
        self.last_at_us = Some(self.last_at_us.map_or(r.at_us, |l| l.max(r.at_us)));
    }
}

// ---------------------------------------------------------------------------
// Rows
// ---------------------------------------------------------------------------

/// `worker_metrics` is UNIQUE(hostname, worker_id, pid, bucket_time) and its
/// insert is ON CONFLICT DO NOTHING: the first row of a key is the one kept.
fn dedup_workers<'a>(rows: impl IntoIterator<Item = &'a WorkerRow>) -> Vec<&'a WorkerRow> {
    let mut seen: BTreeMap<(&str, i32, i32, i64), &WorkerRow> = BTreeMap::new();
    for r in rows {
        seen.entry((r.hostname.as_str(), r.worker_id, r.pid, r.at_us))
            .or_insert(r);
    }
    seen.into_values().collect()
}

/// `system_metrics` is UNIQUE(timestamp, hostname, port, worker_id) and its
/// insert upserts: the last row of a key is the one kept. Sorted by
/// `(hostname, port, worker_id, at_us)`.
fn dedup_systems<'a>(rows: impl IntoIterator<Item = &'a SystemRow>) -> Vec<&'a SystemRow> {
    let mut seen: BTreeMap<(&str, i32, &str, i64), &SystemRow> = BTreeMap::new();
    for r in rows {
        seen.insert(
            (r.hostname.as_str(), r.port, r.worker_id.as_str(), r.at_us),
            r,
        );
    }
    seen.into_values().collect()
}

// ---------------------------------------------------------------------------
// Filters, range and buckets
// ---------------------------------------------------------------------------

/// The resolved `from` / `to` and the bucket width derived from them.
#[derive(Clone, Copy)]
struct Range {
    from_us: i64,
    to_us: i64,
    bucket_minutes: i64,
}

impl Range {
    fn resolve(filters: &Map<String, Value>, now_us: i64) -> Result<Range, String> {
        let (from_us, to_us) = parse_range(filters, now_us)?;
        Range::new(from_us, to_us)
    }

    fn new(from_us: i64, to_us: i64) -> Result<Range, String> {
        Ok(Range {
            from_us,
            to_us,
            bucket_minutes: bucket_minutes_for(from_us, to_us)?,
        })
    }

    /// `t >= v_from_ts AND t <= v_to_ts`.
    fn contains(&self, t: i64) -> bool {
        t >= self.from_us && t <= self.to_us
    }

    /// The window [`Range::contains`] is about; empty when `to` is before
    /// `from`.
    fn span(&self) -> Span {
        Span {
            from_us: self.from_us,
            to_us: self.to_us.saturating_add(1),
            bucket_minutes: self.bucket_minutes,
        }
    }

    /// The window between the two bounds, whichever comes first.
    fn span_either_way(&self) -> Span {
        Span {
            from_us: self.from_us.min(self.to_us),
            to_us: self.from_us.max(self.to_us).saturating_add(1),
            bucket_minutes: self.bucket_minutes,
        }
    }

    fn bucket(&self, t: i64) -> i64 {
        bucket_start(t, self.bucket_minutes)
    }

    /// `ROUND(n::numeric / (v_bucket_minutes * 60), 2)`.
    fn rate(&self, n: i128) -> Value {
        let secs = i128::from(self.bucket_minutes) * 60;
        float(div_round(n * 100, secs) as f64 / 100.0)
    }

    fn time_range_json(&self) -> Value {
        json!({"from": ts_ms(self.from_us), "to": ts_ms(self.to_us)})
    }
}

/// `COALESCE((p_filters->>'from')::timestamptz, NOW() - INTERVAL '1 hour')`
/// and `COALESCE((p_filters->>'to')::timestamptz, NOW())`.
fn parse_range(filters: &Map<String, Value>, now_us: i64) -> Result<(i64, i64), String> {
    let from_us = match filter_text(filters, "from") {
        Some(s) => parse_ts_us(&s).ok_or_else(|| timestamptz_error(&s))?,
        None => now_us.saturating_sub(3_600 * US_PER_SEC),
    };
    let to_us = match filter_text(filters, "to") {
        Some(s) => parse_ts_us(&s).ok_or_else(|| timestamptz_error(&s))?,
        None => now_us,
    };
    Ok((from_us, to_us))
}

fn timestamptz_error(s: &str) -> String {
    format!("invalid input syntax for type timestamp with time zone: \"{s}\"")
}

/// `v_duration_minutes := EXTRACT(EPOCH FROM (to - from)) / 60` (numeric
/// assigned to INTEGER: rounded half away from zero, out of range raises).
fn bucket_minutes_for(from_us: i64, to_us: i64) -> Result<i64, String> {
    let minutes = div_round(
        i128::from(to_us) - i128::from(from_us),
        i128::from(US_PER_MIN),
    );
    if minutes > i128::from(i32::MAX) || minutes < i128::from(i32::MIN) {
        return Err("integer out of range".to_string());
    }
    Ok(match minutes {
        m if m <= 60 => 1,
        m if m <= 360 => 5,
        m if m <= 1_440 => 15,
        m if m <= 10_080 => 60,
        _ => 360,
    })
}

/// `date_trunc('minute', t) - (EXTRACT(minute FROM t)::integer % width) *
/// INTERVAL '1 minute'` in UTC. The minute of the hour never reaches 360, so a
/// 360-minute width truncates to the hour.
pub(super) fn bucket_start(t_us: i64, bucket_minutes: i64) -> i64 {
    let minute = trunc_us(t_us, US_PER_MIN);
    let minute_of_hour = minute.div_euclid(US_PER_MIN).rem_euclid(60);
    minute - (minute_of_hour % bucket_minutes.max(1)) * US_PER_MIN
}

/// `p_filters->>'key'`.
fn filter_text(filters: &Map<String, Value>, key: &str) -> Option<String> {
    match filters.get(key)? {
        Value::Null => None,
        Value::String(s) => Some(s.clone()),
        other => Some(other.to_string()),
    }
}

/// `(p_filters->>'key')::integer`, with the exact error text below when the
/// value is not a (32-bit) integer.
fn filter_int(filters: &Map<String, Value>, key: &str) -> Result<Option<i32>, String> {
    let Some(s) = filter_text(filters, key) else {
        return Ok(None);
    };
    let t = s.trim();
    let digits = t.strip_prefix(['+', '-']).unwrap_or(t);
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return Err(format!("invalid input syntax for type integer: \"{s}\""));
    }
    t.parse::<i32>()
        .map(Some)
        .map_err(|_| format!("value \"{s}\" is out of range for type integer"))
}

// ---------------------------------------------------------------------------
// JSON and numeric helpers
// ---------------------------------------------------------------------------

/// `to_char(t AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.MS"Z"')`:
/// milliseconds, truncated.
fn ts_ms(us: i64) -> String {
    let iso = iso_us(us);
    match iso.rfind('.').and_then(|dot| iso.get(..dot + 4)) {
        Some(head) => format!("{head}Z"),
        None => iso,
    }
}

/// `to_char(t AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS"Z"')`.
fn ts_s(us: i64) -> String {
    let iso = iso_us(us);
    match iso.rfind('.').and_then(|dot| iso.get(..dot)) {
        Some(head) => format!("{head}Z"),
        None => iso,
    }
}

/// Walk `path` through nested objects (`->` returns NULL on anything else).
fn at<'a>(v: &'a Value, path: &[&str]) -> Option<&'a Value> {
    path.iter()
        .try_fold(v, |node, key| node.as_object()?.get(*key))
}

/// `(... ->> 'k')::numeric`: a JSON number, or a string holding one. The raw
/// value is kept for the outputs that pass a stored number through unchanged
/// (`MIN`, `MAX`, `last`). Anything else, JSON null included, is NULL.
fn numeric(v: Option<&Value>) -> Option<(f64, Value)> {
    match v? {
        Value::Number(n) => n.as_f64().map(|f| (f, Value::Number(n.clone()))),
        Value::String(s) => {
            let f = s.trim().parse::<f64>().ok().filter(|f| f.is_finite())?;
            Number::from_f64(f).map(|n| (f, Value::Number(n)))
        }
        _ => None,
    }
}

/// `(... ->> 'k')::boolean`: a JSON bool, a boolean literal string, or 0 / 1.
fn boolean(v: Option<&Value>) -> Option<bool> {
    match v? {
        Value::Bool(b) => Some(*b),
        Value::String(s) => match s.trim().to_ascii_lowercase().as_str() {
            "t" | "true" | "y" | "yes" | "on" | "1" => Some(true),
            "f" | "false" | "n" | "no" | "off" | "0" => Some(false),
            _ => None,
        },
        Value::Number(n) => match n.as_i64() {
            Some(1) => Some(true),
            Some(0) => Some(false),
            _ => None,
        },
        _ => None,
    }
}

/// `num / den` rounded half away from zero (numeric `ROUND`, and numeric to
/// integer casts). 0 when `den` is 0; the callers guard that case themselves.
fn div_round(num: i128, den: i128) -> i128 {
    if den == 0 {
        return 0;
    }
    let (n, d) = if den < 0 { (-num, -den) } else { (num, den) };
    let q = n / d;
    let r = (n % d).unsigned_abs();
    // |r| >= d - |r|  <=>  the remainder is at least half the divisor.
    if r >= d.unsigned_abs() - r {
        q + n.signum()
    } else {
        q
    }
}

/// `num / den` as a float. One correctly rounded division while both
/// operands are exact in an f64, the exact integer part first beyond that.
/// 0 when `den` is 0.
fn ratio(num: i128, den: i128) -> f64 {
    const EXACT: u128 = 1 << 53;
    if den == 0 {
        return 0.0;
    }
    if num.unsigned_abs() <= EXACT && den.unsigned_abs() <= EXACT {
        return num as f64 / den as f64;
    }
    (num / den) as f64 + (num % den) as f64 / den as f64
}

/// `CASE WHEN requests > 0 THEN ROUND(messages::numeric / requests, 2) ELSE 0 END`.
fn per_request(messages: i128, requests: i128) -> Value {
    if requests > 0 {
        float(div_round(messages * 100, requests) as f64 / 100.0)
    } else {
        int(0)
    }
}

/// `ROUND(v, places)`, NULL staying NULL.
fn rounded(v: Option<f64>, places: i32) -> Value {
    match v {
        Some(v) => {
            let scale = 10f64.powi(places);
            float((v * scale).round() / scale)
        }
        None => Value::Null,
    }
}

fn int(v: i128) -> Value {
    match i64::try_from(v) {
        Ok(v) => Value::from(v),
        Err(_) => float(v as f64),
    }
}

fn opt_int<T: Into<i128>>(v: Option<T>) -> Value {
    v.map_or(Value::Null, |v| int(v.into()))
}

fn float(v: f64) -> Value {
    Number::from_f64(v).map_or(Value::Null, Value::Number)
}

/// The three answers over rows handed in as they are, without the node ids
/// that only a gathered answer has. A filter that does not parse is the
/// `{"error": ...}` body.
#[cfg(test)]
pub(crate) mod whole {
    use super::super::gather::{in_one_slice, Rows};
    use super::*;

    pub(crate) fn system_metrics_json(
        filters: &Map<String, Value>,
        now_us: i64,
        rows: &[SystemRow],
    ) -> Value {
        let rows = Rows {
            system: rows.to_vec(),
            ..Default::default()
        };
        match SystemMetricsFold::new(filters, now_us) {
            Ok(fold) => in_one_slice(fold, rows, Vec::new()),
            Err(e) => json!({ "error": e }),
        }
    }

    pub(crate) fn worker_metrics_json(
        filters: &Map<String, Value>,
        now_us: i64,
        workers: &[WorkerRow],
        queues: &[QueueRow],
    ) -> Value {
        let rows = Rows {
            worker: workers.to_vec(),
            queue: queues.to_vec(),
            ..Default::default()
        };
        match WorkerMetricsFold::new(filters, now_us) {
            Ok(fold) => in_one_slice(fold, rows, Vec::new()),
            Err(e) => json!({ "error": e }),
        }
    }

    pub(crate) fn status_json(
        filters: &Map<String, Value>,
        now_us: i64,
        workers: &[WorkerRow],
        systems: &[SystemRow],
        state: &StatusState,
    ) -> Value {
        status_of_queues_json(filters, now_us, workers, systems, state, &[], &[])
    }

    pub(crate) fn status_of_queues_json(
        filters: &Map<String, Value>,
        now_us: i64,
        workers: &[WorkerRow],
        systems: &[SystemRow],
        state: &StatusState,
        queue_rows: &[QueueRow],
        churn_rows: &[ChurnRow],
    ) -> Value {
        let rows = Rows {
            worker: workers.to_vec(),
            system: systems.to_vec(),
            queue: queue_rows.to_vec(),
            ..Default::default()
        };
        match StatusFilters::of(filters, now_us) {
            Ok(f) => {
                let fold = StatusFold::new(f, state.clone());
                let mut v = in_one_slice(fold, rows, churn_rows.to_vec());
                assert_eq!(v["engine"], "raft");
                v.as_object_mut().expect("an object").remove("engine");
                v
            }
            Err(e) => json!({ "error": e }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::whole::*;
    use super::*;

    const HOUR: i64 = 60 * US_PER_MIN;

    fn t(s: &str) -> i64 {
        parse_ts_us(s).expect("test timestamp")
    }

    fn filters(pairs: &[(&str, &str)]) -> Map<String, Value> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), Value::String(v.to_string())))
            .collect()
    }

    fn gauge(v: f64) -> Value {
        json!({"avg": v, "min": v, "max": v, "last": v})
    }

    /// The raft collector's metrics JSON: syscollect.rs's shape without the
    /// `database` family, plus `raft`.
    fn raft_metrics(cpu_user: f64, rss: f64, inflight: f64) -> Value {
        let zero = || gauge(0.0);
        json!({
            "cpu": {"user_us": gauge(cpu_user), "system_us": gauge(cpu_user / 2.0)},
            "memory": {"rss_bytes": gauge(rss), "virtual_bytes": zero()},
            "registries": {"response": zero()},
            "uptime_seconds": 42,
            "shared_state": {
                "enabled": false,
                "sidecar_ops": {
                    "push": {"count": zero(), "latency_us": zero(), "items": zero()},
                    "pop": {"count": zero(), "latency_us": zero(), "items": zero()},
                    "ack": {"count": zero(), "latency_us": zero(), "items": zero()},
                },
                "queue_backoff": {
                    "queues_with_backoff": zero(),
                    "total_backed_off_groups": zero(),
                    "avg_interval_ms": zero(),
                },
                "queue_backoff_summary": [],
                "queue_config_cache": {"size": zero(), "hits": zero(), "misses": zero()},
                "consumer_presence": {
                    "queues_tracked": zero(),
                    "servers_tracked": zero(),
                    "total_registrations": zero(),
                },
                "server_health": {"alive": gauge(1.0), "dead": zero()},
                "transport": {"sent": zero(), "received": zero(), "dropped": zero()},
            },
            "raft": {
                "inflight": gauge(inflight),
                "applied_lag": zero(),
                "log_bytes": gauge(1_048_576.0),
                "log_files": gauge(4.0),
                "map_used_pct": gauge(0.5),
            },
        })
    }

    fn sys(host: &str, at_us: i64, sample_count: i32, metrics: Value) -> SystemRow {
        SystemRow {
            at_us,
            hostname: host.to_string(),
            port: 6632,
            worker_id: "worker-0".to_string(),
            sample_count,
            metrics_json: metrics.to_string(),
        }
    }

    fn wrk(host: &str, at_us: i64) -> WorkerRow {
        WorkerRow {
            at_us,
            hostname: host.to_string(),
            pid: 7,
            ..Default::default()
        }
    }

    fn qrow(queue: &str, bucket_us: i64) -> QueueRow {
        QueueRow {
            bucket_us,
            tenant: "t1".to_string(),
            queue: queue.to_string(),
            ..Default::default()
        }
    }

    fn squeue(name: &str, namespace: Option<&str>) -> StatusQueue {
        StatusQueue {
            id: format!("id-{name}"),
            tenant: "t1".to_string(),
            name: name.to_string(),
            namespace: namespace.map(str::to_string),
            task: None,
            ..Default::default()
        }
    }

    // ------------------------------------------------------------- empty

    #[test]
    fn empty_system_metrics_is_the_sp_answer_for_an_empty_table() {
        let now = t("2026-09-24T10:30:15.123456Z");
        let v = system_metrics_json(&Map::new(), now, &[]);
        assert_eq!(
            v,
            json!({
                "timeRange": {"from": "2026-09-24T09:30:15.123Z", "to": "2026-09-24T10:30:15.123Z"},
                "replicas": [],
                "replicaCount": 0,
                "bucketMinutes": 1,
                "pointCount": 0,
            })
        );
    }

    #[test]
    fn empty_worker_metrics_is_the_sp_answer_for_an_empty_table() {
        let now = t("2026-09-24T10:30:00Z");
        let v = worker_metrics_json(&Map::new(), now, &[], &[]);
        assert_eq!(
            v,
            json!({
                "timeRange": {"from": "2026-09-24T09:30:00.000Z", "to": "2026-09-24T10:30:00.000Z"},
                "bucketMinutes": 1,
                "pointCount": 0,
                "timeSeries": [],
                "workers": [],
                "queues": [],
                "summary": {
                    "totalPushMessages": 0, "totalPopMessages": 0, "totalAckMessages": 0,
                    "totalPushRequests": 0, "totalPopRequests": 0, "totalAckRequests": 0,
                    "totalDbErrors": 0, "totalAckFailed": 0, "totalDlq": 0,
                    "pendingMessages": 0,
                },
            })
        );
    }

    #[test]
    fn empty_status_is_the_sp_answer_for_empty_tables() {
        let now = t("2026-09-24T10:30:00Z");
        let v = status_json(&Map::new(), now, &[], &[], &StatusState::default());
        assert_eq!(
            v,
            json!({
                "timeRange": {"from": "2026-09-24T09:30:00.000Z", "to": "2026-09-24T10:30:00.000Z"},
                "bucketMinutes": 1,
                "pointCount": 0,
                "throughput": [],
                "queues": [],
                "messages": {
                    "total": 0, "pending": 0, "processing": 0, "completed": 0,
                    "failed": 0, "deadLetter": 0,
                    "requests": {"push": 0, "pop": 0, "ack": 0},
                    "batchEfficiency": {"push": 0, "pop": 0, "ack": 0},
                },
                "leases": {"active": 0, "partitionsWithLeases": 0, "totalBatchSize": 0, "totalAcked": 0},
                "deadLetterQueue": {
                    "totalMessages": 0, "currentMessages": 0, "affectedPartitions": 0, "topErrors": [],
                },
                "workers": [],
                "errors": {"dbErrors": 0, "ackFailed": 0, "dlqMessages": 0},
                "statsAge": -1,
            })
        );
    }

    // ------------------------------------------------------------- range and buckets

    #[test]
    fn bucket_width_follows_the_rounded_range_length() {
        let from = t("2026-09-24T00:00:00Z");
        let width = |minutes: i64, extra_s: i64| {
            bucket_minutes_for(from, from + minutes * US_PER_MIN + extra_s * US_PER_SEC)
        };
        assert_eq!(width(60, 0), Ok(1));
        assert_eq!(width(60, 29), Ok(1)); // 60.48 rounds to 60
        assert_eq!(width(60, 30), Ok(5)); // 60.5 rounds half away to 61
        assert_eq!(width(360, 0), Ok(5));
        assert_eq!(width(361, 0), Ok(15));
        assert_eq!(width(1_440, 0), Ok(15));
        assert_eq!(width(1_441, 0), Ok(60));
        assert_eq!(width(10_080, 0), Ok(60));
        assert_eq!(width(10_081, 0), Ok(360));
        assert_eq!(width(-500, 0), Ok(1)); // from after to
        assert!(bucket_minutes_for(i64::MIN, i64::MAX).is_err());
    }

    #[test]
    fn buckets_align_to_the_minute_of_the_hour() {
        let ts = t("2026-09-24T10:47:31.5Z");
        assert_eq!(bucket_start(ts, 1), t("2026-09-24T10:47:00Z"));
        assert_eq!(bucket_start(ts, 5), t("2026-09-24T10:45:00Z"));
        assert_eq!(bucket_start(ts, 15), t("2026-09-24T10:45:00Z"));
        assert_eq!(bucket_start(ts, 60), t("2026-09-24T10:00:00Z"));
        // minute % 360 == minute: the "6 h" width is an hourly truncation.
        assert_eq!(bucket_start(ts, 360), t("2026-09-24T10:00:00Z"));
        assert_eq!(
            bucket_start(t("1969-12-31T23:59:30Z"), 5),
            t("1969-12-31T23:55:00Z")
        );
    }

    #[test]
    fn timestamp_masks() {
        let us = t("2026-09-24T10:47:31.987654Z");
        assert_eq!(ts_ms(us), "2026-09-24T10:47:31.987Z");
        assert_eq!(ts_s(us), "2026-09-24T10:47:31Z");
    }

    #[test]
    fn explicit_range_is_echoed_and_picks_the_width() {
        let now = t("2026-09-25T00:00:00Z");
        let f = filters(&[
            ("from", "2026-09-24T00:00:00.000Z"),
            ("to", "2026-09-24T06:00:00.000Z"),
        ]);
        let v = worker_metrics_json(&f, now, &[], &[]);
        assert_eq!(v["bucketMinutes"], 5);
        assert_eq!(v["timeRange"]["from"], "2026-09-24T00:00:00.000Z");
        assert_eq!(v["timeRange"]["to"], "2026-09-24T06:00:00.000Z");
        let f = filters(&[
            ("from", "2026-09-17T00:00:00Z"),
            ("to", "2026-09-24T06:00:00Z"),
        ]);
        assert_eq!(
            status_json(&f, now, &[], &[], &StatusState::default())["bucketMinutes"],
            360
        );
    }

    #[test]
    fn unparseable_filters_answer_the_sp_error() {
        let now = t("2026-09-24T10:00:00Z");
        let v = system_metrics_json(&filters(&[("from", "yesterday-ish")]), now, &[]);
        assert_eq!(
            v,
            json!({"error": "invalid input syntax for type timestamp with time zone: \"yesterday-ish\""})
        );
        let v = worker_metrics_json(&filters(&[("workerId", "abc")]), now, &[], &[]);
        assert_eq!(
            v,
            json!({"error": "invalid input syntax for type integer: \"abc\""})
        );
        let v = worker_metrics_json(&filters(&[("workerId", "99999999999")]), now, &[], &[]);
        assert_eq!(
            v,
            json!({"error": "value \"99999999999\" is out of range for type integer"})
        );
        assert!(status_json(
            &filters(&[("to", "")]),
            now,
            &[],
            &[],
            &StatusState::default()
        )
        .get("error")
        .is_some());
        // A JSON null filter is treated as absent: the default applies.
        let mut f = Map::new();
        f.insert("from".to_string(), Value::Null);
        assert_eq!(
            system_metrics_json(&f, now, &[])["timeRange"]["from"],
            "2026-09-24T09:00:00.000Z"
        );
    }

    // ------------------------------------------------------------- system metrics

    #[test]
    fn system_metrics_carry_the_work_and_each_listeners_connections() {
        let now = t("2026-11-14T10:30:00Z");
        let with = |commits: f64, trx: f64, open: f64, peak: f64| {
            let mut m = raft_metrics(1000.0, 100.0, 2.0);
            m["work"] = json!({
                "commits_per_sec": gauge(commits),
                "commands_per_sec": gauge(commits * 40.0),
                "transactions_per_sec": gauge(trx),
            });
            m["connections"] = json!({
                "broker": {"avg": open, "min": open, "max": peak, "last": open},
            });
            m
        };
        let a = sys(
            "n1",
            t("2026-11-14T10:05:10Z"),
            30,
            with(10.0, 2.0, 40.0, 55.0),
        );
        let b = sys(
            "n1",
            t("2026-11-14T10:05:40Z"),
            30,
            with(30.0, 4.0, 20.0, 41.0),
        );
        // A broker from before these families: its point has null leaves.
        let old = sys(
            "n2",
            t("2026-11-14T10:05:10Z"),
            60,
            raft_metrics(1.0, 1.0, 1.0),
        );
        let v = system_metrics_json(&Map::new(), now, &[a, b, old]);
        let point = |host: &str| {
            v["replicas"]
                .as_array()
                .and_then(|r| r.iter().find(|r| r["hostname"] == host))
                .map(|r| r["timeSeries"][0]["metrics"].clone())
                .expect("the host's point")
        };
        let n1 = point("n1");
        assert_eq!(n1["work"]["commits_per_sec"]["avg"], json!(20.0));
        assert_eq!(n1["work"]["commands_per_sec"]["avg"], json!(800.0));
        assert_eq!(n1["work"]["transactions_per_sec"]["avg"], json!(3.0));
        let broker = &n1["connections"]["broker"];
        assert_eq!(
            broker["avg"],
            json!(30.0),
            "open, averaged over the flushes"
        );
        assert_eq!(
            broker["max"],
            json!(55.0),
            "the most open at once in the bucket"
        );
        assert_eq!(broker["last"], json!(20.0));
        let null_leaf = json!({"avg": null, "min": null, "max": null, "last": null});
        assert_eq!(n1["connections"]["proxy"], null_leaf, "no proxy port on n1");
        let n2 = point("n2");
        assert_eq!(n2["work"]["commits_per_sec"], null_leaf);
        assert_eq!(n2["connections"]["broker"], null_leaf);
    }

    #[test]
    fn system_metrics_weights_avg_by_sample_count_and_keeps_min_max_last() {
        let now = t("2026-09-24T10:30:00Z");
        let a = sys(
            "n1",
            t("2026-09-24T10:05:10Z"),
            60,
            raft_metrics(1000.0, 100.0, 2.0),
        );
        let b = sys(
            "n1",
            t("2026-09-24T10:05:50Z"),
            20,
            raft_metrics(3000.0, 300.0, 6.0),
        );
        let v = system_metrics_json(&Map::new(), now, &[b, a]);
        assert_eq!(v["replicaCount"], 1);
        assert_eq!(v["pointCount"], 1);
        let point = &v["replicas"][0]["timeSeries"][0];
        assert_eq!(point["timestamp"], "2026-09-24T10:05:00.000Z");
        assert_eq!(point["sampleCount"], 80);
        let cpu = &point["metrics"]["cpu"]["user_us"];
        assert_eq!(cpu["avg"], json!((1000.0 * 60.0 + 3000.0 * 20.0) / 80.0));
        assert_eq!(cpu["min"], json!(1000.0));
        assert_eq!(cpu["max"], json!(3000.0));
        assert_eq!(cpu["last"], json!(3000.0));
        let raft = &point["metrics"]["raft"];
        assert_eq!(
            raft["inflight"]["avg"],
            json!((2.0 * 60.0 + 6.0 * 20.0) / 80.0)
        );
        assert_eq!(raft["inflight"]["last"], json!(6.0));
        assert_eq!(raft["map_used_pct"]["max"], json!(0.5));
        // Named paths the raft rows lack: null leaves, never zeros.
        let null_leaf = json!({"avg": null, "min": null, "max": null, "last": null});
        assert_eq!(point["metrics"]["database"]["pool_active"], null_leaf);
        assert_eq!(
            point["metrics"]["threadpool"]["db"]["queue_size"],
            null_leaf
        );
        assert!(point["metrics"].get("uptime_seconds").is_none());
        let shared = &point["metrics"]["shared_state"];
        assert_eq!(shared["enabled"], json!(false));
        assert_eq!(shared["server_health"]["alive"], json!(1.0));
        assert_eq!(shared["sidecar_ops"]["push"]["count"], json!(0.0));
        assert_eq!(shared["queue_backoff_summary"], json!([]));
        let replica = &v["replicas"][0];
        assert_eq!(replica["hostname"], "n1");
        assert_eq!(replica["port"], 6632);
        assert_eq!(replica["workerId"], "worker-0");
    }

    #[test]
    fn system_metrics_rolls_up_the_traffic_families_and_leaves_old_rows_null() {
        let now = t("2026-09-24T10:30:00Z");
        let with_traffic = |read: f64, sent: f64| {
            let mut m = raft_metrics(1000.0, 100.0, 2.0);
            let o = m.as_object_mut().unwrap();
            o.insert(
                "disk".into(),
                json!({"read_bytes_per_sec": gauge(read), "written_bytes_per_sec": gauge(7.0)}),
            );
            o.insert(
                "network".into(),
                json!({"received_bytes_per_sec": gauge(1.0), "sent_bytes_per_sec": gauge(sent)}),
            );
            o.insert(
                "raft_traffic".into(),
                json!({
                    "sent_bytes_per_sec": gauge(sent),
                    "received_bytes_per_sec": gauge(3.0),
                    "replication": {"sent_bytes_per_sec": gauge(sent), "received_bytes_per_sec": gauge(3.0)},
                    "snapshot": {"sent_bytes_per_sec": gauge(0.0), "received_bytes_per_sec": gauge(0.0)},
                }),
            );
            m
        };
        let a = sys(
            "n1",
            t("2026-09-24T10:05:10Z"),
            60,
            with_traffic(100.0, 1000.0),
        );
        let b = sys(
            "n1",
            t("2026-09-24T10:05:50Z"),
            20,
            with_traffic(500.0, 3000.0),
        );
        let v = system_metrics_json(&Map::new(), now, &[a, b]);
        let m = &v["replicas"][0]["timeSeries"][0]["metrics"];
        let read = &m["disk"]["read_bytes_per_sec"];
        assert_eq!(read["avg"], json!((100.0 * 60.0 + 500.0 * 20.0) / 80.0));
        assert_eq!(read["max"], json!(500.0));
        assert_eq!(read["last"], json!(500.0));
        assert_eq!(m["network"]["sent_bytes_per_sec"]["min"], json!(1000.0));
        let rt = &m["raft_traffic"];
        assert_eq!(rt["sent_bytes_per_sec"]["last"], json!(3000.0));
        assert_eq!(
            rt["replication"]["sent_bytes_per_sec"]["max"],
            json!(3000.0)
        );
        assert_eq!(rt["snapshot"]["received_bytes_per_sec"]["last"], json!(0.0));
        // A channel the rows did not carry, and every family on a row from a
        // release before them: null leaves, never zeros.
        let null_leaf = json!({"avg": null, "min": null, "max": null, "last": null});
        assert_eq!(rt["link"]["sent_bytes_per_sec"], null_leaf);
        let old = sys(
            "n2",
            t("2026-09-24T10:05:10Z"),
            60,
            raft_metrics(1.0, 1.0, 1.0),
        );
        let v = system_metrics_json(&Map::new(), now, &[old]);
        let m = &v["replicas"][0]["timeSeries"][0]["metrics"];
        assert_eq!(m["disk"]["written_bytes_per_sec"], null_leaf);
        assert_eq!(m["network"]["received_bytes_per_sec"], null_leaf);
        assert_eq!(m["raft_traffic"]["received_bytes_per_sec"], null_leaf);
        assert_eq!(
            m["raft_traffic"]["forward"]["sent_bytes_per_sec"],
            null_leaf
        );
    }

    #[test]
    fn system_metrics_serves_the_disk_space_and_leaves_rows_without_it_null() {
        const GIB: f64 = 1_073_741_824.0;
        let now = t("2026-09-24T10:30:00Z");
        // The collector's `disk` family: the rates, and the space where
        // statvfs answered.
        let with_disk = |used: Option<f64>| {
            let mut m = raft_metrics(1000.0, 100.0, 2.0);
            let mut disk =
                json!({"read_bytes_per_sec": gauge(1.0), "written_bytes_per_sec": gauge(2.0)});
            if let Some(used) = used {
                disk["used_bytes"] = gauge(used);
                disk["total_bytes"] = gauge(500.0 * GIB);
            }
            m.as_object_mut().unwrap().insert("disk".into(), disk);
            m
        };
        let a = sys(
            "n1",
            t("2026-09-24T10:05:10Z"),
            60,
            with_disk(Some(100.0 * GIB)),
        );
        let b = sys(
            "n1",
            t("2026-09-24T10:05:50Z"),
            20,
            with_disk(Some(104.0 * GIB)),
        );
        let v = system_metrics_json(&Map::new(), now, &[a, b]);
        let disk = &v["replicas"][0]["timeSeries"][0]["metrics"]["disk"];
        assert_eq!(
            disk["used_bytes"],
            json!({"avg": 101.0 * GIB, "min": 100.0 * GIB, "max": 104.0 * GIB, "last": 104.0 * GIB})
        );
        let total = 500.0 * GIB;
        assert_eq!(
            disk["total_bytes"],
            json!({"avg": total, "min": total, "max": total, "last": total})
        );
        assert_eq!(disk["written_bytes_per_sec"]["last"], json!(2.0));

        // A row from before the space was recorded (2.7.0-beta.1 and older;
        // this one predates the disk rates too), and a row whose statvfs
        // failed (the rates, no space): null leaves, never zeros.
        let null_leaf = json!({"avg": null, "min": null, "max": null, "last": null});
        let old = sys(
            "n2",
            t("2026-09-24T10:05:10Z"),
            60,
            raft_metrics(1.0, 1.0, 1.0),
        );
        let failed = sys("n3", t("2026-09-24T10:05:10Z"), 60, with_disk(None));
        let v = system_metrics_json(&Map::new(), now, &[old, failed]);
        let replicas = v["replicas"].as_array().expect("replicas");
        assert_eq!(replicas.len(), 2);
        for r in replicas {
            let disk = &r["timeSeries"][0]["metrics"]["disk"];
            assert_eq!(disk["used_bytes"], null_leaf, "{}", r["hostname"]);
            assert_eq!(disk["total_bytes"], null_leaf, "{}", r["hostname"]);
        }
        let n3 = &replicas[1]["timeSeries"][0]["metrics"]["disk"];
        assert_eq!(n3["read_bytes_per_sec"]["last"], json!(1.0));

        // The bucket a node was upgraded in holds rows of both: `last` and
        // `max` are the new row's, while `avg` counts the old row in its
        // denominator, as for every gauge.
        let before = sys(
            "n1",
            t("2026-09-24T10:06:10Z"),
            60,
            raft_metrics(1.0, 1.0, 1.0),
        );
        let after = sys(
            "n1",
            t("2026-09-24T10:06:40Z"),
            60,
            with_disk(Some(100.0 * GIB)),
        );
        let v = system_metrics_json(&Map::new(), now, &[before, after]);
        let used = &v["replicas"][0]["timeSeries"][0]["metrics"]["disk"]["used_bytes"];
        assert_eq!(used["last"], json!(100.0 * GIB));
        assert_eq!(used["max"], json!(100.0 * GIB));
        assert_eq!(used["avg"], json!(50.0 * GIB));
    }

    #[test]
    fn system_metrics_last_is_the_latest_row_even_when_null() {
        let now = t("2026-09-24T10:30:00Z");
        let old = sys(
            "n1",
            t("2026-09-24T10:05:00Z"),
            60,
            raft_metrics(1000.0, 1.0, 1.0),
        );
        let mut newer = raft_metrics(2000.0, 1.0, 1.0);
        if let Some(raft) = newer.get_mut("raft").and_then(Value::as_object_mut) {
            raft.remove("inflight");
        }
        let new = sys("n1", t("2026-09-24T10:05:30Z"), 60, newer);
        let v = system_metrics_json(&Map::new(), now, &[old, new]);
        let inflight = &v["replicas"][0]["timeSeries"][0]["metrics"]["raft"]["inflight"];
        // avg's denominator still counts the row without the leaf.
        assert_eq!(inflight["avg"], json!(0.5));
        assert_eq!(inflight["min"], json!(1.0));
        assert_eq!(inflight["last"], Value::Null);
    }

    #[test]
    fn system_metrics_groups_two_replicas_and_filters() {
        let now = t("2026-09-24T10:30:00Z");
        let rows = vec![
            sys(
                "n2",
                t("2026-09-24T10:01:00Z"),
                60,
                raft_metrics(10.0, 1.0, 0.0),
            ),
            sys(
                "n1",
                t("2026-09-24T10:02:00Z"),
                60,
                raft_metrics(20.0, 1.0, 0.0),
            ),
            sys(
                "n1",
                t("2026-09-24T10:01:00Z"),
                60,
                raft_metrics(30.0, 1.0, 0.0),
            ),
            // Outside the default hour: dropped.
            sys(
                "n1",
                t("2026-09-24T09:29:59Z"),
                60,
                raft_metrics(40.0, 1.0, 0.0),
            ),
            // Same key as the 10:01 n1 row: the later write replaces it.
            sys(
                "n1",
                t("2026-09-24T10:01:00Z"),
                60,
                raft_metrics(35.0, 1.0, 0.0),
            ),
        ];
        let v = system_metrics_json(&Map::new(), now, &rows);
        assert_eq!(v["replicaCount"], 2);
        assert_eq!(v["pointCount"], 3);
        assert_eq!(v["replicas"][0]["hostname"], "n1");
        let n1 = &v["replicas"][0]["timeSeries"];
        assert_eq!(n1[0]["timestamp"], "2026-09-24T10:01:00.000Z");
        assert_eq!(n1[0]["metrics"]["cpu"]["user_us"]["avg"], json!(35.0));
        assert_eq!(n1[1]["timestamp"], "2026-09-24T10:02:00.000Z");
        assert_eq!(v["replicas"][1]["hostname"], "n2");

        let only_n2 = system_metrics_json(&filters(&[("hostname", "n2")]), now, &rows);
        assert_eq!(only_n2["replicaCount"], 1);
        assert_eq!(only_n2["replicas"][0]["hostname"], "n2");
        let wrong_worker = system_metrics_json(&filters(&[("workerId", "0")]), now, &rows);
        assert_eq!(wrong_worker["replicas"], json!([]));
        let right_worker = system_metrics_json(&filters(&[("workerId", "worker-0")]), now, &rows);
        assert_eq!(right_worker["pointCount"], 3);
    }

    #[test]
    fn system_metrics_rolls_up_by_width_and_survives_bad_json() {
        let now = t("2026-09-24T12:00:00Z");
        let f = filters(&[
            ("from", "2026-09-24T06:00:00Z"),
            ("to", "2026-09-24T12:00:00Z"),
        ]);
        let mut bad = sys("n1", t("2026-09-24T10:06:00Z"), 60, json!({}));
        bad.metrics_json = "{not json".to_string();
        let rows = vec![
            sys(
                "n1",
                t("2026-09-24T10:05:00Z"),
                60,
                raft_metrics(100.0, 1.0, 0.0),
            ),
            bad,
            sys(
                "n1",
                t("2026-09-24T10:10:00Z"),
                60,
                raft_metrics(100.0, 1.0, 0.0),
            ),
        ];
        let v = system_metrics_json(&f, now, &rows);
        assert_eq!(v["bucketMinutes"], 5);
        let series = &v["replicas"][0]["timeSeries"];
        assert_eq!(series.as_array().map(Vec::len), Some(2));
        assert_eq!(series[0]["timestamp"], "2026-09-24T10:05:00.000Z");
        assert_eq!(series[0]["sampleCount"], 120);
        assert_eq!(series[0]["metrics"]["cpu"]["user_us"]["avg"], json!(50.0));
        assert_eq!(series[0]["metrics"]["cpu"]["user_us"]["last"], Value::Null);
        assert_eq!(
            series[0]["metrics"]["shared_state"]["queue_backoff_summary"],
            json!([])
        );
    }

    // ------------------------------------------------------------- worker metrics

    fn busy(host: &str, at_us: i64) -> WorkerRow {
        WorkerRow {
            push_requests: 10,
            push_messages: 100,
            pop_requests: 5,
            pop_messages: 50,
            ack_requests: 4,
            ack_messages: 40,
            ack_success: 38,
            ack_failed: 2,
            dlq: 1,
            db_errors: 0,
            avg_event_loop_lag_ms: 3,
            max_event_loop_lag_ms: 9,
            avg_lag_ms: 100,
            max_lag_ms: 400,
            lag_count: 1,
            ..wrk(host, at_us)
        }
    }

    #[test]
    fn worker_metrics_sums_two_hosts_per_bucket_with_rates_and_weighted_lag() {
        let now = t("2026-09-24T10:30:00Z");
        let a = busy("n1", t("2026-09-24T10:10:00Z"));
        let b = WorkerRow {
            avg_event_loop_lag_ms: 4,
            max_event_loop_lag_ms: 20,
            avg_lag_ms: 201,
            max_lag_ms: 900,
            lag_count: 2,
            ..busy("n2", t("2026-09-24T10:10:00Z"))
        };
        let c = busy("n1", t("2026-09-24T10:11:00Z"));
        let v = worker_metrics_json(&Map::new(), now, &[a, b, c], &[]);
        assert_eq!(v["pointCount"], 2);
        let ts = &v["timeSeries"];
        // Newest first.
        assert_eq!(ts[0]["timestamp"], "2026-09-24T10:11:00Z");
        let p = &ts[1];
        assert_eq!(p["timestamp"], "2026-09-24T10:10:00Z");
        assert_eq!(p["pushMessages"], 200);
        assert_eq!(p["popMessages"], 100);
        assert_eq!(p["ackMessages"], 80);
        assert_eq!(p["pushRequests"], 20);
        assert_eq!(p["jobsDone"], 20);
        assert_eq!(p["pushPerSecond"], json!(3.33)); // 200 / 60
        assert_eq!(p["popPerSecond"], json!(1.67)); // 100 / 60 rounds up
        assert_eq!(p["ackPerSecond"], json!(1.33));
        assert_eq!(p["avgEventLoopLagMs"], 4); // ROUND(3.5) away from zero
        assert_eq!(p["maxEventLoopLagMs"], 20);
        // ROUND((100×1 + 201×2) / 3) = ROUND(167.33)
        assert_eq!(p["avgLagMs"], 167);
        assert_eq!(p["maxLagMs"], 900);
        assert_eq!(p["lagCount"], 3);
        assert_eq!(p["ackSuccess"], 76);
        assert_eq!(p["ackFailed"], 4);
        assert_eq!(p["dlqCount"], 2);
        assert_eq!(p["dbErrors"], 0);
        for k in [
            "avgFreeSlots",
            "minFreeSlots",
            "dbConnections",
            "avgJobQueueSize",
            "maxJobQueueSize",
            "backoffSize",
        ] {
            assert_eq!(p[k], Value::Null, "{k}");
        }
        assert_eq!(v["summary"]["totalPushMessages"], 300);
        assert_eq!(v["summary"]["totalPopMessages"], 150);
        assert_eq!(v["summary"]["pendingMessages"], 150);
        assert_eq!(v["summary"]["totalDlq"], 3);
    }

    #[test]
    fn worker_metrics_lag_without_samples_is_zero_and_rates_use_the_width() {
        let now = t("2026-09-24T12:00:00Z");
        let f = filters(&[
            ("from", "2026-09-24T00:00:00Z"),
            ("to", "2026-09-24T12:00:00Z"),
        ]);
        let mut a = busy("n1", t("2026-09-24T10:14:59Z"));
        a.lag_count = 0;
        let v = worker_metrics_json(&f, now, &[a], &[]);
        assert_eq!(v["bucketMinutes"], 15);
        let p = &v["timeSeries"][0];
        assert_eq!(p["timestamp"], "2026-09-24T10:00:00Z");
        assert_eq!(p["avgLagMs"], 0);
        assert_eq!(p["pushPerSecond"], json!(0.11)); // 100 / 900
    }

    #[test]
    fn worker_metrics_filters_narrow_the_series_only() {
        let now = t("2026-09-24T10:30:00Z");
        let rows = vec![
            busy("n1", t("2026-09-24T10:27:00Z")),
            WorkerRow {
                worker_id: 1,
                ..busy("n1", t("2026-09-24T10:27:00Z"))
            },
            busy("n2", t("2026-09-24T10:28:00Z")),
            // Duplicate key: the first insert wins, the second is dropped.
            WorkerRow {
                push_messages: 999_999,
                ..busy("n2", t("2026-09-24T10:28:00Z"))
            },
        ];
        let f = filters(&[("hostname", "n1"), ("workerId", "1"), ("queue", "ignored")]);
        let v = worker_metrics_json(&f, now, &rows, &[]);
        assert_eq!(v["pointCount"], 1);
        assert_eq!(v["timeSeries"][0]["pushMessages"], 100);
        // workers: last 5 minutes, unfiltered, ordered by (hostname, workerId).
        let w = &v["workers"];
        assert_eq!(w.as_array().map(Vec::len), Some(3));
        assert_eq!(
            (w[0]["hostname"].clone(), w[0]["workerId"].clone()),
            (json!("n1"), json!(0))
        );
        assert_eq!(
            (w[1]["hostname"].clone(), w[1]["workerId"].clone()),
            (json!("n1"), json!(1))
        );
        assert_eq!(w[2]["hostname"], "n2");
        assert_eq!(w[2]["messagesProcessed"], 140);
        assert_eq!(w[2]["lastSeen"], "2026-09-24T10:28:00Z");
        assert_eq!(w[2]["freeSlots"], Value::Null);
        assert_eq!(w[2]["backoffSize"], Value::Null);
        // The summary ignores every filter.
        assert_eq!(v["summary"]["totalPushMessages"], 300);
        // Too old for the workers list.
        let v = worker_metrics_json(&Map::new(), now + 10 * US_PER_MIN, &rows, &[]);
        assert_eq!(v["workers"], json!([]));
    }

    #[test]
    fn worker_metrics_queues_weight_lag_by_pops_and_sort_by_pops() {
        let now = t("2026-09-24T10:30:00Z");
        let q = |name: &str, tenant: &str, at: &str, pops: i64, avg: i64, max: i64| QueueRow {
            tenant: tenant.to_string(),
            pop_messages: pops,
            avg_lag_ms: avg,
            max_lag_ms: max,
            ..qrow(name, t(at))
        };
        let rows = vec![
            q("orders", "t1", "2026-09-24T10:01:00Z", 10, 100, 150),
            q("orders", "t2", "2026-09-24T10:02:00Z", 30, 201, 900),
            q("idle", "t1", "2026-09-24T10:02:00Z", 0, 0, 0),
            q("mails", "t1", "2026-09-24T10:03:00Z", 40, 5, 7),
            q("orders", "t1", "2026-09-24T08:00:00Z", 1_000, 1, 1), // out of range
        ];
        let v = worker_metrics_json(&Map::new(), now, &[], &rows);
        assert_eq!(
            v["queues"],
            json!([
                // Tie at 40 pops: name order.
                {"queueName": "mails", "popCount": 40, "avgLagMs": 5, "maxLagMs": 7},
                // Grouped by name across tenants; ROUND((100×10 + 201×30) / 40) = 176.
                {"queueName": "orders", "popCount": 40, "avgLagMs": 176, "maxLagMs": 900},
                {"queueName": "idle", "popCount": 0, "avgLagMs": 0, "maxLagMs": 0},
            ])
        );
    }

    // ------------------------------------------------------------- status

    #[test]
    fn status_system_wide_throughput_joins_cpu_by_bucket() {
        let now = t("2026-09-24T10:30:00Z");
        let workers = vec![
            busy("n1", t("2026-09-24T10:10:00Z")),
            WorkerRow {
                avg_lag_ms: 201,
                lag_count: 2,
                ..busy("n2", t("2026-09-24T10:10:00Z"))
            },
            WorkerRow {
                lag_count: 0,
                ..busy("n1", t("2026-09-24T10:11:00Z"))
            },
        ];
        let systems = vec![
            sys(
                "n1",
                t("2026-09-24T10:10:30Z"),
                60,
                raft_metrics(1000.0, 104_857_600.0, 0.0),
            ),
            sys(
                "n2",
                t("2026-09-24T10:10:40Z"),
                60,
                raft_metrics(3000.0, 209_715_200.0, 0.0),
            ),
            // A bucket without worker rows is dropped by the LEFT JOIN.
            sys(
                "n1",
                t("2026-09-24T10:20:00Z"),
                60,
                raft_metrics(1.0, 1.0, 0.0),
            ),
        ];
        let v = status_json(
            &Map::new(),
            now,
            &workers,
            &systems,
            &StatusState::default(),
        );
        assert_eq!(v["pointCount"], 2);
        let newest = &v["throughput"][0];
        assert_eq!(newest["timestamp"], "2026-09-24T10:11:00Z");
        assert_eq!(newest["avgLagMs"], 0);
        assert_eq!(newest["queenCpuUserPct"], Value::Null);
        let p = &v["throughput"][1];
        assert_eq!(p["ingested"], 200);
        assert_eq!(p["processed"], 80);
        assert_eq!(p["popMessages"], 100);
        assert_eq!(p["ingestedPerSecond"], json!(3.33));
        // Unrounded: (100×1 + 201×2) / 3.
        assert_eq!(p["avgLagMs"], json!(502.0 / 3.0));
        assert_eq!(p["maxLagMs"], 400);
        assert_eq!(p["avgEventLoopLagMs"], 3);
        assert_eq!(p["dlqCount"], 2);
        assert_eq!(p["ackFailed"], 4);
        assert_eq!(p["minFreeSlots"], Value::Null);
        // Plain average across the two replicas: (10% + 30%) / 2.
        assert_eq!(p["queenCpuUserPct"], json!(20.0));
        assert_eq!(p["queenCpuSysPct"], json!(10.0));
        assert_eq!(p["queenRssMb"], json!(150.0));
        assert_eq!(p["dbPoolActive"], Value::Null);
        assert_eq!(p["dbPoolSize"], Value::Null);
    }

    #[test]
    fn status_workers_totals_efficiency_and_stats_age() {
        let now = t("2026-09-24T10:30:00Z");
        let workers = vec![
            busy("n2", t("2026-09-24T10:29:10Z")),
            busy("n1", t("2026-09-24T10:28:30Z")),
            busy("n1", t("2026-09-24T10:27:00Z")), // older than 2 minutes
            WorkerRow {
                push_requests: 3,
                ..busy("n3", t("2026-09-24T09:00:00Z"))
            },
        ];
        let v = status_json(&Map::new(), now, &workers, &[], &StatusState::default());
        assert_eq!(
            v["workers"],
            json!([
                {"hostname": "n1", "workerId": 0, "avgEventLoopLagMs": 3, "maxEventLoopLagMs": 9,
                 "freeSlots": null, "dbConnections": null, "jobQueueSize": null, "messagesProcessed": 140},
                {"hostname": "n2", "workerId": 0, "avgEventLoopLagMs": 3, "maxEventLoopLagMs": 9,
                 "freeSlots": null, "dbConnections": null, "jobQueueSize": null, "messagesProcessed": 140},
            ])
        );
        // Lifetime totals: every row, in range or not.
        let m = &v["messages"];
        assert_eq!(m["total"], 400);
        assert_eq!(m["completed"], 152);
        assert_eq!(m["failed"], 8);
        assert_eq!(m["deadLetter"], 4);
        assert_eq!(m["requests"], json!({"push": 33, "pop": 20, "ack": 16}));
        // 400 / 33 = 12.1212..; 200 / 20; 160 / 16.
        assert_eq!(
            m["batchEfficiency"],
            json!({"push": 12.12, "pop": 10.0, "ack": 10.0})
        );
        assert_eq!(
            v["errors"],
            json!({"dbErrors": 0, "ackFailed": 8, "dlqMessages": 4})
        );
        assert_eq!(v["deadLetterQueue"]["totalMessages"], 4);
        // 50 s since the newest row.
        assert_eq!(v["statsAge"], 50);
    }

    #[test]
    fn status_queue_scope_uses_queue_rows_catalog_and_churn() {
        let now = t("2026-09-24T10:30:00Z");
        let state = StatusState {
            queues: vec![
                StatusQueue {
                    total_messages: 10,
                    completed_messages: 7,
                    partitions: 2,
                    pending_messages: 3,
                    processing_messages: 1,
                    ..squeue("orders", Some("shop"))
                },
                StatusQueue {
                    total_messages: 5,
                    pending_messages: 5,
                    ..squeue("mails", None)
                },
                squeue("returns", Some("shop")),
                StatusQueue {
                    tenant: "t2".to_string(),
                    ..squeue("orders", Some("other"))
                },
            ],
            ..Default::default()
        };
        let queue_rows = vec![
            QueueRow {
                push_messages: 120,
                pop_messages: 30,
                ack_success: 20,
                ack_failed: 4,
                avg_lag_ms: 100,
                max_lag_ms: 250,
                ..qrow("orders", t("2026-09-24T10:05:00Z"))
            },
            // Another queue of the namespace: two rows of one queue and minute
            // are what two nodes said of it, and are merged first.
            QueueRow {
                pop_messages: 10,
                avg_lag_ms: 201,
                max_lag_ms: 999,
                ..qrow("returns", t("2026-09-24T10:05:00Z"))
            },
            QueueRow {
                push_messages: 1_000,
                ..qrow("mails", t("2026-09-24T10:05:00Z"))
            },
            QueueRow {
                tenant: "t2".to_string(),
                push_messages: 7,
                ..qrow("orders", t("2026-09-24T10:06:00Z"))
            },
            // No catalog entry: as if the queue that owned these rows was deleted.
            QueueRow {
                push_messages: 5,
                ..qrow("ghost", t("2026-09-24T10:05:00Z"))
            },
        ];
        let churn_rows = vec![ChurnRow {
            bucket_us: t("2026-09-24T10:07:00Z"),
            tenant: "t1".to_string(),
            queue: "orders".to_string(),
            created: 0,
            deleted: 2,
        }];
        let workers = vec![busy("n1", t("2026-09-24T10:05:00Z"))];
        let systems = vec![sys(
            "n1",
            t("2026-09-24T10:07:00Z"),
            60,
            raft_metrics(500.0, 1.0, 0.0),
        )];

        let v = status_of_queues_json(
            &filters(&[("namespace", "shop")]),
            now,
            &workers,
            &systems,
            &state,
            &queue_rows,
            &churn_rows,
        );
        assert_eq!(v["pointCount"], 2);
        let churn_only = &v["throughput"][0];
        assert_eq!(churn_only["timestamp"], "2026-09-24T10:07:00Z");
        assert_eq!(churn_only["ingested"], 0);
        assert_eq!(churn_only["avgLagMs"], 0);
        assert_eq!(churn_only["maxLagMs"], 0);
        assert_eq!(churn_only["avgEventLoopLagMs"], Value::Null);
        assert_eq!(churn_only["dbErrors"], Value::Null);
        assert_eq!(churn_only["dlqCount"], Value::Null);
        assert_eq!(churn_only["queenCpuUserPct"], json!(5.0));
        let p = &v["throughput"][1];
        assert_eq!(p["timestamp"], "2026-09-24T10:05:00Z");
        assert_eq!(p["ingested"], 120);
        assert_eq!(p["processed"], 24);
        assert_eq!(p["popMessages"], 40);
        assert_eq!(p["popPerSecond"], json!(0.67));
        // Weighted by pops, unrounded: (100×30 + 201×10) / 40.
        assert_eq!(p["avgLagMs"], json!(125.25));
        assert_eq!(p["maxLagMs"], 999);
        assert_eq!(p["ackFailed"], 4);
        assert_eq!(p["avgEventLoopLagMs"], 3);
        assert_eq!(p["dlqCount"], 1);
        assert_eq!(p["queenCpuUserPct"], Value::Null);
        // The list is filtered too; pending / processing are not.
        assert_eq!(
            v["queues"],
            json!([{"id": "id-orders", "name": "orders", "namespace": "shop", "task": null,
                    "partitions": 2, "totalConsumed": 7}])
        );
        assert_eq!(v["messages"]["pending"], 7); // (3 + 5 + 0) - 1
        assert_eq!(v["messages"]["processing"], 1);

        // By name: both tenants' "orders"; the queue list skips the empty one.
        let of = |f: &[(&str, &str)]| {
            let f = filters(f);
            status_of_queues_json(&f, now, &workers, &[], &state, &queue_rows, &churn_rows)
        };
        let v = of(&[("queue", "orders")]);
        assert_eq!(v["pointCount"], 3);
        assert_eq!(v["throughput"][1]["ingested"], 7);
        assert_eq!(v["queues"].as_array().map(Vec::len), Some(1));
        // A NULL namespace matches no namespace filter.
        let v = of(&[("task", "x")]);
        assert_eq!(v["throughput"], json!([]));
        assert_eq!(v["pointCount"], 0);
    }

    #[test]
    fn status_leases_and_dead_letters() {
        let now = t("2026-09-24T10:30:00Z");
        let lease = |pid: u64, committed: i64, end: Option<i64>, exp: Option<i64>| StatusLease {
            partition_id: pid,
            committed,
            batch_end: end,
            lease_expires_us: exp,
        };
        let state = StatusState {
            leases: vec![
                lease(1, 10, Some(20), Some(now + 1)),
                lease(1, 5, Some(8), Some(now + 60 * US_PER_SEC)),
                lease(2, 7, None, Some(now + 1)),
                lease(3, 9, Some(4), Some(now + 1)), // torn read: floored at 0
                lease(4, 0, Some(100), Some(now)),   // expired: lease_expires_at > NOW()
                lease(5, 0, Some(100), None),
            ],
            dlq: StatusDlq {
                current_messages: 42,
                affected_partitions: 3,
                errors: vec![
                    DlqErrorCount {
                        error: Some("timeout".to_string()),
                        count: 10,
                    },
                    DlqErrorCount {
                        error: None,
                        count: 4,
                    },
                    DlqErrorCount {
                        error: Some("unknown".to_string()),
                        count: 3,
                    },
                    DlqErrorCount {
                        error: Some("a".to_string()),
                        count: 2,
                    },
                    DlqErrorCount {
                        error: Some("b".to_string()),
                        count: 2,
                    },
                    DlqErrorCount {
                        error: Some("c".to_string()),
                        count: 2,
                    },
                    DlqErrorCount {
                        error: Some("d".to_string()),
                        count: 1,
                    },
                    DlqErrorCount {
                        error: Some("zero".to_string()),
                        count: 0,
                    },
                ],
            },
            ..Default::default()
        };
        let v = status_json(&Map::new(), now, &[], &[], &state);
        assert_eq!(
            v["leases"],
            json!({"active": 4, "partitionsWithLeases": 3, "totalBatchSize": 13, "totalAcked": 0})
        );
        assert_eq!(
            v["deadLetterQueue"],
            json!({
                "totalMessages": 0,
                "currentMessages": 42,
                "affectedPartitions": 3,
                "topErrors": [
                    {"error": "timeout", "count": 10},
                    {"error": "unknown", "count": 7},
                    {"error": "a", "count": 2},
                    {"error": "b", "count": 2},
                    {"error": "c", "count": 2},
                ],
            })
        );
    }

    #[test]
    fn status_pending_is_floored_at_zero() {
        let now = t("2026-09-24T10:30:00Z");
        let state = StatusState {
            queues: vec![StatusQueue {
                pending_messages: 1,
                processing_messages: 4,
                ..squeue("q", None)
            }],
            ..Default::default()
        };
        let v = status_json(&Map::new(), now, &[], &[], &state);
        assert_eq!(v["messages"]["pending"], 0);
        assert_eq!(v["messages"]["processing"], 4);
        // total_messages 0: not an "active" queue.
        assert_eq!(v["queues"], json!([]));
    }

    #[test]
    fn rounding_is_half_away_from_zero() {
        assert_eq!(div_round(5, 2), 3);
        assert_eq!(div_round(-5, 2), -3);
        assert_eq!(div_round(4, 3), 1);
        assert_eq!(div_round(5, 3), 2);
        assert_eq!(div_round(-4, 3), -1);
        assert_eq!(div_round(7, -2), -4);
        assert_eq!(div_round(0, 9), 0);
        assert_eq!(div_round(1, 0), 0);
        // 18 msgs in an hour bucket: 0.005/s rounds up to 0.01.
        let r = Range {
            from_us: 0,
            to_us: HOUR,
            bucket_minutes: 60,
        };
        assert_eq!(r.rate(18), json!(0.01));
        assert_eq!(r.rate(17), json!(0.0));
        assert_eq!(per_request(1, 8), json!(0.13)); // 0.125
        assert_eq!(rounded(Some(2.345), 1), json!(2.3));
        assert_eq!(ratio(7, 2), 3.5);
    }

    #[test]
    fn filter_values_read_like_the_text_operator() {
        let mut f = Map::new();
        f.insert("hostname".to_string(), json!(7));
        f.insert("workerId".to_string(), json!(" 3 "));
        f.insert("queue".to_string(), Value::Null);
        assert_eq!(filter_text(&f, "hostname"), Some("7".to_string()));
        assert_eq!(filter_int(&f, "workerId"), Ok(Some(3)));
        assert_eq!(filter_text(&f, "queue"), None);
        assert_eq!(filter_text(&f, "missing"), None);
        f.insert("workerId".to_string(), json!(1.5));
        assert!(filter_int(&f, "workerId").is_err());
        // An empty queue filter is a filter (on the empty name), not "no filter".
        let now = t("2026-09-24T10:30:00Z");
        let workers = vec![busy("n1", t("2026-09-24T10:05:00Z"))];
        let v = status_json(
            &filters(&[("queue", "")]),
            now,
            &workers,
            &[],
            &StatusState::default(),
        );
        assert_eq!(v["throughput"], json!([]));
        let v = status_json(&Map::new(), now, &workers, &[], &StatusState::default());
        assert_eq!(v["pointCount"], 1);
    }

    #[test]
    fn gauge_leaves_cast_like_numeric_and_boolean() {
        assert_eq!(numeric(Some(&json!("12.5"))).map(|(v, _)| v), Some(12.5));
        assert_eq!(numeric(Some(&json!(7))).map(|(_, raw)| raw), Some(json!(7)));
        assert_eq!(numeric(Some(&json!(true))), None);
        assert_eq!(numeric(Some(&Value::Null)), None);
        assert_eq!(numeric(None), None);
        assert_eq!(boolean(Some(&json!("t"))), Some(true));
        assert_eq!(boolean(Some(&json!(0))), Some(false));
        assert_eq!(boolean(Some(&json!("maybe"))), None);
    }

    #[test]
    fn shared_state_flags_and_summaries_aggregate_like_the_sql() {
        let now = t("2026-09-24T10:30:00Z");
        let mut on = raft_metrics(1.0, 1.0, 0.0);
        if let Some(shared) = on.get_mut("shared_state").and_then(Value::as_object_mut) {
            shared.insert("enabled".to_string(), json!(true));
            shared.insert("queue_backoff_summary".to_string(), json!([{"queue": "q"}]));
        }
        let mut latest = raft_metrics(1.0, 1.0, 0.0);
        if let Some(shared) = latest
            .get_mut("shared_state")
            .and_then(Value::as_object_mut)
        {
            shared.remove("queue_backoff_summary");
            shared.insert(
                "server_health".to_string(),
                json!({"alive": {"last": "3"}, "dead": 5}),
            );
        }
        let rows = vec![
            sys("n1", t("2026-09-24T10:05:00Z"), 60, on),
            sys("n1", t("2026-09-24T10:05:30Z"), 60, latest),
        ];
        let v = system_metrics_json(&Map::new(), now, &rows);
        let shared = &v["replicas"][0]["timeSeries"][0]["metrics"]["shared_state"];
        assert_eq!(shared["enabled"], json!(true)); // bool_or(true, false)
                                                    // The latest row without the key does not hide the older value.
        assert_eq!(shared["queue_backoff_summary"], json!([{"queue": "q"}]));
        // `->>'last'` of a numeric string casts; of a bare number it is NULL.
        assert_eq!(shared["server_health"]["alive"], json!(3.0));
        assert_eq!(shared["server_health"]["dead"], Value::Null);
        let mut no_flag = raft_metrics(1.0, 1.0, 0.0);
        if let Some(shared) = no_flag
            .get_mut("shared_state")
            .and_then(Value::as_object_mut)
        {
            shared.remove("enabled");
        }
        let v = system_metrics_json(
            &Map::new(),
            now,
            &[sys("n1", t("2026-09-24T10:05:00Z"), 60, no_flag)],
        );
        assert_eq!(
            v["replicas"][0]["timeSeries"][0]["metrics"]["shared_state"]["enabled"],
            Value::Null
        );
    }

    #[test]
    fn status_rejects_a_bad_range_like_the_sp() {
        let now = t("2026-09-24T10:30:00Z");
        let v = status_json(
            &filters(&[("from", "2026-13-01")]),
            now,
            &[],
            &[],
            &StatusState::default(),
        );
        assert_eq!(
            v,
            json!({"error": "invalid input syntax for type timestamp with time zone: \"2026-13-01\""})
        );
    }

    /// What a fold writes.
    fn text_of(fold: &impl Fold) -> String {
        let mut text = String::new();
        fold.write(&[], &mut |piece| {
            text.push_str(piece);
            Ok(())
        })
        .expect("written");
        text
    }

    /// The week of a node with one flush a minute: what is kept of it are the
    /// points, not the rows.
    #[test]
    fn a_week_of_node_rows_is_read_in_little_memory() {
        let now = t("2026-12-28T12:00:00Z");
        let rows: Vec<SystemRow> = (0..10_080i64)
            .rev()
            .map(|m| {
                let metrics = raft_metrics(12.5 + m as f64, 4e8, 3.0);
                sys("queen-0", now - m * US_PER_MIN, 60, metrics)
            })
            .collect();
        let f = filters(&[
            ("from", "2026-12-21T12:00:00Z"),
            ("to", "2026-12-28T12:00:00Z"),
        ]);
        let (text, peak) = crate::test_alloc::peak_during(|| {
            let mut fold = SystemMetricsFold::new(&f, now).expect("filters");
            // An hour of rows at a time is here, as in a read.
            for hour in rows.chunks(60) {
                fold.add(Slice {
                    from_us: hour[0].at_us,
                    to_us: hour[hour.len() - 1].at_us + 1,
                    nodes: vec![super::super::gather::Rows {
                        system: hour.to_vec(),
                        ..Default::default()
                    }],
                    churn: Vec::new(),
                });
            }
            fold.end();
            text_of(&fold)
        });
        let v: Value = serde_json::from_str(&text).expect("json");
        assert_eq!(v["bucketMinutes"], 60);
        assert_eq!(v["pointCount"], 169);
        // The whole rows in one go say the same.
        let mut whole = system_metrics_json(&f, now, &rows);
        whole["nodesMissing"] = json!([]);
        assert_eq!(v, whole);
        if let Some(peak) = peak {
            assert!(peak < 16 << 20, "{peak} bytes at the peak");
        }
    }

    /// The values of a point from all the rows of its bucket at once, path by
    /// path: how the SQL they come from says them.
    mod all_rows_at_once {
        use super::*;

        pub(super) struct GaugeSample {
            sample_count: i64,
            metrics: Value,
        }

        impl GaugeSample {
            pub(super) fn of(row: &SystemRow) -> GaugeSample {
                GaugeSample {
                    sample_count: i64::from(row.sample_count),
                    metrics: serde_json::from_str(&row.metrics_json).unwrap_or(Value::Null),
                }
            }
        }

        /// The `metrics` object of one point.
        pub(super) fn gauge_metrics(s: &[GaugeSample]) -> Value {
            let g = |path: &[&str]| leaf_stats(s, path);
            let last = |path: &[&str]| latest_leaf_last(s, path);
            let ops = |op: &str| {
                json!({
                    "count": last(&["shared_state", "sidecar_ops", op, "count"]),
                    "latency_us": last(&["shared_state", "sidecar_ops", op, "latency_us"]),
                    "items": last(&["shared_state", "sidecar_ops", op, "items"]),
                })
            };
            json!({
                "cpu": {
                    "user_us": g(&["cpu", "user_us"]),
                    "system_us": g(&["cpu", "system_us"]),
                },
                "memory": {
                    "rss_bytes": g(&["memory", "rss_bytes"]),
                    "virtual_bytes": g(&["memory", "virtual_bytes"]),
                },
                "database": {
                    "pool_size": g(&["database", "pool_size"]),
                    "pool_idle": g(&["database", "pool_idle"]),
                    "pool_active": g(&["database", "pool_active"]),
                },
                "threadpool": {
                    "db": {
                        "pool_size": g(&["threadpool", "db", "pool_size"]),
                        "queue_size": g(&["threadpool", "db", "queue_size"]),
                    },
                    "system": {
                        "pool_size": g(&["threadpool", "system", "pool_size"]),
                        "queue_size": g(&["threadpool", "system", "queue_size"]),
                    },
                },
                "registries": {
                    "response": g(&["registries", "response"]),
                },
                "shared_state": {
                    "enabled": bool_or(s, &["shared_state", "enabled"]),
                    "sidecar_ops": {
                        "push": ops("push"),
                        "pop": ops("pop"),
                        "ack": ops("ack"),
                    },
                    "queue_backoff": {
                        "queues_with_backoff": last(&["shared_state", "queue_backoff", "queues_with_backoff"]),
                        "total_backed_off_groups": last(&["shared_state", "queue_backoff", "total_backed_off_groups"]),
                        "avg_interval_ms": last(&["shared_state", "queue_backoff", "avg_interval_ms"]),
                    },
                    "queue_backoff_summary": latest_present(s, &["shared_state", "queue_backoff_summary"]),
                    "queue_config_cache": {
                        "size": last(&["shared_state", "queue_config_cache", "size"]),
                        "hits": last(&["shared_state", "queue_config_cache", "hits"]),
                        "misses": last(&["shared_state", "queue_config_cache", "misses"]),
                    },
                    "consumer_presence": {
                        "queues_tracked": last(&["shared_state", "consumer_presence", "queues_tracked"]),
                        "servers_tracked": last(&["shared_state", "consumer_presence", "servers_tracked"]),
                        "total_registrations": last(&["shared_state", "consumer_presence", "total_registrations"]),
                    },
                    "server_health": {
                        "alive": last(&["shared_state", "server_health", "alive"]),
                        "dead": last(&["shared_state", "server_health", "dead"]),
                    },
                    "transport": {
                        "sent": last(&["shared_state", "transport", "sent"]),
                        "received": last(&["shared_state", "transport", "received"]),
                        "dropped": last(&["shared_state", "transport", "dropped"]),
                    },
                },
                "raft": {
                    "inflight": g(&["raft", "inflight"]),
                    "applied_lag": g(&["raft", "applied_lag"]),
                    "log_bytes": g(&["raft", "log_bytes"]),
                    "log_files": g(&["raft", "log_files"]),
                    "map_used_pct": g(&["raft", "map_used_pct"]),
                },
                "disk": {
                    "read_bytes_per_sec": g(&["disk", "read_bytes_per_sec"]),
                    "written_bytes_per_sec": g(&["disk", "written_bytes_per_sec"]),
                    "used_bytes": g(&["disk", "used_bytes"]),
                    "total_bytes": g(&["disk", "total_bytes"]),
                },
                "network": {
                    "received_bytes_per_sec": g(&["network", "received_bytes_per_sec"]),
                    "sent_bytes_per_sec": g(&["network", "sent_bytes_per_sec"]),
                },
                "raft_traffic": raft_traffic_stats(s),
                "work": {
                    "commits_per_sec": g(&["work", "commits_per_sec"]),
                    "commands_per_sec": g(&["work", "commands_per_sec"]),
                    "transactions_per_sec": g(&["work", "transactions_per_sec"]),
                },
                "connections": crate::metrics::LISTENER_NAMES
                    .iter()
                    .map(|name| (name.to_string(), g(&["connections", name])))
                    .collect::<Map<String, Value>>(),
            })
        }

        /// The node's total over the Raft RPC port and each channel.
        fn raft_traffic_stats(s: &[GaugeSample]) -> Value {
            use crate::rsm::replicator::raft::traffic::Channel;
            let pair = |base: &[&str]| {
                let at = |leaf: &str| {
                    let mut path = base.to_vec();
                    path.push(leaf);
                    leaf_stats(s, &path)
                };
                json!({
                    "sent_bytes_per_sec": at("sent_bytes_per_sec"),
                    "received_bytes_per_sec": at("received_bytes_per_sec"),
                })
            };
            let mut out = match pair(&["raft_traffic"]) {
                Value::Object(o) => o,
                _ => Map::new(),
            };
            for ch in Channel::ALL {
                out.insert(ch.as_str().into(), pair(&["raft_traffic", ch.as_str()]));
            }
            Value::Object(out)
        }

        fn leaf_stats(samples: &[GaugeSample], path: &[&str]) -> Value {
            let mut weighted: Option<f64> = None;
            let mut weight: i64 = 0;
            let mut min: Option<(f64, Value)> = None;
            let mut max: Option<(f64, Value)> = None;
            for s in samples {
                weight += s.sample_count;
                let leaf = at(&s.metrics, path);
                if let Some((avg, _)) = numeric(leaf.and_then(|l| l.get("avg"))) {
                    *weighted.get_or_insert(0.0) += avg * s.sample_count as f64;
                }
                if let Some((v, raw)) = numeric(leaf.and_then(|l| l.get("min"))) {
                    if min.as_ref().is_none_or(|(m, _)| v < *m) {
                        min = Some((v, raw));
                    }
                }
                if let Some((v, raw)) = numeric(leaf.and_then(|l| l.get("max"))) {
                    if max.as_ref().is_none_or(|(m, _)| v > *m) {
                        max = Some((v, raw));
                    }
                }
            }
            let avg = match weighted {
                Some(sum) if weight != 0 => float(sum / weight as f64),
                _ => Value::Null,
            };
            json!({
                "avg": avg,
                "min": min.map_or(Value::Null, |(_, raw)| raw),
                "max": max.map_or(Value::Null, |(_, raw)| raw),
                "last": latest_leaf_last(samples, path),
            })
        }

        fn latest_leaf_last(samples: &[GaugeSample], path: &[&str]) -> Value {
            samples
                .last()
                .and_then(|s| numeric(at(&s.metrics, path).and_then(|l| l.get("last"))))
                .map_or(Value::Null, |(_, raw)| raw)
        }

        fn bool_or(samples: &[GaugeSample], path: &[&str]) -> Value {
            let mut out: Option<bool> = None;
            for s in samples {
                if let Some(b) = boolean(at(&s.metrics, path)) {
                    out = Some(out.unwrap_or(false) || b);
                }
            }
            out.map_or(Value::Null, Value::Bool)
        }

        fn latest_present(samples: &[GaugeSample], path: &[&str]) -> Value {
            samples
                .iter()
                .rev()
                .find_map(|s| at(&s.metrics, path))
                .cloned()
                .unwrap_or(Value::Null)
        }
    }

    #[test]
    fn a_point_is_what_all_its_rows_at_once_say() {
        use all_rows_at_once::{gauge_metrics, GaugeSample};
        let mut seed = 0x9E37_79B9_7F4A_7C15u64;
        let mut below = move |n: u64| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            (seed.wrapping_mul(0x2545_F491_4F6C_DD1D) >> 8) % n
        };
        // Numbers of every kind a row may hold, and what is no number.
        let number = |below: &mut dyn FnMut(u64) -> u64| match below(12) {
            0 => Value::Null,
            1 => json!(below(9)),
            2 => json!(-(below(1_000) as i64)),
            3 => json!((below(1_000) as f64 / 3.0).to_string()),
            4 => json!("no number"),
            5 => json!(true),
            _ => json!(below(1_000_000_000) as f64 / 7.0),
        };
        let bucket = t("2026-12-28T12:00:00Z");
        for _ in 0..300 {
            let rows: Vec<SystemRow> = (0..1 + below(6))
                .map(|m| {
                    let mut metrics = Map::new();
                    for (path, _) in gauges() {
                        let v = match below(10) {
                            0 => continue,
                            1 => number(&mut below),
                            _ => {
                                let mut leaf = Map::new();
                                for key in ["avg", "min", "max", "last"] {
                                    if below(8) > 0 {
                                        leaf.insert(key.into(), number(&mut below));
                                    }
                                }
                                Value::Object(leaf)
                            }
                        };
                        put_at(&mut metrics, path, v);
                    }
                    if below(20) == 0 {
                        metrics.insert("shared_state".into(), Value::Null);
                    }
                    let mut row = sys("n1", bucket + m as i64, below(61) as i32, json!({}));
                    row.metrics_json = match below(15) {
                        0 => "{not json".into(),
                        _ => Value::Object(metrics).to_string(),
                    };
                    row
                })
                .collect();
            let mut acc = PointAcc::new();
            rows.iter().for_each(|r| acc.add(r));
            let samples: Vec<GaugeSample> = rows.iter().map(GaugeSample::of).collect();
            let want = json!({
                "timestamp": ts_ms(bucket),
                "sampleCount": rows.iter().map(|r| i64::from(r.sample_count)).sum::<i64>(),
                "metrics": gauge_metrics(&samples),
            });
            // As text: a last digit counts too.
            assert_eq!(acc.json(bucket).to_string(), want.to_string());
        }
    }
}
