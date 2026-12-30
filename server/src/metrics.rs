use std::collections::HashMap;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

pub struct OpMetrics {
    pub name: &'static str,
    pub requests: AtomicU64,
    pub messages: AtomicU64,
    pub empty: AtomicU64,
    pub batches_fired: AtomicU64,
    pub items_fired: AtomicU64,
    pub completions_ok: AtomicU64,
    pub completions_err: AtomicU64,
    rtt: Mutex<Vec<f64>>, // bounded ring of recent RTT ms
    rtt_head: AtomicU64,
}

const RTT_CAP: usize = 1024;

impl OpMetrics {
    pub fn new(name: &'static str) -> OpMetrics {
        OpMetrics {
            name,
            requests: AtomicU64::new(0),
            messages: AtomicU64::new(0),
            empty: AtomicU64::new(0),
            batches_fired: AtomicU64::new(0),
            items_fired: AtomicU64::new(0),
            completions_ok: AtomicU64::new(0),
            completions_err: AtomicU64::new(0),
            rtt: Mutex::new(vec![0.0; RTT_CAP]),
            rtt_head: AtomicU64::new(0),
        }
    }

    pub fn record_request(&self, msgs: usize) {
        self.requests.fetch_add(1, Ordering::Relaxed);
        if msgs > 0 {
            self.messages.fetch_add(msgs as u64, Ordering::Relaxed);
        } else {
            self.empty.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub fn record_batch(&self, items: usize, ok: bool, rtt: Duration) {
        self.batches_fired.fetch_add(1, Ordering::Relaxed);
        self.items_fired.fetch_add(items as u64, Ordering::Relaxed);
        if ok {
            self.completions_ok.fetch_add(1, Ordering::Relaxed);
        } else {
            self.completions_err.fetch_add(1, Ordering::Relaxed);
        }
        let ms = rtt.as_secs_f64() * 1000.0;
        let h = (self.rtt_head.fetch_add(1, Ordering::Relaxed) as usize) % RTT_CAP;
        if let Ok(mut r) = self.rtt.lock() {
            r[h] = ms;
        }
    }

    pub fn rtt_percentile(&self, p: f64) -> f64 {
        let mut v = { self.rtt.lock().unwrap().clone() };
        v.retain(|&x| x > 0.0);
        if v.is_empty() {
            return 0.0;
        }
        v.sort_by(|a, b| a.partial_cmp(b).unwrap());
        let idx = ((p / 100.0) * (v.len() - 1) as f64) as usize;
        v[idx.min(v.len() - 1)]
    }
}

pub struct Metrics {
    pub push: std::sync::Arc<OpMetrics>,
    pub pop: std::sync::Arc<OpMetrics>,
    pub ack: std::sync::Arc<OpMetrics>,
    /// Transaction requests (execute_transaction). Kept alongside push/pop/ack so
    /// the worker-metrics collector (syscollect.rs) can flush a per-minute count.
    pub transactions: AtomicU64,
    /// Every transaction request by how it ended ([`TxnOutcome`], indexed by
    /// it), for `queen_process_transactions_total`. `transactions` above is
    /// the dashboard's count of committed ones and is bumped where their
    /// pushes are attributed; this one is bumped where the answer leaves.
    pub txn_outcomes: [AtomicU64; 4],
    /// Successful / failed ack items, accumulated across all ack calls. ack.requests
    /// counts ACK API calls; these count individual acknowledged items by outcome so
    /// the collector can populate worker_metrics.ack_{success,failed}_count.
    pub ack_success: AtomicU64,
    pub ack_failed: AtomicU64,
    /// DLQ transitions observed on the ack path (worker_metrics parity).
    pub dlq_moved: AtomicU64,
    /// PLAN_CONFLATION §6.2 — log positions a conflating delivery SKIPPED
    /// (the ack's `conflated`), and declaration conflicts (a pop
    /// asking for a policy the group does not have, §3.3). Both ride the existing
    /// `rates` line as windowed deltas (§6.1); neither is per-message-logged.
    pub conflated: AtomicU64,
    pub conflation_conflicts: AtomicU64,
    /// EPHEMERAL_QUEUES.md §6 — the RAM-class series, same shape and the same
    /// reasoning as the conflation pair above: plain `AtomicU64` on this struct,
    /// fed from `src/ephemeral.rs`, never a per-message log line.
    ///
    /// The three DROP counters are not one counter with a label, because the
    /// three causes need different reactions and a single number hides which
    /// one is happening: `bounds` says the queue is too small (or its producer
    /// too fast), `ttl` says the consumer is too slow for the age limit, and
    /// `retry` says handlers are failing. On this class a drop is legal (§1.2),
    /// which is exactly why it has to be VISIBLE — nothing else in the system
    /// will complain about it.
    pub eph_pushed: AtomicU64,
    pub eph_popped: AtomicU64,
    pub eph_acked: AtomicU64,
    pub eph_dropped_bounds: AtomicU64,
    pub eph_dropped_ttl: AtomicU64,
    pub eph_dropped_retry: AtomicU64,
    /// EPHEMERAL_QUEUES.md §3.6/§6 — requests this broker relayed to the
    /// rendezvous OWNER of a (queue, partition) instead of serving locally.
    ///
    /// The number §7.6 is about: it is one extra intra-cell hop per request, and
    /// a forwarded fraction that sits near 1.0 on a multi-broker cell is the
    /// evidence that would justify the replicated local reads deferred in §9. It
    /// is a REQUEST counter, not a message one, because the hop is paid per
    /// request whatever the batch carries.
    pub eph_forwarded: AtomicU64,
    /// EPHEMERAL_QUEUES.md §3.7/§6 — rings dropped because their (queue,
    /// partition) stopped hashing to this broker.
    ///
    /// RINGS and not messages: what an operator needs to see is how much
    /// ownership CHURN a cell is living through, and one wipe is one ownership
    /// move whether the ring held zero messages or ten thousand. Non-zero on a
    /// stable cell means membership is flapping, which on this class costs
    /// content (§1.2) — legal, and exactly the kind of legal loss that has to be
    /// visible or nothing in the system will ever mention it.
    pub eph_wipes: AtomicU64,
    /// Gauges, not counters: bytes held by the cell's ephemeral rings, and how
    /// many ephemeral queues exist (declared + live implicit). `AtomicI64`
    /// because a gauge goes down.
    pub eph_bytes: AtomicI64,
    pub eph_queues: AtomicI64,
    /// Failures observed on the DATA paths (push/pop/ack/transaction).
    /// Bump it ONLY through `record_db_error(s)` — the gauge is charted as
    /// "DB errors", so a path that fails without counting reads as healthy.
    pub db_errors: AtomicU64,
    /// Pop path split (Phase 2): a woken long-poll that drains a partition hint
    /// issues a targeted single-partition pop (`pop_targeted`) instead of the
    /// wildcard candidate scan (`pop_wildcard`). `pop_targeted / (pop_targeted +
    /// pop_wildcard)` is the fraction of scans the hint mailbox replaced.
    pub pop_targeted: AtomicU64,
    pub pop_wildcard: AtomicU64,
    /// TASK M (minimum pop wait): how many pops held an UNDER-FULL batch back to
    /// let it fatten, and the total microseconds they spent doing so. The ratio
    /// is the average window actually paid; `pop_fill_wait / pop_requests` is how
    /// often the lever engaged at all. Both stay 0 on every queue with
    /// `minPopWaitTime = 0`, which is the default.
    pub pop_fill_wait: AtomicU64,
    pub pop_fill_wait_us: AtomicU64,
    /// RUSTFIX item 24: per-queue throughput, flushed into the dashboard's queue rows.
    pub per_queue: PerQueue,
    /// Parked long-poll gauge (dashboard Parked row / queue_parked_replica).
    pub parked: Parked,
    /// Scheduler ("event loop") lag probe accumulators: a 100 ms ticker measures
    /// sleep overshoot — the tokio analogue of Node's event-loop lag that the
    /// dashboard's "Event loop" row reads from worker_metrics.avg/max_event_loop_lag_ms.
    /// sum/count are cumulative (collector diffs); max is swap(0)-drained per flush.
    pub evl_sum_us: AtomicU64,
    pub evl_count: AtomicU64,
    pub evl_max_us: AtomicU64,
    /// KV / timers / sweeper series (PLAN_KV_TIMERS.md §14). Always constructed —
    /// the struct is a few hundred bytes of atomics — but INERT and, crucially,
    /// UNEXPOSED until `enable_kv_timers` says a flag is on, so a broker that never
    /// uses the feature emits a byte-identical `/metrics/prometheus`.
    pub kvt: KvTimers,
    start: Instant,
}

/// A point-in-time read of the cumulative counters, taken by the collector each
/// minute; the collector diffs successive snapshots to derive per-minute deltas.
#[derive(Clone, Copy, Default)]
pub struct Counters {
    pub push_requests: u64,
    pub push_messages: u64,
    pub pop_requests: u64,
    pub pop_messages: u64,
    pub ack_requests: u64,
    pub ack_messages: u64,
    pub ack_success: u64,
    pub ack_failed: u64,
    pub transactions: u64,
    pub dlq_moved: u64,
    pub db_errors: u64,
    /// PLAN_CONFLATION §6.1 — windowed-rate inputs for `conflated_s` /
    /// `cfl_conflict_s` on the `rates` line.
    pub conflated: u64,
    pub conflation_conflicts: u64,
}

/// RUSTFIX item 24: per-queue throughput counters, flushed by the dashboard
/// collector into its queue rows so the per-queue Prometheus families
/// (queen_queue_*_per_minute) and the /analytics/queue-lag|queue-ops views show
/// real data instead of zeros.
///
/// ack_* is attributed via the AppState partition->queue cache (the ack wire is
/// keyed by partitionId only); pop lag is the per-message age at delivery,
/// computed from each segment's createdAt in the pop renderer. Wildcard-discover
/// pops (which span queues) remain unattributed.
#[derive(Default)]
pub struct QueueCounters {
    pub push_requests: AtomicU64,
    pub push_messages: AtomicU64,
    pub pop_count: AtomicU64,
    pub pop_empty: AtomicU64,
    pub transactions: AtomicU64,
    pub ack_requests: AtomicU64,
    pub ack_success: AtomicU64,
    pub ack_failed: AtomicU64,
    // Pop lag: cumulative sum of message ages (ms) + message count for a
    // weighted average, and an interval max the collector swap(0)-drains.
    pub lag_sum_ms: AtomicU64,
    pub lag_count: AtomicU64,
    pub lag_max_ms: AtomicU64,
    // PLAN_CONFLATION §6.2: positions skipped by conflation on this queue, and
    // declaration conflicts seen on it. NO tenant label on the counters
    // themselves (forbidden, :387-405) — the key already carries the tenant and
    // attribution happens at flush time in syscollect.rs.
    pub conflated_count: AtomicU64,
    pub conflation_conflict_count: AtomicU64,
    // Records the in-process Kafka facade's Fetch answers carried from this
    // queue: a Kafka consumer's reads, which no pop counts. A fetch takes no lease and
    // is acked by nothing, so this is NOT a delivery: two Kafka groups reading
    // one topic read every record twice, and a client that re-reads (a seek, a
    // rebalance) counts again.
    pub fetched: AtomicU64,
}

/// A per-queue snapshot the collector diffs into per-minute deltas.
/// (`lag_max_ms` is NOT here — a max isn't diffable; the collector drains it
/// separately via take_lag_max.)
#[derive(Clone, Copy, Default)]
pub struct QueueSnap {
    pub push_requests: u64,
    pub push_messages: u64,
    pub pop_count: u64,
    pub pop_empty: u64,
    pub transactions: u64,
    pub ack_requests: u64,
    pub ack_success: u64,
    pub ack_failed: u64,
    pub lag_sum_ms: u64,
    pub lag_count: u64,
    /// PLAN_CONFLATION §6.1: the per-queue top-N `rates` line reports this as a
    /// windowed rate for a conflating queue (0 everywhere else).
    pub conflated: u64,
    /// Records served to the in-process Kafka facade's fetches
    /// ([`PerQueue::add_fetched`]).
    pub fetched: u64,
}

#[derive(Default)]
pub struct PerQueue {
    map: RwLock<HashMap<String, Arc<QueueCounters>>>,
}

impl PerQueue {
    /// Fast path: a read lock + Arc clone for an already-seen key; the write lock
    /// is taken only the first time a key is observed (bounded by #(tenant,queue)).
    /// Track B (§5): the map is keyed by `tenant_queue_key(tenant, queue)` so two
    /// tenants sharing a queue NAME accumulate separate counters (else their
    /// per-minute lag/ops rows would merge in-process, before the DB ever sees
    /// them). Flag OFF ⇒ every key is `<default>\x1f<queue>` ⇒ byte-identical.
    /// The counters of `queue` of `tenant`. A filtered group's hidden queue
    /// counts as its source: the API names the source, and a pop or an ack
    /// of the group is one of the source's.
    fn of(&self, tenant: &str, queue: &str) -> Arc<QueueCounters> {
        self.counters(&crate::handlers::tenant_queue_key(
            tenant,
            crate::rsm::route::shown_name(queue),
        ))
    }
    fn counters(&self, key: &str) -> Arc<QueueCounters> {
        if let Some(c) = self.map.read().unwrap().get(key) {
            return c.clone();
        }
        self.map
            .write()
            .unwrap()
            .entry(key.to_string())
            .or_default()
            .clone()
    }
    pub fn add_push(&self, tenant: &str, queue: &str, msgs: u64) {
        let c = self.of(tenant, queue);
        c.push_requests.fetch_add(1, Ordering::Relaxed);
        c.push_messages.fetch_add(msgs, Ordering::Relaxed);
    }
    pub fn add_pop(&self, tenant: &str, queue: &str, msgs: u64) {
        self.of(tenant, queue)
            .pop_count
            .fetch_add(msgs, Ordering::Relaxed);
    }
    /// Records one Kafka Fetch answer of the in-process facade carried from
    /// `queue`, told by the facade once its answer is built
    /// (`LocalDispatch::note_fetched` in kafka_inproc.rs): one call per queue
    /// per Fetch, never per record. Not the broker's read — the facade asks for
    /// more than its answer may hold and reads what it trimmed again on the
    /// next poll. Nothing else feeds it: the HTTP `/api/v1/fetch` route is what
    /// supervisors and watchers probe, and the S3 sink reads its own copy of
    /// the log; counting either would bury the consumers' reads under
    /// housekeeping.
    pub fn add_fetched(&self, tenant: &str, queue: &str, n: u64) {
        if n == 0 {
            return;
        }
        self.of(tenant, queue)
            .fetched
            .fetch_add(n, Ordering::Relaxed);
    }
    pub fn add_pop_empty(&self, tenant: &str, queue: &str) {
        self.of(tenant, queue)
            .pop_empty
            .fetch_add(1, Ordering::Relaxed);
    }
    pub fn add_transaction(&self, tenant: &str, queue: &str) {
        self.of(tenant, queue)
            .transactions
            .fetch_add(1, Ordering::Relaxed);
    }
    /// Ack outcome counts for one ack call touching `queue` (ok/failed item counts).
    pub fn add_ack(&self, tenant: &str, queue: &str, ok: u64, failed: u64) {
        let c = self.of(tenant, queue);
        c.ack_requests.fetch_add(1, Ordering::Relaxed);
        c.ack_success.fetch_add(ok, Ordering::Relaxed);
        c.ack_failed.fetch_add(failed, Ordering::Relaxed);
    }
    /// Messages a transaction or a stream cycle stored in `queue`: a push's
    /// messages, without a push request.
    pub fn add_pushed(&self, tenant: &str, queue: &str, msgs: u64) {
        if msgs == 0 {
            return;
        }
        self.of(tenant, queue)
            .push_messages
            .fetch_add(msgs, Ordering::Relaxed);
    }
    /// Acks a transaction or a stream cycle settled on `queue`: an ack call's
    /// outcome counts, without an ack request.
    pub fn add_settled(&self, tenant: &str, queue: &str, ok: u64, failed: u64) {
        if ok == 0 && failed == 0 {
            return;
        }
        let c = self.of(tenant, queue);
        c.ack_success.fetch_add(ok, Ordering::Relaxed);
        c.ack_failed.fetch_add(failed, Ordering::Relaxed);
    }
    /// PLAN_CONFLATION §6.2: log positions a conflating ack retired WITHOUT a
    /// handler invocation (the ack's `conflated`). Fed from the ack handler.
    pub fn add_conflated(&self, tenant: &str, queue: &str, n: u64) {
        if n == 0 {
            return;
        }
        self.of(tenant, queue)
            .conflated_count
            .fetch_add(n, Ordering::Relaxed);
    }
    /// PLAN_CONFLATION §3.3: one pop declared a conflation policy that disagrees
    /// with the group's stored one. The stored value wins; this is the loud half.
    pub fn add_conflation_conflict(&self, tenant: &str, queue: &str) {
        self.of(tenant, queue)
            .conflation_conflict_count
            .fetch_add(1, Ordering::Relaxed);
    }
    /// Pop lag observed on one delivery: `sum_ms` across `n` messages + batch max.
    pub fn add_pop_lag(&self, tenant: &str, queue: &str, sum_ms: u64, max_ms: u64, n: u64) {
        if n == 0 {
            return;
        }
        let c = self.of(tenant, queue);
        c.lag_sum_ms.fetch_add(sum_ms, Ordering::Relaxed);
        c.lag_count.fetch_add(n, Ordering::Relaxed);
        c.lag_max_ms.fetch_max(max_ms, Ordering::Relaxed);
    }
    /// Snapshot every queue's cumulative counters (Relaxed loads — the collector
    /// diffs successive snapshots, so it only needs eventual monotone values).
    pub fn snapshot(&self) -> HashMap<String, QueueSnap> {
        self.map
            .read()
            .unwrap()
            .iter()
            .map(|(k, c)| {
                (
                    k.clone(),
                    QueueSnap {
                        push_requests: c.push_requests.load(Ordering::Relaxed),
                        push_messages: c.push_messages.load(Ordering::Relaxed),
                        pop_count: c.pop_count.load(Ordering::Relaxed),
                        pop_empty: c.pop_empty.load(Ordering::Relaxed),
                        transactions: c.transactions.load(Ordering::Relaxed),
                        ack_requests: c.ack_requests.load(Ordering::Relaxed),
                        ack_success: c.ack_success.load(Ordering::Relaxed),
                        ack_failed: c.ack_failed.load(Ordering::Relaxed),
                        lag_sum_ms: c.lag_sum_ms.load(Ordering::Relaxed),
                        lag_count: c.lag_count.load(Ordering::Relaxed),
                        conflated: c.conflated_count.load(Ordering::Relaxed),
                        fetched: c.fetched.load(Ordering::Relaxed),
                    },
                )
            })
            .collect()
    }
    /// Drain each queue's interval-max pop lag (swap to 0 so the next interval
    /// starts fresh). Called once per collector flush.
    pub fn take_lag_max(&self) -> HashMap<String, u64> {
        self.map
            .read()
            .unwrap()
            .iter()
            .filter_map(|(k, c)| {
                let v = c.lag_max_ms.swap(0, Ordering::Relaxed);
                if v > 0 {
                    Some((k.clone(), v))
                } else {
                    None
                }
            })
            .collect()
    }
}

// ---------------------------------------------------------------------------
// Parked long-poll gauge (dashboard "Parked" row + queen_queue_parked_consumers)
// ---------------------------------------------------------------------------
//
// The currently-parked long-poll POPs per queue, sampled at ~1Hz and flushed as
// an average (a gauge: SUM across workers, AVG across buckets). Here:
// each parked pop holds a ParkedGuard for the duration of its wait; a 1 Hz
// sampler (spawn_samplers) accumulates the instantaneous per-queue gauge, and
// syscollect drains sum/samples once per flush to compute the same average.
#[derive(Default)]
pub struct Parked {
    current: RwLock<HashMap<String, Arc<std::sync::atomic::AtomicI64>>>,
    acc: Mutex<HashMap<String, (u64, u32)>>, // queue -> (sum of samples, n samples)
}

pub struct ParkedGuard {
    gauge: Arc<std::sync::atomic::AtomicI64>,
}

impl Drop for ParkedGuard {
    fn drop(&mut self) {
        self.gauge.fetch_sub(1, Ordering::Relaxed);
    }
}

impl Parked {
    /// Mark one pop as parked on `queue` until the returned guard drops.
    /// Track B (§5): keyed by (tenant, queue) so the per-tenant parked gauge and
    /// queue_parked_replica series don't merge two tenants sharing a queue name.
    /// A filtered group's waiting pop parks on its source, as the API names it.
    pub fn enter(&self, tenant: &str, queue: &str) -> ParkedGuard {
        let gauge = self.gauge(&crate::handlers::tenant_queue_key(
            tenant,
            crate::rsm::route::shown_name(queue),
        ));
        gauge.fetch_add(1, Ordering::Relaxed);
        ParkedGuard { gauge }
    }

    // Early-return style is load-bearing: in edition 2021 an `if let/else`
    // scrutinee temporary (the read guard) lives across the else branch, so
    // taking the write lock there self-deadlocks the thread. Returning out of
    // the `if let` drops the read guard before the write() below.
    fn gauge(&self, key: &str) -> Arc<std::sync::atomic::AtomicI64> {
        if let Some(g) = self.current.read().unwrap().get(key) {
            return g.clone();
        }
        self.current
            .write()
            .unwrap()
            .entry(key.to_string())
            .or_default()
            .clone()
    }

    /// One 1 Hz sample: fold every queue's live gauge into the accumulator.
    /// Zero samples are skipped — the flush divides by elapsed seconds, so an
    /// absent queue naturally averages toward 0.
    fn sample(&self) {
        let live: Vec<(String, i64)> = self
            .current
            .read()
            .unwrap()
            .iter()
            .map(|(k, g)| (k.clone(), g.load(Ordering::Relaxed)))
            .collect();
        let mut acc = self.acc.lock().unwrap();
        for (q, v) in live {
            if v > 0 {
                let e = acc.entry(q).or_insert((0, 0));
                e.0 += v as u64;
                e.1 += 1;
            }
        }
    }

    /// Drain the per-queue accumulated (sum, samples) pairs for this interval.
    pub fn drain(&self) -> HashMap<String, (u64, u32)> {
        std::mem::take(&mut *self.acc.lock().unwrap())
    }

    /// Live instantaneous total per QUEUE (for the in-process Prometheus block).
    /// The map is keyed by (tenant, queue) composites; the operator gauge sums
    /// across tenants so the exposition keeps one line per queue name (flag OFF ⇒
    /// a single tenant ⇒ byte-identical, and never a duplicate `{queue=...}` set).
    pub fn live(&self) -> Vec<(String, i64)> {
        let mut agg: HashMap<String, i64> = HashMap::new();
        for (k, g) in self.current.read().unwrap().iter() {
            let v = g.load(Ordering::Relaxed).max(0);
            if v > 0 {
                let (_t, q) = crate::handlers::split_tenant_queue(k);
                *agg.entry(q.to_string()).or_insert(0) += v;
            }
        }
        agg.into_iter().collect()
    }
}

// ---------------------------------------------------------------------------
// KV + timers + sweeper series (PLAN_KV_TIMERS.md §14)
// ---------------------------------------------------------------------------
//
// THE CARDINALITY RULE, which this feature is the first in the product to risk
// for real (§14.1), and which is enforced here by TYPES rather than by review:
//
//   The `tenant` label is allowed ONLY on occupancy gauges — one series per
//   tenant, written by the sweeper, cardinality equal to the number of clusters
//   on the cell and bounded by the control plane. It is FORBIDDEN on per-operation
//   counters, where it would be tenant x op x outcome, i.e. cardinality chosen by
//   the user: the very disease the endpoint we are defending suffers from. The
//   per-tenant view of the hot path lives in the top-N log line and the JSON
//   endpoint, not in Prometheus.
//
// Every label below is a Rust enum with a fixed `as_str`, so no call site can mint
// a new label value; the ONE map keyed by a caller-supplied string is the fire-lag
// gauge, and it is capped and DENIES past the cap (never evicts — under an opaque,
// unvalidated tenant id, eviction is just a slower unbounded map).
//
// The motivated exception: `queen_timers_fire_lag_seconds` DOES carry `tenant`,
// because it is an occupancy gauge and because without it a backlog caused by one
// tenant does not name the culprit (§14.1, §6.2 fairness).
//
// NOT here, on purpose: `queen_kv_rows{tenant}`, `queen_kv_bytes{tenant}`,
// `queen_kv_quota_ratio{tenant,kind}` and `queen_timers_pending{tenant}`. Those
// are occupancy from the SLOW rollup (§14.5), never a count of the rows — a count
// inside the Prometheus endpoint would run the rollup on every scrape.

/// A bounded ring of recent samples giving p50/p99 for free — the accumulation
/// pattern already in the house (`OpMetrics::rtt`), lifted out because §14 needs it
/// for three more families (kv op duration, sweeper cycle, timer fire lag).
pub struct Ring {
    v: Mutex<Vec<f64>>,
    head: AtomicU64,
}

impl Default for Ring {
    fn default() -> Self {
        Ring {
            v: Mutex::new(vec![0.0; RTT_CAP]),
            head: AtomicU64::new(0),
        }
    }
}

impl Ring {
    pub fn record(&self, ms: f64) {
        let h = (self.head.fetch_add(1, Ordering::Relaxed) as usize) % RTT_CAP;
        if let Ok(mut r) = self.v.lock() {
            r[h] = ms;
        }
    }
    pub fn percentile(&self, p: f64) -> f64 {
        let mut v = match self.v.lock() {
            Ok(g) => g.clone(),
            Err(_) => return 0.0,
        };
        v.retain(|&x| x > 0.0);
        if v.is_empty() {
            return 0.0;
        }
        v.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
        let idx = ((p / 100.0) * (v.len() - 1) as f64) as usize;
        v[idx.min(v.len() - 1)]
    }
}

/// The KV code paths (§5: eight names, seven code paths — `putIfAbsent` is an
/// alias that desugars to `put` with `expect:0` when the call is parsed, so it
/// is NOT a label of its own; one code path, one series).
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum KvOp {
    Get,
    GetMany,
    GetPrefix,
    Put,
    Delete,
    Incr,
    Check,
}
const KV_OPS: usize = 7;
impl KvOp {
    pub fn as_str(self) -> &'static str {
        match self {
            KvOp::Get => "get",
            KvOp::GetMany => "getMany",
            KvOp::GetPrefix => "getPrefix",
            KvOp::Put => "put",
            KvOp::Delete => "delete",
            KvOp::Incr => "incr",
            KvOp::Check => "check",
        }
    }
    const ALL: [KvOp; KV_OPS] = [
        KvOp::Get,
        KvOp::GetMany,
        KvOp::GetPrefix,
        KvOp::Put,
        KvOp::Delete,
        KvOp::Incr,
        KvOp::Check,
    ];
}

/// The four operations of `POST /api/v1/locks` (`locks.rs`). A series of their
/// own, not the KV ones underneath: `acquire` is a `put` in the planner and a
/// lock to whoever reads the dashboard, and one series must not mean both.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum LockOp {
    Acquire,
    Renew,
    Release,
    Get,
}
const LOCK_OPS: usize = 4;
impl LockOp {
    pub fn as_str(self) -> &'static str {
        match self {
            LockOp::Acquire => "acquire",
            LockOp::Renew => "renew",
            LockOp::Release => "release",
            LockOp::Get => "get",
        }
    }
    const ALL: [LockOp; LOCK_OPS] = [LockOp::Acquire, LockOp::Renew, LockOp::Release, LockOp::Get];
}

/// `applied|rejected|error`, and the split is load-bearing: a lost precondition is
/// the EXPECTED outcome of every legitimate redelivery (§8.3), so it must be
/// `rejected` — a verdict — and must never be counted as an `error`, or the most
/// frequent outcome of the product's number-one use case reads as a fault.
#[derive(Clone, Copy)]
pub enum KvResult {
    Applied,
    Rejected,
    Error,
}
const KV_RESULTS: usize = 3;
impl KvResult {
    pub fn as_str(self) -> &'static str {
        match self {
            KvResult::Applied => "applied",
            KvResult::Rejected => "rejected",
            KvResult::Error => "error",
        }
    }
    const ALL: [KvResult; KV_RESULTS] = [KvResult::Applied, KvResult::Rejected, KvResult::Error];
}

/// Why a KV READ was turned away before it reached the database. `rate_limited` on a
/// tenant that was previously at zero is the earliest of the six pre-incident
/// signals (§14.3.1): it is not a fault, it is the advance warning of the one NEW
/// failure this feature introduces — a customer who has just put KV reads on their
/// own end users' path.
#[derive(Clone, Copy)]
pub enum KvReject {
    RateLimited,
    Quota,
    Pool,
    Disabled,
}
const KV_REJECTS: usize = 4;
impl KvReject {
    pub fn as_str(self) -> &'static str {
        match self {
            KvReject::RateLimited => "rate_limited",
            KvReject::Quota => "quota",
            KvReject::Pool => "pool",
            KvReject::Disabled => "disabled",
        }
    }
    const ALL: [KvReject; KV_REJECTS] = [
        KvReject::RateLimited,
        KvReject::Quota,
        KvReject::Pool,
        KvReject::Disabled,
    ];
}

/// Outcome of one fired segment. `stale` means another broker re-claimed the rows
/// while we were packing; `duplicate` means the timer's fixed `txn` was already in
/// the log, i.e. it had already been delivered.
#[derive(Clone, Copy)]
pub enum FireResult {
    Fired,
    Duplicate,
    Stale,
}
const FIRE_RESULTS: usize = 3;
impl FireResult {
    pub fn as_str(self) -> &'static str {
        match self {
            FireResult::Fired => "fired",
            FireResult::Duplicate => "duplicate",
            FireResult::Stale => "stale",
        }
    }
    const ALL: [FireResult; FIRE_RESULTS] =
        [FireResult::Fired, FireResult::Duplicate, FireResult::Stale];
}

/// The three failure classes of the single broker-wide classifier (§7.6). `config`
/// is split out of `permanent` because "the destination queue name is malformed" is
/// not the same operational event as "this payload violates a constraint": an
/// operator can repair a `config`, nobody can repair a `permanent`, and only
/// `permanent`/`config` consume the timer's `attempts` budget.
#[derive(Clone, Copy)]
pub enum FireFailure {
    Transient,
    Permanent,
    Config,
}
const FIRE_FAILURES: usize = 3;
impl FireFailure {
    pub fn as_str(self) -> &'static str {
        match self {
            FireFailure::Transient => "transient",
            FireFailure::Permanent => "permanent",
            FireFailure::Config => "config",
        }
    }
    const ALL: [FireFailure; FIRE_FAILURES] = [
        FireFailure::Transient,
        FireFailure::Permanent,
        FireFailure::Config,
    ];
}

/// Why a timer SCHEDULE was refused. Mirrors the status/code table of §9.5, so a
/// spike here maps one-to-one onto what the caller saw.
#[derive(Clone, Copy)]
pub enum ScheduleReject {
    Shape,
    PayloadTooLarge,
    Quota,
    Horizon,
    Gated,
    RateLimited,
    Unavailable,
    Disabled,
}
const SCHEDULE_REJECTS: usize = 8;
impl ScheduleReject {
    pub fn as_str(self) -> &'static str {
        match self {
            ScheduleReject::Shape => "shape",
            ScheduleReject::PayloadTooLarge => "payload_too_large",
            ScheduleReject::Quota => "quota",
            ScheduleReject::Horizon => "horizon",
            ScheduleReject::Gated => "gated",
            ScheduleReject::RateLimited => "rate_limited",
            ScheduleReject::Unavailable => "unavailable",
            ScheduleReject::Disabled => "disabled",
        }
    }
    const ALL: [ScheduleReject; SCHEDULE_REJECTS] = [
        ScheduleReject::Shape,
        ScheduleReject::PayloadTooLarge,
        ScheduleReject::Quota,
        ScheduleReject::Horizon,
        ScheduleReject::Gated,
        ScheduleReject::RateLimited,
        ScheduleReject::Unavailable,
        ScheduleReject::Disabled,
    ];
}

/// The sweeper's three phases, in the priority order it sheds them (§12.1): fire
/// first (never shed automatically), then the usage rollup, then the KV prune. The
/// `phase_skipped` counter is what makes the degradation ladder VISIBLE instead of
/// inferred from a hole in another series.
#[derive(Clone, Copy)]
pub enum SweepPhase {
    Fire,
    KvExpire,
    Usage,
}
const SWEEP_PHASES: usize = 3;
impl SweepPhase {
    pub fn as_str(self) -> &'static str {
        match self {
            SweepPhase::Fire => "fire",
            SweepPhase::KvExpire => "kv_expire",
            SweepPhase::Usage => "usage",
        }
    }
    const ALL: [SweepPhase; SWEEP_PHASES] =
        [SweepPhase::Fire, SweepPhase::KvExpire, SweepPhase::Usage];
}

/// Ceiling on distinct tenants in the fire-lag gauge. Past it the gauge DENIES the
/// new tenant (it keeps serving the ones it has) rather than evicting: the tenant id
/// is opaque and unvalidated (§9.4), so an evicting map is an unbounded map with
/// extra steps, and a scrape whose label set is chosen by a caller is the exact
/// cardinality failure §14.1 forbids. `queen_timers_fire_lag_tenants_dropped` (not a
/// plan series, a self-diagnostic) says when the cap is biting.
const FIRE_LAG_TENANT_CAP: usize = 1024;

/// The kv/timers series. NO EXPOSITION GATE: this block used to be suppressed when
/// the two boot flags were off, so a broker that never turned them on scraped
/// byte-identically to the pre-feature broker. The flags are gone (see the header of
/// `switches.rs`), so the series are ALWAYS emitted — a dashboard or an alert rule
/// may now assume `queen_kv_ops_total` exists on every cell, which is the point.
/// Zeros are the truthful reading for a cell nobody has written a key to.
#[derive(Default)]
pub struct KvTimers {
    // ---- kv ------------------------------------------------------------------
    kv_ops: [[AtomicU64; KV_RESULTS]; KV_OPS],
    kv_dur: [Ring; KV_OPS],
    kv_bytes_in: AtomicU64,
    kv_bytes_out: AtomicU64,
    kv_read_rejected: [AtomicU64; KV_REJECTS],
    kv_singleflight_coalesced: AtomicU64,
    /// Expired-but-not-yet-pruned rows, CAPPED where counted: the reported value
    /// saturates and `kv_expired_not_pruned_capped` says so, because an exact count
    /// is O(backlog) precisely in the failure it exists to detect. This is the one
    /// signal that separates "sweeper behind" from "all well" in a failure mode that
    /// DISGUISES ITSELF AS SUCCESS — reads stay perfectly correct (expiry is a
    /// predicate, not the physical absence of the row) while the table grows (§14.3.4).
    kv_expired_not_pruned: AtomicI64,
    kv_expired_not_pruned_capped: AtomicI64,
    kv_expiry_lag_ms: AtomicI64,
    kv_pool_size: AtomicI64,
    kv_pool_available: AtomicI64,
    kv_pool_waiting: AtomicI64,

    // ---- locks ---------------------------------------------------------------
    /// `rejected` is a verdict here as it is for KV: a lock somebody else
    /// holds, a token that is no longer the row's. A waiter polling a held
    /// lock is the product working, not a fault.
    lock_ops: [[AtomicU64; KV_RESULTS]; LOCK_OPS],
    lock_dur: [Ring; LOCK_OPS],

    // ---- timers --------------------------------------------------------------
    /// Counted at each scrape by the raft groups this node leads
    /// (`Rsm::timers_due`), and CAPPED there for the same reason as above.
    timers_due: AtomicI64,
    timers_due_capped: AtomicI64,
    timers_oldest_late_ms: AtomicI64,
    timers_fired: [AtomicU64; FIRE_RESULTS],
    timers_dlq: AtomicU64,
    timers_fire_failures: [AtomicU64; FIRE_FAILURES],
    timers_poisoned: AtomicU64,
    timers_schedule_rejected: [AtomicU64; SCHEDULE_REJECTS],
    /// tenant -> ring of fire-lag samples (ms). The one string-keyed map here; see
    /// FIRE_LAG_TENANT_CAP.
    fire_lag: RwLock<HashMap<String, Arc<Ring>>>,
    fire_lag_dropped: AtomicU64,

    // ---- sweeper -------------------------------------------------------------
    sweeper_cycle: [Ring; SWEEP_PHASES],
    sweeper_rows: [AtomicU64; SWEEP_PHASES],
    sweeper_skip_locked: AtomicU64,
    sweeper_phase_skipped: [AtomicU64; SWEEP_PHASES],
    sweeper_sleep_ms: AtomicI64,

    /// Last per-tenant occupancy snapshot published by the sweeper's slow rollup
    /// (§7.5). It is the ONLY per-tenant view in this struct besides the fire lag,
    /// and it is legitimate for the same reason: one row per tenant, written by the
    /// sweeper, bounded by the control plane rather than by callers. `queen_kv_rows`,
    /// `queen_kv_bytes`, `queen_kv_quota_ratio` and `queen_timers_pending` are
    /// not exported from here (§14.5) — this copy exists for the `sizes` block and
    /// the top-N log lines, so that an incident has the numbers in the log next to
    /// everything else.
    usage: RwLock<Vec<TenantUsage>>,
}

/// One tenant's row in the slow rollup. `kv_bytes` is an ESTIMATE and is labelled as
/// such wherever it is shown: it is `pg_column_size(k.value)` on the COLUMN (never on
/// a whole-row var, which would either detoast every value in the table every cycle
/// or count an 18-byte external pointer instead of the value and so under-count
/// exactly the large rows the quota exists to bound — §7.5).
#[derive(Clone, Default)]
pub struct TenantUsage {
    pub tenant: String,
    pub kv_rows: i64,
    pub kv_bytes: i64,
    pub timers_pending: i64,
    /// Occupancy over quota, 0.0 when the tenant has no quota row (unlimited).
    /// 0.8 is already late with a soft quota (§14.3.5).
    pub kv_quota_ratio: f64,
    pub timers_quota_ratio: f64,
}

impl KvTimers {
    // ---- recording (hot path: one relaxed add, or one add plus a ring slot) ----

    /// One KV operation with its outcome and its own duration.
    pub fn kv_op(&self, op: KvOp, result: KvResult, ms: f64) {
        self.kv_ops[op as usize][result as usize].fetch_add(1, Ordering::Relaxed);
        self.kv_dur[op as usize].record(ms);
    }
    /// Value bytes in (written) / out (read). The byte is the real resource (§6.1
    /// point 4), so it gets its own counter and is not inferred from op counts.
    pub fn kv_bytes(&self, r#in: u64, out: u64) {
        if r#in > 0 {
            self.kv_bytes_in.fetch_add(r#in, Ordering::Relaxed);
        }
        if out > 0 {
            self.kv_bytes_out.fetch_add(out, Ordering::Relaxed);
        }
    }
    pub fn kv_read_rejected(&self, why: KvReject) {
        self.kv_read_rejected[why as usize].fetch_add(1, Ordering::Relaxed);
    }
    /// One lock operation with its outcome and its share of the call's time.
    pub fn lock_op(&self, op: LockOp, result: KvResult, ms: f64) {
        self.lock_ops[op as usize][result as usize].fetch_add(1, Ordering::Relaxed);
        self.lock_dur[op as usize].record(ms);
    }
    /// A test's (and `/metrics`'s) reading of one lock series.
    pub fn lock_ops_total(&self, op: LockOp, result: KvResult) -> u64 {
        self.lock_ops[op as usize][result as usize].load(Ordering::Relaxed)
    }
    /// Two in-flight `GET`s for the same `(tenant, ns, key)` shared one query. The
    /// ONLY safe amplification mechanism for this store (a cached VALUE is forbidden
    /// outright, §8.5) — and also the tell that a customer has put KV on their web
    /// path, which is why it is a series of its own.
    ///
    /// NO CALLER YET. Single-flight is one of the two §8.4 defences that own live
    /// state (the other is the dedicated KV pool, `set_kv_pool` below); both are
    /// declared-not-implemented in this pass and live on `AppState`, not here. The
    /// counter and the exported series exist already so that turning the defence on
    /// is a change in one module rather than a change in three — and so that the
    /// series name is fixed BEFORE any dashboard is built on it.
    #[allow(dead_code)]
    pub fn kv_singleflight_coalesced(&self, n: u64) {
        if n > 0 {
            self.kv_singleflight_coalesced
                .fetch_add(n, Ordering::Relaxed);
        }
    }
    pub fn set_kv_expiry(&self, unpruned: i64, capped: bool, lag_ms: i64) {
        self.kv_expired_not_pruned
            .store(unpruned, Ordering::Relaxed);
        self.kv_expired_not_pruned_capped
            .store(capped as i64, Ordering::Relaxed);
        self.kv_expiry_lag_ms.store(lag_ms, Ordering::Relaxed);
    }
    /// NO CALLER YET — see `kv_singleflight_coalesced`. The dedicated KV pool of
    /// §8.4 point 1 is the defence that turns a slow database into 503s on the KV
    /// surface instead of into connections stolen from the message path, and it is
    /// the one whose gauges an operator needs FIRST during that incident. The
    /// three series are exported now so the gauge exists the day the pool does.
    #[allow(dead_code)]
    pub fn set_kv_pool(&self, size: i64, available: i64, waiting: i64) {
        self.kv_pool_size.store(size, Ordering::Relaxed);
        self.kv_pool_available.store(available, Ordering::Relaxed);
        self.kv_pool_waiting.store(waiting, Ordering::Relaxed);
    }

    pub fn set_timers_due(&self, due: i64, capped: bool, oldest_late_ms: i64) {
        self.timers_due.store(due, Ordering::Relaxed);
        self.timers_due_capped
            .store(capped as i64, Ordering::Relaxed);
        self.timers_oldest_late_ms
            .store(oldest_late_ms, Ordering::Relaxed);
    }
    pub fn timers_fired(&self, result: FireResult, n: u64) {
        if n > 0 {
            self.timers_fired[result as usize].fetch_add(n, Ordering::Relaxed);
        }
    }
    pub fn timers_dlq(&self, n: u64) {
        if n > 0 {
            self.timers_dlq.fetch_add(n, Ordering::Relaxed);
        }
    }
    pub fn timers_fire_failure(&self, class: FireFailure) {
        self.timers_fire_failures[class as usize].fetch_add(1, Ordering::Relaxed);
    }
    pub fn timers_poisoned(&self, n: u64) {
        if n > 0 {
            self.timers_poisoned.fetch_add(n, Ordering::Relaxed);
        }
    }
    pub fn timers_schedule_rejected(&self, why: ScheduleReject) {
        self.timers_schedule_rejected[why as usize].fetch_add(1, Ordering::Relaxed);
    }
    /// One delivery's lateness (ms between due and fire), attributed to its tenant.
    pub fn fire_lag(&self, tenant: &str, late_ms: f64) {
        if let Some(r) = self.fire_lag.read().unwrap().get(tenant) {
            r.record(late_ms);
            return;
        }
        let mut w = self.fire_lag.write().unwrap();
        if w.len() >= FIRE_LAG_TENANT_CAP && !w.contains_key(tenant) {
            drop(w);
            self.fire_lag_dropped.fetch_add(1, Ordering::Relaxed);
            return;
        }
        w.entry(tenant.to_string()).or_default().record(late_ms);
    }

    pub fn sweeper_cycle(&self, phase: SweepPhase, ms: f64, rows: u64) {
        self.sweeper_cycle[phase as usize].record(ms);
        if rows > 0 {
            self.sweeper_rows[phase as usize].fetch_add(rows, Ordering::Relaxed);
        }
    }
    pub fn sweeper_skip_locked(&self, n: u64) {
        if n > 0 {
            self.sweeper_skip_locked.fetch_add(n, Ordering::Relaxed);
        }
    }
    pub fn sweeper_phase_skipped(&self, phase: SweepPhase) {
        self.sweeper_phase_skipped[phase as usize].fetch_add(1, Ordering::Relaxed);
    }
    pub fn set_sweeper_sleep(&self, ms: i64) {
        self.sweeper_sleep_ms.store(ms, Ordering::Relaxed);
    }

    // ---- reads, for the log blocks (obs.rs) -----------------------------------

    /// Every KV op, whatever the outcome — the numerator of `kv_ops_s`.
    pub fn kv_ops_total(&self) -> u64 {
        let mut n = 0;
        for o in 0..KV_OPS {
            for r in 0..KV_RESULTS {
                n += self.kv_ops[o][r].load(Ordering::Relaxed);
            }
        }
        n
    }
    pub fn kv_rejected_total(&self) -> u64 {
        self.kv_read_rejected
            .iter()
            .map(|c| c.load(Ordering::Relaxed))
            .sum()
    }
    /// Worst p99 across the code paths. One number for the log line; Prometheus keeps
    /// the per-op split.
    pub fn kv_duration_p99(&self) -> f64 {
        self.kv_dur
            .iter()
            .map(|r| r.percentile(99.0))
            .fold(0.0, f64::max)
    }
    pub fn timers_fired_total(&self) -> u64 {
        self.timers_fired
            .iter()
            .map(|c| c.load(Ordering::Relaxed))
            .sum()
    }
    pub fn timers_due(&self) -> i64 {
        self.timers_due.load(Ordering::Relaxed)
    }
    pub fn kv_expired_not_pruned(&self) -> i64 {
        self.kv_expired_not_pruned.load(Ordering::Relaxed)
    }
    pub fn kv_pool(&self) -> (i64, i64) {
        (
            self.kv_pool_size.load(Ordering::Relaxed)
                - self.kv_pool_available.load(Ordering::Relaxed),
            self.kv_pool_size.load(Ordering::Relaxed),
        )
    }
    /// Publish a rollup pass. Last-writer-wins.
    pub fn set_usage(&self, rows: Vec<TenantUsage>) {
        *self.usage.write().unwrap() = rows;
    }
    /// Cell-wide totals for the `sizes` block: (kv rows, kv bytes, timers pending).
    pub fn usage_totals(&self) -> (i64, i64, i64) {
        let u = self.usage.read().unwrap();
        (
            u.iter().map(|t| t.kv_rows).sum(),
            u.iter().map(|t| t.kv_bytes).sum(),
            u.iter().map(|t| t.timers_pending).sum(),
        )
    }
    /// The `n` tenants worth a log line, ranked by the thing that actually causes an
    /// incident: how close they are to a quota first, then raw occupancy.
    pub fn usage_top(&self, n: usize) -> (Vec<TenantUsage>, usize) {
        let mut v: Vec<TenantUsage> = self.usage.read().unwrap().clone();
        let total = v.len();
        v.sort_by(|a, b| {
            let ka = a.kv_quota_ratio.max(a.timers_quota_ratio);
            let kb = b.kv_quota_ratio.max(b.timers_quota_ratio);
            kb.partial_cmp(&ka)
                .unwrap_or(std::cmp::Ordering::Equal)
                .then((b.kv_rows + b.timers_pending).cmp(&(a.kv_rows + a.timers_pending)))
        });
        v.truncate(n);
        (v, total)
    }
    /// Worst p95 fire lag across tenants, in SECONDS — the §14.3.3 signal (warn above
    /// 5 s), collapsed for the log line.
    pub fn fire_lag_p95_seconds(&self) -> f64 {
        self.fire_lag
            .read()
            .unwrap()
            .values()
            .map(|r| r.percentile(95.0))
            .fold(0.0, f64::max)
            / 1000.0
    }
    /// One tenant's p95 fire lag, for the per-tenant log line — the whole reason the
    /// gauge carries `tenant` at all: a backlog that does not name its culprit puts
    /// every tenant on the same alert.
    pub fn fire_lag_p95_seconds_of(&self, tenant: &str) -> f64 {
        self.fire_lag
            .read()
            .unwrap()
            .get(tenant)
            .map(|r| r.percentile(95.0) / 1000.0)
            .unwrap_or(0.0)
    }

    fn render(
        &self,
        s: &mut String,
        ht: &dyn Fn(&mut String, &str, &str, &str),
        g: &dyn Fn(&mut String, &str, &str, String),
    ) {
        ht(
            s,
            "queen_kv_ops_total",
            "KV operations by code path and outcome",
            "counter",
        );
        for op in KvOp::ALL {
            for res in KvResult::ALL {
                g(
                    s,
                    "queen_kv_ops_total",
                    &format!("{{op=\"{}\",result=\"{}\"}}", op.as_str(), res.as_str()),
                    self.kv_ops[op as usize][res as usize]
                        .load(Ordering::Relaxed)
                        .to_string(),
                );
            }
        }
        ht(
            s,
            "queen_kv_op_duration_milliseconds",
            "KV operation latency",
            "gauge",
        );
        for op in KvOp::ALL {
            for (q, p) in [("0.5", 50.0), ("0.99", 99.0)] {
                g(
                    s,
                    "queen_kv_op_duration_milliseconds",
                    &format!("{{op=\"{}\",quantile=\"{}\"}}", op.as_str(), q),
                    format!("{:.3}", self.kv_dur[op as usize].percentile(p)),
                );
            }
        }
        ht(
            s,
            "queen_kv_bytes_total",
            "KV value bytes written / read",
            "counter",
        );
        g(
            s,
            "queen_kv_bytes_total",
            "{dir=\"in\"}",
            self.kv_bytes_in.load(Ordering::Relaxed).to_string(),
        );
        g(
            s,
            "queen_kv_bytes_total",
            "{dir=\"out\"}",
            self.kv_bytes_out.load(Ordering::Relaxed).to_string(),
        );
        ht(
            s,
            "queen_kv_expired_not_pruned",
            "Expired KV rows the sweeper has not pruned yet (capped)",
            "gauge",
        );
        g(
            s,
            "queen_kv_expired_not_pruned",
            "",
            self.kv_expired_not_pruned
                .load(Ordering::Relaxed)
                .to_string(),
        );
        ht(
            s,
            "queen_kv_expired_not_pruned_capped",
            "1 when the unpruned count hit its cap and is a floor",
            "gauge",
        );
        g(
            s,
            "queen_kv_expired_not_pruned_capped",
            "",
            self.kv_expired_not_pruned_capped
                .load(Ordering::Relaxed)
                .to_string(),
        );
        ht(
            s,
            "queen_kv_expiry_lag_seconds",
            "Age of the oldest expired, unpruned KV row",
            "gauge",
        );
        g(
            s,
            "queen_kv_expiry_lag_seconds",
            "",
            format!(
                "{:.3}",
                self.kv_expiry_lag_ms.load(Ordering::Relaxed) as f64 / 1000.0
            ),
        );
        ht(
            s,
            "queen_kv_read_rejected_total",
            "KV reads refused before reaching the database",
            "counter",
        );
        for why in KvReject::ALL {
            g(
                s,
                "queen_kv_read_rejected_total",
                &format!("{{reason=\"{}\"}}", why.as_str()),
                self.kv_read_rejected[why as usize]
                    .load(Ordering::Relaxed)
                    .to_string(),
            );
        }
        ht(s, "queen_kv_pool", "Dedicated KV connection pool", "gauge");
        g(
            s,
            "queen_kv_pool",
            "{state=\"size\"}",
            self.kv_pool_size.load(Ordering::Relaxed).to_string(),
        );
        g(
            s,
            "queen_kv_pool",
            "{state=\"available\"}",
            self.kv_pool_available.load(Ordering::Relaxed).to_string(),
        );
        g(
            s,
            "queen_kv_pool",
            "{state=\"waiting\"}",
            self.kv_pool_waiting.load(Ordering::Relaxed).to_string(),
        );
        ht(
            s,
            "queen_kv_singleflight_coalesced_total",
            "KV reads that shared an in-flight query",
            "counter",
        );
        g(
            s,
            "queen_kv_singleflight_coalesced_total",
            "",
            self.kv_singleflight_coalesced
                .load(Ordering::Relaxed)
                .to_string(),
        );
        ht(
            s,
            "queen_locks_ops_total",
            "Lock operations by kind and outcome (rejected = held by another, or a token that is no longer the row's)",
            "counter",
        );
        for op in LockOp::ALL {
            for res in KvResult::ALL {
                g(
                    s,
                    "queen_locks_ops_total",
                    &format!("{{op=\"{}\",result=\"{}\"}}", op.as_str(), res.as_str()),
                    self.lock_ops[op as usize][res as usize]
                        .load(Ordering::Relaxed)
                        .to_string(),
                );
            }
        }
        ht(
            s,
            "queen_locks_op_duration_milliseconds",
            "Lock operation latency",
            "gauge",
        );
        for op in LockOp::ALL {
            for (q, p) in [("0.5", 50.0), ("0.99", 99.0)] {
                g(
                    s,
                    "queen_locks_op_duration_milliseconds",
                    &format!("{{op=\"{}\",quantile=\"{}\"}}", op.as_str(), q),
                    format!("{:.3}", self.lock_dur[op as usize].percentile(p)),
                );
            }
        }
        ht(
            s,
            "queen_timers_due",
            "Timers past their due time, not fired yet: counted up to 10000, by the raft leader",
            "gauge",
        );
        g(
            s,
            "queen_timers_due",
            "",
            self.timers_due.load(Ordering::Relaxed).to_string(),
        );
        ht(
            s,
            "queen_timers_due_capped",
            "1 when the due count hit its cap and is a floor",
            "gauge",
        );
        g(
            s,
            "queen_timers_due_capped",
            "",
            self.timers_due_capped.load(Ordering::Relaxed).to_string(),
        );
        ht(
            s,
            "queen_timers_oldest_late_seconds",
            "Lateness of the oldest due timer",
            "gauge",
        );
        g(
            s,
            "queen_timers_oldest_late_seconds",
            "",
            format!(
                "{:.3}",
                self.timers_oldest_late_ms.load(Ordering::Relaxed) as f64 / 1000.0
            ),
        );
        // The motivated exception to the cardinality rule (§14.1): an occupancy
        // gauge, and the only series that names which tenant caused a backlog.
        ht(
            s,
            "queen_timers_fire_lag_seconds",
            "Delivery lateness of fired timers, per tenant",
            "gauge",
        );
        for (tenant, ring) in self.fire_lag.read().unwrap().iter() {
            for (q, p) in [("0.5", 50.0), ("0.95", 95.0)] {
                g(
                    s,
                    "queen_timers_fire_lag_seconds",
                    &format!("{{tenant=\"{}\",quantile=\"{}\"}}", escape_label(tenant), q),
                    format!("{:.3}", ring.percentile(p) / 1000.0),
                );
            }
        }
        ht(
            s,
            "queen_timers_fire_lag_tenants_dropped_total",
            "Fire-lag samples dropped because the tenant cap was reached",
            "counter",
        );
        g(
            s,
            "queen_timers_fire_lag_tenants_dropped_total",
            "",
            self.fire_lag_dropped.load(Ordering::Relaxed).to_string(),
        );
        ht(
            s,
            "queen_timers_fired_total",
            "Fired timer segments by outcome",
            "counter",
        );
        for r in FireResult::ALL {
            g(
                s,
                "queen_timers_fired_total",
                &format!("{{result=\"{}\"}}", r.as_str()),
                self.timers_fired[r as usize]
                    .load(Ordering::Relaxed)
                    .to_string(),
            );
        }
        ht(
            s,
            "queen_timers_dlq_total",
            "Timers dead-lettered after exhausting attempts",
            "counter",
        );
        g(
            s,
            "queen_timers_dlq_total",
            "",
            self.timers_dlq.load(Ordering::Relaxed).to_string(),
        );
        ht(
            s,
            "queen_timers_fire_failures_total",
            "Failed fire transactions by SQLSTATE class",
            "counter",
        );
        for c in FireFailure::ALL {
            g(
                s,
                "queen_timers_fire_failures_total",
                &format!("{{class=\"{}\"}}", c.as_str()),
                self.timers_fire_failures[c as usize]
                    .load(Ordering::Relaxed)
                    .to_string(),
            );
        }
        ht(
            s,
            "queen_timers_poisoned_total",
            "Batches replayed one segment per call after a permanent error",
            "counter",
        );
        g(
            s,
            "queen_timers_poisoned_total",
            "",
            self.timers_poisoned.load(Ordering::Relaxed).to_string(),
        );
        ht(
            s,
            "queen_timers_schedule_rejected_total",
            "Timer schedules refused",
            "counter",
        );
        for w in ScheduleReject::ALL {
            g(
                s,
                "queen_timers_schedule_rejected_total",
                &format!("{{reason=\"{}\"}}", w.as_str()),
                self.timers_schedule_rejected[w as usize]
                    .load(Ordering::Relaxed)
                    .to_string(),
            );
        }
        // The sweeper serves both surfaces; the phase labels say which half did the
        // work.
        ht(
            s,
            "queen_sweeper_cycle_milliseconds",
            "Sweeper phase duration",
            "gauge",
        );
        for ph in SweepPhase::ALL {
            for (q, p) in [("0.5", 50.0), ("0.99", 99.0)] {
                g(
                    s,
                    "queen_sweeper_cycle_milliseconds",
                    &format!("{{phase=\"{}\",quantile=\"{}\"}}", ph.as_str(), q),
                    format!("{:.3}", self.sweeper_cycle[ph as usize].percentile(p)),
                );
            }
        }
        ht(
            s,
            "queen_sweeper_rows_total",
            "Rows handled by each sweeper phase",
            "counter",
        );
        for ph in SweepPhase::ALL {
            g(
                s,
                "queen_sweeper_rows_total",
                &format!("{{phase=\"{}\"}}", ph.as_str()),
                self.sweeper_rows[ph as usize]
                    .load(Ordering::Relaxed)
                    .to_string(),
            );
        }
        ht(
            s,
            "queen_sweeper_skip_locked_total",
            "Rows another broker was already holding",
            "counter",
        );
        g(
            s,
            "queen_sweeper_skip_locked_total",
            "",
            self.sweeper_skip_locked.load(Ordering::Relaxed).to_string(),
        );
        ht(
            s,
            "queen_sweeper_phase_skipped_total",
            "Phases shed under pressure (the degradation ladder, made visible)",
            "counter",
        );
        for ph in SweepPhase::ALL {
            g(
                s,
                "queen_sweeper_phase_skipped_total",
                &format!("{{phase=\"{}\"}}", ph.as_str()),
                self.sweeper_phase_skipped[ph as usize]
                    .load(Ordering::Relaxed)
                    .to_string(),
            );
        }
        ht(
            s,
            "queen_sweeper_sleep_milliseconds",
            "Sleep the sweeper chose after the last cycle",
            "gauge",
        );
        g(
            s,
            "queen_sweeper_sleep_milliseconds",
            "",
            self.sweeper_sleep_ms.load(Ordering::Relaxed).to_string(),
        );
    }
}

/// Prometheus label-value escaping. The tenant id is caller-supplied and opaque, so
/// it is escaped rather than trusted — an unescaped quote does not corrupt one line,
/// it corrupts the whole exposition from that point on.
pub(crate) fn escape_label(v: &str) -> String {
    let mut out = String::with_capacity(v.len());
    for c in v.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            _ => out.push(c),
        }
    }
    out
}

impl Metrics {
    /// One failure on a data path. Feeds worker_metrics.db_error_count and the
    /// dashboard "DB errors" series.
    #[inline]
    pub fn record_db_error(&self) {
        self.db_errors.fetch_add(1, Ordering::Relaxed);
    }

    /// `n` failures at once (e.g. every item of a push whose commit
    /// failed). A no-op for n == 0.
    #[inline]
    pub fn record_db_errors(&self, n: u64) {
        if n > 0 {
            self.db_errors.fetch_add(n, Ordering::Relaxed);
        }
    }

    pub fn new() -> Metrics {
        Metrics {
            push: std::sync::Arc::new(OpMetrics::new("push")),
            pop: std::sync::Arc::new(OpMetrics::new("pop")),
            ack: std::sync::Arc::new(OpMetrics::new("ack")),
            transactions: AtomicU64::new(0),
            txn_outcomes: Default::default(),
            ack_success: AtomicU64::new(0),
            ack_failed: AtomicU64::new(0),
            dlq_moved: AtomicU64::new(0),
            conflated: AtomicU64::new(0),
            conflation_conflicts: AtomicU64::new(0),
            eph_pushed: AtomicU64::new(0),
            eph_popped: AtomicU64::new(0),
            eph_acked: AtomicU64::new(0),
            eph_dropped_bounds: AtomicU64::new(0),
            eph_dropped_ttl: AtomicU64::new(0),
            eph_dropped_retry: AtomicU64::new(0),
            eph_forwarded: AtomicU64::new(0),
            eph_wipes: AtomicU64::new(0),
            eph_bytes: AtomicI64::new(0),
            eph_queues: AtomicI64::new(0),
            db_errors: AtomicU64::new(0),
            pop_targeted: AtomicU64::new(0),
            pop_wildcard: AtomicU64::new(0),
            pop_fill_wait: AtomicU64::new(0),
            pop_fill_wait_us: AtomicU64::new(0),
            per_queue: PerQueue::default(),
            parked: Parked::default(),
            evl_sum_us: AtomicU64::new(0),
            evl_count: AtomicU64::new(0),
            evl_max_us: AtomicU64::new(0),
            kvt: KvTimers::default(),
            start: Instant::now(),
        }
    }

    /// Snapshot the cumulative counters (Relaxed loads — the collector only needs
    /// eventual, monotone values to diff, not a consistent cross-counter instant).
    pub fn snapshot(&self) -> Counters {
        Counters {
            push_requests: self.push.requests.load(Ordering::Relaxed),
            push_messages: self.push.messages.load(Ordering::Relaxed),
            pop_requests: self.pop.requests.load(Ordering::Relaxed),
            pop_messages: self.pop.messages.load(Ordering::Relaxed),
            ack_requests: self.ack.requests.load(Ordering::Relaxed),
            ack_messages: self.ack.messages.load(Ordering::Relaxed),
            ack_success: self.ack_success.load(Ordering::Relaxed),
            ack_failed: self.ack_failed.load(Ordering::Relaxed),
            transactions: self.transactions.load(Ordering::Relaxed),
            dlq_moved: self.dlq_moved.load(Ordering::Relaxed),
            db_errors: self.db_errors.load(Ordering::Relaxed),
            conflated: self.conflated.load(Ordering::Relaxed),
            conflation_conflicts: self.conflation_conflicts.load(Ordering::Relaxed),
        }
    }

    /// RUSTFIX item 21: accessors so the JSON /metrics handler can read the private
    /// process state (uptime + RSS).
    pub fn uptime_seconds(&self) -> u64 {
        self.start.elapsed().as_secs()
    }
    pub fn resident_bytes(&self) -> u64 {
        resident_bytes()
    }

    pub fn prometheus(&self) -> String {
        let mut s = String::with_capacity(2048);
        // RUSTFIX item 24: emit `# HELP`/`# TYPE` before every family.
        let ht = |s: &mut String, name: &str, help: &str, typ: &str| {
            s.push_str("# HELP ");
            s.push_str(name);
            s.push(' ');
            s.push_str(help);
            s.push_str("\n# TYPE ");
            s.push_str(name);
            s.push(' ');
            s.push_str(typ);
            s.push('\n');
        };
        let g = |s: &mut String, name: &str, labels: &str, v: String| {
            s.push_str(name);
            s.push_str(labels);
            s.push(' ');
            s.push_str(&v);
            s.push('\n');
        };
        ht(
            &mut s,
            "queen_uptime_seconds",
            "Process uptime in seconds",
            "gauge",
        );
        g(
            &mut s,
            "queen_uptime_seconds",
            "",
            (self.start.elapsed().as_secs()).to_string(),
        );
        ht(
            &mut s,
            "queen_process_resident_memory_bytes",
            "Resident memory of this process",
            "gauge",
        );
        g(
            &mut s,
            "queen_process_resident_memory_bytes",
            "",
            resident_bytes().to_string(),
        );
        // What this node moved (syscollect.rs, rsm/replicator/raft/traffic.rs):
        // counters, so their rate is the System page's bytes per second.
        if let Some((read, written)) = crate::syscollect::disk_io_bytes() {
            ht(
                &mut s,
                "queen_process_disk_bytes_total",
                "Bytes this process read from and wrote to storage (on Linux /proc/self/io; a read the page cache serves is not counted)",
                "counter",
            );
            for (dir, v) in [("read", read), ("written", written)] {
                g(
                    &mut s,
                    "queen_process_disk_bytes_total",
                    &format!("{{direction=\"{dir}\"}}"),
                    v.to_string(),
                );
            }
        }
        if let Some((received, sent)) = crate::syscollect::net_bytes() {
            ht(
                &mut s,
                "queen_network_bytes_total",
                "Bytes received and sent on this node's network interfaces since they came up (in a container its own; loopback, bridges, veth pairs and tunnels left out)",
                "counter",
            );
            for (dir, v) in [("received", received), ("sent", sent)] {
                g(
                    &mut s,
                    "queen_network_bytes_total",
                    &format!("{{direction=\"{dir}\"}}"),
                    v.to_string(),
                );
            }
        }
        {
            use crate::rsm::replicator::raft::traffic::{totals, Channel};
            ht(
                &mut s,
                "queen_raft_traffic_bytes_total",
                "Bytes this node sent and received on the Raft RPC port, by channel (bodies only)",
                "counter",
            );
            for (ch, [sent, received]) in Channel::ALL.into_iter().zip(totals()) {
                for (dir, v) in [("sent", sent), ("received", received)] {
                    g(
                        &mut s,
                        "queen_raft_traffic_bytes_total",
                        &format!("{{channel=\"{}\",direction=\"{dir}\"}}", ch.as_str()),
                        v.to_string(),
                    );
                }
            }
        }
        // RUSTFIX item 24: these are PER-PROCESS counters (reset on restart), so they
        // are named queen_process_* — the queen_cluster_* namespace is reclaimed by
        // the DB-backed lifetime totals in status.rs (which survive restart).
        let process = [
            (
                "queen_process_push_requests_total",
                "Push API requests handled by this process",
                &self.push.requests,
            ),
            (
                "queen_process_pop_requests_total",
                "Pop API requests handled by this process",
                &self.pop.requests,
            ),
            (
                "queen_process_ack_requests_total",
                "Ack API requests handled by this process",
                &self.ack.requests,
            ),
            (
                "queen_process_push_messages_total",
                "Messages pushed by this process",
                &self.push.messages,
            ),
            (
                "queen_process_pop_messages_total",
                "Messages popped by this process",
                &self.pop.messages,
            ),
            (
                "queen_process_ack_messages_total",
                "Messages acked by this process",
                &self.ack.messages,
            ),
        ];
        for (name, help, ctr) in process {
            ht(&mut s, name, help, "counter");
            g(&mut s, name, "", ctr.load(Ordering::Relaxed).to_string());
        }
        // Transactions by how they ended: rate(...{outcome="committed"}) is
        // the committed transactions a second this node answered.
        ht(
            &mut s,
            "queen_process_transactions_total",
            "Transaction requests answered by this process, by outcome",
            "counter",
        );
        for o in TxnOutcome::ALL {
            g(
                &mut s,
                "queen_process_transactions_total",
                &format!("{{outcome=\"{}\"}}", o.label()),
                self.txn_outcomes[o.index()]
                    .load(Ordering::Relaxed)
                    .to_string(),
            );
        }
        // Client connections, per listener that serves on this node.
        let conns = listeners(false);
        if !conns.is_empty() {
            let per_listener =
                |s: &mut String, name: &str, value: fn(&ListenerReading) -> String| {
                    for c in &conns {
                        g(s, name, &format!("{{listener=\"{}\"}}", c.name), value(c));
                    }
                };
            ht(
                &mut s,
                "queen_connections",
                "Connections open now, by listener: broker = PORT (clients in the cluster and the other nodes' relays), proxy = the embedded proxy's own port",
                "gauge",
            );
            per_listener(&mut s, "queen_connections", |c| c.open.to_string());
            ht(
                &mut s,
                "queen_connections_max",
                "Connections the listener serves at once (QUEEN_MAX_CONNECTIONS on PORT, the proxy's cap on its port)",
                "gauge",
            );
            per_listener(&mut s, "queen_connections_max", |c| c.cap.to_string());
            ht(
                &mut s,
                "queen_connections_accepted_total",
                "Connections accepted since the process started, by listener",
                "counter",
            );
            per_listener(&mut s, "queen_connections_accepted_total", |c| {
                c.accepted.to_string()
            });
            ht(
                &mut s,
                "queen_connections_refused_total",
                "Connections closed at accept because the listener's cap was reached",
                "counter",
            );
            per_listener(&mut s, "queen_connections_refused_total", |c| {
                c.refused.to_string()
            });
        }
        // Pop path split (Phase 2): targeted hint-driven pops vs wildcard scans.
        ht(
            &mut s,
            "queen_pop_targeted_total",
            "Hinted targeted single-partition pops issued",
            "counter",
        );
        g(
            &mut s,
            "queen_pop_targeted_total",
            "",
            self.pop_targeted.load(Ordering::Relaxed).to_string(),
        );
        ht(
            &mut s,
            "queen_pop_wildcard_total",
            "Wildcard candidate-scan pops issued",
            "counter",
        );
        g(
            &mut s,
            "queen_pop_wildcard_total",
            "",
            self.pop_wildcard.load(Ordering::Relaxed).to_string(),
        );
        ht(
            &mut s,
            "queen_pop_fill_wait_total",
            "Pops that held an under-full batch back (minPopWaitTime)",
            "counter",
        );
        g(
            &mut s,
            "queen_pop_fill_wait_total",
            "",
            self.pop_fill_wait.load(Ordering::Relaxed).to_string(),
        );
        ht(
            &mut s,
            "queen_pop_fill_wait_microseconds_total",
            "Total time pops spent fattening an under-full batch",
            "counter",
        );
        g(
            &mut s,
            "queen_pop_fill_wait_microseconds_total",
            "",
            self.pop_fill_wait_us.load(Ordering::Relaxed).to_string(),
        );
        // Live parked long-polls per queue (instantaneous; the DB-backed
        // queen_queue_parked_consumers in status.rs is the minute-average).
        ht(
            &mut s,
            "queen_parked_long_polls",
            "Currently parked long-poll pops on this process",
            "gauge",
        );
        for (q, v) in self.parked.live() {
            let mut lbl = String::from("{queue=\"");
            for c in q.chars() {
                match c {
                    '\\' => lbl.push_str("\\\\"),
                    '"' => lbl.push_str("\\\""),
                    '\n' => lbl.push_str("\\n"),
                    _ => lbl.push(c),
                }
            }
            lbl.push_str("\"}");
            g(&mut s, "queen_parked_long_polls", &lbl, v.to_string());
        }
        // Scheduler lag (the worker_metrics event-loop columns carry the
        // per-minute view; this is the live cumulative probe state).
        let evl_n = self.evl_count.load(Ordering::Relaxed);
        let evl_avg_ms = if evl_n > 0 {
            self.evl_sum_us.load(Ordering::Relaxed) as f64 / evl_n as f64 / 1000.0
        } else {
            0.0
        };
        ht(
            &mut s,
            "queen_event_loop_lag_avg_milliseconds",
            "Mean scheduler (event-loop) lag since start",
            "gauge",
        );
        g(
            &mut s,
            "queen_event_loop_lag_avg_milliseconds",
            "",
            format!("{:.3}", evl_avg_ms),
        );
        ht(
            &mut s,
            "queen_batches_fired_total",
            "Fusion batches flushed",
            "counter",
        );
        ht(
            &mut s,
            "queen_batch_items_fired_total",
            "Items flushed across fusion batches",
            "counter",
        );
        ht(
            &mut s,
            "queen_fusion_items_per_batch",
            "Mean items per fusion batch",
            "gauge",
        );
        ht(
            &mut s,
            "queen_batch_rtt_milliseconds",
            "Fusion batch round-trip latency",
            "gauge",
        );
        for op in [&self.push, &self.pop, &self.ack] {
            let lbl = format!("{{op=\"{}\"}}", op.name);
            g(
                &mut s,
                "queen_batches_fired_total",
                &lbl,
                op.batches_fired.load(Ordering::Relaxed).to_string(),
            );
            g(
                &mut s,
                "queen_batch_items_fired_total",
                &lbl,
                op.items_fired.load(Ordering::Relaxed).to_string(),
            );
            let bf = op.batches_fired.load(Ordering::Relaxed);
            let ratio = if bf > 0 {
                op.items_fired.load(Ordering::Relaxed) as f64 / bf as f64
            } else {
                0.0
            };
            g(
                &mut s,
                "queen_fusion_items_per_batch",
                &lbl,
                format!("{:.2}", ratio),
            );
            g(
                &mut s,
                "queen_batch_rtt_milliseconds",
                &format!("{{op=\"{}\",quantile=\"0.5\"}}", op.name),
                format!("{:.3}", op.rtt_percentile(50.0)),
            );
            g(
                &mut s,
                "queen_batch_rtt_milliseconds",
                &format!("{{op=\"{}\",quantile=\"0.99\"}}", op.name),
                format!("{:.3}", op.rtt_percentile(99.0)),
            );
        }
        // PLAN_KV_TIMERS.md §14.2. Appended LAST, and UNCONDITIONALLY: the block used
        // to be suppressed while the two boot flags were off, so that a broker which
        // never enabled them scraped byte-identically to the pre-feature broker. The
        // flags are gone, so the parity that mattered is the other one — every cell
        // running this binary exposes the same series, and an alert rule can be
        // written once for the fleet.
        self.kvt.render(&mut s, &ht, &g);
        // EPHEMERAL_QUEUES.md §6. Appended next to the kv/timers block and on
        // the same terms: unconditionally, so every cell running this binary
        // exposes the same series and an alert rule can be written once for the
        // fleet. NO `tenant` label anywhere here — the per-tenant view of this
        // class is the `sizes` top-N log line (§14.1), because a series keyed by
        // a value the caller chooses is a cardinality the caller chooses.
        ht(
            &mut s,
            "queen_ephemeral_messages_total",
            "Ephemeral messages by verb",
            "counter",
        );
        for (verb, ctr) in [
            ("pushed", &self.eph_pushed),
            ("popped", &self.eph_popped),
            ("acked", &self.eph_acked),
        ] {
            g(
                &mut s,
                "queen_ephemeral_messages_total",
                &format!("{{verb=\"{verb}\"}}"),
                ctr.load(Ordering::Relaxed).to_string(),
            );
        }
        // THREE LABEL VALUES AND NOT THREE FAMILIES, unlike the counters above:
        // the causes are alternatives for the same event, so a dashboard wants
        // them summable, while push/pop/ack are different events. Each still has
        // its own remedy — `bounds` the queue is too small (or its producer too
        // fast), `ttl` the consumer is too slow, `retry` the handlers are
        // failing — which is why the label exists at all. On this class a drop is
        // LEGAL (§1.2), and that is exactly why it has to be visible: nothing
        // else in the system will complain about it.
        ht(
            &mut s,
            "queen_ephemeral_dropped_total",
            "Ephemeral messages dropped, by cause",
            "counter",
        );
        for (cause, ctr) in [
            ("bounds", &self.eph_dropped_bounds),
            ("ttl", &self.eph_dropped_ttl),
            ("retry", &self.eph_dropped_retry),
        ] {
            g(
                &mut s,
                "queen_ephemeral_dropped_total",
                &format!("{{cause=\"{cause}\"}}"),
                ctr.load(Ordering::Relaxed).to_string(),
            );
        }
        // The two gauges. `queen_ephemeral_bytes` against
        // `QUEEN_EPHEMERAL_MAX_BYTES` is the alert that matters: crossing it is a
        // 503 for every tenant on the cell (§1.6 rung 3), and unlike every other
        // occupancy number in this exposition it is EXACT — the broker is the
        // meter, so there is no rollup between the value and the truth.
        // EPHEMERAL_QUEUES.md §3.6/§3.7 — the two multi-broker series. Their own
        // families and not labels on the counters above, because they count
        // different EVENTS (a relayed request, an ownership move) rather than
        // alternative causes of one event, which is the same rule that split
        // push/pop/ack from the three drop causes.
        //
        // On a single-broker cell both stay at 0 for ever and that is the correct
        // reading, not a gap: the rendezvous short-circuits to self (§3.7), so
        // nothing is ever forwarded and nothing ever moves.
        ht(
            &mut s,
            "queen_ephemeral_forwarded_total",
            "Ephemeral requests relayed to the partition's rendezvous owner",
            "counter",
        );
        g(
            &mut s,
            "queen_ephemeral_forwarded_total",
            "",
            self.eph_forwarded.load(Ordering::Relaxed).to_string(),
        );
        ht(
            &mut s,
            "queen_ephemeral_wipes_total",
            "Ephemeral rings dropped because their partition moved owner",
            "counter",
        );
        g(
            &mut s,
            "queen_ephemeral_wipes_total",
            "",
            self.eph_wipes.load(Ordering::Relaxed).to_string(),
        );
        ht(
            &mut s,
            "queen_ephemeral_bytes",
            "Bytes held by this broker's ephemeral rings",
            "gauge",
        );
        g(
            &mut s,
            "queen_ephemeral_bytes",
            "",
            self.eph_bytes.load(Ordering::Relaxed).to_string(),
        );
        ht(
            &mut s,
            "queen_ephemeral_queues",
            "Ephemeral queues on this broker (declared + live implicit)",
            "gauge",
        );
        g(
            &mut s,
            "queen_ephemeral_queues",
            "",
            self.eph_queues.load(Ordering::Relaxed).to_string(),
        );
        render_guard_families(&mut s);
        s
    }
}

/// Long-poll pops parked on this node's consumption engine, as its last
/// recount found them (`rsm/consume/wait.rs`, once a second while leading).
static PARKED_POPS: AtomicU64 = AtomicU64::new(0);

/// Publish the parked long-poll count (`queen_parked_pops`).
pub fn set_parked_pops(n: u64) {
    PARKED_POPS.store(n, Ordering::Relaxed);
}

/// The parked long-poll count last published (the health score's waiting
/// pops, `health_score.rs`).
pub fn parked_pops() -> u64 {
    PARKED_POPS.load(Ordering::Relaxed)
}

/// Pops that asked to wait and were served without waiting, the node that
/// received them at the memory guard's hard level (`handlers/raft.rs`).
static POPS_NOT_PARKED_MEMORY: AtomicU64 = AtomicU64::new(0);

/// Count one pop served without its wait (`queen_pops_not_parked_total`).
pub fn note_pop_not_parked_memory() {
    POPS_NOT_PARKED_MEMORY.fetch_add(1, Ordering::Relaxed);
}

/// What [`note_pop_not_parked_memory`] counted (tests read it).
pub fn pops_not_parked_memory() -> u64 {
    POPS_NOT_PARKED_MEMORY.load(Ordering::Relaxed)
}

/// The memory guard's and the long polls' families (`memguard.rs`,
/// `rsm/consume/wait.rs`): process-wide values, rendered at the end of the
/// exposition.
fn render_guard_families(s: &mut String) {
    let mut fam = |name: &str, help: &str, typ: &str, rows: &[(&str, u64)]| {
        s.push_str("# HELP ");
        s.push_str(name);
        s.push(' ');
        s.push_str(help);
        s.push_str("\n# TYPE ");
        s.push_str(name);
        s.push(' ');
        s.push_str(typ);
        s.push('\n');
        for (labels, v) in rows {
            s.push_str(name);
            s.push_str(labels);
            s.push(' ');
            s.push_str(&v.to_string());
            s.push('\n');
        }
    };
    fam(
        "queen_memguard_level",
        "Memory guard level: 0 ok, 1 soft (heavy reads refused), 2 hard (storage-growing writes refused too)",
        "gauge",
        &[("", u64::from(crate::memguard::level()))],
    );
    fam(
        "queen_memguard_limit_bytes",
        "Memory limit the guard works against (cgroup memory.max or QUEEN_MEMORY_LIMIT_BYTES); 0 = guard off",
        "gauge",
        &[("", crate::memguard::limit_bytes())],
    );
    fam(
        "queen_memguard_rss_anon_bytes",
        "Anonymous resident memory of this process at the guard's last tick",
        "gauge",
        &[("", crate::memguard::rss_bytes())],
    );
    let (pressure, busy) = crate::memguard::refused_totals();
    fam(
        "queen_memguard_refused_total",
        "Requests refused by the memory guard: memory_pressure, or busy (no heavy-read slot)",
        "counter",
        &[
            ("{reason=\"memory_pressure\"}", pressure),
            ("{reason=\"busy\"}", busy),
        ],
    );
    // The memory plan and its budgets (membudget.rs).
    fam(
        "queen_memory_plan_bytes",
        "The memory plan: the limit it divides (cgroup limit, QUEEN_MEMORY_LIMIT_BYTES or the machine's RAM)",
        "gauge",
        &[("", crate::membudget::plan_limit_bytes())],
    );
    fam(
        "queen_memory_plan_fits",
        "1 when what this node still accepts at the memory guard's hard level (answers being sent, connections, Kafka request frames) fits in the memory above that level, 0 when it does not: accepted work can then take the node past its limit (the boot log line \"memory plan\" has the sizes)",
        "gauge",
        &[("", u64::from(crate::membudget::plan_fits()))],
    );
    let budgets: Vec<(String, crate::membudget::BudgetStats)> = crate::membudget::all()
        .iter()
        .map(|b| (b.name().to_string(), b.stats()))
        .collect();
    let labelled =
        |kind: &str, of: &dyn Fn(&crate::membudget::BudgetStats) -> u64| -> Vec<(String, u64)> {
            budgets
                .iter()
                .map(|(name, st)| {
                    let l = if kind.is_empty() {
                        format!("{{budget=\"{name}\"}}")
                    } else {
                        format!("{{budget=\"{name}\",kind=\"{kind}\"}}")
                    };
                    (l, of(st))
                })
                .collect()
        };
    let mut rows = labelled("cap", &|s| s.cap_bytes);
    rows.extend(labelled("room", &|s| s.room_bytes));
    rows.extend(labelled("held", &|s| s.held_bytes));
    let borrowed: Vec<(&str, u64)> = rows.iter().map(|(l, v)| (l.as_str(), *v)).collect();
    fam(
        "queen_memory_budget_bytes",
        "A byte budget shared by everything that holds memory of one kind: its size (cap), what it may hand out now (room: the size, or less while free memory is short, QUEEN_ANSWER_BUDGET_FREE_PCT) and what is held now (answers: pops, fetch, feed, pages being built or sent)",
        "gauge",
        &borrowed,
    );
    let rows = labelled("", &|s| s.waiting);
    let borrowed: Vec<(&str, u64)> = rows.iter().map(|(l, v)| (l.as_str(), *v)).collect();
    fam(
        "queen_memory_budget_waiting",
        "Holders waiting for room in a byte budget",
        "gauge",
        &borrowed,
    );
    let mut rows = labelled("waited", &|s| s.waited_total);
    rows.extend(labelled("refused", &|s| s.refused_total));
    let borrowed: Vec<(&str, u64)> = rows.iter().map(|(l, v)| (l.as_str(), *v)).collect();
    fam(
        "queen_memory_budget_total",
        "Holders that got room in a byte budget after waiting, and holders refused because it stayed full",
        "counter",
        &borrowed,
    );
    // ---- 2.12, leader memory: its families go between this line and the next marker ----
    // The consume engine's light loads (only a leader holds any).
    let es = crate::rsm::consume::engines_stats();
    fam(
        "queen_consume_cold_entries",
        "Partitions with work the consume engine queued by id only, their part not built until a pop reaches them",
        "gauge",
        &[("", es.cold as u64)],
    );
    fam(
        "queen_consume_loads",
        "Consumer group loads (a group's first wildcard pop on a leader) running, and waiting their turn (QUEEN_CONSUME_LOADS_MAX)",
        "gauge",
        &[
            ("{state=\"running\"}", es.loads_running as u64),
            ("{state=\"waiting\"}", es.loads_waiting as u64),
        ],
    );
    fam(
        "queen_consume_loads_refused_total",
        "Group loads stopped short of memory (kind=loads) and the pops they held, refused 429 overloaded (kind=pops)",
        "counter",
        &[
            ("{kind=\"loads\"}", es.loads_refused_total),
            ("{kind=\"pops\"}", es.load_refusals_total),
        ],
    );
    // The leader's dedup front (summed over this process's raft groups).
    if let Some(f) = crate::rsm::dedup::front_stats_all() {
        fam(
            "queen_dedup_front_bytes",
            "Bytes the leader's dedup front holds (kind=used), and its cap QUEEN_RAFT_DEDUP_FRONT_MB (kind=cap)",
            "gauge",
            &[("{kind=\"used\"}", f.bytes), ("{kind=\"cap\"}", f.cap_bytes)],
        );
        fam(
            "queen_dedup_front_partitions",
            "Partitions the dedup front tracks (state=tracked), and of those the ones scanning their whole dedup window for every message (state=fallback)",
            "gauge",
            &[
                ("{state=\"tracked\"}", f.partitions),
                ("{state=\"fallback\"}", f.fallback_partitions),
            ],
        );
        fam(
            "queen_dedup_front_partitions_total",
            "Partitions the dedup front forgot while quiet (kind=forgotten), evicted at its cap (kind=evicted), or sent to whole-window scans by its cap (kind=fallback)",
            "counter",
            &[
                ("{kind=\"forgotten\"}", f.forgotten_quiet),
                ("{kind=\"evicted\"}", f.evicted),
                ("{kind=\"fallback\"}", f.fallback_cap),
            ],
        );
        fam(
            "queen_dedup_front_refused_total",
            "Pushes refused (429) because the dedup front had no room for their message ids: it is at its cap QUEEN_RAFT_DEDUP_FRONT_MB, and room comes back as older messages leave the dedup window",
            "counter",
            &[("", f.refused)],
        );
    }

    // Calls without a valid token (auth/failures.rs).
    let f = crate::auth::failures::counts();
    let rows: Vec<(String, u64)> = crate::auth::failures::REASONS
        .iter()
        .zip(f)
        .map(|(r, n)| (format!("{{reason=\"{r}\"}}"), n))
        .collect();
    let rows: Vec<(&str, u64)> = rows.iter().map(|(l, n)| (l.as_str(), *n)).collect();
    fam(
        "queen_auth_failures_total",
        "Calls whose token did not pass its check (JWT_ENABLED), by reason: missing (no token), expired, invalid (its signature, algorithm, issuer, audience or dates) or role (a valid token whose role does not cover the route). Refused with 401 or 403, or served with JWT_REPORT_ONLY",
        "counter",
        &rows,
    );
    // ---- 2.12, writes and failures: its families go between this line and the next marker ----
    // The write gate (rsm/facade/gate.rs): new data refused by the node that
    // would store it, by cause and by where the command came from.
    let g = crate::rsm::facade::gate::stats();
    fam(
        "queen_write_gate_refused_total",
        "Commands that add data refused by the write gate before anything of them ran: cause memory (the hard level, 429), disk (the disk gate, 507) or quorum (fewer than a quorum of voters can take new data, 507 or 429); origin local (this node's clients and in-process callers) or forwarded (a follower's command, on the leader)",
        "counter",
        &[
            ("{cause=\"memory\",origin=\"local\"}", g.refused[0][0]),
            ("{cause=\"disk\",origin=\"local\"}", g.refused[0][1]),
            ("{cause=\"quorum\",origin=\"local\"}", g.refused[0][2]),
            ("{cause=\"memory\",origin=\"forwarded\"}", g.refused[1][0]),
            ("{cause=\"disk\",origin=\"forwarded\"}", g.refused[1][1]),
            ("{cause=\"quorum\",origin=\"forwarded\"}", g.refused[1][2]),
        ],
    );
    fam(
        "queen_write_gate_quorum",
        "The leader's view of its voters' storage health (QUEEN_RAFT_MEMBER_HEALTH_MS): voters, healthy (able to take new data: disk under QUEEN_RAFT_DISK_CRITICAL_PCT, memory under the hard level; a silent voter counts as able) and verdict (0 ok, 1 refused for disk, 2 refused for memory); all 0 off a leader",
        "gauge",
        &[
            ("{kind=\"voters\"}", g.quorum_voters),
            ("{kind=\"healthy\"}", g.quorum_healthy),
            ("{kind=\"verdict\"}", u64::from(g.quorum_verdict)),
        ],
    );
    fam(
        "queen_write_gate_disk",
        "The disk gate's last measurement: full (1 while new data is refused), used_permille of the data directory's file system, map_permille of the fullest LMDB map",
        "gauge",
        &[
            ("{kind=\"full\"}", u64::from(g.disk_full)),
            ("{kind=\"used_permille\"}", g.disk_permille),
            ("{kind=\"map_permille\"}", g.map_permille),
        ],
    );
    // Room for request bodies other than pushes' (rsm/body_edge.rs).
    let d = crate::rsm::body_edge::drain_budget().stats();
    fam(
        "queen_drain_body_budget",
        "Bodies of acks, renewals, deletes and read asks over QUEEN_BODY_FREE_KB being read and handled at once (QUEEN_DRAIN_BODY_BUDGET_MB): cap_bytes, held_bytes, waiting, refused_total (429 after the 5 s hold)",
        "gauge",
        &[
            ("{kind=\"cap_bytes\"}", d.cap_bytes),
            ("{kind=\"held_bytes\"}", d.held_bytes),
            ("{kind=\"waiting\"}", d.waiting),
            ("{kind=\"refused_total\"}", d.refused_total),
        ],
    );
    fam(
        "queen_http_body_stall_cuts_total",
        "Requests ended 408 and their connection closed because their body received no byte for QUEEN_HTTP_BODY_STALL_MS (off unless that is set)",
        "counter",
        &[("", crate::rsm::body_edge::body_stall_cuts())],
    );
    fam(
        "queen_write_gate_disk_checks_total",
        "Times the disk gate measured the disk (at most every QUEEN_RAFT_DISK_CHECK_MS)",
        "counter",
        &[("", g.disk_checks)],
    );

    // ---- 2.12, reads: its families go between this line and the next marker ----
    {
        use std::sync::atomic::Ordering::Relaxed;
        let c = crate::rsm::facade::pop_stream::counters();
        fam(
            "queen_pop_answers_total",
            "Pop answers by how they went out: one buffer (one_piece), in pieces (streamed), refused 429 for the answers budget with their claims handed back (refused), cut after their head with their claims handed back (cut), autoAck sent without room in the budget (auto_ack_over_budget)",
            "counter",
            &[
                ("{how=\"one_piece\"}", c.one_piece.load(Relaxed)),
                ("{how=\"streamed\"}", c.streamed.load(Relaxed)),
                ("{how=\"refused\"}", c.refused.load(Relaxed)),
                ("{how=\"cut\"}", c.cut.load(Relaxed)),
                ("{how=\"auto_ack_over_budget\"}", c.auto_ack_over.load(Relaxed)),
            ],
        );
        fam(
            "queen_pop_pieces_total",
            "Pieces of streamed pop answers sent (QUEEN_POP_PIECE_BYTES each at most)",
            "counter",
            &[("", c.pieces.load(Relaxed))],
        );
        fam(
            "queen_http_write_stall_cuts_total",
            "Client connections closed because they took none of their answer for QUEEN_HTTP_WRITE_STALL_MS",
            "counter",
            &[("", c.write_stall_cuts.load(Relaxed))],
        );
    }
    // The Kafka facade's fetches and the answers budget (kafka_inproc.rs).
    #[cfg(feature = "kafka")]
    {
        let (waited, empty) = crate::kafka_inproc::fetch_room_counts();
        fam(
            "queen_kafka_fetch_no_room_total",
            "Kafka fetches that waited for room in the answers budget (kind=waited), and those that found none within their own max_wait_ms (100 ms to 30 s) and were answered empty with throttle_time_ms set to that wait (kind=answered_empty)",
            "counter",
            &[
                ("{kind=\"waited\"}", waited),
                ("{kind=\"answered_empty\"}", empty),
            ],
        );
    }

    // ---- end of the 2.12 families ----
    fam(
        "queen_parked_pops",
        "Long-poll pops parked on this node's consumption engine (capped by QUEEN_MAX_PARKED_POPS)",
        "gauge",
        &[("", PARKED_POPS.load(Ordering::Relaxed))],
    );
    fam(
        "queen_pops_not_parked_total",
        "Pops that asked to wait and were served without waiting: memory = the node that received them was at the memory guard's hard level (found nothing: 429 with Retry-After)",
        "counter",
        &[(
            "{reason=\"memory\"}",
            POPS_NOT_PARKED_MEMORY.load(Ordering::Relaxed),
        )],
    );
    // Routing (PLAN_ROUTING.md §11).
    fam(
        "queen_route_links_total",
        "Links this node's planner appended to reading queues and filtered groups",
        "counter",
        &[(
            "",
            crate::rsm::planner::route::ROUTED.load(Ordering::Relaxed),
        )],
    );
    fam(
        "queen_route_unrouted_total",
        "Messages a reader's where took but whose partitionBy field was missing, so not routed",
        "counter",
        &[(
            "{reason=\"partition_field\"}",
            crate::rsm::planner::route::UNROUTED.load(Ordering::Relaxed),
        )],
    );
    fam(
        "queen_link_reads_total",
        "Links read through to their message on this node",
        "counter",
        &[(
            "",
            crate::rsm::route::link::LINK_READS.load(Ordering::Relaxed),
        )],
    );
    fam(
        "queen_link_expired_at_source_total",
        "Links whose message its source no longer keeps, skipped on read",
        "counter",
        &[(
            "",
            crate::rsm::route::link::LINK_EXPIRED.load(Ordering::Relaxed),
        )],
    );
    let ages: Vec<(String, u64)> = crate::rsm::maintenance::holder_floor_ages()
        .into_iter()
        .map(|(q, age)| (queue_label(&q), age))
        .collect();
    let rows: Vec<(&str, u64)> = ages.iter().map(|(l, a)| (l.as_str(), *a)).collect();
    fam(
        "queen_holder_floor_age_seconds",
        "Per source queue, how old the oldest message its reading queues, filtered groups and link targets keep unconsumed is: how far back they hold its completed retention",
        "gauge",
        &rows,
    );
}

/// `{queue="..."}`, the name escaped as the exposition format wants.
fn queue_label(q: &str) -> String {
    let mut lbl = String::from("{queue=\"");
    for c in q.chars() {
        match c {
            '\\' => lbl.push_str("\\\\"),
            '"' => lbl.push_str("\\\""),
            '\n' => lbl.push_str("\\n"),
            _ => lbl.push(c),
        }
    }
    lbl.push_str("\"}");
    lbl
}

/// Spawn the background samplers feeding the dashboard-facing gauges:
///  * a 100 ms scheduler-lag probe (sleep-overshoot => "event loop" lag), and
///  * a 1 Hz parked-long-poll sampler (averaged into the dashboard's queue rows
///    by syscollect).
///
/// Both are tiny (two atomic ops / a map scan per tick).
static GLOBAL: std::sync::OnceLock<Arc<Metrics>> = std::sync::OnceLock::new();

/// Install the process's metrics for code that holds no `AppState`: the
/// handlers hand a request to the facade before any handler counter, so the
/// facade counts its own traffic through this. First wins.
pub fn install_global(m: Arc<Metrics>) {
    let _ = GLOBAL.set(m);
}

/// The installed process metrics (raft mode), if any.
pub fn global() -> Option<&'static Arc<Metrics>> {
    GLOBAL.get()
}

/// The client connections of PORT's listener (`serve_port` in main.rs).
#[cfg(feature = "server")]
pub static BROKER_CONNS: queen_proxy::harden::ListenerConns =
    queen_proxy::harden::ListenerConns::new();

/// The listeners [`listeners`] can name, in its order: the `listener` label
/// on `/metrics` and the keys of the dashboard's `connections` family.
pub const LISTENER_NAMES: [&str; 2] = ["broker", "proxy"];

/// One listener's client connections, read for `/metrics` or the dashboard.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ListenerReading {
    /// The `listener` label: `broker` (PORT) or `proxy` (the embedded
    /// proxy's public port, where clients outside the cluster connect).
    pub name: &'static str,
    pub open: i64,
    /// The most open at once since the dashboard's last minute; `open` when
    /// read without taking it.
    pub peak: i64,
    pub cap: u64,
    pub accepted: u64,
    pub refused: u64,
}

/// Every listener that serves client connections on this node. A listener
/// that does not serve here is left out (its cap is 0), and a build without
/// the HTTP server (the embedded library) has none. `take_peak` starts the
/// next span of [`ListenerReading::peak`]: the dashboard collector's, once a
/// minute; `/metrics` reads without it.
pub fn listeners(take_peak: bool) -> Vec<ListenerReading> {
    #[cfg(feature = "server")]
    {
        let conns = [&BROKER_CONNS, &queen_proxy::harden::EDGE_CONNS];
        LISTENER_NAMES
            .into_iter()
            .zip(conns)
            .filter_map(|(name, c)| {
                let s = c.snapshot();
                (s.cap > 0).then(|| ListenerReading {
                    name,
                    open: s.open,
                    peak: if take_peak { c.take_peak() } else { s.open },
                    cap: s.cap,
                    accepted: s.accepted,
                    refused: s.refused,
                })
            })
            .collect()
    }
    #[cfg(not(feature = "server"))]
    {
        let _ = take_peak;
        Vec::new()
    }
}

/// How a `POST /api/v1/transaction` ended, as its caller saw it: the
/// `outcome` label of `queen_process_transactions_total`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TxnOutcome {
    /// It committed: every push, ack and KV write of it is in the log.
    Committed,
    /// A rollback verdict (HTTP 200, `success:false`): a lost KV
    /// precondition, a refused ack, a duplicate gate.
    RolledBack,
    /// A body the wire refuses (HTTP 4xx) before anything is planned.
    Refused,
    /// No verdict: a standby, a scope denial, an internal error or a timeout.
    Error,
}

impl TxnOutcome {
    pub const ALL: [TxnOutcome; 4] = [
        TxnOutcome::Committed,
        TxnOutcome::RolledBack,
        TxnOutcome::Refused,
        TxnOutcome::Error,
    ];

    pub fn label(self) -> &'static str {
        match self {
            TxnOutcome::Committed => "committed",
            TxnOutcome::RolledBack => "rolled_back",
            TxnOutcome::Refused => "refused",
            TxnOutcome::Error => "error",
        }
    }

    fn index(self) -> usize {
        self as usize
    }
}

/// Count one transaction's outcome on the process metrics, when installed.
pub fn count_transaction(outcome: TxnOutcome) {
    if let Some(m) = global() {
        m.txn_outcomes[outcome.index()].fetch_add(1, Ordering::Relaxed);
    }
}

pub fn spawn_samplers(metrics: Arc<Metrics>) {
    // Scheduler-lag probe. sleep(100ms) resolving late == the runtime (or the
    // host) was too busy to run a ready timer — the same signal Node's
    // monitorEventLoopDelay gives, which the C++ server reported per worker.
    {
        let m = metrics.clone();
        tokio::spawn(async move {
            const TICK: Duration = Duration::from_millis(100);
            loop {
                let t0 = Instant::now();
                tokio::time::sleep(TICK).await;
                let lag = t0.elapsed().saturating_sub(TICK);
                let us = lag.as_micros() as u64;
                m.evl_sum_us.fetch_add(us, Ordering::Relaxed);
                m.evl_count.fetch_add(1, Ordering::Relaxed);
                m.evl_max_us.fetch_max(us, Ordering::Relaxed);
            }
        });
    }
    // Parked 1 Hz sampler.
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_secs(1)).await;
            metrics.parked.sample();
        }
    });
}

fn resident_bytes() -> u64 {
    if let Ok(data) = std::fs::read_to_string("/proc/self/statm") {
        if let Some(field) = data.split_whitespace().nth(1) {
            if let Ok(pages) = field.parse::<u64>() {
                return pages * 4096;
            }
        }
    }
    0
}

#[cfg(test)]
mod work_tests {
    use super::*;

    #[test]
    fn transactions_render_one_line_per_outcome() {
        let m = Metrics::new();
        m.txn_outcomes[TxnOutcome::Committed.index()].store(7, Ordering::Relaxed);
        m.txn_outcomes[TxnOutcome::RolledBack.index()].store(2, Ordering::Relaxed);
        m.txn_outcomes[TxnOutcome::Error.index()].store(1, Ordering::Relaxed);
        let out = m.prometheus();
        assert!(out.contains("# TYPE queen_process_transactions_total counter\n"));
        for line in [
            "queen_process_transactions_total{outcome=\"committed\"} 7\n",
            "queen_process_transactions_total{outcome=\"rolled_back\"} 2\n",
            "queen_process_transactions_total{outcome=\"refused\"} 0\n",
            "queen_process_transactions_total{outcome=\"error\"} 1\n",
        ] {
            assert!(out.contains(line), "missing {line:?} in\n{out}");
        }
    }

    #[cfg(feature = "server")]
    #[test]
    fn connections_render_per_listener_that_serves() {
        BROKER_CONNS.serving(20_000);
        let held = BROKER_CONNS.opened();
        let out = Metrics::new().prometheus();
        for family in [
            "# TYPE queen_connections gauge\n",
            "# TYPE queen_connections_max gauge\n",
            "# TYPE queen_connections_accepted_total counter\n",
            "# TYPE queen_connections_refused_total counter\n",
        ] {
            assert!(out.contains(family), "missing {family:?} in\n{out}");
        }
        assert!(
            out.contains("queen_connections_max{listener=\"broker\"} 20000\n"),
            "{out}"
        );
        let open: i64 = out
            .lines()
            .find_map(|l| l.strip_prefix("queen_connections{listener=\"broker\"} "))
            .expect("the broker's open line")
            .parse()
            .expect("a number");
        assert!(open >= 1, "the connection held open counts: {out}");
        // The proxy's port serves nowhere in this test: no line for it.
        assert!(!out.contains("listener=\"proxy\""), "{out}");
        drop(held);
    }
}

#[cfg(test)]
mod kv_timers_tests {
    use super::*;

    /// Two renders of the same `Metrics` are NOT byte-identical on their own, and the
    /// reason is not kv or timers: `queen_uptime_seconds` and
    /// `queen_process_resident_memory_bytes` are live samples of the process taken at
    /// render time, and the second render happens after the recording calls below have
    /// allocated. On Linux `resident_bytes()` reads /proc/self/statm and the two
    /// renders differ by whatever the allocator did in between; on macOS there is no
    /// /proc, the gauge reads 0 both times, and the difference is invisible. Comparing
    /// them raw is therefore a test that is green on the author's laptop and red in
    /// CI — which is exactly how it was found — for a reason that has nothing to do
    /// with the property it claims to hold. So the two live samples are normalised to
    /// their family name and everything else, every family and label set and value,
    /// still has to match byte for byte.
    fn without_live_process_samples(exposition: &str) -> String {
        const LIVE: [&str; 2] = [
            "queen_uptime_seconds",
            "queen_process_resident_memory_bytes",
        ];
        exposition
            .lines()
            .map(
                |line| match LIVE.iter().find(|n| line.starts_with(&format!("{n} "))) {
                    Some(name) => format!("{name} <live sample>"),
                    None => line.to_string(),
                },
            )
            .collect::<Vec<_>>()
            .join("\n")
    }

    /// THE INVERSE OF THE OLD GATE, and deliberately so. §15 used to demand that a
    /// broker with both boot flags off scrape byte-identically to a pre-feature
    /// broker. The flags are gone, so what has to be proven now is that the families
    /// are THERE on a virgin process: an alert rule or a dashboard panel written once
    /// must apply to every cell in the fleet, and a series that appears only after the
    /// first write is a series that pages nobody the day it matters.
    #[test]
    fn every_family_is_exposed_on_a_virgin_broker() {
        let m = Metrics::new();
        let out = without_live_process_samples(&m.prometheus());
        for probe in [
            "queen_kv_ops_total",
            "queen_kv_bytes_total",
            "queen_kv_expired_not_pruned",
            "queen_kv_read_rejected_total",
            "queen_kv_pool",
            "queen_kv_ops_total{op=\"check\",result=\"applied\"}",
            "queen_locks_ops_total{op=\"acquire\",result=\"rejected\"}",
            "queen_locks_op_duration_milliseconds",
            "queen_timers_due",
            "queen_timers_fired_total",
            "queen_timers_dlq_total",
            "queen_timers_schedule_rejected_total",
            "queen_sweeper_cycle_milliseconds",
            "queen_sweeper_rows_total",
            // EPHEMERAL_QUEUES.md §6 — present on a FRESH broker, i.e. before
            // anything ephemeral has happened. A counter that only appears once
            // it is non-zero cannot be alerted on, because the alert would have
            // to survive the series not existing.
            "queen_ephemeral_messages_total",
            "queen_ephemeral_dropped_total",
            "queen_ephemeral_bytes",
            "queen_ephemeral_queues",
            // Every channel of the Raft RPC port, before a byte has moved.
            "queen_raft_traffic_bytes_total{channel=\"replication\",direction=\"sent\"}",
            "queen_raft_traffic_bytes_total{channel=\"control\",direction=\"received\"}",
        ] {
            assert!(out.contains(probe), "{probe} missing on a fresh broker");
        }
        // Read from the OS: where it reports them.
        if cfg!(any(target_os = "linux", target_os = "macos")) {
            assert!(out.contains("queen_process_disk_bytes_total{direction=\"written\"}"));
        }
        if cfg!(target_os = "linux") {
            assert!(out.contains("queen_network_bytes_total{direction=\"received\"}"));
        }
    }

    /// Recording stays cheap and unconditional, and every recorded number reaches the
    /// exposition. There is no longer any latch between the two, which is the point:
    /// the one that existed could be left unset and silently swallow the lot.
    #[test]
    fn what_is_recorded_is_exposed() {
        let m = Metrics::new();
        m.kvt.kv_op(KvOp::Put, KvResult::Applied, 1.5);
        m.kvt.kv_bytes(128, 256);
        m.kvt.kv_read_rejected(KvReject::RateLimited);
        m.kvt.kv_singleflight_coalesced(3);
        m.kvt.set_kv_expiry(50_000, true, 900_000);
        m.kvt.set_kv_pool(16, 15, 1);
        m.kvt.set_timers_due(2000, true, 12_000);
        m.kvt.timers_fired(FireResult::Fired, 7);
        m.kvt.sweeper_cycle(SweepPhase::Fire, 12.0, 40);
        m.kvt.lock_op(LockOp::Acquire, KvResult::Applied, 2.0);
        m.kvt.lock_op(LockOp::Acquire, KvResult::Rejected, 1.0);
        m.kvt.lock_op(LockOp::Acquire, KvResult::Rejected, 1.0);
        let out = m.prometheus();
        assert!(out.contains("queen_locks_ops_total{op=\"acquire\",result=\"applied\"} 1"));
        assert!(out.contains("queen_locks_ops_total{op=\"acquire\",result=\"rejected\"} 2"));
        assert!(out.contains("queen_locks_ops_total{op=\"release\",result=\"applied\"} 0"));
        assert!(out.contains("queen_kv_ops_total{op=\"put\",result=\"applied\"} 1"));
        assert!(out.contains("queen_kv_bytes_total{dir=\"in\"} 128"));
        assert!(out.contains("queen_kv_singleflight_coalesced_total 3"));
        assert!(out.contains("queen_timers_due 2000"));
        assert!(out.contains("queen_timers_fired_total{result=\"fired\"} 7"));
    }

    /// §14.1: `tenant` is allowed on the fire-lag gauge and NOWHERE else. This is the
    /// one series a caller can add label values to, so it is also the one that has to
    /// be proven bounded and proven escaped.
    #[test]
    fn tenant_appears_only_on_the_fire_lag_gauge() {
        let m = Metrics::new();
        m.kvt.kv_op(KvOp::Get, KvResult::Applied, 0.4);
        m.kvt.timers_fired(FireResult::Fired, 1);
        m.kvt.fire_lag("acme", 1000.0);
        for line in m.prometheus().lines() {
            if line.starts_with('#') || !line.contains("tenant=") {
                continue;
            }
            assert!(
                line.starts_with("queen_timers_fire_lag_seconds{"),
                "tenant label on a series that must not carry it: {line}"
            );
        }
    }

    /// A tenant id is opaque and unvalidated (§9.4), so it is escaped rather than
    /// trusted: one unescaped quote does not corrupt a line, it corrupts every line
    /// after it, and a scrape that fails to parse is a monitoring outage.
    #[test]
    fn tenant_label_is_escaped() {
        let m = Metrics::new();
        m.kvt.fire_lag("ev\"il\\", 10.0);
        let out = m.prometheus();
        assert!(
            out.contains(r#"tenant="ev\"il\\""#),
            "unescaped label: {out}"
        );
    }

    /// The cap DENIES, it does not evict (§9.4 correction 2). Under an attacker-chosen
    /// tenant id, an evicting map is an unbounded map with extra steps: it keeps
    /// allocating, and the series it does keep are whichever arrived last rather than
    /// whichever matter. The drop counter is what makes the cap visible when it bites.
    #[test]
    fn fire_lag_tenant_map_denies_past_the_cap_and_says_so() {
        let m = Metrics::new();
        for i in 0..(FIRE_LAG_TENANT_CAP + 25) {
            m.kvt.fire_lag(&format!("tenant-{i}"), 1.0);
        }
        assert_eq!(m.kvt.fire_lag.read().unwrap().len(), FIRE_LAG_TENANT_CAP);
        assert_eq!(m.kvt.fire_lag_dropped.load(Ordering::Relaxed), 25);
        // The tenants admitted BEFORE the cap keep reporting — denial must not cost
        // the series that were already there.
        assert!(m.kvt.fire_lag_p95_seconds_of("tenant-0") > 0.0);
    }

    /// The rollup snapshot ranks by proximity to a quota first (§14.3.5: 0.8 is
    /// already late with a soft quota), and only then by raw occupancy — the top of
    /// this list is who to call, not who is biggest.
    #[test]
    fn usage_top_ranks_by_quota_pressure_then_size() {
        let m = Metrics::new();
        m.kvt.set_usage(vec![
            TenantUsage {
                tenant: "huge-but-fine".into(),
                kv_rows: 1_000_000,
                kv_quota_ratio: 0.1,
                ..Default::default()
            },
            TenantUsage {
                tenant: "small-but-full".into(),
                kv_rows: 900,
                kv_quota_ratio: 0.95,
                ..Default::default()
            },
            TenantUsage {
                tenant: "timers-full".into(),
                timers_pending: 990,
                timers_quota_ratio: 0.99,
                ..Default::default()
            },
        ]);
        let (top, total) = m.kvt.usage_top(2);
        assert_eq!(total, 3);
        assert_eq!(top[0].tenant, "timers-full");
        assert_eq!(top[1].tenant, "small-but-full");
        let (rows, _bytes, pending) = m.kvt.usage_totals();
        assert_eq!(rows, 1_000_900);
        assert_eq!(pending, 990);
    }
}

#[cfg(test)]
mod per_queue_tests {
    use super::*;

    /// A filtered group's pop parks on its hidden queue; the gauge names the
    /// source, as every other per-queue figure does.
    #[test]
    fn a_filtered_groups_parked_pop_counts_on_its_source() {
        let parked = Parked::default();
        let hidden = crate::rsm::route::hidden_queue("orders", "billing");
        let a = parked.enter("t", &hidden);
        let b = parked.enter("t", "orders");
        assert_eq!(parked.live(), vec![("orders".to_string(), 2)]);
        drop((a, b));
        assert!(parked.live().is_empty());
    }

    /// A Kafka fetch's records land on their own counter of their (tenant,
    /// queue), apart from the pops: a fetch is not a delivery, and the views
    /// that read `pop_messages` as one must not see it there.
    #[test]
    fn fetched_records_are_their_own_counter() {
        let pq = PerQueue::default();
        pq.add_fetched("t", "orders", 500);
        pq.add_fetched("t", "orders", 12);
        pq.add_fetched("t", "idle", 0);
        pq.add_pop("t", "orders", 3);
        let snap = pq.snapshot();
        let orders = snap[&crate::handlers::tenant_queue_key("t", "orders")];
        assert_eq!(orders.fetched, 512);
        assert_eq!(orders.pop_count, 3);
        // An empty fetch is no key: a queue a consumer only polls stays out of
        // the collector's rows.
        assert!(!snap.contains_key(&crate::handlers::tenant_queue_key("t", "idle")));
    }
}

/// The calls without a valid token render with a row for every reason, before
/// any of them happened: an alert on the family sees a zero, not a gap.
#[cfg(test)]
mod auth_failures_family {
    #[test]
    fn every_reason_has_a_row() {
        let mut s = String::new();
        super::render_guard_families(&mut s);
        assert_eq!(
            s.matches("# TYPE queen_auth_failures_total counter\n")
                .count(),
            1
        );
        for reason in ["missing", "expired", "invalid", "role"] {
            let row = format!("\nqueen_auth_failures_total{{reason=\"{reason}\"}} ");
            assert_eq!(s.matches(&row).count(), 1, "{reason}");
        }
    }
}

/// 2.12, writes and failures: the write gate's families render, each with its
/// HELP and TYPE once and every labelled row (`rsm/facade/gate.rs`).
#[cfg(test)]
mod write_gate_families {
    #[test]
    fn the_write_gate_families_render() {
        crate::rsm::facade::gate::note_refused(
            crate::rsm::facade::gate::Origin::Forwarded,
            crate::rsm::facade::gate::Cause::Quorum,
        );
        let mut s = String::new();
        super::render_guard_families(&mut s);
        for (name, typ) in [
            ("queen_write_gate_refused_total", "counter"),
            ("queen_write_gate_disk", "gauge"),
            ("queen_write_gate_disk_checks_total", "counter"),
            ("queen_write_gate_quorum", "gauge"),
        ] {
            assert_eq!(
                s.matches(&format!("# TYPE {name} {typ}\n")).count(),
                1,
                "{name}"
            );
            assert_eq!(s.matches(&format!("# HELP {name} ")).count(), 1, "{name}");
        }
        for cause in ["memory", "disk", "quorum"] {
            for origin in ["local", "forwarded"] {
                assert!(
                    s.contains(&format!(
                        "queen_write_gate_refused_total{{cause=\"{cause}\",origin=\"{origin}\"}} "
                    )),
                    "{cause}/{origin}"
                );
            }
        }
        let quorum_forwarded = s
            .lines()
            .find(|l| {
                l.starts_with(
                    "queen_write_gate_refused_total{cause=\"quorum\",origin=\"forwarded\"} ",
                )
            })
            .and_then(|l| l.rsplit(' ').next())
            .and_then(|v| v.parse::<u64>().ok())
            .expect("a number");
        assert!(quorum_forwarded >= 1);
        for kind in ["full", "used_permille", "map_permille"] {
            assert!(
                s.contains(&format!("queen_write_gate_disk{{kind=\"{kind}\"}} ")),
                "{kind}"
            );
        }
        for kind in ["voters", "healthy", "verdict"] {
            assert!(
                s.contains(&format!("queen_write_gate_quorum{{kind=\"{kind}\"}} ")),
                "{kind}"
            );
        }
        assert!(s.contains("\nqueen_write_gate_disk_checks_total "));
        assert_eq!(
            s.matches("# TYPE queen_drain_body_budget gauge\n").count(),
            1
        );
        for kind in ["cap_bytes", "held_bytes", "waiting", "refused_total"] {
            assert!(
                s.contains(&format!("queen_drain_body_budget{{kind=\"{kind}\"}} ")),
                "{kind}"
            );
        }
    }
}
