//! The pop → process → commit loop, and the idle-flush sweep.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicU8, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde_json::Value;

use queen_protocol::{
    ClaimRequest, ClaimResponse, CycleAck, CycleRequest, CycleResponse, Message, RegisterRequest,
    RegisterResponse, SinkPushItem, StateGetRequest, StateGetResponse, StateOp,
    StatePartitionsRequest, StatePartitionsResponse, SubscriptionMode,
};

use super::engine::{self, Emit, Envelope, SourceRef};
use super::ops::{EmitCtx, GateCtx, Op, Record, Sink};
use super::{Stages, Terminal};
use crate::consumer::Cancel;
use crate::error::{Error, Result};
use crate::http::Opts;
use crate::inner::Inner;
use crate::queue::QueueBuilder;

/// How long a partition stays eligible for the idle-flush sweep after we last
/// saw it. Beyond this it is assumed to belong to another worker, and
/// speculatively flushing it would race that worker's own cycles. Only for a
/// broker without `POST /streams/v1/claim` (before 2.7), and for event-time
/// windows.
const PARTITION_RECENCY: Duration = Duration::from_secs(300);

/// How often a runner asks the broker for the partitions holding the query's
/// state (`POST /streams/v1/state/partitions`): after a restart, a scale-down,
/// or for partitions another runner left, these are the windows nobody
/// tracks.
const SWEEP_EVERY: Duration = Duration::from_secs(30);
/// How old a partition's newest state row must be before a later sweep takes
/// it on: a younger one is some runner's live work, which tracks it already.
/// The first sweep after a start takes every partition: this runner tracks
/// nothing yet.
const SWEEP_UNTOUCHED_MS: i64 = 30_000;
/// How soon to sweep again when the broker did not answer.
const SWEEP_RETRY: Duration = Duration::from_secs(1);
/// Partitions per page of the sweep.
const SWEEP_PAGE: u32 = 1_000;
/// Partitions per claim, which is also the most one flush tick closes: a
/// sweep that finds thousands of quiet partitions (after an outage) works
/// through them a batch per tick instead of all at once.
const CLAIM_BATCH: usize = 100;
/// The lease a claim asks for. A close is one state read and one commit.
const CLAIM_LEASE_S: i32 = 30;
/// How soon to try again a partition that someone else holds.
const CLAIM_RETRY_MS: i64 = 1_000;
/// How long `stop()` waits for a close in flight before cutting it short.
const STOP_FLUSH_WAIT: Duration = Duration::from_secs(10);

/// Whether the broker serves `POST /streams/v1/claim`.
const CLAIMS_UNKNOWN: u8 = 0;
const CLAIMS_YES: u8 = 1;
const CLAIMS_NO: u8 = 2;

/// Whether `e` says that the broker has no such route: a broker before 2.7,
/// without claims. Every broker since 1.0 names that in the 404's code. A 404
/// without it is about the query: the broker has the route, and does not find
/// the query now (its namespace moves to another sub-cluster, say). That one
/// passes. Until 2026-12-23 it turned the claims off for as long as the runner
/// ran, and forgot the windows still open: a partition with no more messages
/// never closed its last one.
fn route_missing(e: &Error) -> bool {
    e.status() == Some(404) && e.code().is_some_and(|c| c.as_str() == "no_such_route")
}

/// A partition with open windows, and when the earliest closes (ms, on the
/// broker's clock: processing time is the messages' `createdAt`).
#[derive(Debug, Clone)]
struct Due {
    partition: String,
    at_ms: i64,
}

/// What a running stream has done so far.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct StreamMetrics {
    pub cycles: u64,
    pub flush_cycles: u64,
    pub messages: u64,
    pub push_items: u64,
    pub state_ops: u64,
    pub late_events: u64,
    pub gate_allowed: u64,
    pub gate_denied: u64,
    pub errors: u64,
}

#[derive(Default)]
struct Counters {
    cycles: AtomicU64,
    flush_cycles: AtomicU64,
    messages: AtomicU64,
    push_items: AtomicU64,
    state_ops: AtomicU64,
    late_events: AtomicU64,
    gate_allowed: AtomicU64,
    gate_denied: AtomicU64,
    errors: AtomicU64,
}

impl Counters {
    fn snapshot(&self) -> StreamMetrics {
        StreamMetrics {
            cycles: self.cycles.load(Ordering::Relaxed),
            flush_cycles: self.flush_cycles.load(Ordering::Relaxed),
            messages: self.messages.load(Ordering::Relaxed),
            push_items: self.push_items.load(Ordering::Relaxed),
            state_ops: self.state_ops.load(Ordering::Relaxed),
            late_events: self.late_events.load(Ordering::Relaxed),
            gate_allowed: self.gate_allowed.load(Ordering::Relaxed),
            gate_denied: self.gate_denied.load(Ordering::Relaxed),
            errors: self.errors.load(Ordering::Relaxed),
        }
    }
}

/// How a stream runs.
#[derive(Debug, Clone)]
pub struct RunOptions {
    /// The durable identity of the query. Two processes sharing it share state
    /// and cursor, which is how a stream scales out.
    pub query_id: String,
    pub batch_size: i32,
    /// Partitions claimed per poll.
    pub max_partitions: i32,
    pub max_wait: Duration,
    pub subscription_mode: Option<SubscriptionMode>,
    pub subscription_from: Option<String>,
    /// Last-value delivery on the stream's source queue: each cycle sees only
    /// the newest message per partition and the rest are retired with it.
    ///
    /// This is [`crate::QueueBuilder::conflation`] on the pop the runner makes,
    /// and it carries the same requirements — a broker >= 1.1.0, and a policy
    /// stored on the group (here `streams.{query_id}` unless
    /// [`RunOptions::consumer_group`] overrides it) that the first registration
    /// fixes for every runner sharing that id.
    ///
    /// Sensible only for a chain whose result depends on the latest value rather
    /// than on the sequence: a dirty-flag recompute, a "current state" join. A
    /// windowed aggregate would be counting a *sample* of its input, because the
    /// messages conflation skips never reach the reducer. Off by default.
    pub conflation: bool,
    /// Wipe existing state when the chain's shape changed. Without it a changed
    /// chain is refused, which is the point.
    pub reset: bool,
    /// Defaults to `streams.{query_id}`.
    pub consumer_group: Option<String>,
    pub cancel: Option<Cancel>,
    /// Write a sink output that is its input message unchanged as a link to
    /// that message, not as a push of its payload. On by default; see
    /// [`RunOptions::link`].
    pub link: bool,
}

impl RunOptions {
    pub fn new(query_id: impl Into<String>) -> Self {
        Self {
            query_id: query_id.into(),
            batch_size: 200,
            max_partitions: 4,
            max_wait: Duration::from_millis(1000),
            subscription_mode: None,
            subscription_from: None,
            conflation: false,
            reset: false,
            consumer_group: None,
            cancel: None,
            link: true,
        }
    }

    pub fn batch_size(mut self, n: i32) -> Self {
        self.batch_size = n.max(1);
        self
    }

    pub fn max_partitions(mut self, n: i32) -> Self {
        self.max_partitions = n.max(1);
        self
    }

    pub fn max_wait(mut self, d: Duration) -> Self {
        self.max_wait = d;
        self
    }

    pub fn reset(mut self, enabled: bool) -> Self {
        self.reset = enabled;
        self
    }

    pub fn consumer_group(mut self, group: impl Into<String>) -> Self {
        self.consumer_group = Some(group.into());
        self
    }

    pub fn cancel(mut self, token: Cancel) -> Self {
        self.cancel = Some(token);
        self
    }

    pub fn subscription_mode(mut self, mode: SubscriptionMode) -> Self {
        self.subscription_mode = Some(mode);
        self
    }

    pub fn subscription_from(mut self, from: impl Into<String>) -> Self {
        self.subscription_from = Some(from.into());
        self
    }

    /// See [`RunOptions::conflation`]. Read that before turning it on: it
    /// changes what the chain is computing over, not just how fast it gets there.
    pub fn conflation(mut self, enabled: bool) -> Self {
        self.conflation = enabled;
        self
    }

    /// Whether the sink links (on by default; broker catalogue version 8):
    /// when the chain before [`Stream::to`](super::Stream::to) is `filter`s
    /// only (a `gate` included, no `map`, `flat_map` or window), each output
    /// is its input message unchanged, and the sink then holds that same
    /// message, id and transaction id included, rather than a copy of its
    /// payload.
    ///
    /// Only an object payload going to its own partition links: a scalar is
    /// pushed wrapped (`{ "value": ... }`), and a link keeps the source's
    /// transaction id, a dedup key per partition, so outputs re-keyed into
    /// another partition are pushed. The payload still travels in the cycle,
    /// which is what a broker older than links stores; one that refuses a
    /// link gets pushes from then on. `false` pushes every output.
    pub fn link(mut self, enabled: bool) -> Self {
        self.link = enabled;
        self
    }
}

pub(crate) struct Runner {
    inner: Arc<Inner>,
    source: QueueBuilder,
    stages: Stages,
    opts: RunOptions,
    consumer_group: String,
    /// The id the broker assigned, distinct from the caller's `query_id`.
    server_query_id: String,
    stopped: AtomicBool,
    counters: Counters,
    /// One lock per partition. The cycle loop and the flush sweep both do
    /// read-state → compute → commit against the same rows; the broker only
    /// serializes the *commits*, so without this a flush could read a window,
    /// have the loop emit and delete it, and then emit it a second time.
    locks: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    recent: Mutex<HashMap<String, (String, Instant)>>,
    watermarks: Mutex<HashMap<String, i64>>,
    /// Processing-time windows still open, by partition: what the idle flush
    /// claims and closes once their time has come.
    due: Mutex<HashMap<String, Due>>,
    /// [`CLAIMS_UNKNOWN`], [`CLAIMS_YES`] or [`CLAIMS_NO`] (an older broker:
    /// the unleased flush of `recent`).
    claims: AtomicU8,
    /// Wakes the flush task early (on stop).
    wake: tokio::sync::Notify,
    /// The broker refused a link (catalogue version 8 not reached): the sink
    /// pushes from then on.
    links_off: AtomicBool,
}

/// A running stream.
pub struct StreamHandle {
    runner: Arc<Runner>,
    loop_task: Option<tokio::task::JoinHandle<()>>,
    flush_task: Option<tokio::task::JoinHandle<()>>,
}

impl std::fmt::Debug for StreamHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StreamHandle")
            .field("query_id", &self.runner.server_query_id)
            .field("metrics", &self.metrics())
            .finish()
    }
}

impl StreamHandle {
    /// Stop and wait for the in-flight cycle and flush to finish. A close
    /// cut short would keep its claim on the partition until the lease ran
    /// out, so it gets 10 seconds to end.
    pub async fn stop(mut self) -> Result<()> {
        self.runner.stopped.store(true, Ordering::SeqCst);
        self.runner.wake.notify_one();
        if let Some(t) = self.loop_task.take() {
            let _ = t.await;
        }
        if let Some(mut t) = self.flush_task.take() {
            if tokio::time::timeout(STOP_FLUSH_WAIT, &mut t).await.is_err() {
                t.abort();
                let _ = t.await;
            }
        }
        Ok(())
    }

    pub fn metrics(&self) -> StreamMetrics {
        self.runner.counters.snapshot()
    }

    /// The broker-assigned query id.
    pub fn query_id(&self) -> &str {
        &self.runner.server_query_id
    }
}

pub(crate) async fn start(
    inner: Arc<Inner>,
    source: QueueBuilder,
    stages: Stages,
    config_hash: String,
    opts: RunOptions,
) -> Result<StreamHandle> {
    let source_queue = source
        .name()
        .ok_or_else(|| Error::Invalid("a stream needs a named source queue".into()))?
        .to_string();
    let sink_queue = match &stages.terminal {
        Some(Terminal::Sink(s)) => Some(s.queue.clone()),
        _ => None,
    };

    let reg = RegisterRequest {
        name: opts.query_id.clone(),
        source_queue,
        sink_queue,
        config_hash,
        reset: opts.reset,
    };

    let registered: RegisterResponse = match inner
        .http
        .post_json("/streams/v1/queries", &reg, &Opts::default())
        .await
    {
        Ok(Some(r)) => r,
        Ok(None) => return Err(Error::Decode("register returned an empty body".into())),
        Err(e) if e.status() == Some(409) => {
            return Err(Error::Invalid(format!(
                "this query is registered with a different operator chain ({e}). Its stored state \
                 was computed by the old shape, so reusing it would silently mix the two. Pass \
                 RunOptions::reset(true) to wipe that state, or run under a new query id."
            )))
        }
        Err(e) => return Err(e),
    };
    if !registered.success {
        return Err(Error::Invalid(format!(
            "stream registration failed: {}",
            registered.error.as_deref().unwrap_or("no reason given")
        )));
    }

    let consumer_group = opts
        .consumer_group
        .clone()
        .unwrap_or_else(|| format!("streams.{}", opts.query_id));

    let idle_flush = stages
        .window
        .as_ref()
        .map(|w| w.idle_flush_ms)
        .filter(|ms| *ms > 0);

    let runner = Arc::new(Runner {
        inner,
        source,
        stages,
        opts,
        consumer_group,
        server_query_id: registered.query_id,
        stopped: AtomicBool::new(false),
        counters: Counters::default(),
        locks: Mutex::new(HashMap::new()),
        recent: Mutex::new(HashMap::new()),
        watermarks: Mutex::new(HashMap::new()),
        due: Mutex::new(HashMap::new()),
        claims: AtomicU8::new(CLAIMS_UNKNOWN),
        wake: tokio::sync::Notify::new(),
        links_off: AtomicBool::new(false),
    });

    let loop_runner = Arc::clone(&runner);
    let loop_task = tokio::spawn(async move { loop_runner.run_loop().await });

    let flush_task = idle_flush.map(|ms| {
        let r = Arc::clone(&runner);
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_millis(ms as u64));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            let mut next_sweep = Instant::now();
            let mut untouched_ms = 0;
            loop {
                tokio::select! {
                    _ = ticker.tick() => {}
                    _ = r.wake.notified() => {}
                }
                if r.is_stopped() {
                    break;
                }
                if !r.leased_closes() || r.claims.load(Ordering::Acquire) == CLAIMS_NO {
                    r.flush_tick().await;
                    continue;
                }
                if Instant::now() >= next_sweep {
                    if r.sweep(untouched_ms).await {
                        next_sweep = Instant::now() + SWEEP_EVERY;
                        untouched_ms = SWEEP_UNTOUCHED_MS;
                    } else {
                        // Not answered: the same partitions are asked for
                        // again soon. Taken as done, the windows a runner
                        // before this one left open closed half a minute late.
                        next_sweep = Instant::now() + SWEEP_RETRY;
                    }
                    r.prune_locks();
                }
                if r.claims.load(Ordering::Acquire) != CLAIMS_NO {
                    r.close_due().await;
                }
            }
        })
    });

    Ok(StreamHandle {
        runner,
        loop_task: Some(loop_task),
        flush_task,
    })
}

struct PartitionGroup {
    partition_id: String,
    partition: String,
    lease_id: String,
    consumer_group: String,
    messages: Vec<Message>,
}

impl Runner {
    fn is_stopped(&self) -> bool {
        if self.stopped.load(Ordering::SeqCst) {
            return true;
        }
        if self.opts.cancel.as_ref().is_some_and(|c| c.is_cancelled()) {
            self.stopped.store(true, Ordering::SeqCst);
            return true;
        }
        false
    }

    async fn run_loop(self: Arc<Self>) {
        while !self.is_stopped() {
            let popped = match self.pop().await {
                Ok(m) => m,
                Err(e) => {
                    self.counters.errors.fetch_add(1, Ordering::Relaxed);
                    tracing::error!(error = %e, "stream pop failed");
                    if e.is_terminal_refusal() {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(500)).await;
                    continue;
                }
            };
            if popped.is_empty() {
                tokio::time::sleep(Duration::from_millis(100)).await;
                continue;
            }

            for group in group_by_partition(popped, &self.consumer_group) {
                if self.is_stopped() {
                    break;
                }
                if !self.leased_closes() || self.claims.load(Ordering::Acquire) != CLAIMS_YES {
                    self.touch(&group.partition_id, &group.partition);
                }
                let n = group.messages.len() as u64;
                match self.cycle(group).await {
                    Ok(()) => {
                        self.counters.cycles.fetch_add(1, Ordering::Relaxed);
                        self.counters.messages.fetch_add(n, Ordering::Relaxed);
                    }
                    Err(e) => {
                        self.counters.errors.fetch_add(1, Ordering::Relaxed);
                        // Nothing committed, so the lease lapses and the broker
                        // redelivers. That is the whole fault model.
                        tracing::error!(error = %e, "stream cycle failed; batch will be redelivered");
                    }
                }
            }
        }
    }

    async fn pop(&self) -> Result<Vec<Message>> {
        pop_builder(&self.source, &self.consumer_group, &self.opts)
            .pop()
            .await
    }

    fn touch(&self, partition_id: &str, partition: &str) {
        if partition_id.is_empty() {
            return;
        }
        let mut recent = self.recent.lock().unwrap();
        recent.insert(
            partition_id.to_string(),
            (partition.to_string(), Instant::now()),
        );
        recent.retain(|_, (_, at)| at.elapsed() < PARTITION_RECENCY);
    }

    fn lock_for(&self, partition_id: &str) -> Arc<tokio::sync::Mutex<()>> {
        let mut locks = self.locks.lock().unwrap();
        Arc::clone(
            locks
                .entry(partition_id.to_string())
                .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(()))),
        )
    }

    // ------------------------------------------------------------ one cycle

    async fn cycle(&self, mut group: PartitionGroup) -> Result<()> {
        let lock = self.lock_for(&group.partition_id);
        let _guard = lock.lock().await;

        // Partition FIFO order, which is (createdAt, id) — a multi-message
        // push shares a createdAt, so the id breaks the tie deterministically.
        let mut messages = std::mem::take(&mut group.messages);
        messages.sort_by(|a, b| {
            let ta = super::ops::parse_iso_ms(&a.created_at).unwrap_or(0);
            let tb = super::ops::parse_iso_ms(&b.created_at).unwrap_or(0);
            ta.cmp(&tb).then_with(|| a.id.cmp(&b.id))
        });

        // 1. Pre-reducer stateless ops.
        let mut records: Vec<(Record, String)> = messages
            .iter()
            .map(|m| {
                let key = m.partition_id.clone();
                (Record::from_message(m.clone()), key)
            })
            .collect();
        records = apply_stateless(&self.stages.pre, records)?;

        // 2. keyBy override.
        if let Some(f) = &self.stages.key_by {
            for (rec, key) in records.iter_mut() {
                *key = f(rec);
            }
        }

        if self.stages.gate.is_some() {
            return self.gate_cycle(records, &messages, &group).await;
        }

        // 3. Window + reduce, or straight through.
        let (state_ops, emits, next_close) = match (&self.stages.window, &self.stages.reducer) {
            (Some(window), Some(reducer)) => {
                let loaded = self.load_state(&group.partition_id, None, None).await?;
                self.windowed(
                    window,
                    reducer,
                    records,
                    &messages,
                    &group.partition_id,
                    &loaded,
                )?
            }
            (Some(window), None) => {
                // A window with no reducer only annotates; every record passes
                // through with its window metadata.
                let mut emits = Vec::new();
                for (rec, key) in records {
                    let Some(ts) = window.timestamp_of_record(&rec) else {
                        return Err(Error::Invalid(
                            "a windowed stream could not determine a message's timestamp".into(),
                        ));
                    };
                    for env in window.annotate(rec, key, ts) {
                        emits.push(Emit {
                            key: env.key,
                            window_start: env.window_start,
                            window_end: env.window_end,
                            window_key: env.window_key,
                            value: env.record.data,
                            source: None,
                        });
                    }
                }
                (Vec::new(), emits, None)
            }
            (None, _) => (
                Vec::new(),
                records
                    .into_iter()
                    .map(|(rec, key)| Emit {
                        key,
                        window_start: 0,
                        window_end: 0,
                        window_key: String::new(),
                        source: self.source_of(&rec),
                        value: rec.data,
                    })
                    .collect(),
                None,
            ),
        };

        // 4. Post-reducer ops, then the terminal.
        let emits = self.apply_post(emits, &group.partition, &group.partition_id)?;
        let push_items = self
            .terminal(&emits, &group.partition, &group.partition_id)
            .await?;

        // 5. Ack the whole batch: the cycle is atomic across it.
        let ack = messages.last().map(|last| CycleAck {
            transaction_id: last.transaction_id.clone(),
            lease_id: if last.lease_id.is_empty() {
                group.lease_id.clone()
            } else {
                last.lease_id.clone()
            },
            status: "completed".into(),
            count: messages.len() as i64,
        });

        self.commit(
            &group.partition_id,
            &group.consumer_group,
            state_ops,
            push_items,
            ack,
            true,
        )
        .await?;
        // What stays open closes when its time comes, under a claim. A broker
        // without claims never closes these, so they are not kept.
        if self.leased_closes() && self.claims.load(Ordering::Acquire) != CLAIMS_NO {
            self.set_due(&group.partition_id, &group.partition, next_close);
        }
        Ok(())
    }

    fn windowed(
        &self,
        window: &super::ops::Window,
        reducer: &super::ops::Reducer,
        records: Vec<(Record, String)>,
        messages: &[Message],
        partition_id: &str,
        loaded: &BTreeMap<String, Value>,
    ) -> Result<(Vec<StateOp>, Vec<Emit>, Option<i64>)> {
        let event_time = window.event_time.is_some();

        // Restore the watermark before filtering, so a restart does not accept
        // events it had already decided were late.
        if event_time {
            if let Some(wm) = engine::watermark_of(loaded) {
                self.watermarks
                    .lock()
                    .unwrap()
                    .insert(partition_id.to_string(), wm);
            }
        }
        let watermark = self.watermarks.lock().unwrap().get(partition_id).copied();

        let mut envelopes: Vec<Envelope> = Vec::new();
        let mut max_event_time = i64::MIN;
        let mut dropped_late = 0u64;

        for (rec, key) in records {
            let Some(ts) = window.timestamp_of_record(&rec) else {
                return Err(Error::Invalid(
                    "a windowed stream could not determine a message's timestamp — an event-time \
                     extractor returned nothing, or the message carries no createdAt"
                        .into(),
                ));
            };
            if event_time {
                max_event_time = max_event_time.max(ts);
                // The stored watermark already has the lateness allowance
                // subtracted, so this compares directly.
                if watermark.is_some_and(|wm| ts < wm)
                    && window.on_late == super::ops::LatePolicy::Drop
                {
                    dropped_late += 1;
                    continue;
                }
            }
            envelopes.extend(window.annotate(rec, key, ts));
        }
        if dropped_late > 0 {
            self.counters
                .late_events
                .fetch_add(dropped_late, Ordering::Relaxed);
        }

        // The close trigger.
        let clock = if event_time {
            let advanced = watermark
                .unwrap_or(i64::MIN)
                .max(if max_event_time > i64::MIN {
                    max_event_time - window.allowed_lateness_ms()
                } else {
                    i64::MIN
                });
            self.watermarks
                .lock()
                .unwrap()
                .insert(partition_id.to_string(), advanced);
            Some(advanced)
        } else {
            messages
                .iter()
                .filter_map(|m| super::ops::parse_iso_ms(&m.created_at))
                .max()
        };

        let mut outcome = if window.is_session() {
            let now = clock.unwrap_or_else(now_ms);
            engine::run_session(window, reducer, &envelopes, loaded, now)
        } else {
            engine::run_reduce(
                reducer,
                &envelopes,
                loaded,
                clock,
                &window.tag(),
                window.grace_ms(),
            )
        };

        if event_time {
            if let Some(wm) = self.watermarks.lock().unwrap().get(partition_id) {
                if *wm > i64::MIN {
                    outcome.state_ops.push(engine::watermark_op(*wm));
                }
            }
        }

        Ok((outcome.state_ops, outcome.emits, outcome.next_close_ms))
    }

    // -------------------------------------------------------------- gate

    async fn gate_cycle(
        &self,
        records: Vec<(Record, String)>,
        messages: &[Message],
        group: &PartitionGroup,
    ) -> Result<()> {
        let Some(gate) = &self.stages.gate else {
            return Ok(());
        };
        let loaded = self.load_state(&group.partition_id, None, None).await?;

        let mut live: BTreeMap<String, Value> = BTreeMap::new();
        let mut touched: Vec<String> = Vec::new();
        let stream_time = now_ms();

        // Gate one SOURCE MESSAGE at a time, not one record at a time.
        //
        // A pre-stage runs before the gate, and it can drop a message's record
        // (`filter`) or turn one record into several (`flat_map`), so the
        // number of records is not the number of messages. The ack is an offset
        // commit — `count` messages ending at `transaction_id` — so it has to
        // be counted in messages or it settles the wrong ones. Grouping is also
        // what makes the partial commit safe: a message is settled only when
        // every record it produced was allowed, so a redelivery replays the
        // whole message and never half of it.
        let Some(by_message) = group_by_source_message(records, messages) else {
            // A record no longer traceable to a claimed message cannot be
            // settled by an offset commit. Hold the batch rather than ack past
            // it: the lease lapses and the whole thing comes back.
            self.counters
                .gate_denied
                .fetch_add(messages.len() as u64, Ordering::Relaxed);
            return Ok(());
        };

        let mut allowed: Vec<(Record, String)> = Vec::new();
        let mut settled = 0usize;
        let mut denied = false;

        'messages: for records_of_message in by_message {
            let touched_mark = touched.len();
            let mut rollback: Vec<(String, Option<Value>)> = Vec::new();
            let mut batch: Vec<(Record, String)> = Vec::new();

            for (rec, key) in records_of_message {
                engine::check_user_key(&key)?;
                if !rollback.iter().any(|(k, _)| *k == key) {
                    rollback.push((key.clone(), live.get(&key).cloned()));
                }
                let entry = live
                    .entry(key.clone())
                    .or_insert_with(|| loaded.get(&key).cloned().unwrap_or(serde_json::json!({})));

                let mut ctx = GateCtx {
                    state: entry,
                    stream_time_ms: stream_time,
                    partition_id: &group.partition_id,
                    partition: &group.partition,
                    key: &key,
                };
                if gate(&rec, &mut ctx) {
                    if !touched.contains(&key) {
                        touched.push(key.clone());
                    }
                    batch.push((rec, key));
                } else {
                    // Undo what this message did on its way to being denied:
                    // `gate()` promises that a denied message did not happen,
                    // so it must not have consumed a token.
                    for (k, previous) in rollback.into_iter().rev() {
                        match previous {
                            Some(v) => live.insert(k, v),
                            None => live.remove(&k),
                        };
                    }
                    touched.truncate(touched_mark);
                    denied = true;
                    break 'messages;
                }
            }

            allowed.extend(batch);
            settled += 1;
        }

        if settled == 0 {
            // Commit nothing. The lease runs out on its own and the batch comes
            // back in the same order — which is the whole point of the gate:
            // back-pressure without a deferred queue and without reordering.
            self.counters
                .gate_denied
                .fetch_add(messages.len() as u64, Ordering::Relaxed);
            return Ok(());
        }

        let state_ops: Vec<StateOp> = touched
            .into_iter()
            .map(|key| StateOp::Upsert {
                value: live.get(&key).cloned().unwrap_or(serde_json::json!({})),
                key,
            })
            .collect();

        let emits: Vec<Emit> = allowed
            .iter()
            .map(|(rec, key)| Emit {
                key: key.clone(),
                window_start: 0,
                window_end: 0,
                window_key: String::new(),
                value: rec.data.clone(),
                source: self.source_of(rec),
            })
            .collect();
        let emits = self.apply_post(emits, &group.partition, &group.partition_id)?;
        let push_items = self
            .terminal(&emits, &group.partition, &group.partition_id)
            .await?;

        let last_settled = &messages[settled - 1];
        let ack = CycleAck {
            transaction_id: last_settled.transaction_id.clone(),
            lease_id: if last_settled.lease_id.is_empty() {
                group.lease_id.clone()
            } else {
                last_settled.lease_id.clone()
            },
            status: "completed".into(),
            count: settled as i64,
        };

        self.counters
            .gate_allowed
            .fetch_add(settled as u64, Ordering::Relaxed);
        if denied {
            self.counters
                .gate_denied
                .fetch_add((messages.len() - settled) as u64, Ordering::Relaxed);
        }

        // Holding the lease on a partial ack is what preserves FIFO: the tail
        // is not claimable by another worker, so it cannot overtake.
        self.commit(
            &group.partition_id,
            &group.consumer_group,
            state_ops,
            push_items,
            Some(ack),
            !denied,
        )
        .await
    }

    // --------------------------------------------------------- idle flush

    async fn flush_tick(&self) {
        let Some(window) = &self.stages.window else {
            return;
        };
        let partitions: Vec<(String, String)> = {
            let recent = self.recent.lock().unwrap();
            recent
                .iter()
                .map(|(pid, (name, _))| (pid.clone(), name.clone()))
                .collect()
        };
        for (partition_id, partition) in partitions {
            if self.is_stopped() {
                break;
            }
            if let Err(e) = self
                .flush_partition(window, &partition_id, &partition)
                .await
            {
                self.counters.errors.fetch_add(1, Ordering::Relaxed);
                tracing::error!(partition_id, error = %e, "stream idle flush failed");
            }
        }
    }

    async fn flush_partition(
        &self,
        window: &super::ops::Window,
        partition_id: &str,
        partition: &str,
    ) -> Result<()> {
        let lock = self.lock_for(partition_id);
        let _guard = lock.lock().await;

        // In event-time mode the watermark only moves when events arrive, so a
        // silent partition must not be swept with the wall clock — that would
        // close windows the data has not reached yet.
        let clock = if window.event_time.is_some() {
            match self.watermarks.lock().unwrap().get(partition_id).copied() {
                Some(wm) => wm,
                None => return Ok(()),
            }
        } else {
            now_ms()
        };

        let Some(reducer) = &self.stages.reducer else {
            return Ok(());
        };

        let outcome = if window.is_session() {
            let loaded = self.load_state(partition_id, None, None).await?;
            let out = engine::run_session(window, reducer, &[], &loaded, clock);
            if out.emits.is_empty() {
                return Ok(());
            }
            out
        } else {
            let ripe_at = clock - window.grace_ms();
            let prefix = format!("{}{}", window.tag(), queen_protocol::STATE_KEY_SEP);
            let loaded = self
                .load_state(partition_id, Some(prefix), Some(ripe_at))
                .await?;
            if loaded.is_empty() {
                return Ok(());
            }
            // Everything the broker returned is ripe by construction, so it all
            // closes.
            engine::run_reduce(
                reducer,
                &[],
                &loaded,
                Some(clock),
                &window.tag(),
                window.grace_ms(),
            )
        };

        if outcome.emits.is_empty() {
            return Ok(());
        }

        let emits = self.apply_post(outcome.emits, partition, partition_id)?;
        let push_items = self.terminal(&emits, partition, partition_id).await?;

        self.counters.flush_cycles.fetch_add(1, Ordering::Relaxed);
        // No ack: a flush consumes no source messages.
        self.commit(
            partition_id,
            &self.consumer_group,
            outcome.state_ops,
            push_items,
            None,
            true,
        )
        .await
    }

    // ------------------------------------------------- closes under a claim
    //
    // A processing-time window closes when its time comes even if its
    // partition gets no more messages. The runner keeps, per partition, when
    // the earliest open window closes (from each cycle it commits, and from
    // the sweep), claims the partition when that time has come
    // (`POST /streams/v1/claim`: a lease with an empty batch, granted only
    // when nobody holds the partition and the group has read all of it), and
    // closes the windows in a cycle that acks the empty batch. The broker
    // refuses that cycle whole when the lease is gone, so two runners never
    // close one window, and a close never deletes a window another runner just
    // extended. The clock is the broker's, the one `createdAt` comes from.

    /// Whether this stream closes its windows under claims: processing-time
    /// windows with an idle flush. Event-time windows close on the
    /// watermark, which only events move.
    fn leased_closes(&self) -> bool {
        self.stages
            .window
            .as_ref()
            .is_some_and(|w| w.event_time.is_none() && w.idle_flush_ms > 0)
            && self.stages.reducer.is_some()
    }

    /// Track (or forget, `None`) when the partition's earliest open window
    /// closes.
    fn set_due(&self, partition_id: &str, partition: &str, at_ms: Option<i64>) {
        if partition_id.is_empty() {
            return;
        }
        let mut due = self.due.lock().unwrap();
        match at_ms {
            Some(at_ms) => {
                due.insert(
                    partition_id.to_string(),
                    Due {
                        partition: partition.to_string(),
                        at_ms,
                    },
                );
            }
            None => {
                due.remove(partition_id);
            }
        }
    }

    fn retry_due(&self, partition_id: &str, at_ms: i64) {
        if let Some(d) = self.due.lock().unwrap().get_mut(partition_id) {
            d.at_ms = d.at_ms.max(at_ms);
        }
    }

    /// The broker has no claims (before 2.7): back to the flush of recent
    /// partitions, and nothing left in `due` that would never be closed.
    fn no_claims(&self) {
        self.claims.store(CLAIMS_NO, Ordering::Release);
        self.due.lock().unwrap().clear();
        tracing::info!("broker has no stream claims; idle flush of recent partitions");
    }

    /// Drop the locks nobody holds of partitions with nothing open. Without
    /// the recent map's five minutes to bound them, they would grow with
    /// every partition a long-running stream has seen.
    fn prune_locks(&self) {
        let due = self.due.lock().unwrap();
        let recent = self.recent.lock().unwrap();
        self.locks.lock().unwrap().retain(|pid, l| {
            Arc::strong_count(l) > 1 || due.contains_key(pid) || recent.contains_key(pid)
        });
    }

    /// The partitions holding the query's state that nobody touched for
    /// `untouched_ms` and this runner does not track yet: tracked as due now,
    /// so the next ticks claim them a batch at a time. `false` when the broker
    /// did not answer, and the sweep is to be made again.
    async fn sweep(&self, untouched_ms: i64) -> bool {
        let mut after: Option<String> = None;
        loop {
            if self.is_stopped() {
                return true;
            }
            let req = StatePartitionsRequest {
                query_id: self.server_query_id.clone(),
                untouched_for_ms: (untouched_ms > 0).then_some(untouched_ms),
                after: after.clone(),
                limit: Some(SWEEP_PAGE),
            };
            let resp: StatePartitionsResponse = match self
                .inner
                .http
                .post_json("/streams/v1/state/partitions", &req, &Opts::default())
                .await
            {
                Ok(Some(r)) => r,
                Ok(None) => return false,
                Err(e) if route_missing(&e) => {
                    // A broker before 2.7: no claims either.
                    self.no_claims();
                    return true;
                }
                Err(e) => {
                    self.counters.errors.fetch_add(1, Ordering::Relaxed);
                    tracing::error!(error = %e, "stream sweep failed");
                    return false;
                }
            };
            if !resp.success {
                self.counters.errors.fetch_add(1, Ordering::Relaxed);
                tracing::error!(
                    error = resp.error.as_deref().unwrap_or("no reason given"),
                    "stream sweep refused"
                );
                return false;
            }
            let now = now_ms();
            {
                let mut due = self.due.lock().unwrap();
                for p in resp.partitions {
                    due.entry(p.partition_id).or_insert(Due {
                        partition: p.partition,
                        at_ms: now,
                    });
                }
            }
            match resp.next {
                Some(next) => after = Some(next),
                None => return true,
            }
        }
    }

    /// Claim the partitions whose windows are due, and close them.
    async fn close_due(&self) {
        let (Some(window), Some(reducer)) = (&self.stages.window, &self.stages.reducer) else {
            return;
        };
        let now = now_ms();
        let mut ready: Vec<(String, i64)> = self
            .due
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, d)| d.at_ms <= now)
            .map(|(pid, d)| (pid.clone(), d.at_ms))
            .collect();
        if ready.is_empty() {
            return;
        }
        ready.sort_by_key(|(_, at)| *at);
        ready.truncate(CLAIM_BATCH);
        let req = ClaimRequest {
            query_id: self.server_query_id.clone(),
            partition_ids: ready.iter().map(|(pid, _)| pid.clone()).collect(),
            consumer_group: Some(self.consumer_group.clone()),
            lease_seconds: Some(CLAIM_LEASE_S),
        };
        let resp: ClaimResponse = match self
            .inner
            .http
            .post_json("/streams/v1/claim", &req, &Opts::default())
            .await
        {
            Ok(Some(r)) => r,
            Ok(None) => return,
            Err(e) if route_missing(&e) => {
                self.no_claims();
                return;
            }
            Err(e) => {
                self.counters.errors.fetch_add(1, Ordering::Relaxed);
                tracing::error!(error = %e, "stream claim failed");
                let retry = now_ms() + CLAIM_RETRY_MS;
                for (pid, _) in &ready {
                    self.retry_due(pid, retry);
                }
                return;
            }
        };
        self.claims.store(CLAIMS_YES, Ordering::Release);
        if !resp.success {
            self.counters.errors.fetch_add(1, Ordering::Relaxed);
            tracing::error!(
                error = resp.error.as_deref().unwrap_or("no reason given"),
                "stream claim refused"
            );
            return;
        }
        for mut p in resp.partitions {
            if p.partition.is_empty() {
                if let Some(d) = self.due.lock().unwrap().get(&p.partition_id) {
                    p.partition = d.partition.clone();
                }
            }
            match p.status.as_str() {
                "claimed" => {
                    // Stopping: the claims not closed yet lapse with their
                    // lease, nothing is lost.
                    if self.is_stopped() {
                        continue;
                    }
                    match self
                        .close_claimed(
                            window,
                            reducer,
                            &p.partition_id,
                            &p.partition,
                            &resp.lease_id,
                            resp.now_ms,
                        )
                        .await
                    {
                        Ok(()) => {}
                        Err(e) => {
                            self.counters.errors.fetch_add(1, Ordering::Relaxed);
                            tracing::error!(
                                partition_id = %p.partition_id,
                                error = %e,
                                "stream close failed; its claim lapses"
                            );
                            self.retry_due(&p.partition_id, now_ms() + CLAIM_RETRY_MS);
                        }
                    }
                }
                "busy" => {
                    let wait = window.idle_flush_ms.max(CLAIM_RETRY_MS);
                    self.retry_due(&p.partition_id, now_ms() + wait);
                }
                // Messages wait: the cycle that takes them tracks the
                // partition again. Missing: nothing to close there.
                _ => self.set_due(&p.partition_id, &p.partition, None),
            }
        }
    }

    /// Close what is ripe on a claimed partition at `clock` (the broker's
    /// time at the claim), in a cycle that acks the claim's empty batch, and
    /// track when the windows left open close. The due time is set while the
    /// partition lock is held, as a cycle sets it: set after, it could
    /// overwrite the newer time of a cycle that ran in between.
    async fn close_claimed(
        &self,
        window: &super::ops::Window,
        reducer: &super::ops::Reducer,
        partition_id: &str,
        partition: &str,
        lease_id: &str,
        clock: i64,
    ) -> Result<()> {
        let lock = self.lock_for(partition_id);
        let _guard = lock.lock().await;
        // Every row: the windows left open say when to come back.
        let loaded = self.load_state(partition_id, None, None).await?;
        let outcome = if window.is_session() {
            engine::run_session(window, reducer, &[], &loaded, clock)
        } else {
            engine::run_reduce(
                reducer,
                &[],
                &loaded,
                Some(clock),
                &window.tag(),
                window.grace_ms(),
            )
        };
        let next = outcome.next_close_ms;
        let closed = !outcome.emits.is_empty();
        let emits = self.apply_post(outcome.emits, partition, partition_id)?;
        let push_items = self.terminal(&emits, partition, partition_id).await?;
        // The empty batch's ack: the cursor stays and the lease goes, also
        // when nothing was ripe (another runner closed it first).
        let ack = CycleAck {
            transaction_id: String::new(),
            lease_id: lease_id.to_string(),
            status: "completed".into(),
            count: 0,
        };
        self.commit(
            partition_id,
            &self.consumer_group,
            outcome.state_ops,
            push_items,
            Some(ack),
            true,
        )
        .await?;
        if closed {
            self.counters.flush_cycles.fetch_add(1, Ordering::Relaxed);
        }
        self.set_due(partition_id, partition, next);
        Ok(())
    }

    // ------------------------------------------------------------- shared

    fn apply_post(
        &self,
        emits: Vec<Emit>,
        partition: &str,
        partition_id: &str,
    ) -> Result<Vec<Emit>> {
        if self.stages.post.is_empty() || emits.is_empty() {
            return Ok(emits);
        }
        let mut working = emits;
        for op in &self.stages.post {
            let mut next = Vec::with_capacity(working.len());
            for e in working {
                let ctx = emit_ctx(&e, partition, partition_id);
                let rec = Record {
                    data: e.value.clone(),
                    message: None,
                    ctx: Some(ctx),
                };
                match op {
                    Op::Map(f) => next.push(Emit {
                        value: f(&rec),
                        source: None,
                        ..e
                    }),
                    Op::Filter(f) => {
                        if f(&rec) {
                            next.push(e);
                        }
                    }
                    Op::FlatMap(f) => {
                        for value in f(&rec) {
                            next.push(Emit {
                                value,
                                key: e.key.clone(),
                                window_key: e.window_key.clone(),
                                source: None,
                                ..e
                            });
                        }
                    }
                    other => {
                        return Err(Error::Invalid(format!(
                            "operator '{}' cannot run after a reducer",
                            other.kind()
                        )))
                    }
                }
            }
            working = next;
        }
        Ok(working)
    }

    /// The record's source message, when the sink may link to it: links are
    /// on, and the chain is `filter`s only (a gate included), so every record
    /// it lets through is its message unchanged.
    fn source_of(&self, rec: &Record) -> Option<SourceRef> {
        let s = &self.stages;
        let filters_only = |ops: &[Op]| ops.iter().all(|o| matches!(o, Op::Filter(_)));
        let links = self.opts.link
            && !self.links_off.load(Ordering::Relaxed)
            && s.window.is_none()
            && s.reducer.is_none()
            && filters_only(&s.pre)
            && filters_only(&s.post)
            && matches!(s.terminal, Some(Terminal::Sink(_)));
        if !links {
            return None;
        }
        let m = rec.message.as_ref()?;
        Some(SourceRef {
            offset: m.offset?,
            transaction_id: m.transaction_id.clone(),
        })
    }

    async fn terminal(
        &self,
        emits: &[Emit],
        partition: &str,
        partition_id: &str,
    ) -> Result<Vec<SinkPushItem>> {
        match &self.stages.terminal {
            Some(Terminal::Sink(sink)) => Ok(build_push_items(sink, emits, partition)),
            Some(Terminal::Foreach(f)) => {
                for e in emits {
                    let ctx = emit_ctx(e, partition, partition_id);
                    // Effects run BEFORE the ack commits, so a failure here
                    // redelivers rather than silently losing the side effect.
                    f(e.value.clone(), ctx)
                        .await
                        .map_err(|m| Error::Invalid(format!("foreach failed: {m}")))?;
                }
                Ok(Vec::new())
            }
            None => Ok(Vec::new()),
        }
    }

    async fn load_state(
        &self,
        partition_id: &str,
        key_prefix: Option<String>,
        ripe_at_or_before: Option<i64>,
    ) -> Result<BTreeMap<String, Value>> {
        let req = StateGetRequest {
            query_id: self.server_query_id.clone(),
            partition_id: partition_id.to_string(),
            keys: Vec::new(),
            key_prefix,
            ripe_at_or_before,
        };
        let resp: Option<StateGetResponse> = self
            .inner
            .http
            .post_json("/streams/v1/state/get", &req, &Opts::default())
            .await?;
        let resp = resp.ok_or_else(|| Error::Decode("state get returned an empty body".into()))?;
        if !resp.success {
            return Err(Error::Invalid(format!(
                "state get failed: {}",
                resp.error.as_deref().unwrap_or("no reason given")
            )));
        }
        Ok(resp.rows.into_iter().map(|r| (r.key, r.value)).collect())
    }

    async fn commit(
        &self,
        partition_id: &str,
        consumer_group: &str,
        state_ops: Vec<StateOp>,
        push_items: Vec<SinkPushItem>,
        ack: Option<CycleAck>,
        release_lease: bool,
    ) -> Result<()> {
        self.counters
            .state_ops
            .fetch_add(state_ops.len() as u64, Ordering::Relaxed);
        self.counters
            .push_items
            .fetch_add(push_items.len() as u64, Ordering::Relaxed);

        let mut req = CycleRequest {
            query_id: self.server_query_id.clone(),
            partition_id: partition_id.to_string(),
            consumer_group: consumer_group.to_string(),
            state_ops,
            push_items,
            ack,
            release_lease,
        };
        let resp = loop {
            let answer: Result<Option<CycleResponse>> = self
                .inner
                .http
                .post_json("/streams/v1/cycle", &req, &Opts::default())
                .await;
            // A link the broker refused rolled the whole cycle back: the same
            // cycle again, every output pushed (its payload is in the item). A
            // broker that takes no link at all is told once, and pushed to
            // from then on.
            let linked = req.push_items.iter().any(|i| i.link.is_some());
            if linked {
                if let Some(always) = cycle_link_refusal(&answer) {
                    if always && !self.links_off.swap(true, Ordering::Relaxed) {
                        tracing::warn!(
                            query_id = %self.opts.query_id,
                            "stream sink: the broker takes no link; outputs are pushed from now on"
                        );
                    }
                    for item in &mut req.push_items {
                        item.link = None;
                    }
                    continue;
                }
            }
            break answer?;
        };
        let resp = resp.ok_or_else(|| Error::Decode("cycle returned an empty body".into()))?;
        if !resp.success {
            // A rolled-back cycle is still HTTP 200; treating it as success
            // would mean believing state advanced when it did not.
            return Err(Error::Invalid(format!(
                "stream cycle rolled back: {}",
                resp.error.as_deref().unwrap_or("no reason given")
            )));
        }
        Ok(())
    }
}

impl super::ops::Window {
    /// Timestamp for a record that may or may not still carry its message.
    pub(crate) fn timestamp_of_record(&self, rec: &Record) -> Option<i64> {
        let msg = rec.message.as_ref()?;
        self.timestamp_of(msg)
    }
}

pub(crate) fn build_push_items(
    sink: &Sink,
    emits: &[Emit],
    source_partition: &str,
) -> Vec<SinkPushItem> {
    emits
        .iter()
        .map(|e| {
            let partition = sink.resolve_partition(&e.value, source_partition);
            // The source message itself, an object as it was pushed, into its
            // own partition: a link to it. Into another partition it is pushed,
            // since a link keeps the source's transaction id, a dedup key per
            // partition, and two partitions re-keyed into one could make two
            // messages one there.
            let link = e
                .source
                .as_ref()
                .filter(|_| e.value.is_object() && partition == source_partition)
                .map(|s| serde_json::json!({ "offset": s.offset, "transactionId": s.transaction_id }));
            SinkPushItem {
                queue: sink.queue.clone(),
                partition: Some(partition),
                // A scalar cannot be a message payload on its own, so wrap it the
                // same way the other SDKs do rather than pushing a bare number.
                // Kept beside a link too: a broker older than links ignores the
                // link and stores this.
                payload: if e.value.is_object() {
                    e.value.clone()
                } else {
                    serde_json::json!({ "value": e.value })
                },
                message_id: None,
                transaction_id: None,
                headers: None,
                link,
            }
        })
        .collect()
}

/// Why a cycle that linked was refused, when a link is the reason:
/// `Some(true)` for a broker that takes none (`cluster_version`, an error
/// before catalogue version 8), `Some(false)` for this cycle's links only
/// (`source_gone`, `source_mismatch`).
fn cycle_link_refusal(answer: &Result<Option<CycleResponse>>) -> Option<bool> {
    match answer {
        Err(e) => (e.code().map(|c| c.as_str()) == Some("cluster_version")).then_some(true),
        Ok(Some(r)) if !r.success => match r.reason.as_deref() {
            Some("cluster_version") => Some(true),
            Some("source_gone" | "source_mismatch") => Some(false),
            _ => None,
        },
        _ => None,
    }
}

pub(crate) fn emit_ctx(e: &Emit, partition: &str, partition_id: &str) -> EmitCtx {
    EmitCtx {
        partition: partition.to_string(),
        partition_id: partition_id.to_string(),
        key: e.key.clone(),
        window_key: (!e.window_key.is_empty()).then(|| e.window_key.clone()),
        window_start: (e.window_end != 0).then_some(e.window_start),
        window_end: (e.window_end != 0).then_some(e.window_end),
    }
}

/// Bucket post-stage records back onto the messages they came from.
///
/// The gate settles messages, not records, and a pre-stage breaks the one-to-one
/// correspondence between them: `filter` leaves a message with no records at
/// all, `flat_map` leaves it with several. Returns one bucket per message, in
/// claim order, or `None` if any record cannot be traced back — in which case
/// the caller must settle nothing rather than guess.
fn group_by_source_message(
    records: Vec<(Record, String)>,
    messages: &[Message],
) -> Option<Vec<Vec<(Record, String)>>> {
    let index_of: HashMap<&str, usize> = messages
        .iter()
        .enumerate()
        .map(|(i, m)| (m.transaction_id.as_str(), i))
        .collect();
    let mut buckets: Vec<Vec<(Record, String)>> = (0..messages.len()).map(|_| Vec::new()).collect();
    for (rec, key) in records {
        let origin = rec
            .message
            .as_ref()
            .and_then(|m| index_of.get(m.transaction_id.as_str()))
            .copied()?;
        buckets[origin].push((rec, key));
    }
    Some(buckets)
}

fn apply_stateless(
    ops: &[Op],
    mut records: Vec<(Record, String)>,
) -> Result<Vec<(Record, String)>> {
    for op in ops {
        let mut next = Vec::with_capacity(records.len());
        for (rec, key) in records {
            match op {
                Op::Map(f) => {
                    let data = f(&rec);
                    next.push((Record { data, ..rec }, key));
                }
                Op::Filter(f) => {
                    if f(&rec) {
                        next.push((rec, key));
                    }
                }
                Op::FlatMap(f) => {
                    for data in f(&rec) {
                        next.push((
                            Record {
                                data,
                                message: rec.message.clone(),
                                ctx: rec.ctx.clone(),
                            },
                            key.clone(),
                        ));
                    }
                }
                other => {
                    return Err(Error::Invalid(format!(
                        "operator '{}' is not a stateless stage",
                        other.kind()
                    )))
                }
            }
        }
        records = next;
    }
    Ok(records)
}

fn group_by_partition(messages: Vec<Message>, fallback_group: &str) -> Vec<PartitionGroup> {
    let mut order: Vec<String> = Vec::new();
    let mut groups: HashMap<String, PartitionGroup> = HashMap::new();
    for m in messages {
        let pid = m.partition_id.clone();
        let entry = groups.entry(pid.clone()).or_insert_with(|| {
            order.push(pid.clone());
            PartitionGroup {
                partition_id: pid,
                partition: m.partition.clone(),
                lease_id: m.lease_id.clone(),
                consumer_group: if m.consumer_group.is_empty() {
                    fallback_group.to_string()
                } else {
                    m.consumer_group.clone()
                },
                messages: Vec::new(),
            }
        });
        entry.messages.push(m);
    }
    order
        .into_iter()
        .filter_map(|pid| groups.remove(&pid))
        .collect()
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// Everything one cycle's pop takes from [`RunOptions`], applied to the source
/// builder.
///
/// Free-standing rather than inline in `Runner::pop` so the wiring can be
/// asserted without a broker: the builder is rebuilt from `source` on every
/// cycle, so an option added to `RunOptions` and not copied here reaches nothing
/// and nothing says so. That is the shape of the bug the plan's §4 warns about
/// in the other SDKs, one layer down.
fn pop_builder(source: &QueueBuilder, group: &str, opts: &RunOptions) -> QueueBuilder {
    let mut b = source
        .clone()
        .batch(opts.batch_size)
        .partitions(opts.max_partitions)
        .wait(true)
        .poll_timeout(opts.max_wait)
        .group(group)
        .conflation(opts.conflation);
    if let Some(m) = opts.subscription_mode {
        b = b.subscription_mode(m);
    }
    if let Some(f) = &opts.subscription_from {
        b = b.subscription_from(f.clone());
    }
    b
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::streams::ops::{SinkPartition, SinkPartition::Source};
    use std::sync::Arc;

    fn message(pid: &str, partition: &str, id: &str, created: &str) -> Message {
        Message {
            id: id.into(),
            transaction_id: format!("txn-{id}"),
            trace_id: None,
            data: serde_json::json!({ "n": 1 }),
            producer_sub: None,
            created_at: created.into(),
            partition_id: pid.into(),
            partition: partition.into(),
            lease_id: "L1".into(),
            consumer_group: "g".into(),
            headers: None,
            offset: None,
        }
    }

    // ------------------------------------------------------------ pop wiring

    fn source_queue() -> QueueBuilder {
        crate::Queen::connect(crate::Config::new("http://127.0.0.1:1"))
            .expect("one http:// URL is a valid configuration")
            .queue("events")
    }

    // PLAN_CONFLATION §4: the option has to survive the rebuild the cycle loop
    // does on every poll. Asserted at the query string, which is the only place
    // the broker ever sees it.
    #[test]
    fn conflation_reaches_the_streams_pop_query() {
        let opts = RunOptions::new("q1").conflation(true);
        let pairs = pop_builder(&source_queue(), "streams.q1", &opts)
            .pop_params(false)
            .to_pairs();

        assert!(
            pairs.contains(&("conflation", "true".to_string())),
            "{pairs:?}"
        );
        assert!(
            pairs.contains(&("consumerGroup", "streams.q1".to_string())),
            "{pairs:?}"
        );
    }

    // Off by default and off is silence: a stream that never asked must put
    // byte-identical bytes on the socket, or every existing deployment's group
    // registration changes meaning on upgrade.
    #[test]
    fn a_stream_that_did_not_ask_sends_no_conflation_key() {
        let opts = RunOptions::new("q1");
        assert!(!opts.conflation);
        let pairs = pop_builder(&source_queue(), "streams.q1", &opts)
            .pop_params(false)
            .to_pairs();
        assert!(!pairs.iter().any(|(k, _)| *k == "conflation"), "{pairs:?}");
    }

    // ------------------------------------------------- gate: message buckets
    //
    // The gate acks by offset — `count` messages ending at a transaction id —
    // so it has to know which message each record came from. Counting records
    // instead acks the wrong message when a `filter` runs before the gate, and
    // indexes past the end when a `flat_map` does.

    fn records_of(messages: &[Message]) -> Vec<(Record, String)> {
        messages
            .iter()
            .map(|m| (Record::from_message(m.clone()), m.partition_id.clone()))
            .collect()
    }

    #[test]
    fn every_record_lands_on_the_message_it_came_from() {
        let msgs = vec![
            message("p1", "a", "1", "2026-08-04T10:00:00.000Z"),
            message("p1", "a", "2", "2026-08-04T10:00:01.000Z"),
        ];
        let buckets = group_by_source_message(records_of(&msgs), &msgs).unwrap();
        assert_eq!(buckets.len(), 2);
        assert!(buckets.iter().all(|b| b.len() == 1));
    }

    #[test]
    fn a_filtered_out_message_keeps_an_empty_bucket() {
        // Three claimed messages, a pre-stage filter that keeps only the last.
        // The bucket count must still be three, or the ack settles the wrong
        // prefix: the gate would allow one record and ack message #1.
        let msgs = vec![
            message("p1", "a", "1", "2026-08-04T10:00:00.000Z"),
            message("p1", "a", "2", "2026-08-04T10:00:01.000Z"),
            message("p1", "a", "3", "2026-08-04T10:00:02.000Z"),
        ];
        let kept = vec![(
            Record::from_message(msgs[2].clone()),
            msgs[2].partition_id.clone(),
        )];
        let buckets = group_by_source_message(kept, &msgs).unwrap();
        assert_eq!(buckets.len(), 3);
        assert!(buckets[0].is_empty());
        assert!(buckets[1].is_empty());
        assert_eq!(buckets[2].len(), 1);
    }

    #[test]
    fn an_expanded_message_keeps_all_its_records_in_one_bucket() {
        // One message, three records out of a flat_map. Counting records would
        // index `messages[2]` and panic inside the spawned loop task, which
        // `stop()` then reports as a clean shutdown.
        let msgs = vec![message("p1", "a", "1", "2026-08-04T10:00:00.000Z")];
        let expanded: Vec<(Record, String)> = (0..3)
            .map(|_| {
                (
                    Record::from_message(msgs[0].clone()),
                    msgs[0].partition_id.clone(),
                )
            })
            .collect();
        let buckets = group_by_source_message(expanded, &msgs).unwrap();
        assert_eq!(buckets.len(), 1, "one claimed message, one bucket");
        assert_eq!(buckets[0].len(), 3);
    }

    #[test]
    fn an_untraceable_record_settles_nothing() {
        let msgs = vec![message("p1", "a", "1", "2026-08-04T10:00:00.000Z")];
        let orphan = vec![(
            Record {
                data: serde_json::json!({}),
                message: None,
                ctx: None,
            },
            "p1".to_string(),
        )];
        assert!(
            group_by_source_message(orphan, &msgs).is_none(),
            "a record with no source message must hold the batch, not ack past it"
        );
    }

    #[test]
    fn grouping_keeps_partitions_apart_and_in_arrival_order() {
        let msgs = vec![
            message("p1", "a", "1", "2026-08-04T10:00:00.000Z"),
            message("p2", "b", "2", "2026-08-04T10:00:00.000Z"),
            message("p1", "a", "3", "2026-08-04T10:00:01.000Z"),
        ];
        let groups = group_by_partition(msgs, "fallback");
        assert_eq!(groups.len(), 2);
        assert_eq!(groups[0].partition_id, "p1");
        assert_eq!(groups[0].messages.len(), 2);
        assert_eq!(groups[1].partition_id, "p2");
        assert_eq!(groups[1].messages.len(), 1);
    }

    #[test]
    fn grouping_falls_back_to_the_runners_group() {
        let mut m = message("p1", "a", "1", "2026-08-04T10:00:00.000Z");
        m.consumer_group = String::new();
        let groups = group_by_partition(vec![m], "streams.my-query");
        assert_eq!(groups[0].consumer_group, "streams.my-query");
    }

    #[test]
    fn stateless_ops_chain_in_order() {
        let ops = vec![
            Op::Map(Arc::new(
                |r| serde_json::json!({ "n": r.number("n").unwrap_or(0.0) * 2.0 }),
            )),
            Op::Filter(Arc::new(|r| r.number("n").unwrap_or(0.0) > 2.0)),
        ];
        let records = vec![
            (
                Record {
                    data: serde_json::json!({ "n": 1.0 }),
                    message: None,
                    ctx: None,
                },
                "k".to_string(),
            ),
            (
                Record {
                    data: serde_json::json!({ "n": 5.0 }),
                    message: None,
                    ctx: None,
                },
                "k".to_string(),
            ),
        ];
        let out = apply_stateless(&ops, records).unwrap();
        // 1*2 = 2 is filtered out; 5*2 = 10 survives.
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].0.data["n"], 10.0);
    }

    #[test]
    fn flat_map_fans_out_keeping_the_key() {
        let ops = vec![Op::FlatMap(Arc::new(|_| {
            vec![serde_json::json!(1), serde_json::json!(2)]
        }))];
        let records = vec![(
            Record {
                data: serde_json::json!({}),
                message: None,
                ctx: None,
            },
            "key-1".to_string(),
        )];
        let out = apply_stateless(&ops, records).unwrap();
        assert_eq!(out.len(), 2);
        assert!(out.iter().all(|(_, k)| k == "key-1"));
    }

    #[test]
    fn scalar_emits_are_wrapped_for_the_sink() {
        let sink = Sink {
            queue: "out".into(),
            partition: Source,
        };
        let emits = vec![
            Emit {
                key: "k".into(),
                window_start: 0,
                window_end: 10,
                window_key: "w".into(),
                value: serde_json::json!(42),
                source: None,
            },
            Emit {
                key: "k".into(),
                window_start: 0,
                window_end: 10,
                window_key: "w".into(),
                value: serde_json::json!({ "count": 3 }),
                source: None,
            },
        ];
        let items = build_push_items(&sink, &emits, "eu");
        // A bare number is not a valid message payload; objects pass through.
        assert_eq!(items[0].payload, serde_json::json!({ "value": 42 }));
        assert_eq!(items[1].payload, serde_json::json!({ "count": 3 }));
        assert_eq!(items[0].partition.as_deref(), Some("eu"));
    }

    #[test]
    fn a_fixed_sink_partition_overrides_the_source_lane() {
        let sink = Sink {
            queue: "out".into(),
            partition: SinkPartition::Fixed("all".into()),
        };
        let emits = vec![Emit {
            key: "k".into(),
            window_start: 0,
            window_end: 10,
            window_key: "w".into(),
            value: serde_json::json!({}),
            source: None,
        }];
        assert_eq!(
            build_push_items(&sink, &emits, "eu")[0]
                .partition
                .as_deref(),
            Some("all")
        );
    }

    #[test]
    fn emit_ctx_omits_window_bounds_for_unwindowed_records() {
        let e = Emit {
            key: "k".into(),
            window_start: 0,
            window_end: 0,
            window_key: String::new(),
            value: serde_json::json!({}),
            source: None,
        };
        let ctx = emit_ctx(&e, "eu", "p1");
        assert_eq!(ctx.key, "k");
        assert_eq!(ctx.partition, "eu");
        assert!(ctx.window_key.is_none());
        assert!(ctx.window_start.is_none());

        let e = Emit {
            window_end: 60_000,
            window_key: "2026-08-04T10:00:00.000Z".into(),
            ..e
        };
        let ctx = emit_ctx(&e, "eu", "p1");
        assert_eq!(ctx.window_end, Some(60_000));
        assert!(ctx.window_key.is_some());
    }

    #[test]
    fn run_options_have_the_same_defaults_as_the_other_sdks() {
        let o = RunOptions::new("q");
        assert_eq!(o.batch_size, 200);
        assert_eq!(o.max_partitions, 4);
        assert_eq!(o.max_wait, Duration::from_millis(1000));
        assert!(!o.reset);
        assert!(o.consumer_group.is_none());
        assert!(o.link, "links are on by default");
        assert!(!o.link(false).link);
    }

    fn unchanged(value: serde_json::Value) -> Emit {
        Emit {
            key: "p1".into(),
            window_start: 0,
            window_end: 0,
            window_key: String::new(),
            value,
            source: Some(SourceRef {
                offset: 41,
                transaction_id: "t1".into(),
            }),
        }
    }

    #[test]
    fn an_unchanged_message_into_its_own_partition_is_a_link_with_its_payload_kept() {
        let sink = Sink {
            queue: "out".into(),
            partition: Source,
        };
        let item = &build_push_items(&sink, &[unchanged(serde_json::json!({ "n": 1 }))], "eu")[0];
        assert_eq!(
            serde_json::to_value(item).unwrap(),
            serde_json::json!({
                "queue": "out", "partition": "eu", "payload": { "n": 1 },
                "link": { "offset": 41, "transactionId": "t1" }
            })
        );
        // A scalar is pushed wrapped, not linked: the link would deliver `7`,
        // the push `{"value":7}`.
        let item = &build_push_items(&sink, &[unchanged(serde_json::json!(7))], "eu")[0];
        assert!(item.link.is_none());
        // Re-keyed into another partition: pushed.
        let fixed = Sink {
            queue: "out".into(),
            partition: SinkPartition::Fixed("all".into()),
        };
        let item = &build_push_items(&fixed, &[unchanged(serde_json::json!({ "n": 1 }))], "eu")[0];
        assert!(item.link.is_none());
        assert_eq!(item.partition.as_deref(), Some("all"));
    }

    fn runner_for(stream: crate::streams::Stream, opts: RunOptions) -> Runner {
        let source = source_queue();
        Runner {
            inner: source.inner.clone(),
            source,
            stages: stream.compile().unwrap(),
            opts,
            consumer_group: "g".into(),
            server_query_id: "q".into(),
            stopped: AtomicBool::new(false),
            counters: Counters::default(),
            locks: Mutex::new(HashMap::new()),
            recent: Mutex::new(HashMap::new()),
            watermarks: Mutex::new(HashMap::new()),
            due: Mutex::new(HashMap::new()),
            claims: AtomicU8::new(CLAIMS_UNKNOWN),
            wake: tokio::sync::Notify::new(),
            links_off: AtomicBool::new(false),
        }
    }

    #[test]
    fn only_a_chain_of_filters_links_its_messages() {
        let sink = || source_queue();
        let mut popped = message("p1", "eu", "m1", "2026-11-12T10:00:00.000Z");
        popped.offset = Some(41);
        let rec = Record::from_message(popped.clone());
        let want = Some(SourceRef {
            offset: 41,
            transaction_id: "txn-m1".into(),
        });

        let filters = crate::streams::Stream::from(source_queue())
            .filter(|_| true)
            .to(sink());
        let r = runner_for(filters, RunOptions::new("q"));
        assert_eq!(r.source_of(&rec), want);

        let gated = crate::streams::Stream::from(source_queue())
            .gate(|_, _| true)
            .to(sink());
        assert_eq!(
            runner_for(gated, RunOptions::new("q")).source_of(&rec),
            want
        );

        // Off by option, after a refusal, on a mapped chain, and without an offset.
        let plain = || crate::streams::Stream::from(source_queue()).to(sink());
        assert_eq!(
            runner_for(plain(), RunOptions::new("q").link(false)).source_of(&rec),
            None
        );
        let refused = runner_for(plain(), RunOptions::new("q"));
        refused.links_off.store(true, Ordering::Relaxed);
        assert_eq!(refused.source_of(&rec), None);
        let mapped = crate::streams::Stream::from(source_queue())
            .map(|r| r.data.clone())
            .to(sink());
        assert_eq!(
            runner_for(mapped, RunOptions::new("q")).source_of(&rec),
            None
        );
        let mut no_offset = popped;
        no_offset.offset = None;
        assert_eq!(
            runner_for(plain(), RunOptions::new("q")).source_of(&Record::from_message(no_offset)),
            None
        );
    }

    #[test]
    fn a_cycle_link_refusal_is_told_apart_from_the_other_verdicts() {
        let answered = |reason: &str| -> Result<Option<CycleResponse>> {
            Ok(Some(
                serde_json::from_value(serde_json::json!({
                    "success": false, "error": "no", "reason": reason
                }))
                .unwrap(),
            ))
        };
        assert_eq!(cycle_link_refusal(&answered("source_gone")), Some(false));
        assert_eq!(
            cycle_link_refusal(&answered("source_mismatch")),
            Some(false)
        );
        assert_eq!(cycle_link_refusal(&answered("reading_queue")), None);
        let version: Result<Option<CycleResponse>> = Err(Error::Http {
            status: 400,
            message: "headers, reading queues, filtered groups and link need ...".into(),
            code: Some(queen_protocol::ErrorCode::Other("cluster_version".into())),
            retry_after_seconds: None,
            body: None,
        });
        assert_eq!(cycle_link_refusal(&version), Some(true));
        let other: Result<Option<CycleResponse>> = Err(Error::Http {
            status: 400,
            message: "bad".into(),
            code: None,
            retry_after_seconds: None,
            body: None,
        });
        assert_eq!(cycle_link_refusal(&other), None);
        assert_eq!(
            cycle_link_refusal(&Ok(Some(CycleResponse::default()))),
            None
        );
    }
}
