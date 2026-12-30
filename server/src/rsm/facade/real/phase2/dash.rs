//! The dashboard's metric reads in raft mode (PLAN_RAFT.md D17, §14.6): each
//! route reads its filters, then goes through every node's rows
//! ([`crate::rsm::dashboard::gather`]) into the sums of its view.
//!
//! Dashboard rows are node-local and never replicated, so a node that does
//! not answer takes its traffic out of the numbers, and not a small share of
//! it: a Kafka produce is relayed to and counted on the raft leader's
//! process, so while the node that led during the window restarts, every
//! Kafka push of that window is gone (stage, 2026-10-19 21:29, a rolling
//! restart: the Overview read ~1 push/s for ~1,500/s). Every analytics answer
//! built on a gather therefore says which nodes it lacks (`nodesMissing`,
//! empty when complete) and the console says so beside the numbers.

use std::collections::BTreeMap;
use std::future::{ready, Future};
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::{json, Map, Value};

use super::{stats, ApiOut, RaftFacade, ReqCtx, RsmError};
use crate::frames::uuid_bytes_to_string;
use crate::rsm::dashboard::gather::{self, Ask, Fold, NodeAnswer, Span};
use crate::rsm::dashboard::node_views::{
    self as nv, DlqErrorCount, StatusDlq, StatusFilters, StatusFold, StatusLease, StatusQueue,
    StatusState, SystemMetricsFold, WorkerMetricsFold,
};
use crate::rsm::dashboard::queue_views::{
    retention_json, Catalog, ParkedFold, QueueFilters, QueueLagFold, QueueMeta, QueueNow,
    QueueOpsFold, WorkloadFilters, WorkloadFold,
};
use crate::rsm::dashboard::{model, store};
use crate::rsm::effect::QueueConfig;
use crate::rsm::facade::answer_permit::{self, RESERVE_WAIT};
use crate::rsm::facade::groups::nsroute::list_read_timeout;
use crate::rsm::replicator::raft::AnswerInRoom;
use crate::rsm::store::{Store, TypedReads};

/// How long the gather of a node of an older release, which says no limit,
/// waits for room here: that node waits [`super::admin::PEER_GATHER_TTL`] for
/// the answer.
pub(super) const OLDER_ASKER_WAIT: Duration = Duration::from_secs(1);

/// How often one peer's failed gather is said at WARN. A dashboard read
/// gathers on every refresh of every open page (a 30 s tick per tab), so a
/// node down for a restart would otherwise fill the log; the misses between
/// two lines stay at debug and the next line counts them.
const GATHER_MISS_WARN_EVERY: Duration = Duration::from_secs(60);

/// Per peer: when its miss was last said at WARN, and the misses since.
static GATHER_MISS_SAID: std::sync::Mutex<BTreeMap<u64, (Instant, u64)>> =
    std::sync::Mutex::new(BTreeMap::new());

/// Whether a miss of `node` at `now` is said at WARN: `Some(n)` with the
/// misses left unsaid since the last line, or `None` inside the minute (the
/// miss is then counted for the next line).
fn gather_miss_turn(
    said: &mut BTreeMap<u64, (Instant, u64)>,
    node: u64,
    now: Instant,
    every: Duration,
) -> Option<u64> {
    match said.get_mut(&node) {
        Some((at, unsaid)) if now.saturating_duration_since(*at) < every => {
            *unsaid += 1;
            None
        }
        Some((at, unsaid)) => {
            let n = *unsaid;
            *at = now;
            *unsaid = 0;
            Some(n)
        }
        None => {
            said.insert(node, (now, 0));
            Some(0)
        }
    }
}

/// A peer did not answer a gather: WARN at most once a minute per peer.
fn note_gather_miss(node: u64, error: &str) {
    let turn = {
        let mut said = GATHER_MISS_SAID.lock().unwrap_or_else(|p| p.into_inner());
        gather_miss_turn(&mut said, node, Instant::now(), GATHER_MISS_WARN_EVERY)
    };
    match turn {
        Some(unsaid) => tracing::warn!(
            target: "rsm",
            node,
            error,
            missed_since_last_line = unsaid,
            "dashboard gather: a peer did not answer; its rows are missing from the analytics \
             answers (nodesMissing) until it does"
        ),
        None => tracing::debug!(
            target: "rsm",
            node,
            error,
            "dashboard gather: peer did not answer"
        ),
    }
}

/// The nodes a read asks: this one, which reads its own store, and its peers
/// over `/raft/v1/local`.
struct Members<'a> {
    facade: &'a RaftFacade,
    /// Also this node's partition churn. Apply records it alike on every node.
    churn: bool,
}

impl gather::Nodes for Members<'_> {
    fn members(&self) -> Vec<gather::Node> {
        let Some(view) = self.facade.repl.cluster_view() else {
            return vec![gather::Node { id: 0, addr: None }];
        };
        let mut nodes = vec![gather::Node {
            id: view.node_id,
            addr: None,
        }];
        for m in view.members {
            if m.node_id != view.node_id {
                nodes.push(gather::Node {
                    id: m.node_id,
                    addr: Some(m.raft_addr),
                });
            }
        }
        nodes
    }

    async fn ask(&self, node: &gather::Node, ask: &Ask) -> Result<NodeAnswer, String> {
        let Some(addr) = &node.addr else {
            let churn = self.churn.then(|| self.facade.local_metrics.clone());
            let ask = ask.clone();
            return tokio::task::spawn_blocking(move || {
                gather::own_rows(store::global().as_deref(), churn.as_deref(), &ask)
            })
            .await
            .map_err(|e| e.to_string());
        };
        let body = serde_json::to_vec(ask).map_err(|e| e.to_string())?;
        let answer = self
            .facade
            .repl
            .call_peer_max(
                addr,
                "/raft/v1/local",
                body.into(),
                super::admin::PEER_GATHER_TTL,
                ask.max_bytes.unwrap_or(u64::MAX),
            )
            .await?;
        Ok(match answer {
            AnswerInRoom::Whole(text) => NodeAnswer::Text(text),
            AnswerInRoom::TooLarge(bytes) => NodeAnswer::TooLarge(bytes),
        })
    }

    fn missed(&self, node: u64, error: &str) {
        note_gather_miss(node, error);
    }
}

/// When a dashboard read ends, whatever it has read by then: one sub-cluster's
/// part of a list when its asker stops waiting, any other after
/// `QUEEN_LIST_READ_TIMEOUT_MS`.
fn ends(ctx: &ReqCtx) -> Instant {
    ctx.walks_until()
        .unwrap_or_else(|| Instant::now() + list_read_timeout())
}

/// How long a read waits for room, and how often its text is in memory until it
/// is sent. One sub-cluster's part of a list does not wait: the node that asks
/// for it holds the others, and asks again. Its text is copied once more.
fn terms(ctx: &ReqCtx) -> (Duration, u64) {
    if ctx.part_of_list {
        (Duration::ZERO, 2)
    } else {
        (RESERVE_WAIT, 1)
    }
}

/// What a route reads of the nodes.
struct View {
    ask: Ask,
    bucket_minutes: i64,
    churn: bool,
    /// The room for what the sums begin with (the queue list).
    at_first: u64,
    end: Instant,
}

impl View {
    /// The rows of `kinds` in `span`.
    fn of(ctx: &ReqCtx, kinds: &[&str], span: Span) -> View {
        View {
            ask: Ask {
                tenant: Some(ctx.tenant.clone()),
                ..Ask::of(kinds, span.from_us, span.to_us)
            },
            bucket_minutes: span.bucket_minutes,
            churn: false,
            at_first: 0,
            end: ends(ctx),
        }
    }
}

impl RaftFacade {
    /// The answer of a view: its window read slice by slice from every node
    /// into the sums that `make` begins, all of it paid from the answers
    /// budget until the body is sent.
    async fn read_view<F, M, Fut>(
        &self,
        ctx: &ReqCtx,
        view: View,
        make: M,
    ) -> Result<ApiOut, RsmError>
    where
        F: Fold,
        M: Fn() -> Fut,
        Fut: Future<Output = Result<F, RsmError>>,
    {
        let nodes = Members {
            facade: self,
            churn: view.churn,
        };
        let budget = answer_permit::budget_of(ctx);
        let room = budget.stats().room_bytes;
        let (wait, copies) = terms(ctx);
        let plan = gather::Plan {
            ask: view.ask,
            bucket_minutes: view.bucket_minutes,
            at_first: view.at_first,
            wait,
            end: view.end,
            first_us: gather::FIRST_SLICE_US,
            most: gather::most_per_node(room, gather::Nodes::members(&nodes).len()),
            copies,
            budget,
        };
        let read = gather::read_in_slices(&nodes, &plan, make).await?;
        Ok(ApiOut {
            permit: Some(Arc::new(read.permit)),
            ..ApiOut::json(200, read.text)
        })
    }
}

/// The 400 of a filter that cannot be read, in the view's own words.
fn bad_filter(error: &str) -> ApiOut {
    ApiOut::json(400, json!({ "error": error }).to_string())
}

/// The filter object built the way `filters_from_query`
/// (handlers/mod.rs ≈671) does: the listed keys with a non-empty value.
pub(super) fn filters(query: Option<&str>, keys: &[&str]) -> Map<String, Value> {
    let q = super::query_map(query);
    keys.iter()
        .filter_map(|k| {
            q.get(*k)
                .filter(|v| !v.is_empty())
                .map(|v| (k.to_string(), Value::String(v.clone())))
        })
        .collect()
}

/// `[from, to)` of a filter object as the views resolve it (default the last
/// hour); an unparsable bound falls back to the default (the view itself
/// answers the error).
fn window(f: &Map<String, Value>, now: i64) -> (i64, i64) {
    let get = |k: &str| {
        f.get(k)
            .and_then(Value::as_str)
            .and_then(model::parse_ts_us)
    };
    let to = get("to").unwrap_or(now);
    let from = get("from").unwrap_or(to - 3_600_000_000);
    (from.min(to), to.max(from) + 1)
}

impl RaftFacade {
    /// `GET /api/v1/analytics/system-metrics` — `get_system_metrics_v1`:
    /// every node makes the points of its own system rows.
    pub(super) async fn api_system_metrics(
        &self,
        ctx: ReqCtx,
        query: Option<&str>,
    ) -> Result<ApiOut, RsmError> {
        let f = filters(query, &nv::SYSTEM_METRICS_FILTER_KEYS);
        let fold = match SystemMetricsFold::new(&f, super::super::wall_micros()) {
            Ok(fold) => fold,
            Err(e) => return Ok(bad_filter(&e)),
        };
        let mut view = View::of(&ctx, &["system"], fold.span());
        view.ask.points = Some(fold.points());
        self.read_view(&ctx, view, || ready(Ok(fold.clone()))).await
    }

    /// `GET /api/v1/analytics/worker-metrics` — `get_worker_metrics_timeseries_v1`
    /// over every node's worker rows (and, for its per-queue part, every
    /// tenant's queue rows, merged).
    pub(super) async fn api_worker_metrics(
        &self,
        ctx: ReqCtx,
        query: Option<&str>,
    ) -> Result<ApiOut, RsmError> {
        let f = filters(query, &nv::WORKER_METRICS_FILTER_KEYS);
        let fold = match WorkerMetricsFold::new(&f, super::super::wall_micros()) {
            Ok(fold) => fold,
            Err(e) => return Ok(bad_filter(&e)),
        };
        let mut view = View::of(&ctx, &["worker", "queue"], fold.span());
        view.ask.tenant = None;
        view.ask.totals = true;
        self.read_view(&ctx, view, || ready(Ok(fold.clone()))).await
    }

    /// `GET /api/v1/status` — `get_status_v3`: the node rows of every node
    /// (the window, the last five minutes for the worker list, and each node's
    /// older totals), plus the replicated state ([`RaftFacade::status_state`]).
    /// With a queue, namespace or task filter also the tenant's queue rows.
    pub(super) async fn api_status_v3(
        &self,
        ctx: ReqCtx,
        query: Option<&str>,
    ) -> Result<ApiOut, RsmError> {
        let f = filters(query, &nv::STATUS_FILTER_KEYS);
        let f = match StatusFilters::of(&f, super::super::wall_micros()) {
            Ok(f) => f,
            Err(e) => return Ok(bad_filter(&e)),
        };
        let kinds: &[&str] = if f.of_queues() {
            &["worker", "system", "queue"]
        } else {
            &["worker", "system"]
        };
        let mut view = View::of(&ctx, kinds, f.span());
        view.ask.totals = true;
        view.ask.queue = f.queue().map(str::to_string);
        view.churn = f.of_queues();
        view.at_first = self.queue_list_bytes(&ctx.tenant, view.end).await?;
        let end = view.end;
        self.read_view(&ctx, view, || async {
            let state = self.status_state(&ctx.tenant, end).await?;
            Ok(StatusFold::new(f.clone(), state))
        })
        .await
    }

    /// The replicated half of `get_status_v3`: the tenant's queues with their
    /// counts, the live leases and the dead letters.
    async fn status_state(&self, tenant: &str, end: Instant) -> Result<StatusState, RsmError> {
        let queues: Vec<StatusQueue> = self
            .queue_stats(tenant, Some(end), false)
            .await?
            .into_iter()
            .map(|s| status_queue(tenant, s))
            .collect();
        let store = self.store.clone();
        let t = tenant.to_string();
        let now = super::super::wall_micros();
        let (leases, dlq) = tokio::task::spawn_blocking(move || {
            store.read_until(Some(end), |r| {
                let mut leases = Vec::new();
                let mut qs = Vec::new();
                crate::rsm::moving::scan_awake_queues(r, &t, usize::MAX, &mut |q, _| {
                    qs.push(q.to_string());
                    true
                })?;
                for q in qs {
                    let mut pids = Vec::new();
                    r.scan_queue_partitions(&t, &q, None, usize::MAX, &mut |pid| {
                        pids.push(pid);
                        true
                    })?;
                    for pid in pids {
                        r.scan_cursors(pid, usize::MAX, &mut |_, c| {
                            if c.lease_expires_at_us.is_some_and(|e| e > now) {
                                leases.push(StatusLease {
                                    partition_id: pid,
                                    committed: c.committed,
                                    batch_end: c.batch_end.map(|e| e as i64),
                                    lease_expires_us: c.lease_expires_at_us,
                                });
                            }
                            true
                        })?;
                    }
                }
                let mut errors: std::collections::BTreeMap<Option<String>, i64> =
                    std::collections::BTreeMap::new();
                let mut pids = std::collections::HashSet::new();
                // Heads only (the payloads were copied on every poll), and
                // at most `DLQ_SCAN_MAX_ROWS` of them.
                let (rows, _) = super::reads::scan_dlq_heads(
                    r,
                    &t,
                    None,
                    None,
                    super::reads::DLQ_SCAN_MAX_ROWS,
                )?;
                for (_, _, _, row) in &rows {
                    pids.insert(row.pid);
                    let e = Some(row.error.clone()).filter(|e| !e.is_empty());
                    *errors.entry(e).or_default() += 1;
                }
                Ok((
                    leases,
                    StatusDlq {
                        current_messages: rows.len() as i64,
                        affected_partitions: pids.len() as i64,
                        errors: errors
                            .into_iter()
                            .map(|(error, count)| DlqErrorCount { error, count })
                            .collect(),
                    },
                ))
            })
        })
        .await
        .map_err(|e| RsmError::Internal(format!("status read: {e}")))?
        .map_err(super::read_error)?;
        Ok(StatusState {
            queues,
            leases,
            dlq,
        })
    }
}

/// A queue as the status view reads it.
fn status_queue(tenant: &str, s: stats::QueueStat) -> StatusQueue {
    StatusQueue {
        id: uuid_bytes_to_string(&s.cfg.id),
        tenant: tenant.to_string(),
        name: s.name,
        namespace: s.cfg.namespace.filter(|v| !v.is_empty()),
        task: s.cfg.task.filter(|v| !v.is_empty()),
        partitions: s.fig.parts,
        total_messages: s.fig.total,
        pending_messages: s.fig.pending.max(s.fig.processing),
        processing_messages: s.fig.processing,
        completed_messages: (s.fig.total - s.fig.pending - s.dead_letter).max(0),
    }
}

/// A queue as the queue views read it: its `queen.queues` columns and its live
/// figures (the `queen.stats` 'queue' row and the group count).
fn queue_now(s: stats::QueueStat, groups: i64) -> QueueNow {
    QueueNow {
        meta: QueueMeta {
            name: s.name,
            namespace: s.cfg.namespace.filter(|v| !v.is_empty()),
            task: s.cfg.task.filter(|v| !v.is_empty()),
            created_us: s.cfg.created_at_us,
        },
        pending: s.fig.pending.max(s.fig.processing),
        processing: s.fig.processing,
        dead_letter: s.dead_letter,
        retained_bytes: s.retained,
        partitions: s.fig.parts,
        groups,
    }
}

/// The most a queue takes in memory while the queue list is read: its row
/// beside its figures, then the view's own form of it.
fn queue_bytes(name: &str, c: &QueueConfig) -> u64 {
    let text = |t: &Option<String>| t.as_ref().map_or(0, String::len);
    let strings = name.len() + text(&c.namespace) + text(&c.task) + c.retention_sink_hold.len();
    let route = c.route().map_or(0, |r| {
        let sources = r.sources.iter().map(|s| s.queue.len() + s.where_json.len());
        let names = r.readers.iter().chain(&r.holders).map(String::len);
        sources.chain(names).map(|len| len + 64).sum::<usize>() + 16 * r.marks.len()
    });
    (1_024 + 3 * strings + route) as u64
}

/// The raw query as the queue views read it: every key, empty values
/// included (`namespace=` filters on the empty namespace in `get_workload_v1`).
fn raw_filters(query: Option<&str>) -> Map<String, Value> {
    super::query_map(query)
        .into_iter()
        .map(|(k, v)| (k, Value::String(v)))
        .collect()
}

impl RaftFacade {
    /// About what the tenant's queue list takes while it is read
    /// ([`RaftFacade::queue_catalog`]), counted without keeping any of it.
    async fn queue_list_bytes(&self, tenant: &str, end: Instant) -> Result<u64, RsmError> {
        let store = self.store.clone();
        let tenant = tenant.to_string();
        tokio::task::spawn_blocking(move || {
            store.read_until(Some(end), |r| {
                let mut bytes = 0;
                crate::rsm::route::scan_visible(r, &tenant, &mut |name, cfg| {
                    bytes += queue_bytes(name, &cfg);
                    true
                })?;
                Ok(bytes)
            })
        })
        .await
        .map_err(|e| RsmError::Internal(format!("queue count: {e}")))?
        .map_err(super::read_error)
    }

    /// The tenant's queues for the queue views, each with its figures now
    /// ([`QueueNow`]).
    async fn queue_catalog(&self, tenant: &str, end: Instant) -> Result<Catalog, RsmError> {
        let stats = self.queue_stats(tenant, Some(end), false).await?;
        let store = self.store.clone();
        let tenant = tenant.to_string();
        tokio::task::spawn_blocking(move || {
            store.read_until(Some(end), |r| {
                let mut queues = Vec::with_capacity(stats.len());
                for s in stats {
                    let mut groups = 0i64;
                    r.scan_groups(&tenant, &s.name, usize::MAX, &mut |_, g| {
                        if g.meta.partition_name.is_empty() {
                            groups += 1;
                        }
                        true
                    })?;
                    queues.push(queue_now(s, groups));
                }
                Ok(Catalog::new(queues))
            })
        })
        .await
        .map_err(|e| RsmError::Internal(format!("group count read: {e}")))?
        .map_err(super::read_error)
    }

    /// What a view of the tenant's queues reads: rows of `kinds`, of `queue`
    /// when it names one, this node's churn, and the queue list.
    async fn queue_view(
        &self,
        ctx: &ReqCtx,
        kinds: &[&str],
        span: Span,
        queue: Option<&str>,
    ) -> Result<View, RsmError> {
        let mut view = View::of(ctx, kinds, span);
        view.ask.queue = queue.map(str::to_string);
        view.churn = true;
        view.at_first = self.queue_list_bytes(&ctx.tenant, view.end).await?;
        Ok(view)
    }

    /// `GET /api/v1/analytics/queue-ops` — `get_queue_ops_v1`.
    pub(super) async fn api_queue_ops_v1(
        &self,
        ctx: ReqCtx,
        query: Option<&str>,
    ) -> Result<ApiOut, RsmError> {
        let f = match QueueFilters::of(&raw_filters(query), super::super::wall_micros()) {
            Ok(f) => f,
            Err(e) => return Ok(bad_filter(&e)),
        };
        let view = self
            .queue_view(&ctx, &["queue", "backlog"], f.span(), f.queue())
            .await?;
        let end = view.end;
        self.read_view(&ctx, view, || async {
            let queues = self.queue_catalog(&ctx.tenant, end).await?;
            Ok(QueueOpsFold::new(f.clone(), queues))
        })
        .await
    }

    /// `GET /api/v1/analytics/queue-parked-replicas` —
    /// `get_queue_parked_per_replica_v1`.
    pub(super) async fn api_parked_replicas_v1(
        &self,
        ctx: ReqCtx,
        query: Option<&str>,
    ) -> Result<ApiOut, RsmError> {
        let f = match QueueFilters::of(&raw_filters(query), super::super::wall_micros()) {
            Ok(f) => f,
            Err(e) => return Ok(bad_filter(&e)),
        };
        let mut view = View::of(&ctx, &["parked"], f.span());
        view.ask.queue = f.queue().map(str::to_string);
        self.read_view(&ctx, view, || ready(Ok(ParkedFold::new(f.clone()))))
            .await
    }

    /// `GET /api/v1/analytics/workload` — `get_workload_v1` (400 on an
    /// unknown `groupBy`). It reads the rows of every queue, also with a
    /// `queue` filter: its `tenant` adds them all up.
    pub(super) async fn api_workload_v1(
        &self,
        ctx: ReqCtx,
        query: Option<&str>,
    ) -> Result<ApiOut, RsmError> {
        let f = match WorkloadFilters::of(&raw_filters(query), super::super::wall_micros()) {
            Ok(f) => f,
            Err(e) => return Ok(bad_filter(&e)),
        };
        let view = self.queue_view(&ctx, &["queue"], f.span(), None).await?;
        let end = view.end;
        self.read_view(&ctx, view, || async {
            let queues = self.queue_catalog(&ctx.tenant, end).await?;
            Ok(WorkloadFold::new(f.clone(), queues))
        })
        .await
    }

    /// `GET /api/v1/analytics/retention` — `get_retention_timeseries_v1`, over
    /// the retention steps this node keeps (a few thousand at most). The queue
    /// list is what it has to pay for.
    pub(super) async fn api_retention_v1(
        &self,
        ctx: ReqCtx,
        query: Option<&str>,
    ) -> Result<ApiOut, RsmError> {
        let f = raw_filters(query);
        let now = super::super::wall_micros();
        let (from, to) = window(&f, now);
        let end = ends(&ctx);
        let bytes = self.queue_list_bytes(&ctx.tenant, end).await?;
        let budget = answer_permit::budget_of(&ctx);
        let (wait, copies) = terms(&ctx);
        let mut permit = gather::room(&budget, bytes, wait).await?;
        let queues = self.queue_catalog(&ctx.tenant, end).await?;
        let rows = self.local_metrics.retention_rows(&ctx.tenant, from, to);
        let out = match retention_json(&f, now, &rows, &queues) {
            Ok(v) if v.get("error").is_some() => ApiOut::json(400, v.to_string()),
            Ok(v) => ApiOut::json(200, v.to_string()),
            Err(e) => bad_filter(&e),
        };
        answer_permit::fit(&mut permit, out.body.len() * copies as usize);
        Ok(ApiOut {
            permit: Some(Arc::new(permit)),
            ..out
        })
    }

    /// `GET /api/v1/analytics/queue-lag` — `get_queue_lag_v1`: a bare array,
    /// which has nowhere to name the nodes it lacks.
    pub(super) async fn api_queue_lag_v1(
        &self,
        ctx: ReqCtx,
        query: Option<&str>,
    ) -> Result<ApiOut, RsmError> {
        let f = match QueueFilters::of_lag(&raw_filters(query), super::super::wall_micros()) {
            Ok(f) => f,
            Err(e) => return Ok(bad_filter(&e)),
        };
        let view = self
            .queue_view(&ctx, &["queue"], f.span(), f.queue())
            .await?;
        let end = view.end;
        self.read_view(&ctx, view, || async {
            let queues = self.queue_catalog(&ctx.tenant, end).await?;
            Ok(QueueLagFold::new(f.clone(), queues))
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_peer_that_does_not_answer_is_said_once_a_minute() {
        let mut said = BTreeMap::new();
        let t0 = Instant::now();
        let every = Duration::from_secs(60);
        assert_eq!(gather_miss_turn(&mut said, 2, t0, every), Some(0));
        // Every refresh inside the minute is counted, not said.
        for s in 1..=3 {
            assert_eq!(
                gather_miss_turn(&mut said, 2, t0 + Duration::from_secs(s * 10), every),
                None
            );
        }
        // Another peer has its own minute.
        assert_eq!(
            gather_miss_turn(&mut said, 3, t0 + Duration::from_secs(5), every),
            Some(0)
        );
        assert_eq!(
            gather_miss_turn(&mut said, 2, t0 + Duration::from_secs(61), every),
            Some(3),
            "the next line counts the misses it did not say"
        );
        assert_eq!(
            gather_miss_turn(&mut said, 2, t0 + Duration::from_secs(62), every),
            None
        );
    }

    #[test]
    fn a_gathered_answer_names_the_missing_nodes() {
        fn written(fold: &impl Fold, missing: &[u64]) -> Value {
            let mut text = String::new();
            fold.write(missing, &mut |piece| {
                text.push_str(piece);
                Ok(())
            })
            .expect("written");
            serde_json::from_str(&text).expect("json")
        }
        let f = QueueFilters::of(&Map::new(), 0).expect("no filter");
        let parked = ParkedFold::new(f.clone());
        assert_eq!(written(&parked, &[])["nodesMissing"], json!([]));
        assert_eq!(written(&parked, &[2, 3])["nodesMissing"], json!([2, 3]));
        // An error keeps its shape and its 400.
        let bad = bad_filter("nope");
        assert_eq!(bad.status, 400);
        let body: Value = serde_json::from_str(&bad.body).expect("json");
        assert_eq!(body, json!({"error": "nope"}));
        // A bare array has nowhere to carry it.
        let lag = QueueLagFold::new(f, Catalog::default());
        assert_eq!(written(&lag, &[2]), json!([]));
    }

    /// A read ends after `QUEEN_LIST_READ_TIMEOUT_MS`, and one sub-cluster's
    /// part of a list when the node that asked for it stops waiting.
    #[test]
    fn every_dashboard_read_has_an_end() {
        let soon = Duration::from_secs(2);
        let mut ctx = ReqCtx::new("t", crate::rsm::facade::Deadline::after(soon));
        let began = Instant::now();
        let end = ends(&ctx);
        assert!(end >= began + list_read_timeout());
        assert!(end <= Instant::now() + list_read_timeout());
        ctx.part_of_list = true;
        assert!(ends(&ctx) <= Instant::now() + soon);
    }

    /// A view's list of the queues says what their listing says
    /// (`GET /api/v1/resources/queues`), and is paid for before it is made.
    #[tokio::test(flavor = "multi_thread", worker_threads = 3)]
    async fn the_queue_list_is_paid_for_and_says_the_same() {
        use crate::membudget::ByteBudget;
        use crate::rsm::facade::{
            pop_stream, AckReq, ApiReq, Deadline, PopOptions, PopReq, PushReq, Rsm, RsmBuildCtx,
        };
        // A small store map keeps the sparse file tiny on a laptop.
        std::env::set_var("QUEEN_RAFT_MAP_BYTES", (256usize << 20).to_string());
        let dir = std::env::temp_dir().join(format!("queen-dash-queues-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let facade = RaftFacade::open(&RsmBuildCtx {
            data_dir: dir.display().to_string(),
            notifier: crate::notify::Notifier::new(false),
            disk_high_pct: 85.0,
            disk_low_pct: 80.0,
        })
        .expect("open facade");
        const TENANT: &str = "dash-queues";
        let ctx = || ReqCtx::new(TENANT, Deadline::after(Duration::from_secs(30)));
        let end = || Instant::now() + Duration::from_secs(30);
        let api = |method: &str, path: &str, body: Value| {
            let req = ApiReq {
                method: method.into(),
                path: path.into(),
                query: None,
                body: body.to_string().into_bytes(),
            };
            facade.api(ctx(), req)
        };
        let push = |items: Vec<Value>| {
            let raw = json!({ "items": items }).to_string().into_bytes();
            facade.push(ctx(), PushReq { raw })
        };
        for (queue, namespace, task) in [
            ("billing", "money", "invoices"),
            ("shop", "sales", ""),
            ("idle", "", ""),
        ] {
            let body = json!({"queue": queue, "namespace": namespace, "task": task,
                              "options": {"deadLetterQueue": true}});
            let out = api("POST", "/api/v1/configure", body).await;
            assert_eq!(out.expect("configure").status, 200);
        }
        let item = |queue: &str, partition: usize, n: usize| {
            json!({"queue": queue, "partition": format!("p{partition}"), "payload": {"n": n},
                   "transactionId": format!("{queue}-{n}")})
        };
        let items = (0..7).map(|n| item("billing", n % 2, n));
        let items = items.chain((0..5).map(|n| item("shop", 0, n)));
        push(items.collect()).await.expect("push");
        let pop = |queue: &str, group: Option<&str>, batch: u32| {
            facade.pop_wildcard(
                ctx(),
                PopReq {
                    queue: queue.into(),
                    group: group.map(str::to_string),
                    batch,
                    auto_ack: false,
                    wait: false,
                    timeout_ms: 1_000,
                    options: PopOptions {
                        subscription_mode: "all".into(),
                        ..Default::default()
                    },
                },
            )
        };
        // Two are leased, by a group; one of the other queue is a dead letter.
        pop("billing", Some("g1"), 2).await.expect("pop");
        let got: Value =
            serde_json::from_str(&pop("shop", None, 1).await.expect("pop").body).expect("json");
        let ack = json!({"consumerGroup": "__QUEUE_MODE__", "acknowledgments": [{
            "transactionId": got["messages"][0]["transactionId"], "status": "dlq",
            "partitionId": got["partitionId"], "leaseId": got["leaseId"]}]});
        facade
            .ack(
                ctx(),
                AckReq {
                    queue: Some("shop".into()),
                    group: "__QUEUE_MODE__".into(),
                    raw: ack.to_string().into_bytes(),
                },
            )
            .await
            .expect("ack");

        // The rows of an answered call are a few ms away from another reader.
        let mut listing = Vec::new();
        let n = |q: &Value, p: &str| q.pointer(p).and_then(Value::as_i64).unwrap_or(-1);
        for _ in 0..400 {
            listing = facade.queue_snapshots(&ctx()).await.expect("the listing");
            let sum = |p: &str| listing.iter().map(|q| n(q, p)).sum::<i64>();
            if sum("/messages/deadLetter") == 1 && sum("/messages/processing") == 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        listing.sort_by_key(|q| q["name"].to_string());
        let names: Vec<&Value> = listing.iter().map(|q| &q["name"]).collect();
        assert_eq!(names, ["billing", "idle", "shop"]);
        let some = |q: &Value, k: &str| {
            let text = q[k].as_str().expect("a text");
            (!text.is_empty()).then(|| text.to_string())
        };
        let mut state = facade.status_state(TENANT, end()).await.expect("state");
        state.queues.sort_by(|a, b| a.name.cmp(&b.name));
        assert_eq!(state.queues.len(), listing.len());
        for (s, q) in state.queues.iter().zip(&listing) {
            let processing = n(q, "/messages/processing");
            let want = StatusQueue {
                id: some(q, "id").expect("an id"),
                tenant: TENANT.into(),
                name: some(q, "name").expect("a name"),
                namespace: some(q, "namespace"),
                task: some(q, "task"),
                partitions: n(q, "/partitions"),
                total_messages: n(q, "/messages/total"),
                // The listing gives pending without what is leased.
                pending_messages: n(q, "/messages/pending") + processing,
                processing_messages: processing,
                completed_messages: n(q, "/messages/completed"),
            };
            assert_eq!(*s, want);
        }
        assert_eq!(state.leases.len(), 1);
        assert_eq!(state.dlq.current_messages, 1);
        let catalog = facade.queue_catalog(TENANT, end()).await.expect("catalog");
        let now = catalog.queues();
        assert_eq!(now.len(), listing.len());
        for (s, q) in now.iter().zip(&listing) {
            let processing = n(q, "/messages/processing");
            let want = QueueNow {
                meta: QueueMeta {
                    name: some(q, "name").expect("a name"),
                    namespace: some(q, "namespace"),
                    task: some(q, "task"),
                    created_us: some(q, "createdAt")
                        .and_then(|t| model::parse_ts_us(&t))
                        .expect("a time"),
                },
                pending: n(q, "/messages/pending") + processing,
                processing,
                dead_letter: n(q, "/messages/deadLetter"),
                retained_bytes: n(q, "/retainedBytes"),
                partitions: n(q, "/partitions"),
                // The one that took its messages without a group has one too.
                groups: i64::from(q["name"] != "idle"),
            };
            assert_eq!(*s, want);
        }

        // This many take more than half of 512 KiB while they are read. The
        // refusal is about them alone: a tenant without a queue is answered.
        let long = "q".repeat(100);
        let mut left: Vec<usize> = (0..140).collect();
        let give_up = Instant::now() + Duration::from_secs(60);
        while !left.is_empty() {
            assert!(Instant::now() < give_up, "{} are not made", left.len());
            let made = left.iter().map(|i| {
                let body = json!({"queue": format!("{long}{i}"), "namespace": long, "task": long});
                api("POST", "/api/v1/configure", body)
            });
            // Each opens its queue log: on a slow disk some are told to come
            // back.
            let made = futures_util::future::join_all(made).await;
            let done = |out: &Result<ApiOut, RsmError>| matches!(out, Ok(o) if o.status == 200);
            let not_yet = left.iter().zip(&made).filter(|(_, out)| !done(out));
            left = not_yet.map(|(i, _)| *i).collect();
        }
        let bytes = facade.queue_list_bytes(TENANT, end()).await.expect("bytes");
        assert!((256 << 10..512 << 10).contains(&bytes), "{bytes}");
        let list = facade.queue_catalog(TENANT, end()).await.expect("catalog");
        assert_eq!(list.queues().len(), 143);
        drop(list);
        let (small, large) = (
            ByteBudget::new("t", 512 << 10),
            ByteBudget::new("t", 64 << 20),
        );
        for path in [
            "/api/v1/status",
            "/api/v1/analytics/queue-ops",
            "/api/v1/analytics/queue-lag",
            "/api/v1/analytics/workload",
            "/api/v1/analytics/retention",
        ] {
            let call = |tenant: &str, budget: &ByteBudget| {
                let c = ReqCtx {
                    answers: Some(pop_stream::Budget(budget.clone())),
                    ..ReqCtx::new(tenant, Deadline::after(Duration::from_secs(30)))
                };
                let req = ApiReq {
                    method: "GET".into(),
                    path: path.into(),
                    query: None,
                    body: Vec::new(),
                };
                facade.api(c, req)
            };
            match call(TENANT, &small).await {
                Err(RsmError::Rejected { code, .. }) => assert_eq!(code, "read_too_large"),
                other => panic!("{path}: {other:?}"),
            }
            assert_eq!(small.stats().held_bytes, 0, "{path}");
            for (tenant, budget) in [("dash-no-queues", &small), (TENANT, &large)] {
                let out = call(tenant, budget).await;
                let out = out.unwrap_or_else(|e| panic!("{path} of {tenant}: {e}"));
                assert_eq!(out.status, 200, "{path} of {tenant}: {}", out.body);
            }
        }
        facade.shutdown().await;
        let _ = std::fs::remove_dir_all(&dir);
    }
}
