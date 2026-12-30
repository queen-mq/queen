//! Phase-2 Queen API over the ordered state machine.

use std::collections::BTreeMap;

use serde_json::{json, Map, Value};

use super::RaftFacade;
use crate::frames::{uuid_bytes_to_string, uuid_string_to_bytes};
use crate::rsm::batcher::{Command, Reply};
use crate::rsm::effect::{Effect, QueueConfig, QuotaKind, StreamsQueryRow};
use crate::rsm::facade::{ApiOut, ApiReq, ReqCtx, RsmError};
use crate::rsm::lives;
use crate::rsm::planner::EffectsCommand;
use crate::rsm::replicator::{ProposeError, Replicator};
use crate::rsm::store::keys::{self, Counter};
use crate::rsm::store::rows;
use crate::rsm::store::{Keyspace, Reads, Store, StoreError, TypedReads};

mod admin;
mod dash;
pub(super) mod delete;
mod feed;
mod health;
mod json_out;
mod limits;
mod link;
mod offsets;
mod positions;
pub(in crate::rsm::facade) use reads::{distinct_fetch_entries, iso_ms, kafka_groups};
mod reads;
mod stats;
mod streams;

/// The answer to a peer's `/raft/v1/local` gather (D17: node-local data,
/// cluster views gather from every node). `{"kind":"node"}` is this node's
/// block of the Raft view.
pub(super) fn local_gather(
    repl: &crate::rsm::replicator::node::NodeReplicator<crate::rsm::store::heed_store::HeedStore>,
    store: &crate::rsm::store::heed_store::HeedStore,
    body: &[u8],
) -> Result<bytes::Bytes, String> {
    let req: Value = serde_json::from_slice(body).map_err(|e| format!("bad gather: {e}"))?;
    match req.get("kind").and_then(Value::as_str) {
        Some("node") => Ok(bytes::Bytes::from(
            admin::local_node_json(repl, store).to_string(),
        )),
        Some("rows") => {
            let from = req.get("fromUs").and_then(Value::as_i64).unwrap_or(0);
            let to = req.get("toUs").and_then(Value::as_i64).unwrap_or(i64::MAX);
            let totals = req.get("totals").and_then(Value::as_bool).unwrap_or(false);
            let rows = crate::rsm::dashboard::store::global()
                .map(|s| s.range_with_totals(from, to, totals))
                .unwrap_or_default();
            serde_json::to_vec(&rows)
                .map(bytes::Bytes::from)
                .map_err(|e| format!("rows answer: {e}"))
        }
        Some("queueSums") => {
            let tenant = req.get("tenant").and_then(Value::as_str).unwrap_or("");
            let from = req.get("fromUs").and_then(Value::as_i64).unwrap_or(0);
            serde_json::to_vec(&health::local_queue_sums(tenant, from))
                .map(bytes::Bytes::from)
                .map_err(|e| format!("queue sums answer: {e}"))
        }
        other => Err(format!("unknown gather kind {other:?}")),
    }
}

/// `ctx` under a fresh request id, for one more command of the same request.
/// A request id names ONE command: the batcher answers a command whose id it
/// has seen as a replay of that command, without running it
/// (a queue delete's chunks, `planner/deleting.rs`). Until 2026-11-16 a queue's delete
/// sent its filtered groups' hidden queues and then the queue itself under the
/// caller's one id, and a group's delete sent its hidden queue under the id
/// of its own first command: only the first delete ran, every other one was
/// answered as done, and the queue stayed (same id, same messages, a push of
/// the same id answered `duplicate`) behind a `deleted: true`.
pub(super) fn next_command(ctx: &ReqCtx) -> ReqCtx {
    ReqCtx {
        request_id: crate::util::uuidv7_bytes(),
        ..ctx.clone()
    }
}

/// How often a configure is made again from the queue as it is by then, when
/// another call began or changed a reading between its read and its entry
/// ([`still_reading`]).
const CONFIGURE_AGAIN: usize = 3;

/// A configure that was sent, and what came back.
struct SentConfigure {
    reply: Reply,
    cfg: QueueConfig,
    /// It adds a source with its history.
    start_all: bool,
}

impl RaftFacade {
    /// A route's answer. That of a list which other groups have parts of says
    /// what this part has ([`ApiOut::lives`]).
    pub(super) async fn api_impl(&self, ctx: ReqCtx, req: ApiReq) -> Result<ApiOut, RsmError> {
        if !ctx.part_of_list {
            return self.api_answer(ctx, req).await;
        }
        let tenant = ctx.tenant.clone();
        let before = self.lives(&tenant).await?;
        let mut out = self.api_answer(ctx, req).await?;
        out.lives = Some(lives::throughout(&before, self.lives(&tenant).await?));
        Ok(out)
    }

    /// Where the namespaces of `tenant` live, by this node's own copy.
    async fn lives(&self, tenant: &str) -> Result<Vec<lives::Lives>, RsmError> {
        let (store, place) = (self.store.clone(), self.place.clone());
        let tenant = tenant.to_string();
        let read = move || store.read(|r| lives::lives_in(r, &place, &tenant));
        tokio::task::spawn_blocking(read)
            .await
            .map_err(|e| RsmError::Internal(format!("where namespaces live: {e}")))?
            .map_err(read_error)
    }

    /// "Not found" is said of the cluster, by a node whose own copy may be
    /// behind: a write is answered before it applies here, and by other nodes.
    /// So the node catches up and looks once more. When it cannot, that is the
    /// answer, and the call is sent again. Until 2026-12-25 it was so only for a
    /// thing looked for by its id: a node that was cut off from its cluster said
    /// "not found" of whatever the cluster had made since, as of a stream's new
    /// partition (Jepsen `mv-streams-part`).
    async fn api_answer(&self, ctx: ReqCtx, req: ApiReq) -> Result<ApiOut, RsmError> {
        let no_such_route = || {
            let body = json!({"code":"no_such_route","error":"not found","path":req.path});
            ApiOut::json(404, body.to_string())
        };
        match self.api_once(ctx.clone(), &req).await? {
            None => return Ok(no_such_route()),
            Some(out) if out.status != 404 => return Ok(out),
            Some(_) => {}
        }
        self.linearizable(&ctx).await?;
        let out = self.api_once(ctx, &req).await?;
        Ok(out.unwrap_or_else(no_such_route))
    }

    /// What this node's own copy says. `None`: there is no such route.
    async fn api_once(&self, ctx: ReqCtx, req: &ApiReq) -> Result<Option<ApiOut>, RsmError> {
        self.serves_route(&ctx, req).await?;
        let out = match (req.method.as_str(), req.path.as_str()) {
            ("POST", "/api/v1/configure") => self.api_configure(ctx, &req.body).await,
            ("GET", "/api/v1/resources/queues") => {
                self.api_list_queues(ctx, req.query.as_deref()).await
            }
            ("GET", "/api/v1/resources/partitions") => {
                self.api_partitions(ctx, req.query.as_deref()).await
            }
            ("GET", "/api/v1/resources/overview") => self.api_overview(ctx).await,
            ("GET", "/api/v1/resources/namespaces") => self.api_labels(ctx, true).await,
            ("GET", "/api/v1/resources/tasks") => self.api_labels(ctx, false).await,
            ("DELETE", "/api/v1/resources/tenant") => {
                self.api_delete_tenant(ctx, req.query.as_deref(), &req.body)
                    .await
            }
            ("POST", "/api/v1/resources/quota")
            | ("POST", "/api/v1/system/quota")
            | ("POST", "/api/v1/system/quotas") => self.api_limits_set(ctx, req).await,
            ("POST", "/api/v1/fetch") => self.api_fetch(ctx, &req.body).await,
            ("POST", "/api/v1/feed") => self.api_feed(ctx, &req.body).await,
            ("POST", "/api/v1/fetch/offsets") => self.api_fetch_offsets(ctx, &req.body).await,
            ("POST", "/api/v1/partitions/changed") => {
                self.api_partitions_changed(ctx, &req.body).await
            }
            ("GET", "/api/v1/messages") => self.api_messages(ctx, req.query.as_deref()).await,
            ("GET", "/api/v1/dlq") => self.api_dlq(ctx, req.query.as_deref()).await,
            ("DELETE", "/api/v1/dlq") => self.api_dlq_purge(ctx, req.query.as_deref()).await,
            ("GET", "/api/v1/consumer-groups") => self.api_groups(ctx, None).await,
            ("POST", "/api/v1/consumer-groups/positions") => {
                self.api_group_positions(ctx, &req.body).await
            }
            ("GET", "/api/v1/consumer-groups/lagging") => {
                self.api_lagging_groups(ctx, req.query.as_deref()).await
            }
            ("POST", "/api/v1/traces") => self.api_trace_record(ctx, &req.body).await,
            ("GET", "/api/v1/traces/names") => {
                self.api_trace_names(ctx, req.query.as_deref()).await
            }
            ("GET", "/api/v1/status") => self.api_status_v3(ctx, req.query.as_deref()).await,
            ("GET", "/api/v1/raft/status") => self.api_raft_status(ctx).await,
            ("GET", "/api/v1/raft/members") => self.api_raft_members(ctx).await,
            ("GET", "/api/v1/raft/liveness") => self.api_raft_liveness(ctx).await,
            ("GET", "/api/v1/status/queues") => self.api_status_queues(ctx).await,
            ("GET", "/api/v1/status/health") => {
                self.api_status_health(ctx, req.query.as_deref()).await
            }
            ("GET", "/api/v1/status/analytics") => self.api_status_analytics(ctx).await,
            ("GET", "/api/v1/analytics/system-metrics") => {
                self.api_system_metrics(ctx, req.query.as_deref()).await
            }
            ("GET", "/api/v1/analytics/worker-metrics") => {
                self.api_worker_metrics(ctx, req.query.as_deref()).await
            }
            ("GET", "/api/v1/analytics/queue-lag") => {
                self.api_queue_lag_v1(ctx, req.query.as_deref()).await
            }
            ("GET", "/api/v1/analytics/queue-ops") => {
                self.api_queue_ops_v1(ctx, req.query.as_deref()).await
            }
            ("GET", "/api/v1/analytics/workload") => {
                self.api_workload_v1(ctx, req.query.as_deref()).await
            }
            ("GET", "/api/v1/analytics/queue-parked-replicas") => {
                self.api_parked_replicas_v1(ctx, req.query.as_deref()).await
            }
            ("GET", "/api/v1/analytics/retention") => {
                self.api_retention_v1(ctx, req.query.as_deref()).await
            }
            ("GET", "/api/v1/analytics/dlq-signatures") => {
                self.api_dlq_signatures(ctx, req.query.as_deref()).await
            }
            ("GET", "/api/v1/analytics/partition-liveness") => {
                self.api_partition_liveness(ctx, req.query.as_deref()).await
            }
            ("GET", "/api/v1/system/kv-timers") => self.api_flag_get("kv_timers_enabled").await,
            ("POST", "/api/v1/system/kv-timers") => self.api_limits_set(ctx, req).await,
            ("GET", "/api/v1/system/ephemeral") => self.api_flag_get("ephemeral_enabled").await,
            ("POST", "/api/v1/system/ephemeral") => self.api_limits_set(ctx, req).await,
            ("GET", "/api/v1/system/shared-state") => self.api_shared_state(ctx).await,
            ("GET", "/api/v1/system/link") => self.api_link_status().await,
            ("POST", "/api/v1/system/link/promote") => self.api_link_promote(ctx).await,
            ("POST", "/api/v1/ephemeral/configure") => {
                self.api_ephemeral_configure(ctx, &req.body).await
            }
            ("POST", "/streams/v1/queries") => self.api_streams_register(ctx, &req.body).await,
            ("GET", "/streams/v1/queries") => self.api_streams_list(ctx).await,
            ("POST", "/streams/v1/state/get") => self.api_streams_state_get(ctx, &req.body).await,
            ("POST", "/streams/v1/state/partitions") => {
                self.api_streams_state_partitions(ctx, &req.body).await
            }
            ("POST", "/streams/v1/claim") => self.api_streams_claim(ctx, &req.body).await,
            ("POST", "/streams/v1/cycle") => self.api_streams_cycle(ctx, &req.body).await,
            _ => return self.api_dynamic(&ctx, req).await,
        };
        out.map(Some)
    }

    /// [`Self::submit_effects`] for a test that writes state no route writes
    /// any more (the cursor a seek of 2.9.0 to 2.12.1 left on a filtered
    /// group's source).
    #[cfg(test)]
    pub(crate) async fn submit_effects_for_test(
        &self,
        ctx: &ReqCtx,
        effects: Vec<Effect>,
    ) -> Result<(), RsmError> {
        self.submit_effects(ctx, effects).await
    }

    async fn submit_effects(&self, ctx: &ReqCtx, effects: Vec<Effect>) -> Result<(), RsmError> {
        Self::effects_answer(self.send_effects(ctx, effects).await?)
    }

    async fn send_effects(&self, ctx: &ReqCtx, effects: Vec<Effect>) -> Result<Reply, RsmError> {
        let cmd = Command::Effects(EffectsCommand {
            request_id: ctx.request_id,
            tenant: ctx.tenant.clone(),
            effects,
        });
        self.submit(ctx, cmd).await
    }

    fn effects_answer(reply: Reply) -> Result<(), RsmError> {
        match reply {
            Reply::Done { .. } => Ok(()),
            Reply::Refused(r) if r.code == crate::rsm::link::STANDBY_CODE => Err(RsmError::Standby),
            Reply::Refused(r) if r.retryable => Err(RsmError::Retry { leader_hint: None }),
            Reply::Refused(r) => Err(RsmError::Rejected {
                code: r.code,
                message: r.message,
            }),
            Reply::Retry { hint } => Err(RsmError::Retry {
                leader_hint: hint.map(|h| h.to_string()),
            }),
        }
    }

    /// [`Self::submit_effects`] for a route that makes one effect per row (a
    /// DLQ purge, a seek, a group delete, a streams reset): sent as several
    /// commands of at most 4,096 effects and 8 MiB planned, in order. One entry
    /// of a million effects holds apply on every node for seconds, and past the
    /// follower's frame limit it never replicates (the planner refuses it,
    /// `check_planned_size`). The chunks are not atomic together: each route
    /// orders its effects so that a retry finishes what an interrupted run
    /// left.
    ///
    /// The last command has the caller's request id, every other one an id of
    /// its own ([`next_command`]): the caller's is recorded once everything is
    /// done, and not before. A route can run twice: when a member's answer is
    /// lost, the node that asked it asks another member, with the same id.
    /// Until 2026-12-23 the first command had that id. The second run, which
    /// reads what is left, was answered for its first command what the first
    /// run had recorded: the rows it named stayed, behind a success.
    pub(super) async fn submit_effects_chunked(
        &self,
        ctx: &ReqCtx,
        effects: Vec<Effect>,
    ) -> Result<(), RsmError> {
        const MAX_EFFECTS: usize = 4096;
        const MAX_BYTES: usize = 8 * 1024 * 1024;
        let mut chunk: Vec<Effect> = Vec::new();
        let mut bytes = 0usize;
        for e in effects {
            let b = crate::rsm::planner::keycheck::planned_bytes(std::slice::from_ref(&e));
            if !chunk.is_empty() && (chunk.len() >= MAX_EFFECTS || bytes + b > MAX_BYTES) {
                // Not the last one: `e` comes after it.
                self.submit_effects(&next_command(ctx), std::mem::take(&mut chunk))
                    .await?;
                bytes = 0;
            }
            bytes += b;
            chunk.push(e);
        }
        if !chunk.is_empty() {
            self.submit_effects(ctx, chunk).await?;
        }
        Ok(())
    }

    /// Wait until this node has applied everything the cluster had committed
    /// when the read began (a no-op on a single node). In a cluster every node
    /// serves its own clients and a write waits only for the node that took it,
    /// so a read from local state without this can miss a write another node
    /// already answered.
    pub(super) async fn linearizable(&self, ctx: &ReqCtx) -> Result<(), RsmError> {
        self.repl
            .read_barrier(ctx.deadline.instant())
            .await
            .map(|_| ())
            .map_err(map_propose)
    }

    async fn api_configure(&self, ctx: ReqCtx, body: &[u8]) -> Result<ApiOut, RsmError> {
        let root: Value = serde_json::from_slice(body).map_err(|e| rejected("bad_body", e))?;
        let queue = root
            .get("queue")
            .and_then(Value::as_str)
            .ok_or_else(|| reject("bad_request", "queue is required"))?;
        super::super::check_message_key_names(&ctx.tenant, queue, None, None)?;
        let replace = match root.get("mode") {
            None | Some(Value::Null) => false,
            Some(Value::String(s)) if s == "merge" => false,
            Some(Value::String(s)) if s == "replace" => true,
            Some(v) => {
                return Ok(ApiOut::json(
                    400,
                    json!({"error": format!("mode must be \"merge\" or \"replace\", got {v}")})
                        .to_string(),
                ))
            }
        };
        let mut opts = match root.get("options").and_then(Value::as_object) {
            Some(v) => v.clone(),
            None => root.as_object().cloned().unwrap_or_default(),
        };
        for k in ["queue", "options", "mode"] {
            opts.remove(k);
        }
        for k in ["namespace", "task"] {
            if !opts.contains_key(k) {
                if let Some(s) = root
                    .get(k)
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                {
                    opts.insert(k.to_string(), Value::String(s.to_string()));
                }
            }
        }

        let mut sent = self.send_configure(&ctx, queue, &opts, replace).await?;
        for _ in 0..CONFIGURE_AGAIN {
            if still_reading(&sent.reply).is_none() {
                break;
            }
            sent = self
                .send_configure(&next_command(&ctx), queue, &opts, replace)
                .await?;
        }
        if let Some(out) = still_reading(&sent.reply) {
            return Ok(out);
        }
        Self::effects_answer(sent.reply)?;
        let start_all = sent.start_all;
        // The committed config: the planner completes a reader's settings
        // from its sources (planner/route.rs).
        let cfg = self
            .queue_config_of(&ctx.tenant, queue)
            .await?
            .unwrap_or(sent.cfg);
        // A reader still catching up (started now, or before and not done)
        // goes on within this request's budget.
        let catching = cfg.route().is_some_and(|r| r.catching_up);
        let caught_up = if start_all || catching {
            self.catch_up(&ctx, queue, super::route::CATCH_UP_BUDGET, None)
                .await?
        } else {
            true
        };
        let cfg = if start_all || catching {
            self.queue_config_of(&ctx.tenant, queue)
                .await?
                .unwrap_or(cfg)
        } else {
            cfg
        };
        let mut answer = configured_json(queue, &cfg);
        if cfg.route().is_some() {
            answer["catchingUp"] = Value::Bool(!caught_up);
        }
        Ok(ApiOut::json(200, answer.to_string()))
    }

    /// Put `opts` on `queue` as it is now (`replace`: on the defaults) and send
    /// it.
    async fn send_configure(
        &self,
        ctx: &ReqCtx,
        queue: &str,
        opts: &Map<String, Value>,
        replace: bool,
    ) -> Result<SentConfigure, RsmError> {
        self.linearizable(ctx).await?;
        let store = self.store.clone();
        let tenant = ctx.tenant.clone();
        let q = queue.to_string();
        let (old, reads) = tokio::task::spawn_blocking(move || {
            store.read(|r| {
                let old = r.queue(&tenant, &q)?;
                let mut reads = Vec::new();
                for s in old
                    .iter()
                    .filter_map(|c| c.route())
                    .flat_map(|r| &r.sources)
                {
                    let source = r.queue(&tenant, &s.queue)?;
                    if source.is_some_and(|c| crate::rsm::route::lists_reader(&c, &q)) {
                        reads.push(s.queue.clone());
                    }
                }
                Ok((old, reads))
            })
        })
        .await
        .map_err(|e| RsmError::Internal(format!("configure read: {e}")))?
        .map_err(read_error)?;
        let now = super::wall_micros();
        let mut cfg = if !replace {
            old.clone().unwrap_or_else(|| configured_defaults(now))
        } else {
            configured_defaults(now)
        };
        if let Some(old) = &old {
            cfg.id = old.id;
            cfg.created_at_us = old.created_at_us;
        }
        apply_config_options(&mut cfg, opts)?;
        // Routing (PLAN_ROUTING.md §5): a reading queue's sources.
        if crate::rsm::route::is_hidden(queue) {
            return Err(reject(
                "bad_request",
                "a queue name may not contain U+0001 (the separator of filtered groups)",
            ));
        }
        let reading = ["from", "where", "partitionBy", "start"]
            .iter()
            .any(|k| opts.contains_key(*k));
        if reading && !self.cluster_allows(crate::rsm::effect::VERSION_8) {
            return Err(super::headers_need_version_8());
        }
        let start_all = apply_route_options(&mut cfg, opts, old.as_ref(), &reads, queue)?;
        if !start_all {
            self.start_added_sources_now(ctx, &mut cfg, old.as_ref())
                .await?;
        }
        let reply = self
            .send_effects(
                ctx,
                vec![Effect::QueueUpsert {
                    tenant: ctx.tenant.clone(),
                    queue: queue.to_string(),
                    cfg: cfg.clone(),
                }],
            )
            .await?;
        Ok(SentConfigure {
            reply,
            cfg,
            start_all,
        })
    }

    /// `DELETE /api/v1/resources/queues/:queue` with routing's rules
    /// (PLAN_ROUTING.md §3.5): a queue that reading queues read is deleted
    /// only with `force=true` (their links then read as gone); its filtered
    /// groups' hidden queues go with it. A reader's delete takes it off its
    /// sources' lists (the planner, `planner/route.rs`).
    pub(super) async fn api_delete_queue_routed(
        &self,
        ctx: ReqCtx,
        queue: &str,
        force: bool,
    ) -> Result<ApiOut, RsmError> {
        // Whether the queue exists, and what reads it, is read from this
        // node's own store: it applies first what the cluster committed until
        // now. Until 2026-12-23 it did not. Through a node that was behind, a
        // queue it did not know yet was answered as not found and stayed, and
        // one that a new reader reads was deleted without `force`.
        self.linearizable(&ctx).await?;
        // Again: the barrier may have applied a move of it.
        self.serves_now(&ctx, [queue])?;
        if let Some(cfg) = self.queue_config_of(&ctx.tenant, queue).await? {
            if let Some(r) = cfg.route() {
                let visible: Vec<&String> = r
                    .readers
                    .iter()
                    .filter(|q| !crate::rsm::route::is_hidden(q))
                    .collect();
                if !visible.is_empty() && !force {
                    return Ok(ApiOut::json(
                        409,
                        json!({
                            "deleted": false,
                            "code": "has_readers",
                            "error": format!(
                                "{queue} is read by {}: delete them first, or delete with force=true (their links then read as gone)",
                                visible.iter().map(|q| q.as_str()).collect::<Vec<_>>().join(", ")
                            ),
                            "readers": visible,
                        })
                        .to_string(),
                    ));
                }
                for hidden in r.readers.iter().filter(|q| crate::rsm::route::is_hidden(q)) {
                    // A hidden queue still being deleted (202) or still
                    // written (503) answers for the whole: the queue itself
                    // goes once its hidden ones are gone, and a `DELETE`
                    // again carries on from there.
                    let out = self.api_delete_queue(next_command(&ctx), hidden).await?;
                    if out.status != 200 {
                        return Ok(out);
                    }
                }
            }
        }
        self.api_delete_queue(ctx, queue).await
    }

    async fn api_delete_tenant(
        &self,
        ctx: ReqCtx,
        query: Option<&str>,
        body: &[u8],
    ) -> Result<ApiOut, RsmError> {
        let in_query = query_value(query, "tenant");
        let tenant = match crate::rsm::limits::tenant_to_remove(&ctx.tenant, in_query, body) {
            Ok(tenant) => tenant,
            Err(refused) => return refused,
        };
        // Its queues are listed from this node's own store: it applies first
        // what the cluster committed until now. Until 2026-12-23 it did not.
        // Through a node that was behind, a queue it did not know yet was left
        // out, the leader refused every purge because of it, and the answer
        // told a tenant that nobody wrote to any more to stop writing.
        self.linearizable(&ctx).await?;
        // D6: its queues through the queue delete (no entry names more than
        // a page of partitions), then `TenantPurge` on what holds none.
        let steps = delete::RequestSteps {
            facade: self,
            ctx: ReqCtx {
                tenant: tenant.clone(),
                ..ctx.clone()
            },
        };
        match crate::rsm::planner::deleting::run_tenant_purge(
            &steps,
            &tenant,
            delete::extra_pages(),
        )
        .await?
        {
            Some(deleted) => Ok(ApiOut::json(
                200,
                json!({"success":true,"tenant":tenant,"partitionsDeleted":deleted,"done":true})
                    .to_string(),
            )),
            None => Ok(ApiOut::json(
                503,
                json!({
                    "success": false,
                    "code": "tenant_still_written",
                    "error": format!(
                        "tenant {tenant} kept getting new partitions while it was being purged: stop writing to it and purge it again"
                    ),
                    "tenant": tenant,
                })
                .to_string(),
            )),
        }
    }

    async fn api_list_queues(&self, ctx: ReqCtx, query: Option<&str>) -> Result<ApiOut, RsmError> {
        if query_value(query, "stats").as_deref() == Some("lanes") {
            return self.api_list_queue_lanes(ctx).await;
        }
        let mut rows = self.queue_snapshots(&ctx).await?;
        // A filtered group's hidden queue is the group's, shown with it
        // (`route` on its source), never as a queue of its own.
        rows.retain(|r| {
            r.get("name")
                .and_then(Value::as_str)
                .is_none_or(|n| !crate::rsm::route::is_hidden(n))
        });
        let routes = {
            let store = self.store.clone();
            let until = ctx.walks_until();
            let tenant = ctx.tenant.clone();
            let names: Vec<String> = rows
                .iter()
                .filter_map(|r| r.get("name").and_then(Value::as_str).map(str::to_string))
                .collect();
            tokio::task::spawn_blocking(move || {
                store.read_until(until, |r| {
                    let mut out = std::collections::HashMap::new();
                    for n in names {
                        if let Some(c) = r.queue(&tenant, &n)? {
                            if c.route().is_some() {
                                let route = route_json_read(r, &tenant, &n, &c, false)?;
                                out.insert(n, route);
                            }
                        }
                    }
                    Ok(out)
                })
            })
            .await
            .map_err(|e| RsmError::Internal(format!("route read: {e}")))?
            .map_err(read_error)?
        };
        for row in &mut rows {
            let name = row.get("name").and_then(Value::as_str).map(str::to_string);
            if let (Some(n), Some(o)) = (name, row.as_object_mut()) {
                if let Some(rj) = routes.get(&n) {
                    o.insert("route".to_string(), rj.clone());
                }
            }
        }
        let store = self.store.clone();
        let until = ctx.walks_until();
        let tenant = ctx.tenant.clone();
        let now = super::wall_micros();
        let (kv_rows, kv_bytes, kafka_topics) = tokio::task::spawn_blocking(move || {
            store.read_until(until, |r| {
                let mut kv_rows = 0i64;
                let mut kv_bytes = 0i64;
                r.scan_kv_tenant(&tenant, usize::MAX, &mut |_ns, key, row| {
                    kv_rows += 1;
                    kv_bytes += key.len() as i64 + row.value.len() as i64;
                    true
                })?;
                Ok((kv_rows, kv_bytes, reads::kafka_topics(r, &tenant, now)?))
            })
        })
        .await
        .map_err(|e| RsmError::Internal(format!("kv usage read: {e}")))?
        .map_err(read_error)?;
        // `kafkaTopic`: the queue was created through the Kafka facade (its
        // topic record is pinned to this queue's id). The console reads it
        // to know that pending no consumer group holds is not "unread": a
        // Kafka topic is never read in queue mode.
        for row in &mut rows {
            let kafka = match (
                row.get("name").and_then(Value::as_str),
                row.get("id").and_then(Value::as_str),
            ) {
                (Some(name), Some(id)) => reads::is_kafka_topic(&kafka_topics, name, id),
                _ => false,
            };
            if let Some(o) = row.as_object_mut() {
                o.insert("kafkaTopic".to_string(), Value::Bool(kafka));
            }
        }
        Ok(ApiOut::json(
            200,
            json!({"queues": rows, "kvRows":kv_rows, "kvBytes":kv_bytes, "timerRows":0, "timerBytes":0}).to_string(),
        ))
    }

    /// `GET /api/v1/resources/queues?stats=lanes`: every queue's name, id and
    /// LIVE lane count, and nothing else.
    ///
    /// The default list renders the dashboard's statistics, and those cost a
    /// pass over every partition of the tenant — its row, its cursors and its
    /// retained bytes — plus a scan of every KV row for
    /// the byte totals: seconds of reads at 500k partitions. A client that only
    /// needs to know which queues exist and how many lanes each has (the Kafka
    /// facade re-reads this every few seconds, `HttpQueen::list_queues` in
    /// queen-kafka) pays one key walk of the queue→partition index instead,
    /// which is exact: the index entry and the partition row are written and
    /// removed together (`create_partition` / `del_partition`). The walk stops
    /// after a hundred times the read budget of keys ([`stats`]); a queue past
    /// it counts the lanes of its last walk (the sampler's), or the keys seen.
    async fn api_list_queue_lanes(&self, ctx: ReqCtx) -> Result<ApiOut, RsmError> {
        let store = self.store.clone();
        let until = ctx.walks_until();
        let tenant = ctx.tenant.clone();
        let known = stats::stats_for(&self.store);
        let sub_cluster = self.place.group;
        let now = super::wall_micros();
        let rows = tokio::task::spawn_blocking(move || {
            let mut short = false;
            let rows = store.read_until(until, |r| {
                let asleep = crate::rsm::moving::sleeping(r)?;
                let kafka_topics = reads::kafka_topics(r, &tenant, now)?;
                // A filtered group's hidden queue is no topic of its own.
                let mut queues = Vec::new();
                crate::rsm::route::scan_visible(r, &tenant, &mut |name, cfg| {
                    let ns = cfg.namespace.as_deref().unwrap_or("");
                    if !asleep.contains(&crate::rsm::owner::NsKey::new(&tenant, ns)) {
                        queues.push((name.to_string(), cfg));
                    }
                    true
                })?;
                let mut left = stats::exact_budget().saturating_mul(100);
                let mut out = Vec::with_capacity(queues.len());
                for (name, cfg) in queues {
                    let cap = usize::try_from(left).unwrap_or(usize::MAX);
                    let mut lanes = 0i64;
                    r.scan_queue_partitions(
                        &tenant,
                        &name,
                        None,
                        cap.saturating_add(1),
                        &mut |_| {
                            lanes += 1;
                            true
                        },
                    )?;
                    if lanes as u64 > left {
                        short = true;
                        lanes = known.lanes(&tenant, &name).unwrap_or(lanes).max(lanes);
                        left = 0;
                    } else {
                        left -= lanes as u64;
                    }
                    let id = uuid_bytes_to_string(&cfg.id);
                    let kafka_width = reads::kafka_topic_width(&kafka_topics, &name, &id);
                    let mut row = json!({
                        "id": id,
                        "name": name,
                        "queue": name,
                        "partitions": lanes,
                        "namespace": cfg.namespace.as_deref().unwrap_or(""),
                        "subCluster": sub_cluster,
                        "createdAt": crate::rsm::planner::timers::iso_us(cfg.created_at_us),
                    });
                    if let Some(w) = kafka_width {
                        row["kafkaWidth"] = json!(w);
                    }
                    out.push(row);
                }
                Ok(out)
            });
            if short {
                known.wake(None);
            }
            rows
        })
        .await
        .map_err(|e| RsmError::Internal(format!("queue lanes: {e}")))?
        .map_err(read_error)?;
        Ok(ApiOut::json(
            200,
            json!({"queues": rows, "stats": "lanes"}).to_string(),
        ))
    }

    /// `GET /api/v1/resources/queues/:queue/sizes`: the retained bytes of each
    /// partition, by partition name — one counter per partition, where the
    /// queue detail renders a dozen fields and scans every partition's cursors
    /// (hundreds of MB of JSON at 500k partitions). At most
    /// `QUEEN_DASH_SIZES_MAX` (100,000) partitions, in partition-id order;
    /// `"truncated": true` when the queue has more.
    async fn api_queue_sizes(&self, ctx: ReqCtx, queue: &str) -> Result<ApiOut, RsmError> {
        let store = self.store.clone();
        let tenant = ctx.tenant.clone();
        let q = queue.to_string();
        let max = sizes_max();
        let sizes =
            tokio::task::spawn_blocking(move || store.read(|r| queue_sizes(r, &tenant, &q, max)))
                .await
                .map_err(|e| RsmError::Internal(format!("queue sizes: {e}")))?
                .map_err(read_error)?;
        match sizes {
            Some((sizes, false)) => Ok(ApiOut::json(
                200,
                json!({"queue": queue, "partitions": sizes}).to_string(),
            )),
            Some((sizes, true)) => Ok(ApiOut::json(
                200,
                json!({"queue": queue, "partitions": sizes, "truncated": true}).to_string(),
            )),
            None => Ok(ApiOut::json(
                404,
                json!({"error":"Queue not found"}).to_string(),
            )),
        }
    }

    /// `GET /api/v1/resources/partitions?queue=&limit=`: the partitions
    /// holding the most pending, at most `limit` (default 610, 1..=5000), each
    /// with its queue, pending and leased counts — from the slowest reader, as
    /// the queue detail counts them — and `lagSeconds`, the age of the oldest
    /// message that reader has not consumed (`null` when caught up). The walk
    /// stops after `QUEEN_DASH_SIZES_MAX` partitions (`"truncated": true`).
    /// The dashboard's sunflower asks for it only while it draws one seed per
    /// partition.
    async fn api_partitions(&self, ctx: ReqCtx, query: Option<&str>) -> Result<ApiOut, RsmError> {
        let q = query_map(query);
        let queue = q.get("queue").filter(|v| !v.is_empty()).cloned();
        let limit = q
            .get("limit")
            .and_then(|v| v.parse::<usize>().ok())
            .unwrap_or(610)
            .clamp(1, 5000);
        let store = self.store.clone();
        let reader = self.reader.clone();
        let tenant = ctx.tenant.clone();
        let now = super::wall_micros();
        let max = sizes_max();
        let until = ctx.walks_until();
        let answer = tokio::task::spawn_blocking(move || {
            store.read_until(until, |r| {
                top_partitions(r, &reader, &tenant, queue.as_deref(), limit, max, now)
            })
        })
        .await
        .map_err(|e| RsmError::Internal(format!("partitions read: {e}")))?
        .map_err(read_error)?;
        match answer {
            Some(v) => Ok(ApiOut::json(200, v.to_string())),
            None => Ok(ApiOut::json(
                404,
                json!({"error":"Queue not found"}).to_string(),
            )),
        }
    }

    async fn api_get_queue(&self, ctx: ReqCtx, queue: &str) -> Result<ApiOut, RsmError> {
        match self
            .queue_resource_detail(&ctx.tenant, queue, sizes_max())
            .await?
        {
            Some(mut v) => {
                // Its part in routing: what it reads, who reads it.
                let store = self.store.clone();
                let tenant = ctx.tenant.clone();
                let q = queue.to_string();
                let route = tokio::task::spawn_blocking(move || {
                    store.read(|r| match r.queue(&tenant, &q)? {
                        Some(c) if c.route().is_some() => {
                            route_json_read(r, &tenant, &q, &c, true).map(Some)
                        }
                        _ => Ok(None),
                    })
                })
                .await
                .map_err(|e| RsmError::Internal(format!("route read: {e}")))?
                .map_err(read_error)?;
                if let Some(route) = route {
                    v["route"] = route;
                }
                Ok(ApiOut::json(200, v.to_string()))
            }
            None => Ok(ApiOut::json(
                404,
                json!({"error":"Queue not found"}).to_string(),
            )),
        }
    }

    async fn queue_resource_detail(
        &self,
        tenant: &str,
        queue: &str,
        max: usize,
    ) -> Result<Option<Value>, RsmError> {
        let store = self.store.clone();
        let tenant = tenant.to_string();
        let queue = queue.to_string();
        let now = super::wall_micros();
        let known = stats::stats_for(&self.store);
        tokio::task::spawn_blocking(move || {
            let detail = store.read(|r| queue_detail(r, &tenant, &queue, now, max, &known))?;
            if detail.as_ref().is_some_and(|v| v["statsAge"] != 0) {
                known.wake(None);
            }
            Ok(detail)
        })
        .await
        .map_err(|e| RsmError::Internal(format!("queue detail: {e}")))?
        .map_err(read_error)
    }

    async fn api_queue_depth(
        &self,
        ctx: ReqCtx,
        queue: &str,
        query: Option<&str>,
    ) -> Result<ApiOut, RsmError> {
        self.linearizable(&ctx).await?;
        // Again: the barrier may have applied a move of it.
        self.serves_now(&ctx, [queue])?;
        let group = query_value(query, "group");
        let limit = query_value(query, "limit")
            .and_then(|v| v.parse::<usize>().ok())
            .unwrap_or(DEPTH_PARTITIONS_DEFAULT)
            .clamp(1, DEPTH_PARTITIONS_MAX);
        let store = self.store.clone();
        let tenant = ctx.tenant.clone();
        let queue = queue.to_string();
        let now = super::wall_micros();
        let out = tokio::task::spawn_blocking(move || {
            store.read(|r| depth_json_limited(r, &tenant, &queue, group.as_deref(), now, limit))
        })
        .await
        .map_err(|e| RsmError::Internal(format!("depth read: {e}")))?
        .map_err(read_error)?;
        match out {
            Some(v) => Ok(ApiOut::json(200, v.to_string())),
            None => Ok(ApiOut::json(
                404,
                json!({"error":"Queue not found"}).to_string(),
            )),
        }
    }

    async fn api_overview(&self, ctx: ReqCtx) -> Result<ApiOut, RsmError> {
        let stats = self.queue_stats(&ctx, true).await?;
        let queues = stats.len() as i64;
        let labels = |f: fn(&QueueConfig) -> Option<&String>| {
            stats
                .iter()
                .filter_map(|s| f(&s.cfg))
                .filter(|v| !v.is_empty())
                .collect::<std::collections::BTreeSet<_>>()
                .len() as i64
        };
        let namespaces = labels(|c| c.namespace.as_ref());
        let tasks = labels(|c| c.task.as_ref());
        let (mut partitions, mut total, mut pending, mut processing, mut completed) =
            (0i64, 0i64, 0i64, 0i64, 0i64);
        let (mut dead_letter, mut unread) = (0i64, 0i64);
        for s in &stats {
            let c = SnapCounts::of(s);
            partitions += c.parts;
            total += c.total;
            // As the queue list shows each queue: `pending` net of leased.
            pending += (c.pending - c.processing).max(0);
            processing += c.processing;
            completed += (c.total - c.pending - c.dead_letter).max(0);
            dead_letter += c.dead_letter;
            unread += c.unread;
        }
        // Per queue: the oldest unconsumed message's age and the most one
        // cursor has pending; averaged over the queues that have any.
        let mean = |v: &[i64]| {
            if v.is_empty() {
                0
            } else {
                v.iter().sum::<i64>() / v.len() as i64
            }
        };
        let ages: Vec<i64> = stats
            .iter()
            .map(|s| s.fig.lag_age_s)
            .filter(|x| *x > 0)
            .collect();
        let offs: Vec<i64> = stats
            .iter()
            .map(|s| s.fig.lag_pending as i64)
            .filter(|x| *x > 0)
            .collect();
        // How old the oldest figures shown are: 0 when this read walked every
        // queue itself.
        let now = super::wall_micros();
        let stats_age = stats
            .iter()
            .filter(|s| !s.exact && s.fig.at_us > 0)
            .map(|s| (now - s.fig.at_us) / 1_000_000)
            .max()
            .unwrap_or(0)
            .max(0);
        Ok(ApiOut::json(
            200,
            json!({
                "queues":queues,"partitions":partitions,
                "namespaces":namespaces,"tasks":tasks,
                "messages":{"total":total,"pending":pending,"processing":processing,"completed":completed,"failed":0,"deadLetter":dead_letter,"unread":unread},
                "lag":{
                    "time":{"avg":mean(&ages),"median":0,"min":0,"max":ages.iter().copied().max().unwrap_or(0)},
                    "offset":{"avg":mean(&offs),"median":0,"min":0,"max":offs.iter().copied().max().unwrap_or(0)}
                },
                "timestamp":reads::iso_ms(now),
                "statsAge":stats_age
            }).to_string(),
        ))
    }

    /// `GET /api/v1/resources/namespaces` and `/tasks`: one row per
    /// non-empty label with its queue and partition counts and messages.
    async fn api_labels(&self, ctx: ReqCtx, namespace: bool) -> Result<ApiOut, RsmError> {
        let rows = self.queue_snapshots(&ctx).await?;
        let field = if namespace { "namespace" } else { "task" };
        // label -> (queues, partitions, total, pending)
        let mut agg: BTreeMap<String, (i64, i64, i64, i64)> = BTreeMap::new();
        for row in rows {
            let Some(label) = row
                .get(field)
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
            else {
                continue;
            };
            let e = agg.entry(label.to_string()).or_default();
            e.0 += 1;
            e.1 += row.get("partitions").and_then(Value::as_i64).unwrap_or(0);
            e.2 += row
                .pointer("/messages/total")
                .and_then(Value::as_i64)
                .unwrap_or(0);
            e.3 += row
                .pointer("/messages/pending")
                .and_then(Value::as_i64)
                .unwrap_or(0);
        }
        let values: Vec<Value> = agg
            .into_iter()
            .map(|(label, (queues, partitions, total, pending))| {
                json!({field:label,"queues":queues,"partitions":partitions,"messages":{"total":total,"pending":pending}})
            })
            .collect();
        let key = if namespace { "namespaces" } else { "tasks" };
        Ok(ApiOut::json(200, json!({key:values}).to_string()))
    }

    async fn queue_snapshots(&self, ctx: &ReqCtx) -> Result<Vec<Value>, RsmError> {
        Ok(self
            .queue_stats(ctx, false)
            .await?
            .into_iter()
            .map(|s| queue_json(&s.name, &s.cfg, &SnapCounts::of(&s)))
            .collect())
    }

    /// Every queue of the tenant with its figures, newest first, walked within
    /// the read budget and taken from the last walk past it ([`stats`]);
    /// `lag` adds the overview's lag inputs.
    async fn queue_stats(
        &self,
        ctx: &ReqCtx,
        lag: bool,
    ) -> Result<Vec<stats::QueueStat>, RsmError> {
        let store = self.store.clone();
        let until = ctx.walks_until();
        let tenant = ctx.tenant.clone();
        let reader = self.reader.clone();
        let known = stats::stats_for(&self.store);
        tokio::task::spawn_blocking(move || {
            let now = super::wall_micros();
            let lag = lag.then_some(&reader);
            let mut out = store.read_until(until, |r| {
                stats::tenant_stats(r, &tenant, now, stats::exact_budget(), lag, Some(&known))
            })?;
            if out.iter().any(|s| !s.exact) {
                known.wake(Some(reader.clone()));
            }
            out.sort_by(|a, b| b.cfg.created_at_us.cmp(&a.cfg.created_at_us));
            Ok::<_, StoreError>(out)
        })
        .await
        .map_err(|e| RsmError::Internal(format!("queue snapshot: {e}")))?
        .map_err(read_error)
    }

    async fn api_streams_register(&self, ctx: ReqCtx, body: &[u8]) -> Result<ApiOut, RsmError> {
        self.linearizable(&ctx).await?;
        let root: Value = serde_json::from_slice(body).map_err(|e| rejected("bad_body", e))?;
        let required = |k: &'static str| {
            root.get(k)
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| reject("bad_request", format!("{k} is required")))
        };
        let name = required("name")?.to_string();
        let source = required("source_queue")?.to_string();
        let hash = required("config_hash")?.to_string();
        let sink = root
            .get("sink_queue")
            .and_then(Value::as_str)
            .map(str::to_string);
        let reset = root.get("reset").and_then(Value::as_bool).unwrap_or(false);
        self.serves_now(
            &ctx,
            std::iter::once(source.as_str()).chain(sink.as_deref()),
        )?;
        let store = self.store.clone();
        let tenant = ctx.tenant.clone();
        let name2 = name.clone();
        let hash_read = hash.clone();
        let existing = tokio::task::spawn_blocking(move || {
            store.read(|r| {
                let mut found = None;
                let mut query_count = 0i64;
                r.scan_streams_queries(&tenant, usize::MAX, &mut |id, row| {
                    query_count += 1;
                    if row.name == name2 {
                        found = Some((id, row));
                    }
                    true
                })?;
                let state = if reset {
                    if let Some((id, old)) = &found {
                        if old.config_hash != hash_read {
                            let prefix = keys::streams_query_state_prefix(id);
                            let mut state = Vec::new();
                            r.scan_raw(
                                Keyspace::StreamsState,
                                &prefix,
                                &prefix,
                                usize::MAX,
                                &mut |k, _| {
                                    if let Some((_, pid, key)) = keys::streams_state_parts(k) {
                                        state.push((pid, key));
                                    }
                                    true
                                },
                            )?;
                            state
                        } else {
                            Vec::new()
                        }
                    } else {
                        Vec::new()
                    }
                } else {
                    Vec::new()
                };
                let quota = r.quota(QuotaKind::Streams, &tenant)?;
                Ok((found, state, quota, query_count))
            })
        })
        .await
        .map_err(|e| RsmError::Internal(format!("streams register read: {e}")))?
        .map_err(read_error)?;
        let (existing, state, quota, query_count) = existing;
        if let Some((id, old)) = existing {
            if old.config_hash != hash && !reset {
                return Ok(ApiOut::json(409, json!({"success":false,"query_id":uuid_bytes_to_string(&id),"name":name,"error":"config_hash mismatch; retry with reset:true"}).to_string()));
            }
            let now = super::wall_micros();
            let row = StreamsQueryRow {
                name: name.clone(),
                source_queue: source,
                sink_queue: sink,
                config_hash: hash.clone(),
                created_at_us: old.created_at_us,
                updated_at_us: now,
            };
            let did_reset = old.config_hash != hash && reset;
            // A reset deletes every state row of the query: one effect per row,
            // sent in chunks. The deletes go first and the new config hash
            // last, so a reset cut short leaves the OLD hash in place (a runner
            // with the new one is still refused 409) and its retry deletes what
            // is left before the new hash is written.
            let mut effects: Vec<Effect> = Vec::with_capacity(state.len() + 1);
            effects.extend(
                state
                    .into_iter()
                    .map(|(pid, key)| Effect::StreamsStateDelete {
                        query_id: id,
                        pid,
                        key,
                    }),
            );
            effects.push(Effect::StreamsQueryUpsert {
                query_id: id,
                tenant: ctx.tenant.clone(),
                row,
            });
            self.submit_effects_chunked(&ctx, effects).await?;
            return Ok(ApiOut::json(200, json!({"success":true,"query_id":uuid_bytes_to_string(&id),"name":name,"config_hash":hash,"fresh":false,"reset":did_reset}).to_string()));
        }
        if ctx.tenant != crate::config::DEFAULT_TENANT {
            let Some(grant) = quota.filter(|g| g.enabled) else {
                return Ok(ApiOut::json(
                    403,
                    json!({"success":false,"denied":true,"error":"streams not granted for this tenant"}).to_string(),
                ));
            };
            if grant.max_queries.is_some_and(|max| query_count >= max) {
                return Ok(ApiOut::json(
                    403,
                    json!({"success":false,"denied":true,"error":format!("streams query quota exceeded (max {})",grant.max_queries.unwrap())}).to_string(),
                ));
            }
        }
        let id = crate::util::uuidv7_bytes();
        let now = super::wall_micros();
        let row = StreamsQueryRow {
            name: name.clone(),
            source_queue: source,
            sink_queue: sink,
            config_hash: hash.clone(),
            created_at_us: now,
            updated_at_us: now,
        };
        self.submit_effects(
            &ctx,
            vec![Effect::StreamsQueryUpsert {
                query_id: id,
                tenant: ctx.tenant.clone(),
                row,
            }],
        )
        .await?;
        Ok(ApiOut::json(200, json!({"success":true,"query_id":uuid_bytes_to_string(&id),"name":name,"config_hash":hash,"fresh":true,"reset":false}).to_string()))
    }

    async fn api_streams_state_get(&self, ctx: ReqCtx, body: &[u8]) -> Result<ApiOut, RsmError> {
        self.linearizable(&ctx).await?;
        let root: Value = serde_json::from_slice(body).map_err(|e| rejected("bad_body", e))?;
        let qid = root
            .get("query_id")
            .and_then(Value::as_str)
            .and_then(uuid_string_to_bytes)
            .ok_or_else(|| reject("bad_request", "query_id is required"))?;
        let partition_id = root
            .get("partition_id")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .ok_or_else(|| reject("bad_request", "partition_id is required"))?;
        let keys_wanted: Vec<String> = root
            .get("keys")
            .and_then(Value::as_array)
            .map(|a| {
                a.iter()
                    .filter_map(Value::as_str)
                    .map(str::to_string)
                    .collect()
            })
            .unwrap_or_default();
        let prefix = root
            .get("key_prefix")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let ripe_at_or_before = root.get("ripe_at_or_before").and_then(Value::as_i64);
        if self.stream_served(&ctx, qid).await?.is_none() {
            return Ok(ApiOut::json(404, json!({"error":"not found"}).to_string()));
        }
        let store = self.store.clone();
        let tenant = ctx.tenant.clone();
        // 2.12: a state has no total, and a part of it would be taken for the
        // whole: it is never cut. Its answer is paid from the answers budget
        // as it grows, and refused `429` when it cannot be held.
        let budget = crate::rsm::facade::answer_permit::budget_of(&ctx);
        let wait = crate::rsm::facade::answer_permit::RESERVE_WAIT.min(ctx.deadline.remaining());
        let rows = tokio::task::spawn_blocking(move || {
            let mut permit: Option<crate::membudget::Permit> = None;
            let mut short = false;
            store
                .read(|r| {
                    let mut pid = match partition_id.parse::<u64>() {
                        Ok(pid) => r
                            .partition(pid)?
                            .filter(|part| part.tenant == tenant)
                            .map(|_| pid),
                        Err(_) => None,
                    };
                    if pid.is_none() {
                        let Some(puid) = uuid_string_to_bytes(&partition_id) else {
                            return Ok(None);
                        };
                        r.scan_raw(Keyspace::Partitions, &[], &[], usize::MAX, &mut |k, v| {
                            if let Ok(p) = crate::rsm::store::rows::partition_decode(v) {
                                if p.tenant == tenant && p.uuid == puid {
                                    pid = keys::pid_of(k);
                                    return false;
                                }
                            }
                            true
                        })?;
                    }
                    let Some(pid) = pid else {
                        return Ok(None);
                    };
                    let sp = keys::streams_state_prefix(&qid, pid);
                    // Each value written into the answer as it is stored
                    // (json_out): a tree of a large window took 25 times its size.
                    let mut answer = json_out::StateAnswer::new();
                    r.scan_raw(Keyspace::StreamsState, &sp, &sp, usize::MAX, &mut |k, v| {
                        if let (Some(key), Ok((value, updated_at_us))) = (
                            keys::streams_state_key_of(k),
                            crate::rsm::store::rows::streams_state_view(v),
                        ) {
                            if (keys_wanted.is_empty() || keys_wanted.contains(&key))
                                && key.starts_with(&prefix)
                            {
                                answer.row(&key, value, updated_at_us, ripe_at_or_before);
                                let held = answer.held();
                                let paid = permit.as_ref().map_or(0, |p| p.bytes() as usize);
                                if held >= crate::rsm::facade::pop_stream::FREE_BYTES && held > paid
                                {
                                    // Paid in steps of doubling, as the buffer grows.
                                    let want = held.max(2 * paid);
                                    let more = want - paid;
                                    let grown = permit.as_mut().is_some_and(|p| p.try_grow(more));
                                    let got = match grown {
                                        true => true,
                                        false => match budget.acquire_blocking(more, wait) {
                                            Ok(p) => {
                                                match permit.as_mut() {
                                                    Some(mine) => mine.absorb(p),
                                                    None => permit = Some(p),
                                                }
                                                true
                                            }
                                            Err(_) => false,
                                        },
                                    };
                                    if !got {
                                        short = true;
                                        return false;
                                    }
                                }
                            }
                        }
                        true
                    })?;
                    if short {
                        return Ok(Some(None));
                    }
                    Ok(Some(Some(answer.finish())))
                })
                .map(|rows| (rows, permit))
        })
        .await
        .map_err(|e| RsmError::Internal(format!("streams state read: {e}")))?
        .map_err(read_error)?;
        match rows {
            (Some(Some(body)), permit) => {
                let mut out = ApiOut::json(200, body);
                crate::rsm::facade::answer_permit::attach(&mut out, permit);
                Ok(out)
            }
            (Some(None), _) => Err(RsmError::Overloaded {
                retry_after_s: crate::memguard::retry_after_s(),
            }),
            (None, _) => Ok(ApiOut::json(404, json!({"error":"not found"}).to_string())),
        }
    }

    /// `POST /streams/v1/state/partitions`: the partitions holding state for
    /// one query. A runner only remembers the partitions it popped itself, so
    /// after a restart this is how it finds the windows nobody is closing.
    ///
    /// `untouched_for_ms` keeps the partitions whose newest state row is at
    /// least that old. `after` (a partition id) and `limit` page, in partition
    /// id order. One range scan over the query's state keys, which start with
    /// query id + partition id; a call stops after [`STATE_PARTITIONS_SCAN_ROWS`]
    /// rows at the next partition boundary and answers `next` to resume from.
    async fn api_streams_state_partitions(
        &self,
        ctx: ReqCtx,
        body: &[u8],
    ) -> Result<ApiOut, RsmError> {
        self.linearizable(&ctx).await?;
        let root: Value = serde_json::from_slice(body).map_err(|e| rejected("bad_body", e))?;
        let qid = root
            .get("query_id")
            .and_then(Value::as_str)
            .and_then(uuid_string_to_bytes)
            .ok_or_else(|| reject("bad_request", "query_id is required"))?;
        let untouched_for_ms = match root.get("untouched_for_ms") {
            None | Some(Value::Null) => 0,
            Some(v) => v
                .as_i64()
                .filter(|ms| *ms >= 0)
                .ok_or_else(|| reject("bad_request", "untouched_for_ms must be >= 0"))?,
        };
        let after = match root.get("after") {
            None | Some(Value::Null) => None,
            Some(v) => Some(
                v.as_str()
                    .and_then(|s| s.parse::<u64>().ok())
                    .or_else(|| v.as_u64())
                    .ok_or_else(|| reject("bad_request", "after must be a partition id"))?,
            ),
        };
        let limit = match root.get("limit") {
            None | Some(Value::Null) => STATE_PARTITIONS_LIMIT,
            Some(v) => v
                .as_u64()
                .filter(|n| *n >= 1)
                .ok_or_else(|| reject("bad_request", "limit must be >= 1"))?
                .min(STATE_PARTITIONS_LIMIT_MAX as u64) as usize,
        };
        let cutoff_us = (untouched_for_ms > 0)
            .then(|| super::wall_micros().saturating_sub(untouched_for_ms.saturating_mul(1000)));
        if self.stream_served(&ctx, qid).await?.is_none() {
            return Ok(ApiOut::json(404, json!({"error":"not found"}).to_string()));
        }
        let store = self.store.clone();
        let tenant = ctx.tenant.clone();
        let page = tokio::task::spawn_blocking(move || {
            store.read(|r| {
                let prefix = keys::streams_query_state_prefix(&qid);
                let from = match after {
                    None => prefix.clone(),
                    Some(pid) => match pid.checked_add(1) {
                        Some(next) => keys::streams_state_prefix(&qid, next),
                        None => return Ok(Some((Vec::new(), None))),
                    },
                };
                let keep = |newest: i64| cutoff_us.is_none_or(|cutoff| newest <= cutoff);
                // The partition being read, with its newest row so far.
                let mut current: Option<(u64, i64)> = None;
                let mut held: Vec<(u64, i64)> = Vec::new();
                let mut rows_seen = 0usize;
                let mut stopped_after: Option<u64> = None;
                r.scan_raw(
                    Keyspace::StreamsState,
                    &from,
                    &prefix,
                    usize::MAX,
                    &mut |k, v| {
                        let Some(pid) = keys::read_u64(k, 16) else {
                            return true;
                        };
                        // A row that does not decode is skipped, as state/get does.
                        let Ok(at) = rows::streams_state_updated_at(v) else {
                            return true;
                        };
                        match &mut current {
                            Some((p, newest)) if *p == pid => *newest = (*newest).max(at),
                            _ => {
                                if let Some((p, newest)) = current.take() {
                                    if keep(newest) {
                                        held.push((p, newest));
                                    }
                                    if held.len() >= limit
                                        || rows_seen >= STATE_PARTITIONS_SCAN_ROWS
                                    {
                                        stopped_after = Some(p);
                                        return false;
                                    }
                                }
                                current = Some((pid, at));
                            }
                        }
                        rows_seen += 1;
                        true
                    },
                )?;
                if stopped_after.is_none() {
                    if let Some((p, newest)) = current {
                        if keep(newest) {
                            held.push((p, newest));
                        }
                    }
                }
                let mut out = Vec::with_capacity(held.len());
                for (pid, newest) in held {
                    // State can outlive its partition only if the partition
                    // went with its queue; nothing can be closed there.
                    let Some(part) = r.partition(pid)?.filter(|p| p.tenant == tenant) else {
                        continue;
                    };
                    out.push(json!({
                        "partition_id": pid.to_string(),
                        "partition": part.partition,
                        "queue": part.queue,
                        "updated_at": crate::rsm::planner::timers::iso_us(newest),
                    }));
                }
                Ok(Some((out, stopped_after.map(|p| p.to_string()))))
            })
        })
        .await
        .map_err(|e| RsmError::Internal(format!("streams state partitions: {e}")))?
        .map_err(read_error)?;
        match page {
            Some((partitions, next)) => Ok(ApiOut::json(
                200,
                json!({"success":true,"partitions":partitions,"next":next}).to_string(),
            )),
            None => Ok(ApiOut::json(404, json!({"error":"not found"}).to_string())),
        }
    }
}

impl RaftFacade {
    /// `POST /streams/v1/claim`: lease idle partitions of a stream's source
    /// queue for its group, with an empty batch
    /// ([`crate::rsm::consume::IdleClaimCommand`]), so a runner closes the
    /// windows of a quiet partition under a lease, and a cycle with a lost
    /// one is refused whole. Body: `{query_id, partition_ids: [..],
    /// consumer_group?, lease_seconds?}`; the group defaults to
    /// `streams.<query name>`, the lease to 30 s. Each partition answers
    /// `claimed` (with the call's `lease_id`), `busy` (leased, held by a
    /// transaction or a retry delay), `backlog` (messages wait for the group:
    /// its next pop delivers them) or `missing`. `now_ms` is the broker's
    /// clock, the one processing-time windows close on.
    async fn api_streams_claim(&self, ctx: ReqCtx, body: &[u8]) -> Result<ApiOut, RsmError> {
        let root: Value = serde_json::from_slice(body).map_err(|e| rejected("bad_body", e))?;
        let qid = root
            .get("query_id")
            .and_then(Value::as_str)
            .and_then(uuid_string_to_bytes)
            .ok_or_else(|| reject("bad_request", "query_id is required"))?;
        let mut pids: Vec<u64> = Vec::new();
        for v in root
            .get("partition_ids")
            .and_then(Value::as_array)
            .ok_or_else(|| reject("bad_request", "partition_ids is required"))?
        {
            let pid = v
                .as_str()
                .and_then(|s| s.parse::<u64>().ok())
                .or_else(|| v.as_u64())
                .ok_or_else(|| reject("bad_request", "partition_ids holds partition ids"))?;
            if !pids.contains(&pid) {
                pids.push(pid);
            }
        }
        if pids.is_empty() || pids.len() > STREAMS_CLAIM_MAX {
            return Err(reject(
                "bad_request",
                format!("partition_ids takes 1 to {STREAMS_CLAIM_MAX} partitions"),
            ));
        }
        let lease_seconds = match root.get("lease_seconds") {
            None | Some(Value::Null) => STREAMS_CLAIM_LEASE_S,
            Some(v) => v
                .as_i64()
                .filter(|s| (1..=STREAMS_CLAIM_LEASE_MAX_S).contains(s))
                .ok_or_else(|| {
                    reject(
                        "bad_request",
                        format!("lease_seconds must be 1 to {STREAMS_CLAIM_LEASE_MAX_S}"),
                    )
                })?,
        } as i32;
        let Some(query) = self.stream_served(&ctx, qid).await? else {
            return Ok(ApiOut::json(404, json!({"error":"not found"}).to_string()));
        };
        let group = root
            .get("consumer_group")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .unwrap_or_else(|| format!("streams.{}", query.name));
        let lease_id = self.mint_lease_id();
        let cmd = crate::rsm::consume::IdleClaimCommand {
            tenant: ctx.tenant.clone(),
            queue: query.source_queue.clone(),
            group,
            pids,
            worker: lease_id.clone(),
            lease_seconds,
        };
        let engine = self.engine.clone();
        let now = super::wall_micros();
        let (results, served) = tokio::task::spawn_blocking(move || engine.claim_idle(&cmd, now))
            .await
            .map_err(|e| RsmError::Internal(format!("streams claim: {e}")))?
            .map_err(|r| RsmError::Internal(format!("streams claim: {}", r.message)))?;
        let reply = match served {
            crate::rsm::consume::Served::Now(r) => r,
            crate::rsm::consume::Served::Later(rx) => rx
                .await
                .map_err(|_| RsmError::Retry { leader_hint: None })?,
            crate::rsm::consume::Served::NotMine => {
                return Err(RsmError::Internal("streams claim was not served".into()))
            }
        };
        match reply {
            Reply::Done { .. } => {}
            Reply::Retry { hint } => {
                return Err(RsmError::Retry {
                    leader_hint: hint.map(|h| h.to_string()),
                })
            }
            // The stream's namespace is on its way to another group, or there.
            Reply::Refused(r) if Self::retries_refusal(&r) => {
                return Err(RsmError::Retry { leader_hint: None })
            }
            Reply::Refused(r) if r.code == crate::namespaces::WRONG_GROUP => {
                return Err(reject(&r.code, r.message))
            }
            Reply::Refused(r) => {
                return Ok(ApiOut::json(
                    200,
                    json!({"success":false,"error":r.message,"reason":r.code}).to_string(),
                ))
            }
        }
        let store = self.store.clone();
        let wanted: Vec<u64> = results.iter().map(|c| c.pid()).collect();
        let names = tokio::task::spawn_blocking(move || {
            store.read(|r| {
                let mut names = BTreeMap::new();
                for pid in wanted {
                    if let Some(p) = r.partition(pid)? {
                        names.insert(pid, p.partition);
                    }
                }
                Ok::<_, StoreError>(names)
            })
        })
        .await
        .map_err(|e| RsmError::Internal(format!("streams claim names: {e}")))?
        .map_err(read_error)?;
        let partitions: Vec<Value> = results
            .iter()
            .map(|c| {
                use crate::rsm::consume::IdleClaim;
                let pid = c.pid();
                let mut o = json!({
                    "partition_id": pid.to_string(),
                    "partition": names.get(&pid).cloned().unwrap_or_default(),
                });
                let status = match c {
                    IdleClaim::Claimed { expires_us, .. } => {
                        o["lease_expires_at"] =
                            json!(crate::rsm::planner::timers::iso_us(*expires_us));
                        "claimed"
                    }
                    IdleClaim::Busy { .. } => "busy",
                    IdleClaim::Backlog { .. } => "backlog",
                    IdleClaim::Missing { .. } => "missing",
                };
                o["status"] = json!(status);
                o
            })
            .collect();
        Ok(ApiOut::json(
            200,
            json!({
                "success": true,
                "lease_id": lease_id,
                "lease_seconds": lease_seconds,
                "now_ms": now / 1000,
                "partitions": partitions,
            })
            .to_string(),
        ))
    }
}

/// `POST /streams/v1/claim`: the most partitions one call claims, and the
/// lease it gives by default and at most.
const STREAMS_CLAIM_MAX: usize = 1_000;
const STREAMS_CLAIM_LEASE_S: i64 = 30;
const STREAMS_CLAIM_LEASE_MAX_S: i64 = 600;

/// `POST /streams/v1/state/partitions`: partitions per page by default, and
/// the most a caller may ask for.
const STATE_PARTITIONS_LIMIT: usize = 1_000;
const STATE_PARTITIONS_LIMIT_MAX: usize = 10_000;
/// The rows one call reads before it stops at the next partition boundary, so
/// a query with a huge state answers in pages instead of one long read. Tiny
/// under test, so the facade tests walk the paging path.
#[cfg(not(test))]
const STATE_PARTITIONS_SCAN_ROWS: usize = 100_000;
#[cfg(test)]
const STATE_PARTITIONS_SCAN_ROWS: usize = 2;

fn map_propose(e: ProposeError) -> RsmError {
    match e {
        ProposeError::NotLeader { hint } => RsmError::Retry {
            leader_hint: hint.map(|h| h.to_string()),
        },
        ProposeError::Unwritable => RsmError::Retry { leader_hint: None },
        ProposeError::OutcomeUnknown | ProposeError::Timeout => RsmError::Timeout,
        ProposeError::Refused(m) | ProposeError::Fatal(m) => RsmError::Internal(m),
    }
}

pub(super) fn read_error(e: crate::rsm::store::StoreError) -> RsmError {
    match e {
        StoreError::OutOfTime => RsmError::Timeout,
        e => RsmError::Internal(format!("state read: {e}")),
    }
}

fn reject(code: impl Into<String>, message: impl Into<String>) -> RsmError {
    RsmError::Rejected {
        code: code.into(),
        message: message.into(),
    }
}

fn rejected(code: &'static str, e: impl std::fmt::Display) -> RsmError {
    reject(code, e.to_string())
}

fn configured_defaults(now: i64) -> QueueConfig {
    QueueConfig {
        id: crate::util::uuidv7_bytes(),
        namespace: Some(String::new()),
        task: Some(String::new()),
        priority: 0,
        lease_time: 300,
        retry_limit: 3,
        retry_delay: 1000,
        ttl: 3600,
        dead_letter_queue: true,
        dlq_after_max_retries: true,
        delayed_processing: 0,
        window_buffer: 0,
        retention_seconds: 0,
        completed_retention_seconds: 0,
        retention_enabled: false,
        encryption_enabled: false,
        max_wait_time_seconds: 0,
        max_queue_size: 0,
        min_pop_wait_time: 0,
        dedup_window_seconds: 3600,
        retention_sink_hold: String::new(),
        retention_sink_hold_max_seconds: 604800,
        created_at_us: now,
        route: None,
    }
}

/// `QUEEN_MAX_DEDUP_WINDOW_S`: the longest dedup window a queue may have, in
/// seconds (default 604,800 = 7 days).
fn max_dedup_window_seconds() -> i32 {
    i32::try_from(crate::rsm::maintenance::max_dedup_window_s()).unwrap_or(i32::MAX)
}

fn apply_config_options(cfg: &mut QueueConfig, o: &Map<String, Value>) -> Result<(), RsmError> {
    // A queue created implicitly by a push stores 0 here (no sink hold was ever
    // configured): read it as the default, so a later merge-mode configure of
    // that queue is not refused over a value nobody set. An explicit 0 in the
    // request is still refused by the range check below.
    let defaults = configured_defaults(cfg.created_at_us);
    if cfg.retention_sink_hold_max_seconds == 0 {
        cfg.retention_sink_hold_max_seconds = defaults.retention_sink_hold_max_seconds;
    }
    let s = |k: &str| o.get(k).map(|v| v.as_str().unwrap_or("").to_string());
    let i = |k: &str| -> Result<Option<i32>, RsmError> {
        o.get(k)
            .map(|v| {
                v.as_i64()
                    .and_then(|n| i32::try_from(n).ok())
                    .ok_or_else(|| reject("bad_request", format!("{k} must be an integer")))
            })
            .transpose()
    };
    let b = |k: &str| -> Result<Option<bool>, RsmError> {
        o.get(k)
            .map(|v| {
                v.as_bool()
                    .ok_or_else(|| reject("bad_request", format!("{k} must be a boolean")))
            })
            .transpose()
    };
    if let Some(v) = s("namespace") {
        cfg.namespace = Some(v);
    }
    if let Some(v) = s("task") {
        cfg.task = Some(v);
    }
    // An explicit `null` restores the option's default (the dashboard's reset).
    macro_rules! set_i {
        ($k:literal,$f:ident) => {
            if o.get($k).is_some_and(Value::is_null) {
                cfg.$f = defaults.$f;
            } else if let Some(v) = i($k)? {
                cfg.$f = v;
            }
        };
    }
    macro_rules! set_b {
        ($k:literal,$f:ident) => {
            if o.get($k).is_some_and(Value::is_null) {
                cfg.$f = defaults.$f;
            } else if let Some(v) = b($k)? {
                cfg.$f = v;
            }
        };
    }
    set_i!("priority", priority);
    set_i!("leaseTime", lease_time);
    set_i!("retryLimit", retry_limit);
    set_i!("retryDelay", retry_delay);
    set_i!("maxSize", max_queue_size);
    set_i!("ttl", ttl);
    set_i!("delayedProcessing", delayed_processing);
    set_i!("windowBuffer", window_buffer);
    set_i!("retentionSeconds", retention_seconds);
    set_i!("completedRetentionSeconds", completed_retention_seconds);
    set_i!("maxWaitTimeSeconds", max_wait_time_seconds);
    set_i!("minPopWaitTime", min_pop_wait_time);
    set_i!("dedupWindowSeconds", dedup_window_seconds);
    set_i!(
        "retentionSinkHoldMaxSeconds",
        retention_sink_hold_max_seconds
    );
    set_b!("deadLetterQueue", dead_letter_queue);
    set_b!("dlqAfterMaxRetries", dlq_after_max_retries);
    set_b!("retentionEnabled", retention_enabled);
    set_b!("encryptionEnabled", encryption_enabled);
    cfg.min_pop_wait_time = cfg.min_pop_wait_time.clamp(0, 60000);
    // The dedup window decides how long every pushed message's transaction
    // row stays in RAM on every node, and nothing of the queue is reclaimed
    // inside it (its partitions, its log): years of it is unbounded memory.
    // Clamped to QUEEN_MAX_DEDUP_WINDOW_S (7 days by default), not refused, so a
    // configure of another option on an older queue still goes through.
    cfg.dedup_window_seconds = cfg
        .dedup_window_seconds
        .clamp(0, max_dedup_window_seconds());
    if let Some(v) = s("retentionSinkHold") {
        cfg.retention_sink_hold = v;
    }
    if !cfg
        .retention_sink_hold
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || ".-_".contains(c))
        || cfg.retention_sink_hold.len() > 64
    {
        return Err(reject(
            "bad_request",
            "retentionSinkHold must match [A-Za-z0-9._-]{0,64}",
        ));
    }
    if !(60..=31_536_000).contains(&cfg.retention_sink_hold_max_seconds) {
        return Err(reject(
            "bad_request",
            "retentionSinkHoldMaxSeconds must be between 60 and 31536000",
        ));
    }
    Ok(())
}

/// The options a reading queue takes from its sources: refused on one.
const READER_KEEPS: [&str; 9] = [
    "retentionEnabled",
    "retentionSeconds",
    "completedRetentionSeconds",
    "maxWaitTimeSeconds",
    "dedupWindowSeconds",
    "encryptionEnabled",
    "maxSize",
    "retentionSinkHold",
    "retentionSinkHoldMaxSeconds",
];

/// A reading queue's options (`from`, `where`, `partitionBy`, `start`) into
/// `cfg`'s route. `reads`: the sources it reads already. `Ok(true)` when a
/// source is added with its history (`start: "all"`): the catch-up reads it
/// before the queue takes live links.
fn apply_route_options(
    cfg: &mut QueueConfig,
    o: &Map<String, Value>,
    old: Option<&QueueConfig>,
    reads: &[String],
    queue: &str,
) -> Result<bool, RsmError> {
    use crate::rsm::route::cond;
    let from = o.get("from");
    let Some(from) = from else {
        if o.contains_key("where") || o.contains_key("partitionBy") || o.contains_key("start") {
            // Not one, or replaced by a config that names no source.
            if !cfg.is_reader() {
                return Err(reject(
                    "bad_request",
                    "where, partitionBy and start belong to a reading queue: name its sources with from",
                ));
            }
        } else {
            // No route option: a reader stays one (merge), and refuses what
            // its sources decide.
            if cfg.is_reader() {
                if let Some(k) = READER_KEEPS.iter().find(|k| o.contains_key(**k)) {
                    return Err(reject(
                        "reading_queue",
                        format!(
                            "{queue} keeps what its sources keep: set {k} on {}",
                            reader_sources(cfg).join(", ")
                        ),
                    ));
                }
            }
            return Ok(false);
        }
        // The sources as they are, each with its own `where` unless the call
        // has one for all of them.
        let own_where = o.get("where").is_none_or(Value::is_null);
        let source = |s: &crate::rsm::effect::SourceRule| {
            let mut from = json!({"queue": s.queue});
            if own_where {
                from["where"] = serde_json::from_str(&s.where_json).unwrap_or(Value::Null);
            }
            from
        };
        let from = cfg
            .route()
            .map(|r| r.sources.iter().map(source).collect::<Vec<_>>());
        let mut o = o.clone();
        o.insert("from".into(), Value::Array(from.unwrap_or_default()));
        return apply_route_options(cfg, &o, old, reads, queue);
    };
    if from.is_null() {
        // No longer a reader: what it holds stays readable.
        if let Some(r) = cfg.route.as_deref_mut() {
            r.sources.clear();
            r.partition_by.clear();
            r.catching_up = false;
        }
        return Ok(false);
    }
    // An ordinary queue of this name becomes a reader if it holds nothing of
    // its own, which the planner decides with every entry in flight in view
    // (`planner/route.rs`, `in_use`). It is what a consumer leaves behind
    // that pops the reading queue before it is configured.
    let rules = cond::Rules::route();
    let top_where = match o.get("where") {
        None | Some(Value::Null) => Vec::new(),
        Some(w) => cond::parse_value(w, &rules).map_err(|e| reject("bad_where", e))?,
    };
    let mut sources: Vec<crate::rsm::effect::SourceRule> = Vec::new();
    let one =
        |name: &str, conds: &[cond::Cond]| -> Result<crate::rsm::effect::SourceRule, RsmError> {
            if name.is_empty() {
                return Err(reject(
                    "bad_request",
                    "from: a source name must not be empty",
                ));
            }
            Ok(crate::rsm::effect::SourceRule {
                queue: name.to_string(),
                where_json: cond::to_json(conds).to_string(),
            })
        };
    match from {
        Value::String(name) => sources.push(one(name, &top_where)?),
        Value::Array(items) => {
            for it in items {
                match it {
                    Value::String(name) => sources.push(one(name, &top_where)?),
                    Value::Object(m) => {
                        let name = m.get("queue").and_then(Value::as_str).ok_or_else(|| {
                            reject("bad_request", "from: each source names its queue")
                        })?;
                        let conds = match m.get("where") {
                            None | Some(Value::Null) => top_where.clone(),
                            Some(w) => {
                                cond::parse_value(w, &rules).map_err(|e| reject("bad_where", e))?
                            }
                        };
                        sources.push(one(name, &conds)?);
                    }
                    _ => {
                        return Err(reject(
                            "bad_request",
                            "from: a queue name, or {queue, where}, for each source",
                        ))
                    }
                }
            }
        }
        _ => {
            return Err(reject(
                "bad_request",
                "from: a queue name or a list of them",
            ))
        }
    }
    if sources.is_empty() {
        return Err(reject("bad_request", "from: name at least one source"));
    }
    let mut seen = std::collections::HashSet::new();
    if let Some(dup) = sources.iter().find(|s| !seen.insert(s.queue.clone())) {
        return Err(reject(
            "bad_request",
            format!("from: {} is named twice", dup.queue),
        ));
    }
    if let Some(k) = READER_KEEPS.iter().find(|k| o.contains_key(**k)) {
        return Err(reject(
            "reading_queue",
            format!(
                "{queue} keeps what its sources keep: set {k} on {}",
                sources
                    .iter()
                    .map(|s| s.queue.as_str())
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
        ));
    }
    let partition_by = match o.get("partitionBy") {
        None | Some(Value::Null) => cfg
            .route()
            .map(|r| r.partition_by.clone())
            .unwrap_or_default(),
        Some(Value::String(s)) if s == "same" || s.is_empty() => String::new(),
        Some(Value::String(s)) if crate::rsm::route::partition_by_valid(s) => s.clone(),
        Some(v) => {
            return Err(reject(
                "bad_request",
                format!("partitionBy: \"same\", data.<path> or headers.<name>, got {v}"),
            ))
        }
    };
    let start_all = match o.get("start") {
        None | Some(Value::Null) => false,
        Some(Value::String(s)) if s == "now" => false,
        Some(Value::String(s)) if s == "all" => true,
        Some(v) => {
            return Err(reject(
                "bad_request",
                format!("start: \"now\" or \"all\", got {v}"),
            ))
        }
    };
    // The history of a source is read once, when a call with `start: "all"`
    // adds it; a change of `where` applies from the next push.
    let before = old.and_then(QueueConfig::route).filter(|r| r.is_reader());
    let start_all = start_all && sources.iter().any(|s| !reads.contains(&s.queue));
    let r = cfg.route_mut();
    r.sources = sources;
    r.partition_by = partition_by;
    r.hidden_group.clear();
    // Where the queue is in that history is no option: a `replace` keeps it as
    // a merge does. The leader decides, against the row as it is by then
    // (`planner/route.rs`, `keep_place`).
    r.catching_up = start_all || before.is_some_and(|b| b.catching_up);
    r.marks = before.map(|b| b.marks.clone()).unwrap_or_default();
    Ok(start_all)
}

/// The answer to a configure that would have ended a reading before its end
/// (`planner/route.rs`, `keep_place`): another configure began or changed it
/// between this one's read of the queue and its entry. `None` for any other
/// reply.
fn still_reading(reply: &Reply) -> Option<ApiOut> {
    match reply {
        Reply::Refused(r) if r.code == crate::rsm::planner::route::CATCH_UP_BEHIND => Some(
            ApiOut::json(503, json!({"error": r.message, "code": r.code}).to_string()),
        ),
        _ => None,
    }
}

fn reader_sources(c: &QueueConfig) -> Vec<String> {
    c.route()
        .map(|r| r.sources.iter().map(|s| s.queue.clone()).collect())
        .unwrap_or_default()
}

/// A queue's part in routing, as the console and `configure` show it.
pub(crate) fn route_json(c: &QueueConfig) -> Value {
    let Some(r) = c.route() else {
        return Value::Null;
    };
    let from: Vec<Value> = r
        .sources
        .iter()
        .map(|s| {
            let conds = crate::rsm::route::compiled(&s.where_json);
            json!({
                "queue": s.queue,
                "where": crate::rsm::route::cond::to_text(&conds),
                "conditions": serde_json::from_str::<Value>(&s.where_json).unwrap_or(Value::Null),
            })
        })
        .collect();
    let shown = |v: &Vec<String>| -> Vec<Value> {
        v.iter()
            .map(|q| match crate::rsm::route::split_hidden(q) {
                Some((src, group)) => json!({"queue": src, "group": group}),
                None => json!({"queue": q}),
            })
            .collect()
    };
    json!({
        "from": from,
        "partitionBy": if r.partition_by.is_empty() { "same".to_string() } else { r.partition_by.clone() },
        "group": if r.hidden_group.is_empty() { Value::Null } else { Value::String(r.hidden_group.clone()) },
        "catchingUp": r.catching_up,
        "readers": shown(&r.readers),
        "holders": shown(&r.holders),
    })
}

/// [`route_json`] of `name`, each reader with the `where` it reads `name` by
/// (a filtered group's included), and `linked: false` on a source whose
/// messages do not come here ([`crate::rsm::route::lists_reader`]) until the
/// next configure: what the queue list and page show. With
/// `detail` (one queue's page) each reader and holder also says how old the
/// oldest message it still keeps is (`oldestUnconsumedAt`, a holder's
/// `holdsRetention`), and a catch-up how far it got (`catchUp`): reads of
/// every partition of each, too many for the list.
pub(crate) fn route_json_read<R: Reads + ?Sized>(
    r: &R,
    tenant: &str,
    name: &str,
    c: &QueueConfig,
    detail: bool,
) -> crate::rsm::store::Result<Value> {
    let mut v = route_json(c);
    let Some(rt) = c.route() else {
        return Ok(v);
    };
    // The oldest message a queue keeps unconsumed, of all its partitions.
    let oldest = |q: &str| -> crate::rsm::store::Result<Option<i64>> {
        let mut pids = Vec::new();
        r.scan_queue_partitions(tenant, q, None, usize::MAX, &mut |pid| {
            pids.push(pid);
            true
        })?;
        let mut at: Option<i64> = None;
        for pid in pids {
            if let Some(t) = r.partition(pid)?.and_then(|p| p.oldest_live_at_us) {
                at = Some(at.map_or(t, |a| a.min(t)));
            }
        }
        Ok(at)
    };
    let age = |at: Option<i64>| at.map_or(Value::Null, |us| json!(reads::iso_ms(us)));
    if let Some(rows) = v.get_mut("from").and_then(Value::as_array_mut) {
        // Not a source any more, though named: deleted, and maybe made again.
        for (row, s) in rows.iter_mut().zip(&rt.sources) {
            let source = r.queue(tenant, &s.queue)?;
            if !source.is_some_and(|c| crate::rsm::route::lists_reader(&c, name)) {
                row["linked"] = Value::Bool(false);
            }
        }
    }
    if let Some(rows) = v.get_mut("readers").and_then(Value::as_array_mut) {
        for (row, reader) in rows.iter_mut().zip(&rt.readers) {
            let Some(rc) = r.queue(tenant, reader)? else {
                continue;
            };
            let rule = rc
                .route()
                .and_then(|rr| rr.sources.iter().find(|s| s.queue == name));
            if let Some(s) = rule {
                let text =
                    crate::rsm::route::cond::to_text(&crate::rsm::route::compiled(&s.where_json));
                if !text.is_empty() {
                    row["where"] = Value::String(text);
                }
            }
            if detail {
                row["oldestUnconsumedAt"] = age(oldest(reader)?);
            }
        }
    }
    if detail {
        if let Some(rows) = v.get_mut("holders").and_then(Value::as_array_mut) {
            for (row, holder) in rows.iter_mut().zip(&rt.holders) {
                let at = oldest(holder)?;
                row["oldestUnconsumedAt"] = age(at);
                row["holdsRetention"] = Value::Bool(at.is_some());
            }
        }
        if rt.catching_up {
            // Messages read of what the sources kept when it started, by the
            // marks the catch-up keeps (`RouteCfg::marks`).
            let marks: std::collections::HashMap<u64, u64> = rt.marks.iter().copied().collect();
            let (mut read, mut total) = (0u64, 0u64);
            for s in &rt.sources {
                let mut pids = Vec::new();
                r.scan_queue_partitions(tenant, &s.queue, None, usize::MAX, &mut |pid| {
                    pids.push(pid);
                    true
                })?;
                for pid in pids {
                    if let Some(p) = r.partition(pid)? {
                        let head = (p.last_offset + 1).max(0) as u64;
                        let start = p.log_start.min(head);
                        let mark = marks.get(&pid).copied().unwrap_or(start).clamp(start, head);
                        read += mark - start;
                        total += head - start;
                    }
                }
            }
            v["catchUp"] = json!({"read": read, "total": total});
        }
    }
    Ok(v)
}

fn config_options(c: &QueueConfig) -> Value {
    json!({"priority":c.priority,"leaseTime":c.lease_time,"retryLimit":c.retry_limit,"retryDelay":c.retry_delay,"maxSize":c.max_queue_size,"maxQueueSize":c.max_queue_size,"ttl":c.ttl,"deadLetterQueue":c.dead_letter_queue,"dlqAfterMaxRetries":c.dlq_after_max_retries,"delayedProcessing":c.delayed_processing,"windowBuffer":c.window_buffer,"retentionSeconds":c.retention_seconds,"completedRetentionSeconds":c.completed_retention_seconds,"retentionEnabled":c.retention_enabled,"encryptionEnabled":c.encryption_enabled,"maxWaitTimeSeconds":c.max_wait_time_seconds,"minPopWaitTime":c.min_pop_wait_time,"dedupWindowSeconds":c.dedup_window_seconds,"retentionSinkHold":c.retention_sink_hold,"retentionSinkHoldMaxSeconds":c.retention_sink_hold_max_seconds})
}
fn configured_json(name: &str, c: &QueueConfig) -> Value {
    let mut v = json!({"configured":true,"queueId":uuid_bytes_to_string(&c.id),"partitionId":Value::Null,"queue":name,"namespace":c.namespace.clone().unwrap_or_default(),"task":c.task.clone().unwrap_or_default(),"storage":"segments","options":config_options(c)});
    if c.route().is_some() {
        v["route"] = route_json(c);
    }
    v
}
/// Every tenant's backlog and every backlogged queue's, `(tenant, queue,
/// pending, processing)`: what waits for a consumer and what is leased, as the
/// overview and the queue list count them. A tenant's total comes first with
/// an empty `queue` (written at zero too); a queue follows only when it holds
/// something. The dashboard's backlog sampler reads it once a minute
/// (`dashboard::collector`).
///
/// It walks partitions only within the read budget ([`stats`]): past it, a
/// queue counts its slowest group's pending messages from the group counters
/// and nothing leased. [`tenant_backlogs_of`] also takes the queues past the
/// budget from their last walk, and keeps the sampler that walks them going.
pub(crate) fn tenant_backlogs<R: TypedReads + ?Sized>(
    r: &R,
    now: i64,
) -> Result<Vec<(String, String, i64, i64)>, StoreError> {
    Ok(stats::backlogs(r, now, stats::exact_budget(), None)?.0)
}

/// Every consumer group's lag on every queue of `store`, and every queue's
/// partitions, at most `budget` cursors walked (`reads::group_lags`): what
/// the collector samples for `/metrics/prometheus`.
pub(crate) fn group_lags_of(
    store: &std::sync::Arc<crate::rsm::store::heed_store::HeedStore>,
    reader: &crate::rsm::qlog::set::QLogReader,
    now: i64,
    budget: usize,
) -> Result<
    (
        Option<crate::rsm::dashboard::collector::GroupLagRead>,
        usize,
    ),
    StoreError,
> {
    store.read(|r| reads::group_lags(r, reader, now, budget))
}

/// Every consumer group's pending count from its group counter
/// ([`reads::group_pending_counters`]).
pub(crate) fn group_pending_counters_of(
    store: &std::sync::Arc<crate::rsm::store::heed_store::HeedStore>,
) -> Result<Vec<crate::rsm::dashboard::collector::GroupLag>, StoreError> {
    store.read(|r| reads::group_pending_counters(r))
}

/// [`tenant_backlogs`] of `store`, with the figures of its last walks for the
/// queues past the read budget.
pub(crate) fn tenant_backlogs_of(
    store: &std::sync::Arc<crate::rsm::store::heed_store::HeedStore>,
    now: i64,
) -> Result<Vec<(String, String, i64, i64)>, StoreError> {
    let known = stats::stats_for(store);
    let (rows, all) =
        store.read(|r| stats::backlogs(r, now, stats::exact_budget(), Some(&known)))?;
    if !all {
        known.wake(None);
    }
    Ok(rows)
}

/// One queue's figures for the list views, summed over its partitions.
#[derive(Default)]
struct SnapCounts {
    parts: i64,
    segments: i64,
    total: i64,
    /// Unconsumed by the slowest cursor, leased ones included.
    pending: i64,
    /// Inside a live lease (a subset of `pending`).
    processing: i64,
    /// On partitions nothing reads (a subset of `pending`, never leased).
    unread: i64,
    dead_letter: i64,
    retained: i64,
}

impl SnapCounts {
    fn of(s: &stats::QueueStat) -> SnapCounts {
        SnapCounts {
            parts: s.fig.parts,
            segments: s.fig.segments,
            total: s.fig.total,
            pending: s.fig.pending,
            processing: s.fig.processing,
            unread: s.fig.unread,
            dead_letter: s.dead_letter,
            retained: s.retained,
        }
    }
}

/// A queue as the queue listing shows it: `pending` excludes
/// what is leased (`processing`); `completed` = total − pending − DLQ, as the
/// queue detail counts it; `unread` is the part of `pending` on partitions
/// that nothing reads ([`stats::Consumers`]).
fn queue_json(name: &str, c: &QueueConfig, n: &SnapCounts) -> Value {
    json!({"id":uuid_bytes_to_string(&c.id),"name":name,"queue":name,"namespace":c.namespace.clone().unwrap_or_default(),"task":c.task.clone().unwrap_or_default(),"storage":"segments","partitions":n.parts,"segments":{"segments":n.segments,"messages":n.total},"messages":{"total":n.total,"pending":(n.pending-n.processing).max(0),"processing":n.processing,"completed":(n.total-n.pending-n.dead_letter).max(0),"deadLetter":n.dead_letter,"unread":n.unread},"retainedBytes":n.retained,"options":config_options(c),"createdAt":crate::rsm::planner::timers::iso_us(c.created_at_us)})
}

/// `GET /api/v1/resources/queues/:queue`: the queue, its first `max`
/// partitions by partition id (sorted by name), and its totals — over the
/// listed partitions, or, when there are more (`"partitionsTruncated"`), the
/// queue's figures ([`stats`]). `max = 0` reads only those figures and never
/// scans DLQ rows or builds per-partition JSON. `statsAge` is seconds since
/// their sample, 0 for a live read, or null while the first sample is pending.
fn queue_detail<R: TypedReads + ?Sized>(
    r: &R,
    tenant: &str,
    queue: &str,
    now: i64,
    max: usize,
    known: &stats::StoreStats,
) -> Result<Option<Value>, StoreError> {
    let Some(cfg) = r.queue(tenant, queue)? else {
        return Ok(None);
    };
    // At most `QUEEN_DASH_SIZES_MAX` partitions are listed; past it the
    // totals are the queue's figures (`stats`), not the listed ones'.
    let mut listed = 0usize;
    let mut truncated = false;
    let mut dlq_by_pid: BTreeMap<u64, i64> = BTreeMap::new();
    if max > 0 {
        // Counted from the rows' heads: no payload is copied.
        reads::each_dlq_head(r, tenant, Some(queue), None, usize::MAX, &mut |(
            _,
            _,
            _,
            row,
        )| {
            *dlq_by_pid.entry(row.pid).or_default() += 1;
        })?;
    }
    let mut partitions = Vec::new();
    let mut totals = [0i64; 6]; // total, pending, processing, completed, dlq, unread
    let readers = stats::Consumers::of(r, tenant, queue)?;
    let mut retained = 0i64;
    let mut segments = 0i64;
    let mut consumed_total = 0u64;
    let mut stats_age = json!(0);
    r.scan_queue_partitions(tenant, queue, None, usize::MAX, &mut |pid| {
        listed += 1;
        if listed > max {
            truncated = true;
            return false;
        }
        let Ok(Some(p)) = r.partition(pid) else { return true };
        let total = (p.last_offset - p.log_start as i64 + 1).max(0);
        let Backlog {
            own,
            processing,
            consumed,
            last_activity,
        } = backlog(r, pid, now);
        // Its filtered groups' share of it, and what nothing reads.
        let share = readers.share(r, tenant, &p.partition, now);
        let (pending, unread) = stats::fold(&p, queue, own, &readers, &share);
        let (pending, unread) = (pending as i64, unread as i64);
        let processing = (processing + share.processing).min(pending);
        let consumed = consumed.saturating_add(share.consumed);
        let last_activity = last_activity.max(share.last_activity);
        let dead_letter: i64 = std::iter::once(&pid)
            .chain(&share.pids)
            .filter_map(|p| dlq_by_pid.get(p))
            .sum();
        let completed = (total - pending - dead_letter).max(0);
        let stats = json!({
            "total":total,"pending":pending,"processing":processing,
            "completed":completed,"failed":Value::Null,"deadLetter":dead_letter,
            "unread":unread
        });
        totals[0] += total;
        totals[1] += pending;
        totals[2] += processing;
        totals[3] += completed;
        totals[4] += dead_letter;
        totals[5] += unread;
        consumed_total = consumed_total.saturating_add(consumed);
        let partition_bytes = r.partition_counter(pid, Counter::RetainedBytes).unwrap_or(0);
        retained += partition_bytes;
        // A partition with messages counts one segment (`stats::add_partition`).
        segments += i64::from(p.last_offset >= p.log_start as i64);
        partitions.push(json!({
            "id":uuid_bytes_to_string(&p.uuid),
            "name":p.partition,
            "createdAt":crate::rsm::planner::timers::iso_us(p.created_at_us),
            "messages":stats,
            "stats":stats,
            "cursor":{"totalConsumed":consumed,"batchesConsumed":0},
            "lastActivity":last_activity.map(crate::rsm::planner::timers::iso_us),
            "oldestMessage":p.oldest_live_at_us.map(crate::rsm::planner::timers::iso_us),
            "newestMessage":if total > 0 { Some(crate::rsm::planner::timers::iso_us(p.last_created_at_us)) } else { None },
            "retainedBytes":partition_bytes
        }));
        true
    })?;
    partitions.sort_by(|a, b| a["name"].as_str().cmp(&b["name"].as_str()));
    let mut partition_count = json!(partitions.len());
    if truncated || max == 0 {
        let (f, exact) = stats::queue_figures(r, tenant, queue, now, stats::exact_budget(), known)?;
        let dlq = stats::dead_letters(r, tenant, queue, &cfg)?;
        totals = [
            f.total,
            f.pending,
            f.processing,
            (f.total - f.pending - dlq).max(0),
            dlq,
            f.unread,
        ];
        segments = f.segments;
        retained = r.queue_counter(tenant, queue, Counter::RetainedBytes)?;
        consumed_total = f.consumed;
        partition_count = if f.at_us > 0 {
            json!(f.parts)
        } else {
            Value::Null
        };
        if !exact {
            stats_age = if f.at_us > 0 {
                json!((now - f.at_us).max(0) / 1_000_000)
            } else {
                Value::Null
            };
        }
    }
    let mut v = json!({
        "id":uuid_bytes_to_string(&cfg.id),"name":queue,
        "namespace":cfg.namespace.clone().unwrap_or_default(),
        "task":cfg.task.clone().unwrap_or_default(),
        "createdAt":crate::rsm::planner::timers::iso_us(cfg.created_at_us),
        "options":config_options(&cfg),"partitions":partitions,
        "segments":{"segments":segments,"messages":totals[0]},
        "totals":{"total":totals[0],"pending":totals[1],"processing":totals[2],"completed":totals[3],"failed":Value::Null,"deadLetter":totals[4],"unread":totals[5]},
        "retainedBytes":retained,
        "partitionCount":partition_count,"totalConsumed":consumed_total,"statsAge":stats_age
    });
    if truncated {
        v["partitionsTruncated"] = Value::Bool(true);
    }
    Ok(Some(v))
}

/// What a partition's cursors say about its backlog. `own` is the committed
/// offset its pending counts from: the slowest named group's, the queue-mode
/// cursor's when no group reads it, `None` when it has no cursor (then
/// [`stats::fold`] says what counts).
struct Backlog {
    own: Option<i64>,
    /// What live leases hold, not yet capped at the pending.
    processing: i64,
    consumed: u64,
    last_activity: Option<i64>,
}

fn backlog<R: TypedReads + ?Sized>(r: &R, pid: crate::rsm::effect::Pid, now: i64) -> Backlog {
    let mut named_min: Option<i64> = None;
    let mut queue_min: Option<i64> = None;
    let mut processing = 0i64;
    let mut consumed = 0u64;
    let mut last_activity: Option<i64> = None;
    let _ = r.scan_cursors(pid, usize::MAX, &mut |group, c| {
        if group == "__QUEUE_MODE__" {
            queue_min = Some(queue_min.map_or(c.committed, |v| v.min(c.committed)));
        } else {
            named_min = Some(named_min.map_or(c.committed, |v| v.min(c.committed)));
        }
        if rows::lease_live(&c, now) {
            processing += c
                .batch_end
                .map(|end| (end as i64 - c.committed).max(0))
                .unwrap_or(0);
        }
        consumed = consumed.saturating_add(c.total_consumed);
        last_activity = match (last_activity, c.lease_acquired_at_us) {
            (Some(a), Some(b)) => Some(a.max(b)),
            (None, Some(b)) => Some(b),
            (a, None) => a,
        };
        true
    });
    Backlog {
        own: named_min.or(queue_min),
        processing,
        consumed,
        last_activity,
    }
}

/// `GET /api/v1/resources/partitions`: the `limit` partitions of the tenant
/// (of `queue`, when given) holding the most pending, pending counted as the
/// queue detail counts it. Only the rows answered pay for their lag. The walk
/// stops after `max` partitions and says so; `None` for no such queue.
fn top_partitions<R: TypedReads + ?Sized>(
    r: &R,
    reader: &crate::rsm::qlog::set::QLogReader,
    tenant: &str,
    queue: Option<&str>,
    limit: usize,
    max: usize,
    now: i64,
) -> Result<Option<Value>, StoreError> {
    let queues = match queue {
        Some(q) => {
            if r.queue(tenant, q)?.is_none() || crate::rsm::moving::queue_sleeps(r, tenant, q)? {
                return Ok(None);
            }
            vec![q.to_string()]
        }
        None => {
            // A filtered group's partitions count in its source's.
            let mut qs = Vec::new();
            crate::rsm::route::scan_visible(r, tenant, &mut |name, _| {
                qs.push(name.to_string());
                true
            })?;
            qs
        }
    };
    let mut walked = 0usize;
    let mut truncated = false;
    // (pending, processing, where its lag is read, queue index, row): the lag
    // of the oldest message something has not consumed, here from its own
    // floor and in its filtered groups' partitions.
    let mut rows = Vec::new();
    'queues: for (qi, name) in queues.iter().enumerate() {
        let readers = stats::Consumers::of(r, tenant, name)?;
        let mut pids = Vec::new();
        r.scan_queue_partitions(
            tenant,
            name,
            None,
            (max - walked).saturating_add(1),
            &mut |pid| {
                pids.push(pid);
                true
            },
        )?;
        for pid in pids {
            if walked == max {
                truncated = true;
                break 'queues;
            }
            walked += 1;
            let Some(p) = r.partition(pid)? else { continue };
            let b = backlog(r, pid, now);
            let share = readers.share(r, tenant, &p.partition, now);
            let (pending, unread) = stats::fold(&p, name, b.own, &readers, &share);
            let pending = pending as i64;
            let processing = (b.processing + share.processing).min(pending);
            let mut lag_at = share.behind;
            // Its own messages count from its floor; a partition nothing
            // reads from its first.
            let own = b.own.or((readers.own() || unread > 0).then_some(-1));
            let uuid = p.uuid;
            let partition = p.partition.clone();
            if let Some(floor) = own {
                lag_at.push((pid, p, floor));
            }
            rows.push((pending, processing, lag_at, qi, partition, uuid, unread));
        }
    }
    rows.sort_by(|a, b| {
        b.0.cmp(&a.0)
            .then_with(|| a.3.cmp(&b.3))
            .then_with(|| a.4.cmp(&b.4))
    });
    rows.truncate(limit);
    let partitions: Vec<Value> = rows
        .into_iter()
        .map(|(pending, processing, lag_at, qi, partition, uuid, unread)| {
            let oldest = if pending > 0 {
                lag_at
                    .iter()
                    .filter_map(|(pid, p, floor)| {
                        reads::oldest_unconsumed_us(reader, tenant, *pid, p, *floor)
                    })
                    .min()
            } else {
                None
            };
            json!({
                "queue":queues[qi],
                "partition":partition,
                "id":uuid_bytes_to_string(&uuid),
                "pending":pending,
                "processing":processing,
                "unread":unread,
                "lagSeconds":oldest.map(|t| ((now - t) as f64 / 1_000_000.0).round().max(0.0) as i64),
            })
        })
        .collect();
    Ok(Some(json!({
        "partitions":partitions,
        "walked":walked,
        "truncated":truncated,
    })))
}

/// A queue's retained bytes by partition name, and whether it has more
/// partitions than listed.
type Sizes = (Map<String, Value>, bool);

/// The retained bytes of a queue's partitions by partition name, the first
/// `max` in partition-id order, and whether it has more; `None` for no such
/// queue.
fn queue_sizes<R: TypedReads + ?Sized>(
    r: &R,
    tenant: &str,
    queue: &str,
    max: usize,
) -> Result<Option<Sizes>, StoreError> {
    if r.queue(tenant, queue)?.is_none() {
        return Ok(None);
    }
    let mut pids = Vec::new();
    r.scan_queue_partitions(tenant, queue, None, max.saturating_add(1), &mut |pid| {
        pids.push(pid);
        true
    })?;
    let truncated = pids.len() > max;
    pids.truncate(max);
    let mut sizes = Map::new();
    for pid in pids {
        if let Ok(Some(p)) = r.partition(pid) {
            let bytes = r
                .partition_counter(pid, Counter::RetainedBytes)
                .unwrap_or(0);
            sizes.insert(p.partition, Value::from(bytes));
        }
    }
    Ok(Some((sizes, truncated)))
}

/// `QUEEN_DASH_SIZES_MAX` (default 100,000): the most partitions one
/// `/sizes` answer lists.
fn sizes_max() -> usize {
    static N: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *N.get_or_init(|| crate::config::env_positive("QUEEN_DASH_SIZES_MAX", 100_000))
}

fn query_value(query: Option<&str>, key: &str) -> Option<String> {
    query_map(query).remove(key)
}

fn query_map(query: Option<&str>) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    for pair in query.unwrap_or("").split('&').filter(|s| !s.is_empty()) {
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        out.insert(percent_decode(k), percent_decode(v));
    }
    out
}

fn percent_decode(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'+' {
            out.push(b' ');
            i += 1;
        } else if b[i] == b'%' && i + 2 < b.len() {
            let h = |c: u8| match c {
                b'0'..=b'9' => Some(c - b'0'),
                b'a'..=b'f' => Some(c - b'a' + 10),
                b'A'..=b'F' => Some(c - b'A' + 10),
                _ => None,
            };
            if let (Some(a), Some(z)) = (h(b[i + 1]), h(b[i + 2])) {
                out.push(a * 16 + z);
                i += 3
            } else {
                out.push(b[i]);
                i += 1
            }
        } else {
            out.push(b[i]);
            i += 1
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

pub(super) fn depth_json<R: Reads + ?Sized>(
    r: &R,
    tenant: &str,
    queue: &str,
    group: Option<&str>,
    now: i64,
) -> crate::rsm::store::Result<Option<Value>> {
    depth_json_limited(r, tenant, queue, group, now, DEPTH_PARTITIONS_DEFAULT)
}

/// The per-partition rows a depth answer lists by default (`?limit=` up to
/// [`DEPTH_PARTITIONS_MAX`]); the totals always count every partition.
pub(super) const DEPTH_PARTITIONS_DEFAULT: usize = 1000;
pub(super) const DEPTH_PARTITIONS_MAX: usize = 10_000;

/// [`depth_json`] listing at most `limit` partitions (by name), with
/// `partitionsTruncated` when it cut: a queue of a million partitions made a
/// million JSON objects per call.
pub(super) fn depth_json_limited<R: Reads + ?Sized>(
    r: &R,
    tenant: &str,
    queue: &str,
    group: Option<&str>,
    now: i64,
    limit: usize,
) -> crate::rsm::store::Result<Option<Value>> {
    let Some(_) = r.queue(tenant, queue)? else {
        return Ok(None);
    };
    // A filtered group's depth is its hidden queue's: only the messages its
    // `where` took, under the source's name.
    if let Some(g) = group.filter(|_| !crate::rsm::route::is_hidden(queue)) {
        let hidden = crate::rsm::route::hidden_queue(queue, g);
        let filter = r.queue(tenant, &hidden)?.and_then(|c| {
            let rt = c.route()?;
            (rt.hidden_group == g).then(|| {
                rt.sources
                    .first()
                    .map(|s| {
                        crate::rsm::route::cond::to_text(&crate::rsm::route::compiled(
                            &s.where_json,
                        ))
                    })
                    .unwrap_or_default()
            })
        });
        if let Some(filter) = filter {
            let mut v = depth_json_limited(r, tenant, &hidden, Some(g), now, limit)?;
            if let Some(o) = v.as_mut().and_then(Value::as_object_mut) {
                o.insert("queue".into(), json!(queue));
                o.insert("filtered".into(), Value::Bool(true));
                o.insert("where".into(), Value::String(filter));
            }
            return Ok(v);
        }
    }
    // Queue level, its filtered groups' share and what nothing reads count
    // ([`stats::fold`]).
    let readers = match group {
        None => Some(stats::Consumers::of(r, tenant, queue)?),
        Some(_) => None,
    };
    let mut unread_total = 0i64;
    // (partition, pending, processing): small rows, the JSON is built only
    // for the ones listed.
    let mut parts: Vec<(String, i64, i64)> = Vec::new();
    let mut conflation = false;
    if let Some(g) = group {
        conflation = r
            .group(tenant, queue, g)?
            .is_some_and(|x| x.meta.conflation);
    }
    // Queue level: every NAMED group of the queue counts, including one with no
    // cursor on a partition yet (it has consumed nothing there), so `pending`
    // is the worst named cursor's; the queue-mode cursor counts only when the
    // queue has no named group.
    let mut named_groups: Vec<String> = Vec::new();
    if group.is_none() {
        r.scan_groups(tenant, queue, usize::MAX, &mut |g, _| {
            if g != "__QUEUE_MODE__" {
                named_groups.push(g.to_string());
            }
            true
        })?;
    }
    r.scan_queue_partitions(tenant, queue, None, usize::MAX, &mut |pid| {
        if let Ok(Some(p)) = r.partition(pid) {
            let live = |c: &crate::rsm::effect::CursorRow| {
                if c.lease_expires_at_us.is_some_and(|x| x > now) {
                    (c.batch_end.unwrap_or(c.committed.max(0) as u64) as i64 - c.committed).max(0)
                } else {
                    0
                }
            };
            let (pending, processing) = if let Some(g) = group {
                let (committed, processing) = r
                    .cursor(pid, g)
                    .ok()
                    .flatten()
                    .map(|c| (c.committed, live(&c)))
                    .unwrap_or((-1, 0));
                (p.pending_from(committed) as i64, processing)
            } else {
                let mut named: Option<i64> = None;
                let mut seen = 0usize;
                let mut qm: Option<i64> = None;
                let mut proc = 0;
                let _ = r.scan_cursors(pid, usize::MAX, &mut |g, c| {
                    if g == "__QUEUE_MODE__" {
                        qm = Some(qm.map_or(c.committed, |x| x.min(c.committed)));
                    } else {
                        seen += 1;
                        named = Some(named.map_or(c.committed, |x| x.min(c.committed)));
                    }
                    proc += live(&c);
                    true
                });
                if seen < named_groups.len() {
                    named = Some(-1);
                }
                let readers = readers.as_ref().expect("read for a queue-level depth");
                let share = readers.share(r, tenant, &p.partition, now);
                let (pending, unread) = stats::fold(&p, queue, named.or(qm), readers, &share);
                unread_total += unread as i64;
                (pending as i64, proc + share.processing)
            };
            let processing = processing.min(pending);
            parts.push((p.partition.to_string(), pending, processing));
        }
        true
    })?;
    parts.sort_by(|a, b| a.0.cmp(&b.0));
    let pending: i64 = parts.iter().map(|p| p.1).sum();
    let processing: i64 = parts.iter().map(|p| p.2).sum();
    let ready = pending - processing;
    let pp = parts.iter().filter(|p| p.1 > 0).count() as i64;
    let pr = parts.iter().filter(|p| p.1 - p.2 > 0).count() as i64;
    let truncated = parts.len() > limit;
    let listed: Vec<Value> = parts
        .iter()
        .take(limit)
        .map(|(partition, pending, processing)| {
            json!({"partition":partition,"pending":pending,"processing":processing,"ready":pending-processing})
        })
        .collect();
    Ok(Some(
        json!({"queue":queue,"group":group,"pending":pending,"processing":processing,"ready":ready,"partitionsPending":pp,"partitionsReady":pr,"conflation":conflation,"effectivePending":if conflation{pp}else{pending},"effectiveReady":if conflation{pr}else{ready},"partitions":listed,"partitionsTruncated":truncated,"unread":unread_total}),
    ))
}

#[cfg(test)]
mod configure_tests {
    use super::*;

    fn opts(v: Value) -> Map<String, Value> {
        v.as_object().cloned().unwrap_or_default()
    }

    /// A configure that would end a reading before its end is told so, with a
    /// 503 (send it again). It read as a lost leader lease until 2026-12-30
    /// (GH#167), and so does any other refusal that is worth a retry.
    #[test]
    fn an_unfinished_reading_is_answered_with_its_own_code() {
        use crate::rsm::planner::{route::CATCH_UP_BEHIND, Refusal};
        let behind = Reply::Refused(Refusal::retry(CATCH_UP_BEHIND, "rd reads src"));
        let out = still_reading(&behind).expect("an answer of its own");
        assert_eq!(out.status, 503);
        let body: Value = serde_json::from_str(&out.body).expect("json");
        assert_eq!(
            body,
            json!({"error":"rd reads src","code":"catch_up_behind"})
        );
        let other = Reply::Refused(Refusal::retry("unavailable", "a move"));
        assert!(still_reading(&other).is_none());
    }

    /// A queue a push created stores no sink-hold ceiling; merging options into
    /// it must not trip the ceiling's range check (it used to answer 400 to
    /// every SDK `.create()` that followed a push).
    #[test]
    fn a_merge_into_an_implicitly_created_queue_is_accepted() {
        let mut cfg = crate::rsm::planner::timers::implicit_queue_config();
        assert_eq!(cfg.retention_sink_hold_max_seconds, 0);
        apply_config_options(&mut cfg, &opts(json!({"leaseTime": 60}))).expect("merge");
        assert_eq!(cfg.lease_time, 60);
        assert_eq!(cfg.retention_sink_hold_max_seconds, 604_800);
    }

    #[test]
    fn an_explicit_out_of_range_sink_hold_ceiling_is_still_refused() {
        let mut cfg = configured_defaults(0);
        let err = apply_config_options(&mut cfg, &opts(json!({"retentionSinkHoldMaxSeconds": 0})));
        assert!(err.is_err());
    }

    /// `null` restores the default (the dashboard editor's reset).
    #[test]
    fn null_restores_the_default() {
        let mut cfg = configured_defaults(0);
        apply_config_options(
            &mut cfg,
            &opts(json!({"leaseTime": 60, "retentionEnabled": true})),
        )
        .unwrap();
        apply_config_options(
            &mut cfg,
            &opts(json!({"leaseTime": null, "retentionEnabled": null})),
        )
        .unwrap();
        let d = configured_defaults(0);
        assert_eq!(cfg.lease_time, d.lease_time);
        assert_eq!(cfg.retention_enabled, d.retention_enabled);
    }
}
