//! `GET /api/v1/status/health`: the cluster's health score
//! (`crate::health_score`) for a fast eye, with every check behind it.
//!
//! What it reads, all of it already read by the console's own pages:
//! - every member's block of `GET /api/v1/raft/members` (this node's, and
//!   each peer's over `/raft/v1/local`), now carrying a `health` object;
//! - the asking tenant's queues, as the overview walks them (pending, the
//!   oldest unread message, dead letters, retention);
//! - the last 15 minutes of every node's dashboard rows for those queues,
//!   summed per queue on each node (`{"kind":"queueSums"}`), for the acks.
//!
//! It changes nothing and refuses nothing. A peer that does not answer is a
//! voter down for the score; one of an older release answers without the
//! `health` object or the queue sums, and the checks that need them are
//! listed under `notMeasured` and `ackRowsMissing`.
//!
//! These three are this group's part of the score
//! ([`health_score::GroupPart`]). With `?inputs=1` an operator's call gets
//! the part itself: a cluster made of sub-clusters asks each one's group for
//! its part and scores them together (`groups/cluster.rs` `cluster_health`).

use std::collections::BTreeMap;

use serde_json::{json, Map, Value};

use super::RaftFacade;
pub(crate) use crate::health_score::QueueSum;
use crate::health_score::{self, GroupPart, QueueStat};
use crate::rsm::facade::{ApiOut, ReqCtx, RsmError};

/// This node's dashboard rows of `tenant`'s queues stamped from `from_us`,
/// summed per queue.
pub(super) fn local_queue_sums(tenant: &str, from_us: i64) -> Vec<QueueSum> {
    let Some(store) = crate::rsm::dashboard::store::global() else {
        return Vec::new();
    };
    let mut by: BTreeMap<String, QueueSum> = BTreeMap::new();
    for r in store
        .range(from_us, i64::MAX)
        .queue
        .into_iter()
        .filter(|r| r.tenant == tenant)
    {
        let s = by.entry(r.queue.clone()).or_insert_with(|| QueueSum {
            queue: r.queue.clone(),
            ..Default::default()
        });
        s.pushed += r.push_messages;
        s.popped += r.pop_messages;
        s.ack_ok += r.ack_success;
        s.ack_failed += r.ack_failed;
    }
    by.into_values().collect()
}

fn add(total: &mut BTreeMap<String, QueueSum>, sums: Vec<QueueSum>) {
    for s in sums {
        let t = total.entry(s.queue.clone()).or_insert_with(|| QueueSum {
            queue: s.queue.clone(),
            ..Default::default()
        });
        t.pushed += s.pushed;
        t.popped += s.popped;
        t.ack_ok += s.ack_ok;
        t.ack_failed += s.ack_failed;
    }
}

impl RaftFacade {
    /// Every node's queue sums for `tenant` from `from_us`, and the peers
    /// that did not answer.
    async fn gather_queue_sums(
        &self,
        tenant: &str,
        from_us: i64,
    ) -> (BTreeMap<String, QueueSum>, Vec<u64>) {
        let mut total = BTreeMap::new();
        add(&mut total, local_queue_sums(tenant, from_us));
        let mut missing = Vec::new();
        if let Some(view) = self.repl.cluster_view() {
            let body = bytes::Bytes::from(
                json!({"kind":"queueSums","tenant":tenant,"fromUs":from_us}).to_string(),
            );
            let calls = view
                .members
                .iter()
                .filter(|m| m.node_id != view.node_id)
                .map(|m| {
                    let repl = self.repl.clone();
                    let body = body.clone();
                    let (id, addr) = (m.node_id, m.raft_addr.clone());
                    async move {
                        let got = repl
                            .call_peer(&addr, "/raft/v1/local", body, super::admin::PEER_GATHER_TTL)
                            .await
                            .and_then(|b| {
                                serde_json::from_slice::<Vec<QueueSum>>(&b)
                                    .map_err(|e| e.to_string())
                            });
                        (id, got)
                    }
                });
            for (id, got) in futures_util::future::join_all(calls).await {
                match got {
                    Ok(sums) => add(&mut total, sums),
                    Err(_) => missing.push(id),
                }
            }
        }
        (total, missing)
    }

    /// This group's part of a score: its members' blocks, the asking
    /// tenant's queues it holds, every member's ack counts of them over the
    /// window, and this node's uptime.
    pub(super) async fn health_part(&self, ctx: &ReqCtx) -> Result<GroupPart, RsmError> {
        let now = super::super::wall_micros();
        let from_us = now - health_score::WINDOW.as_micros() as i64;
        let members = self.raft_members_json().await;
        let stats = self.queue_stats(&ctx.tenant, true).await?;
        let (sums, ack_rows_missing) = self.gather_queue_sums(&ctx.tenant, from_us).await;
        // The acks cover the window, or less on a node that started since:
        // a backlog judged at a 15-minute pace on 2 minutes of acks would
        // read 7 times worse than it is.
        let uptime_s = members
            .get("members")
            .and_then(Value::as_array)
            .and_then(|a| {
                a.iter()
                    .find(|m| m.get("local").and_then(Value::as_bool) == Some(true))
            })
            .and_then(|m| m.get("uptimeSeconds"))
            .and_then(Value::as_f64);
        let queues = stats
            .iter()
            .map(|s| QueueStat {
                name: s.name.clone(),
                pending: s.fig.pending as f64,
                lag_age_s: s.fig.lag_age_s as f64,
                dead_letters: s.dead_letter as f64,
                retention_s: (s.cfg.retention_enabled && s.cfg.retention_seconds > 0)
                    .then_some(f64::from(s.cfg.retention_seconds)),
            })
            .collect();
        Ok(GroupPart {
            members,
            queues,
            sums: sums.into_values().collect(),
            ack_rows_missing,
            queues_exact: stats.iter().all(|s| s.exact),
            uptime_s,
        })
    }

    /// `GET /api/v1/status/health`: the score of the cluster and of the
    /// asking tenant's queues ([`health_score::report`]); with `inputs=1`,
    /// an operator gets this group's part of it ([`Self::health_part`]).
    pub(super) async fn api_status_health(
        &self,
        ctx: ReqCtx,
        query: Option<&str>,
    ) -> Result<ApiOut, RsmError> {
        // `view=tenant`: the score without node details. The HTTP layer adds
        // it for a request the proxy marked as not the cell's operator's
        // (`config.rs` `TENANT_VIEW_HEADER`); anyone may ask for it.
        let view = if query.unwrap_or("").split('&').any(|kv| kv == "view=tenant") {
            health_score::View::Tenant
        } else {
            health_score::View::Operator
        };
        let part = self.health_part(&ctx).await?;
        if view == health_score::View::Operator && health_score::asks_part(query) {
            let body =
                serde_json::to_string(&part).map_err(|e| RsmError::Internal(e.to_string()))?;
            return Ok(ApiOut::json(200, body));
        }
        let answered_by = part.members.get("self").cloned().unwrap_or(Value::Null);
        let (inputs, missing) = health_score::inputs_of(&[(None, part)], &|_, _| true);
        let mut extra = Map::new();
        extra.insert("tenant".into(), json!(ctx.tenant));
        extra.insert(
            "computedAt".into(),
            json!(crate::rsm::planner::timers::iso_us(
                super::super::wall_micros()
            )),
        );
        // Whether every node's acks are in the window; which nodes are
        // missing is the operator's to read.
        extra.insert("acksComplete".into(), json!(missing.is_empty()));
        if view == health_score::View::Operator {
            extra.insert("answeredBy".into(), answered_by);
            extra.insert(
                "ackRowsMissing".into(),
                json!(missing.iter().map(|(_, id)| *id).collect::<Vec<_>>()),
            );
        }
        Ok(ApiOut::json(
            200,
            health_score::report(&inputs, view, extra).to_string(),
        ))
    }
}
