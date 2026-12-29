//! The catalog group's calls (PLAN_GROUPS_AND_MOVES.md, part 1): the rows
//! since a version, a conditional write of one row, and a node's report.
//! Served only by a facade of the catalog group ([`catalog::GROUP`]).

use serde_json::{json, Value};

use crate::rsm::catalog::{
    self as cat, CatalogRow, CatalogWrite, ClusterOut, ClusterReq, ReportIn, ReportOut,
    SubClusterRow, SubState,
};
use crate::rsm::facade::{KvFailure, KvReq, ReqCtx, RsmError};
use crate::rsm::replicator::Replicator;
use crate::rsm::store::{Reads, Store, TypedReads};

use super::{wall_micros, RaftFacade};

/// `QUEEN_SINGLE_NODE_CROSS_STEPS=1`: a sub-cluster of one node takes part
/// in steps across namespaces (off by default: one disk would hold another
/// sub-cluster's outcome).
pub fn single_node_cross_steps() -> bool {
    crate::config::env_bool("QUEEN_SINGLE_NODE_CROSS_STEPS", false)
}

/// A refusal of a node's report: its sub-cluster's number was retired.
pub const SUB_CLUSTER_RETIRED: &str = "sub_cluster_retired";

/// A refusal of a node's report: it reported another sub-cluster before.
pub const NODE_CHANGED_SUB_CLUSTER: &str = "node_changed_sub_cluster";

fn kv_err(e: KvFailure) -> RsmError {
    match e {
        KvFailure::Rsm(e) => e,
        other => RsmError::Internal(format!("catalog write: {other:?}")),
    }
}

impl RaftFacade {
    pub(super) async fn cluster_impl(
        &self,
        ctx: ReqCtx,
        req: ClusterReq,
    ) -> Result<ClusterOut, RsmError> {
        if self.place.group != cat::GROUP {
            return Err(RsmError::Rejected {
                code: "not_the_catalog".into(),
                message: format!("raft group {} is not the catalog", self.place.group),
            });
        }
        // The catalog's own tenant, whoever asked: a node's call carries no
        // client credential.
        let ctx = ReqCtx::new(cat::TENANT, ctx.deadline);
        match req {
            ClusterReq::Rows { since } => {
                let (version, rows) = self.catalog_rows(&ctx, since).await?;
                Ok(ClusterOut::Rows(ReportOut {
                    version,
                    rows,
                    refused: None,
                    leaders: self.reports.leaders(),
                }))
            }
            ClusterReq::Write(w) => Ok(ClusterOut::Written(self.catalog_write(&ctx, &w).await?)),
            ClusterReq::Report(r) => Ok(ClusterOut::Report(self.report_in(&ctx, r).await?)),
            ClusterReq::Overview => {
                let (_, rows) = self.catalog_rows(&ctx, 0).await?;
                let mut copy = cat::CatalogCopy::default();
                copy.apply(&rows);
                let h = crate::rsm::facade::Rsm::health(self);
                let advice: Vec<Value> = copy.advice.values().cloned().collect();
                let o = cat::overview::overview(&cat::overview::OverviewIn {
                    copy: &copy,
                    reports: self.reports.last(),
                    now_us: wall_micros(),
                    // The catalog's leader as this member knows it: itself
                    // when it leads (`leader_node` names only another node).
                    catalog_leader: crate::rsm::facade::Rsm::group_leader(self),
                    has_majority: h.leader_known,
                    advice,
                    single_node_cross_steps: single_node_cross_steps(),
                });
                Ok(ClusterOut::Json(o))
            }
            ClusterReq::Advise => {
                if !crate::rsm::facade::Rsm::leads(self, cat::TENANT) {
                    return Ok(ClusterOut::Written(None));
                }
                let (_, rows) = self.catalog_rows(&ctx, 0).await?;
                let mut copy = cat::CatalogCopy::default();
                copy.apply(&rows);
                let now = wall_micros();
                let history = copy
                    .nodes
                    .keys()
                    .map(|id| (*id, self.reports.history(*id, now - 30 * 60_000_000)))
                    .collect();
                let fresh = cat::advice::advise(
                    &copy,
                    &history,
                    &copy.advice,
                    now,
                    &cat::advice::AdviceCfg::from_env(),
                );
                let mut written = 0u64;
                for (id, v) in fresh {
                    if copy.advice.get(&id) == Some(&v) {
                        continue;
                    }
                    let w = CatalogWrite {
                        key: cat::advice_key(&id),
                        value: v,
                        if_version: None,
                    };
                    if self.catalog_write(&ctx, &w).await?.is_some() {
                        written += 1;
                    }
                }
                Ok(ClusterOut::Written(Some(written)))
            }
            ClusterReq::History { from_us, to_us } => {
                let (_, rows) = self.catalog_rows(&ctx, 0).await?;
                let mut copy = cat::CatalogCopy::default();
                copy.apply(&rows);
                let by_node = copy
                    .nodes
                    .keys()
                    .map(|id| {
                        let h: Vec<cat::NodeReport> = self
                            .reports
                            .history(*id, from_us)
                            .into_iter()
                            .filter(|r| r.at_us <= to_us)
                            .collect();
                        (*id, h)
                    })
                    .collect();
                Ok(ClusterOut::Json(cat::overview::history(
                    &copy, &by_node, from_us, to_us,
                )))
            }
        }
    }

    /// Every row above `since`, and the catalog's own version: the highest one
    /// of all its rows. It is below `since` when this group came back from a
    /// backup that is older than what the asker holds.
    async fn catalog_rows(
        &self,
        ctx: &ReqCtx,
        since: u64,
    ) -> Result<(u64, Vec<CatalogRow>), RsmError> {
        self.linearizable(ctx).await?;
        // Apply waits while the rows are read: the answer holds every row up to
        // its version, and the asker asks only for later ones the next time.
        // Until 2026-12-23 apply went on. When it wrote a row that the scan had
        // passed, and then one that was still to come, the answer had the
        // version of the second and not the first, which the asker never got.
        let _whole = self.store.entry_gate().whole();
        self.store
            .read(|r| {
                let mut rows = Vec::new();
                let mut top = 0u64;
                let mut bad: Option<String> = None;
                r.scan_kv(
                    cat::TENANT,
                    cat::KV_NS,
                    "",
                    None,
                    usize::MAX,
                    &mut |key, row| {
                        top = top.max(row.version);
                        if row.version > since {
                            match serde_json::from_slice::<Value>(&row.value) {
                                Ok(value) => rows.push(CatalogRow {
                                    key: key.to_string(),
                                    value,
                                    version: row.version,
                                }),
                                Err(e) => {
                                    bad = Some(format!("catalog row {key}: {e}"));
                                    return false;
                                }
                            }
                        }
                        true
                    },
                )?;
                if let Some(b) = bad {
                    return Err(crate::rsm::store::StoreError::corrupt(
                        crate::rsm::store::Keyspace::Kv,
                        b,
                    ));
                }
                Ok((top, rows))
            })
            .map_err(|e| RsmError::Internal(format!("catalog read: {e}")))
    }

    /// One row written, under its condition: its new version, or `None`
    /// when the condition did not hold.
    async fn catalog_write(&self, ctx: &ReqCtx, w: &CatalogWrite) -> Result<Option<u64>, RsmError> {
        let op = match w.if_version {
            Some(0) => json!({"op": "putIfAbsent", "ns": cat::KV_NS, "key": w.key,
                              "value": w.value, "forever": true}),
            Some(v) => json!({"op": "put", "ns": cat::KV_NS, "key": w.key,
                              "value": w.value, "forever": true, "expect": v}),
            None => json!({"op": "put", "ns": cat::KV_NS, "key": w.key,
                           "value": w.value, "forever": true}),
        };
        // A command of its own: the first report of a node writes two rows, and
        // the leader's advice can be several. Until 2026-12-23 all of them had
        // the call's id. The leader answers a second command of one id as the
        // first, and does not run it: only the first row was written.
        let ctx = super::phase2::next_command(ctx);
        let out = self.kv_impl(ctx, KvReq { ops: vec![op] }, false).await;
        match out {
            Ok(out) => {
                let r = out.results.first().cloned().unwrap_or(Value::Null);
                Ok((r.get("applied") == Some(&Value::Bool(true)))
                    .then(|| r.get("version").and_then(Value::as_u64))
                    .flatten())
            }
            Err(KvFailure::Precondition { .. }) => Ok(None),
            Err(e) => Err(kv_err(e)),
        }
    }

    /// Whether the first node of a sub-cluster may be listed: once every member
    /// of the catalog is. A member serves as if there were no other sub-cluster
    /// until it has read the catalog, and is listed after that
    /// ([`crate::rsm::replicator::raft::before_catalog`]). The node asks again.
    async fn members_listed(
        &self,
        all: &[CatalogRow],
        node: &cat::NodeRow,
    ) -> Result<(), RsmError> {
        static SAID: crate::obs::Sampler = crate::obs::Sampler::new(10_000);
        let mut unlisted = self.repl.membership().await.voters;
        unlisted.retain(|id| !all.iter().any(|row| row.key == cat::node_key(0, *id)));
        if unlisted.is_empty() || node.catalog_member {
            return Ok(());
        }
        if let Some(suppressed) = SAID.tick_now() {
            tracing::info!(target: "rsm", node = %node.name, sub_cluster = node.sub_cluster, waits_for = ?unlisted, suppressed, "cluster: a new sub-cluster is listed once every member of the catalog has reported, and these have not");
        }
        Err(RsmError::Retry { leader_hint: None })
    }

    /// A node's report: kept in memory; its node and sub-cluster listed when
    /// new; the catalog's changes above what it holds answered.
    async fn report_in(&self, ctx: &ReqCtx, r: ReportIn) -> Result<ReportOut, RsmError> {
        self.reports.put(r.report.clone());
        let (_, all) = self.catalog_rows(ctx, 0).await?;
        let find = |key: &str| all.iter().find(|row| row.key == key);
        let sub = find(&cat::sub_key(r.node.sub_cluster))
            .and_then(|row| serde_json::from_value::<SubClusterRow>(row.value.clone()).ok());
        // The node is judged before anything is written: only one that is
        // accepted gets its rows. Until 2026-12-23 its sub-cluster was listed
        // first, and when the first node of a new one was refused, that
        // sub-cluster stayed listed, active and without a node.
        //
        // A retired number is never used again. A node's name is unique in the
        // cluster and its sub-cluster is its for life: a name listed in another
        // sub-cluster is refused.
        let elsewhere = all
            .iter()
            .filter(|row| row.key.starts_with("node/"))
            .filter_map(|row| serde_json::from_value::<cat::NodeRow>(row.value.clone()).ok())
            .find(|n| n.name == r.node.name && n.sub_cluster != r.node.sub_cluster);
        let refused = match (&sub, elsewhere) {
            (Some(s), _) if s.state == SubState::Retired => Some(format!(
                "{SUB_CLUSTER_RETIRED}: sub-cluster {} was retired; a number is never used \
                 twice, start the node with a new QUEEN_SUB_CLUSTER",
                r.node.sub_cluster
            )),
            (_, Some(n)) => Some(format!(
                "{NODE_CHANGED_SUB_CLUSTER}: node {} belongs to sub-cluster {}, not {}",
                r.node.name, n.sub_cluster, r.node.sub_cluster
            )),
            _ => None,
        };
        if refused.is_none() && sub.is_none() && r.node.sub_cluster != 0 {
            self.members_listed(&all, &r.node).await?;
        }
        let mut wrote = false;
        if refused.is_none() {
            // Its sub-cluster: listed at its first report.
            if sub.is_none() {
                let row = SubClusterRow {
                    id: r.node.sub_cluster,
                    state: SubState::Active,
                    created_us: wall_micros(),
                    retired_us: None,
                };
                let w = CatalogWrite {
                    key: cat::sub_key(r.node.sub_cluster),
                    value: serde_json::to_value(&row)
                        .map_err(|e| RsmError::Internal(e.to_string()))?,
                    if_version: Some(0),
                };
                self.catalog_write(ctx, &w).await?;
                wrote = true;
            }
            // The node: listed at its first report, its addresses kept current.
            let have = find(&cat::node_key(r.node.sub_cluster, r.node.id));
            let row =
                have.and_then(|row| serde_json::from_value::<cat::NodeRow>(row.value.clone()).ok());
            if row.as_ref() != Some(&r.node) {
                let w = CatalogWrite {
                    key: cat::node_key(r.node.sub_cluster, r.node.id),
                    value: serde_json::to_value(&r.node)
                        .map_err(|e| RsmError::Internal(e.to_string()))?,
                    if_version: Some(have.map_or(0, |h| h.version)),
                };
                // Another member may have written it from the same report: a
                // failed condition is that, and fine.
                self.catalog_write(ctx, &w).await?;
                wrote = true;
            }
        }
        let (version, rows) = if wrote {
            self.catalog_rows(ctx, r.have).await?
        } else {
            let top = all.iter().map(|row| row.version).max().unwrap_or(0);
            (
                top,
                all.into_iter().filter(|row| row.version > r.have).collect(),
            )
        };
        Ok(ReportOut {
            version,
            rows,
            refused,
            leaders: self.reports.leaders(),
        })
    }
}

impl RaftFacade {
    /// Each namespace of this group's store with its queues, the messages
    /// ever pushed to them and the bytes they hold; namespaces whose rows
    /// sleep here (arriving, or kept after a move) are not this group's.
    pub(super) fn namespace_loads_impl(&self) -> Vec<cat::NsLoad> {
        use crate::rsm::store::keys::{self, Counter};
        let read = self.store.read(|r| {
            let asleep = crate::rsm::moving::sleeping(r)?;
            let mut queues: Vec<(String, String, Option<String>)> = Vec::new();
            r.scan_raw(
                crate::rsm::store::Keyspace::Queues,
                &[],
                &[],
                usize::MAX,
                &mut |k, v| {
                    if let Some((tenant, at)) = keys::read_name(k, 0) {
                        if let Some((queue, _)) = keys::read_name(k, at) {
                            let label = crate::rsm::store::rows::queue_decode(v)
                                .ok()
                                .and_then(|c| c.namespace);
                            queues.push((tenant, queue, label));
                        }
                    }
                    true
                },
            )?;
            let mut by: std::collections::BTreeMap<(String, String), cat::NsLoad> =
                Default::default();
            for (tenant, queue, label) in queues {
                let ns = label.unwrap_or_default();
                let k = crate::rsm::owner::NsKey::new(&tenant, &ns);
                if asleep.contains(&k) {
                    continue;
                }
                let hidden = crate::rsm::route::is_hidden(&queue);
                let pushed =
                    r.counter_at(&keys::counter_queue(&tenant, &queue, Counter::Pushed))?;
                let bytes = r.counter_at(&keys::counter_queue(
                    &tenant,
                    &queue,
                    Counter::RetainedBytes,
                ))?;
                let acked =
                    r.counter_at(&keys::counter_queue(&tenant, &queue, Counter::Completed))?;
                let consumed =
                    r.counter_at(&keys::counter_queue(&tenant, &queue, Counter::Consumed))?;
                let dead =
                    r.counter_at(&keys::counter_queue(&tenant, &queue, Counter::DlqCount))?;
                let e = by
                    .entry((tenant.clone(), ns.clone()))
                    .or_insert_with(|| cat::NsLoad {
                        tenant,
                        namespace: ns,
                        ..cat::NsLoad::default()
                    });
                // A filtered group's hidden queue is no queue of its own and
                // its links no messages; what the group read, acknowledged
                // and gave up on is its namespace's.
                if !hidden {
                    e.queues += 1;
                    e.messages += pushed.max(0) as u64;
                    e.bytes += bytes.max(0) as u64;
                }
                e.acked += acked.max(0) as u64;
                e.consumed += consumed.max(0) as u64;
                e.dead_letters += dead.max(0) as u64;
            }
            // The placement's version, from each namespace's owner row.
            for l in by.values_mut() {
                if l.namespace.is_empty() {
                    continue;
                }
                l.version = r
                    .kv(
                        &l.tenant,
                        crate::namespaces::CATALOG_KV_NS,
                        &crate::namespaces::namespace_key(&l.namespace),
                    )?
                    .and_then(|row| serde_json::from_slice::<Value>(&row.value).ok())
                    .map(|v| v.get("version").and_then(Value::as_u64).unwrap_or(1));
            }
            Ok(by.into_values().collect::<Vec<_>>())
        });
        read.unwrap_or_default()
    }
}

impl RaftFacade {
    /// Tests: hold every namespace, as a restored group starts.
    #[cfg(test)]
    pub(crate) fn hold_for_restore(&self) {
        self.engine.owners().hold();
    }
}
