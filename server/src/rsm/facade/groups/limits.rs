//! A change of a grant or a switch in a cluster of several raft groups, and
//! the removal of a tenant: made in every group, and noted in the cluster's
//! catalog (`rsm/limits.rs`).
//!
//! # A change
//!
//! The caller's home takes it first. Its answer is the call's, and says when
//! the change was made. The other groups and the catalog then take it with that
//! time, all at once. The call succeeds when every group has the change, or
//! when the catalog has it: the leader of a sub-cluster that lacks it takes it
//! from there at its next report ([`GroupRouter::level_limits`]). Else the
//! answer is a 503 that says who lacks it, and the same call can be sent again.
//!
//! # A removal
//!
//! The catalog notes first that the tenant's grants are gone, then every group
//! deletes what it holds of the tenant. The other way round, a report in
//! between would bring the grants back from the catalog.
//!
//! Until 2026-12-23 the router told the catalog of the ephemeral switch and
//! grants alone. It read them out of the call by field names of its own, and
//! when no member of the catalog took them it said nothing. The removal of a
//! tenant left its ephemeral grant in the catalog, which gave it back.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use futures_util::future::join_all;
use serde_json::{json, Map, Value};

use super::cluster::{refusal, wall_us, ClusterView};
use super::nsroute::{next_ctx, query_value, wrong_of_rsm};
use super::GroupRouter;
use crate::rsm::catalog::{self as cat, CatalogWrite, ClusterOut, ClusterReq, LimitRow};
use crate::rsm::effect::QuotaKind;
use crate::rsm::facade::{ApiOut, ApiReq, Deadline, EphControl, ReqCtx, RsmError};
use crate::rsm::limits::{self, Limit, LimitKey};
use crate::switches::Switches;

/// How long the other groups and the catalog have to take a change. They
/// answer in milliseconds, or in a second or two when a leader has just gone.
const TOLD_WITHIN: Duration = Duration::from_secs(4);

/// How long one member of the catalog has to take a row before the next one is
/// asked: a node that is stopped takes the call and never answers.
const MEMBER_TRY: Duration = Duration::from_secs(1);

/// The pause before a group, or the catalog, is asked again.
const AGAIN_AFTER: Duration = Duration::from_millis(100);

/// How often one call makes its change, at most, when a later one is found in
/// place. That one was made earlier by a clock that is ahead, or in the same
/// moment by another call, and two such calls end here.
const ROUNDS: usize = 3;

/// The rows a report writes into the catalog at once.
const AT_ONCE: usize = 16;

/// The code of an answer that says that some groups did what the call asked
/// and others did not.
const PARTLY_APPLIED: &str = "partly_applied";

/// What came of telling the other groups and the catalog of a change.
#[derive(Default)]
struct Told {
    /// The groups that did not take it, each with the reason.
    missing: Vec<(usize, String)>,
    /// Why the catalog did not take it.
    unnoted: Option<String>,
    /// The time of a later change, to another value, that one of them has.
    later: Option<i64>,
}

/// What to do about a row of the catalog, seeing the one in place.
enum Over {
    Write(Value),
    /// The one in place stays. The time is there when it is a later change, to
    /// another value.
    Stays(Option<i64>),
}

impl GroupRouter {
    /// A call that changes a grant or a switch, or removes a tenant: made in
    /// every group. `None` for any other call, and on a node of one raft group
    /// without a catalog, where that group is all there is.
    pub(super) async fn limits_api(
        &self,
        ctx: &ReqCtx,
        req: &ApiReq,
    ) -> Option<Result<ApiOut, RsmError>> {
        if self.cataloged().is_none() && self.group_count() == 1 {
            return None;
        }
        if limits::is_change(&req.method, &req.path) {
            return Some(self.change_limits(ctx, req).await);
        }
        if req.method == "DELETE" && req.path == "/api/v1/resources/tenant" {
            return Some(self.remove_tenant(ctx, req).await);
        }
        None
    }

    async fn change_limits(&self, ctx: &ReqCtx, req: &ApiReq) -> Result<ApiOut, RsmError> {
        let asked = match limits::asked(&req.path, &ctx.tenant, &req.body) {
            Ok(asked) => asked,
            Err(refused) => return refused,
        };
        // A caller's change is made now: the time in a query is for a group.
        let call = ApiReq {
            query: None,
            ..req.clone()
        };
        let home = self.default_group(&ctx.tenant);
        let out = self.serving(home).api(ctx.clone(), call.clone()).await?;
        if !(200..300).contains(&out.status) {
            return Ok(out);
        }
        let mut answer: Map<String, Value> = serde_json::from_str(&out.body).unwrap_or_default();
        // A home that runs an older release does not say when.
        let mut at = answer
            .get(limits::AT)
            .and_then(Value::as_i64)
            .unwrap_or_else(wall_us);
        let mut groups = self.every_group();
        groups.retain(|g| *g != home);
        let mut told = self.tell(ctx, &call, &asked, at, &groups).await;
        for _ in 1..ROUNDS {
            let Some(later) = told.later else { break };
            // This call came after that change, so it is made again, later.
            at = wall_us().max(later.saturating_add(1));
            if !groups.contains(&home) {
                groups.push(home);
            }
            told = self.tell(ctx, &call, &asked, at, &groups).await;
        }

        let missing: Vec<usize> = told.missing.iter().map(|(g, _)| *g).collect();
        let noted = self.cluster.is_some() && told.unnoted.is_none();
        if !missing.is_empty() && !noted {
            let lacking = self.with_reasons(&told.missing);
            let mut message = format!("the change did not reach {lacking}");
            if let Some(why) = &told.unnoted {
                message.push_str(&format!(
                    ", nor the cluster's catalog, which would bring it there ({why})"
                ));
            }
            message.push_str(". Send the same call again");
            let extra = json!({ "missingIn": missing });
            return Ok(refusal(503, PARTLY_APPLIED, message, extra));
        }
        answer.insert(limits::AT.to_string(), json!(at));
        if !missing.is_empty() || told.unnoted.is_some() {
            tracing::warn!(
                target: "rsm",
                path = %req.path,
                missing = ?told.missing,
                catalog = ?told.unnoted,
                "limits: a change is not everywhere yet; the next reports bring it there"
            );
        }
        if !missing.is_empty() {
            answer.insert("pendingSubClusters".to_string(), json!(missing));
        }
        if told.unnoted.is_some() {
            answer.insert("pendingCatalog".to_string(), json!(true));
        }
        Ok(ApiOut::json(out.status, Value::Object(answer).to_string()))
    }

    /// Tell `groups` and the catalog of a change made at `at`, all at once.
    async fn tell(
        &self,
        ctx: &ReqCtx,
        call: &ApiReq,
        asked: &[Limit],
        at: i64,
        groups: &[usize],
    ) -> Told {
        let until = Deadline::after(ctx.deadline.remaining().min(TOLD_WITHIN));
        let ctx = ReqCtx {
            deadline: until,
            ..ctx.clone()
        };
        let call = ApiReq {
            query: Some(format!("{}={at}", limits::AT)),
            ..call.clone()
        };
        let asks = groups
            .iter()
            .map(|&g| self.ask_group(&ctx, &call, g, until));
        let (answers, noted) = tokio::join!(join_all(asks), self.note_change(asked, at, until));
        let mut told = Told::default();
        for (&g, answer) in groups.iter().zip(answers) {
            match answer {
                Ok(out) => {
                    let answer: Value = serde_json::from_str(&out.body).unwrap_or_default();
                    if answer["superseded"] == json!(true) {
                        told.later = told.later.max(Some(limits::at_of(&answer)));
                    }
                }
                Err(why) => told.missing.push((g, why)),
            }
        }
        match noted {
            Ok(later) => told.later = told.later.max(later),
            Err(e) => told.unnoted = Some(why(&e)),
        }
        told
    }

    /// The groups that hold grants and switches: every sub-cluster that is not
    /// retired, or every raft group of a cluster without sub-clusters.
    fn every_group(&self) -> Vec<usize> {
        match &self.cluster {
            Some(view) => self.sub_clusters_to_ask(&view.copy()),
            None => (0..self.group_count()).collect(),
        }
    }

    /// `call` in group `g`, sent again until `until` while the group cannot
    /// take it. When it did not do it: why, for a person.
    async fn ask_group(
        &self,
        ctx: &ReqCtx,
        call: &ApiReq,
        g: usize,
        until: Deadline,
    ) -> Result<ApiOut, String> {
        loop {
            let answer = match self.group_opt(g) {
                Some(group) => {
                    // Not longer than the call has: a node that is stopped
                    // takes it and never answers.
                    let answer = group.api(next_ctx(ctx), call.clone());
                    tokio::time::timeout(ctx.deadline.remaining(), answer)
                        .await
                        .unwrap_or(Err(RsmError::Timeout))
                }
                // This node has just learned of it: the table has it in a moment.
                None => Err(RsmError::NoLeader),
            };
            match answer {
                Ok(out) if (200..300).contains(&out.status) => return Ok(out),
                Ok(out) => return Err(said(&out)),
                Err(e) if not_now(&e) && until.remaining() > AGAIN_AFTER => {
                    tokio::time::sleep(AGAIN_AFTER).await;
                }
                Err(e) => return Err(why(&e)),
            }
        }
    }

    /// Note a change made at `at` in the cluster's catalog, where there is one.
    /// The time of a later change, to another value, that stays there.
    async fn note_change(
        &self,
        asked: &[Limit],
        at: i64,
        until: Deadline,
    ) -> Result<Option<i64>, RsmError> {
        let Some(view) = &self.cluster else {
            return Ok(None);
        };
        let notes = asked
            .iter()
            .map(|limit| self.note_limit(view, limit, at, until));
        let mut later = None;
        for noted in join_all(notes).await {
            later = later.max(noted?);
        }
        Ok(later)
    }

    async fn note_limit(
        &self,
        view: &ClusterView,
        limit: &Limit,
        at: i64,
        until: Deadline,
    ) -> Result<Option<i64>, RsmError> {
        let key = limit.key().catalog_key();
        let over = |there: Option<&LimitRow>| {
            // A removal is another value also where the new grant allows nothing.
            let removed = there.is_some_and(|row| limits::is_removed(&row.value));
            let there = there.and_then(|row| Limit::of_row(&key, &row.value));
            let step = limits::step(vec![limit.clone()], &[there], Some(at), at);
            match step.write.first() {
                Some(new) => Over::Write(new.row()),
                None => Over::Stays((removed || step.superseded).then_some(step.at_us)),
            }
        };
        self.put_row(view, &key, over, until).await
    }

    /// Write catalog row `key` as `over` judges the one in place, and judge
    /// again when another write of that row came first: each write names the
    /// version it replaces. The answer is that of [`Over::Stays`], or `None`
    /// once the row is written.
    async fn put_row(
        &self,
        view: &ClusterView,
        key: &str,
        over: impl Fn(Option<&LimitRow>) -> Over,
        until: Deadline,
    ) -> Result<Option<i64>, RsmError> {
        let (rows, _) = view.limits();
        let mut there = rows.get(key).cloned();
        let mut last = RsmError::Timeout;
        loop {
            let value = match over(there.as_ref()) {
                Over::Write(value) => value,
                Over::Stays(later) => return Ok(later),
            };
            let version = there.as_ref().map_or(0, |row| row.version);
            let w = CatalogWrite {
                key: key.to_string(),
                value: value.clone(),
                if_version: Some(version),
            };
            match put_in_catalog(view, w, until).await {
                Ok(Some(version)) => {
                    view.note_limits(vec![(key.to_string(), value, version)]);
                    return Ok(None);
                }
                // The row is another one by now.
                Ok(None) => {}
                Err(e) if not_now(&e) => last = e,
                Err(e) => return Err(e),
            }
            if until.remaining() <= AGAIN_AFTER {
                return Err(last);
            }
            tokio::time::sleep(AGAIN_AFTER).await;
            // What is there now: another call's row, or this one after all,
            // when only its answer was lost. In a catalog that came back from a
            // backup it is an older one than the copy's, or none.
            let read = self.ask_catalog(ClusterReq::Rows { since: 0 });
            match tokio::time::timeout(until.remaining(), read).await {
                Ok(Ok(ClusterOut::Rows(out))) => {
                    let row = out.rows.into_iter().find(|row| row.key == key);
                    there = row.map(|row| LimitRow {
                        value: row.value,
                        version: row.version,
                    });
                }
                Ok(Ok(other)) => return Err(RsmError::Internal(format!("rows: {other:?}"))),
                Ok(Err(e)) => last = e,
                Err(_) => return Err(last),
            }
        }
    }

    /// `DELETE /api/v1/resources/tenant`: what every group holds of a tenant,
    /// and its grants in the catalog. Every part can be done twice, so a call
    /// that did not reach all of them is sent again.
    async fn remove_tenant(&self, ctx: &ReqCtx, req: &ApiReq) -> Result<ApiOut, RsmError> {
        let in_query = query_value(req.query.as_deref(), "tenant");
        let tenant = match limits::tenant_to_remove(&ctx.tenant, in_query, &req.body) {
            Ok(tenant) => tenant,
            Err(refused) => return refused,
        };
        // A standby deletes nothing of its own, in its catalog either.
        if self.first_local().is_standby() {
            return Err(RsmError::Standby);
        }
        let until = Deadline::after(ctx.deadline.remaining().min(TOLD_WITHIN));
        if let Some(view) = &self.cluster {
            let began = wall_us();
            let marks =
                limits::KINDS.map(|kind| self.mark_removed(view, kind, &tenant, began, until));
            if let Some(e) = join_all(marks).await.into_iter().find_map(Result::err) {
                let message = format!(
                    "nothing of tenant {tenant} is deleted yet: the cluster's catalog has to note \
                     first that its grants are gone, and did not ({}). Send the same call again",
                    why(&e)
                );
                return Ok(refusal(503, "unavailable", message, Value::Null));
            }
        }

        // To each group it is a call of the tenant itself.
        let ctx = ReqCtx {
            tenant: tenant.clone(),
            ..ctx.clone()
        };
        let call = ApiReq {
            method: req.method.clone(),
            path: req.path.clone(),
            query: None,
            body: Vec::new(),
        };
        let groups = self.every_group();
        let until = Deadline::after(TOLD_WITHIN);
        let asks = groups
            .iter()
            .map(|&g| self.ask_group(&ctx, &call, g, until));
        let answers = join_all(asks).await;
        // Its list of namespaces and queues went with it.
        self.catalogs.forget(&tenant);
        let mut deleted = 0;
        let mut missing = Vec::new();
        for (g, answer) in groups.into_iter().zip(answers) {
            match answer {
                Ok(out) => {
                    let answer: Value = serde_json::from_str(&out.body).unwrap_or_default();
                    deleted += answer["partitionsDeleted"].as_u64().unwrap_or(0);
                }
                Err(why) => missing.push((g, why)),
            }
        }
        if !missing.is_empty() {
            let message = format!(
                "tenant {tenant} is not deleted in {}. Send the same call again",
                self.with_reasons(&missing)
            );
            let missing: Vec<usize> = missing.iter().map(|(g, _)| *g).collect();
            let extra = json!({ "tenant": tenant, "missingIn": missing });
            return Ok(refusal(503, PARTLY_APPLIED, message, extra));
        }
        let answer = json!({
            "success": true,
            "tenant": tenant,
            "partitionsDeleted": deleted,
            "done": true,
        });
        Ok(ApiOut::json(200, answer.to_string()))
    }

    /// Note in the catalog that `tenant` has no grant of `kind`, later than
    /// what is there. Also where there is no row: a sub-cluster can hold a
    /// grant that has not come to the catalog yet. A removal noted since
    /// `began` is as good as this one.
    async fn mark_removed(
        &self,
        view: &ClusterView,
        kind: QuotaKind,
        tenant: &str,
        began: i64,
        until: Deadline,
    ) -> Result<(), RsmError> {
        let key = LimitKey::Grant(kind, tenant.to_string()).catalog_key();
        let over = |there: Option<&LimitRow>| {
            let at = there.map_or(0, |row| limits::at_of(&row.value));
            if at >= began && there.is_some_and(|row| limits::is_removed(&row.value)) {
                return Over::Stays(None);
            }
            Over::Write(limits::removed_row(began.max(at.saturating_add(1))))
        };
        self.put_row(view, &key, over, until).await.map(|_| ())
    }

    /// At a report: write into this node's sub-cluster what the catalog has
    /// later, and into the catalog what the sub-cluster has later. The leader
    /// does it. What is not done now is done at the next report.
    pub(in crate::rsm) async fn level_limits(&self, view: &ClusterView) {
        let group = self.first_local();
        // A standby has what its source has. A restored group waits for its
        // check. A node that the catalog refuses may be of another cluster.
        if !group.leads("")
            || group.is_standby()
            || group.restore_held()
            || view.refused().is_some()
        {
            return;
        }
        let held = match group.limits().await {
            Ok(held) => held,
            Err(RsmError::Unsupported) => return,
            Err(e) => {
                tracing::warn!(target: "rsm", error = %e, "limits: this sub-cluster's grants and switches could not be read; again at the next report");
                return;
            }
        };
        let (rows, version) = view.limits();
        let compare = move || limits::level(&held, rows.iter());
        let Ok(mut level) = tokio::task::spawn_blocking(compare).await else {
            return;
        };

        if !level.to_store.is_empty() {
            // The rows can be seconds old: a report waits for every member of
            // the catalog, and one may be slow. A tenant removed since then
            // would get its grant back. So what has changed since is left to
            // the next report.
            let read = self.ask_catalog(ClusterReq::Rows { since: version });
            let Ok(ClusterOut::Rows(news)) = read.await else {
                tracing::warn!(target: "rsm", "limits: the cluster's catalog did not answer; it is compared with this sub-cluster again at the next report");
                return;
            };
            // A catalog that came back from a backup, and is not at the copy's
            // version yet, does not say what changed since. The next reports
            // make the copy anew ([`GroupRouter::report_once`]).
            if news.version < version {
                return;
            }
            let changed: BTreeSet<String> = news.rows.into_iter().map(|row| row.key).collect();
            level
                .to_store
                .retain(|limit| !changed.contains(&limit.key().catalog_key()));
        }
        let until = Deadline::after(TOLD_WITHIN);
        if !level.to_store.is_empty() {
            let count = level.to_store.len();
            let ctx = ReqCtx::new(cat::TENANT, until);
            match group.put_limits(ctx, level.to_store).await {
                Ok(()) => {
                    tracing::info!(target: "rsm", count, "limits: grants and switches taken from the cluster's catalog")
                }
                Err(e) => {
                    tracing::warn!(target: "rsm", count, error = %e, "limits: this sub-cluster did not take what the cluster's catalog has; again at the next report")
                }
            }
        }
        let mut written = Vec::new();
        for some in level.to_catalog.chunks(AT_ONCE) {
            let puts = some.iter().map(|(limit, version)| {
                let w = CatalogWrite {
                    key: limit.key().catalog_key(),
                    value: limit.row(),
                    if_version: Some(*version),
                };
                put_in_catalog(view, w, until)
            });
            let mut failed = None;
            for ((limit, _), put) in some.iter().zip(join_all(puts).await) {
                match put {
                    Ok(Some(version)) => {
                        written.push((limit.key().catalog_key(), limit.row(), version))
                    }
                    // Another node wrote it first: the next report brings it.
                    Ok(None) => {}
                    Err(e) => failed = Some(e),
                }
            }
            if let Some(e) = failed {
                tracing::warn!(target: "rsm", error = %e, "limits: the cluster's catalog did not take all that this sub-cluster has; again at the next report");
                break;
            }
        }
        if !written.is_empty() {
            tracing::info!(target: "rsm", count = written.len(), "limits: grants and switches of this sub-cluster noted in the cluster's catalog");
            view.note_limits(written);
        }
    }

    /// `ctl`, what this node's group says of ephemeral queues, with what the
    /// catalog has later. The group has it too within a report, unless its
    /// leader still runs an older release.
    pub(super) fn with_later_limits(&self, mut ctl: EphControl) -> EphControl {
        let Some(view) = &self.cluster else {
            return ctl;
        };
        let mut held: Vec<Limit> = std::mem::take(&mut ctl.grants)
            .into_iter()
            .map(|(tenant, grant)| Limit::Grant {
                kind: QuotaKind::Ephemeral,
                tenant,
                grant,
            })
            .collect();
        held.push(Limit::Switch {
            switch: Switches::KEY_EPHEMERAL,
            enabled: ctl.enabled,
            at_us: ctl.enabled_at_us,
        });
        let (rows, _) = view.limits();
        let switch = cat::flag_key(Switches::KEY_EPHEMERAL);
        let prefix = cat::quota_key(limits::kind_name(QuotaKind::Ephemeral), "");
        let grants = rows
            .range(prefix.clone()..)
            .take_while(|(key, _)| key.starts_with(&prefix));
        let of_ephemeral = rows.get_key_value(&switch).into_iter().chain(grants);
        let later = limits::level(&held, of_ephemeral).to_store;
        let mut grants = BTreeMap::new();
        for limit in held.into_iter().chain(later) {
            match limit {
                Limit::Grant { tenant, grant, .. } => {
                    grants.insert(tenant, grant);
                }
                Limit::Switch { enabled, at_us, .. } => {
                    ctl.enabled = enabled;
                    ctl.enabled_at_us = at_us;
                }
            }
        }
        ctl.grants = grants.into_iter().collect();
        ctl
    }

    /// Group `g`, for a person.
    fn name_of(&self, g: usize) -> String {
        match self.cluster {
            Some(_) => format!("sub-cluster {g}"),
            None => format!("raft group {g}"),
        }
    }

    fn with_reasons(&self, missing: &[(usize, String)]) -> String {
        let each = missing
            .iter()
            .map(|(g, why)| format!("{} ({why})", self.name_of(*g)));
        each.collect::<Vec<_>>().join(", ")
    }
}

/// One conditional write of a catalog row: its version, or `None` when the row
/// is not at the version `w` names. The members are asked in turn, each for
/// [`MEMBER_TRY`]. Two of them do not write it twice: the second write finds
/// another version.
async fn put_in_catalog(
    view: &ClusterView,
    w: CatalogWrite,
    until: Deadline,
) -> Result<Option<u64>, RsmError> {
    let mut last = RsmError::Timeout;
    for i in view.order() {
        let wait = until.remaining().min(MEMBER_TRY);
        if wait.is_zero() {
            break;
        }
        let ctx = ReqCtx::new(cat::TENANT, Deadline::after(wait));
        let call = view.ask(i, ctx, ClusterReq::Write(w.clone()));
        match tokio::time::timeout(wait, call).await {
            Ok(Ok(ClusterOut::Written(version))) => return Ok(version),
            Ok(Ok(other)) => return Err(RsmError::Internal(format!("catalog write: {other:?}"))),
            Ok(Err(e)) => last = e,
            Err(_) => last = RsmError::Timeout,
        }
    }
    Err(last)
}

/// Whether the same call may be taken a moment later. One that was taken after
/// all, its answer lost, does no harm the second time: a change carries its
/// time, a catalog write the version it replaces, and a removal finds nothing.
fn not_now(e: &RsmError) -> bool {
    matches!(
        e,
        RsmError::Retry { .. }
            | RsmError::NoLeader
            | RsmError::Timeout
            | RsmError::InDoubt
            | RsmError::Overloaded { .. }
    )
}

/// Why a group or the catalog did not do its part, for a person.
fn why(e: &RsmError) -> String {
    match e {
        RsmError::Retry { .. } | RsmError::NoLeader | RsmError::Timeout | RsmError::InDoubt => {
            "it did not take it in time: it may have no leader now, or be moving a namespace"
                .to_string()
        }
        e => match wrong_of_rsm(e) {
            Some(w) => format!(
                "it holds a copy of namespace {:?} for a move from or to sub-cluster {}; the copy \
                 goes by itself, {} s after the move at the latest",
                w.namespace.unwrap_or_default(),
                w.group,
                crate::rsm::moving::keep_seconds()
            ),
            None => e.to_string(),
        },
    }
}

/// What a group's refusal says, for a person.
fn said(out: &ApiOut) -> String {
    let body: Value = serde_json::from_str(&out.body).unwrap_or_default();
    match body["error"].as_str() {
        Some(error) => error.to_string(),
        None => format!("it answered {}", out.status),
    }
}
