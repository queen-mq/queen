//! The calls that change a grant or a switch, as one group takes them, and what
//! its store holds of them (`rsm/limits.rs`). The router tells the other groups
//! and the catalog (`facade/groups/limits.rs`).

use std::time::Duration;

use serde_json::json;

use super::{next_command, query_value, read_error, ApiOut, ApiReq, RaftFacade, ReqCtx, RsmError};
use crate::rsm::facade::Deadline;
use crate::rsm::limits::{self, Limit};
use crate::rsm::store::{Result as StoreResult, Store};

/// How long the group has to say that this node has what it committed, before
/// a report compares its limits with the catalog's.
const READ_WITHIN: Duration = Duration::from_secs(4);

impl RaftFacade {
    /// A change of a grant or of switches. With [`limits::AT`] in its query it
    /// was made then, in another group: this one writes it where it is later
    /// than what is in place, and answers `superseded` where a later change to
    /// another value stays.
    pub(super) async fn api_limits_set(
        &self,
        ctx: ReqCtx,
        req: &ApiReq,
    ) -> Result<ApiOut, RsmError> {
        let at = query_value(req.query.as_deref(), limits::AT);
        let (asked, made_at) = match (
            limits::asked(&req.path, &ctx.tenant, &req.body),
            limits::made_at(at.as_deref()),
        ) {
            (Ok(asked), Ok(made_at)) => (asked, made_at),
            (Err(refused), _) | (_, Err(refused)) => return refused,
        };
        let granted = match &asked[..] {
            [Limit::Grant {
                kind,
                tenant,
                grant,
            }] => Some(limits::grant_answer(*kind, tenant, grant)),
            _ => None,
        };
        // What is in place, also when another node wrote it a moment ago.
        self.linearizable(&ctx).await?;
        let keys: Vec<_> = asked.iter().map(Limit::key).collect();
        let store = self.store.clone();
        let held: Vec<Option<Limit>> = tokio::task::spawn_blocking(move || {
            store.read(|r| {
                keys.iter()
                    .map(|key| limits::held(r, key))
                    .collect::<StoreResult<_>>()
            })
        })
        .await
        .map_err(|e| RsmError::Internal(format!("limits read: {e}")))?
        .map_err(read_error)?;
        let step = limits::step(asked, &held, made_at, super::super::wall_micros());
        if !step.write.is_empty() {
            let effects = step.write.iter().map(Limit::effect).collect();
            // A command of its own: a call that comes a second time writes
            // again, and is answered with the time it wrote.
            self.submit_effects(&next_command(&ctx), effects).await?;
        }
        let mut answer = match granted {
            Some(answer) => answer,
            None if req.path == limits::EPHEMERAL_ROUTE => {
                let mut answer = self.switches_json("ephemeral_enabled").await?;
                answer["mirrored"] = json!(true);
                answer
            }
            None => self.switches_json("kv_timers_enabled").await?,
        };
        answer[limits::AT] = json!(step.at_us);
        if step.superseded {
            answer["superseded"] = json!(true);
        }
        Ok(ApiOut::json(200, answer.to_string()))
    }

    /// Every grant and switch this group holds, with every change it has taken
    /// until now: a node that has just begun to lead can still be applying one,
    /// or the removal of a tenant.
    pub(in crate::rsm::facade::real) async fn limits_held(&self) -> Result<Vec<Limit>, RsmError> {
        let until = Deadline::after(READ_WITHIN);
        self.linearizable(&ReqCtx::new(crate::rsm::catalog::TENANT, until))
            .await?;
        let store = self.store.clone();
        tokio::task::spawn_blocking(move || store.read(|r| limits::held_in(r)))
            .await
            .map_err(|e| RsmError::Internal(format!("limits read: {e}")))?
            .map_err(read_error)
    }

    /// Write `limits` into this group, each where it is later than what is in
    /// place (`planner/limits.rs`).
    pub(in crate::rsm::facade::real) async fn limits_put(
        &self,
        ctx: &ReqCtx,
        limits: &[Limit],
    ) -> Result<(), RsmError> {
        let effects = limits.iter().map(Limit::effect).collect();
        self.submit_effects_chunked(ctx, effects).await
    }
}
