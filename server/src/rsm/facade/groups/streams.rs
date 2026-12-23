//! Streams over several raft groups (`/streams/v1/*`).
//!
//! A stream and its state live where its source queue does, and move with it
//! (`crate::rsm::owner`). A cycle acks the source, pushes to the sink and
//! writes the state as one entry of one log, so the sink lives there too: a
//! registration that names queues of two groups is refused, and so is a move
//! that would part them (`crate::rsm::moving::Survey::outside_routes`).
//!
//! Every call but the registration names the stream by its query id, which no
//! catalog knows: each group is asked until one has it, and that one is asked
//! first the next time ([`Queries`]). A group the stream left says where it
//! went, as for any other call (`real/here.rs`).
//!
//! Until 2026-12-23 all of them went to the tenant's home. A stream whose
//! queue lived in another group was registered, and then each of its cycles
//! was answered `404`; one that moved away was read from the copy left behind.

use std::collections::HashMap;

use serde::Deserialize;
use serde_json::Value;

use super::nsroute::Catalog;
use super::GroupRouter;
use crate::frames::uuid_string_to_bytes;
use crate::namespaces::{self, CROSS_NAMESPACE};
use crate::rsm::facade::{ApiOut, ApiReq, ReqCtx, RsmError};

/// The group that answered for each stream query last.
#[derive(Default)]
pub(super) struct Queries(arc_swap::ArcSwap<HashMap<[u8; 16], usize>>);

/// The most queries [`Queries`] holds; one more, and it starts again.
const QUERIES_HELD: usize = 4096;

impl Queries {
    fn get(&self, id: &[u8; 16]) -> Option<usize> {
        self.0.load().get(id).copied()
    }

    /// `group` answered for query `id`. A new map only when that is news: a
    /// query's first call on this node, and its first after a move.
    fn learn(&self, id: [u8; 16], group: usize) {
        if self.get(&id) == Some(group) {
            return;
        }
        self.0.rcu(|held| {
            let mut next = match held.len() < QUERIES_HELD {
                true => HashMap::clone(held),
                false => HashMap::new(),
            };
            next.insert(id, group);
            next
        });
    }
}

/// Whether only the node that leads its group can serve `req`: a claim leases
/// partitions, and every lease lives in the leader's engine. One group alone
/// is sent there by the HTTP layer (`handlers::raft`), which cannot tell which
/// of several groups a call is for.
fn needs_the_leader(req: &ApiReq) -> bool {
    req.path.trim_matches('/') == "streams/v1/claim"
}

/// The queues a registration names.
#[derive(Deserialize, Default)]
#[serde(default)]
struct Queues {
    source_queue: Value,
    sink_queue: Value,
}

/// What says where a stream is, in a call about it. The rest of a cycle, its
/// pushes and state, is skipped over.
#[derive(Deserialize, Default)]
#[serde(default)]
struct Named {
    query_id: Value,
    partition_id: Value,
    partition_ids: Value,
}

impl GroupRouter {
    pub(super) async fn streams_api(&self, ctx: ReqCtx, req: ApiReq) -> Result<ApiOut, RsmError> {
        let path = req.path.trim_matches('/');
        match (req.method.as_str(), path) {
            ("POST", "streams/v1/queries") => self.stream_register(ctx, req).await,
            ("GET", "streams/v1/queries") => self.api_everywhere(ctx, req, false).await,
            _ => self.stream_call(ctx, req).await,
        }
    }

    /// A registration, in the one group of its queues.
    async fn stream_register(&self, ctx: ReqCtx, req: ApiReq) -> Result<ApiOut, RsmError> {
        // A body this cannot read is the group's to refuse.
        let q: Queues = serde_json::from_slice(&req.body).unwrap_or_default();
        let named = |v: &Value| v.as_str().filter(|q| !q.is_empty()).map(str::to_string);
        let (source, sink) = (named(&q.source_queue), named(&q.sink_queue));
        let tenant = ctx.tenant.clone();
        self.routed(
            &ctx,
            |r: &GroupRouter, cat: &Catalog| {
                let at = |q: &String| r.group_of_queue(cat, &tenant, q);
                match (&source, &sink) {
                    (Some(from), Some(to)) if at(from) != at(to) => {
                        Err(parted((from, at(from)), (to, at(to))))
                    }
                    (Some(from), _) => Ok(at(from)),
                    (None, _) => Ok(r.default_group(&tenant)),
                }
            },
            |g, ctx| {
                let req = req.clone();
                async move { g.api(ctx, req).await }
            },
        )
        .await
    }

    /// A call about a registered stream, by its query id: the group that had
    /// it last, else the one that numbered the partition it names, then the
    /// others.
    async fn stream_call(&self, ctx: ReqCtx, req: ApiReq) -> Result<ApiOut, RsmError> {
        let named: Named = serde_json::from_slice(&req.body).unwrap_or_default();
        let id = named.query_id.as_str().and_then(uuid_string_to_bytes);
        let known = id.and_then(|id| self.queries.get(&id));
        let first = known.unwrap_or_else(|| {
            let pid = named.partition_id.as_str();
            let pid = pid.or_else(|| named.partition_ids.get(0).and_then(Value::as_str));
            self.group_of_pid_text(&ctx.tenant, pid.unwrap_or_default())
        });
        let (group, out) = self.where_found(ctx, req, first).await?;
        if let Some(id) = id.filter(|_| (200..300).contains(&out.status)) {
            self.queries.learn(id, group);
        }
        Ok(out)
    }

    /// `req` served in group `g`, on the node that leads it when only that one
    /// can.
    pub(super) async fn api_in(
        &self,
        g: usize,
        ctx: ReqCtx,
        req: ApiReq,
    ) -> Result<ApiOut, RsmError> {
        let group = self.group(g);
        let leader = needs_the_leader(&req).then(|| group.at_leader()).flatten();
        leader.unwrap_or(group).api(ctx, req).await
    }
}

/// The refusal of a stream whose source and sink live in two groups.
fn parted((source, from): (&str, usize), (sink, to): (&str, usize)) -> RsmError {
    RsmError::Rejected {
        code: CROSS_NAMESPACE.to_string(),
        message: format!(
            "a stream reads and writes in one sub-cluster: its source queue {source:?} lives in \
             {from}, its sink queue {sink:?} in {to} (a queue that does not exist yet is made in \
             the default namespace {:?}). Give both queues one namespace, or two that live in the \
             same sub-cluster",
            namespaces::DEFAULT
        ),
    }
}
