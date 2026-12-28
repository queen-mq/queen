//! Whether this group serves what a call names.
//!
//! A namespace moves between raft groups (`crate::rsm::moving`). The group it
//! left keeps its rows a while, so that an undo can bring them back, then
//! deletes them, and at last knows nothing of it. A node sends a call by its
//! copy of the tenant's catalog, which may be from before the move
//! (`facade/groups/nsroute.rs`): what keeps an answer true is that a group
//! serves what is here and refuses the rest, naming where to go
//! ([`crate::namespaces::WRONG_GROUP`]). The router sends the call there.
//!
//! A queue this group does not have is the hard case: outside the tenant's
//! home nothing here tells a queue that is nowhere from one that moved away
//! and whose copy is gone. The catalog does, so such a call is answered (as a
//! queue that does not exist) only when its router has just read the catalog
//! and it still names this group ([`ReqCtx::placed_here`]), and once this node
//! has applied what was committed until then: a member that is behind does not
//! have a queue that has just arrived.
//!
//! What is judged here: every read that names a queue, one of its partitions
//! or a namespace, and the admin routes that write what they first read
//! (purge, replay, seek). A push, an ack, a transaction, a KV call and a
//! timer's change are judged where they are planned (`planner/moving.rs`,
//! `guard_owner`; `planner/catalog.rs`), a pop by the consumption engine
//! (`Engine::owner_guard`). A list joined from every group refuses nothing:
//! each group leaves out what sleeps in it ([`crate::rsm::moving::Asleep`]), and
//! says what it has ([`crate::rsm::lives`]).
//!
//! Until 2026-12-22 only the Kafka facade's fetch asked. Every other read
//! through a node with an old catalog was answered from the kept copy, whole,
//! half deleted or gone (Jepsen mv-txnmix-kill: the final reads through one
//! node found two partitions empty, 3,060 messages that were all in place).

use std::collections::HashSet;

use super::phase2::read_error;
use super::{ApiReq, RaftFacade, ReqCtx, RsmError};
use crate::namespaces::{WrongGroup, WRONG_GROUP};
use crate::rsm::effect::{Pid, StreamsQueryRow};
use crate::rsm::facade::PartitionAt;
use crate::rsm::owner::{namespace_of_config, NsKey};
use crate::rsm::planner::catalog::{
    absent_queue_committed, namespace_read_at, rows_served_at, AbsentQueue,
};
use crate::rsm::planner::Refusal;
use crate::rsm::store::heed_store::HeedRead;
use crate::rsm::store::{Store, StoreError, TypedReads};

/// Why this group does not serve a read now.
enum Unserved {
    /// Another group serves it.
    At(WrongGroup),
    /// Another sub-cluster may have taken it back while this node was down,
    /// and the cluster's catalog has not said yet
    /// ([`crate::rsm::moving::OwnerStates::set_unconfirmed`]).
    Waits,
}

/// Whether a refusal of a named queue only says that its group cannot tell
/// where the queue is, and that the tenant's catalog can.
pub(super) fn asks_the_home(r: &Refusal) -> bool {
    r.code == WRONG_GROUP
        && WrongGroup::parse(&r.message).is_some_and(|w| !w.placed && w.queue.is_some())
}

impl RaftFacade {
    /// `Ok` when this group serves every one of `queues`; else the refusal
    /// that says where the first other one is.
    pub(super) async fn serves<'q>(
        &self,
        ctx: &ReqCtx,
        queues: impl IntoIterator<Item = &'q str> + Send,
    ) -> Result<(), RsmError> {
        self.up_to_date(ctx).await?;
        self.serves_now(ctx, queues)
    }

    /// Everything committed so far is applied here, when a queue that is not
    /// here then exists nowhere ([`ReqCtx::placed_here`]).
    async fn up_to_date(&self, ctx: &ReqCtx) -> Result<(), RsmError> {
        match ctx.placed_here {
            true => self.linearizable(ctx).await,
            false => Ok(()),
        }
    }

    /// [`RaftFacade::serves`] by the rows applied here now: after the call's
    /// own barrier, and before a wait's next read.
    pub(super) fn serves_now<'q>(
        &self,
        ctx: &ReqCtx,
        queues: impl IntoIterator<Item = &'q str>,
    ) -> Result<(), RsmError> {
        self.unless_elsewhere(|r| {
            let mut judged = HashSet::new();
            for queue in queues {
                if judged.insert(queue) {
                    if let Some(w) = self.queue_elsewhere(r, ctx, queue)? {
                        return Ok(Some(w));
                    }
                }
            }
            Ok(None)
        })
    }

    /// [`RaftFacade::serves`] for the queue a route names in its path or its
    /// query. One in the body is judged by the route's handler, which reads
    /// the body.
    pub(super) async fn serves_route(&self, ctx: &ReqCtx, req: &ApiReq) -> Result<(), RsmError> {
        match crate::rsm::facade::groups::nsroute::queue_of_route(req) {
            Some(queue) => self.serves(ctx, [queue.as_str()]).await,
            None => Ok(()),
        }
    }

    /// [`RaftFacade::serves_now`] for namespace `ns`.
    pub(super) fn serves_namespace(&self, ctx: &ReqCtx, ns: &str) -> Result<(), RsmError> {
        let k = NsKey::new(&ctx.tenant, ns);
        self.unless_elsewhere(|r| {
            if self.engine.owners().unconfirmed(&k) {
                return Ok(Some(Unserved::Waits));
            }
            let at = namespace_read_at(r, &self.place, &ctx.tenant, ns)?;
            let at = at.filter(|w| w.placed || !ctx.placed_here);
            Ok(at.map(Unserved::At))
        })
    }

    /// The partition `id` names, when its queue is served here. `None` for
    /// one this group does not have: no catalog says where a partition is, so
    /// the router asks the other groups.
    pub(super) async fn partition_served(
        &self,
        ctx: &ReqCtx,
        id: &str,
    ) -> Result<Option<Pid>, RsmError> {
        self.up_to_date(ctx).await?;
        let pid = self.resolve_pid(ctx, Some(id)).await?;
        if let Some(pid) = pid {
            self.unless_elsewhere(|r| match r.partition(pid)? {
                Some(p) => self.queue_elsewhere(r, ctx, &p.queue),
                None => Ok(None),
            })?;
        }
        Ok(pid)
    }

    /// Which of the partitions `pids` this group has, one answer for each,
    /// once everything committed so far is applied here. An error when this
    /// node cannot tell: it is behind, or its group waits for the cluster's
    /// catalog.
    pub(super) async fn partitions_here(
        &self,
        ctx: &ReqCtx,
        pids: &[u64],
    ) -> Result<Vec<PartitionAt>, RsmError> {
        self.linearizable(ctx).await?;
        if self.engine.owners().held() {
            return Err(RsmError::Retry { leader_hint: None });
        }
        let said = self.store.read(|r| {
            let mut said = Vec::with_capacity(pids.len());
            for pid in pids {
                let row = r.partition(*pid)?.filter(|p| p.tenant == ctx.tenant);
                said.push(match row {
                    None => PartitionAt::Unknown,
                    Some(p) => match self.queue_elsewhere(r, ctx, &p.queue)? {
                        None => PartitionAt::Here,
                        Some(Unserved::At(w)) if w.placed => PartitionAt::Elsewhere(w.group as u32),
                        Some(Unserved::At(_)) => PartitionAt::Unknown,
                        Some(Unserved::Waits) => return Ok(None),
                    },
                });
            }
            Ok(Some(said))
        });
        said.map_err(read_error)?
            .ok_or(RsmError::Retry { leader_hint: None })
    }

    /// The stream query `id` names, when its source queue is served here: a
    /// stream lives where its source does. `None` for one this group does not
    /// have: no catalog says where a stream is, so the router asks the other
    /// groups (`facade/groups/streams.rs`).
    pub(super) async fn stream_served(
        &self,
        ctx: &ReqCtx,
        id: [u8; 16],
    ) -> Result<Option<StreamsQueryRow>, RsmError> {
        self.up_to_date(ctx).await?;
        let read = || {
            let row = self.store.read(|r| r.streams_query(&ctx.tenant, &id));
            row.map_err(read_error)
        };
        let mut row = read()?;
        if row.is_none() {
            // Registered a moment ago, through a node ahead of this one.
            self.linearizable(ctx).await?;
            row = read()?;
        }
        if let Some(row) = &row {
            self.serves_now(ctx, [row.source_queue.as_str()])?;
        }
        Ok(row)
    }

    /// The refusal for the group `at` names, read off this group's rows.
    fn unless_elsewhere(
        &self,
        at: impl FnOnce(&HeedRead<'_>) -> Result<Option<Unserved>, StoreError>,
    ) -> Result<(), RsmError> {
        // The restore hold (rule 4): nothing is served until the catalog's
        // moves were checked.
        if self.engine.owners().held() {
            return Err(RsmError::Retry { leader_hint: None });
        }
        match self.store.read(at).map_err(read_error)? {
            None => Ok(()),
            Some(Unserved::Waits) => Err(RsmError::Retry { leader_hint: None }),
            Some(Unserved::At(w)) => Err(RsmError::Rejected {
                code: WRONG_GROUP.to_string(),
                message: w.message(),
            }),
        }
    }

    /// Where queue `queue` is served, when not here. A frozen namespace is
    /// read here: its rows are whole, and stay as they are until it moves.
    fn queue_elsewhere(
        &self,
        r: &HeedRead<'_>,
        ctx: &ReqCtx,
        queue: &str,
    ) -> Result<Option<Unserved>, StoreError> {
        let (place, tenant) = (&self.place, &ctx.tenant);
        let owners = self.engine.owners();
        let Some(cfg) = r.queue(tenant, queue)? else {
            // The tenant's home says where it is.
            if owners.unconfirmed(&NsKey::new(tenant, "")) {
                return Ok(Some(Unserved::Waits));
            }
            let at = match absent_queue_committed(r, place, tenant, queue)? {
                AbsentQueue::Elsewhere(w) => Some(w),
                AbsentQueue::Unknown(w) => (!ctx.placed_here).then_some(w),
                AbsentQueue::Nowhere | AbsentQueue::Deleted | AbsentQueue::Pausing => None,
            };
            return Ok(at.map(Unserved::At));
        };
        let k = NsKey::new(tenant, namespace_of_config(&cfg));
        if !owners.might(&k) && !owners.might(&NsKey::new(tenant, "")) {
            return Ok(None);
        }
        if owners.unconfirmed(&k) {
            return Ok(Some(Unserved::Waits));
        }
        let at = rows_served_at(r, place, tenant, &k.namespace, Some(queue))?;
        Ok(at.map(Unserved::At))
    }
}
