//! Names: the tenant's home gives them out and takes them back.
//!
//! A call that names only a queue goes by the list of names in the tenant's
//! home (`queen-catalog`). A row `q/<queue>`, for an ephemeral declaration
//! `eph/<queue>`, says which namespace the queue is in; a queue without one is
//! the home's own. So a queue that is made in another group has its row before
//! it is made, and until it is gone.
//!
//! What this node has of that list ([`Catalog`]) can be old by any age. It is
//! good enough to send a call by, for a group refuses what it does not have.
//! It does not tell whether a name is given. The home does: it is asked when a
//! queue is made, and when one is gone.
//!
//! A queue that is there has its name. Its group says that it is there, and
//! configures it again without the home. Apps configure their queues at every
//! start, and those of the other sub-clusters have to start while the home's is
//! down.
//!
//! Until 2026-12-23 this node's copy was asked. A queue was deleted through one
//! node and configured again through another, whose copy still had its row: it
//! was made without one. The next push that named only the queue went to the
//! home, which made a second queue of that name. The messages were in two
//! places, and a pop by that name found the home's alone. The other way round,
//! a delete took away what this node's copy had, and that could be another
//! namespace, or nothing: the row stayed, and calls went to a group that did
//! not have the queue.
//!
//! A configure and a delete of one queue can run at the same time, through two
//! nodes. Each looks again once it is done, so that a queue which is there has
//! its row. A row can be left without its queue (the home did not answer, or a
//! delete went on after its answer): the next delete of that name takes it
//! away. So does a configure that puts a queue of that name in another
//! namespace. A queue can be left without its row when the home goes down
//! before the configure has looked again: the next configure through a node
//! whose list is newer than that gives it one.

use super::*;
use crate::rsm::planner::catalog::CatalogOp;

/// What a name is given to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Named {
    Queue,
    /// A declared ephemeral queue.
    Ephemeral,
}

impl Named {
    /// The rows of this kind in this node's copy of the list: the namespace of
    /// each name.
    fn rows(self, cat: &Catalog) -> &HashMap<String, String> {
        match self {
            Named::Queue => &cat.queues,
            Named::Ephemeral => &cat.eph_queues,
        }
    }

    /// The home gives `queue` to `namespace`, which lives in another group.
    /// Nothing is written when it had given it already.
    fn give(self, queue: &str, namespace: &str) -> CatalogOp {
        let (queue, namespace) = (queue.to_string(), namespace.to_string());
        match self {
            Named::Queue => CatalogOp::AssignQueue { queue, namespace },
            Named::Ephemeral => CatalogOp::AssignEphQueue { queue, namespace },
        }
    }

    /// The home takes `queue` back from `namespace`. Nothing is written when
    /// it is not `namespace`'s.
    fn take_back(self, queue: &str, namespace: &str) -> CatalogOp {
        let (queue, namespace) = (queue.to_string(), namespace.to_string());
        match self {
            Named::Queue => CatalogOp::UnassignQueue { queue, namespace },
            Named::Ephemeral => CatalogOp::UnassignEphQueue { queue, namespace },
        }
    }
}

/// A queue, by what its group says of it.
#[derive(Deserialize)]
struct There {
    /// Another one once it was deleted and made again.
    #[serde(alias = "queueId")]
    id: String,
    namespace: String,
}

/// The queue that a group says `said` of.
fn there(said: Value) -> Result<There, RsmError> {
    serde_json::from_value(said).map_err(|e| {
        RsmError::Internal(format!(
            "cannot read what a sub-cluster says of a queue ({e}): check that all nodes run the \
             same release"
        ))
    })
}

/// `ctx` for a group that is to answer for itself: it catches up first, and
/// what it does not have then is not there ([`ReqCtx::placed_here`]).
fn in_place(ctx: ReqCtx) -> ReqCtx {
    ReqCtx {
        placed_here: true,
        ..ctx
    }
}

/// What a configure knows of the name it uses.
enum Name {
    /// Nothing. It stays so when the body names no namespace, or one that
    /// lives in the home: no name is given then.
    Open,
    /// The queue was there before this call, with this id: it has its name.
    Taken(String),
    /// The home gave it to the body's namespace for this call.
    Given,
}

/// `out`, the answer to a delete of `queue` in its group, when the home then
/// did not take the name back.
fn not_free(out: &ApiOut, queue: &str, e: &RsmError) -> ApiOut {
    let said: Option<Value> = serde_json::from_str(&out.body).ok();
    let mut v = said
        .filter(Value::is_object)
        .unwrap_or_else(|| json!({"queue": queue}));
    v["code"] = json!(e.code());
    v["error"] = json!(format!(
        "queue {queue:?} is not there any more, but its name is not free yet: the tenant's home \
         sub-cluster did not take it off its list ({e}). Send this delete again: until the name \
         is free, a call that names only the queue goes where it was"
    ));
    joined(503, v)
}

impl GroupRouter {
    /// A change of the list of names, by the tenant's home wherever it is now:
    /// a group it has left says where it went.
    async fn at_home(&self, ctx: &ReqCtx, op: CatalogOp) -> Result<(), RsmError> {
        let mut way = self.way(ctx).await;
        loop {
            let home = self.group(self.default_group(&ctx.tenant));
            let Err(e) = home.catalog_change(next_ctx(ctx), op.clone()).await else {
                return Ok(());
            };
            let Some(w) = wrong_of_rsm(&e) else {
                return Err(e);
            };
            if way.learn(&[w]).await? {
                way.look_up().await;
            }
        }
    }

    /// A configure of `queue`, whose body names namespace `label`, or none:
    /// sent where the queue is, else where the namespace it names lives. The
    /// home gives the name of a queue that is made. It is not asked for one
    /// that this node's list names, and that its group says is there.
    pub(super) async fn configure_named(
        &self,
        ctx: ReqCtx,
        req: ApiReq,
        kind: Named,
        queue: &str,
        label: Option<&str>,
    ) -> Result<ApiOut, RsmError> {
        let tenant = ctx.tenant.as_str();
        let mut name = Name::Open;
        // The namespace in whose group the queue was looked for.
        let mut asked: Option<String> = None;
        let mut looked = false;
        let mut way = self.way(&ctx).await;
        loop {
            // This node's list names the queue: its group says whether it is
            // there. The row can be an old one, or left by a queue that is
            // gone.
            let row = kind.rows(&way.cat).get(queue).cloned();
            let ask = matches!(name, Name::Open) && asked != row;
            if let Some(ns) = row.filter(|_| ask) {
                let found = match kind {
                    Named::Queue => {
                        let ctx = in_place(ctx.clone());
                        self.queue_at(&ctx, queue, &ns).await?
                    }
                    // The declaration is its own question: where the queue is
                    // not declared, it makes none.
                    Named::Ephemeral => {
                        let out = self.declare_again(&ctx, &req, &ns).await?;
                        if out.status != 404 {
                            return Ok(out);
                        }
                        None
                    }
                };
                match found {
                    Some(q) if label.is_none_or(|l| l == q.namespace) => name = Name::Taken(q.id),
                    None if kind == Named::Queue && label != Some(ns.as_str()) => {
                        if let Err(e) = self.free_name(&ctx, queue).await {
                            return Ok(catalog_refused(&e));
                        }
                        way.look_up().await;
                    }
                    _ => {}
                }
                asked = Some(ns);
            }
            if let Some(ns) = label.filter(|_| matches!(name, Name::Open)) {
                let g = self.group_of_ns(&way.cat, tenant, ns);
                if g != self.default_group(tenant) {
                    match self.at_home(&ctx, kind.give(queue, ns)).await {
                        Ok(()) => name = Name::Given,
                        // By this node's copy of the list the namespace lives
                        // elsewhere, and the name is free. The home says no to
                        // one of the two: once more, by what it has now.
                        Err(RsmError::Rejected { .. }) if !looked => {
                            looked = true;
                            if !way.look_up().await {
                                return Err(lost_its_way());
                            }
                            continue;
                        }
                        Err(e) => return Ok(catalog_refused(&e)),
                    }
                    // The calls after this one that come through this node go
                    // by its copy.
                    if kind.rows(&way.cat).get(queue).map(String::as_str) != Some(ns) {
                        match kind {
                            Named::Queue => {
                                let at = WrongGroup {
                                    group: g,
                                    namespace: Some(ns.to_string()),
                                    queue: Some(queue.to_string()),
                                    placed: true,
                                    version: way.cat.versions.get(ns).copied(),
                                };
                                way.cat = self.catalogs.learn(tenant, &at);
                            }
                            Named::Ephemeral => {
                                way.look_up().await;
                            }
                        }
                    }
                }
            }
            let to = |cat: &Catalog| {
                let row = kind.rows(cat).get(queue).map(String::as_str);
                let ns = match &name {
                    Name::Open => row.or(label),
                    Name::Taken(_) | Name::Given => label.or(row),
                };
                self.group_of_ns(cat, tenant, ns.unwrap_or(namespaces::DEFAULT))
            };
            let g = to(&way.cat);
            let out = self.group(g).api(ctx.clone(), req.clone()).await;
            let Some(mut w) = out.as_ref().err().and_then(wrong_of_rsm) else {
                // A delete that ran beside this call can have taken the name
                // back since the home gave it. Or it deleted the queue since
                // its group was asked, and this call made another one.
                let made = match (&name, out.as_ref().ok().filter(|o| is_ok(o.status))) {
                    (Name::Given, Some(_)) => label.map(str::to_string),
                    (Name::Taken(id), Some(o)) => {
                        let q = there(serde_json::from_str(&o.body).unwrap_or_default())?;
                        (q.id != *id).then_some(q.namespace)
                    }
                    _ => None,
                };
                // One that was made in the home needs no row there.
                if let Some(ns) = made.filter(|_| g != self.default_group(tenant)) {
                    match self.at_home(&ctx, kind.give(queue, &ns)).await {
                        Ok(()) => {}
                        // The namespace came to the home meanwhile.
                        Err(RsmError::Rejected { code, .. }) if code == "bad_request" => {}
                        Err(e) => return Ok(catalog_refused(&e)),
                    }
                }
                self.note(g);
                return out;
            };
            if kind == Named::Ephemeral {
                // A refusal's queue is learned as a durable one.
                w.queue = None;
            }
            if way.learn(&[w]).await? || to(&way.cat) == g {
                way.look_up().await;
            }
        }
    }

    /// `req`, a declaration, for an ephemeral queue that is declared where
    /// namespace `ns` lives. A group without it answers 404, and makes none
    /// ([`ReqCtx::placed_here`]).
    async fn declare_again(
        &self,
        ctx: &ReqCtx,
        req: &ApiReq,
        ns: &str,
    ) -> Result<ApiOut, RsmError> {
        self.routed(
            ctx,
            |r, cat| Ok(r.group_of_ns(cat, &ctx.tenant, ns)),
            |g, ctx| {
                let req = req.clone();
                async move { g.api(in_place(ctx), req).await }
            },
        )
        .await
    }

    /// `out`, the answer to a delete of queue `queue` in a group that is not
    /// the home: its name is free again before the caller has it.
    pub(super) async fn queue_deleted(&self, ctx: &ReqCtx, queue: &str, out: ApiOut) -> ApiOut {
        match self.free_name(ctx, queue).await {
            Ok(()) => out,
            Err(e) => not_free(&out, queue, &e),
        }
    }

    /// Take the row of queue `queue` away, unless the queue is where that row
    /// says.
    async fn free_name(&self, ctx: &ReqCtx, queue: &str) -> Result<(), RsmError> {
        let cat = self.catalog_now(ctx).await?;
        let Some(ns) = cat.queues.get(queue) else {
            return Ok(());
        };
        // Made again since it was deleted.
        if self.queue_at(ctx, queue, ns).await?.is_some() {
            return Ok(());
        }
        self.at_home(ctx, Named::Queue.take_back(queue, ns)).await?;
        self.catalogs.forget(&ctx.tenant);
        // A configure can have asked for the row before it went, and made the
        // queue after it was looked for: it gets its row back.
        if self.queue_at(ctx, queue, ns).await?.is_some() {
            self.at_home(ctx, Named::Queue.give(queue, ns)).await?;
        }
        Ok(())
    }

    /// What the group where namespace `ns` lives says of queue `queue`. `None`:
    /// it is not there. Until 2026-12-22 it was asked once where the cached
    /// catalog said: after a move, once the copy the move left was deleted, a
    /// configure through a node with the old catalog took the row of a queue
    /// full of messages for a leftover, removed it, and made a second, empty
    /// queue of that name in the default group.
    async fn queue_at(
        &self,
        ctx: &ReqCtx,
        queue: &str,
        ns: &str,
    ) -> Result<Option<There>, RsmError> {
        let req = ApiReq {
            method: "GET".into(),
            path: format!("/api/v1/status/queues/{}", percent_encode(queue)),
            // Not its partitions: there can be a hundred thousand.
            query: Some("includePartitions=false".into()),
            body: Vec::new(),
        };
        let out = self
            .routed(
                &next_ctx(ctx),
                |r, cat| Ok(r.group_of_ns(cat, &ctx.tenant, ns)),
                |g, ctx| {
                    let req = req.clone();
                    async move { g.api(ctx, req).await }
                },
            )
            .await?;
        if out.status == 404 {
            return Ok(None);
        }
        let mut said: Value = serde_json::from_str(&out.body).unwrap_or_default();
        let said = said.get_mut("queue").map(Value::take);
        there(said.unwrap_or_default()).map(Some)
    }

    /// `DELETE /api/v1/ephemeral/queue/:queue`: the declaration goes in the
    /// group that has it, then its row in the home. A group without it answers
    /// that there is none, wherever it is: so the home is asked first where it
    /// is, and nothing is deleted when it does not say.
    ///
    /// Until 2026-12-23 this node's copy of the list said where. Through a node
    /// that did not have the row yet, a queue declared a moment ago was
    /// answered as never declared, and stayed.
    ///
    /// A configure that runs at the same time can leave a declaration without a
    /// row: the next one through a node whose list is newer than that gives it
    /// one.
    pub(super) async fn ns_ephemeral_delete(
        &self,
        ctx: ReqCtx,
        req: ApiReq,
        queue: &str,
    ) -> Result<ApiOut, RsmError> {
        let cat = self.catalog_now(&ctx).await?;
        let out = self
            .routed(
                &ctx,
                |r, cat| Ok(r.group_of_eph_queue(cat, &ctx.tenant, queue)),
                |g, ctx| {
                    let req = req.clone();
                    async move { g.api(ctx, req).await }
                },
            )
            .await?;
        if let Some(ns) = cat.eph_queues.get(queue).filter(|_| is_ok(out.status)) {
            let op = Named::Ephemeral.take_back(queue, ns);
            if let Err(e) = self.at_home(&ctx, op).await {
                return Ok(not_free(&out, queue, &e));
            }
            self.catalogs.forget(&ctx.tenant);
        }
        Ok(out)
    }
}
