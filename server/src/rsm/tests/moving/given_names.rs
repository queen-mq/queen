//! Names given out and taken back through several routers, whose lists of names
//! can be old (`facade/groups/nsroute/names.rs`).
//!
//! Group 0 is the tenant's home. Namespace `billing` lives in group 1, and
//! `shop` in group 2. Each router stands for a node: it reads the home's list
//! at its first call, and goes by that copy for the next ten seconds.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::AtomicBool;

use super::super::retry::api_until_answered;
use super::restored_queues::{
    configure, declare, delete, done, has_queue, listed, place, popped, pushed,
};
use super::*;
use crate::namespaces::CATALOG_KV_NS;
use crate::rsm::effect::{Effect, QueueConfig, TimerRow};
use crate::rsm::facade::groups::GroupRouter;
use crate::rsm::facade::{
    AckOut, ApiOut, DepthOut, DepthReq, DlqHeadOut, DlqHeadReq, KvFailure, KvListReq, PendingReq,
    PopDiscoverReq, PopOut, PopPinnedReq, PushOut, RaftHealth, RenewOut, RenewReq, TimersReq,
    TxnOut, TxnReq,
};
use crate::rsm::planner::catalog::CatalogOp;
use crate::rsm::store::TypedReads;

/// The home's list, when no name is given out.
const NONE: [&str; 0] = [];

/// The groups that have a queue which is nowhere.
const NOWHERE: [usize; 0] = [];

/// Three groups, `billing` placed in group 1 and `shop` in group 2.
async fn both_placed(dir: &Path) -> Vec<Arc<RaftFacade>> {
    let gs = open_groups(dir, 50).await;
    let r = router_of(&gs);
    place(&r, "billing", 1).await;
    place(&r, "shop", 2).await;
    drop(r);
    gs
}

/// Router `r` reads the home's list as it is now.
pub(super) async fn reads_the_list(r: &GroupRouter) {
    done(r, "GET", "/api/v1/namespaces", Value::Null).await;
}

/// The groups that have a queue named `queue`.
fn groups_with(gs: &[Arc<RaftFacade>], queue: &str) -> Vec<usize> {
    (0..gs.len())
        .filter(|g| has_queue(&gs[*g], queue))
        .collect()
}

/// The groups that have a declaration of ephemeral queue `queue`.
fn declared_in(gs: &[Arc<RaftFacade>], queue: &str) -> Vec<usize> {
    let has = |g: &RaftFacade| {
        let row = g.with_store_for_test(|r| r.eph_config(TENANT, queue));
        row.is_some()
    };
    (0..gs.len()).filter(|g| has(&gs[*g])).collect()
}

/// Take back the declaration of ephemeral queue `queue` through `r`.
async fn undeclare(r: &dyn Rsm, queue: &str) {
    let path = format!("/api/v1/ephemeral/queue/{queue}");
    done(r, "DELETE", &path, Value::Null).await;
}

/// The call that deletes queue `queue`.
fn delete_of(queue: &str) -> ApiReq {
    ApiReq {
        method: "DELETE".into(),
        path: format!("/api/v1/resources/queues/{queue}"),
        query: None,
        body: Vec::new(),
    }
}

/// The routes that configure a queue and declare an ephemeral one.
const CONFIGURE: &str = "/api/v1/configure";
const DECLARE: &str = "/api/v1/ephemeral/configure";

/// The call that sends `body` to `path`.
fn post(path: &str, body: Value) -> ApiReq {
    ApiReq {
        method: "POST".into(),
        path: path.into(),
        query: None,
        body: body.to_string().into_bytes(),
    }
}

/// The settings of queue `queue` in group `g`.
fn settings(g: &RaftFacade, queue: &str) -> Option<QueueConfig> {
    g.with_store_for_test(|r| r.queue(TENANT, queue))
}

/// The options of ephemeral queue `queue` as group `g` has them.
fn eph_options(g: &RaftFacade, queue: &str) -> Value {
    let row = g.with_store_for_test(|r| r.eph_config(TENANT, queue));
    let row = row.expect("a declaration");
    parse(&String::from_utf8_lossy(&row.options))
}

// ---------------------------------------------------------------------------
// Lists from before
// ---------------------------------------------------------------------------

/// A queue is deleted through one node and configured again through another,
/// whose list still names it. Until 2026-12-23 that node took the name for
/// given, and made the queue without a row in the home. The next push by its
/// name made a second queue in the home, and a pop by that name did not find
/// the messages of the first.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_queue_configured_again_through_an_old_list_has_its_row() {
    let dir = scratch("names-again");
    let gs = both_placed(&dir).await;
    let (a, b) = (router_of(&gs), router_of(&gs));
    configure(&a, "jobs", "billing").await;
    reads_the_list(&b).await;
    delete(&a, "jobs").await;
    assert_eq!(listed(&gs[0]), NONE);

    configure(&b, "jobs", "billing").await;
    assert_eq!(listed(&gs[0]), ["q/jobs in billing"]);
    let c = router_of(&gs);
    assert_eq!(pushed(&c, "jobs", 1).await, "queued");
    assert_eq!(groups_with(&gs, "jobs"), [1], "there is no second one");
    assert_eq!(popped(&c, "jobs").await, ["t-jobs-p0-1"]);

    // The queue is there, and has its name: a configure writes nothing in the
    // home.
    let row = || gs[0].with_store_for_test(|r| r.kv(TENANT, CATALOG_KV_NS, "q/jobs"));
    let before = row();
    configure(&b, "jobs", "billing").await;
    assert_eq!(row(), before);
    drop((a, b, c));
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// The node's list is from before the namespace was placed. The home refuses
/// the configure, and says where the namespace lives. Until 2026-12-23 the node
/// took that answer for the queue's row as well, and made the queue without
/// one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_queue_configured_through_a_list_older_than_its_namespace_has_its_row() {
    let dir = scratch("names-new-namespace");
    let gs = open_groups(&dir, 50).await;
    let (a, b) = (router_of(&gs), router_of(&gs));
    reads_the_list(&b).await;
    place(&a, "billing", 1).await;

    configure(&b, "jobs", "billing").await;
    assert_eq!(listed(&gs[0]), ["q/jobs in billing"]);
    assert_eq!(pushed(&router_of(&gs), "jobs", 1).await, "queued");
    assert_eq!(groups_with(&gs, "jobs"), [1], "there is no second one");
    drop((a, b));
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// An ephemeral queue is taken back through one node and declared again
/// through another, whose list still names it. Until 2026-12-23 its
/// declaration was made without a row in the home: no other node knew where it
/// was, and what they were sent for it went to the home's nodes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_ephemeral_queue_declared_again_through_an_old_list_has_its_row() {
    let dir = scratch("names-eph-again");
    let gs = both_placed(&dir).await;
    let (a, b) = (router_of(&gs), router_of(&gs));
    declare(&a, "inbox", "billing").await;
    reads_the_list(&b).await;
    undeclare(&a, "inbox").await;
    assert_eq!(listed(&gs[0]), NONE);
    assert_eq!(declared_in(&gs, "inbox"), NOWHERE);

    declare(&b, "inbox", "billing").await;
    assert_eq!(listed(&gs[0]), ["eph/inbox in billing"]);
    assert_eq!(declared_in(&gs, "inbox"), [1]);
    // By its name alone, a third node finds it.
    undeclare(&router_of(&gs), "inbox").await;
    assert_eq!(declared_in(&gs, "inbox"), NOWHERE);
    assert_eq!(listed(&gs[0]), NONE);
    drop((a, b));
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// An ephemeral queue is declared again by its name alone, through the node that
/// declared it and through one whose list is from before. Its options change,
/// and it stays in its namespace, as a durable queue does. Until 2026-12-23
/// every such declaration was refused: it stood for the default namespace,
/// which the group of `billing` does not have, and the home does not take a name
/// that it gave to `billing`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_declaration_without_a_namespace_leaves_the_queue_where_it_is() {
    let dir = scratch("names-eph-no-namespace");
    let gs = both_placed(&dir).await;
    let (a, b) = (router_of(&gs), router_of(&gs));
    reads_the_list(&b).await;
    declare(&a, "inbox", "billing").await;
    for (r, max) in [(&a, 200), (&b, 300)] {
        let body = json!({"queue": "inbox", "options": {"maxLength": max}});
        let (_, said) = done(r, "POST", DECLARE, body).await;
        assert_eq!(said["namespace"], "billing", "{said}");
        let options = json!({"maxLength": max, "namespace": "billing"});
        assert_eq!(eph_options(&gs[1], "inbox"), options);
        assert_eq!(declared_in(&gs, "inbox"), [1]);
        assert_eq!(listed(&gs[0]), ["eph/inbox in billing"]);
    }
    drop((a, b));
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// Two queues are deleted through nodes with old lists. One list does not name
/// its queue, the other one names the namespace it was in before. Both rows go,
/// and the names are free for another namespace. Until 2026-12-23 the second
/// one stayed: the node asked the home to take the name back from `billing`,
/// and it was `ledger`'s by then. Calls went on to a group without the queue.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_queue_deleted_through_an_old_list_loses_its_row() {
    let dir = scratch("names-deleted");
    let gs = both_placed(&dir).await;
    let a = router_of(&gs);
    place(&a, "ledger", 1).await;
    configure(&a, "bills", "billing").await;
    let (b, c) = (router_of(&gs), router_of(&gs));
    reads_the_list(&b).await;
    reads_the_list(&c).await;
    configure(&a, "jobs", "billing").await;
    delete(&a, "bills").await;
    configure(&a, "bills", "ledger").await;

    delete(&b, "jobs").await;
    assert_eq!(listed(&gs[0]), ["q/bills in ledger"]);
    delete(&c, "bills").await;
    assert_eq!(listed(&gs[0]), NONE);
    for queue in ["bills", "jobs"] {
        assert_eq!(groups_with(&gs, queue), NOWHERE, "{queue}");
        configure(&router_of(&gs), queue, "shop").await;
        assert_eq!(groups_with(&gs, queue), [2], "{queue}");
    }
    assert_eq!(listed(&gs[0]), ["q/bills in shop", "q/jobs in shop"]);
    drop((a, b, c));
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// The same of an ephemeral queue that the node's list does not name. Until
/// 2026-12-23 the delete went to the home, which answers one that it does not
/// have with 200 too: the declaration stayed, and so did its row.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_ephemeral_queue_deleted_through_an_old_list_is_gone() {
    let dir = scratch("names-eph-deleted");
    let gs = both_placed(&dir).await;
    let (a, b) = (router_of(&gs), router_of(&gs));
    reads_the_list(&b).await;
    declare(&a, "inbox", "billing").await;

    undeclare(&b, "inbox").await;
    assert_eq!(declared_in(&gs, "inbox"), NOWHERE);
    assert_eq!(listed(&gs[0]), NONE);
    declare(&router_of(&gs), "inbox", "shop").await;
    assert_eq!(declared_in(&gs, "inbox"), [2]);
    assert_eq!(listed(&gs[0]), ["eph/inbox in shop"]);
    drop((a, b));
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

// ---------------------------------------------------------------------------
// What the home counts as a queue of its own
// ---------------------------------------------------------------------------

/// `billing` left the home, which keeps the old copy for an hour. What that
/// copy has is not there: a name that is free where `billing` lives now is
/// free. Until 2026-12-23 the home counted the copy's queues as its own, and
/// one that was deleted could not be configured again for that hour: 409.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_copy_that_a_move_left_holds_no_name() {
    let dir = scratch("names-kept-copy");
    let gs = open_groups(&dir, 50).await;
    let r = router_of(&gs);
    place(&r, "shop", 2).await;
    configure(&r, "jobs", "billing").await;
    declare(&r, "inbox", "billing").await;
    moves(&gs, "m-kept", 0, 1).await;
    delete(&r, "jobs").await;
    undeclare(&r, "inbox").await;
    assert_eq!(listed(&gs[0]), NONE);
    assert_eq!(groups_with(&gs, "jobs"), [0], "in the copy");
    assert_eq!(declared_in(&gs, "inbox"), [0], "in the copy");

    configure(&r, "jobs", "billing").await;
    declare(&r, "inbox", "shop").await;
    assert_eq!(listed(&gs[0]), ["eph/inbox in shop", "q/jobs in billing"]);
    assert_eq!(groups_with(&gs, "jobs"), [0, 1]);
    assert_eq!(declared_in(&gs, "inbox"), [0, 2]);
    let c = router_of(&gs);
    assert_eq!(pushed(&c, "jobs", 1).await, "queued");
    assert_eq!(popped(&c, "jobs").await, ["t-jobs-p0-1"]);
    drop((r, c));
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A timer is due whose queue was deleted. Its message cannot be pushed, and
/// after the last try it becomes a dead letter of that queue. Until 2026-12-23
/// the dead letter made the queue again in its namespace's group, without a
/// row in the home: no call by its name found it. Now only a configure makes a
/// queue there, and the timer waits for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_timer_makes_no_queue_that_the_home_does_not_know() {
    let dir = scratch("names-timer");
    let one_try = |b: &mut BatcherConfig| {
        b.timer_fire.max_attempts = 1;
        b.timer_fire.backoff_min_ms = 50;
        b.timer_fire.backoff_max_ms = 50;
    };
    let gs = open_groups_with(&dir, 50, &one_try).await;
    let r = router_of(&gs);
    place(&r, "billing", 1).await;
    configure(&r, "jobs", "billing").await;
    let op = json!({"op": "schedule", "queue": "jobs", "timerKey": "remind",
                    "delayMs": 3_600_000, "txn": "t-remind", "payload": "e30="});
    let in_an_hour = TimersReq {
        ops: vec![op],
        producer_sub: None,
    };
    let schedule = |cx: ReqCtx| r.timers_apply(cx, in_an_hour.clone());
    until_answered(ctx(), schedule).await.expect("a timer");
    delete(&r, "jobs").await;

    // The hour is over.
    let timer = || gs[1].with_store_for_test(|s| s.timer(TENANT, "jobs", "remind"));
    let row = timer().expect("a timer stays when its queue goes");
    let due = Effect::TimerUpsert {
        tenant: TENANT.into(),
        queue: "jobs".into(),
        key: "remind".into(),
        row: TimerRow {
            deliver_at_us: row.created_at_us,
            ..row
        },
    };
    let write = |cx: ReqCtx| {
        let (g, effects) = (&gs[1], vec![due.clone()]);
        async move { g.submit_effects_for_test(&cx, effects).await }
    };
    until_answered(ctx(), write).await.expect("a timer due now");
    // One failure is allowed, so the first one is time for the dead letter.
    // Where none is made, the timer is tried again.
    let end = Instant::now() + Duration::from_secs(45);
    while timer().is_some_and(|t| t.attempts < 2) {
        assert!(Instant::now() < end, "the timer is not tried");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(groups_with(&gs, "jobs"), NOWHERE);
    assert!(timer().is_some(), "the timer waits for its queue");

    configure(&r, "jobs", "billing").await;
    assert_eq!(listed(&gs[0]), ["q/jobs in billing"]);
    let end = Instant::now() + Duration::from_secs(45);
    let mut got = popped(&r, "jobs").await;
    while got.is_empty() {
        assert!(Instant::now() < end, "the timer's message does not come");
        tokio::time::sleep(Duration::from_millis(20)).await;
        got = popped(&r, "jobs").await;
    }
    assert_eq!(got, ["t-remind"]);
    drop(r);
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

// ---------------------------------------------------------------------------
// A group as one router reaches it
// ---------------------------------------------------------------------------

/// What a change of the list of names comes to.
type Changed = Pin<Box<dyn Future<Output = Result<(), RsmError>> + Send>>;

/// How a change of the list of names is made in the home, which it is given.
type Change = dyn Fn(Arc<dyn Rsm>, ReqCtx, CatalogOp) -> Changed + Send + Sync;

/// What happens between a group's answer to a call and the router's next step.
type Then = Pin<Box<dyn Future<Output = ()> + Send>>;
type After = dyn Fn(&ApiReq) -> Then + Send + Sync;

/// A group as one router reaches it. It has what a configure and a delete need.
pub(in crate::rsm::tests) struct Reached {
    group: Arc<dyn Rsm>,
    /// Makes each change of the list of names. What it answers is what the
    /// router hears.
    change: Box<Change>,
    /// Runs once the group has answered a call of the HTTP API, and before the
    /// router hears the answer.
    after: Box<After>,
    /// While it is set, the group is down: no call has an answer before its
    /// time is up.
    down: Arc<AtomicBool>,
    /// While it is set, the group has no leader for a read of its KV rows, the
    /// tenant's catalog among them.
    pub(in crate::rsm::tests) unread: Arc<AtomicBool>,
}

impl Reached {
    /// Group `group` as it is.
    pub(super) fn of(group: &Arc<RaftFacade>) -> Reached {
        Reached::over(group.clone())
    }

    /// [`Reached::of`] for a group of any kind.
    pub(in crate::rsm::tests) fn over(group: Arc<dyn Rsm>) -> Reached {
        fn change(group: Arc<dyn Rsm>, ctx: ReqCtx, op: CatalogOp) -> Changed {
            Box::pin(async move { group.catalog_change(ctx, op).await })
        }
        fn nothing(_: &ApiReq) -> Then {
            Box::pin(std::future::ready(()))
        }
        Reached {
            group,
            change: Box::new(change),
            after: Box::new(nothing),
            down: Arc::new(AtomicBool::new(false)),
            unread: Arc::new(AtomicBool::new(false)),
        }
    }

    /// Its changes of the list of names go through `change`.
    pub(super) fn changing(
        mut self,
        change: impl Fn(Arc<dyn Rsm>, ReqCtx, CatalogOp) -> Changed + Send + Sync + 'static,
    ) -> Reached {
        self.change = Box::new(change);
        self
    }

    /// The error of a call to a group that is down, once the call's time is up.
    async fn answers(&self, ctx: &ReqCtx) -> Result<(), RsmError> {
        if !self.down.load(Ordering::Relaxed) {
            return Ok(());
        }
        tokio::time::sleep(ctx.deadline.remaining()).await;
        Err(RsmError::Timeout)
    }
}

/// A router that reaches group `g` through `reached`.
pub(super) fn router_with(gs: &[Arc<RaftFacade>], g: usize, reached: Reached) -> GroupRouter {
    let mut groups: Vec<Arc<dyn Rsm>> = gs.iter().map(|g| g.clone() as Arc<dyn Rsm>).collect();
    groups[g] = Arc::new(reached);
    GroupRouter::with_namespaces(groups, TENANT_GROUPS, HashMap::new())
}

/// A router whose changes of the list of names go through `change`.
pub(super) fn router_by(
    gs: &[Arc<RaftFacade>],
    change: impl Fn(Arc<dyn Rsm>, ReqCtx, CatalogOp) -> Changed + Send + Sync + 'static,
) -> GroupRouter {
    router_with(gs, 0, Reached::of(&gs[0]).changing(change))
}

/// A router that waits for `after` each time group 1 has answered it a call of
/// the HTTP API.
fn router_after(
    gs: &[Arc<RaftFacade>],
    after: impl Fn(&ApiReq) -> Then + Send + Sync + 'static,
) -> GroupRouter {
    let group = Reached {
        after: Box::new(after),
        ..Reached::of(&gs[1])
    };
    router_with(gs, 1, group)
}

#[async_trait::async_trait]
impl Rsm for Reached {
    async fn catalog_change(&self, ctx: ReqCtx, op: CatalogOp) -> Result<(), RsmError> {
        self.answers(&ctx).await?;
        (self.change)(self.group.clone(), ctx, op).await
    }
    async fn kv_list(&self, ctx: ReqCtx, req: KvListReq) -> Result<String, KvFailure> {
        self.answers(&ctx).await?;
        if self.unread.load(Ordering::Relaxed) {
            return Err(RsmError::NoLeader.into());
        }
        self.group.kv_list(ctx, req).await
    }
    async fn api(&self, ctx: ReqCtx, req: ApiReq) -> Result<ApiOut, RsmError> {
        self.answers(&ctx).await?;
        let out = self.group.api(ctx, req.clone()).await;
        (self.after)(&req).await;
        out
    }
    fn health(&self) -> RaftHealth {
        self.group.health()
    }
    async fn push(&self, _: ReqCtx, _: PushReq) -> Result<PushOut, RsmError> {
        Err(RsmError::Unsupported)
    }
    async fn pop_wildcard(&self, _: ReqCtx, _: PopReq) -> Result<PopOut, RsmError> {
        Err(RsmError::Unsupported)
    }
    async fn pop_pinned(&self, _: ReqCtx, _: PopPinnedReq) -> Result<PopOut, RsmError> {
        Err(RsmError::Unsupported)
    }
    async fn pop_discover(&self, _: ReqCtx, _: PopDiscoverReq) -> Result<PopOut, RsmError> {
        Err(RsmError::Unsupported)
    }
    async fn ack(&self, _: ReqCtx, _: AckReq) -> Result<AckOut, RsmError> {
        Err(RsmError::Unsupported)
    }
    async fn renew(&self, _: ReqCtx, _: RenewReq) -> Result<RenewOut, RsmError> {
        Err(RsmError::Unsupported)
    }
    async fn transaction(&self, _: ReqCtx, _: TxnReq) -> Result<TxnOut, RsmError> {
        Err(RsmError::Unsupported)
    }
    async fn dlq_head(&self, _: ReqCtx, _: DlqHeadReq) -> Result<DlqHeadOut, RsmError> {
        Err(RsmError::Unsupported)
    }
    async fn has_pending(&self, _: ReqCtx, _: PendingReq) -> Result<bool, RsmError> {
        Err(RsmError::Unsupported)
    }
    async fn depth(&self, _: ReqCtx, _: DepthReq) -> Result<DepthOut, RsmError> {
        Err(RsmError::Unsupported)
    }
}

// ---------------------------------------------------------------------------
// Without the home
// ---------------------------------------------------------------------------

/// The home is down. An app of `billing` starts, and configures the queues that
/// it has had for long, with other options: that works, whether it names their
/// namespace or not. Only a new name has to wait for the home: 503, and nothing
/// is made without its row. If every configure asked the home, no app that
/// configures its queues at its start could start while the home is down, in
/// any sub-cluster.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_queue_that_is_there_is_configured_while_the_home_is_down() {
    let dir = scratch("names-home-down");
    let gs = both_placed(&dir).await;
    let home = Reached::of(&gs[0]);
    let down = home.down.clone();
    let r = router_with(&gs, 0, home);
    configure(&r, "jobs", "billing").await;
    declare(&r, "inbox", "billing").await;
    down.store(true, Ordering::Relaxed);

    for (lease, ns) in [(41, Some("billing")), (42, None)] {
        let body = json!({"queue": "jobs", "namespace": ns, "options": {"leaseTime": lease}});
        let out = api_until_answered(&r, short_ctx(4_000), post(CONFIGURE, body)).await;
        let out = out.expect("a configure");
        assert_eq!(out.status, 200, "{}", out.body);
        let jobs = settings(&gs[1], "jobs").expect("the queue");
        assert_eq!(jobs.lease_time, lease);
        assert_eq!(jobs.namespace.as_deref(), Some("billing"));
    }
    for (max, ns) in [(200, Some("billing")), (300, None)] {
        let body = json!({"queue": "inbox", "namespace": ns, "options": {"maxLength": max}});
        let out = api_until_answered(&r, short_ctx(4_000), post(DECLARE, body)).await;
        let out = out.expect("a declaration");
        assert_eq!(out.status, 201, "{}", out.body);
        let options = json!({"maxLength": max, "namespace": "billing"});
        assert_eq!(eph_options(&gs[1], "inbox"), options);
    }
    for (path, queue) in [(CONFIGURE, "bills"), (DECLARE, "outbox")] {
        let body = json!({"queue": queue, "namespace": "billing"});
        let out = r.api(short_ctx(1_500), post(path, body)).await;
        let out = out.expect("an answer");
        assert_eq!(out.status, 503, "{queue}: {}", out.body);
    }
    assert_eq!(groups_with(&gs, "bills"), NOWHERE);
    assert_eq!(declared_in(&gs, "outbox"), NOWHERE);
    let had = ["eph/inbox in billing", "q/jobs in billing"];
    assert_eq!(listed(&gs[0]), had);

    down.store(false, Ordering::Relaxed);
    configure(&r, "bills", "billing").await;
    declare(&r, "outbox", "billing").await;
    assert_eq!(groups_with(&gs, "bills"), [1]);
    assert_eq!(declared_in(&gs, "outbox"), [1]);
    let has = [
        "eph/inbox in billing",
        "eph/outbox in billing",
        "q/bills in billing",
        "q/jobs in billing",
    ];
    assert_eq!(listed(&gs[0]), has);
    drop(r);
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A configure finds its queue there, and a delete through another node takes
/// the queue away before the configure is carried out. So the configure makes a
/// new queue, and the home has to give it the name. If a configure that has
/// found its queue never asked the home, the new one would have no row.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_queue_deleted_just_before_its_configure_has_its_row() {
    let dir = scratch("names-delete-before");
    let gs = both_placed(&dir).await;
    let other = Arc::new(router_of(&gs));
    let to_come = Arc::new(AtomicBool::new(false));
    let r = {
        let (other, to_come) = (other.clone(), to_come.clone());
        router_after(&gs, move |req| {
            let (other, to_come) = (other.clone(), to_come.clone());
            let asked = req.method == "GET";
            Box::pin(async move {
                if asked && to_come.swap(false, Ordering::Relaxed) {
                    delete(&*other, "jobs").await;
                }
            })
        })
    };
    configure(&r, "jobs", "billing").await;
    let id = || settings(&gs[1], "jobs").expect("the queue").id;
    let first = id();
    to_come.store(true, Ordering::Relaxed);
    configure(&r, "jobs", "billing").await;
    assert!(!to_come.load(Ordering::Relaxed), "the delete ran");
    assert_ne!(id(), first, "it is another queue");
    assert_eq!(groups_with(&gs, "jobs"), [1]);
    assert_eq!(listed(&gs[0]), ["q/jobs in billing"]);
    drop((r, other));
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// To configure a queue, its group reads the queue and then writes it. When the
/// queue is deleted between the two, what is written is a new queue, with an id
/// of its own. Until 2026-12-23 it had the id of the deleted one, so that id did
/// not tell a router that the queue is another one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_queue_made_again_has_an_id_of_its_own() {
    let dir = scratch("names-new-id");
    let gs = both_placed(&dir).await;
    let r = router_of(&gs);
    configure(&r, "jobs", "billing").await;
    let read = settings(&gs[1], "jobs").expect("the queue");
    let write = |cx: ReqCtx| {
        let g = &gs[1];
        let upsert = Effect::QueueUpsert {
            tenant: TENANT.to_string(),
            queue: "jobs".to_string(),
            cfg: read.clone(),
        };
        async move { g.submit_effects_for_test(&cx, vec![upsert]).await }
    };
    until_answered(ctx(), write).await.expect("a configure");
    let same = settings(&gs[1], "jobs").expect("the queue");
    assert_eq!(same.id, read.id, "it was there");

    delete(&r, "jobs").await;
    until_answered(ctx(), write).await.expect("a configure");
    let made = settings(&gs[1], "jobs").expect("the queue");
    assert_ne!(made.id, read.id, "it was made again");
    drop(r);
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

// ---------------------------------------------------------------------------
// A delete, step by step
// ---------------------------------------------------------------------------

/// A delete that is not over when its time is up answers 202 and goes on. The
/// queue is still there, and keeps its row until a delete says that it is gone.
/// Until 2026-12-23 the row went with the 202: a push by the queue's name made
/// a second one in the home while the first was being deleted.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_queue_that_is_still_being_deleted_keeps_its_row() {
    let dir = scratch("names-202");
    let gs = both_placed(&dir).await;
    let r = router_of(&gs);
    // With less than 100 ms left a group does not wait for the delete. On a
    // slow machine it can be over all the same: then another queue is tried.
    let mut tried = 0;
    let queue = loop {
        let queue = format!("jobs-{tried}");
        configure(&r, &queue, "billing").await;
        let out = r.api(short_ctx(100), delete_of(&queue)).await;
        if out.as_ref().is_ok_and(|o| o.status == 202) {
            break queue;
        }
        tried += 1;
        assert!(tried < 20, "no delete goes on after its answer: {out:?}");
    };
    let row = format!("q/{queue} in billing");
    assert!(listed(&gs[0]).contains(&row), "{row}");
    delete(&r, &queue).await;
    assert!(!listed(&gs[0]).contains(&row), "{row}");
    assert_eq!(groups_with(&gs, &queue), NOWHERE);
    drop(r);
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// The queue is deleted, and the home does not take its name back: it has no
/// leader for a while. Until 2026-12-23 the delete was answered as done, and
/// the calls that named the queue went on to a group without it. Now the answer
/// is 503, and the same delete sent again frees the name.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_delete_is_not_done_before_the_name_is_free() {
    let dir = scratch("names-not-free");
    let gs = both_placed(&dir).await;
    let no_leader = Arc::new(AtomicBool::new(true));
    let r = {
        let no_leader = no_leader.clone();
        router_by(&gs, move |home, cx, op| {
            let takes = matches!(op, CatalogOp::UnassignQueue { .. });
            let fails = takes && no_leader.load(Ordering::Relaxed);
            Box::pin(async move {
                match fails {
                    true => Err(RsmError::NoLeader),
                    false => home.catalog_change(cx, op).await,
                }
            })
        })
    };
    configure(&r, "jobs", "billing").await;
    let call = |cx: ReqCtx| r.api(cx, delete_of("jobs"));
    let out = until_answered(short_ctx(45_000), call).await;
    let out = out.expect("an answer");
    assert_eq!(out.status, 503, "{}", out.body);
    let said = parse(&out.body);
    let error = said["error"].as_str().unwrap_or_default();
    assert!(error.contains("Send this delete again"), "{said}");
    assert_eq!(groups_with(&gs, "jobs"), NOWHERE);
    assert_eq!(listed(&gs[0]), ["q/jobs in billing"]);

    no_leader.store(false, Ordering::Relaxed);
    delete(&r, "jobs").await;
    assert_eq!(listed(&gs[0]), NONE);
    drop(r);
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A configure gives the queue its row, and then makes the queue. A delete of
/// the same name, through another node, runs between the two and takes the row
/// away. Until 2026-12-23 the queue was then made without one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_delete_in_the_middle_of_a_configure_leaves_the_queue_its_row() {
    let dir = scratch("names-delete-between");
    let gs = both_placed(&dir).await;
    let other = Arc::new(router_of(&gs));
    let to_come = Arc::new(AtomicBool::new(true));
    let r = {
        let (other, to_come) = (other.clone(), to_come.clone());
        router_by(&gs, move |home, cx, op| {
            let (other, to_come) = (other.clone(), to_come.clone());
            Box::pin(async move {
                let gives = matches!(op, CatalogOp::AssignQueue { .. });
                let out = home.catalog_change(cx, op).await;
                if gives && out.is_ok() && to_come.swap(false, Ordering::Relaxed) {
                    delete(&*other, "jobs").await;
                }
                out
            })
        })
    };
    configure(&r, "jobs", "billing").await;
    assert!(!to_come.load(Ordering::Relaxed), "the delete ran");
    assert_eq!(groups_with(&gs, "jobs"), [1]);
    assert_eq!(listed(&gs[0]), ["q/jobs in billing"]);
    drop((r, other));
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A delete takes the queue away, and then its row. A configure of the same
/// name, through another node, runs between the two: it finds the row there
/// and makes the queue again. Until 2026-12-23 the delete then took the row of
/// the new queue.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_configure_in_the_middle_of_a_delete_leaves_the_queue_its_row() {
    let dir = scratch("names-configure-between");
    let gs = both_placed(&dir).await;
    let other = Arc::new(router_of(&gs));
    let to_come = Arc::new(AtomicBool::new(false));
    let r = {
        let (other, to_come) = (other.clone(), to_come.clone());
        router_by(&gs, move |home, cx, op| {
            let (other, to_come) = (other.clone(), to_come.clone());
            Box::pin(async move {
                let takes = matches!(op, CatalogOp::UnassignQueue { .. });
                if takes && to_come.swap(false, Ordering::Relaxed) {
                    configure(&*other, "jobs", "billing").await;
                }
                home.catalog_change(cx, op).await
            })
        })
    };
    // A delete that a busy group did not finish is not sent again: it would
    // delete the new queue. It all starts again instead.
    let end = Instant::now() + Duration::from_secs(45);
    loop {
        configure(&*other, "jobs", "billing").await;
        to_come.store(true, Ordering::Relaxed);
        let out = r.api(ctx(), delete_of("jobs")).await;
        let deleted = out.as_ref().is_ok_and(|o| o.status == 200);
        if deleted && !to_come.load(Ordering::Relaxed) {
            break;
        }
        assert!(Instant::now() < end, "no delete is done: {out:?}");
    }
    assert_eq!(groups_with(&gs, "jobs"), [1]);
    assert_eq!(listed(&gs[0]), ["q/jobs in billing"]);
    drop((r, other));
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}
