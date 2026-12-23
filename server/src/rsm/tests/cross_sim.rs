//! Layer 1 deterministic fault-injection simulator for cross-namespace steps
//! and Phase 5 caching (`FaultyRsm` around [`GroupRouter`]).
//!
//! Every randomized run is driven by a fixed-seed SplitMix64 PRNG and can be
//! replayed verbatim via `QUEEN_SIM_SEED=<hex-or-dec>`.
//!
//! What this proves without modifying production routing code:
//! 1. **KV balance conservation & consistent reads under 2PC faults** —
//!    drop-before, drop-after-commit, duplicate delivery, competing resolver
//!    aborts, and coordinator mid-step cancellations across 3 Raft groups
//!    never tear a transfer or leak `queen-cross` holds/pins/parts/decisions.
//! 2. **Torn-finish window isolation** — deterministically pausing Group 2's
//!    `CrossFinish` after Group 1 has already finished blocks concurrent KV
//!    reads (`get`, `getPrefix`) and single-group writes until Group 2 finishes,
//!    while competing cross-steps fail fast without deadlocking.
//! 3. **Ack → Push → KV 3-group atomicity under faults** — every message acked
//!    in a committed cross-step appears exactly once in the target queue and KV
//!    ledger, is never redelivered, and leaves zero leaked cursor pins (`a/*`).
//! 4. **Phase 5 cache differential oracle** — the exact same multi-group
//!    workload run against `cache=false` vs. `cache=true, cache_bytes=1` leaves
//!    identical KV rows, queue depths, popped messages, and step state while
//!    exercising real LMDB misses and evictions.
//! 5. **Real 4-node OpenRaft forced leader handoff between `CrossPrepare` and
//!    `CrossFinish`** — runs consecutive ack+push+KV cross-steps while
//!    deterministically handing off Group 1's leadership mid-2PC (both commit
//!    and abort paths), checking no redelivery AND immediate delivery of the
//!    following message (`b2`, `b3`, ...).
//! 6. **Resolvers with wrong clocks**: the resolver of any group, its clock up
//!    to a minute off, at random moments of random steps, with calls lost,
//!    doubled and late and routers that die, never parts a step.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use serde_json::{json, Value};

use crate::namespaces::{CROSS_INDEX_TENANT, CROSS_KV_NS};
use crate::rsm::batcher::BatcherConfig;
use crate::rsm::facade::groups::remote::RemoteGroup;
use crate::rsm::facade::groups::{group_place, placement_with, GroupRouter};
use crate::rsm::facade::real::{RaftFacade, TEST_CACHE};
use crate::rsm::facade::{
    AckOut, AckReq, ApiOut, ApiReq, ChangedAsk, CrossRole, Deadline, DepthOut, DepthReq,
    DlqHeadOut, DlqHeadReq, EphControl, KvCaps, KvControl, KvFailure, KvListReq, KvOut, KvReq,
    KvUsage, PartitionAt, PartitionsChanged, PendingReq, PopDiscoverReq, PopOut, PopPinnedReq,
    PopReq, PushOut, PushReq, RaftHealth, RecordFetch, RecordPush, RecordPushed, RecordsFetched,
    RecordsHeld, RenewOut, RenewReq, ReqCtx, Route, Rsm, RsmBuildCtx, RsmError, TimerPeekReq,
    TimerReadOut, TimersAllReq, TimersCountReq, TimersListReq, TimersOut, TimersReq, TxnOut,
    TxnReq,
};
use crate::rsm::link::driver::LinkSetup;
use crate::rsm::moving::{MoveOut, MoveReq};
use crate::rsm::planner::catalog::CatalogOp;
use crate::rsm::replicator::raft::cluster::group_raft_addr;
use crate::rsm::replicator::raft::{ClusterConfig, RaftOpts};
use crate::rsm::replicator::{ClusterMembers, MembershipChange};
use crate::rsm::store::{Store, StoreMetrics};

use super::ports::free_port_runs;

pub(super) const TENANT: &str = "acme";
const TENANT_GROUPS: usize = 1;
const NS_GROUPS: usize = 2;

static SEQ: AtomicU64 = AtomicU64::new(0);

// ---------------------------------------------------------------------------
// Deterministic SplitMix64 PRNG (replayable via QUEEN_SIM_SEED)
// ---------------------------------------------------------------------------

#[derive(Clone)]
pub(super) struct Rng(pub(super) u64);

impl Rng {
    pub(super) fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    pub(super) fn below(&mut self, n: usize) -> usize {
        if n == 0 {
            0
        } else {
            (self.next() % n as u64) as usize
        }
    }

    pub(super) fn chance(&mut self, per_thousand: u64) -> bool {
        (self.next() % 1000) < per_thousand
    }
}

pub(super) fn seeds(default: &[u64]) -> Vec<u64> {
    if let Ok(raw) = std::env::var("QUEEN_SIM_SEED") {
        let s = raw.trim();
        let parsed = if let Some(hex) = s.strip_prefix("0x").or_else(|| s.strip_prefix("0X")) {
            u64::from_str_radix(hex, 16)
        } else {
            s.parse::<u64>()
        };
        return vec![parsed.unwrap_or_else(|e| panic!("bad QUEEN_SIM_SEED={raw:?}: {e}"))];
    }
    default.to_vec()
}

// ---------------------------------------------------------------------------
// FaultyRsm: deterministic 2PC fault injector around any Arc<dyn Rsm>
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FaultAction {
    Pass,
    /// Fail before calling the real group.
    DropBefore,
    /// Execute on the real group (it commits!), then lie to the caller with an error.
    DropAfter,
    /// Execute twice with distinct request IDs to stress idempotency.
    Duplicate,
    /// Tell the caller that no answer came, and execute later: a request
    /// still on its way when its sender gave up.
    Late,
}

#[derive(Default, Debug, Clone)]
pub(super) struct FaultStats {
    prepares: u64,
    decides: u64,
    /// Decisions by the group they were sent to.
    decides_in: std::collections::BTreeMap<usize, u64>,
    finishes: u64,
    forgets: u64,
    drops_before: u64,
    drops_after: u64,
    duplicates: u64,
    late: u64,
    pauses: u64,
    handoffs: u64,
}

/// Optional deterministic pause gate on `CrossFinish` for one specific group.
struct FinishPause {
    group: usize,
    arrived: tokio::sync::Notify,
    release: tokio::sync::Notify,
    state: Mutex<(bool, bool)>,
}

impl FinishPause {
    fn new(group: usize) -> Arc<Self> {
        Arc::new(Self {
            group,
            arrived: tokio::sync::Notify::new(),
            release: tokio::sync::Notify::new(),
            state: Mutex::new((false, false)),
        })
    }

    async fn park_once(&self) {
        let should_park = {
            let mut st = self.state.lock().unwrap();
            if st.0 {
                false
            } else {
                st.0 = true;
                true
            }
        };
        if !should_park {
            return;
        }
        self.arrived.notify_waiters();
        loop {
            if self.state.lock().unwrap().1 {
                return;
            }
            self.release.notified().await;
        }
    }

    async fn wait_arrived(&self, timeout: Duration) {
        let deadline = Instant::now() + timeout;
        loop {
            if self.state.lock().unwrap().0 {
                return;
            }
            let rem = deadline.saturating_duration_since(Instant::now());
            assert!(!rem.is_zero(), "timed out waiting for paused CrossFinish");
            let _ = tokio::time::timeout(rem, self.arrived.notified()).await;
        }
    }

    fn release(&self) {
        self.state.lock().unwrap().1 = true;
        self.release.notify_waiters();
    }
}

type AsyncHook =
    Arc<dyn Fn(usize, &str) -> futures_util::future::BoxFuture<'static, ()> + Send + Sync>;

pub(super) struct FaultPlan {
    rng: Mutex<Rng>,
    stats: Mutex<FaultStats>,
    /// Per-thousand probabilities for randomized faults on cross-step RPCs.
    enabled: Mutex<bool>,
    drop_before_pm: u64,
    drop_after_pm: u64,
    dup_pm: u64,
    pub(super) late_pm: AtomicU64,
    /// How long a late call is on its way, at most (µs).
    pub(super) late_us: AtomicU64,
    /// The one group whose leader this node is, for a resolver of its own:
    /// `None` = all of them.
    leads_only: Mutex<Option<usize>>,
    /// Optional deterministic pause on `CrossFinish` of a target group.
    finish_pause: Mutex<Option<Arc<FinishPause>>>,
    /// Optional async hook fired right BEFORE `CrossFinish` executes on a group
    /// (e.g., to force a Raft leader handoff between Prepare and Finish).
    before_finish: Mutex<Option<AsyncHook>>,
    /// Optional async hook fired right BEFORE `CrossPrepare` reaches a group
    /// (a part that arrives later than the others).
    before_prepare: Mutex<Option<AsyncHook>>,
    /// Optional async hook fired right AFTER `CrossPrepare` commits on a group.
    after_prepare: Mutex<Option<AsyncHook>>,
    /// Optional async hook fired right AFTER `CrossDecide` commits on a group,
    /// before its answer (a router that stands still there).
    after_decide: Mutex<Option<AsyncHook>>,
    /// How many of the next `api` calls answer "not the leader" before they
    /// reach the group: what a node that has just lost leadership answers.
    api_refusals: Mutex<u64>,
    /// `api` calls refused so far.
    api_refused: AtomicU64,
    /// How long a `CrossForget` waits before it reaches its group.
    forget_delay: Mutex<Option<Duration>>,
    /// The group whose `CrossFinish` applies and whose answer is lost
    /// (a node killed after it finished).
    finish_answer_lost: Mutex<Option<usize>>,
    /// The group whose `CrossDecide` calls wait out their deadline and time
    /// out (a decision group without a quorum).
    decide_hang: Mutex<Option<usize>>,
    /// The group whose pushes are answered this error before they reach it (a
    /// sub-cluster without a leader, short of memory, out of time).
    push_refused: Mutex<Option<(usize, RsmError)>>,
}

impl FaultPlan {
    pub(super) fn new(
        seed: u64,
        drop_before_pm: u64,
        drop_after_pm: u64,
        dup_pm: u64,
    ) -> Arc<Self> {
        Arc::new(Self {
            rng: Mutex::new(Rng(seed ^ 0xFA01_7000_1234_5678)),
            stats: Mutex::new(FaultStats::default()),
            enabled: Mutex::new(true),
            drop_before_pm,
            drop_after_pm,
            dup_pm,
            late_pm: AtomicU64::new(0),
            late_us: AtomicU64::new(30_000),
            leads_only: Mutex::new(None),
            finish_pause: Mutex::new(None),
            before_finish: Mutex::new(None),
            before_prepare: Mutex::new(None),
            after_prepare: Mutex::new(None),
            after_decide: Mutex::new(None),
            api_refusals: Mutex::new(0),
            api_refused: AtomicU64::new(0),
            forget_delay: Mutex::new(None),
            finish_answer_lost: Mutex::new(None),
            decide_hang: Mutex::new(None),
            push_refused: Mutex::new(None),
        })
    }

    fn quiet(seed: u64) -> Arc<Self> {
        Self::new(seed, 0, 0, 0)
    }

    pub(super) fn set_enabled(&self, on: bool) {
        *self.enabled.lock().unwrap() = on;
    }

    fn set_forget_delay(&self, d: Option<Duration>) {
        *self.forget_delay.lock().unwrap() = d;
    }

    fn set_finish_pause(&self, gate: Option<Arc<FinishPause>>) {
        *self.finish_pause.lock().unwrap() = gate;
    }

    fn set_decide_hang(&self, group: Option<usize>) {
        *self.decide_hang.lock().unwrap() = group;
    }

    fn set_push_refused(&self, refused: Option<(usize, RsmError)>) {
        *self.push_refused.lock().unwrap() = refused;
    }

    fn set_finish_answer_lost(&self, group: Option<usize>) {
        *self.finish_answer_lost.lock().unwrap() = group;
    }

    fn set_before_finish(&self, hook: Option<AsyncHook>) {
        *self.before_finish.lock().unwrap() = hook;
    }

    fn set_before_prepare(&self, hook: Option<AsyncHook>) {
        *self.before_prepare.lock().unwrap() = hook;
    }

    fn set_after_prepare(&self, hook: Option<AsyncHook>) {
        *self.after_prepare.lock().unwrap() = hook;
    }

    fn set_after_decide(&self, hook: Option<AsyncHook>) {
        *self.after_decide.lock().unwrap() = hook;
    }

    /// The next `n` `api` calls answer "not the leader; retry against 3".
    fn refuse_api_calls(&self, n: u64) {
        *self.api_refusals.lock().unwrap() = n;
    }

    /// Takes one refusal if any is left.
    fn take_api_refusal(&self) -> bool {
        let mut left = self.api_refusals.lock().unwrap();
        if *left == 0 {
            return false;
        }
        *left -= 1;
        self.api_refused.fetch_add(1, Ordering::SeqCst);
        true
    }

    pub(super) fn stats(&self) -> FaultStats {
        self.stats.lock().unwrap().clone()
    }

    fn pick(&self) -> FaultAction {
        if !*self.enabled.lock().unwrap() {
            return FaultAction::Pass;
        }
        let mut r = self.rng.lock().unwrap();
        let roll = r.next() % 1000;
        let after = self.drop_before_pm + self.drop_after_pm;
        let late = after + self.dup_pm;
        let a = if roll < self.drop_before_pm {
            FaultAction::DropBefore
        } else if roll < after {
            FaultAction::DropAfter
        } else if roll < late {
            FaultAction::Duplicate
        } else if roll < late + self.late_pm.load(Ordering::Relaxed) {
            FaultAction::Late
        } else {
            FaultAction::Pass
        };
        drop(r);
        let mut st = self.stats.lock().unwrap();
        match a {
            FaultAction::DropBefore => st.drops_before += 1,
            FaultAction::DropAfter => st.drops_after += 1,
            FaultAction::Duplicate => st.duplicates += 1,
            FaultAction::Late => st.late += 1,
            FaultAction::Pass => {}
        }
        a
    }

    /// How long the next late call is on its way.
    fn late_by(&self) -> Duration {
        let max = self.late_us.load(Ordering::Relaxed) as usize;
        Duration::from_micros(self.rng.lock().unwrap().below(max) as u64)
    }
}

pub(super) struct FaultyRsm {
    group: usize,
    inner: Arc<dyn Rsm>,
    plan: Arc<FaultPlan>,
}

impl FaultyRsm {
    pub(super) fn wrap(group: usize, inner: Arc<dyn Rsm>, plan: Arc<FaultPlan>) -> Arc<dyn Rsm> {
        Arc::new(Self { group, inner, plan })
    }

    /// `req` reaches the group later, and no one waits for its answer.
    fn send_late(&self, ctx: ReqCtx, req: TxnReq) {
        let (inner, wait) = (self.inner.clone(), self.plan.late_by());
        tokio::spawn(async move {
            tokio::time::sleep(wait).await;
            let _ = inner.transaction(ctx, req).await;
        });
    }
}

#[async_trait]
impl Rsm for FaultyRsm {
    fn route(&self) -> Route {
        self.inner.route()
    }
    fn leader_route(&self) -> Route {
        self.inner.leader_route()
    }
    fn memory_level(&self) -> u8 {
        self.inner.memory_level()
    }
    fn feed_followers(&self, tenant: &str) -> Vec<String> {
        self.inner.feed_followers(tenant)
    }
    async fn push(&self, ctx: ReqCtx, req: PushReq) -> Result<PushOut, RsmError> {
        let refused = self.plan.push_refused.lock().unwrap().clone();
        match refused {
            Some((group, e)) if group == self.group => Err(e),
            _ => self.inner.push(ctx, req).await,
        }
    }
    async fn push_records(
        &self,
        ctx: ReqCtx,
        items: Vec<RecordPush>,
    ) -> Result<Vec<RecordPushed>, RsmError> {
        self.inner.push_records(ctx, items).await
    }
    async fn fetch_records(
        &self,
        ctx: ReqCtx,
        entries: Vec<RecordFetch>,
        max_wait_ms: u64,
        min_bytes: usize,
    ) -> Result<RecordsHeld, RsmError> {
        self.inner
            .fetch_records(ctx, entries, max_wait_ms, min_bytes)
            .await
    }
    async fn fetch_log(
        &self,
        ctx: ReqCtx,
        entries: Vec<RecordFetch>,
        max_wait_ms: u64,
        min_bytes: usize,
    ) -> Result<Vec<RecordsFetched>, RsmError> {
        self.inner
            .fetch_log(ctx, entries, max_wait_ms, min_bytes)
            .await
    }
    async fn partitions_changed(
        &self,
        ctx: ReqCtx,
        asks: Vec<ChangedAsk>,
    ) -> Result<PartitionsChanged, RsmError> {
        self.inner.partitions_changed(ctx, asks).await
    }
    async fn pop_wildcard(&self, ctx: ReqCtx, req: PopReq) -> Result<PopOut, RsmError> {
        self.inner.pop_wildcard(ctx, req).await
    }
    async fn pop_pinned(&self, ctx: ReqCtx, req: PopPinnedReq) -> Result<PopOut, RsmError> {
        self.inner.pop_pinned(ctx, req).await
    }
    async fn pop_discover(&self, ctx: ReqCtx, req: PopDiscoverReq) -> Result<PopOut, RsmError> {
        self.inner.pop_discover(ctx, req).await
    }
    async fn ack(&self, ctx: ReqCtx, req: AckReq) -> Result<AckOut, RsmError> {
        self.inner.ack(ctx, req).await
    }
    async fn renew(&self, ctx: ReqCtx, req: RenewReq) -> Result<RenewOut, RsmError> {
        self.inner.renew(ctx, req).await
    }
    async fn transaction(&self, ctx: ReqCtx, req: TxnReq) -> Result<TxnOut, RsmError> {
        match &ctx.cross {
            None => self.inner.transaction(ctx, req).await,
            Some(CrossRole::Prepare { step, .. }) => {
                let step = step.clone();
                self.plan.stats.lock().unwrap().prepares += 1;
                let hook = self.plan.before_prepare.lock().unwrap().clone();
                if let Some(h) = hook {
                    h(self.group, &step).await;
                }
                let action = self.plan.pick();
                let res = match action {
                    FaultAction::DropBefore => return Err(RsmError::Timeout),
                    FaultAction::Late => {
                        self.send_late(ctx, req);
                        return Err(RsmError::Timeout);
                    }
                    FaultAction::DropAfter => {
                        let _ = self.inner.transaction(ctx, req).await;
                        Err(RsmError::Timeout)
                    }
                    FaultAction::Duplicate => {
                        let dup_ctx = ReqCtx {
                            request_id: crate::util::uuidv7_bytes(),
                            ..ctx.clone()
                        };
                        let _ = self.inner.transaction(ctx, req.clone()).await;
                        self.inner.transaction(dup_ctx, req).await
                    }
                    FaultAction::Pass => self.inner.transaction(ctx, req).await,
                };
                if res.is_ok() {
                    let hook = self.plan.after_prepare.lock().unwrap().clone();
                    if let Some(h) = hook {
                        h(self.group, &step).await;
                    }
                }
                res
            }
            Some(CrossRole::Finish { step, .. }) => {
                let step = step.clone();
                self.plan.stats.lock().unwrap().finishes += 1;
                let pause = self.plan.finish_pause.lock().unwrap().clone();
                if let Some(gate) = pause.filter(|g| g.group == self.group) {
                    self.plan.stats.lock().unwrap().pauses += 1;
                    gate.park_once().await;
                }
                let hook = self.plan.before_finish.lock().unwrap().clone();
                if let Some(h) = hook {
                    h(self.group, &step).await;
                }
                if *self.plan.finish_answer_lost.lock().unwrap() == Some(self.group) {
                    let _ = self.inner.transaction(ctx, req).await;
                    return Err(RsmError::Timeout);
                }
                match self.plan.pick() {
                    FaultAction::DropBefore => Err(RsmError::Timeout),
                    FaultAction::Late => {
                        self.send_late(ctx, req);
                        Err(RsmError::Timeout)
                    }
                    FaultAction::DropAfter => {
                        let _ = self.inner.transaction(ctx, req).await;
                        Err(RsmError::Timeout)
                    }
                    FaultAction::Duplicate => {
                        let dup_ctx = ReqCtx {
                            request_id: crate::util::uuidv7_bytes(),
                            ..ctx.clone()
                        };
                        let first = self.inner.transaction(ctx, req.clone()).await;
                        let second = self.inner.transaction(dup_ctx, req).await;
                        first.or(second)
                    }
                    FaultAction::Pass => self.inner.transaction(ctx, req).await,
                }
            }
        }
    }
    async fn dlq_head(&self, ctx: ReqCtx, req: DlqHeadReq) -> Result<DlqHeadOut, RsmError> {
        self.inner.dlq_head(ctx, req).await
    }
    async fn has_pending(&self, ctx: ReqCtx, req: PendingReq) -> Result<bool, RsmError> {
        self.inner.has_pending(ctx, req).await
    }
    async fn depth(&self, ctx: ReqCtx, req: DepthReq) -> Result<DepthOut, RsmError> {
        self.inner.depth(ctx, req).await
    }
    async fn kv(&self, ctx: ReqCtx, req: KvReq) -> Result<KvOut, KvFailure> {
        self.inner.kv(ctx, req).await
    }
    async fn kv_raw(&self, ctx: ReqCtx, req: KvReq) -> Result<KvOut, KvFailure> {
        self.inner.kv_raw(ctx, req).await
    }
    async fn kv_list(&self, ctx: ReqCtx, req: KvListReq) -> Result<String, KvFailure> {
        self.inner.kv_list(ctx, req).await
    }
    async fn kv_namespaces(&self, ctx: ReqCtx) -> Result<String, KvFailure> {
        self.inner.kv_namespaces(ctx).await
    }
    async fn kv_usage(&self, ctx: ReqCtx, caps: KvCaps) -> Result<KvUsage, RsmError> {
        self.inner.kv_usage(ctx, caps).await
    }
    async fn raft_change_group_membership(
        &self,
        ctx: ReqCtx,
        group: usize,
        change: MembershipChange,
    ) -> Result<ApiOut, RsmError> {
        self.inner
            .raft_change_group_membership(ctx, group, change)
            .await
    }
    async fn catalog_change(&self, ctx: ReqCtx, op: CatalogOp) -> Result<(), RsmError> {
        let is_cross = matches!(
            op,
            CatalogOp::CrossDecide { .. } | CatalogOp::CrossForget { .. }
        );
        if !is_cross {
            return self.inner.catalog_change(ctx, op).await;
        }
        {
            let mut st = self.plan.stats.lock().unwrap();
            match &op {
                CatalogOp::CrossDecide { .. } => {
                    st.decides += 1;
                    *st.decides_in.entry(self.group).or_default() += 1;
                }
                CatalogOp::CrossForget { .. } => st.forgets += 1,
                _ => {}
            }
        }
        let hang = *self.plan.decide_hang.lock().unwrap();
        if matches!(op, CatalogOp::CrossDecide { .. }) && hang == Some(self.group) {
            tokio::time::sleep(ctx.deadline.remaining()).await;
            return Err(RsmError::Timeout);
        }
        let delay = *self.plan.forget_delay.lock().unwrap();
        if let (CatalogOp::CrossForget { .. }, Some(d)) = (&op, delay) {
            tokio::time::sleep(d).await;
        }
        match self.plan.pick() {
            FaultAction::DropBefore => Err(RsmError::Retry { leader_hint: None }),
            FaultAction::Late => {
                let (inner, wait) = (self.inner.clone(), self.plan.late_by());
                tokio::spawn(async move {
                    tokio::time::sleep(wait).await;
                    let _ = inner.catalog_change(ctx, op).await;
                });
                Err(RsmError::Timeout)
            }
            FaultAction::DropAfter => {
                let _ = self.inner.catalog_change(ctx, op).await;
                Err(RsmError::Retry { leader_hint: None })
            }
            FaultAction::Duplicate => {
                let dup_ctx = ReqCtx {
                    request_id: crate::util::uuidv7_bytes(),
                    ..ctx.clone()
                };
                let _ = self.inner.catalog_change(ctx, op.clone()).await;
                self.inner.catalog_change(dup_ctx, op).await
            }
            FaultAction::Pass => {
                let decide = matches!(op, CatalogOp::CrossDecide { .. });
                self.inner.catalog_change(ctx, op).await?;
                let hook = self.plan.after_decide.lock().unwrap().clone();
                if let Some(h) = hook.filter(|_| decide) {
                    h(self.group, "").await;
                }
                Ok(())
            }
        }
    }
    async fn moving(&self, ctx: ReqCtx, req: MoveReq) -> Result<MoveOut, RsmError> {
        let write = matches!(req, MoveReq::Write(_));
        match self.plan.pick() {
            FaultAction::DropBefore => Err(RsmError::Timeout),
            FaultAction::Late if write => {
                let (inner, wait) = (self.inner.clone(), self.plan.late_by());
                tokio::spawn(async move {
                    tokio::time::sleep(wait).await;
                    let _ = inner.moving(ctx, req).await;
                });
                Err(RsmError::Timeout)
            }
            FaultAction::DropAfter => {
                let _ = self.inner.moving(ctx, req).await;
                Err(RsmError::Timeout)
            }
            FaultAction::Duplicate if write => {
                let again = ReqCtx {
                    request_id: crate::util::uuidv7_bytes(),
                    ..ctx.clone()
                };
                let _ = self.inner.moving(ctx, req.clone()).await;
                self.inner.moving(again, req).await
            }
            _ => self.inner.moving(ctx, req).await,
        }
    }
    async fn partitions_at(
        &self,
        ctx: ReqCtx,
        pids: Vec<u64>,
    ) -> Result<Vec<PartitionAt>, RsmError> {
        self.inner.partitions_at(ctx, pids).await
    }
    async fn timers_apply(&self, ctx: ReqCtx, req: TimersReq) -> Result<TimersOut, RsmError> {
        self.inner.timers_apply(ctx, req).await
    }
    async fn timer_peek(&self, ctx: ReqCtx, req: TimerPeekReq) -> Result<TimerReadOut, RsmError> {
        self.inner.timer_peek(ctx, req).await
    }
    async fn timers_list(&self, ctx: ReqCtx, req: TimersListReq) -> Result<TimerReadOut, RsmError> {
        self.inner.timers_list(ctx, req).await
    }
    async fn timers_count(
        &self,
        ctx: ReqCtx,
        req: TimersCountReq,
    ) -> Result<TimerReadOut, RsmError> {
        self.inner.timers_count(ctx, req).await
    }
    async fn timers_list_all(
        &self,
        ctx: ReqCtx,
        req: TimersAllReq,
    ) -> Result<TimerReadOut, RsmError> {
        self.inner.timers_list_all(ctx, req).await
    }
    async fn api(&self, ctx: ReqCtx, req: ApiReq) -> Result<ApiOut, RsmError> {
        if self.plan.take_api_refusal() {
            return Err(RsmError::Retry {
                leader_hint: Some("3".into()),
            });
        }
        self.inner.api(ctx, req).await
    }
    async fn raft_membership(&self, ctx: ReqCtx) -> Result<ApiOut, RsmError> {
        self.inner.raft_membership(ctx).await
    }
    async fn raft_change_membership(
        &self,
        ctx: ReqCtx,
        change: MembershipChange,
    ) -> Result<ApiOut, RsmError> {
        self.inner.raft_change_membership(ctx, change).await
    }
    fn health(&self) -> RaftHealth {
        let mut h = self.inner.health();
        let only = *self.plan.leads_only.lock().unwrap();
        if only.is_some_and(|g| g != self.group) {
            h.role = "follower".into();
        }
        h
    }
    fn leads(&self, tenant: &str) -> bool {
        self.inner.leads(tenant)
    }
    fn leader_node(&self, tenant: &str) -> Option<u64> {
        self.inner.leader_node(tenant)
    }
    fn group_leader(&self) -> Option<u64> {
        self.inner.group_leader()
    }
    fn prometheus(&self) -> String {
        self.inner.prometheus()
    }
    fn dlq_depth_by_queue(&self) -> Vec<(String, String, i64)> {
        self.inner.dlq_depth_by_queue()
    }
    fn notifier(&self) -> Option<&Arc<crate::notify::Notifier>> {
        self.inner.notifier()
    }
    fn cluster_id(&self) -> Option<String> {
        self.inner.cluster_id()
    }
    async fn hand_off_leadership(&self, wait: Duration) {
        self.inner.hand_off_leadership(wait).await
    }
    fn members(&self) -> Option<ClusterMembers> {
        self.inner.members()
    }
    fn ephemeral_control(&self) -> Option<EphControl> {
        self.inner.ephemeral_control()
    }
    fn kv_control(&self) -> Option<KvControl> {
        self.inner.kv_control()
    }
}

// ---------------------------------------------------------------------------
// Test cluster & API helpers
// ---------------------------------------------------------------------------

pub(super) fn scratch(tag: &str) -> PathBuf {
    std::env::set_var("QUEEN_RAFT_MAP_BYTES", (256usize << 20).to_string());
    let dir = std::env::temp_dir().join(format!(
        "queen-rsm-cross-sim-{tag}-{}-{}",
        std::process::id(),
        SEQ.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("scratch dir");
    dir
}

fn build_ctx(dir: &Path) -> RsmBuildCtx {
    RsmBuildCtx {
        data_dir: dir.display().to_string(),
        notifier: crate::notify::Notifier::new(false),
        disk_high_pct: 99.0,
        disk_low_pct: 98.0,
    }
}

pub(super) fn ctx_ms(ms: u64) -> ReqCtx {
    ReqCtx::new(TENANT, Deadline::after(Duration::from_millis(ms)))
}

fn ctx() -> ReqCtx {
    ctx_ms(10_000)
}

pub(super) async fn open_groups(
    dir: &Path,
    cache_override: Option<(bool, u64)>,
) -> Vec<Arc<RaftFacade>> {
    open_groups_with(dir, cache_override, 0).await
}

/// [`open_groups`], their maintenance (which deletes, a chunk a turn, what a
/// drop left) every `maintenance_ms`; 0: never.
pub(super) async fn open_groups_with(
    dir: &Path,
    cache_override: Option<(bool, u64)>,
    maintenance_ms: u64,
) -> Vec<Arc<RaftFacade>> {
    let pins = Arc::new(HashMap::new());
    let mut groups = Vec::new();
    for g in 0..TENANT_GROUPS + NS_GROUPS {
        let batcher = BatcherConfig {
            maintenance_every_ms: maintenance_ms,
            ..BatcherConfig::from_env()
        };
        let prev = TEST_CACHE.with(|c| c.replace(cache_override));
        let opened = RaftFacade::open_group_for_test(
            &build_ctx(dir),
            batcher,
            placement_with(g, TENANT_GROUPS, NS_GROUPS, &pins),
            group_place(g, TENANT_GROUPS, &pins),
        );
        TEST_CACHE.with(|c| c.set(prev));
        let f = opened.unwrap_or_else(|e| panic!("open group {g}: {e}"));
        groups.push(Arc::new(f));
    }
    let end = Instant::now() + Duration::from_secs(20);
    for (g, f) in groups.iter().enumerate() {
        while !f.cluster_allows(crate::rsm::effect::VERSION_9) {
            assert!(Instant::now() < end, "group {g} never reached version 9");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
    groups
}

pub(super) fn faulty_router(groups: &[Arc<RaftFacade>], plan: &Arc<FaultPlan>) -> GroupRouter {
    GroupRouter::with_namespaces(
        groups
            .iter()
            .enumerate()
            .map(|(g, f)| FaultyRsm::wrap(g, f.clone(), plan.clone()))
            .collect(),
        TENANT_GROUPS,
        HashMap::new(),
    )
}

pub(super) fn clean_router(groups: &[Arc<RaftFacade>]) -> GroupRouter {
    GroupRouter::with_namespaces(
        groups.iter().map(|f| f.clone() as Arc<dyn Rsm>).collect(),
        TENANT_GROUPS,
        HashMap::new(),
    )
}

pub(super) async fn close_groups(groups: Vec<Arc<RaftFacade>>) {
    for f in groups {
        let mut f = f;
        let end = Instant::now() + Duration::from_secs(10);
        let f = loop {
            match Arc::try_unwrap(f) {
                Ok(f) => break f,
                // A step's forget runs after its answer
                // (`GroupRouter::forget_step_later`) and holds its group a
                // moment longer.
                Err(back) => {
                    assert!(Instant::now() < end, "a group facade is still shared");
                    f = back;
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            }
        };
        f.shutdown().await;
    }
}

pub(super) fn parse(s: &str) -> Value {
    serde_json::from_str(s).unwrap_or_else(|e| panic!("json {s}: {e}"))
}

/// One admin call, sent again while the answer is "not the leader" or "no
/// leader", as a client does with that 503: right after a start, and after a
/// forced hand-off, the node called can be one that has just lost
/// leadership. Any other failure panics; so does a refusal that lasts 30 s.
async fn api(r: &dyn Rsm, method: &str, path: &str, body: Value) -> (u16, Value) {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let sent = r
            .api(
                ctx(),
                ApiReq {
                    method: method.into(),
                    path: path.into(),
                    query: None,
                    body: if body.is_null() {
                        Vec::new()
                    } else {
                        body.to_string().into_bytes()
                    },
                },
            )
            .await;
        match sent {
            Ok(out) => return (out.status, parse(&out.body)),
            Err(RsmError::Retry { .. } | RsmError::NoLeader) if Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            Err(e) => panic!("{method} {path}: {e}"),
        }
    }
}

pub(super) async fn place(r: &dyn Rsm, ns: &str, group: usize) {
    let (st, body) = api(
        r,
        "PUT",
        &format!("/api/v1/namespaces/{ns}"),
        json!({ "group": group }),
    )
    .await;
    assert!(st < 300, "place {ns} in {group}: {st} {body}");
}

pub(super) async fn configure(r: &dyn Rsm, queue: &str, ns: &str) {
    let (st, body) = api(
        r,
        "POST",
        "/api/v1/configure",
        json!({"queue": queue, "namespace": ns}),
    )
    .await;
    assert!(st < 300, "configure {queue} into {ns}: {st} {body}");
}

async fn kv_put(r: &dyn Rsm, ns: &str, key: &str, value: Value) {
    let out = r
        .kv(
            ctx(),
            KvReq {
                ops: vec![json!({"op":"put","ns":ns,"key":key,"value":value,"ttlSeconds":3600})],
            },
        )
        .await
        .unwrap_or_else(|e| panic!("kv_put {ns}/{key}: {e:?}"));
    assert_eq!(out.results[0]["applied"], true, "{:?}", out.results);
}

pub(super) async fn kv_get(r: &dyn Rsm, ns: &str, key: &str) -> Value {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        match r
            .kv(
                ctx(),
                KvReq {
                    ops: vec![json!({"op":"get","ns":ns,"key":key})],
                },
            )
            .await
        {
            Ok(out) => return out.results.into_iter().next().unwrap_or(Value::Null),
            Err(KvFailure::Rsm(RsmError::Retry { .. } | RsmError::NoLeader))
                if Instant::now() < deadline =>
            {
                tokio::time::sleep(Duration::from_millis(80)).await;
            }
            Err(e) => panic!("kv_get {ns}/{key}: {e:?}"),
        }
    }
}

pub(super) async fn kv_prefix(r: &dyn Rsm, ns: &str, prefix: &str) -> Vec<Value> {
    let out = r
        .kv(
            ctx(),
            KvReq {
                ops: vec![json!({"op":"getPrefix","ns":ns,"prefix":prefix,"limit":100})],
            },
        )
        .await
        .unwrap_or_else(|e| panic!("kv_prefix {ns}/{prefix}: {e:?}"));
    out.results[0]["rows"]
        .as_array()
        .cloned()
        .unwrap_or_default()
}

fn item(queue: &str, n: u64, txn: &str) -> Value {
    json!({"queue": queue, "partition": "p0", "payload": {"n": n}, "transactionId": txn})
}

pub(super) async fn push(r: &dyn Rsm, items: Value) -> Vec<Value> {
    let deadline = Instant::now() + Duration::from_secs(10);
    let raw = json!({ "items": items }).to_string().into_bytes();
    loop {
        match r.push(ctx(), PushReq { raw: raw.clone() }).await {
            Ok(out) => return parse(&out.body).as_array().expect("push array").clone(),
            Err(RsmError::Retry { .. } | RsmError::NoLeader) if Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(80)).await;
            }
            Err(e) => panic!("push: {e:?}"),
        }
    }
}

async fn pop(r: &dyn Rsm, queue: &str, lease_seconds: Option<i32>) -> Value {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let mut opts = crate::rsm::facade::PopOptions::default();
        if let Some(s) = lease_seconds {
            opts.lease_seconds = s;
        }
        match r
            .pop_wildcard(
                ctx(),
                PopReq {
                    queue: queue.into(),
                    group: None,
                    batch: 1,
                    auto_ack: false,
                    wait: false,
                    timeout_ms: 500,
                    options: opts,
                },
            )
            .await
        {
            Ok(out) => {
                if out.empty {
                    return Value::Null;
                }
                return parse(&out.body);
            }
            Err(RsmError::Retry { .. } | RsmError::NoLeader) if Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(80)).await;
            }
            Err(e) => panic!("pop: {e:?}"),
        }
    }
}

/// Drain every available message from `queue` using `auto_ack: true` so a
/// single-partition queue doesn't stop after leasing its first message.
pub(super) async fn pop_drain(r: &dyn Rsm, queue: &str) -> Vec<Value> {
    let mut all = Vec::new();
    loop {
        let out = r
            .pop_wildcard(
                ctx(),
                PopReq {
                    queue: queue.into(),
                    group: None,
                    batch: 100,
                    auto_ack: true,
                    wait: false,
                    timeout_ms: 500,
                    options: Default::default(),
                },
            )
            .await
            .expect("pop_drain");
        if out.empty {
            break;
        }
        let body = parse(&out.body);
        let msgs = body["messages"].as_array().cloned().unwrap_or_default();
        if msgs.is_empty() {
            break;
        }
        all.extend(msgs);
    }
    all
}

pub(super) fn ack_op(txn: &str, popped: &Value) -> Value {
    json!({
        "type": "ack",
        "transactionId": txn,
        "partitionId": popped["partitionId"],
        "leaseId": popped["leaseId"],
        "status": "completed",
    })
}

/// Try listing every key under `prefix` in `queen-cross` on group `g` for `tenant`.
async fn try_cross_keys(g: &dyn Rsm, tenant: &str, prefix: &str) -> Result<Vec<String>, KvFailure> {
    let body = g
        .kv_list(
            ReqCtx::new(tenant, Deadline::after(Duration::from_secs(10))),
            KvListReq {
                namespace: CROSS_KV_NS.into(),
                prefix: prefix.into(),
                after: None,
                limit: Some(1000),
                keys_only: true,
                include_expired: false,
            },
        )
        .await?;
    Ok(parse(&body)["rows"]
        .as_array()
        .map(|a| {
            a.iter()
                .filter_map(|r| r.get("key").and_then(Value::as_str).map(str::to_string))
                .collect()
        })
        .unwrap_or_default())
}

/// List every key under `prefix` in `queen-cross` on group `g` for `tenant`,
/// retrying transient `Retry { leader_hint }` / `NoLeader` replies after a handoff.
async fn cross_keys(g: &dyn Rsm, tenant: &str, prefix: &str) -> Vec<String> {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        match try_cross_keys(g, tenant, prefix).await {
            Ok(ks) => return ks,
            Err(KvFailure::Rsm(RsmError::Retry { .. } | RsmError::NoLeader))
                if Instant::now() < deadline =>
            {
                tokio::time::sleep(Duration::from_millis(80)).await;
            }
            Err(e) => panic!("kv_list queen-cross: {e:?}"),
        }
    }
}

/// Drain every prepared step across all groups by running the clean resolver
/// until every step's deadline passes and all active parts (`p/*`), KV holds
/// (`h/*`), and cursor pins (`a/*`) are gone. When `strict_decisions` is true
/// (no dropped `CrossForget` / `CrossFinish` replies), also asserts zero
/// lingering `d/*` decision rows (when `CrossForget` itself fails, `nsroute.rs`
/// intentionally falls back to `d/*`'s 7-day expiry).
pub(super) async fn settle_all_steps(
    groups: &[Arc<RaftFacade>],
    resolver: &GroupRouter,
    wait: Duration,
    strict_decisions: bool,
) {
    let end = Instant::now() + wait;
    loop {
        let _ = resolver.resolve_cross_steps().await;
        let mut leftover = Vec::new();
        for (gi, g) in groups.iter().enumerate() {
            let mut checks: Vec<(&str, &str)> = vec![
                (CROSS_INDEX_TENANT, "p/"),
                (CROSS_INDEX_TENANT, "a/"),
                (TENANT, "p/"),
                (TENANT, "h/"),
            ];
            if strict_decisions {
                checks.push((TENANT, "d/"));
            }
            for (tenant, prefix) in checks {
                let ks = cross_keys(&**g, tenant, prefix).await;
                if !ks.is_empty() {
                    leftover.push((gi, tenant, prefix, ks));
                }
            }
        }
        if leftover.is_empty() {
            return;
        }
        assert!(
            Instant::now() < end,
            "leaked queen-cross rows after quiescence: {leftover:?}"
        );
        tokio::time::sleep(Duration::from_millis(120)).await;
    }
}

// ---------------------------------------------------------------------------
// Test 1: Seeded KV conservation & no torn reads under 2PC faults + cancels
// ---------------------------------------------------------------------------

#[tokio::test]
async fn sim_kv_conservation_and_no_torn_reads_under_faults() {
    let run_seeds = seeds(&[0x51A0_0001, 0x51A0_0002, 0x51A0_0003]);
    let accounts: [(&str, &str); 6] = [
        ("core", "a0"),
        ("core", "a1"),
        ("billing", "b0"),
        ("billing", "b1"),
        ("shipping", "s0"),
        ("shipping", "s1"),
    ];
    const INIT_BAL: i64 = 100;
    const EXPECTED_TOTAL: i64 = INIT_BAL * 6;

    for seed in run_seeds {
        let dir = scratch(&format!("kv-{seed:x}"));
        let groups = open_groups(&dir, None).await;
        let clean = Arc::new(clean_router(&groups));
        place(&*clean, "billing", 1).await;
        place(&*clean, "shipping", 2).await;

        for (ns, k) in accounts {
            kv_put(&*clean, ns, k, json!(INIT_BAL)).await;
        }

        // Background resolver (every 250ms), matching production's
        // `spawn_cross_resolver` so abandoned/dropped steps settle live while
        // readers wait on held keys.
        let stop_res = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let res_router = clean.clone();
        let res_stop = stop_res.clone();
        let res_task = tokio::spawn(async move {
            while !res_stop.load(Ordering::Relaxed) {
                let _ = res_router.resolve_cross_steps().await;
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
        });

        // 12% drop-before, 12% drop-after-commit, 12% duplicate on cross RPCs.
        let plan = FaultPlan::new(seed, 120, 120, 120);
        let faulty = faulty_router(&groups, &plan);
        let mut rng = Rng(seed);
        let mut committed = 0u64;
        let mut aborted_or_err = 0u64;

        for step_idx in 0..24 {
            // Pick 2 distinct accounts (usually across different namespaces/groups).
            let src_i = rng.below(accounts.len());
            let mut dst_i = rng.below(accounts.len());
            if dst_i == src_i {
                dst_i = (dst_i + 1) % accounts.len();
            }
            let (s_ns, s_k) = accounts[src_i];
            let (d_ns, d_k) = accounts[dst_i];

            let (s_row, d_row) = (
                kv_get(&*clean, s_ns, s_k).await,
                kv_get(&*clean, d_ns, d_k).await,
            );
            let s_bal = s_row["value"].as_i64().expect("src balance");
            let s_ver = s_row["version"].as_u64().expect("src ver");
            let d_bal = d_row["value"].as_i64().expect("dst balance");
            let d_ver = d_row["version"].as_u64().expect("dst ver");

            let delta = 1 + (rng.below(15) as i64).min(s_bal.max(1) - 1).max(0);
            if s_bal < delta {
                continue;
            }

            // Include a 3rd namespace KV read inside ~half of steps to exercise
            // read holds (`h/<ns>/<key>`) alongside writes.
            let mut kv_ops = vec![
                json!({"op":"put","ns":s_ns,"key":s_k,"value":s_bal - delta,
                       "expect":s_ver,"required":true,"ttlSeconds":3600}),
                json!({"op":"put","ns":d_ns,"key":d_k,"value":d_bal + delta,
                       "expect":d_ver,"required":true,"ttlSeconds":3600}),
            ];
            let third = accounts[(src_i + dst_i + 1) % accounts.len()];
            if rng.chance(500) && third != (s_ns, s_k) && third != (d_ns, d_k) {
                kv_ops.push(json!({"op":"get","ns":third.0,"key":third.1}));
            }

            // Short client deadline (~180 ms) so any abandoned/dropped prepare
            // expires quickly (deadline + 5s grace) when settled.
            let body = json!({ "kv": kv_ops }).to_string().into_bytes();

            // Every 6th round: fire TWO conflicting steps + a concurrent reader
            // at the same time to stress fail-fast conflict handling & read holds.
            if step_idx % 6 == 0 {
                let body2 = json!({
                    "kv": [
                        {"op":"put","ns":d_ns,"key":d_k,"value":d_bal - 1,
                         "expect":d_ver,"required":true,"ttlSeconds":3600},
                        {"op":"put","ns":s_ns,"key":s_k,"value":s_bal + 1,
                         "expect":s_ver,"required":true,"ttlSeconds":3600},
                    ]
                })
                .to_string()
                .into_bytes();
                let f1 = faulty.transaction(ctx_ms(300), TxnReq { raw: body });
                let f2 = faulty.transaction(ctx_ms(300), TxnReq { raw: body2 });
                let reader = async {
                    let _ = clean
                        .kv(
                            ctx_ms(2000),
                            KvReq {
                                ops: vec![json!({"op":"get","ns":d_ns,"key":d_k})],
                            },
                        )
                        .await;
                };
                let (r1, r2, _) = tokio::join!(f1, f2, reader);
                for r in [r1, r2] {
                    match r {
                        Ok(o) if o.committed => committed += 1,
                        _ => aborted_or_err += 1,
                    }
                }
            } else if step_idx % 9 == 4 {
                // Simulate a coordinator dying mid-step by cancelling the future
                // after a short random delay (1..25 ms).
                let cut_ms = 1 + rng.below(25) as u64;
                let res = tokio::time::timeout(
                    Duration::from_millis(cut_ms),
                    faulty.transaction(ctx_ms(200), TxnReq { raw: body }),
                )
                .await;
                match res {
                    Ok(Ok(o)) if o.committed => committed += 1,
                    _ => aborted_or_err += 1,
                }
            } else {
                match faulty.transaction(ctx_ms(400), TxnReq { raw: body }).await {
                    Ok(o) if o.committed => committed += 1,
                    _ => aborted_or_err += 1,
                }
            }

            // Periodically settle stuck steps and verify exact conservation mid-run.
            if step_idx % 12 == 11 {
                plan.set_enabled(false);
                settle_all_steps(&groups, &clean, Duration::from_secs(12), false).await;
                let mut sum = 0i64;
                for (ns, k) in accounts {
                    sum += kv_get(&*clean, ns, k).await["value"]
                        .as_i64()
                        .expect("balance");
                }
                assert_eq!(
                    sum, EXPECTED_TOTAL,
                    "seed {seed:#x} mid-run conservation broken after step {step_idx}: sum={sum}"
                );
                plan.set_enabled(true);
            }
        }

        // Final quiescence: stop background loop and drain every step.
        stop_res.store(true, Ordering::Relaxed);
        let _ = res_task.await;
        plan.set_enabled(false);
        settle_all_steps(&groups, &clean, Duration::from_secs(12), false).await;

        let mut balances = Vec::new();
        let mut sum = 0i64;
        for (ns, k) in accounts {
            let b = kv_get(&*clean, ns, k).await["value"]
                .as_i64()
                .expect("final balance");
            assert!(b >= 0, "seed {seed:#x}: negative balance on {ns}/{k}: {b}");
            balances.push((ns, k, b));
            sum += b;
        }
        assert_eq!(
            sum, EXPECTED_TOTAL,
            "seed {seed:#x}: KV conservation broken! balances={balances:?}"
        );

        let st = plan.stats();
        assert!(
            st.prepares > 0 && st.finishes > 0,
            "seed {seed:#x}: no cross-steps ran: {st:?}"
        );
        assert!(
            st.drops_before + st.drops_after + st.duplicates > 0,
            "seed {seed:#x}: no faults injected: {st:?}"
        );
        assert!(
            committed > 0 && aborted_or_err > 0,
            "seed {seed:#x}: expected both commits ({committed}) and aborts/errs ({aborted_or_err})"
        );

        drop(faulty);
        drop(clean);
        close_groups(groups).await;
        let _ = std::fs::remove_dir_all(&dir);
    }
}

// ---------------------------------------------------------------------------
// Test 2: Deterministic torn-finish window (Group 1 finished, Group 2 paused)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn sim_torn_finish_window_blocks_readers_and_preserves_conservation() {
    let dir = scratch("torn-finish");
    let groups = open_groups(&dir, None).await;
    let clean = clean_router(&groups);
    place(&clean, "billing", 1).await;
    place(&clean, "shipping", 2).await;

    kv_put(&clean, "billing", "a", json!(100)).await;
    kv_put(&clean, "shipping", "b", json!(100)).await;

    let plan = FaultPlan::quiet(0x7024_F141);
    let gate = FinishPause::new(2);
    plan.set_finish_pause(Some(gate.clone()));
    let faulty = Arc::new(faulty_router(&groups, &plan));

    // Step moves 40 from billing/a (group 1) to shipping/b (group 2) and
    // inserts a brand-new key shipping/new_item.
    let step_router = faulty.clone();
    let step_task = tokio::spawn(async move {
        step_router
            .transaction(
                ctx(),
                TxnReq {
                    raw: json!({
                        "kv": [
                            {"op":"put","ns":"billing","key":"a","value":60,"ttlSeconds":3600},
                            {"op":"put","ns":"shipping","key":"b","value":140,"ttlSeconds":3600},
                            {"op":"put","ns":"shipping","key":"new_item","value":"fresh","ttlSeconds":3600},
                        ]
                    })
                    .to_string()
                    .into_bytes(),
                },
            )
            .await
    });

    // Wait until Group 2's CrossFinish is parked at the gate. By now the step
    // is DECIDED commit and Group 1 finishes immediately (`billing/a == 60`).
    gate.wait_arrived(Duration::from_secs(5)).await;
    let end = Instant::now() + Duration::from_secs(5);
    while kv_get(&clean, "billing", "a").await["value"] != 60 {
        assert!(
            Instant::now() < end,
            "group 1 never finished while group 2 paused"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    // 1. A competing cross-step touching held `shipping/b` MUST fail fast (no deadlock).
    let competing = clean
        .transaction(
            ctx_ms(1500),
            TxnReq {
                raw: json!({
                    "kv": [
                        {"op":"put","ns":"billing","key":"other","value":1,"ttlSeconds":3600},
                        {"op":"put","ns":"shipping","key":"b","value":999,"ttlSeconds":3600},
                    ]
                })
                .to_string()
                .into_bytes(),
            },
        )
        .await
        .expect("competing step answers");
    assert!(
        !competing.committed,
        "competing step must fail fast against held key: {}",
        competing.body
    );

    // 2. Concurrent readers of held `shipping/b` and inserted `shipping/new_*`
    //    MUST wait (never observe torn `100` or empty prefix) until Group 2 finishes.
    let g2_read = groups[2].clone();
    let get_task = tokio::spawn(async move { kv_get(&*g2_read, "shipping", "b").await });
    let g2_pref = groups[2].clone();
    let pref_task = tokio::spawn(async move { kv_prefix(&*g2_pref, "shipping", "new_").await });

    tokio::time::sleep(Duration::from_millis(120)).await;
    assert!(
        !get_task.is_finished(),
        "get(shipping/b) returned early while Group 2's CrossFinish was paused!"
    );
    assert!(
        !pref_task.is_finished(),
        "getPrefix(shipping/new_) returned early while inserted key was held!"
    );

    // Release Group 2's CrossFinish: the step completes and both waiting readers
    // wake and observe the post-commit state (conservation: 60 + 140 == 200).
    gate.release();
    let out = step_task.await.expect("join step").expect("step ok");
    assert!(out.committed, "{}", out.body);

    let b_seen = get_task.await.expect("join get");
    assert_eq!(b_seen["value"], 140, "reader saw torn value: {b_seen}");
    let pref_seen = pref_task.await.expect("join prefix");
    assert_eq!(
        pref_seen.len(),
        1,
        "prefix missed inserted key: {pref_seen:?}"
    );
    assert_eq!(pref_seen[0]["key"], "new_item");
    assert_eq!(pref_seen[0]["value"], "fresh");
    assert_eq!(plan.stats().pauses, 1);

    settle_all_steps(&groups, &clean, Duration::from_secs(10), true).await;

    drop(faulty);
    drop(clean);
    close_groups(groups).await;
    let _ = std::fs::remove_dir_all(&dir);
}

// ---------------------------------------------------------------------------
// Test 3: 3-group Ack (group 1) → Push (group 2) → KV ledger (group 0) under faults
// ---------------------------------------------------------------------------

#[tokio::test]
async fn sim_ack_push_kv_atomicity_under_faults() {
    let run_seeds = seeds(&[0xAC40_0001, 0xAC40_0002]);
    const TOTAL_MSGS: u64 = 16;

    for seed in run_seeds {
        let dir = scratch(&format!("ack-{seed:x}"));
        let groups = open_groups(&dir, None).await;
        let clean = clean_router(&groups);
        place(&clean, "billing", 1).await;
        place(&clean, "shipping", 2).await;
        configure(&clean, "billing.in", "billing").await;
        configure(&clean, "shipping.out", "shipping").await;

        let items: Vec<Value> = (0..TOTAL_MSGS)
            .map(|i| item("billing.in", i, &format!("in-{i}")))
            .collect();
        push(&clean, json!(items)).await;

        // Inject real 2PC faults on every phase.
        let plan = FaultPlan::new(seed, 120, 120, 120);
        let faulty = faulty_router(&groups, &plan);
        let mut rng = Rng(seed);
        let mut attempts = 0u64;
        let mut confirmed_commits = 0u64;

        // Run randomized faulted attempts until all messages are processed or
        // cap reached, on a slow machine until one is confirmed at least, with
        // more time for each then. Use short leases (1s) so aborted steps
        // release promptly.
        let mut processed_hint = BTreeSet::new();
        let began = std::time::Instant::now();
        while processed_hint.len() < TOTAL_MSGS as usize
            && (attempts < 80
                || (confirmed_commits == 0 && began.elapsed() < Duration::from_secs(60)))
        {
            attempts += 1;
            let got = pop(&clean, "billing.in", Some(1)).await;
            if got.is_null() {
                // Either a prepared step holds the partition or leases need to expire.
                plan.set_enabled(false);
                let _ = clean.resolve_cross_steps().await;
                plan.set_enabled(true);
                tokio::time::sleep(Duration::from_millis(250)).await;
                continue;
            }
            let txn_id = got["messages"][0]["transactionId"]
                .as_str()
                .expect("txn id")
                .to_string();
            let n = got["messages"][0]["data"]["n"].as_u64().expect("n");

            // 3-group atomic step:
            // - group 1: ack `in-{n}`
            // - group 2: push `out-{n}` to `shipping.out`
            // - group 0: record KV marker `done/{n}`
            let body = json!({
                "operations": [
                    ack_op(&txn_id, &got),
                    {"type": "push", "items": [item("shipping.out", n, &format!("out-{n}"))]},
                ],
                "kv": [
                    {"op":"put","ns":"ledger","key":format!("done/{n}"),"value":n,"ttlSeconds":3600},
                ],
            })
            .to_string()
            .into_bytes();

            let res = if rng.chance(150) {
                // Cancel mid-step to force resolver recovery of pinned cursor.
                let cut_ms = 2 + rng.below(20) as u64;
                match tokio::time::timeout(
                    Duration::from_millis(cut_ms),
                    faulty.transaction(ctx_ms(200), TxnReq { raw: body }),
                )
                .await
                {
                    Ok(r) => r,
                    Err(_) => Err(RsmError::Timeout),
                }
            } else {
                let ms = if attempts <= 80 { 400 } else { 5_000 };
                faulty.transaction(ctx_ms(ms), TxnReq { raw: body }).await
            };

            if let Ok(o) = res {
                if o.committed {
                    confirmed_commits += 1;
                    processed_hint.insert(n);
                }
            }

            if attempts % 10 == 0 {
                plan.set_enabled(false);
                let _ = clean.resolve_cross_steps().await;
                plan.set_enabled(true);
            }
        }

        // Quiesce every prepared step (including any whose router was cancelled
        // or whose CrossFinish dropped after commit).
        plan.set_enabled(false);
        settle_all_steps(&groups, &clean, Duration::from_secs(12), false).await;
        // Let any aborted 1s lease expire so remaining un-acked inputs become visible.
        tokio::time::sleep(Duration::from_millis(1200)).await;

        // 1. Collect every message in `shipping.out` (group 2): must have NO duplicates.
        let mut out_seen = BTreeSet::new();
        for msg in pop_drain(&clean, "shipping.out").await {
            let n = msg["data"]["n"].as_u64().expect("out n");
            assert!(
                out_seen.insert(n),
                "seed {seed:#x}: duplicate pushed message out-{n} in shipping.out!"
            );
        }

        // 2. Collect every KV ledger entry `done/*` (group 0).
        let mut kv_seen = BTreeSet::new();
        for entry in kv_prefix(&clean, "ledger", "done/").await {
            let n = entry["value"].as_u64().expect("ledger n");
            kv_seen.insert(n);
        }

        // 3. Collect every remaining un-acked message in `billing.in` (group 1).
        let mut in_remaining = BTreeSet::new();
        for msg in pop_drain(&clean, "billing.in").await {
            let n = msg["data"]["n"].as_u64().expect("in n");
            assert!(
                in_remaining.insert(n),
                "seed {seed:#x}: duplicate message in-{n} popped from billing.in"
            );
        }

        // ATOMICITY INVARIANTS:
        // (a) shipping.out set == KV ledger set (all-or-nothing across group 2 & group 0)
        assert_eq!(
            out_seen, kv_seen,
            "seed {seed:#x}: torn commit between shipping.out ({out_seen:?}) and ledger ({kv_seen:?})"
        );
        // (b) ZERO overlap between committed outputs and remaining inputs (no redelivery of acked msgs!)
        let redelivered: Vec<u64> = out_seen.intersection(&in_remaining).copied().collect();
        assert!(
            redelivered.is_empty(),
            "seed {seed:#x}: acked messages were redelivered! {redelivered:?}"
        );
        // A step that was confirmed is there.
        assert!(
            processed_hint.is_subset(&out_seen),
            "seed {seed:#x}: confirmed {processed_hint:?}, committed {out_seen:?}"
        );
        // (c) Union equals 0..TOTAL_MSGS (zero lost messages!)
        let union: BTreeSet<u64> = out_seen.union(&in_remaining).copied().collect();
        let all: BTreeSet<u64> = (0..TOTAL_MSGS).collect();
        assert_eq!(
            union, all,
            "seed {seed:#x}: lost messages! out={out_seen:?}, remaining={in_remaining:?}"
        );
        assert!(
            confirmed_commits > 0 && !out_seen.is_empty(),
            "seed {seed:#x}: expected commits (confirmed={confirmed_commits}, out={})",
            out_seen.len()
        );
        let st = plan.stats();
        assert!(
            st.drops_before + st.drops_after + st.duplicates > 0,
            "seed {seed:#x}: expected faults injected: {st:?}"
        );

        drop(faulty);
        drop(clean);
        close_groups(groups).await;
        let _ = std::fs::remove_dir_all(&dir);
    }
}

// ---------------------------------------------------------------------------
// Test 4: Phase 5 differential oracle (cache=false vs. cache=true, 1 byte)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn sim_phase5_cache_differential_across_namespaces() {
    let seed = seeds(&[0xCA0E_5501])[0];
    let dir_off = scratch("diff-cache-off");
    let dir_on = scratch("diff-cache-on");

    let groups_off = open_groups(&dir_off, Some((false, 0))).await;
    let groups_on = open_groups(&dir_on, Some((true, 1))).await;
    let r_off = clean_router(&groups_off);
    let r_on = clean_router(&groups_on);

    for r in [&r_off, &r_on] {
        place(r, "billing", 1).await;
        place(r, "shipping", 2).await;
        configure(r, "billing.q", "billing").await;
        configure(r, "shipping.q", "shipping").await;
    }

    let mut rng = Rng(seed);
    let nss = ["core", "billing", "shipping"];

    // Run identical seeded workload across both routers: KV puts/deletes/reads,
    // pushes, pops, acks, and cross-namespace steps (commits & precondition aborts),
    // pausing periodically so the 250ms checkpointer flushes & trims the 1-byte cache.
    for round in 0..30u64 {
        let ns1 = nss[rng.below(nss.len())];
        let ns2 = nss[(rng.below(nss.len() - 1) + 1 + nss.iter().position(|x| *x == ns1).unwrap())
            % nss.len()];
        let k1 = format!("k{}", rng.below(12));
        let k2 = format!("k{}", rng.below(12));

        // 1. Plain KV puts & occasional deletes.
        if rng.chance(250) {
            for r in [&r_off, &r_on] {
                let _ = r
                    .kv(
                        ctx(),
                        KvReq {
                            ops: vec![json!({"op":"delete","ns":ns1,"key":k1})],
                        },
                    )
                    .await
                    .expect("del");
            }
        } else {
            let val = json!({"round": round, "pad": "x".repeat(40)});
            for r in [&r_off, &r_on] {
                kv_put(r, ns1, &k1, val.clone()).await;
            }
        }

        // 2. Push to billing.q and cross-step ack + push + KV.
        let m = item("billing.q", round, &format!("d-{round}"));
        for r in [&r_off, &r_on] {
            push(r, json!([m.clone()])).await;
        }
        let p_off = pop(&r_off, "billing.q", Some(30)).await;
        let p_on = pop(&r_on, "billing.q", Some(30)).await;
        assert_eq!(
            p_off["messages"][0]["transactionId"], p_on["messages"][0]["transactionId"],
            "round {round}: popped different message"
        );

        let should_fail = rng.chance(250);
        let mk_body = |popped: &Value| {
            let mut kv_ops = vec![
                json!({"op":"put","ns":ns1,"key":k1,"value":round,"ttlSeconds":3600}),
                json!({"op":"put","ns":ns2,"key":k2,"value":round + 100,"ttlSeconds":3600}),
            ];
            if should_fail {
                kv_ops[1]["expect"] = json!(999_999u64);
                kv_ops[1]["required"] = json!(true);
            }
            json!({
                "operations": [
                    ack_op(&format!("d-{round}"), popped),
                    {"type": "push", "items": [item("shipping.q", round, &format!("s-{round}"))]},
                ],
                "kv": kv_ops,
            })
            .to_string()
            .into_bytes()
        };
        let o_off = r_off
            .transaction(
                ctx(),
                TxnReq {
                    raw: mk_body(&p_off),
                },
            )
            .await
            .expect("txn off");
        let o_on = r_on
            .transaction(
                ctx(),
                TxnReq {
                    raw: mk_body(&p_on),
                },
            )
            .await
            .expect("txn on");
        assert_eq!(
            o_off.committed, o_on.committed,
            "round {round}: cache-off vs cache-on disagreed on commit!"
        );
        // If aborted, ack plainly so next round pops the next message cleanly.
        if !o_off.committed {
            for (r, p) in [(&r_off, &p_off), (&r_on, &p_on)] {
                let _ = r
                    .ack(
                        ctx(),
                        AckReq {
                            raw: json!({
                                "consumerGroup": "__QUEUE_MODE__",
                                "acknowledgments": [{
                                    "transactionId": format!("d-{round}"),
                                    "partitionId": p["partitionId"],
                                    "leaseId": p["leaseId"],
                                    "status": "completed",
                                }],
                            })
                            .to_string()
                            .into_bytes(),
                            queue: None,
                            group: String::new(),
                        },
                    )
                    .await
                    .expect("cleanup ack");
            }
        }

        // Every 6 rounds, let the 250ms checkpointer write a cut & evict the 1-byte cache.
        if round % 6 == 5 {
            tokio::time::sleep(Duration::from_millis(320)).await;
            for g in &groups_on {
                g.store_for_test().trim_cache();
            }
        }
    }

    // Compare every KV namespace snapshot, prefix scan, and output queue state.
    let mut snap_off = BTreeMap::new();
    let mut snap_on = BTreeMap::new();
    for ns in nss {
        for e in kv_prefix(&r_off, ns, "k").await {
            snap_off.insert(
                (ns.to_string(), e["key"].as_str().unwrap().to_string()),
                e["value"].clone(),
            );
        }
        for e in kv_prefix(&r_on, ns, "k").await {
            snap_on.insert(
                (ns.to_string(), e["key"].as_str().unwrap().to_string()),
                e["value"].clone(),
            );
        }
    }
    assert_eq!(
        snap_off, snap_on,
        "KV state diverged between cache=false and cache=true(1B)"
    );

    let q_off: Vec<Value> = pop_drain(&r_off, "shipping.q")
        .await
        .into_iter()
        .map(|m| m["transactionId"].clone())
        .collect();
    let q_on: Vec<Value> = pop_drain(&r_on, "shipping.q")
        .await
        .into_iter()
        .map(|m| m["transactionId"].clone())
        .collect();
    assert_eq!(
        q_off, q_on,
        "shipping.q contents diverged between cache=false and cache=true(1B)"
    );
    assert!(!q_off.is_empty(), "expected pushed messages in shipping.q");

    // Confirm the 1-byte cache actually evicted rows and took LMDB misses.
    let misses: u64 = groups_on
        .iter()
        .map(|g| StoreMetrics::get(&g.store_for_test().metrics().cache_misses))
        .sum();
    let evicted: u64 = groups_on
        .iter()
        .map(|g| StoreMetrics::get(&g.store_for_test().metrics().cache_evicted_rows))
        .sum();
    assert!(
        misses > 0 && evicted > 0,
        "Phase 5 cache was not exercised: misses={misses}, evicted={evicted}"
    );

    drop(r_off);
    drop(r_on);
    close_groups(groups_off).await;
    close_groups(groups_on).await;
    let _ = std::fs::remove_dir_all(&dir_off);
    let _ = std::fs::remove_dir_all(&dir_on);
}

/// The setup helper `api` sends a call again when the answer is "not the
/// leader", as a client does with that 503. Test 5 reached its configure
/// through a node that had just lost leadership (right after the start) and
/// the helper panicked on the first such answer (seen once in a whole Linux
/// run, 2026-12-18).
/// Two steps that push to the same partitions of two groups never land there
/// in opposite orders: a step holds the partitions it pushes to until its
/// finish in each group, so another step meanwhile votes no. Until 2026-12-20
/// nothing held them: with the first step finished in group 1 and paused
/// before its finish in group 2, a second step committed in both, and group 2
/// holds the two in the other order (Jepsen mv-logtxn-step: G0, a write
/// cycle).
#[tokio::test]
async fn a_step_holds_the_partitions_it_pushes_to_until_its_finish() {
    let dir = scratch("part-holds");
    let groups = open_groups(&dir, None).await;
    let clean = clean_router(&groups);
    place(&clean, "billing", 1).await;
    place(&clean, "shipping", 2).await;
    configure(&clean, "bills", "billing").await;
    configure(&clean, "ships", "shipping").await;
    let plan = FaultPlan::quiet(0x6070);
    let gate = FinishPause::new(2);
    plan.set_finish_pause(Some(gate.clone()));
    let faulty = Arc::new(faulty_router(&groups, &plan));
    let body = |tag: &str| {
        json!({"operations": [{"type": "push", "items": [
            {"queue": "bills", "partition": "p", "payload": {"t": tag}, "transactionId": format!("b-{tag}")},
            {"queue": "ships", "partition": "p", "payload": {"t": tag}, "transactionId": format!("s-{tag}")},
        ]}]})
        .to_string()
        .into_bytes()
    };
    let r = faulty.clone();
    let raw = body("A");
    let first = tokio::spawn(async move { r.transaction(ctx(), TxnReq { raw }).await });
    // A finished in group 1, and waits before its finish in group 2.
    gate.wait_arrived(Duration::from_secs(5)).await;
    let second = clean
        .transaction(ctx_ms(1500), TxnReq { raw: body("B") })
        .await
        .expect("the second step answers");
    assert!(
        !second.committed,
        "a step on partitions another step holds votes no: {}",
        second.body
    );
    gate.release();
    let first = first.await.expect("joined").expect("the first step");
    assert!(first.committed, "{}", first.body);
    let again = clean
        .transaction(ctx(), TxnReq { raw: body("B") })
        .await
        .expect("the second step again");
    assert!(again.committed, "{}", again.body);
    for q in ["bills", "ships"] {
        let order: Vec<String> = pop_drain(&clean, q)
            .await
            .iter()
            .map(|m| m["data"]["t"].as_str().unwrap_or("?").to_string())
            .collect();
        assert_eq!(order, ["A", "B"], "queue {q}");
    }
    drop(faulty);
    drop(clean);
    close_groups(groups).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A step whose part sets a consumer group's cursor that another step holds
/// votes no within a moment, and does not wait out its deadline: another
/// step's hold ends only when that step finishes, which can itself wait for
/// a cursor this step holds in another group. Until 2026-12-21 the part
/// waited for the cursor until its deadline (Jepsen mv-k-sub-txn-move: twelve
/// Kafka commits of one group's offsets over two sub-clusters, each holding
/// what another needed, answered after 30 s with `retry`, "no quorum-ack
/// lease; retry", although no fault was active).
#[tokio::test]
async fn a_step_does_not_wait_out_its_deadline_on_a_cursor_another_step_holds() {
    let dir = scratch("cursor-holds");
    let groups = open_groups(&dir, None).await;
    let clean = clean_router(&groups);
    place(&clean, "billing", 1).await;
    place(&clean, "shipping", 2).await;
    configure(&clean, "bills", "billing").await;
    configure(&clean, "ships", "shipping").await;
    push(
        &clean,
        json!([item("bills", 1, "b-1"), item("ships", 1, "s-1")]),
    )
    .await;
    let plan = FaultPlan::quiet(0x6073);
    let gate = FinishPause::new(2);
    plan.set_finish_pause(Some(gate.clone()));
    let faulty = Arc::new(faulty_router(&groups, &plan));
    // Group `g`'s cursors on both queues, as a Kafka commit of its offsets
    // sets them.
    let body = |offset: u64| {
        json!({"positions": [
            {"queue": "bills", "partition": "p0", "consumerGroup": "g", "offset": offset, "metadata": ""},
            {"queue": "ships", "partition": "p0", "consumerGroup": "g", "offset": offset, "metadata": ""},
        ]})
        .to_string()
        .into_bytes()
    };
    let r = faulty.clone();
    let raw = body(1);
    let first = tokio::spawn(async move { r.transaction(ctx(), TxnReq { raw }).await });
    // A finished in group 1, and holds its cursor in group 2 until its
    // finish there.
    gate.wait_arrived(Duration::from_secs(5)).await;
    let t0 = Instant::now();
    let second = clean
        .transaction(ctx_ms(3_000), TxnReq { raw: body(1) })
        .await;
    let took = t0.elapsed();
    let second = second.unwrap_or_else(|e| {
        panic!("the second step is not answered within its deadline ({took:?}): {e:?}")
    });
    let answer = parse(&second.body);
    assert!(!second.committed, "{answer}");
    assert_eq!(
        answer["reason"], "cross_vote_busy",
        "a definite transient vote, not a wait: {answer}"
    );
    assert!(
        answer["error"]
            .as_str()
            .is_some_and(|e| e.contains(" is held by ")),
        "{answer}"
    );
    assert!(
        took < Duration::from_millis(1_500),
        "answered after {took:?} of its 3 s deadline"
    );
    gate.release();
    let first = first.await.expect("joined").expect("the first step");
    assert!(first.committed, "{}", first.body);
    let again = clean
        .transaction(ctx(), TxnReq { raw: body(1) })
        .await
        .expect("the second step again");
    assert!(again.committed, "{}", again.body);
    settle_all_steps(&groups, &clean, Duration::from_secs(10), false).await;
    drop(faulty);
    drop(clean);
    close_groups(groups).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A plain push to a partition a step holds waits for that step's finish
/// there, as a write of a held key does. Until 2026-12-20 it landed between
/// the step's finishes in its two groups: after the step showed committed in
/// one, before it in the other (Jepsen mv-logtxn-step: G0-realtime).
#[tokio::test]
async fn a_plain_push_waits_for_the_step_that_holds_its_partition() {
    let dir = scratch("push-waits");
    let groups = open_groups(&dir, None).await;
    let clean = Arc::new(clean_router(&groups));
    place(&*clean, "billing", 1).await;
    place(&*clean, "shipping", 2).await;
    configure(&*clean, "bills", "billing").await;
    configure(&*clean, "ships", "shipping").await;
    let plan = FaultPlan::quiet(0x6071);
    let gate = FinishPause::new(2);
    plan.set_finish_pause(Some(gate.clone()));
    let faulty = Arc::new(faulty_router(&groups, &plan));
    let step = json!({"operations": [{"type": "push", "items": [
        {"queue": "bills", "partition": "p", "payload": {"t": "A"}, "transactionId": "b-A"},
        {"queue": "ships", "partition": "p", "payload": {"t": "A"}, "transactionId": "s-A"},
    ]}]})
    .to_string()
    .into_bytes();
    let r = faulty.clone();
    let first = tokio::spawn(async move { r.transaction(ctx(), TxnReq { raw: step }).await });
    // A finished in group 1, and waits before its finish in group 2.
    gate.wait_arrived(Duration::from_secs(5)).await;
    let push = |c: Arc<GroupRouter>, ms: u64| async move {
        c.push(
            ctx_ms(ms),
            PushReq {
                raw: json!({"items": [{"queue": "ships", "partition": "p",
                                       "payload": {"t": "P"}, "transactionId": "s-P"}]})
                .to_string()
                .into_bytes(),
            },
        )
        .await
    };
    // Held: it does not land (the caller is told to send it again).
    let held = push(clean.clone(), 500).await;
    assert!(
        !matches!(&held, Ok(o) if o.body.contains("queued")),
        "a push to a held partition lands before the step's finish: {held:?}"
    );
    gate.release();
    let first = first.await.expect("joined").expect("the step");
    assert!(first.committed, "{}", first.body);
    let plain = push(clean.clone(), 10_000).await.expect("the push");
    assert!(plain.body.contains("queued"), "{}", plain.body);
    let order: Vec<String> = pop_drain(&*clean, "ships")
        .await
        .iter()
        .map(|m| m["data"]["t"].as_str().unwrap_or("?").to_string())
        .collect();
    assert_eq!(order, ["A", "P"], "the push waited for the step's finish");
    drop(faulty);
    drop(clean);
    close_groups(groups).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A push over several partitions, one of them held by a step, is told what a
/// push to that partition alone is told (the test above): send it again, never
/// that a message is refused, which a client takes as final. Until 2026-12-22
/// it was answered `201` with the held partition's message as `error`, and
/// that message was lost. Sent again, the free partition's message is there
/// once, and the held one's after the step's.
#[tokio::test]
async fn a_push_of_several_partitions_is_sent_again_while_a_step_holds_one() {
    let dir = scratch("multipush-waits");
    let groups = open_groups(&dir, None).await;
    let clean = Arc::new(clean_router(&groups));
    place(&*clean, "billing", 1).await;
    place(&*clean, "shipping", 2).await;
    configure(&*clean, "bills", "billing").await;
    configure(&*clean, "ships", "shipping").await;
    let plan = FaultPlan::quiet(0x6073);
    let gate = FinishPause::new(2);
    plan.set_finish_pause(Some(gate.clone()));
    let faulty = Arc::new(faulty_router(&groups, &plan));
    let step = json!({"operations": [{"type": "push", "items": [
        {"queue": "bills", "partition": "p", "payload": {"t": "A"}, "transactionId": "b-A"},
        {"queue": "ships", "partition": "p", "payload": {"t": "A"}, "transactionId": "s-A"},
    ]}]})
    .to_string()
    .into_bytes();
    let r = faulty.clone();
    let first = tokio::spawn(async move { r.transaction(ctx(), TxnReq { raw: step }).await });
    gate.wait_arrived(Duration::from_secs(5)).await;
    let raw = json!({"items": [
        {"queue": "ships", "partition": "free", "payload": {"t": "F"}, "transactionId": "s-F"},
        {"queue": "ships", "partition": "p", "payload": {"t": "H"}, "transactionId": "s-H"},
    ]})
    .to_string()
    .into_bytes();
    let held = clean.push(ctx_ms(500), PushReq { raw: raw.clone() }).await;
    assert!(
        matches!(&held, Err(e) if e.code() == "retry"),
        "the push is to be sent again, as one to the held partition alone: {held:?}"
    );
    gate.release();
    let first = first.await.expect("joined").expect("the step");
    assert!(first.committed, "{}", first.body);
    let again = clean
        .push(ctx(), PushReq { raw })
        .await
        .expect("the push sent again");
    let v = parse(&again.body);
    assert_eq!(v[0]["status"], "duplicate", "written the first time: {v}");
    assert_eq!(v[1]["status"], "queued", "{v}");
    let mut by: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for m in pop_drain(&*clean, "ships").await {
        by.entry(m["partition"].as_str().unwrap_or("?").to_string())
            .or_default()
            .push(m["data"]["t"].as_str().unwrap_or("?").to_string());
    }
    assert_eq!(by["free"], ["F"]);
    assert_eq!(by["p"], ["A", "H"]);
    drop(faulty);
    drop(clean);
    close_groups(groups).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A push over queues of two groups, one of which gives no answer: the whole
/// push is told so, with what a push to that group's queue alone is told. Sent
/// again, it writes what is missing and nothing twice. Until 2026-12-22 that
/// group's messages were marked `error` under a `201`, which a client takes as
/// final: they were lost whenever a sub-cluster had no leader for a moment.
#[tokio::test]
async fn a_push_over_two_groups_is_sent_again_when_one_gives_no_answer() {
    let dir = scratch("push-two-groups");
    let groups = open_groups(&dir, None).await;
    let clean = clean_router(&groups);
    place(&clean, "billing", 1).await;
    place(&clean, "shipping", 2).await;
    configure(&clean, "bills", "billing").await;
    configure(&clean, "ships", "shipping").await;
    let plan = FaultPlan::quiet(0x6074);
    let faulty = faulty_router(&groups, &plan);
    let raw = |n: usize| {
        PushReq {
        raw: json!({"items": [
            {"queue": "bills", "partition": "p", "payload": {"n": n}, "transactionId": format!("b-{n}")},
            {"queue": "ships", "partition": "p", "payload": {"n": n}, "transactionId": format!("s-{n}")},
        ]})
        .to_string()
        .into_bytes(),
    }
    };
    let none = [
        RsmError::Retry { leader_hint: None },
        RsmError::NoLeader,
        RsmError::Overloaded { retry_after_s: 2 },
        RsmError::StorageFull,
        RsmError::Timeout,
        RsmError::InDoubt,
        RsmError::Internal("an answer nobody can read".into()),
    ];
    let rounds = none.len();
    for (n, e) in none.into_iter().enumerate() {
        plan.set_push_refused(Some((2, e.clone())));
        match faulty.push(ctx(), raw(n)).await {
            Err(got) => assert_eq!(got.code(), e.code()),
            Ok(out) => panic!("{}: answered {}", e.code(), out.body),
        }
        plan.set_push_refused(None);
        let v = parse(&faulty.push(ctx(), raw(n)).await.expect("sent again").body);
        assert_eq!(v[0]["status"], "duplicate", "{}: {v}", e.code());
        assert_eq!(v[1]["status"], "queued", "{}: {v}", e.code());
    }
    // What a group refuses for good stays that group's items' answer.
    let never = RsmError::Rejected {
        code: "bad_request".into(),
        message: "never".into(),
    };
    plan.set_push_refused(Some((2, never)));
    let out = faulty.push(ctx(), raw(rounds)).await.expect("answered");
    let v = parse(&out.body);
    assert_eq!(v[0]["status"], "queued", "{v}");
    assert_eq!(v[1]["status"], "error", "{v}");
    plan.set_push_refused(None);

    for (queue, want) in [("bills", rounds + 1), ("ships", rounds)] {
        let mut got: Vec<u64> = pop_drain(&clean, queue)
            .await
            .iter()
            .map(|m| m["data"]["n"].as_u64().expect("n"))
            .collect();
        got.sort_unstable();
        assert_eq!(got, (0..want as u64).collect::<Vec<_>>(), "{queue}");
    }
    drop(faulty);
    drop(clean);
    close_groups(groups).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A fetch of a partition a step holds is read once that step finished there,
/// as a read of a held key is: a step finishes in one group after the other,
/// and a fetch between the two read it half done. Until 2026-12-20 the fetch
/// answered at once, without the step's record, while the step's other group
/// already showed it.
#[tokio::test]
async fn a_fetch_waits_for_the_step_that_holds_its_partition() {
    let dir = scratch("fetch-waits");
    let groups = open_groups(&dir, None).await;
    let clean = Arc::new(clean_router(&groups));
    place(&*clean, "billing", 1).await;
    place(&*clean, "shipping", 2).await;
    configure(&*clean, "bills", "billing").await;
    configure(&*clean, "ships", "shipping").await;
    let plan = FaultPlan::quiet(0x6072);
    let gate = FinishPause::new(2);
    plan.set_finish_pause(Some(gate.clone()));
    let faulty = Arc::new(faulty_router(&groups, &plan));
    let step = json!({"operations": [{"type": "push", "items": [
        {"queue": "bills", "partition": "p", "payload": {"t": "A"}, "transactionId": "b-A"},
        {"queue": "ships", "partition": "p", "payload": {"t": "A"}, "transactionId": "s-A"},
    ]}]})
    .to_string()
    .into_bytes();
    let r = faulty.clone();
    let first = tokio::spawn(async move { r.transaction(ctx(), TxnReq { raw: step }).await });
    gate.wait_arrived(Duration::from_secs(5)).await;
    let fetch = |queue: &str, ms: u64| {
        let c = clean.clone();
        let entries = vec![RecordFetch {
            queue: queue.into(),
            partition: "p".into(),
            offset: 0,
            max_bytes: 1 << 20,
        }];
        async move { c.fetch_records(ctx_ms(ms), entries, 0, 1).await }
    };
    let records = |r: &Result<RecordsHeld, RsmError>| -> usize {
        r.as_ref()
            .map(|h| h.entries.iter().map(|e| e.records.len()).sum())
            .unwrap_or(0)
    };
    // Finished in group 1: its record is read there.
    assert_eq!(records(&fetch("bills", 2_000).await), 1);
    // Not yet in group 2: the fetch there does not answer without it.
    let half = fetch("ships", 500).await;
    assert!(
        half.is_err(),
        "a fetch of a held partition answered before the step finished there: {} records",
        records(&half)
    );
    gate.release();
    let first = first.await.expect("joined").expect("the step");
    assert!(first.committed, "{}", first.body);
    assert_eq!(records(&fetch("ships", 2_000).await), 1);
    drop(faulty);
    drop(clean);
    close_groups(groups).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// The decisions of the steps between two groups land in both, by the step
/// id: until 2026-12-20 the lowest group took every one, a raft commit each
/// on the caller's path.
#[tokio::test]
async fn the_decisions_of_steps_between_two_groups_spread_over_both() {
    let dir = scratch("deciders");
    let groups = open_groups(&dir, None).await;
    let clean = Arc::new(clean_router(&groups));
    place(&*clean, "billing", 1).await;
    let plan = FaultPlan::quiet(11);
    let faulty = faulty_router(&groups, &plan);
    for i in 0..40 {
        let body = json!({"kv": [
            {"op": "put", "ns": "core", "key": format!("a{i}"), "value": i, "forever": true},
            {"op": "put", "ns": "billing", "key": format!("b{i}"), "value": i, "forever": true},
        ]})
        .to_string()
        .into_bytes();
        let out = faulty
            .transaction(ctx(), TxnReq { raw: body })
            .await
            .expect("a step");
        assert!(out.committed, "{}", out.body);
    }
    let st = plan.stats();
    assert_eq!(st.decides, 40, "{st:?}");
    // `core` lives in the tenant's group (0, one tenant group), `billing` in 1.
    for g in [0usize, 1] {
        let n = st.decides_in.get(&g).copied().unwrap_or(0);
        assert!(
            (8..=32).contains(&n),
            "group {g} took {n} of 40 decisions: {st:?}"
        );
    }
    drop(faulty);
    drop(clean);
    close_groups(groups).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A step answers once every part finished: forgetting its decision comes
/// after the answer, not before it. Until 2026-12-20 the forget was the fourth
/// commit in a row on the caller's path.
#[tokio::test]
async fn a_finished_step_answers_before_its_decision_is_forgotten() {
    let dir = scratch("forget-later");
    let groups = open_groups(&dir, None).await;
    let clean = Arc::new(clean_router(&groups));
    place(&*clean, "billing", 1).await;
    kv_put(&*clean, "core", "a", json!(1)).await;
    kv_put(&*clean, "billing", "b", json!(1)).await;
    let plan = FaultPlan::quiet(7);
    plan.set_forget_delay(Some(Duration::from_secs(3)));
    let faulty = faulty_router(&groups, &plan);
    let body = json!({"kv": [
        {"op": "put", "ns": "core", "key": "a", "value": 2, "forever": true},
        {"op": "put", "ns": "billing", "key": "b", "value": 2, "forever": true},
    ]})
    .to_string()
    .into_bytes();
    let t0 = Instant::now();
    let out = faulty
        .transaction(ctx(), TxnReq { raw: body })
        .await
        .expect("a step");
    let took = t0.elapsed();
    assert!(out.committed, "{}", out.body);
    assert!(
        took < Duration::from_secs(2),
        "the step answered in {took:?}, its forget takes 3 s"
    );
    assert_eq!(kv_get(&*clean, "billing", "b").await["value"], 2);
    // And the decision goes, after the answer.
    let end = Instant::now() + Duration::from_secs(15);
    loop {
        let mut left = 0;
        for g in &groups {
            left += cross_keys(&**g, TENANT, "d/").await.len();
        }
        if left == 0 {
            break;
        }
        assert!(Instant::now() < end, "{left} decisions never forgotten");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(plan.stats().forgets, 1);
    drop(faulty);
    drop(clean);
    close_groups(groups).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A read across namespaces whose part in one group finished but did not
/// answer (its node killed) is not answered success: the values of that part
/// are not with the router, and a success without them reads as keys not
/// found. Its outcome is unknown to the caller. Until 2026-12-21 the step
/// answered success with that part's results missing (Jepsen bank,
/// 2026-12-20: a read of every account with one namespace's balances nil).
/// A write's lost answer still answers committed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_read_whose_part_did_not_answer_is_in_doubt_not_empty() {
    let dir = scratch("read-lost-part");
    let groups = open_groups(&dir, None).await;
    let clean = Arc::new(clean_router(&groups));
    place(&*clean, "billing", 1).await;
    kv_put(&*clean, "core", "a", json!(1)).await;
    kv_put(&*clean, "billing", "b", json!(2)).await;
    let plan = FaultPlan::quiet(11);
    plan.set_finish_answer_lost(Some(1));
    let faulty = faulty_router(&groups, &plan);
    let read = json!({"kv": [
        {"op": "get", "ns": "core", "key": "a"},
        {"op": "get", "ns": "billing", "key": "b"},
    ]})
    .to_string()
    .into_bytes();
    match faulty.transaction(ctx(), TxnReq { raw: read }).await {
        Err(RsmError::InDoubt) => {}
        Ok(out) => panic!(
            "a read whose part's answer was lost answered {}: {}",
            if out.committed {
                "committed"
            } else {
                "rolled back"
            },
            out.body
        ),
        Err(e) => panic!("{e:?}"),
    }
    // A write's lost answer: committed, as before.
    let write = json!({"kv": [
        {"op": "put", "ns": "core", "key": "a", "value": 3, "forever": true},
        {"op": "put", "ns": "billing", "key": "b", "value": 4, "forever": true},
    ]})
    .to_string()
    .into_bytes();
    let out = faulty
        .transaction(ctx(), TxnReq { raw: write })
        .await
        .expect("a write step");
    assert!(out.committed, "{}", out.body);
    plan.set_finish_answer_lost(None);
    assert_eq!(kv_get(&*clean, "billing", "b").await["value"], 4);
    drop(faulty);
    drop(clean);
    close_groups(groups).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// The resolver settles the steps a router left prepared at once: one whose
/// decision group does not answer holds up only itself. Until 2026-12-21 it
/// settled them one after the other, with 10 s for each one's calls, every
/// 5 s: after a group lost its quorum, the steps behind the first it could
/// not decide kept their keys and partitions held 10-30 s past the heal
/// (Jepsen campaign 12, 2026-12-20).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_step_left_prepared_is_settled_while_another_waits_for_its_decision() {
    use crate::rsm::facade::CrossRole;
    let dir = scratch("resolve-at-once");
    let groups = open_groups(&dir, None).await;
    let clean = Arc::new(clean_router(&groups));
    place(&*clean, "billing", 1).await;
    let now_us = || {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_micros() as i64)
            .unwrap_or(0)
    };
    // Two parts in group 1, prepared by a router that went away: the first
    // is decided in group 0, the second in group 1. Both deadlines pass.
    let deadline_us = now_us() + 300_000;
    let mut steps = Vec::new();
    for (key, decider) in [("x1", 0u32), ("x2", 1u32)] {
        let step = crate::frames::uuid_bytes_to_string(&crate::util::uuidv7_bytes());
        let sub = ReqCtx {
            cross: Some(CrossRole::Prepare {
                step: step.clone(),
                deadline_us,
                groups: vec![0, 1],
                decider: Some(decider),
            }),
            ..ctx()
        };
        let body = json!({"kv": [
            {"op": "put", "ns": "billing", "key": key, "value": 1, "forever": true}
        ]});
        let out = groups[1]
            .transaction(
                sub,
                TxnReq {
                    raw: body.to_string().into_bytes(),
                },
            )
            .await
            .expect("a prepare");
        assert!(out.body.contains("\"yes\""), "{}", out.body);
        steps.push(step);
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    tokio::time::sleep(Duration::from_millis(600)).await;
    let plan = FaultPlan::quiet(13);
    plan.set_decide_hang(Some(0));
    let faulty = Arc::new(faulty_router(&groups, &plan));
    let r = faulty.clone();
    let look = tokio::spawn(async move { r.resolve_cross_steps().await });
    // The second is settled while the first waits for group 0.
    let t0 = Instant::now();
    loop {
        let held = cross_keys(&*groups[1], TENANT, &format!("p/{}", steps[1])).await;
        if held.is_empty() {
            break;
        }
        assert!(
            t0.elapsed() < Duration::from_secs(2),
            "the step decided in group 1 is still prepared after {:?}",
            t0.elapsed()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let _ = look.await;
    plan.set_decide_hang(None);
    // Group 0 answers again: the next look settles the first.
    let end = Instant::now() + Duration::from_secs(10);
    while !cross_keys(&*groups[1], TENANT, &format!("p/{}", steps[0]))
        .await
        .is_empty()
    {
        faulty.resolve_cross_steps().await;
        assert!(Instant::now() < end, "the first step was never settled");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    drop(faulty);
    drop(clean);
    close_groups(groups).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A step whose part in one group is let go before its part in the other has
/// arrived is let go whole: its router finds the abort when it comes to
/// decide. The resolver on a node whose clock is far ahead sees every running
/// step past its deadline. Until 2026-12-23 it forgot the abort it had
/// decided as soon as no part was prepared any more, which holds too while
/// the other part is still on its way: the router then decided to commit,
/// found "finished" where the part had been let go, and answered success for
/// a transaction with half of its writes gone (Jepsen mv-logtxn-clock,
/// 2026-12-23: one of a step's two messages acknowledged and never stored).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_step_let_go_before_all_its_parts_arrived_is_never_committed_in_the_others() {
    let dir = scratch("late-part");
    let groups = open_groups(&dir, None).await;
    let clean = Arc::new(clean_router(&groups));
    place(&*clean, "billing", 1).await;
    configure(&*clean, "orders", "core").await;
    configure(&*clean, "bills", "billing").await;
    // The part that arrives late, in turn in each group: the decision is in
    // either of the two, by the step's id.
    for late in [0usize, 1] {
        for round in 0..4 {
            let plan = FaultPlan::quiet(23);
            let settled = Arc::new(tokio::sync::Semaphore::new(0));
            let (gate, resolver) = (settled.clone(), clean.clone());
            plan.set_after_prepare(Some(Arc::new(move |g, _| {
                let (gate, resolver) = (gate.clone(), resolver.clone());
                Box::pin(async move {
                    if g != late {
                        // This group's leader, its clock a minute ahead.
                        let now_us = crate::util::unix_ms() as i64 * 1000;
                        resolver
                            .resolve_cross_steps_at(now_us + 60_000_000, 1000)
                            .await;
                        gate.add_permits(1);
                    }
                })
            })));
            let gate = settled.clone();
            plan.set_before_prepare(Some(Arc::new(move |g, _| {
                let gate = gate.clone();
                Box::pin(async move {
                    if g == late {
                        gate.acquire().await.expect("the gate").forget();
                    }
                })
            })));
            let faulty = faulty_router(&groups, &plan);
            let id = format!("late{late}-{round}");
            let body = json!({"operations": [
                {"type": "push", "items": [item("orders", 1, &id)]},
                {"type": "push", "items": [item("bills", 1, &id)]},
            ]});
            let out = faulty
                .transaction(
                    ctx(),
                    TxnReq {
                        raw: body.to_string().into_bytes(),
                    },
                )
                .await
                .expect("a step");
            let orders = pop_drain(&*clean, "orders").await.len();
            let bills = pop_drain(&*clean, "bills").await.len();
            assert_eq!(
                (out.committed, orders, bills),
                (false, 0, 0),
                "late part in group {late}, round {round}: {}",
                out.body
            );
            assert_eq!(parse(&out.body)["reason"], "cross_aborted", "{}", out.body);
            drop(faulty);
        }
    }
    // The router that found an abort forgets it once it is done with it.
    settle_all_steps(&groups, &clean, Duration::from_secs(15), true).await;
    drop(clean);
    close_groups(groups).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A router stands still right after it wrote its decision, and until the
/// resolver has finished the step in every group and cleared the decision
/// away. The step is there, and all this router can still say is that it does
/// not know how it ended: until 2026-12-23 it answered 500, "step ... has no
/// decision".
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_step_that_ends_behind_its_routers_back_is_answered_outcome_unknown() {
    let dir = scratch("behind-its-back");
    let groups = open_groups(&dir, None).await;
    let clean = Arc::new(clean_router(&groups));
    place(&*clean, "billing", 1).await;
    configure(&*clean, "orders", "core").await;
    configure(&*clean, "bills", "billing").await;
    let plan = FaultPlan::quiet(29);
    let resolver = clean.clone();
    plan.set_after_decide(Some(Arc::new(move |_, _| {
        let resolver = resolver.clone();
        Box::pin(async move {
            // The router slept past the step's deadline.
            let now_us = crate::util::unix_ms() as i64 * 1000;
            let ended = resolver
                .resolve_cross_steps_at(now_us + 60_000_000, 1000)
                .await;
            assert_eq!(ended, 2, "both parts");
        })
    })));
    let faulty = faulty_router(&groups, &plan);
    let body = json!({"operations": [
        {"type": "push", "items": [item("orders", 1, "behind")]},
        {"type": "push", "items": [item("bills", 1, "behind")]},
    ]});
    let raw = body.to_string().into_bytes();
    let out = faulty.transaction(ctx(), TxnReq { raw }).await;
    assert!(matches!(out, Err(RsmError::InDoubt)), "{out:?}");
    assert_eq!(pop_drain(&*clean, "orders").await.len(), 1);
    assert_eq!(pop_drain(&*clean, "bills").await.len(), 1);
    drop(faulty);
    plan.set_after_decide(None);
    drop(clean);
    close_groups(groups).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// Resolvers whose clocks are up to a minute wrong, at random moments of
/// random steps, while calls are lost, doubled or arrive after their sender
/// gave up, and routers die half way. Whatever happens, a step is in all of
/// its groups or in none, and what it answered is true. Every step takes a
/// task (an ack in group 1), sends it on (a push in group 0) and writes which
/// try did it (a key in group 2).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sim_resolvers_with_wrong_clocks_never_part_a_step() {
    const TASKS: u64 = 90;
    const WORKERS: u64 = 6;
    const TRIES: u64 = 30;
    let mut let_go_early = 0;
    for seed in seeds(&[0xC10C_0001, 0xC10C_0002, 0xC10C_0003]) {
        let dir = scratch(&format!("clocks-{seed:x}"));
        let groups = open_groups(&dir, None).await;
        let clean = Arc::new(clean_router(&groups));
        place(&*clean, "billing", 1).await;
        place(&*clean, "shipping", 2).await;
        configure(&*clean, "tasks", "billing").await;
        configure(&*clean, "sent", "core").await;
        let tasks: Vec<Value> = (0..TASKS)
            .map(|n| {
                json!({"queue": "tasks", "partition": format!("t{n}"), "payload": {"n": n},
                       "transactionId": format!("t{n}")})
            })
            .collect();
        push(&*clean, json!(tasks)).await;

        // One resolver a group, as the groups' three leaders have, their
        // calls failing as the routers' do.
        let plan = FaultPlan::new(seed, 30, 30, 30);
        let mut plans = vec![plan.clone()];
        let mut resolvers = Vec::new();
        for g in 0..groups.len() {
            let own = FaultPlan::new(seed ^ (g as u64 + 1), 30, 30, 30);
            *own.leads_only.lock().unwrap() = Some(g);
            resolvers.push(faulty_router(&groups, &own));
            plans.push(own);
        }
        for p in &plans {
            p.late_pm.store(60, Ordering::Relaxed);
        }
        let resolvers = Arc::new(resolvers);
        let dice = Arc::new(Mutex::new(Rng(seed)));
        let looks = resolvers.clone();
        let look: AsyncHook = Arc::new(move |_, _| {
            let mut r = dice.lock().unwrap();
            let wait = Duration::from_micros(r.below(4000) as u64);
            let look = r.chance(120);
            let (g, off_s) = (r.below(looks.len()), [-60, 0, 60, 60][r.below(4)]);
            drop(r);
            let looks = looks.clone();
            Box::pin(async move {
                tokio::time::sleep(wait).await;
                if look {
                    let now_us = crate::util::unix_ms() as i64 * 1000;
                    looks[g]
                        .resolve_cross_steps_at(now_us + off_s * 1_000_000, 1000)
                        .await;
                }
            })
        });
        plan.set_before_prepare(Some(look.clone()));
        plan.set_after_prepare(Some(look.clone()));
        plan.set_before_finish(Some(look));

        let faulty = Arc::new(faulty_router(&groups, &plan));
        let workers = (0..WORKERS).map(|w| {
            let (faulty, clean) = (faulty.clone(), clean.clone());
            tokio::spawn(async move {
                let mut rng = Rng(seed ^ ((w + 1) << 32));
                let mut said = Vec::new();
                for k in 0..TRIES {
                    let got = pop(&*clean, "tasks", Some(1)).await;
                    if got.is_null() {
                        tokio::time::sleep(Duration::from_millis(40)).await;
                        continue;
                    }
                    let msg = &got["messages"][0];
                    let n = msg["data"]["n"].as_u64().expect("n");
                    let by = w * 1000 + k;
                    let body = json!({
                        "operations": [
                            ack_op(msg["transactionId"].as_str().expect("id"), &got),
                            {"type": "push", "items": [
                                {"queue": "sent", "partition": format!("t{n}"),
                                 "payload": {"n": n, "by": by}, "transactionId": format!("{n}-{by}")},
                            ]},
                        ],
                        "kv": [{"op": "put", "ns": "shipping", "key": format!("done/{n:03}"),
                                "value": by, "forever": true}],
                    });
                    let raw = body.to_string().into_bytes();
                    let call = faulty.transaction(ctx_ms(1500), TxnReq { raw });
                    let res = if rng.chance(150) {
                        let dies = Duration::from_millis(1 + rng.below(25) as u64);
                        let cut = tokio::time::timeout(dies, call).await;
                        cut.unwrap_or(Err(RsmError::Timeout))
                    } else {
                        call.await
                    };
                    said.push((n, by, res.ok().map(|o| (o.committed, o.body))));
                }
                said
            })
        });
        let mut said = Vec::new();
        for w in futures_util::future::join_all(workers).await {
            said.extend(w.expect("a worker"));
        }

        // Quiet, every call on its way arrived, every step past its deadline.
        for p in &plans {
            p.set_enabled(false);
        }
        plan.set_before_prepare(None);
        plan.set_after_prepare(None);
        plan.set_before_finish(None);
        tokio::time::sleep(Duration::from_millis(100)).await;
        let later = crate::util::unix_ms() as i64 * 1000 + 60_000_000;
        clean.resolve_cross_steps_at(later, 1000).await;
        settle_all_steps(&groups, &clean, Duration::from_secs(12), false).await;
        // The leases of the tries let go run out.
        tokio::time::sleep(Duration::from_millis(1200)).await;

        let mut sent = BTreeMap::new();
        for m in pop_drain(&*clean, "sent").await {
            let (n, by) = (&m["data"]["n"], &m["data"]["by"]);
            let (n, by) = (n.as_u64().expect("n"), by.as_u64().expect("by"));
            let before = sent.insert(n, by);
            assert_eq!(before, None, "seed {seed:#x}: task {n} was done twice");
        }
        let done: BTreeMap<u64, u64> = kv_prefix(&*clean, "shipping", "done/")
            .await
            .iter()
            .map(|r| {
                let n = r["key"].as_str().and_then(|k| k.strip_prefix("done/"));
                let n = n.and_then(|n| n.parse().ok()).expect("a task's key");
                (n, r["value"].as_u64().expect("by"))
            })
            .collect();
        let left: BTreeSet<u64> = pop_drain(&*clean, "tasks")
            .await
            .iter()
            .map(|m| m["data"]["n"].as_u64().expect("n"))
            .collect();
        assert_eq!(
            sent, done,
            "seed {seed:#x}: a step in one group and not in the other"
        );
        let taken: BTreeSet<u64> = (0..TASKS).filter(|n| !left.contains(n)).collect();
        assert_eq!(
            sent.keys().copied().collect::<BTreeSet<u64>>(),
            taken,
            "seed {seed:#x}: the tasks sent on are not the tasks taken"
        );
        for (n, by, answer) in &said {
            let Some((committed, body)) = answer else {
                continue;
            };
            let_go_early += body.contains("cross_aborted") as u32;
            assert_eq!(
                sent.get(n) == Some(by),
                *committed,
                "seed {seed:#x}: task {n}, try {by} answered {body}"
            );
        }
        let sure = said
            .iter()
            .filter(|(_, _, a)| matches!(a, Some((true, _))))
            .count();
        let st = plan.stats();
        assert!(
            sure > 0 && st.late > 0,
            "seed {seed:#x}: {sure} done, {st:?}"
        );
        eprintln!(
            "seed {seed:#x}: {} tries, {sure} surely done of {}, {} left; {st:?}",
            said.len(),
            sent.len(),
            left.len()
        );

        drop((faulty, resolvers, plans, plan));
        drop(clean);
        close_groups(groups).await;
        let _ = std::fs::remove_dir_all(&dir);
    }
    assert!(
        let_go_early > 0,
        "no resolver decided before its step's router"
    );
}

/// A part let go under a step that is committed: no decision allows it, and
/// if it happens the caller is told that the outcome is unknown, never
/// success. Until 2026-12-23 the finish answered "finished already".
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_committed_step_whose_part_was_let_go_is_not_a_success() {
    use crate::rsm::facade::CrossRole;
    let dir = scratch("let-go");
    let groups = open_groups(&dir, None).await;
    let clean = Arc::new(clean_router(&groups));
    place(&*clean, "billing", 1).await;
    let plan = FaultPlan::quiet(29);
    let there = groups[1].clone();
    plan.set_before_finish(Some(Arc::new(move |g, step| {
        let (there, step) = (there.clone(), step.to_string());
        Box::pin(async move {
            if g != 1 {
                return;
            }
            let sub = ReqCtx {
                cross: Some(CrossRole::Finish {
                    step,
                    commit: false,
                }),
                ..ctx()
            };
            let part = json!({"kv": [
                {"op": "put", "ns": "billing", "key": "b", "value": 1, "forever": true},
            ]});
            let raw = part.to_string().into_bytes();
            let out = there.transaction(sub, TxnReq { raw }).await;
            assert!(!out.expect("let go").committed);
        })
    })));
    let faulty = faulty_router(&groups, &plan);
    let body = json!({"kv": [
        {"op": "put", "ns": "core", "key": "a", "value": 1, "forever": true},
        {"op": "put", "ns": "billing", "key": "b", "value": 1, "forever": true},
    ]});
    let raw = body.to_string().into_bytes();
    match faulty.transaction(ctx(), TxnReq { raw }).await {
        Err(RsmError::InDoubt) => {}
        other => panic!("a step with one part let go answered {other:?}"),
    }
    drop((faulty, plan));
    drop(clean);
    close_groups(groups).await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn sim_api_helper_sends_again_after_not_the_leader() {
    let dir = scratch("api-not-leader");
    let groups = open_groups(&dir, None).await;
    let plan = FaultPlan::quiet(0xA91);
    let r = faulty_router(&groups, &plan);

    // A placement writes catalog rows (no `api` call reaches a group); the
    // configure of a namespaced queue is an `api` call in group 1, as in
    // test 5.
    place(&r, "billing", 1).await;
    plan.refuse_api_calls(2);
    configure(&r, "billing.work", "billing").await;
    assert_eq!(
        plan.api_refused.load(Ordering::SeqCst),
        2,
        "both refusals reached the configure"
    );

    drop(r);
    close_groups(groups).await;
    let _ = std::fs::remove_dir_all(&dir);
}

// ---------------------------------------------------------------------------
// Test 5: Real 4-node OpenRaft + FaultyRsm forced leader handoffs mid-2PC
// ---------------------------------------------------------------------------

const RAFT_TOKEN: &str = "sim-cluster-token";
const MEMBERS: [&[u64]; 2] = [&[1, 2, 3], &[2, 3, 4]];

fn raft_test_opts() -> RaftOpts {
    RaftOpts {
        exit_on_restart: false,
        purge_hold: Duration::from_secs(600),
        log_keep: 4096,
        purge_batch: 1024,
        cache_cap: 512 << 20,
        join: false,
        force_recover: None,
        apply_skip: Vec::new(),
        promote_max_lag: 1000,
        kinds: Some(crate::rsm::effect::SUPPORTED_KINDS_VERSION),
        link_hold: Duration::from_secs(3600),
        link_hold_disk_pct: 100.0,
        member_hold: Duration::ZERO,
        member_hold_disk_pct: 100.0,
    }
}

struct RaftNode {
    router: GroupRouter,
    local: Vec<Option<Arc<RaftFacade>>>,
}

fn open_raft_node(dir: &Path, ports: &[u16], id: u64) -> RaftNode {
    let peers = ports
        .iter()
        .enumerate()
        .map(|(i, p)| format!("{}=127.0.0.1:{p}/127.0.0.1:{}", i + 1, i + 1))
        .collect::<Vec<_>>()
        .join(",");
    let mut base = ClusterConfig::parse(
        id,
        &peers,
        Some(&format!("127.0.0.1:{}", ports[id as usize - 1])),
        Some(RAFT_TOKEN.to_string()),
    )
    .expect("cluster config");
    base.group_ports = false; // one Raft port per node
    let pins = Arc::new(HashMap::new());
    let mut local = Vec::new();
    for (g, m) in MEMBERS.iter().enumerate() {
        if m.contains(&id) {
            let cluster = base.for_group_members(g, m).expect("group config");
            let f = RaftFacade::open_link_group_for_test(
                &build_ctx(dir),
                BatcherConfig {
                    maintenance_every_ms: 0,
                    ..BatcherConfig::from_env()
                },
                (cluster, raft_test_opts()),
                LinkSetup::default(),
                placement_with(g, 1, MEMBERS.len() - 1, &pins),
                group_place(g, 1, &pins),
            )
            .unwrap_or_else(|e| panic!("open raft node {id}, group {g}: {e}"));
            let f = Arc::new(f);
            f.serve_group_calls(tokio::runtime::Handle::current());
            local.push(Some(f));
        } else {
            local.push(None);
        }
    }
    let mut groups: Vec<Arc<dyn Rsm>> = Vec::new();
    let mut flags = Vec::new();
    for (g, m) in MEMBERS.iter().enumerate() {
        match &local[g] {
            Some(f) => {
                groups.push(f.clone());
                flags.push(true);
            }
            None => {
                let addrs: Vec<String> = m
                    .iter()
                    .map(|n| {
                        group_raft_addr(&format!("127.0.0.1:{}", ports[*n as usize - 1]), g)
                            .expect("addr")
                    })
                    .collect();
                groups.push(Arc::new(RemoteGroup::new(
                    g,
                    addrs,
                    Some(RAFT_TOKEN.into()),
                )));
                flags.push(false);
            }
        }
    }
    RaftNode {
        router: GroupRouter::with_remote(groups, flags, 1, HashMap::new()),
        local,
    }
}

fn leader_of(nodes: &[RaftNode], g: usize) -> Option<usize> {
    nodes.iter().position(|n| {
        n.local[g]
            .as_ref()
            .is_some_and(|f| f.health().role == "leader")
    })
}

async fn hand_off_group(nodes: &[RaftNode], g: usize) -> usize {
    let old = leader_of(nodes, g).expect("group has a leader");
    nodes[old].local[g]
        .as_ref()
        .expect("member")
        .hand_off_leadership(Duration::from_secs(5))
        .await;
    let end = Instant::now() + Duration::from_secs(20);
    loop {
        if let Some(new) = leader_of(nodes, g) {
            if new != old {
                return new;
            }
        }
        assert!(Instant::now() < end, "group {g} never elected a new leader");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn sim_4node_raft_cross_step_ack_with_forced_handoffs() {
    let dir = scratch("4node-handoffs");
    let ports = free_port_runs(4, 2);
    // Open all 4 nodes in parallel: each node's bootstrap probe waits for its
    // peers to answer, so sequential boot would deadlock.
    let mut opening = Vec::new();
    for id in 1..=4u64 {
        let d = dir.join(format!("n{id}"));
        std::fs::create_dir_all(&d).unwrap();
        let ports_c = ports.clone();
        let rt = tokio::runtime::Handle::current();
        let (tx, rx) = tokio::sync::oneshot::channel();
        std::thread::spawn(move || {
            let _guard = rt.enter();
            let _ = tx.send(open_raft_node(&d, &ports_c, id));
        });
        opening.push(rx);
    }
    let mut opened_nodes = Vec::new();
    for rx in opening {
        let n = tokio::time::timeout(Duration::from_secs(60), rx)
            .await
            .expect("node boot within 60s")
            .expect("node channel");
        opened_nodes.push(n);
    }
    let nodes: Arc<Vec<RaftNode>> = Arc::new(opened_nodes);

    // Wait for both groups to elect leaders and reach catalogue version 9.
    let end = Instant::now() + Duration::from_secs(30);
    for g in 0..2 {
        loop {
            let ready = leader_of(&nodes, g).is_some_and(|l| {
                nodes[l].local[g]
                    .as_ref()
                    .unwrap()
                    .cluster_allows(crate::rsm::effect::VERSION_9)
            });
            if ready {
                break;
            }
            assert!(Instant::now() < end, "group {g} never ready");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    // Node 2 runs BOTH group 0 and group 1 — wrap its groups with FaultyRsm!
    let n2 = &nodes[1];
    let plan = FaultPlan::quiet(0x4A0D_E001);
    let faulty_n2 = GroupRouter::with_namespaces(
        vec![
            FaultyRsm::wrap(0, n2.local[0].clone().unwrap(), plan.clone()),
            FaultyRsm::wrap(1, n2.local[1].clone().unwrap(), plan.clone()),
        ],
        1,
        HashMap::new(),
    );

    // Retry place once in case a fresh follower read-index just shifted.
    for attempt in 0..5 {
        let (st, body) = api(
            &nodes[0].router,
            "PUT",
            "/api/v1/namespaces/billing",
            json!({"group": 1}),
        )
        .await;
        if st < 300 || st == 409 {
            break;
        }
        assert!(attempt < 4, "place billing failed: {st} {body}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    // Configure `billing.work` in group 1 (short 1s lease so redelivery would
    // show up quickly if a cursor regressed); `core.done` lives in the default
    // namespace (group 0) by first contact.
    let (st, body) = api(
        &nodes[1].router,
        "POST",
        "/api/v1/configure",
        json!({"queue": "billing.work", "namespace": "billing", "options": {"leaseTime": 1}}),
    )
    .await;
    assert!(st < 300, "configure billing.work: {st} {body}");

    // Deterministically force a Group 1 leader handoff right BEFORE CrossFinish
    // arrives on Group 1 — exercising the exact pin-adoption + follow-up-delivery
    // seam on 3 consecutive committed steps!
    let nodes_hook = nodes.clone();
    let plan_hook = plan.clone();
    plan.set_before_finish(Some(Arc::new(move |g, _step| {
        let nodes = nodes_hook.clone();
        let plan = plan_hook.clone();
        Box::pin(async move {
            if g == 1 {
                let _new = hand_off_group(&nodes, 1).await;
                plan.stats.lock().unwrap().handoffs += 1;
            }
        })
    })));

    for round in 1..=3u64 {
        let cur_txn = format!("m-{round}");
        let next_txn = format!("m-{round}-next");
        push(
            &nodes[1].router,
            json!([item("billing.work", round, &cur_txn)]),
        )
        .await;
        let got = pop(&nodes[3].router, "billing.work", Some(1)).await;
        assert_eq!(
            got["messages"][0]["transactionId"], cur_txn,
            "round {round}: {got}"
        );

        let out = faulty_n2
            .transaction(
                ctx_ms(5_000),
                TxnReq {
                    raw: json!({
                        "operations": [
                            ack_op(&cur_txn, &got),
                            {"type": "push", "items": [item("core.done", round, &format!("done-{round}"))]},
                        ],
                        "kv": [
                            {"op":"put","ns":"core","key":format!("k/{round}"),"value":round,"ttlSeconds":3600},
                            {"op":"put","ns":"billing","key":format!("k/{round}"),"value":round,"ttlSeconds":3600},
                        ],
                    })
                    .to_string()
                    .into_bytes(),
                },
            )
            .await
            .unwrap_or_else(|e| panic!("round {round} step failed: {e}"));
        assert!(out.committed, "round {round} did not commit: {}", out.body);

        // If the finish on group 1 hit Retry right during handoff, drive the
        // current leader's resolver until group 1's prepared part is gone.
        // Re-pick `leader_of` whenever another election moves leadership mid-poll.
        let settle_end = Instant::now() + Duration::from_secs(20);
        loop {
            let last_state = if let Some(new_l1) = leader_of(&nodes, 1) {
                let _ = nodes[new_l1].router.resolve_cross_steps().await;
                match try_cross_keys(
                    &**nodes[new_l1].local[1].as_ref().unwrap(),
                    CROSS_INDEX_TENANT,
                    "p/",
                )
                .await
                {
                    Ok(left) if left.is_empty() => break,
                    Ok(left) => format!("{left:?}"),
                    Err(KvFailure::Rsm(RsmError::Retry { .. } | RsmError::NoLeader)) => {
                        "leader handoff in progress".into()
                    }
                    Err(e) => panic!("round {round}: kv_list queen-cross: {e:?}"),
                }
            } else {
                "no group 1 leader".into()
            };
            assert!(
                Instant::now() < settle_end,
                "round {round}: group 1 prepared part never settled: {last_state}"
            );
            tokio::time::sleep(Duration::from_millis(150)).await;
        }

        // Wait past the 1s lease: the acked message MUST NOT come back.
        tokio::time::sleep(Duration::from_millis(1200)).await;
        let redel = pop(&nodes[0].router, "billing.work", Some(10)).await;
        assert!(
            redel.is_null(),
            "round {round}: acked message {cur_txn} was redelivered after leader handoff! {redel}"
        );

        // Push the follow-up message and verify it IS delivered immediately
        // (guards against the 12-17 Linux CI bug where `b2` was not delivered).
        push(
            &nodes[0].router,
            json!([item("billing.work", round * 100, &next_txn)]),
        )
        .await;
        let next = pop(&nodes[3].router, "billing.work", Some(10)).await;
        assert_eq!(
            next["messages"][0]["transactionId"], next_txn,
            "round {round}: follow-up message {next_txn} was NOT delivered after handoff: {next}"
        );
        // Ack the follow-up cleanly before the next round (retrying transient handoffs).
        let ack_raw = json!({
            "consumerGroup": "__QUEUE_MODE__",
            "acknowledgments": [{
                "transactionId": next_txn,
                "partitionId": next["partitionId"],
                "leaseId": next["leaseId"],
                "status": "completed",
            }],
        })
        .to_string()
        .into_bytes();
        let ack_end = Instant::now() + Duration::from_secs(10);
        loop {
            match nodes[1]
                .router
                .ack(
                    ctx(),
                    AckReq {
                        raw: ack_raw.clone(),
                        queue: None,
                        group: String::new(),
                    },
                )
                .await
            {
                Ok(_) => break,
                Err(RsmError::Retry { .. } | RsmError::NoLeader) if Instant::now() < ack_end => {
                    tokio::time::sleep(Duration::from_millis(80)).await;
                }
                Err(e) => panic!("ack follow-up: {e:?}"),
            }
        }

        assert_eq!(
            kv_get(&nodes[0].router, "core", &format!("k/{round}")).await["value"],
            round
        );
        assert_eq!(
            kv_get(&nodes[3].router, "billing", &format!("k/{round}")).await["value"],
            round
        );
    }

    assert!(
        plan.stats().handoffs >= 3,
        "expected >=3 forced handoffs: {:?}",
        plan.stats()
    );

    plan.set_before_finish(None);
    drop(faulty_n2);
    let nodes = Arc::try_unwrap(nodes).unwrap_or_else(|_| panic!("nodes still shared"));
    for n in nodes {
        drop(n.router);
        for f in n.local.into_iter().flatten() {
            let mut f = f;
            let end = Instant::now() + Duration::from_secs(10);
            let f = loop {
                match Arc::try_unwrap(f) {
                    Ok(f) => break f,
                    // A step's forget may still hold it a moment.
                    Err(back) => {
                        assert!(Instant::now() < end, "raft facade still shared");
                        f = back;
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                }
            };
            f.shutdown().await;
        }
    }
    let _ = std::fs::remove_dir_all(&dir);
}
