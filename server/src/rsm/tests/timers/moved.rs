//! Timers that are due in a group where their namespace is not active: those
//! of a copy that a move brings in, which its source still fires, and those of
//! a frozen namespace. The leader passes over them, however many there are,
//! and fires the others (`planner/due.rs`).
//!
//! Until 2026-12-23 a fire step took the first 256 timers that were due, and
//! only then dropped the ones it may not fire. With 256 of them at the front
//! of the index, no other timer of the sub-cluster fired, and the leader
//! planned one empty step after the other without a pause.

use std::sync::Arc;

use super::super::apply::cfg as apply_cfg;
use super::super::leader_lease::ONE_AT_A_TIME;
use super::super::planner_harness::{qcfg, BASE_US};
use super::super::retry::until_answered;
use super::switch::{
    call, delivered, delivered_to, set_switch, timers, Cluster, PATIENCE, Q, TOMORROW,
};
use super::*;
use crate::rsm::apply::{Applier, Committed as Landed, Notify};
use crate::rsm::batcher::{plan_cycle_blocking, Command, KeepCfg, PlannerState, Slot};
use crate::rsm::consume::{Engine, Knobs};
use crate::rsm::dedup::DedupFront;
use crate::rsm::effect::{QueueConfig, VERSION_10};
use crate::rsm::entry::{CommandRecord, Entry, RequestId};
use crate::rsm::facade::TimersDue;
use crate::rsm::moving::{MoveOp, MoveReq, MoveSpec, WireRow};
use crate::rsm::owner::NsKey;
use crate::rsm::planner::catalog::{CatalogCommand, CatalogOp};
use crate::rsm::planner::kv::SWEEP_LIMIT_DEFAULT;
use crate::rsm::planner::timers::FireReport;
use crate::rsm::planner::{EffectsCommand, PlanConfig, Planner};
use crate::rsm::state::Committed;
use crate::rsm::store::{keys, meta, rows, Keyspace, Reads, TypedWrites, Writes};

/// The namespace that moves, and its queue.
pub(in crate::rsm::tests) const BILLING: &str = "billing";
const INVOICES: &str = "invoices";

/// More due timers than one fire step takes (256).
const MANY: usize = 300;

/// In microseconds.
const SEC: i64 = 1_000_000;
pub(in crate::rsm::tests) const HOUR: i64 = 3_600 * SEC;

/// This machine's clock, which a running node goes by.
pub(in crate::rsm::tests) fn wall_us() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("a clock past 1970")
        .as_micros() as i64
}

/// Wait until it `is` so.
pub(in crate::rsm::tests) async fn until(what: &str, is: impl Fn() -> bool) {
    let end = Instant::now() + PATIENCE;
    while !is() {
        assert!(Instant::now() < end, "still not: {what}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

// ---------------------------------------------------------------------------
// The commands of a move that brings `billing` here
// ---------------------------------------------------------------------------

/// The move: from group 1 to this one.
pub(in crate::rsm::tests) fn coming(tenant: &str) -> MoveSpec {
    MoveSpec {
        id: "m-in".into(),
        tenant: tenant.into(),
        namespace: BILLING.into(),
        from: 1,
        to: 0,
        version: 2,
    }
}

/// What the group is told before the first page of the copy: the namespace
/// lives in the other group, and comes here.
pub(in crate::rsm::tests) fn starts(spec: &MoveSpec) -> [MoveOp; 2] {
    let lives = MoveOp::Record {
        namespace: spec.namespace.clone(),
        group: spec.from,
        version: 1,
    };
    let comes = MoveOp::Arrive {
        spec: spec.clone(),
        aliases: Vec::new(),
    };
    [lives, comes]
}

/// A page of the copy.
pub(in crate::rsm::tests) fn page(spec: &MoveSpec, rows: Vec<WireRow>) -> MoveOp {
    MoveOp::Import {
        spec: spec.clone(),
        rows,
        appends: Vec::new(),
    }
}

/// The copy is whole, and the group takes the namespace.
pub(in crate::rsm::tests) fn take(spec: MoveSpec) -> MoveOp {
    MoveOp::Take {
        spec,
        kv_next: 10_000,
    }
}

pub(in crate::rsm::tests) fn wire(ks: Keyspace, key: Vec<u8>, value: Vec<u8>) -> WireRow {
    WireRow {
        ks: ks.slot() as u8,
        key,
        value: Some(serde_bytes::ByteBuf::from(value)),
    }
}

/// Timer `key` of the queue that moves. Its message is `tx-<key>`.
fn invoice(tenant: &str, key: &str, due_us: i64) -> WireRow {
    let timer = row(due_us, &format!("tx-{key}"));
    wire(
        Keyspace::Timers,
        keys::timers(tenant, INVOICES, key),
        rows::timer_encode(&timer),
    )
}

/// The rows of a copy: the queue, and `n` timers of it, the first due at
/// `due_us` and each one after it a microsecond earlier.
fn invoices(tenant: &str, n: usize, due_us: i64) -> Vec<WireRow> {
    let cfg = QueueConfig {
        namespace: Some(BILLING.into()),
        created_at_us: due_us - HOUR,
        ..qcfg()
    };
    let queue = wire(
        Keyspace::Queues,
        keys::queues(tenant, INVOICES),
        rows::queue_encode(&cfg),
    );
    let timers = (0..n).map(|i| invoice(tenant, &format!("k{i:05}"), due_us - i as i64));
    std::iter::once(queue).chain(timers).collect()
}

/// The messages of `n` such timers, the oldest first.
fn oldest_first(n: usize) -> Vec<String> {
    (0..n).rev().map(|i| format!("tx-k{i:05}")).collect()
}

// ---------------------------------------------------------------------------
// A running node
// ---------------------------------------------------------------------------

/// A node that takes the commands of a move.
pub(in crate::rsm::tests) async fn open(dir: &Path, cfg: BatcherConfig) -> RaftFacade {
    let f = RaftFacade::open_with(&build_ctx(dir), cfg).expect("open");
    takes_moves(&f).await;
    f
}

/// The cluster version goes up a moment after the start, and the commands of a
/// move are refused before that.
async fn takes_moves(f: &RaftFacade) {
    until("version 10", || f.cluster_allows(VERSION_10)).await;
}

/// Send a command of a move.
pub(in crate::rsm::tests) async fn moves(f: &RaftFacade, op: MoveOp) {
    let send = |cx: ReqCtx| f.moving(cx, MoveReq::Write(op.clone()));
    if let Err(e) = until_answered(ctx(), send).await {
        panic!("a command of the move: {e}");
    }
}

/// A copy with `n` timers comes in, all due since an hour. The group does not
/// take the namespace yet.
async fn copy_comes_in(f: &RaftFacade, n: usize) -> MoveSpec {
    let spec = coming("default");
    for op in starts(&spec) {
        moves(f, op).await;
    }
    let rows = invoices("default", n, wall_us() - HOUR);
    for rows in rows.chunks(1_000) {
        moves(f, page(&spec, rows.to_vec())).await;
    }
    spec
}

/// How many timers of the queue that moves this node holds.
fn left(f: &RaftFacade) -> usize {
    let of = keys::timers_prefix("default", INVOICES);
    let mut each = |_: &[u8], _: &[u8]| true;
    f.with_store_for_test(|r| r.scan_raw(Keyspace::Timers, &[], &of, usize::MAX, &mut each))
}

/// Behind the timers of a copy, the group's own come when they are due. One
/// scheduled in the past, when the steps have long gone past its place, comes
/// at once. Before, the first one did not come for as long as the copy was
/// there: each step took 256 timers of the copy, and dropped them.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_timer_fires_behind_those_of_a_copy_that_comes_in() {
    let dir = scratch("behind");
    let f = open(&dir, fast_cfg()).await;
    copy_comes_in(&f, MANY).await;

    // Stored before it is due: one that is due already fires with the entry
    // that schedules it, wherever the index begins.
    timers(&f, vec![sched_op(Q, "other", 500, "tx-other", "{}")]).await;
    assert_eq!(delivered(&f, 1).await, ["tx-other"]);
    timers(&f, vec![sched_op(Q, "past", -7_200_000, "tx-past", "{}")]).await;
    assert_eq!(delivered(&f, 2).await, ["tx-other", "tx-past"]);
    assert_eq!(left(&f), MANY, "timers of the copy");

    f.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// While only timers are due that it may not fire, the leader reads the index
/// once, and plans no step for them after that. Before, each step asked for
/// the next one at once, without end: the driver planned nothing but empty
/// steps between two commands, and saw neither its ticks nor the stop.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn the_leader_does_not_go_round_for_timers_it_may_not_fire() {
    const N: usize = 3_000;
    const LOOK: usize = 100;
    let dir = scratch("no-circles");
    let mut cfg = fast_cfg();
    // One tick when the node starts, and no other: every step after it was
    // asked for by a call or by the step before.
    cfg.timer_tick_ms = 3_600_000;
    cfg.timer_fire.batch = 10;
    cfg.timer_fire.scan_limit = LOOK;
    let steps = cfg.timer_fire.steps.clone();
    let f = open(&dir, cfg).await;
    copy_comes_in(&f, N).await;

    let before = steps.load(Ordering::Relaxed);
    let since = || steps.load(Ordering::Relaxed) - before;
    // The cycle of this call has a fire step. It asks for the next one, and so
    // does each that reads a hundred keys: the last finds none to read.
    timers(&f, vec![sched_op(Q, "later", TOMORROW, "tx-later", "{}")]).await;
    let once = (N / LOOK) as u64 + 1;
    until("past all of them", || since() >= once).await;

    for i in 0..50 {
        let queue = json!({ "queue": format!("q{i}") });
        call(&f, "POST", "/api/v1/configure", "", queue).await;
    }
    // A few more than that are fine: a slow call is sent again.
    assert!(since() < once + 10, "{} steps, not {once}", since());
    assert_eq!(left(&f), N, "timers of the copy");

    f.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// Once the group has taken the namespace, the timers that every step had
/// passed over fire, all of them, oldest first, at the next tick. A move back
/// and a move undone bring a namespace in the same way: a copy, and its take.
/// Before, they fired as well, and until then nothing else did.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn the_timers_of_a_copy_fire_once_the_group_has_taken_it() {
    let dir = scratch("taken");
    let f = open(&dir, fast_cfg()).await;
    let copy = copy_comes_in(&f, MANY).await;
    // It lies behind all of them, and so do the steps once it came.
    timers(&f, vec![sched_op(Q, "other", 500, "tx-other", "{}")]).await;
    assert_eq!(delivered(&f, 1).await, ["tx-other"]);
    assert_eq!(left(&f), MANY, "timers of the copy");

    moves(&f, take(copy)).await;
    assert_eq!(delivered_to(&f, INVOICES, MANY).await, oldest_first(MANY));

    f.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// The timers of a frozen namespace wait here until its move is over, and the
/// others fire. When the move is called off, those that waited fire, oldest
/// first. The count of due timers holds them meanwhile: no other sub-cluster
/// counts them. Before, the other timer waited for the end of the freeze.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn the_timers_of_a_frozen_namespace_fire_when_its_move_is_called_off() {
    let dir = scratch("called-off");
    let f = open(&dir, fast_cfg()).await;
    let queue = json!({ "queue": INVOICES, "namespace": BILLING });
    call(&f, "POST", "/api/v1/configure", "", queue).await;
    // Nothing fires while the switch is off: all of them are stored, and due,
    // before the first step that may fire one.
    set_switch(&f, false).await;
    let ops = (0..MANY).map(|i| {
        let key = format!("k{i:05}");
        let txn = format!("tx-{key}");
        sched_op(INVOICES, &key, -1_000 - i as i64, &txn, "{}")
    });
    timers(&f, ops.collect()).await;
    let leaves = MoveSpec {
        id: "m-out".into(),
        from: 0,
        to: 1,
        ..coming("default")
    };
    let freeze = MoveOp::Freeze {
        spec: leaves.clone(),
        max_ms: 600_000,
    };
    moves(&f, freeze).await;
    timers(&f, vec![sched_op(Q, "other", -1_000, "tx-other", "{}")]).await;

    set_switch(&f, true).await;
    assert_eq!(delivered(&f, 1).await, ["tx-other"]);
    assert_eq!(left(&f), MANY, "timers of a frozen namespace");
    until("they are counted", || f.timers_due().count == MANY as i64).await;

    moves(&f, MoveOp::Thaw { spec: leaves }).await;
    assert_eq!(delivered_to(&f, INVOICES, MANY).await, oldest_first(MANY));

    f.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// The count of due timers is of those that this group has to fire, also
/// behind more timers of a copy than it counts at most (10,000). A count of
/// the first that are due would stop among them, and one that then dropped
/// them would say that nothing is late.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn due_timers_are_counted_behind_those_of_a_copy() {
    let dir = scratch("counted");
    let f = open(&dir, fast_cfg()).await;
    set_switch(&f, false).await;
    copy_comes_in(&f, 10_001).await;
    timers(&f, vec![sched_op(Q, "other", -1_000, "tx-other", "{}")]).await;
    let due = f.timers_due();
    assert_eq!((due.count, due.capped), (1, false), "{due:?}");
    assert!(due.oldest_late_ms < 1_000_000, "one of the copy: {due:?}");

    set_switch(&f, true).await;
    assert_eq!(delivered(&f, 1).await, ["tx-other"]);
    until("nothing is due", || f.timers_due() == TimersDue::default()).await;

    f.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// Where the steps are in the index is the leader's own, so the next leader
/// begins at the front: it fires what came due before its time, `a` before the
/// timers of a copy and `b` behind them. The first leader then leads again,
/// and does not go on where it was: `c` was scheduled since, in the past.
/// Before, only those that were due before the copy's fired.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn the_next_leader_fires_what_is_due() {
    let _one = ONE_AT_A_TIME.lock().await;
    let c = Cluster::open("behind-next", Duration::from_secs(600)).await;
    let first = c.leader().await;
    takes_moves(c.node(first)).await;
    copy_comes_in(c.node(first), MANY).await;
    let other = sched_op(Q, "other", 500, "tx-other", "{}");
    timers(c.node(first), vec![other]).await;
    let mut all = delivered(c.node(first), 1).await;
    assert_eq!(all, ["tx-other"]);

    for (to, old, new) in [((first + 1) % 3, "a", "b"), (first, "c", "d")] {
        // Stored and due before node `to` leads, and fired by nobody else.
        let leads = c.node(c.leader().await);
        set_switch(leads, false).await;
        let (old_txn, new_txn) = (format!("tx-{old}"), format!("tx-{new}"));
        let ops = vec![
            sched_op(Q, old, -7_200_000, &old_txn, "{}"),
            sched_op(Q, new, -1_000, &new_txn, "{}"),
        ];
        timers(leads, ops).await;
        c.leads_and_holds(to, &[old, new]).await;

        set_switch(c.node(to), true).await;
        all.extend([old_txn, new_txn]);
        assert_eq!(delivered(c.node(to), all.len()).await, all);
        assert_eq!(left(c.node(to)), MANY, "timers of the copy");
    }
    c.close().await;
}

// ---------------------------------------------------------------------------
// The planner, a cycle at a time
// ---------------------------------------------------------------------------

/// Gives apply the group's list of namespaces that are not active, as a
/// running node does. Apply judges each effect by it, and stops at one of such
/// a namespace.
struct Tells(Arc<Engine>);

impl Notify for Tells {
    fn applied(&self, _: u64, _: u64, _: &[CommandRecord]) {}
    fn wake(&self, _: &str, _: &str, _: Option<&str>) {}
    fn durable(&self, _: u64) {}
    fn engine(&self) -> Option<Arc<Engine>> {
        Some(self.0.clone())
    }
}

/// A leader's planner over a real store, one cycle at a time, as the batcher
/// runs it. What a cycle plans is in flight until the test says that it has
/// landed, or that it is lost.
pub(in crate::rsm::tests) struct Planning {
    /// It shares the node's store, which the node closes: it goes first.
    engine: Arc<Engine>,
    node: Node,
    front: Arc<DedupFront>,
    state: PlannerState,
    epoch: u64,
    cfg: PlanConfig,
    fire: TimerFireConfig,
    now_us: i64,
    in_flight: Vec<(u64, Arc<Entry>)>,
    /// The index of the last entry, landed or in flight.
    logged: u64,
    commands: u64,
}

impl Planning {
    pub(in crate::rsm::tests) fn new(tag: &str) -> Planning {
        let node = Node::new(tag);
        let v10 = u32::from(VERSION_10);
        {
            let mut w = node.store().write().expect("write");
            w.set_meta_u32(meta::CLUSTER_VERSION, v10).expect("version");
            w.commit().expect("commit");
        }
        let engine = Engine::with_knobs(node.store_arc().clone(), Knobs::from_env());
        let cfg = PlanConfig {
            // A slow machine does not cut a cycle in two.
            plan_budget_ms: 600_000,
            cycle_cluster_version: Some(v10),
            owners: engine.owners().clone(),
            ..PlanConfig::default()
        };
        Planning {
            engine,
            node,
            front: Arc::new(DedupFront::disabled()),
            state: PlannerState::default(),
            epoch: 0,
            cfg,
            fire: TimerFireConfig::default(),
            now_us: BASE_US,
            in_flight: Vec::new(),
            logged: 0,
            commands: 0,
        }
    }

    /// One cycle, with a fire step and a KV sweep after its commands: the
    /// effects of its entry.
    fn cycle(&mut self, commands: Vec<Command>) -> Vec<Effect> {
        self.now_us += 1_000;
        let keep = KeepCfg {
            epoch: self.epoch,
            verify: true,
            reset_every: 0,
        };
        let out = plan_cycle_blocking(
            self.node.store_arc(),
            &self.front,
            &mut self.state,
            keep,
            1,
            None,
            self.in_flight.clone(),
            commands,
            self.cfg.clone(),
            self.now_us,
            None,
            Some(SWEEP_LIMIT_DEFAULT),
            Some(self.fire.clone()),
            None,
            None,
        )
        .expect("a cycle");
        // The overlay goes on from cycle to cycle, and the walks with it: one
        // that was built again would begin at the front.
        let kept = &self.state.stats;
        assert_eq!((kept.fallbacks, kept.poisoned), (0, 0), "{kept:?}");
        assert!(kept.mismatches.is_empty(), "{kept:?}");
        for slot in &out.slots {
            match slot {
                Slot::Logged(_) => {}
                Slot::Immediate(answer) => panic!("not logged: {answer:?}"),
                _ => panic!("a command was not logged"),
            }
        }
        let Some(entry) = out.entry else {
            return Vec::new();
        };
        self.logged += 1;
        self.in_flight.push((self.logged, entry.clone()));
        entry.effects.clone()
    }

    /// A cycle without a command.
    pub(in crate::rsm::tests) fn ticks(&mut self) -> Vec<Effect> {
        self.cycle(Vec::new())
    }

    /// The cycle of one command, made with the request id it is given.
    pub(in crate::rsm::tests) fn runs(
        &mut self,
        command: impl FnOnce(RequestId) -> Command,
    ) -> Vec<Effect> {
        self.commands += 1;
        let command = command(rid(self.commands));
        self.cycle(vec![command])
    }

    fn catalog(&mut self, op: CatalogOp) -> Vec<Effect> {
        self.runs(|request_id| {
            Command::Catalog(CatalogCommand {
                request_id,
                tenant: TENANT.into(),
                op,
            })
        })
    }

    fn moves(&mut self, op: MoveOp) -> Vec<Effect> {
        self.catalog(CatalogOp::Move(op))
    }

    fn schedules(&mut self, ops: &[Value]) -> Vec<Effect> {
        let ops = parse_timer_ops(ops, None).expect("valid ops");
        self.runs(|request_id| {
            Command::Timers(TimersCommand {
                request_id,
                tenant: TENANT.into(),
                ops,
            })
        })
    }

    /// A copy comes in, with these rows. The group does not take it yet.
    pub(in crate::rsm::tests) fn brings(&mut self, rows: Vec<WireRow>) -> MoveSpec {
        let spec = coming(TENANT);
        for op in starts(&spec) {
            self.moves(op);
        }
        self.moves(page(&spec, rows));
        self.lands();
        spec
    }

    /// All that is in flight lands.
    pub(in crate::rsm::tests) fn lands(&mut self) {
        let tells = Arc::new(Tells(self.engine.clone()));
        let (store, dir) = (self.node.store(), self.node.path());
        let (mut applier, _) = Applier::open(store, dir, apply_cfg(), tells).expect("apply opens");
        for (index, entry) in self.in_flight.drain(..) {
            let landed = Landed {
                index,
                term: 1,
                entry,
            };
            if let Err(e) = applier.apply(&landed) {
                panic!("entry {index}: {e:?}");
            }
        }
        applier.durable_point().expect("a durable point");
    }

    /// All that is in flight is lost, with the leadership. The node leads again
    /// at once.
    fn loses(&mut self) {
        self.logged -= self.in_flight.len() as u64;
        self.in_flight.clear();
        self.epoch += 1;
        self.cfg.owners.clear_planned();
    }

    pub(in crate::rsm::tests) fn passes(&mut self, us: i64) {
        self.now_us += us;
    }

    /// A planner with an overlay of its own, over what has landed.
    fn planner<'a, R: Reads>(
        &'a self,
        r: &'a R,
    ) -> crate::rsm::store::Result<(Overlay, Planner<'a, R>)> {
        let mut ov = Overlay::new(r.next_pid()?, r.kv_version_next()?);
        ov.mark_cycle_start();
        let committed = Committed::new(r);
        let p = Planner::new(committed, self.now_us, self.cfg.clone(), &self.front, None);
        Ok((ov, p))
    }

    /// What `n` fire steps do one after the other. Nothing is logged.
    fn fires(&self, n: usize) -> Vec<FireReport> {
        let steps = self.node.store().read(|r| {
            let (mut ov, p) = self.planner(r)?;
            let mut steps = Vec::new();
            for _ in 0..n {
                let (_, report) = p.plan_timer_fire(&mut ov, &self.fire).expect("a step");
                steps.push(report);
            }
            Ok(steps)
        });
        steps.expect("read")
    }

    /// What `n` KV sweeps do one after the other: how many rows each deletes,
    /// and whether more can be due. Nothing is logged.
    pub(in crate::rsm::tests) fn sweeps(&self, n: usize) -> Vec<(usize, bool)> {
        let steps = self.node.store().read(|r| {
            let (mut ov, p) = self.planner(r)?;
            let mut steps = Vec::new();
            for _ in 0..n {
                let step = p.plan_kv_sweep(&mut ov, SWEEP_LIMIT_DEFAULT);
                let (effects, more) = step.expect("a step");
                ov.apply_effects(&effects);
                steps.push((effects.len(), more));
            }
            Ok(steps)
        });
        steps.expect("read")
    }
}

/// A step reads at most 4,096 keys of the index, whatever they are, and the
/// next one goes on behind them. So the steps find the timer to fire behind
/// any number of others, none is read twice, and the last step does not ask
/// for another. Before, each step read the same 256 again, fired none, and
/// asked for the next.
#[test]
fn a_step_goes_on_behind_the_timers_it_may_not_fire() {
    let mut p = Planning::new("ten-thousand");
    p.brings(invoices(TENANT, 10_000, BASE_US - HOUR));
    p.schedules(&[sched_op(Q, "other", 500, "tx-other", "{}")]);
    p.lands();
    p.passes(SEC);

    let steps = p.fires(4);
    let read: Vec<usize> = steps.iter().map(|s| s.read).collect();
    assert_eq!(read, [4_096, 4_096, 1_809, 0]);
    let fired: Vec<usize> = steps.iter().map(|s| s.fired).collect();
    assert_eq!(fired, [0, 0, 1, 0]);
    let more: Vec<bool> = steps.iter().map(|s| s.more).collect();
    assert_eq!(more, [true, true, false, false]);

    // The count of due timers begins there too.
    let newest = keys::timers_due(BASE_US - HOUR, TENANT, INVOICES, "k00000");
    let from = p.cfg.owners.fires_from().expect("a step ran");
    assert!(from > newest, "it begins among the copy's timers");
}

/// Timers scheduled in the past when the steps are long behind their place.
/// All of them fire, oldest first, though there are more than the walk
/// remembers one by one (4,096): it goes back to the first of them. Before,
/// the copy's timers were always the first 256, and none of these fired once
/// their entry had landed.
#[test]
fn timers_scheduled_in_the_past_all_fire() {
    const N: usize = 5_000;
    let mut p = Planning::new("in-the-past");
    // Older than those below, so they stay at the front of the index.
    p.brings(invoices(TENANT, MANY, BASE_US - 3 * HOUR));
    // Newer: the steps pass over them too, and are behind the place of those
    // below when they come.
    let newer = (0..MANY).map(|i| invoice(TENANT, &format!("n{i:03}"), BASE_US - HOUR));
    p.moves(page(&coming(TENANT), newer.collect()));
    p.lands();
    assert!(p.ticks().is_empty(), "fired one of the copy");

    let ops = (0..N).map(|i| {
        let key = format!("p{i:04}");
        let txn = format!("tx-{key}");
        sched_op(Q, &key, i as i64 - 7_200_000, &txn, "{}")
    });
    let ops: Vec<Value> = ops.collect();
    // The first 256 fire with the entry that schedules them.
    let mut fired = deletes(&p.schedules(&ops));
    for _ in 1..N.div_ceil(256) {
        p.lands();
        fired.extend(deletes(&p.ticks()));
    }
    let all: Vec<String> = (0..N).map(|i| format!("p{i:04}")).collect();
    assert!(fired == all, "{} of {N}, or not oldest first", fired.len());
}

// What follows held before too, when every step began at the front of the
// index. A walk that goes on where it was has to go back in each of these.

/// A step can read more due timers than it fires: their messages are too many
/// bytes, or older timers of the same cycle go first. The walk is behind them
/// then and has to remember them, in any group, whether a namespace ever moved
/// or not. The next steps fire them, in the order in which they are due.
#[test]
fn what_a_full_step_leaves_over_fires_in_the_next_ones() {
    let mut p = Planning::new("full");
    let four = |name: &str, first_ms: i64, payload: &str| -> Vec<Value> {
        let op = |i: i64| {
            let key = format!("{name}{i}");
            let txn = format!("tx-{key}");
            sched_op(Q, &key, first_ms + i, &txn, payload)
        };
        (0..4).map(op).collect()
    };

    // A step takes four timers, or the messages of one and a half.
    p.fire.batch = 4;
    p.fire.max_bytes = 1_500;
    let kilobyte = format!("\"{}\"", "x".repeat(1_000));
    p.schedules(&four("big", 500, &kilobyte));
    p.lands();
    p.passes(SEC);
    for next in ["big0", "big1", "big2", "big3"] {
        assert_eq!(deletes(&p.ticks()), [next]);
        p.lands();
    }

    // This step reads the four that are due, and fires the four older ones that
    // its cycle schedules.
    p.schedules(&four("new", 500, "{}"));
    p.lands();
    p.passes(SEC);
    let older = p.schedules(&four("old", -5_000, "{}"));
    assert_eq!(deletes(&older), ["old0", "old1", "old2", "old3"]);
    p.lands();
    assert_eq!(deletes(&p.ticks()), ["new0", "new1", "new2", "new3"]);

    let built = p.state.stats.rebuilt;
    assert_eq!(built, 1, "a new overlay begins at the front");
}

/// The last page of a copy and the take can be on their way at once. The walk
/// begins at the front when the take is planned, and is past the place of that
/// page's timers when they land: it begins there once more when the take has
/// landed. Each timer fires once.
#[test]
fn timers_that_land_with_the_take_fire_too() {
    let mut p = Planning::new("with-the-take");
    let copy = p.brings(invoices(TENANT, MANY, BASE_US - HOUR));
    assert!(p.ticks().is_empty(), "fired one of the copy");

    let older = (0..5).map(|i| invoice(TENANT, &format!("older{i}"), BASE_US - 2 * HOUR));
    p.moves(page(&copy, older.collect()));
    let mut fired = deletes(&p.moves(take(copy)));
    for _ in 0..3 {
        p.lands();
        fired.extend(deletes(&p.ticks()));
    }
    fired.sort();
    let copied = (0..MANY).map(|i| format!("k{i:05}"));
    let older = (0..5).map(|i| format!("older{i}"));
    let all: Vec<String> = copied.chain(older).collect();
    assert_eq!(fired, all);
}

/// A timer that an entry in flight fires is passed over, and fires once. When
/// that entry is lost, it is planned again.
#[test]
fn a_timer_whose_fire_is_lost_fires_again() {
    let mut p = Planning::new("lost");
    p.schedules(&[sched_op(Q, "a", 500, "tx-a", "{}")]);
    p.lands();
    p.passes(SEC);

    assert_eq!(deletes(&p.ticks()), ["a"]);
    assert!(p.ticks().is_empty(), "fired twice");
    p.loses();
    assert_eq!(deletes(&p.ticks()), ["a"]);
    p.lands();
    assert!(p.ticks().is_empty(), "fired twice");
}

/// A restored node serves nothing until it has checked the moves, and one that
/// was away may wait for the catalog before it serves a namespace. No row says
/// so, and no entry says when it is over: what came due meanwhile fires then
/// all the same.
#[test]
fn timers_that_came_due_while_the_node_waited_fire_after_it() {
    let mut p = Planning::new("waited");
    p.schedules(&[
        sched_op(Q, "a", 500, "tx-a", "{}"),
        sched_op(Q, "b", 5_000, "tx-b", "{}"),
    ]);
    p.lands();
    let owners = p.cfg.owners.clone();

    owners.hold();
    p.passes(SEC);
    assert!(p.ticks().is_empty(), "fired under the hold");
    owners.release_hold();
    assert_eq!(deletes(&p.ticks()), ["a"]);
    p.lands();

    owners.set_unconfirmed([NsKey::new(TENANT, "")]);
    p.passes(5 * SEC);
    assert!(p.ticks().is_empty(), "fired before the catalog said yes");
    owners.set_unconfirmed([]);
    assert_eq!(deletes(&p.ticks()), ["b"]);
}

/// The timers of a queue without a row are the tenant's home's, and wait while
/// the home moves. The queue's row can then say that it is in a namespace that
/// is active here: its timers fire from then on.
#[test]
fn the_timers_of_a_queue_that_gets_a_row_fire() {
    let mut p = Planning::new("gets-a-row");
    p.schedules(&[sched_op("orders", "waits", 500, "tx-waits", "{}")]);
    // With a row of its own, `billing` stays active here when the home leaves.
    p.catalog(CatalogOp::PlaceHere {
        namespace: BILLING.into(),
    });
    p.lands();
    let home = MoveSpec {
        id: "m-home".into(),
        namespace: String::new(),
        from: 0,
        to: 1,
        version: 3,
        ..coming(TENANT)
    };
    p.moves(MoveOp::Freeze {
        spec: home,
        max_ms: 600_000,
    });
    p.lands();
    p.passes(SEC);
    assert!(p.ticks().is_empty(), "fired while the home is frozen");

    let row = Effect::QueueUpsert {
        tenant: TENANT.into(),
        queue: "orders".into(),
        cfg: QueueConfig {
            namespace: Some(BILLING.into()),
            ..qcfg()
        },
    };
    let configure = |request_id| {
        Command::Effects(EffectsCommand {
            request_id,
            tenant: TENANT.into(),
            effects: vec![row],
        })
    };
    let mut fired = deletes(&p.runs(configure));
    p.lands();
    fired.extend(deletes(&p.ticks()));
    assert_eq!(fired, ["waits"]);
}
