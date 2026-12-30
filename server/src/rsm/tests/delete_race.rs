//! A delete racing the commands that name a partition.
//!
//! A queue delete (013), a tenant purge (031) and retention's partition delete
//! (006) take partitions away in an entry the planner may still have IN FLIGHT
//! when it plans the next command — or earlier in the SAME cycle: a delete is a
//! non-push command, so the priority lane drains it ahead of the pushes. What a
//! later command reads through the overlay must already see them gone:
//!
//! - a push to the deleted queue re-creates it with a NEW partition. An
//!   `Append` to the old pid is refused by apply (`no partition row`, fatal:
//!   the node poisons itself) once the delete's first chunk has removed a small
//!   partition's row, and files the message into a partition being deleted (it
//!   is lost with it) when the chunk has not finished;
//! - a cursor row (a seek, a consumption-engine checkpoint) never reaches a
//!   deleted pid: a `CursorSet` on a missing partition row is just as fatal.
//!
//! The first half runs the real batcher over this node's real replicator
//! (`QUEEN_RAFT_REPLICATOR`: local or openraft) and apply, behind a [`Gate`]
//! that holds proposals: a held entry is planned and proposed but not applied,
//! which is exactly "in flight" for the batcher. The delete is built the way
//! the facade builds it (`api_delete_queue`, `api_delete_tenant`: the pids
//! read from committed state, `GarbageAdd` + a first `DeleteChunk` in the same
//! entry, then chunks until no garbage is left).
//!
//! The second half drives the batcher's cycle function alone, for what the
//! planner does around a delete on its own: a delete names the partitions
//! created after the receiver read them, retention never deletes a partition
//! a push has just written, and a purge in flight hides the tenant's KV rows
//! and timers.

use std::future::Future;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bytes::Bytes;
use serde_json::json;
use tokio::sync::{mpsc, oneshot, watch};

use crate::rsm::apply::{Applier, Committed as ApplyCommitted, NoNotify, SystemClock};
use crate::rsm::batcher::{
    plan_cycle_blocking, Batcher, BatcherConfig, Command, CommandTx, KeepCfg, PlannerState, Reply,
    Submission,
};
use crate::rsm::dedup::DedupFront;
use crate::rsm::effect::{Effect, GarbageScope, Pid};
use crate::rsm::entry::{decode_entry, Entry, Outcome, PushVerdict};
use crate::rsm::facade::RsmError;
use crate::rsm::planner::deleting::{self, DeleteSteps};
use crate::rsm::planner::kv::parse_ops;
use crate::rsm::planner::timers::{parse_timer_ops, TimerFireConfig, TimersCommand};
use crate::rsm::planner::{EffectsCommand, KvCommand, PlanConfig, PushCommand};
use crate::rsm::replicator::local::{NoWaker, OpenConfig};
use crate::rsm::replicator::node::{NodeReplicator, ReplicatorKind};
use crate::rsm::replicator::{
    AppliedAt, Membership, MembershipChange, NodeId, PlannedAt, ProposeError, ReplError,
    ReplMetrics, Replicator, Role,
};
use crate::rsm::store::{HeedStore, Store, TypedReads};

use super::apply::{cfg as apply_cfg, store_opts, Node as ApplyNode};
use super::planner_harness::{item, qcfg, rid, BASE_US, TENANT};

static SEQ: AtomicU64 = AtomicU64::new(0);

fn scratch(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "queen-rsm-delete-race-{tag}-{}-{}",
        std::process::id(),
        SEQ.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("scratch dir");
    dir
}

// ---------------------------------------------------------------------------
// The gate: proposals held in plan order, released on demand
// ---------------------------------------------------------------------------

enum Held {
    Entry {
        bytes: Bytes,
        planned: Arc<Entry>,
        at: Option<PlannedAt>,
        deadline: Instant,
        reply: oneshot::Sender<Result<AppliedAt, ProposeError>>,
    },
    /// Where the log ends, behind everything held before it.
    End(oneshot::Sender<AppliedAt>),
}

/// A [`Replicator`] in front of the node's own that holds every proposal while
/// closed. The submission happens in the first poll (onto an ordered channel),
/// and ONE forwarder hands the held entries to the inner replicator in that
/// order — first-polling each one, as the batcher does — so the index order
/// is still the plan order (the submission contract, I5).
struct Gate<R: Replicator> {
    inner: Arc<R>,
    tx: mpsc::UnboundedSender<Held>,
    open: watch::Sender<bool>,
    held: AtomicU64,
    /// Every entry proposed, in plan order.
    log: std::sync::Mutex<Vec<Arc<Entry>>>,
}

impl<R: Replicator> Gate<R> {
    fn new(inner: Arc<R>) -> Arc<Gate<R>> {
        let (tx, rx) = mpsc::unbounded_channel();
        let (open, open_rx) = watch::channel(true);
        tokio::spawn(forward(inner.clone(), rx, open_rx));
        Arc::new(Gate {
            inner,
            tx,
            open,
            held: AtomicU64::new(0),
            log: std::sync::Mutex::new(Vec::new()),
        })
    }

    fn close(&self) {
        self.open.send_replace(false);
    }

    fn open(&self) {
        self.open.send_replace(true);
    }

    /// How many proposals have reached the gate.
    fn proposals(&self) -> u64 {
        self.held.load(Ordering::Acquire)
    }

    /// Wait until `n` proposals have reached the gate: the commands they carry
    /// have been planned.
    async fn wait_proposals(&self, n: u64) {
        let end = Instant::now() + Duration::from_secs(10);
        while self.proposals() < n {
            assert!(
                Instant::now() < end,
                "only {} of {n} proposals reached the gate",
                self.proposals()
            );
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    }
}

async fn forward<R: Replicator>(
    inner: Arc<R>,
    mut rx: mpsc::UnboundedReceiver<Held>,
    mut open: watch::Receiver<bool>,
) {
    while let Some(held) = rx.recv().await {
        while !*open.borrow_and_update() {
            if open.changed().await.is_err() {
                return;
            }
        }
        let inner = inner.clone();
        let (bytes, planned, at, deadline, reply) = match held {
            Held::Entry {
                bytes,
                planned,
                at,
                deadline,
                reply,
            } => (bytes, planned, at, deadline, reply),
            Held::End(reply) => {
                let end = inner.log_end();
                tokio::spawn(async move {
                    if let Ok(end) = end.await {
                        let _ = reply.send(end);
                    }
                });
                continue;
            }
        };
        let mut fut =
            Box::pin(async move { inner.propose_entry(bytes, planned, at, deadline).await });
        let mut cx = Context::from_waker(Waker::noop());
        match fut.as_mut().poll(&mut cx) {
            Poll::Ready(res) => {
                let _ = reply.send(res);
            }
            Poll::Pending => {
                tokio::spawn(async move {
                    let _ = reply.send(fut.await);
                });
            }
        }
    }
}

#[async_trait]
impl<R: Replicator> Replicator for Gate<R> {
    async fn propose(&self, entry: Bytes, deadline: Instant) -> Result<AppliedAt, ProposeError> {
        let planned = decode_entry(&entry)
            .map_err(|e| ProposeError::Refused(format!("proposal does not decode: {e:?}")))?;
        self.propose_entry(entry, Arc::new(planned), None, deadline)
            .await
    }

    fn wants_bytes(&self) -> bool {
        self.inner.wants_bytes()
    }

    async fn propose_entry(
        &self,
        entry: Bytes,
        planned: Arc<Entry>,
        at: Option<PlannedAt>,
        deadline: Instant,
    ) -> Result<AppliedAt, ProposeError> {
        let (reply, rx) = oneshot::channel();
        self.log.lock().expect("log").push(planned.clone());
        self.held.fetch_add(1, Ordering::AcqRel);
        if self
            .tx
            .send(Held::Entry {
                bytes: entry,
                planned,
                at,
                deadline,
                reply,
            })
            .is_err()
        {
            return Err(ProposeError::Fatal("gate forwarder gone".into()));
        }
        rx.await
            .unwrap_or_else(|_| Err(ProposeError::Fatal("gate reply dropped".into())))
    }

    fn log_end(&self) -> oneshot::Receiver<AppliedAt> {
        let (reply, rx) = oneshot::channel();
        let _ = self.tx.send(Held::End(reply));
        rx
    }

    fn role(&self) -> Role {
        self.inner.role()
    }

    fn watch_role(&self) -> watch::Receiver<Role> {
        self.inner.watch_role()
    }

    fn applied_notify(&self) -> Option<Arc<tokio::sync::Notify>> {
        self.inner.applied_notify()
    }

    async fn read_barrier(&self, deadline: Instant) -> Result<u64, ProposeError> {
        self.inner.read_barrier(deadline).await
    }

    fn applied_index(&self) -> u64 {
        self.inner.applied_index()
    }

    async fn transfer_leadership(
        &self,
        to: Option<NodeId>,
        deadline: Instant,
    ) -> Result<(), ReplError> {
        self.inner.transfer_leadership(to, deadline).await
    }

    async fn membership(&self) -> Membership {
        self.inner.membership().await
    }

    async fn change_membership(
        &self,
        change: MembershipChange,
        deadline: Instant,
    ) -> Result<(), ReplError> {
        self.inner.change_membership(change, deadline).await
    }

    fn metrics(&self) -> ReplMetrics {
        self.inner.metrics()
    }
}

// ---------------------------------------------------------------------------
// The fixture: store, the node's replicator, the gate, the batcher
// ---------------------------------------------------------------------------

type Node = NodeReplicator<HeedStore>;

struct Fx {
    dir: PathBuf,
    store: Arc<HeedStore>,
    repl: Arc<Node>,
    gate: Arc<Gate<Node>>,
    tx: CommandTx,
    handle: tokio::task::JoinHandle<()>,
}

fn batcher_cfg(pipeline: usize) -> BatcherConfig {
    BatcherConfig {
        pipeline,
        // Held entries must not time out while the test holds them.
        propose_ms: 30_000,
        request_expire_every_ms: 3_600_000,
        maintenance_every_ms: 0,
        ..BatcherConfig::default()
    }
}

impl Fx {
    async fn open(tag: &str, cfg: BatcherConfig) -> Fx {
        let dir = scratch(tag);
        let store = Arc::new(HeedStore::open(&dir.join("store"), &store_opts()).expect("store"));
        let kind = ReplicatorKind::from_env().expect("QUEEN_RAFT_REPLICATOR");
        let repl = Arc::new(
            NodeReplicator::open(
                kind,
                store.clone(),
                OpenConfig::new(1, dir.clone()),
                Arc::new(NoWaker),
                Arc::new(SystemClock),
            )
            .expect("open the replicator"),
        );
        // A single openraft voter elects itself; the local one leads at once.
        let mut role = repl.watch_role();
        tokio::time::timeout(Duration::from_secs(20), async {
            while !role.borrow_and_update().is_leader() {
                role.changed().await.expect("role watch");
            }
        })
        .await
        .expect("the node became leader");
        let gate = Gate::new(repl.clone());
        let batcher =
            Batcher::new(store.clone(), gate.clone(), cfg).with_reader(repl.qlog_reader());
        let (tx, handle) = batcher.spawn();
        Fx {
            dir,
            store,
            repl,
            gate,
            tx,
            handle,
        }
    }

    /// Send a command without waiting for its answer.
    async fn send(&self, command: Command) -> oneshot::Receiver<Reply> {
        let (sub, rx) = Submission::new(command);
        self.tx.send(sub).await.expect("send command");
        rx
    }

    async fn submit(&self, command: Command) -> Reply {
        self.send(command).await.await.expect("reply")
    }

    /// Wait until an independent read of the store sees `index` applied (the
    /// reply is sent on apply; the store commit follows on its cadence).
    async fn settle(&self, index: u64) {
        let end = Instant::now() + Duration::from_secs(10);
        loop {
            let applied = self
                .store
                .read(|r| r.applied_index())
                .expect("read applied");
            if applied >= index {
                return;
            }
            assert!(
                Instant::now() < end,
                "the store stayed at {applied} < {index}"
            );
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    }

    /// Whether the node still applies: a linearizable read index answers.
    async fn alive(&self) -> Result<u64, ProposeError> {
        self.repl
            .read_barrier(Instant::now() + Duration::from_secs(5))
            .await
    }

    /// The facade's `finish_delete_chunks`: bounded chunks until none of the
    /// pids is garbage any more.
    async fn finish_chunks(&self, pids: &[Pid], scope: GarbageScope, limit: u32) {
        for n in 0..10_000u64 {
            let pending = self
                .store
                .read(|r| {
                    for pid in pids {
                        if r.garbage(*pid)?.is_some() {
                            return Ok(true);
                        }
                    }
                    Ok(false)
                })
                .expect("read garbage");
            if !pending {
                return;
            }
            let chunk = effects(
                9_000_000 + n,
                vec![Effect::DeleteChunk {
                    pids: pids.to_vec(),
                    scope: scope.clone(),
                    resume: Vec::new(),
                    limit,
                }],
            );
            let (_, at) = done(&self.submit(chunk).await);
            self.settle(at).await;
        }
        panic!("the delete never finished");
    }

    async fn close(self) {
        let Fx {
            dir,
            store,
            repl,
            gate,
            tx,
            handle,
        } = self;
        drop(tx);
        let _ = handle.await;
        drop(gate);
        // The forwarder holds the last other handle; let it see the closed
        // channel before the node shuts down.
        for _ in 0..500 {
            if Arc::strong_count(&repl) == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        drop(store);
        if let Ok(node) = Arc::try_unwrap(repl) {
            let _ = tokio::task::spawn_blocking(move || node.shutdown()).await;
        }
        let _ = std::fs::remove_dir_all(&dir);
    }
}

// ---------------------------------------------------------------------------
// Commands, built the way the receivers build them
// ---------------------------------------------------------------------------

fn push(id: u64, queue: &str, partition: &str, txns: &[&str]) -> Command {
    Command::Push(PushCommand {
        request_id: rid(id),
        tenant: TENANT.to_string(),
        queue: queue.to_string(),
        partition: partition.to_string(),
        items: txns.iter().map(|t| item(t)).collect(),
        create_cfg: qcfg(),
        links: Default::default(),
    })
}

fn effects(id: u64, effects: Vec<Effect>) -> Command {
    Command::Effects(EffectsCommand {
        request_id: rid(id),
        tenant: TENANT.to_string(),
        effects,
    })
}

fn wall_us() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_micros() as i64
}

fn queue_pids(store: &HeedStore, queue: &str) -> Vec<Pid> {
    store
        .read(|r| {
            let mut pids = Vec::new();
            r.scan_queue_partitions(TENANT, queue, None, usize::MAX, &mut |pid| {
                pids.push(pid);
                true
            })?;
            Ok(pids)
        })
        .expect("read the queue's partitions")
}

/// A page of `run_queue_delete` (planner/deleting.rs): the queue's pids from
/// committed state behind a `GarbageAdd` and a first bounded chunk, the queue
/// row left in place. `limit` is the facade's 1,000; a test passes less to
/// model a partition the first chunk does not finish.
fn queue_delete(store: &HeedStore, id: u64, queue: &str, limit: u32) -> (Command, Vec<Pid>) {
    let pids = queue_pids(store, queue);
    let effs = vec![
        Effect::GarbageAdd {
            pids: pids.clone(),
            scope: GarbageScope::Queue,
            deleted_at_us: wall_us(),
        },
        Effect::DeleteChunk {
            pids: pids.clone(),
            scope: GarbageScope::Queue,
            resume: Vec::new(),
            limit,
        },
    ];
    (effects(id, effs), pids)
}

/// The queue delete of 2.11 and before: the name-keyed rows, every pid's
/// garbage and a first chunk in ONE entry. A 2.12 leader refuses to plan it
/// (`check_drops_are_empty`); an entry of this shape still applies.
fn old_queue_delete(store: &HeedStore, id: u64, queue: &str, limit: u32) -> (Command, Vec<Pid>) {
    let pids = queue_pids(store, queue);
    let mut effs = vec![Effect::QueueDelete {
        tenant: TENANT.to_string(),
        queue: queue.to_string(),
    }];
    if !pids.is_empty() {
        effs.push(Effect::GarbageAdd {
            pids: pids.clone(),
            scope: GarbageScope::Queue,
            deleted_at_us: wall_us(),
        });
        effs.push(Effect::DeleteChunk {
            pids: pids.clone(),
            scope: GarbageScope::Queue,
            resume: Vec::new(),
            limit,
        });
    }
    (effects(id, effs), pids)
}

/// `api_delete_tenant` (phase2.rs), for [`TENANT`].
fn tenant_purge(store: &HeedStore, id: u64) -> (Command, Vec<Pid>) {
    let pids = store
        .read(|r| {
            let mut queues = Vec::new();
            r.scan_queues(TENANT, usize::MAX, &mut |queue, _| {
                queues.push(queue.to_string());
                true
            })?;
            let mut pids = Vec::new();
            for queue in queues {
                r.scan_queue_partitions(TENANT, &queue, None, usize::MAX, &mut |pid| {
                    pids.push(pid);
                    true
                })?;
            }
            Ok(pids)
        })
        .expect("read the tenant's partitions");
    let mut effs = vec![Effect::TenantPurge {
        tenant: TENANT.to_string(),
    }];
    if !pids.is_empty() {
        effs.push(Effect::GarbageAdd {
            pids: pids.clone(),
            scope: GarbageScope::Tenant,
            deleted_at_us: wall_us(),
        });
        effs.push(Effect::DeleteChunk {
            pids: pids.clone(),
            scope: GarbageScope::Tenant,
            resume: Vec::new(),
            limit: 1_000,
        });
    }
    (effects(id, effs), pids)
}

// ---------------------------------------------------------------------------
// Reply helpers
// ---------------------------------------------------------------------------

/// The outcome and the commit index of a `Done`, or a failure naming what the
/// node answered instead.
fn done(reply: &Reply) -> (&Outcome, u64) {
    match reply {
        Reply::Done {
            outcome,
            at: Some(at),
        } => (outcome, at.index),
        other => panic!("expected a committed Done, got {other:?}"),
    }
}

fn created(reply: &Reply) -> (Pid, u64) {
    match done(reply).0 {
        Outcome::Push(p) => match &p.items[0] {
            PushVerdict::Created { pid, offset, .. } => (*pid, *offset),
            other => panic!("expected Created, got {other:?}"),
        },
        other => panic!("expected a push outcome, got {other:?}"),
    }
}

/// A command's reply, and whether the node survived it: a poisoned apply
/// answers the waiter `Retry` and the read index `Fatal`.
async fn reply_and_health(fx: &Fx, rx: oneshot::Receiver<Reply>, what: &str) -> Reply {
    let reply = tokio::time::timeout(Duration::from_secs(10), rx).await;
    if let Err(e) = fx.alive().await {
        panic!(
            "{what}: the node stopped applying ({e}); the command was answered {reply:?} \
             (role {:?}, applied {})",
            fx.repl.role(),
            fx.repl.applied_index(),
        );
    }
    // The local replicator learns that its apply thread stopped only at the
    // next hand-off, so its read index can still answer: the stuck applied
    // index is what shows it.
    reply
        .unwrap_or_else(|_| {
            panic!(
                "{what}: no answer; apply is stuck at index {} (role {:?}, last log index {})",
                fx.repl.applied_index(),
                fx.repl.role(),
                fx.repl.metrics().last_log_index,
            )
        })
        .expect("reply")
}

// ---------------------------------------------------------------------------
// A push racing a queue delete
// ---------------------------------------------------------------------------

/// Push one message to `q/p0` and wait until the store shows it: the
/// partition the delete will read and take away.
async fn seed(fx: &Fx, id: u64) -> Pid {
    let reply = fx.submit(push(id, "q", "p0", &["seed"])).await;
    let (pid, offset) = created(&reply);
    assert_eq!(offset, 0);
    fx.settle(done(&reply).1).await;
    pid
}

/// The message a push was answered for is the only one of a live partition
/// `pid` (its row committed, not garbage): waits for the store to show it.
async fn assert_holds_the_message(fx: &Fx, pid: Pid) {
    let end = Instant::now() + Duration::from_secs(10);
    loop {
        let (live, last) = fx
            .store
            .read(|r| {
                Ok((
                    r.garbage(pid)?.is_none(),
                    r.partition(pid)?.map(|p| p.last_offset),
                ))
            })
            .expect("read");
        if live && last == Some(0) {
            return;
        }
        assert!(
            Instant::now() < end,
            "partition {pid} does not hold the pushed message: live {live}, last offset {last:?}"
        );
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

/// A push the planner refused because its queue is being deleted: retryable,
/// and the reason is the delete (D4's hold, or D2's name still being swept).
fn assert_refused_for_the_delete(reply: &Reply, what: &str) {
    match reply {
        Reply::Refused(r) => {
            assert!(r.retryable, "{what}: a retryable refusal, got {r:?}");
            assert!(
                r.code == deleting::QUEUE_DELETING || r.code == deleting::PARTITION_DELETING,
                "{what}: refused for the delete, got {r:?}"
            );
        }
        other => panic!("{what}: expected a refusal with a retry, got {other:?}"),
    }
}

/// A command's answer, sent while the gate is closed: a refusal is answered at
/// once, anything planned waits at the gate.
async fn answered_at_once(fx: &Fx, rx: oneshot::Receiver<Reply>, what: &str) -> Reply {
    match tokio::time::timeout(Duration::from_secs(5), rx).await {
        Ok(r) => r.expect("reply"),
        Err(_) => {
            fx.gate.open();
            panic!("{what} was planned, not refused")
        }
    }
}

/// After the race: the delete finishes — its chunks, then `QueueDelete` alone
/// — and a push to the same name now creates a fresh partition that holds the
/// message.
async fn finish_and_push_again(fx: &Fx, old: Pid, pids: &[Pid], id: u64) {
    fx.finish_chunks(pids, GarbageScope::Queue, 1_000).await;
    let drop = effects(
        id,
        vec![Effect::QueueDelete {
            tenant: TENANT.to_string(),
            queue: "q".to_string(),
        }],
    );
    let (_, at) = done(&fx.submit(drop).await);
    fx.settle(at).await;
    let reply = fx.submit(push(id + 1, "q", "p0", &["again"])).await;
    let (new, offset) = created(&reply);
    assert_ne!(
        new, old,
        "the push after the delete was filed into the deleted partition"
    );
    assert_eq!(offset, 0, "a fresh partition starts at 0");
    fx.settle(done(&reply).1).await;
    assert_holds_the_message(fx, new).await;
    let gone = fx
        .store
        .read(|r| Ok(r.partition(old)?.is_none() && r.garbage(old)?.is_none()))
        .expect("read");
    assert!(gone, "the deleted partition {old} is gone");
    let bound = fx
        .store
        .read(|r| r.pid_of(TENANT, "q", "p0"))
        .expect("read");
    assert_eq!(bound, Some(new), "the name is bound to the new partition");
}

/// Same cycle: a push drained with a page of the delete that takes its
/// partition away. The delete sits in the priority lane, so the single planner
/// plans it first; the push must not reach the old partition, nor create a
/// second one under the name the old one's chunks still hold (2.12: it is
/// refused with a retry). A one-deep pipeline held full by an unrelated entry
/// makes the driver drain both in one batch.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_push_planned_after_a_queue_delete_page_in_the_same_cycle_is_refused_with_a_retry() {
    let fx = Fx::open(
        "same-cycle",
        BatcherConfig {
            planner_threads: 1,
            ..batcher_cfg(1)
        },
    )
    .await;
    let old = seed(&fx, 1).await;
    let (delete, pids) = queue_delete(&fx.store, 2, "q", 1_000);
    assert_eq!(pids, vec![old]);

    fx.gate.close();
    let blocker = fx.send(push(3, "other", "p0", &["x"])).await;
    fx.gate.wait_proposals(2).await;
    let del = fx.send(delete).await;
    let racing = fx.send(push(4, "q", "p0", &["raced"])).await;
    // Both are queued behind the full pipeline before it frees.
    tokio::time::sleep(Duration::from_millis(20)).await;
    fx.gate.open();

    let _ = done(&blocker.await.expect("blocker"));
    let del = reply_and_health(&fx, del, "the queue delete").await;
    let racing = reply_and_health(&fx, racing, "the racing push").await;
    fx.settle(done(&del).1).await;
    assert_refused_for_the_delete(&racing, "the racing push");
    finish_and_push_again(&fx, old, &pids, 5).await;
    fx.close().await;
}

/// Same cycle, on eight planning threads: the footprint scheduler plans the
/// delete on its own, in batch order (S3), so the push after it is refused
/// exactly as the single planner refuses it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn on_eight_planning_threads_a_push_after_a_queue_delete_page_in_the_same_cycle_is_refused() {
    let fx = Fx::open(
        "same-cycle-threads",
        BatcherConfig {
            planner_threads: 8,
            ..batcher_cfg(1)
        },
    )
    .await;
    let old = seed(&fx, 1).await;
    let (delete, pids) = queue_delete(&fx.store, 2, "q", 1_000);
    assert_eq!(pids, vec![old]);

    fx.gate.close();
    let blocker = fx.send(push(3, "other", "p0", &["x"])).await;
    fx.gate.wait_proposals(2).await;
    let del = fx.send(delete).await;
    let racing = fx.send(push(4, "q", "p0", &["raced"])).await;
    tokio::time::sleep(Duration::from_millis(20)).await;
    fx.gate.open();

    let _ = done(&blocker.await.expect("blocker"));
    let del = reply_and_health(&fx, del, "the queue delete").await;
    let racing = reply_and_health(&fx, racing, "the racing push").await;
    fx.settle(done(&del).1).await;
    assert_refused_for_the_delete(&racing, "the racing push");
    finish_and_push_again(&fx, old, &pids, 5).await;
    fx.close().await;
}

/// In flight: the delete's page is proposed but not applied when the push is
/// planned. The push is refused at once (never logged), whatever the page's
/// chunk does to the partition when it lands.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_push_planned_while_a_queue_delete_page_is_in_flight_is_refused_with_a_retry() {
    let fx = Fx::open("in-flight", batcher_cfg(4)).await;
    let old = seed(&fx, 1).await;
    let (delete, pids) = queue_delete(&fx.store, 2, "q", 1_000);

    fx.gate.close();
    let del = fx.send(delete).await;
    fx.gate.wait_proposals(2).await;
    let racing = fx.send(push(3, "q", "p0", &["raced"])).await;
    let racing = answered_at_once(&fx, racing, "the racing push").await;
    assert_refused_for_the_delete(&racing, "the racing push");
    fx.gate.open();

    let del = reply_and_health(&fx, del, "the queue delete").await;
    fx.settle(done(&del).1).await;
    finish_and_push_again(&fx, old, &pids, 4).await;
    fx.close().await;
}

/// In flight, and the first chunk does NOT finish the partition (a partition
/// over the facade's 1,000-row chunk; here a chunk of one row). The name row
/// still points at the old partition after the page lands, and its last chunk
/// will delete that row: a push is refused until it has, then creates the
/// partition anew.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_push_racing_the_delete_of_a_large_partition_waits_for_its_last_chunk() {
    let fx = Fx::open("large", batcher_cfg(4)).await;
    let old = seed(&fx, 1).await;
    let (delete, pids) = queue_delete(&fx.store, 2, "q", 1);

    fx.gate.close();
    let del = fx.send(delete).await;
    fx.gate.wait_proposals(2).await;
    let racing = fx.send(push(3, "q", "p0", &["raced"])).await;
    let racing = answered_at_once(&fx, racing, "the racing push").await;
    assert_refused_for_the_delete(&racing, "the racing push");
    fx.gate.open();

    let del = reply_and_health(&fx, del, "the queue delete").await;
    fx.settle(done(&del).1).await;
    let still = fx.store.read(|r| r.is_garbage(old)).expect("read");
    assert!(still, "the one-row chunk left the partition being swept");
    // Committed garbage, the name still its: refused again.
    let again = fx.submit(push(4, "q", "p0", &["again"])).await;
    assert_refused_for_the_delete(&again, "a push while the partition is swept");
    finish_and_push_again(&fx, old, &pids, 5).await;
    fx.close().await;
}
// ---------------------------------------------------------------------------
// The other deletes, and a cursor on a deleted pid
// ---------------------------------------------------------------------------

/// Retention's partition delete (006) in flight: the partition row and its
/// name go when it lands, so the push must create the partition anew.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_push_planned_while_a_partition_delete_is_in_flight_gets_a_new_partition() {
    let fx = Fx::open("partition-delete", batcher_cfg(4)).await;
    let old = seed(&fx, 1).await;

    fx.gate.close();
    let del = fx
        .send(effects(2, vec![Effect::PartitionDelete { pid: old }]))
        .await;
    fx.gate.wait_proposals(2).await;
    let racing = fx.send(push(3, "q", "p0", &["raced"])).await;
    fx.gate.wait_proposals(3).await;
    fx.gate.open();

    let _ = reply_and_health(&fx, del, "the partition delete").await;
    let racing = reply_and_health(&fx, racing, "the racing push").await;
    let (new, offset) = created(&racing);
    assert_ne!(new, old, "the push was filed into the deleted partition");
    assert_eq!(offset, 0, "a fresh partition starts at 0");
    fx.settle(done(&racing).1).await;
    let bound = fx
        .store
        .read(|r| r.pid_of(TENANT, "q", "p0"))
        .expect("read");
    assert_eq!(bound, Some(new), "the name is bound to the new partition");
    fx.close().await;
}

/// A tenant purge (031) is planned only for a tenant without partitions: the
/// one-entry purge of 2.11 is refused with a retry and leaves the partition
/// and its message alone, and the purge goes through the tenant's queues
/// first (`run_tenant_purge`). A push afterwards re-creates the queue.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_tenant_purge_with_partitions_is_refused_and_goes_through_its_queues() {
    let fx = Fx::open("tenant-purge", batcher_cfg(4)).await;
    let old = seed(&fx, 1).await;
    let (purge, pids) = tenant_purge(&fx.store, 2);
    assert_eq!(pids, vec![old]);
    match &fx.submit(purge).await {
        Reply::Refused(r) => {
            assert!(r.retryable, "a retryable refusal, got {r:?}");
            assert_eq!(r.code, deleting::QUEUE_NOT_EMPTY);
        }
        other => panic!("the one-entry purge of a tenant with a partition was {other:?}"),
    }
    assert_holds_the_message(&fx, old).await;

    let steps = FxSteps::new(&fx, false);
    let deleted = deleting::run_tenant_purge(&steps, TENANT, 8)
        .await
        .expect("the purge");
    assert_eq!(deleted, Some(1));
    let left = fx
        .store
        .read(|r| Ok((r.queue(TENANT, "q")?, r.partition(old)?, r.garbage(old)?)))
        .expect("read");
    assert_eq!(left, (None, None, None), "the tenant's queue is gone");

    let reply = fx.submit(push(3, "q", "p0", &["back"])).await;
    let (new, _) = created(&reply);
    assert_ne!(new, old, "the push was filed into the purged partition");
    fx.settle(done(&reply).1).await;
    assert_holds_the_message(&fx, new).await;
    fx.close().await;
}
/// A seek writes cursors the receiver built from committed state and submits
/// them as plain effects. One planned while the delete of its partition is in
/// flight is refused (retryable: the retry reads the partitions again), never
/// logged to reach apply after the partition row is gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_seek_planned_while_a_queue_delete_is_in_flight_is_refused() {
    let fx = Fx::open("seek", batcher_cfg(4)).await;
    let old = seed(&fx, 1).await;
    let (delete, _pids) = queue_delete(&fx.store, 2, "q", 1_000);

    fx.gate.close();
    let del = fx.send(delete).await;
    fx.gate.wait_proposals(2).await;
    let seek = effects(
        3,
        vec![Effect::CursorSet {
            pid: old,
            group: "g".to_string(),
            row: crate::rsm::store::rows::cursor_fresh(0, wall_us()),
        }],
    );
    // A refusal is answered at once; a logged seek would wait at the gate.
    let seek = tokio::time::timeout(Duration::from_secs(5), fx.send(seek).await)
        .await
        .unwrap_or_else(|_| {
            fx.gate.open();
            panic!("the seek of a partition being deleted was logged, not refused")
        })
        .expect("reply");
    match &seek {
        Reply::Refused(r) => assert!(r.retryable, "a retryable refusal, got {r:?}"),
        other => panic!("the seek of a partition being deleted was {other:?}"),
    }
    fx.gate.open();
    let _ = reply_and_health(&fx, del, "the queue delete").await;
    fx.close().await;
}

// ---------------------------------------------------------------------------
// The 2.12 delete protocol (`planner/deleting.rs`) over the real batcher
// ---------------------------------------------------------------------------

/// [`DeleteSteps`] over the fixture's batcher. With `race`, every step of the
/// delete is raced by a push to `q/p0`: one on committed state just before
/// the step, one planned while the step is in flight, and after both land the
/// names are checked ([`assert_one_live_partition_per_name`]).
struct FxSteps<'a> {
    fx: &'a Fx,
    race: bool,
    /// How many more steps are raced.
    race_left: AtomicU64,
    /// The first step was planned: a push before it is the queue's own (the
    /// delete takes it), not one that raced the delete.
    started: std::sync::atomic::AtomicBool,
    next: AtomicU64,
    /// What each racing push was answered: `Some(pid)` created there,
    /// `None` refused with a retry.
    verdicts: std::sync::Mutex<Vec<Option<Pid>>>,
}

impl<'a> FxSteps<'a> {
    fn new(fx: &'a Fx, race: bool) -> FxSteps<'a> {
        FxSteps {
            fx,
            race,
            race_left: AtomicU64::new(u64::MAX),
            started: std::sync::atomic::AtomicBool::new(false),
            next: AtomicU64::new(7_000_000),
            verdicts: std::sync::Mutex::new(Vec::new()),
        }
    }

    fn id(&self) -> u64 {
        self.next.fetch_add(1, Ordering::Relaxed)
    }

    fn record(&self, reply: &Reply) -> Option<u64> {
        match reply {
            Reply::Refused(r) => {
                assert!(r.retryable, "a racing push was refused for good: {r:?}");
                self.verdicts.lock().expect("verdicts").push(None);
                None
            }
            Reply::Done { .. } => {
                let (pid, _) = created(reply);
                self.verdicts.lock().expect("verdicts").push(Some(pid));
                Some(done(reply).1)
            }
            other => panic!("a racing push was answered {other:?}"),
        }
    }

    /// Send `command` with the gate closed and wait until it is either
    /// answered (refused: never logged) or held at the gate (planned).
    async fn planned_or_answered(
        &self,
        command: Command,
    ) -> Result<Reply, oneshot::Receiver<Reply>> {
        let before = self.fx.gate.proposals();
        let mut rx = self.fx.send(command).await;
        let end = Instant::now() + Duration::from_secs(10);
        loop {
            match rx.try_recv() {
                Ok(r) => return Ok(r),
                Err(oneshot::error::TryRecvError::Closed) => panic!("a command lost its answer"),
                Err(oneshot::error::TryRecvError::Empty) => {}
            }
            if self.fx.gate.proposals() > before {
                return Err(rx);
            }
            assert!(
                Instant::now() < end,
                "a command was neither planned nor answered"
            );
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }
}

#[async_trait]
impl DeleteSteps for FxSteps<'_> {
    fn store(&self) -> Arc<HeedStore> {
        self.fx.store.clone()
    }

    async fn submit(&self, effs: Vec<Effect>) -> Result<Reply, RsmError> {
        // One delete drives the steps, one at a time.
        let left = self.race_left.load(Ordering::Acquire);
        let raced = self.race && left > 0;
        if raced {
            self.race_left.store(left - 1, Ordering::Release);
        }
        if !raced {
            return Ok(self.fx.submit(effects(self.id(), effs)).await);
        }
        let mut last = 0u64;
        // Before the step, on committed state.
        let before = self
            .fx
            .submit(push(self.id(), "q", "p0", &["before"]))
            .await;
        if self.started.swap(true, Ordering::AcqRel) {
            if let Some(at) = self.record(&before) {
                last = last.max(at);
            }
        } else {
            last = last.max(done(&before).1);
        }
        // While the step is in flight.
        self.fx.gate.close();
        let step = self.planned_or_answered(effects(self.id(), effs)).await;
        let racing = self
            .planned_or_answered(push(self.id(), "q", "p0", &["in-flight"]))
            .await;
        self.fx.gate.open();
        let step = match step {
            Ok(r) => r,
            Err(rx) => rx.await.expect("the step's answer"),
        };
        let racing = match racing {
            Ok(r) => r,
            Err(rx) => rx.await.expect("the racing push's answer"),
        };
        if let Some(at) = self.record(&racing) {
            last = last.max(at);
        }
        if let Reply::Done { at: Some(at), .. } = &step {
            last = last.max(at.index);
        }
        self.fx.settle(last).await;
        assert_one_live_partition_per_name(&self.fx.store, "q", "p0");
        Ok(step)
    }
}

/// The partitions of `queue` named `partition` that are not being deleted.
fn live_named(store: &HeedStore, queue: &str, partition: &str) -> Vec<Pid> {
    store
        .read(|r| {
            let mut pids = Vec::new();
            r.scan_queue_partitions(TENANT, queue, None, usize::MAX, &mut |pid| {
                pids.push(pid);
                true
            })?;
            let mut live = Vec::new();
            for pid in pids {
                if r.is_garbage(pid)? {
                    continue;
                }
                if r.partition(pid)?.is_some_and(|p| p.partition == partition) {
                    live.push(pid);
                }
            }
            Ok(live)
        })
        .expect("read")
}

/// At most one live partition carries the name, and the name's row points at
/// it: a second one, or one whose name row went, splits the key's messages.
fn assert_one_live_partition_per_name(store: &HeedStore, queue: &str, partition: &str) {
    let live = live_named(store, queue, partition);
    let named = store
        .read(|r| r.pid_of(TENANT, queue, partition))
        .expect("read");
    assert!(
        live.len() <= 1,
        "{} live partitions named {queue}/{partition}: {live:?} (the name row points at {named:?})",
        live.len()
    );
    if let Some(pid) = live.first() {
        assert_eq!(
            named,
            Some(*pid),
            "the live partition {pid} of {queue}/{partition} lost its name row"
        );
    }
}

/// `count` messages to `q/p0` in pushes of 500: a partition whose delete
/// takes several 1,000-row chunks.
async fn seed_large(fx: &Fx, count: usize) -> Pid {
    let txns: Vec<String> = (0..count).map(|i| format!("seed-{i}")).collect();
    let mut pid = None;
    for (n, part) in txns.chunks(500).enumerate() {
        let refs: Vec<&str> = part.iter().map(String::as_str).collect();
        let reply = fx.submit(push(100 + n as u64, "q", "p0", &refs)).await;
        let (p, _) = created(&reply);
        assert!(pid.is_none_or(|x| x == p), "one partition");
        pid = Some(p);
        fx.settle(done(&reply).1).await;
    }
    pid.expect("a partition")
}

fn chunk_entries(fx: &Fx) -> usize {
    fx.gate
        .log
        .lock()
        .expect("log")
        .iter()
        .filter(|e| {
            e.effects
                .iter()
                .any(|eff| matches!(eff, Effect::DeleteChunk { .. }))
        })
        .count()
}

/// T1. A queue whose partition takes several chunks to delete, raced at every
/// step of its delete (before each step and while each is in flight: the
/// page, every chunk, the `QueueDelete`) by a push to the same queue and
/// partition name. At no point does the name have two live partitions, or a
/// live one without its name row; every push was refused with a retry or is
/// readable in the one partition that holds the name at the end. Before 2.12
/// the old partition's last chunk took the name of the partition a push had
/// re-created, and the next push made a third (`old=1 new=2
/// name_after_sweep=None third_created=[3]`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_queue_delete_raced_at_every_step_leaves_one_partition_per_name() {
    let fx = Fx::open("t1-hold", batcher_cfg(4)).await;
    let old = seed_large(&fx, 3_000).await;
    let steps = FxSteps::new(&fx, true);
    let end = deleting::run_queue_delete(&steps, TENANT, "q", 8, &deleting::Progress::default())
        .await
        .expect("the delete");
    assert_eq!(end, deleting::DeleteEnd::Deleted { partitions: 1 });
    assert!(
        chunk_entries(&fx) >= 3,
        "the partition took several chunks ({} entries with one)",
        chunk_entries(&fx)
    );
    // One more push, after the delete.
    let reply = fx.submit(push(9, "q", "p0", &["after"])).await;
    steps.record(&reply);
    fx.settle(done(&reply).1).await;

    let live = live_named(&fx.store, "q", "p0");
    assert_eq!(live.len(), 1, "one partition holds the name: {live:?}");
    let pid = live[0];
    assert_ne!(pid, old);
    assert_one_live_partition_per_name(&fx.store, "q", "p0");
    let verdicts = steps.verdicts.lock().expect("verdicts").clone();
    let created: Vec<Pid> = verdicts.iter().flatten().copied().collect();
    assert!(
        verdicts.iter().any(Option::is_none),
        "the pushes during the delete were refused: {verdicts:?}"
    );
    assert!(
        created.iter().all(|p| *p == pid),
        "a push was answered for a partition that is gone: {verdicts:?}, live {pid}"
    );
    let last = fx
        .store
        .read(|r| r.partition(pid).map(|p| p.map(|p| p.last_offset)))
        .expect("read");
    assert_eq!(
        last,
        Some(created.len() as i64 - 1),
        "every push answered for it is in the partition"
    );
    fx.close().await;
}

/// T1 without D4's hold (a leader that changed in the middle, or a hold of
/// 0): the pushes between the steps get through to whatever the name is
/// free for, and the names alone must stay right — the planner creates no
/// partition under a name whose old partition is still being swept, and
/// drops the queue only once it holds none.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn without_the_push_hold_a_raced_queue_delete_still_leaves_one_partition_per_name() {
    let cfg = BatcherConfig {
        plan: PlanConfig {
            deleting: Arc::new(deleting::Deleting::new(0)),
            ..PlanConfig::default()
        },
        ..batcher_cfg(4)
    };
    let fx = Fx::open("t1-nohold", cfg).await;
    let old = seed_large(&fx, 3_000).await;
    // Without the hold, a push before every step re-creates the name as soon
    // as it is free, and the delete chases it: race the first steps only.
    let steps = FxSteps::new(&fx, true);
    steps.race_left.store(12, Ordering::Release);
    let end = deleting::run_queue_delete(&steps, TENANT, "q", 64, &deleting::Progress::default())
        .await
        .expect("the delete");
    assert!(
        matches!(end, deleting::DeleteEnd::Deleted { .. }),
        "the delete converged: {end:?}"
    );
    let reply = fx.submit(push(9, "q", "p0", &["after"])).await;
    fx.settle(done(&reply).1).await;
    let live = live_named(&fx.store, "q", "p0");
    assert_eq!(live.len(), 1, "one partition holds the name: {live:?}");
    assert_ne!(live[0], old);
    assert_one_live_partition_per_name(&fx.store, "q", "p0");
    fx.close().await;
}

/// The pids every `GarbageAdd` and `DeleteChunk` of `entries` names, at most.
fn widest(entries: &[Arc<Entry>]) -> usize {
    entries
        .iter()
        .flat_map(|e| e.effects.iter())
        .map(|eff| match eff {
            Effect::GarbageAdd { pids, .. } | Effect::DeleteChunk { pids, .. } => pids.len(),
            _ => 0,
        })
        .max()
        .unwrap_or(0)
}

/// `n` partitions of `queue`, one message each, pushed concurrently.
async fn many_partitions(fx: &Fx, queue: &str, n: usize, id0: u64) {
    let mut waits = Vec::with_capacity(n);
    for i in 0..n {
        let p = format!("p{i}");
        waits.push(fx.send(push(id0 + i as u64, queue, &p, &["m"])).await);
    }
    let mut last = 0;
    for w in waits {
        last = last.max(done(&w.await.expect("reply")).1);
    }
    fx.settle(last).await;
}

/// T2. No entry of a queue delete or of a tenant purge names more than 4,096
/// partitions, however many the queue has: 10,000 here. Before 2.12 the
/// first entry named all of them (and swept their names in the same store
/// transaction): 2.6 million of them killed three brokers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_entry_of_a_delete_names_more_than_a_page_of_partitions() {
    let fx = Fx::open("t2", batcher_cfg(4)).await;
    many_partitions(&fx, "big", 10_000, 1_000_000).await;
    let seen = fx.gate.log.lock().expect("log").len();
    let steps = FxSteps::new(&fx, false);
    let end = deleting::run_queue_delete(&steps, TENANT, "big", 8, &deleting::Progress::default())
        .await
        .expect("the delete");
    assert_eq!(end, deleting::DeleteEnd::Deleted { partitions: 10_000 });
    let entries: Vec<Arc<Entry>> = fx.gate.log.lock().expect("log")[seen..].to_vec();
    assert_eq!(
        widest(&entries),
        deleting::PAGE_PIDS,
        "full pages, no wider"
    );
    let drops: Vec<&Arc<Entry>> = entries
        .iter()
        .filter(|e| {
            e.effects
                .iter()
                .any(|x| matches!(x, Effect::QueueDelete { .. }))
        })
        .collect();
    assert_eq!(drops.len(), 1, "one QueueDelete");
    assert!(
        drops[0]
            .effects
            .iter()
            .all(|x| !matches!(x, Effect::GarbageAdd { .. } | Effect::DeleteChunk { .. })),
        "the QueueDelete goes alone"
    );
    assert!(queue_pids(&fx.store, "big").is_empty());

    many_partitions(&fx, "a", 4_500, 2_000_000).await;
    many_partitions(&fx, "b", 500, 3_000_000).await;
    let seen = fx.gate.log.lock().expect("log").len();
    let purged = deleting::run_tenant_purge(&steps, TENANT, 8)
        .await
        .expect("the purge");
    assert_eq!(purged, Some(5_000));
    let entries: Vec<Arc<Entry>> = fx.gate.log.lock().expect("log")[seen..].to_vec();
    assert!(
        widest(&entries) <= deleting::PAGE_PIDS,
        "no entry wider than a page"
    );
    let queues = fx
        .store
        .read(|r| Ok((r.queue(TENANT, "a")?, r.queue(TENANT, "b")?)))
        .expect("read");
    assert_eq!(queues, (None, None), "the tenant's queues are gone");
    fx.close().await;
}

// ---------------------------------------------------------------------------
// The planning cycle alone: the delete's own planning and the leader steps
// ---------------------------------------------------------------------------
//
// These drive the batcher's cycle function (`plan_cycle_blocking`, what the
// driver runs on its planner thread) directly, naming the entries in flight
// and landing them through the real applier, with KEEP_OVERLAY verified
// against a rebuild every cycle.

struct Cycles {
    node: ApplyNode,
    state: PlannerState,
    front: Arc<DedupFront>,
    /// Planning threads: more than one plans through the footprint scheduler.
    threads: usize,
    inflight: Vec<(u64, Arc<Entry>)>,
    /// Every entry landed, in order: what a replica applies.
    log: Vec<(u64, Arc<Entry>)>,
    next_index: u64,
    applied: u64,
    wall: i64,
}

impl Cycles {
    fn new(tag: &str) -> Cycles {
        Cycles {
            node: ApplyNode::new(tag),
            state: PlannerState::default(),
            front: Arc::new(DedupFront::disabled()),
            threads: 4,
            inflight: Vec::new(),
            log: Vec::new(),
            next_index: 1,
            applied: 0,
            wall: BASE_US,
        }
    }

    fn store(&self) -> &HeedStore {
        self.node.store()
    }

    /// One cycle over everything still in flight; its entry stays in flight.
    fn plan(
        &mut self,
        batch: Vec<Command>,
        maintenance: Option<crate::rsm::maintenance::Config>,
        fire: Option<TimerFireConfig>,
    ) -> Option<Arc<Entry>> {
        let keep = KeepCfg {
            epoch: 0,
            verify: true,
            reset_every: 0,
        };
        let out = plan_cycle_blocking(
            self.node.store_arc(),
            &self.front,
            &mut self.state,
            keep,
            self.threads,
            None,
            self.inflight.clone(),
            batch,
            PlanConfig {
                plan_budget_ms: 3_600_000,
                ..PlanConfig::default()
            },
            self.wall,
            None,
            None,
            fire,
            maintenance,
            None,
        )
        .expect("plan cycle");
        assert!(
            self.state.stats.mismatches.is_empty(),
            "the kept overlay differs from a rebuild: {:#?}",
            self.state.stats.mismatches
        );
        self.wall += 1_000;
        if let Some(e) = &out.entry {
            self.inflight.push((self.next_index, e.clone()));
            self.next_index += 1;
        }
        out.entry
    }

    /// Apply every entry in flight, in order.
    fn land(&mut self) {
        let (mut a, _) = Applier::open(
            self.node.store(),
            self.node.path(),
            apply_cfg(),
            Arc::new(NoNotify),
        )
        .expect("open applier");
        for (index, e) in self.inflight.drain(..) {
            if index <= self.applied {
                continue;
            }
            self.log.push((index, e.clone()));
            a.apply(&ApplyCommitted {
                index,
                term: 1,
                entry: e,
            })
            .unwrap_or_else(|err| panic!("apply entry {index}: {err:?}"));
            self.applied = index;
        }
        a.durable_point().expect("durable point");
    }

    /// A second node that applied every entry this one landed: the same
    /// store.
    fn replica(&self, tag: &str) -> Cycles {
        let mut c = Cycles::new(tag);
        c.inflight = self.log.clone();
        c.land();
        c.next_index = self.next_index;
        c.wall = self.wall;
        c
    }

    /// Apply one command's `effects` as they are, not planned: an entry an
    /// older leader wrote.
    fn land_direct(&mut self, id: u64, effects: Vec<Effect>) {
        let (pid, kv) = self
            .store()
            .read(|r| Ok((r.next_pid()?, r.kv_version_next()?)))
            .expect("read");
        let mut e = Entry::new(self.wall, pid, kv);
        e.add_command(rid(id), Outcome::Empty, effects)
            .expect("an entry");
        self.wall += 1_000;
        self.inflight.push((self.next_index, Arc::new(e)));
        self.next_index += 1;
        self.land();
    }

    /// Chunk the pids until none is garbage (the facade's loop).
    fn finish(&mut self, pids: &[Pid], scope: GarbageScope) {
        for n in 0..1_000u64 {
            let pending = self
                .store()
                .read(|r| {
                    for pid in pids {
                        if r.garbage(*pid)?.is_some() {
                            return Ok(true);
                        }
                    }
                    Ok(false)
                })
                .expect("read garbage");
            if !pending {
                return;
            }
            let chunk = Effect::DeleteChunk {
                pids: pids.to_vec(),
                scope: scope.clone(),
                resume: Vec::new(),
                limit: 1_000,
            };
            self.plan(vec![effects(8_000_000 + n, vec![chunk])], None, None);
            self.land();
        }
        panic!("the delete never finished");
    }
}

/// A page of a delete planned twice (a `DELETE` sent again to another node
/// while the first still runs): the second names no partition the first is
/// already sweeping, in flight or committed. Apply would otherwise take those
/// partitions' share out of every group's `pending` gauge a second time.
#[test]
fn a_page_planned_twice_makes_its_partitions_garbage_once() {
    let mut c = Cycles::new("page-twice");
    let e = c
        .plan(
            vec![push(1, "q", "p0", &["a"]), push(2, "q", "p1", &["b"])],
            None,
            None,
        )
        .expect("the pushes");
    let (p0, p1) = (created_pid(&e, "q", "p0"), created_pid(&e, "q", "p1"));
    c.land();
    let garbage_added = |e: &Entry| -> Vec<Pid> {
        e.effects
            .iter()
            .filter_map(|eff| match eff {
                Effect::GarbageAdd { pids, .. } => Some(pids.clone()),
                _ => None,
            })
            .flatten()
            .collect()
    };
    // A chunk too small to finish them: they stay garbage for a while.
    let (page, read) = queue_delete(c.store(), 3, "q", 1);
    assert_eq!(read, vec![p0, p1]);
    let first = c.plan(vec![page], None, None).expect("the first page");
    assert_eq!(garbage_added(&first), vec![p0, p1]);
    // The second runner read the same partitions as live. In flight:
    let (again, _) = queue_delete(c.store(), 4, "q", 1);
    let second = c.plan(vec![again], None, None).expect("the same page");
    assert_eq!(
        garbage_added(&second),
        Vec::<Pid>::new(),
        "in flight: {:?}",
        second.effects
    );
    assert!(
        second
            .effects
            .iter()
            .any(|eff| matches!(eff, Effect::DeleteChunk { .. })),
        "its chunk still goes"
    );
    c.land();
    // And committed (the runner's read was older than this state):
    let stale = effects(
        5,
        vec![
            Effect::GarbageAdd {
                pids: vec![p0, p1],
                scope: GarbageScope::Queue,
                deleted_at_us: wall_us(),
            },
            Effect::DeleteChunk {
                pids: vec![p0, p1],
                scope: GarbageScope::Queue,
                resume: Vec::new(),
                limit: 1,
            },
        ],
    );
    let third = c.plan(vec![stale], None, None).expect("the stale page");
    assert_eq!(garbage_added(&third), Vec::<Pid>::new(), "committed");
    c.land();
    c.finish(&[p0, p1], GarbageScope::Queue);
    for pid in [p0, p1] {
        let left = c
            .store()
            .read(|r| Ok(r.partition(pid)?.is_some() || r.garbage(pid)?.is_some()))
            .expect("read");
        assert!(!left, "partition {pid} is gone");
    }
}

/// The pid a planned entry created for `queue/partition`.
fn created_pid(e: &Entry, queue: &str, partition: &str) -> Pid {
    e.effects
        .iter()
        .find_map(|eff| match eff {
            Effect::PartitionCreate {
                pid,
                queue: q,
                partition: p,
                ..
            } if q == queue && p == partition => Some(*pid),
            _ => None,
        })
        .unwrap_or_else(|| panic!("no partition {queue}/{partition} was created"))
}

fn deletes_partition(e: &Entry, pid: Pid) -> bool {
    e.effects
        .iter()
        .any(|eff| matches!(eff, Effect::PartitionDelete { pid: p } if *p == pid))
}

/// D3 (T4): `QueueDelete` is planned only for a queue without partitions.
/// Refused with a retry — and nothing of it logged — while a partition is
/// committed (live, or still being swept) or created by an entry in flight;
/// the 2.11 one-entry delete is refused the same way. The partitions and
/// their messages stay. Before 2.12 the planner added the partitions created
/// since the receiver's read to the delete's garbage, and the delete swept
/// their names while their rows were still being deleted.
#[test]
fn a_queue_delete_is_planned_only_for_a_queue_without_partitions() {
    let mut c = Cycles::new("drop-empty");
    let e = c
        .plan(vec![push(1, "q", "p0", &["a"])], None, None)
        .expect("push p0");
    let p0 = created_pid(&e, "q", "p0");
    c.land();
    let drop_q = |id| {
        effects(
            id,
            vec![Effect::QueueDelete {
                tenant: TENANT.to_string(),
                queue: "q".to_string(),
            }],
        )
    };
    let holds = |c: &Cycles, pid: Pid, last: i64| {
        let (live, row) = c
            .store()
            .read(|r| {
                Ok((
                    !r.is_garbage(pid)?,
                    r.partition(pid)?.map(|p| p.last_offset),
                ))
            })
            .expect("read");
        assert!(live, "partition {pid} is live");
        assert_eq!(row, Some(last), "partition {pid} keeps its messages");
    };

    // The 2.11 shape, and QueueDelete alone, with p0 committed.
    let (old, read) = old_queue_delete(c.store(), 2, "q", 1_000);
    assert_eq!(read, vec![p0]);
    assert!(
        c.plan(vec![old], None, None).is_none(),
        "the one-entry delete was planned"
    );
    assert!(
        c.plan(vec![drop_q(3)], None, None).is_none(),
        "QueueDelete with p0 live was planned"
    );
    holds(&c, p0, 0);

    // p0 being swept (a page landed, its chunk too small to finish it).
    let (page, _) = queue_delete(c.store(), 4, "q", 1);
    c.plan(vec![page], None, None).expect("the page");
    c.land();
    assert!(c.store().read(|r| r.is_garbage(p0)).expect("read"));
    assert!(
        c.plan(vec![drop_q(5)], None, None).is_none(),
        "QueueDelete over a partition being swept"
    );
    c.finish(&[p0], GarbageScope::Queue);

    // A partition created by an entry in flight.
    let e = c
        .plan(vec![push(6, "q", "p1", &["b", "c"])], None, None)
        .expect("push p1");
    let p1 = created_pid(&e, "q", "p1");
    assert!(
        c.plan(vec![drop_q(7)], None, None).is_none(),
        "QueueDelete over a partition in flight"
    );
    c.land();
    holds(&c, p1, 1);
    assert!(c
        .store()
        .read(|r| r.queue(TENANT, "q"))
        .expect("read")
        .is_some());

    // Empty: planned.
    let (page, _) = queue_delete(c.store(), 8, "q", 1_000);
    c.plan(vec![page], None, None).expect("the page");
    c.land();
    c.finish(&[p1], GarbageScope::Queue);
    c.plan(vec![drop_q(9)], None, None)
        .expect("QueueDelete of an empty queue");
    c.land();
    assert!(c
        .store()
        .read(|r| r.queue(TENANT, "q"))
        .expect("read")
        .is_none());
}

/// The proof of 2026-11-30 under the 2.12 protocol: a queue whose partition
/// takes more than one chunk to delete, and a push to the same queue and key
/// while it is swept. The old partition's last chunk deletes the name row
/// whichever pid it points at; the push is refused until then (D2), so it
/// never re-creates the name for that chunk to take. Before 2.12 (the
/// one-entry delete swept the name first) the run read `old=1 new=2
/// name_after_sweep=None third_created=[3] queue_partitions=[2, 3]`. The
/// one-entry delete itself is now refused (see
/// [`a_queue_delete_is_planned_only_for_a_queue_without_partitions`]).
#[test]
fn an_old_partitions_last_chunk_leaves_a_recreated_name_alone() {
    let mut c = Cycles::new("recreate");
    let e = c
        .plan(vec![push(1, "q", "p0", &["a"])], None, None)
        .expect("push p0");
    let old = created_pid(&e, "q", "p0");
    c.land();

    // The page lands with a first chunk too small to finish the partition.
    let (page, read) = queue_delete(c.store(), 2, "q", 1);
    assert_eq!(read, vec![old]);
    c.plan(vec![page], None, None).expect("the page");
    c.land();
    let still = c.store().read(|r| r.is_garbage(old)).expect("read");
    assert!(still, "the old partition is still being swept");

    // The same queue and key, again: refused, nothing created.
    let e = c.plan(vec![push(3, "q", "p0", &["b"])], None, None);
    assert!(
        e.is_none(),
        "a partition was created under a name being swept: {e:?}"
    );

    // The old partition's sweep finishes; the queue goes.
    c.finish(&[old], GarbageScope::Queue);
    c.plan(
        vec![effects(
            4,
            vec![Effect::QueueDelete {
                tenant: TENANT.to_string(),
                queue: "q".to_string(),
            }],
        )],
        None,
        None,
    )
    .expect("the QueueDelete");
    c.land();
    // Two pushes to the key: one partition, holding both.
    let e = c
        .plan(vec![push(5, "q", "p0", &["c"])], None, None)
        .expect("push p0 again");
    let new = created_pid(&e, "q", "p0");
    assert_ne!(old, new, "a new partition");
    c.land();
    let e = c
        .plan(vec![push(6, "q", "p0", &["d"])], None, None)
        .expect("push p0 a third time");
    let third: Vec<Pid> = e
        .effects
        .iter()
        .filter_map(|eff| match eff {
            Effect::PartitionCreate { pid, .. } => Some(*pid),
            _ => None,
        })
        .collect();
    c.land();
    assert!(third.is_empty(), "a third partition was created: {third:?}");
    let named = c
        .store()
        .read(|r| r.pid_of(TENANT, "q", "p0"))
        .expect("read");
    assert_eq!(named, Some(new), "the name is the new partition's");
    assert_eq!(queue_pids(c.store(), "q"), vec![new], "one partition");
}

/// [`DeleteSteps`] over a [`Cycles`]: each step planned in its own cycle and
/// landed. A command planned into no entry was refused.
struct CyclesSteps {
    c: std::sync::Mutex<Cycles>,
    next: AtomicU64,
}

#[async_trait]
impl DeleteSteps for CyclesSteps {
    fn store(&self) -> Arc<HeedStore> {
        self.c.lock().expect("cycles").node.store_arc().clone()
    }

    async fn submit(&self, effs: Vec<Effect>) -> Result<Reply, RsmError> {
        let mut c = self.c.lock().expect("cycles");
        let id = self.next.fetch_add(1, Ordering::Relaxed);
        let planned = c.plan(vec![effects(id, effs)], None, None);
        c.land();
        Ok(match planned {
            Some(_) => Reply::Done {
                outcome: Outcome::Empty,
                at: None,
            },
            None => Reply::Refused(crate::rsm::planner::Refusal::retry(
                deleting::QUEUE_NOT_EMPTY,
                "planned into no entry",
            )),
        })
    }
}

/// The replicated keyspaces that say what a queue delete left, by name: all
/// of them but the ones every entry writes (the applied index and the
/// request ids, which differ with the number of entries).
fn delete_digest(store: &HeedStore) -> Vec<(&'static str, u128, u64)> {
    store
        .read(|r| Ok(crate::rsm::apply::state_digest(r).expect("digest")))
        .expect("read")
        .per_keyspace
        .into_iter()
        .filter(|(n, _, _)| !matches!(*n, "meta" | "request_ids" | "request_expiry"))
        .collect()
}

/// T3. The 2.12 delete leaves exactly what the one-entry delete of 2.11
/// leaves: the same store built twice (messages in three partitions and in
/// another queue, two groups at different positions, dead letters, retained
/// bytes), the queue deleted the old way on one — the 2.11 entry applied as
/// it is — and the new way on the other: every row and every counter left is
/// equal. The new way settles the gauges of a queue that still exists, one
/// partition at a time, where the old one settled them from the queue's own
/// counters in one go.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_new_queue_delete_leaves_what_the_old_one_left() {
    let mut a = Cycles::new("t3-old");
    let e = a
        .plan(
            vec![
                push(1, "q", "p0", &["a", "b", "c", "d", "e"]),
                push(2, "q", "p1", &["f", "g", "h"]),
                push(3, "keep", "k0", &["i", "j"]),
            ],
            None,
            None,
        )
        .expect("pushes");
    let (p0, p1) = (created_pid(&e, "q", "p0"), created_pid(&e, "q", "p1"));
    a.land();
    let group = |n: u64, g: &str| Effect::GroupUpsert {
        tenant: TENANT.to_string(),
        queue: "q".to_string(),
        group: g.to_string(),
        meta: super::apply::group_meta(n, BASE_US),
    };
    a.plan(
        vec![effects(4, vec![group(1, "g1"), group(2, "g2")])],
        None,
        None,
    )
    .expect("groups");
    a.land();
    let e = a
        .plan(
            vec![push(5, "q", "p2", &["k", "l"]), push(6, "q", "p0", &["m"])],
            None,
            None,
        )
        .expect("pushes after the groups");
    let p2 = created_pid(&e, "q", "p2");
    a.land();
    let cursor = |pid: Pid, g: &str, committed: i64| Effect::CursorSet {
        pid,
        group: g.to_string(),
        row: super::planner_harness::cursor_row(committed),
    };
    let dead = |n: u64, pid: Pid, offset: i64| Effect::DlqInsert {
        dlq_id: super::apply::uuid(900 + n),
        tenant: TENANT.to_string(),
        queue: "q".to_string(),
        pid,
        group: "g1".to_string(),
        offset,
        message_id: None,
        txn: format!("dead-{n}"),
        payload: b"{}".to_vec(),
        error: "boom".to_string(),
        retry_count: 3,
        failed_at_us: BASE_US,
        headers: Vec::new(),
    };
    a.plan(
        vec![effects(
            7,
            vec![
                cursor(p0, "g1", 2),
                cursor(p1, "g1", 0),
                cursor(p0, "g2", 4),
                cursor(p2, "g2", 1),
                dead(1, p0, 1),
                dead(2, p1, 0),
            ],
        )],
        None,
        None,
    )
    .expect("cursors and dead letters");
    a.land();
    let pids = queue_pids(a.store(), "q");
    assert_eq!(pids, vec![p0, p1, p2]);

    let b = a.replica("t3-new");
    assert_eq!(
        delete_digest(a.store()),
        delete_digest(b.store()),
        "the same store twice"
    );

    // The old way: the 2.11 entry as it is, then its chunks.
    a.land_direct(
        100,
        vec![
            Effect::QueueDelete {
                tenant: TENANT.to_string(),
                queue: "q".to_string(),
            },
            Effect::GarbageAdd {
                pids: pids.clone(),
                scope: GarbageScope::Queue,
                deleted_at_us: BASE_US,
            },
            Effect::DeleteChunk {
                pids: pids.clone(),
                scope: GarbageScope::Queue,
                resume: Vec::new(),
                limit: 3,
            },
        ],
    );
    for n in 0..1_000u64 {
        let pending = a
            .store()
            .read(|r| {
                for pid in &pids {
                    if r.is_garbage(*pid)? {
                        return Ok(true);
                    }
                }
                Ok(false)
            })
            .expect("read");
        if !pending {
            break;
        }
        a.land_direct(
            101 + n,
            vec![Effect::DeleteChunk {
                pids: pids.clone(),
                scope: GarbageScope::Queue,
                resume: Vec::new(),
                limit: 3,
            }],
        );
    }

    // The new way, through the planner.
    let steps = CyclesSteps {
        c: std::sync::Mutex::new(b),
        next: AtomicU64::new(200),
    };
    let end = deleting::run_queue_delete(&steps, TENANT, "q", 8, &deleting::Progress::default())
        .await
        .expect("the delete");
    assert_eq!(end, deleting::DeleteEnd::Deleted { partitions: 3 });
    let b = steps.c.into_inner().expect("cycles");

    let (old, new) = (delete_digest(a.store()), delete_digest(b.store()));
    for ((name, x, rows_a), (_, y, rows_b)) in old.iter().zip(new.iter()) {
        assert!(
            x == y,
            "keyspace {name} differs: {rows_a} rows the old way, {rows_b} the new way"
        );
    }
    let left = b
        .store()
        .read(|r| {
            Ok((
                r.queue(TENANT, "q")?.is_none(),
                r.queue(TENANT, "keep")?.is_some(),
            ))
        })
        .expect("read");
    assert_eq!(left, (true, true), "q is gone, keep is not");
}

fn retention_setup(tag: &str) -> (Cycles, Pid, Pid, crate::rsm::maintenance::Config) {
    let mut c = Cycles::new(tag);
    let e = c
        .plan(
            vec![push(1, "q", "p0", &["a"]), push(2, "q", "p1", &["b"])],
            None,
            None,
        )
        .expect("the pushes");
    let (p0, p1) = (created_pid(&e, "q", "p0"), created_pid(&e, "q", "p1"));
    c.land();
    // Retention has already dropped their one message each.
    let marks = [p0, p1]
        .into_iter()
        .map(|pid| Effect::Watermark {
            pid,
            log_start: 1,
            txns_start: 1,
            rows: None,
        })
        .collect();
    c.plan(vec![effects(3, marks)], None, None);
    c.land();
    // Two days on, with a one-day cleanup: both are idle and empty — dead.
    c.wall += 2 * 86_400 * 1_000_000;
    let cfg = crate::rsm::maintenance::Config {
        partition_cleanup_s: 86_400,
        ..crate::rsm::maintenance::Config::default()
    };
    (c, p0, p1, cfg)
}

/// Retention runs after the cycle's commands and judges a partition dead from
/// committed state. A push to it earlier in the SAME cycle makes it live: the
/// delete must wait, or it drops the message the push was answered for.
#[test]
fn retention_does_not_delete_a_partition_a_push_wrote_in_the_same_cycle() {
    let (mut c, p0, p1, cfg) = retention_setup("retention-same-cycle");
    let e = c
        .plan(vec![push(4, "q", "p0", &["c"])], Some(cfg), None)
        .expect("the push and retention");
    assert!(!deletes_partition(&e, p0), "p0 was just written");
    assert!(deletes_partition(&e, p1), "p1 is still dead");
    c.land();
    let row = c
        .store()
        .read(|r| r.partition(p0))
        .expect("read")
        .expect("p0 survives");
    assert_eq!(row.last_offset, 1, "the pushed message is there");
}

/// The same with the push in an entry still in flight.
#[test]
fn retention_does_not_delete_a_partition_a_push_in_flight_writes() {
    let (mut c, p0, p1, cfg) = retention_setup("retention-in-flight");
    c.plan(vec![push(4, "q", "p0", &["c"])], None, None)
        .expect("the push");
    let e = c.plan(Vec::new(), Some(cfg), None).expect("retention");
    assert!(!deletes_partition(&e, p0), "p0 is being written");
    assert!(deletes_partition(&e, p1), "p1 is still dead");
    c.land();
    let row = c
        .store()
        .read(|r| r.partition(p0))
        .expect("read")
        .expect("p0 survives");
    assert_eq!(row.last_offset, 1, "the pushed message is there");
}

/// A cleanup age in seconds shorter than the queue's dedup window waits for
/// the window: the partition's rows hold the hashes a repeated push is
/// checked against, so deleted inside it a retried push would be stored twice.
#[test]
fn a_cleanup_age_in_seconds_still_waits_for_the_dedup_window() {
    let mut c = Cycles::new("cleanup-seconds");
    let mut first = push(1, "q", "p0", &["a"]);
    if let Command::Push(p) = &mut first {
        p.create_cfg.dedup_window_seconds = 3_600;
    }
    let e = c.plan(vec![first], None, None).expect("the push");
    let p0 = created_pid(&e, "q", "p0");
    c.land();
    // Retention has already dropped its one message.
    let mark = Effect::Watermark {
        pid: p0,
        log_start: 1,
        txns_start: 1,
        rows: None,
    };
    c.plan(vec![effects(2, vec![mark])], None, None);
    c.land();
    let cfg = crate::rsm::maintenance::Config {
        partition_cleanup_s: 600,
        ..crate::rsm::maintenance::Config::default()
    };

    // Idle 20 minutes: past the 10-minute age, inside the hour's window.
    c.wall += 20 * 60 * 1_000_000;
    let e = c.plan(Vec::new(), Some(cfg.clone()), None);
    assert!(
        !e.is_some_and(|e| deletes_partition(&e, p0)),
        "deleted inside the dedup window"
    );
    c.land();

    // Idle 61 minutes: past both.
    c.wall += 41 * 60 * 1_000_000;
    let e = c.plan(Vec::new(), Some(cfg), None).expect("retention");
    assert!(
        deletes_partition(&e, p0),
        "kept past the age and the window"
    );
}

fn kv_put(id: u64, tenant: &str, key: &str, value: i64, expect: Option<u64>) -> Command {
    let mut op = json!({"op":"put","ns":"n","key":key,"value":{"v":value},"forever":true});
    if let Some(v) = expect {
        op["expect"] = json!(v);
    }
    Command::Kv(KvCommand {
        request_id: rid(id),
        tenant: tenant.to_string(),
        ops: parse_ops(
            &[op],
            tenant,
            false,
            511,
            crate::rsm::planner::kv::MAX_VALUE_BYTES_DEFAULT,
        )
        .expect("kv op"),
    })
}

fn timer_now(id: u64, tenant: &str, key: &str) -> Command {
    let op = json!({
        "op":"schedule","queue":"qt","timerKey":key,
        "delayMs": 0, "txn": format!("{tenant}-{key}"), "payload": "e30=",
    });
    Command::Timers(TimersCommand {
        request_id: rid(id),
        tenant: tenant.to_string(),
        ops: parse_timer_ops(&[op], Some("svc")).expect("timer op"),
    })
}

/// A tenant purge in flight deletes the tenant's KV rows and timers when it
/// applies: a conditional write planned after it is judged against an absent
/// row, and a due timer of the purged tenant does not fire (it would re-create
/// the queue the purge removes). Another tenant is untouched.
#[test]
fn a_purge_in_flight_hides_the_tenants_kv_rows_and_timers() {
    const OTHER: &str = "t2";
    let mut c = Cycles::new("purge-kv-timers");
    c.plan(
        vec![
            kv_put(1, TENANT, "k", 1, None),
            kv_put(2, OTHER, "k", 1, None),
            timer_now(3, TENANT, "x"),
            timer_now(4, OTHER, "x"),
        ],
        None,
        None,
    )
    .expect("keys and timers");
    c.land();
    let version = |tenant: &str| {
        c.store()
            .read(|r| r.kv(tenant, "n", "k"))
            .expect("read")
            .expect("the key")
            .version
    };
    let (mine, other) = (version(TENANT), version(OTHER));

    let (purge, pids) = tenant_purge(c.store(), 5);
    assert!(pids.is_empty(), "no partitions yet");
    c.plan(vec![purge], None, None).expect("the purge");
    let e = c
        .plan(
            vec![
                kv_put(6, TENANT, "k", 2, Some(mine)),
                kv_put(7, OTHER, "k", 2, Some(other)),
            ],
            None,
            Some(TimerFireConfig::default()),
        )
        .expect("the other tenant's write and fire");
    let names = |tenant: &str| {
        e.effects.iter().any(|eff| match eff {
            Effect::KvPut { tenant: t, .. }
            | Effect::TimerDelete { tenant: t, .. }
            | Effect::QueueUpsert { tenant: t, .. }
            | Effect::PartitionCreate { tenant: t, .. } => t == tenant,
            _ => false,
        })
    };
    assert!(
        !names(TENANT),
        "a write or a fire of the purged tenant was planned: {:?}",
        e.effects
    );
    assert!(
        names(OTHER),
        "the other tenant's write and fire were planned"
    );
    c.land();
    let row = c.store().read(|r| r.kv(TENANT, "n", "k")).expect("read");
    assert!(row.is_none(), "the purged key came back: {row:?}");
    let queue = c.store().read(|r| r.queue(TENANT, "qt")).expect("read");
    assert!(queue.is_none(), "a purged timer re-created its queue");
}

/// The retention walk visits at most `visit_cap` partitions of a queue per pass
/// and resumes where the last pass stopped: five dead partitions under a cap of
/// two go in passes of 2, 2 and 1, each exactly once — a queue with a million
/// partitions no longer has all of them read on the planning thread every pass.
#[test]
fn retention_walks_a_queue_in_bounded_resumable_passes() {
    let mut c = Cycles::new("retention-walk");
    let names = ["p0", "p1", "p2", "p3", "p4"];
    let e = c
        .plan(
            names
                .iter()
                .enumerate()
                .map(|(i, n)| push(i as u64 + 1, "q", n, &["m"]))
                .collect(),
            None,
            None,
        )
        .expect("the pushes");
    let pids: Vec<Pid> = names.iter().map(|n| created_pid(&e, "q", n)).collect();
    c.land();
    let marks = pids
        .iter()
        .map(|&pid| Effect::Watermark {
            pid,
            log_start: 1,
            txns_start: 1,
            rows: None,
        })
        .collect();
    c.plan(vec![effects(10, marks)], None, None);
    c.land();
    c.wall += 2 * 86_400 * 1_000_000;
    let cfg = crate::rsm::maintenance::Config {
        partition_cleanup_s: 86_400,
        visit_cap: 2,
        ..crate::rsm::maintenance::Config::default()
    };
    let mut deleted: Vec<Pid> = Vec::new();
    let mut per_pass: Vec<usize> = Vec::new();
    for _ in 0..3 {
        let e = c
            .plan(Vec::new(), Some(cfg.clone()), None)
            .expect("a retention pass");
        let now: Vec<Pid> = pids
            .iter()
            .copied()
            .filter(|&p| deletes_partition(&e, p))
            .collect();
        per_pass.push(now.len());
        deleted.extend(now);
        c.land();
    }
    assert_eq!(per_pass, vec![2, 2, 1], "bounded passes: {per_pass:?}");
    deleted.sort_unstable();
    let mut want = pids.clone();
    want.sort_unstable();
    assert_eq!(deleted, want, "every partition exactly once");
}
