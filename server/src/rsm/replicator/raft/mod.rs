//! The openraft replicator: the Raft protocol from openraft, everything else
//! from the RSM.
//!
//! openraft decides who leads, which entries are committed and in what order
//! they apply. It stores nothing of its own:
//!
//! - its **log** is the queue logs ([`log_store::LogStore`]): the same group
//!   write and the same single fsync the local replicator does, the entry
//!   record now carrying its term;
//! - its **state machine** is the apply thread ([`state_machine::QueenSm`]);
//! - its **snapshot** is the store's durable checkpoint, copied with the queue
//!   logs when a follower needs one ([`snapshot`]).
//!
//! openraft runs on a runtime of its own (`queen-raft-*` threads), with the
//! Raft RPC server of a cluster node, so request handling load never delays an
//! election or a commit.
//!
//! # One node or a cluster
//!
//! Without `QUEEN_RAFT_PEERS` the node is a single voter with no network. With
//! it ([`cluster::ClusterConfig`]) the node serves the Raft RPCs on
//! `QUEEN_RAFT_LISTEN` and reaches its peers over HTTP ([`network`]). Only the
//! leader plans and proposes; a follower's facade forwards client requests to
//! the leader (`handlers/raft.rs`).
//!
//! # Changing the membership, and the repairs an operator can make
//!
//! - The membership changes (`/api/v1/system/raft/membership/*`): add a learner,
//!   promote learners, set the voters, remove a member — checked on the leader
//!   so that none leaves the cluster without a quorum ([`admin`]); a follower
//!   forwards them there. Once committed, the membership in the log is the
//!   cluster's, whatever `QUEEN_RAFT_PEERS` lists ([`cluster`]).
//! - A node that joins an existing cluster never initializes one
//!   ([`RaftOpts::join`]).
//! - `QUEEN_RAFT_FORCE_RECOVER`: a survivor of a lost majority becomes its
//!   cluster's only voter, at boot ([`repair`]).
//! - `QUEEN_RAFT_APPLY_SKIP`: an entry apply refuses deterministically is
//!   replaced by a skip marker in every node's log, at boot, and applies as a
//!   no-op ([`repair`], `apply::execute_skip_marker`).
//!
//! # Proposals and the plan order (I5, WP-1.11 F-1)
//!
//! [`Replicator::propose_entry`] puts the entry on an unbounded channel in its
//! synchronous prefix — the batcher's first poll — and one task hands the
//! entries to openraft in channel order. openraft assigns indexes in the order
//! it receives writes, so the index order is the plan order. Each write names
//! the entry it was planned on, and openraft appends it right after that one or
//! not at all ([`Submitter`]).
//!
//! # Leadership (I13)
//!
//! The role this replicator reports is `Leader` only once the leader has
//! APPLIED an entry of its own term (the blank entry openraft writes on
//! election). Everything before it is then applied too, so the batcher plans
//! over complete committed state. It counts the indexes of its entries from the
//! log's end as openraft gives it ([`Replicator::log_end`]), and they are exact:
//! nothing but the batcher appends while this node leads, and a membership
//! change pauses it first (`admin::change_on_leader`). An entry planned for any
//! other place is refused by the log ([`Submitter`]).
//!
//! # The log's life
//!
//! An entry stays in memory until it is applied here AND every live follower
//! has it (or the cache is over its cap), then lives on in the queue logs. A
//! background step (the purge driver in [`watch`]) builds a snapshot at the
//! store's durable index and lets openraft purge the log behind it — but never
//! past what a live follower still needs. Retention reclaims queue-log files
//! only below the purge point ([`log_store::FloorGate`]). A follower that was
//! away for longer than `QUEEN_RAFT_PURGE_HOLD_S` gets a snapshot instead.

mod admin;
pub mod before_catalog;
pub use admin::QuiesceHook;
pub mod cluster;
pub(crate) mod forward;
mod health;
/// The source side of a cluster link: a node's log as a standby reads it.
pub mod link;
pub(crate) mod log_store;
mod members;
mod network;

/// The Raft RPC client, for a call to a raft group this node does not run:
/// the group router's remote groups (`facade/groups/remote.rs`).
pub(crate) mod rpc_client {
    pub(crate) use super::network::{http_client, post, post_with_room, Fail, HttpClient, Read};
    pub(crate) use super::shared_port::{answers, refresh, url};
}
mod repair;
/// One Raft port for every raft group of a node (PLAN_NAMESPACES.md decision 4).
pub(crate) mod shared_port;
pub mod snapshot;
pub(crate) mod state_machine;
mod stream;
pub(crate) mod traffic;
pub mod types;
mod waiters;
mod wire;

pub use self::admin::MembershipStatus;
pub use self::repair::SkipSpec;

use std::collections::{BTreeMap, HashMap};
use std::io;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bytes::Bytes;
use openraft::async_runtime::WatchReceiver;
use openraft::errors::{ClientWriteError, ForwardReason, InitializeError, RaftError};
use openraft::impls::ProgressResponder;
use openraft::raft::{ReadPolicy, WriteOption};
use openraft::{ServerState, SnapshotPolicy};
use tokio::sync::{mpsc, oneshot, watch, Notify as ApplyWake};

pub use self::cluster::ClusterConfig;
use self::log_store::{FloorGate, LogStore, OpenCfg, Poison};
use self::network::{HttpNetwork, NoNetwork};
use self::snapshot::{RecvCtx, Restart, SendCtx};
use self::state_machine::QueenSm;
use self::types::{
    applied_log_id, rsm_index, term_of, AppEntry, LogId, Node, QueenNode, TypeConfig,
};
use super::local::{OpenConfig, PartitionLookup, Waker};
use super::{
    AppliedAt, Membership, MembershipChange, NodeId, PlannedAt, ProposeError, ReplError,
    ReplMetrics, Replicator, Role,
};
use crate::config::env_positive;
use crate::rsm::apply::{self, ApplyStats, Notify};
use crate::rsm::qlog::set::{QLogReader, QLogSet};
use crate::rsm::store::{Store, TypedReads};

pub(crate) type RaftHandle<S> = openraft::Raft<TypeConfig, QueenSm<S>>;
type WriteResponder = openraft::alias::WriteResponderOf<TypeConfig>;

/// State shared by the replicator, the state machine and the apply thread's
/// notifier.
pub(crate) struct Shared {
    node_id: NodeId,
    /// Which raft group of its node this is ([`ClusterConfig::group`]): where
    /// its peers serve it ([`shared_port`]).
    group: usize,
    applied_index: Arc<AtomicU64>,
    /// The term of the last entry applied here: moves with the first entry of
    /// each term, before the applied index is published to who waits for it.
    applied_term: watch::Sender<u64>,
    durable_index: AtomicU64,
    proposals: AtomicU64,
    poison: Poison,
    /// RSM index → the state machine call waiting for that entry's apply.
    waiters: Mutex<HashMap<u64, oneshot::Sender<AppliedAt>>>,
    /// Pulsed when the applied index advances (the batcher's driver-notify).
    applied_notify: Arc<ApplyWake>,
    /// The callers waiting for this node to apply an index
    /// ([`RaftReplicator::wait_applied`]; `applied_notify` wakes ONE waiter
    /// per pulse, the batcher's), and those waiting for it to know an index
    /// committed ([`RaftReplicator::wait_committed`]).
    edge: Edge,
    /// On the leader: the openraft index every live follower has replicated
    /// (the cache keeps entries above it). `u64::MAX` otherwise.
    replicated: AtomicU64,
    /// RSM index → term, at every index where the applied term changed: the
    /// term of the store's durable index, for a snapshot.
    terms: Mutex<BTreeMap<u64, u64>>,
    last_term: AtomicU64,
    /// Set when a received snapshot waits for a restart.
    restart: Arc<Restart>,
    /// The leader's client address while another node leads, kept by the
    /// watch task: a follower forwards every client request there.
    leader_http: std::sync::RwLock<Option<Arc<str>>>,
    /// The leader's Raft RPC address while another node leads: where a
    /// follower sends its prepared commands and read-index requests.
    leader_raft: std::sync::RwLock<Option<Arc<str>>>,
    /// Plans a follower's prepared command on this node (set by the facade).
    remote: Arc<std::sync::OnceLock<RemoteHandler>>,
    /// Answers a peer's gather of this node's node-local dashboard data
    /// (`/raft/v1/local`, set by the facade; PLAN_RAFT.md D17).
    local: Arc<std::sync::OnceLock<RemoteHandler>>,
    /// Answers a call of this group from a node that does not run it
    /// (`/raft/v1/call`, set by the group router's builder;
    /// `facade/groups/remote.rs`).
    call: Arc<std::sync::OnceLock<RemoteHandler>>,
    /// Who is in the cluster and when the leader last heard from each member:
    /// published on every append while this node leads, received on the
    /// leader's appends while it follows ([`members`]).
    members: Arc<members::MembersState>,
    /// The operator's membership changes ([`admin`]): one at a time, and the
    /// thresholds their checks use. Shared with the Raft RPC server, which runs
    /// the changes a follower forwards.
    admin: Arc<admin::AdminCtx>,
    /// The entry apply refused, when it did (this node then stops).
    apply_failure: Mutex<Option<apply::ApplyFailure>>,
    /// `<data_dir>/raft`: the vote, the commit point, and the operator
    /// repairs' records ([`repair`]).
    state_dir: PathBuf,
    /// The standbys reading this node's log, and how far each has got: the
    /// purge driver keeps what they still need ([`link`]).
    link_holds: link::Holds,
    /// The members this node keeps its log for while they are away
    /// ([`RaftOpts::member_hold`]): noted by the leader from its replication
    /// view and at every snapshot it sends, mirrored by every follower from the
    /// leader's view so the next leader keeps them too.
    member_holds: Arc<link::Holds>,
    /// Which of the driver's pipelines is alive: moved every time the driver
    /// drops one ([`Replicator::drop_unlogged`]). A proposal carries the value
    /// it was made under, and the submitter hands openraft none of an older
    /// one ([`Submitter`]).
    pipeline: AtomicU64,
    /// The pipeline of the last entry refused for its place in the log. Every
    /// entry behind a refused one is refused too: this keeps it at one warning
    /// a pipeline.
    refused_in: AtomicU64,
}

/// One member of the cluster as a node sees it ([`RaftReplicator::cluster_view`]).
#[derive(Clone, Debug, Default)]
pub struct MemberView {
    pub node_id: NodeId,
    pub raft_addr: String,
    pub http_addr: String,
    pub voter: bool,
    /// On the leader: the RSM index this member has replicated (0 when it has
    /// nothing yet); `None` on a follower or for the leader itself.
    pub matched: Option<u64>,
    /// On the leader: milliseconds since this member last acknowledged a
    /// heartbeat.
    pub heartbeat_age_ms: Option<u64>,
}

/// A peer's answer to [`RaftReplicator::call_peer_max`].
pub enum AnswerInRoom {
    Whole(bytes::Bytes),
    /// It has this many bytes, more than the caller has room for.
    TooLarge(u64),
}

/// The membership as one node sees it.
#[derive(Clone, Debug, Default)]
pub struct ClusterView {
    pub node_id: NodeId,
    pub leader: Option<NodeId>,
    pub term: u64,
    pub members: Vec<MemberView>,
}

/// Plans one follower's prepared command on the leader and answers the encoded
/// reply (the facade's; the body carries its own deadline).
pub type RemoteHandler = Arc<
    dyn Fn(
            bytes::Bytes,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<bytes::Bytes, String>> + Send>,
        > + Send
        + Sync,
>;

/// Why a call to the leader did not get an answer.
#[derive(Debug)]
pub enum RemoteError {
    /// No leader is known (an election), or this node is not in a cluster.
    NoLeader,
    /// The leader could not be reached or did not answer: retry.
    Transport(String),
    /// The command went out and no answer came back (the stream broke, the
    /// deadline passed): the leader may have run it. A retry is safe only
    /// for a command whose second run the leader recognises (its request id,
    /// I6) — [`crate::rsm::batcher::Command::runs_once`].
    Lost(String),
}

/// `QUEEN_RAFT_CLIENT_OFFLOAD` (default on): a follower serves its clients
/// itself — parses, prepares, sends the leader only the prepared command, and
/// renders the answer from its own state — instead of proxying the whole HTTP
/// request to the leader.
pub fn client_offload_from_env() -> bool {
    crate::config::env_bool("QUEEN_RAFT_CLIENT_OFFLOAD", true)
}

/// `QUEEN_RAFT_FWD_INFLIGHT` (default 4096): calls from this node to the
/// leader in flight at once (forwarded commands, read indexes). Each holds a
/// connection, and one destination has ~28k ephemeral ports. Raft's own RPCs
/// are not gated.
fn forward_gate() -> &'static tokio::sync::Semaphore {
    static GATE: OnceLock<tokio::sync::Semaphore> = OnceLock::new();
    GATE.get_or_init(|| tokio::sync::Semaphore::new(env_positive("QUEEN_RAFT_FWD_INFLIGHT", 4096)))
}

impl Shared {
    fn poisoned(&self) -> Option<String> {
        self.poison.lock().expect("poison").clone()
    }

    /// [`RaftReplicator::wait_applied`].
    async fn wait_applied(&self, index: u64, deadline: Instant) -> bool {
        self.applied_index.load(Ordering::Acquire) >= index
            || self.edge.applied.wait(index, deadline).await
            || self.applied_index.load(Ordering::Acquire) >= index
    }

    pub(crate) fn replicated(&self) -> u64 {
        self.replicated.load(Ordering::Acquire)
    }

    /// The store's durable index as last reported.
    pub(crate) fn durable(&self) -> u64 {
        self.durable_index.load(Ordering::Acquire)
    }

    /// The term of the entry at RSM index `index` (at or above the store's
    /// applied index at open, and applied since).
    pub(crate) fn term_at(&self, index: u64) -> Option<u64> {
        self.terms
            .lock()
            .expect("terms")
            .range(..=index)
            .next_back()
            .map(|(_, t)| *t)
    }

    /// Whether this node has applied `at`, or an entry of a later term.
    fn covers(&self, at: ReadPoint) -> bool {
        let index = self.applied_index.load(Ordering::Acquire);
        at.covered_by(index, *self.applied_term.borrow())
    }

    /// Wait until this node [covers](Self::covers) `at`; `false` at the
    /// deadline, or once this node stopped applying short of it.
    async fn wait_read(&self, at: ReadPoint, deadline: Instant) -> bool {
        if self.covers(at) {
            return true;
        }
        let mut applied_term = self.applied_term.subscribe();
        while !self.covers(at) {
            let short = self.applied_index.load(Ordering::Acquire) < at.index;
            let moved = tokio::select! {
                reached = self.edge.applied.wait(at.index, deadline), if short => reached,
                // A later term covers the read at any index; the read's own
                // one, at its index.
                later = applied_term.changed() => later.is_ok(),
                _ = tokio::time::sleep_until(deadline.into()), if !short => false,
            };
            if !moved {
                return self.covers(at);
            }
        }
        true
    }

    fn note_term(&self, index: u64, term: u64) {
        if self.last_term.swap(term, Ordering::AcqRel) != term {
            let mut t = self.terms.lock().expect("terms");
            t.insert(index, term);
            while t.len() > 1024 {
                t.pop_first();
            }
            self.applied_term.send_replace(term);
        }
    }
}

/// What a node keeps for the callers it serves while another node leads: who
/// waits for which index, applied or committed ([`waiters`]), and its streams
/// to the leader ([`forward`]).
struct Edge {
    applied: waiters::IndexWaiters,
    committed: waiters::IndexWaiters,
    /// Set once the commit watch runs ([`RaftReplicator::start_commit_watch`]).
    commit_watch: OnceLock<()>,
    /// The batched forwarder, made by the first forwarded command.
    fwd: OnceLock<forward::Forwarder>,
    /// The read barriers waiting for a read-index call
    /// ([`RaftReplicator::leader_read_index`]).
    reads: Mutex<ReadCalls>,
    /// Read-index calls made (a test counts them).
    read_calls: AtomicU64,
}

impl Edge {
    fn new(applied: u64) -> Edge {
        Edge {
            applied: waiters::IndexWaiters::new(applied, "applied"),
            committed: waiters::IndexWaiters::drained_inline(0, "committed"),
            commit_watch: OnceLock::new(),
            fwd: OnceLock::new(),
            reads: Mutex::new(ReadCalls::default()),
            read_calls: AtomicU64::new(0),
        }
    }
}

type ReadPointAnswer = Result<ReadPoint, RemoteError>;

/// What a follower must have applied before it serves a linearizable read: the
/// log id openraft names for it (`Linearizer`), in RSM numbering.
///
/// The index alone is enough for the read to see every write answered before
/// it: none of them is at a later index. It is not enough to wait for. The
/// entry can be one that this leader logged and has not committed (its first),
/// and a later leader can put its own entries in the place, fewer of them: the
/// index is not reached for as long as nobody writes. An entry of a later term
/// covers the read then: that leader has every committed entry below it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReadPoint {
    pub index: u64,
    /// `None` from a leader of a version before GH#172, which names an index
    /// alone. The read is right once that index has applied. A 2.12 leader has
    /// applied it itself. One of 3.0.0-smartness.1 or .2 can name an entry that
    /// was replaced, as above: the read then waits for the next write, or until
    /// its deadline.
    pub term: Option<u64>,
}

impl ReadPoint {
    /// Whether a node whose last applied entry is `(index, term)` may serve the
    /// read: log ids compare by term first.
    fn covered_by(self, index: u64, term: u64) -> bool {
        match self.term {
            None => index >= self.index,
            Some(at) => (term, index) >= (at, self.index),
        }
    }
}

/// The leader's answer to a follower's read-index call
/// (`/raft/v1/read_index`): the four inputs of openraft's `Linearizer`, as the
/// leader's own gave them, and beside them the index alone, which is all that a
/// follower of a version before GH#172 reads.
#[derive(serde::Serialize, serde::Deserialize)]
struct ReadIndexAnswer {
    index: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    leader: Option<ReadInputs>,
}

#[derive(serde::Serialize, serde::Deserialize)]
struct ReadInputs {
    node_id: NodeId,
    noop_log_id: LogId,
    committed: Option<LogId>,
    applied: Option<LogId>,
}

impl ReadIndexAnswer {
    #[cfg(any(test, feature = "server"))]
    fn of(read: &openraft::raft::linearizable_read::Linearizer<TypeConfig>) -> ReadIndexAnswer {
        ReadIndexAnswer {
            index: rsm_index(read.read_log_id().index()),
            leader: Some(ReadInputs {
                node_id: *read.node_id(),
                noop_log_id: *read.noop_log_id(),
                committed: read.committed().copied(),
                applied: read.applied().copied(),
            }),
        }
    }

    /// The point openraft's `Linearizer` waits for on a node that is not the
    /// leader. The wait is this node's own ([`Shared::wait_read`]): openraft's
    /// wakes every reader at every change of its metrics, and hears of an apply
    /// later.
    fn point(self) -> ReadPoint {
        let Some(l) = self.leader else {
            return ReadPoint {
                index: self.index,
                term: None,
            };
        };
        let read = openraft::raft::linearizable_read::Linearizer::<TypeConfig>::new(
            l.node_id,
            l.noop_log_id,
            l.committed,
            l.applied,
        );
        let at = *read.read_log_id().log_id();
        ReadPoint {
            index: rsm_index(at.index),
            term: Some(term_of(&at)),
        }
    }
}

/// What this node knows committed, against what it has applied.
///
/// A write is answered once its entry is committed (by the leader's batcher,
/// and by a follower's [`RaftReplicator::wait_committed`]), which is before it
/// applies here: for that moment this node's state does not show what a
/// client was already told. Whoever is about to say "nothing there" from that
/// state asks here first.
///
/// Asked for every pop, ack, transaction and fetch: two loads, no lock.
#[derive(Clone)]
pub struct Progress {
    committed: Arc<AtomicU64>,
    applied: Arc<AtomicU64>,
    /// For the wait alone. Weak: the replicator holds the facade's handlers,
    /// which hold this.
    shared: std::sync::Weak<Shared>,
}

impl Progress {
    /// The last entry this node knows committed, while it is not applied
    /// here. Everything a client was answered by this node so far is at or
    /// below it.
    pub fn unapplied(&self) -> Option<u64> {
        let committed = self.committed.load(Ordering::Acquire);
        (committed > self.applied.load(Ordering::Acquire)).then_some(committed)
    }

    /// Wait until `index` is applied here; `false` at the deadline, or once
    /// this node stopped applying short of it.
    pub async fn wait_applied(&self, index: u64, deadline: Instant) -> bool {
        match self.shared.upgrade() {
            Some(shared) => shared.wait_applied(index, deadline).await,
            None => false,
        }
    }
}

/// How long a read waits for a leader: one that hands over answers "not me"
/// until the next one is known, which takes a planned hand-over a few
/// milliseconds. Past it the caller is told to come back (`503`), as it is
/// when an election is on.
const READ_HANDOVER: Duration = Duration::from_millis(500);

/// The shared read-index calls of a follower.
#[derive(Default)]
struct ReadCalls {
    /// A call is on its way, or about to be.
    calling: bool,
    /// The barriers the next call answers, with their deadlines.
    next: Vec<(oneshot::Sender<ReadPointAnswer>, Instant)>,
}

/// The read-index calls: each takes every barrier waiting when it is sent,
/// until none waits.
async fn read_index_rounds(
    shared: Arc<Shared>,
    client: network::HttpClient,
    token: Option<Arc<str>>,
) {
    // A panic in a call must not leave `calling` set: every later barrier
    // would wait for a call nobody makes.
    struct Unstick(Arc<Shared>, bool);
    impl Drop for Unstick {
        fn drop(&mut self) {
            if self.1 {
                let mut st = self.0.edge.reads.lock().unwrap_or_else(|p| p.into_inner());
                st.calling = false;
                st.next.clear();
            }
        }
    }
    let mut unstick = Unstick(shared.clone(), true);
    loop {
        let batch: Vec<_> = {
            let mut st = shared.edge.reads.lock().expect("reads");
            if st.next.is_empty() {
                st.calling = false;
                unstick.1 = false;
                return;
            }
            std::mem::take(&mut st.next)
        }
        .into_iter()
        .filter(|(tx, _)| !tx.is_closed())
        .collect();
        let Some(latest) = batch.iter().map(|(_, d)| *d).max() else {
            continue;
        };
        let ttl = latest.saturating_duration_since(Instant::now());
        let answer = one_read_index(&shared, &client, token.as_deref(), ttl).await;
        for (tx, _) in batch {
            let _ = tx.send(match &answer {
                Ok(at) => Ok(*at),
                Err(RemoteError::NoLeader) => Err(RemoteError::NoLeader),
                Err(RemoteError::Transport(m)) => Err(RemoteError::Transport(m.clone())),
                Err(RemoteError::Lost(m)) => Err(RemoteError::Lost(m.clone())),
            });
        }
    }
}

/// One read-index call to the leader.
async fn one_read_index(
    shared: &Shared,
    client: &network::HttpClient,
    token: Option<&str>,
    ttl: Duration,
) -> ReadPointAnswer {
    let Some(addr) = shared.leader_raft.read().expect("leader_raft").clone() else {
        return Err(RemoteError::NoLeader);
    };
    shared.edge.read_calls.fetch_add(1, Ordering::Relaxed);
    let _slot = match tokio::time::timeout(ttl, forward_gate().acquire()).await {
        Ok(Ok(slot)) => slot,
        _ => {
            return Err(RemoteError::Transport(
                "no forward slot within the deadline".into(),
            ))
        }
    };
    let b = network::post(
        client,
        &shared_port::url(&addr, shared.group, "/raft/v1/read_index", token).await,
        token,
        "application/json",
        axum::body::Body::from(bytes::Bytes::new()),
        ttl,
    )
    .await
    .map_err(|e| {
        shared_port::refresh(&addr, shared.group, token);
        match e {
            network::Fail::Unreachable(m) | network::Fail::Network(m) => RemoteError::Transport(m),
        }
    })?;
    serde_json::from_slice::<ReadIndexAnswer>(&b)
        .map(ReadIndexAnswer::point)
        .map_err(|e| RemoteError::Transport(format!("read index answer: {e}")))
}

/// Where the entry a forwarded reply names stands on this node
/// ([`RaftReplicator::wait_committed`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Landed {
    /// This node knows the entry at the index committed, and it is of the
    /// reply's term: the reply's outcome is the committed one.
    Committed,
    /// Another term's entry is at the index: the reply's entry never
    /// committed (a leader that had lost its term answered for it).
    Superseded,
    /// Not known committed here by the deadline.
    NotYet,
}

/// The apply thread's notifier. When the apply thread exits (a refused entry
/// stops the node) this is dropped with it, and every waiter is failed, so no
/// state machine call waits forever on an entry that will never apply.
struct RaftNotify {
    shared: Arc<Shared>,
    waker: Arc<dyn Waker>,
    gate: Arc<FloorGate>,
    /// This node's raft group (`QUEEN_RAFT_GROUPS`), for the skip setting.
    group: usize,
}

impl Notify for RaftNotify {
    fn applied(&self, index: u64, term: u64, _commands: &[crate::rsm::entry::CommandRecord]) {
        self.shared.applied_index.fetch_max(index, Ordering::AcqRel);
        self.shared.note_term(index, term);
        if let Some(tx) = self.shared.waiters.lock().expect("waiters").remove(&index) {
            let _ = tx.send(AppliedAt { index, term });
        }
        self.shared.applied_notify.notify_one();
        // Publishes the index; the waiters at or below it are answered by the
        // wake thread, never here (waiters.rs).
        self.shared.edge.applied.advance(index);
    }

    fn wake(&self, tenant: &str, queue: &str, group: Option<&str>) {
        self.waker.wake(tenant, queue, group);
    }

    fn wake_append(&self, tenant: &str, queue: &str, group: &str) {
        self.waker.wake_append(tenant, queue, group);
    }

    fn wants_append_wakes(&self) -> bool {
        self.waker.wants_append_wakes()
    }

    fn wants_appended(&self) -> bool {
        self.waker.wants_appended()
    }

    fn appended(&self, tenant: &str, queue: &str, partition: &str) {
        self.waker.appended(tenant, queue, partition);
    }

    fn appended_any(&self) {
        self.waker.appended_any();
    }

    fn engine(&self) -> Option<Arc<crate::rsm::consume::Engine>> {
        self.waker.engine()
    }

    fn dedup_front(&self) -> Option<Arc<crate::rsm::dedup::DedupFront>> {
        self.waker.dedup_front()
    }

    fn durable(&self, index: u64) {
        self.shared.durable_index.fetch_max(index, Ordering::AcqRel);
        // The queue logs may now give up files wholly at or below `index` —
        // and below what openraft purged.
        self.gate.durable(index);
    }

    fn failed(&self, failure: &apply::ApplyFailure) {
        // Recorded where the next boot's QUEEN_RAFT_APPLY_SKIP checks read it.
        if let Err(e) = repair::record_failure(&self.shared.state_dir, failure) {
            tracing::warn!(target: "rsm", error = %e, "raft: could not record the apply failure");
        }
        if failure.deterministic() {
            let setting = match self.group {
                0 => failure.skip_value(),
                g => format!("g{g}/{}", failure.skip_value()),
            };
            tracing::error!(
                target: "rsm",
                node = self.shared.node_id,
                group = self.group,
                "raft node {} stops: set QUEEN_RAFT_APPLY_SKIP={setting} on EVERY node to step \
                 over entry {} (term {}, digest {}), then restart them all",
                self.shared.node_id,
                failure.index,
                failure.term,
                failure.digest,
            );
        }
        *self.shared.apply_failure.lock().expect("apply failure") = Some(failure.clone());
    }
}

impl Drop for RaftNotify {
    fn drop(&mut self) {
        self.shared.waiters.lock().expect("waiters").clear();
        // Nothing applies here any more: a caller waiting for an index is
        // answered now, not at its deadline.
        self.shared.edge.applied.close();
    }
}

/// What the submitter takes from its queue, in the order it was put there.
enum Submit {
    Entry(Proposal),
    /// Where the log ends, once everything before this in the queue is in it or
    /// never will be ([`Replicator::log_end`]).
    End(oneshot::Sender<AppliedAt>),
}

/// One proposal on its way to openraft.
struct Proposal {
    app: AppEntry,
    responder: WriteResponder,
    /// The driver's pipeline it was planned in ([`Shared::pipeline`]).
    pipeline: u64,
    /// The last entry its plan counts on: it is appended right after that one,
    /// or not at all. `None`: its caller predicted no place for it (a test).
    after: Option<LogId>,
}

/// How long ago a quorum last acknowledged the leader these metrics describe
/// (openraft's `last_quorum_acked`: when it SENT the newest RPC a quorum has
/// acknowledged). `None`: none yet in this term. A single voter is its own
/// quorum (zero).
fn quorum_age(m: &openraft::RaftMetrics<TypeConfig>) -> Option<Duration> {
    if m.membership_config.membership().voter_ids().count() < 2 {
        return Some(Duration::ZERO);
    }
    m.last_quorum_acked
        .as_ref()
        .map(|t| openraft::Instant::elapsed(&**t))
}

/// The submitter: what stands between the driver's pipeline and openraft's
/// log.
///
/// # An entry lands right after the one it was planned on, or not at all
///
/// The driver proposes several entries before the first is answered, each
/// planned on top of the ones before it. With one of them missing, or an entry
/// it knows nothing of between two, the next one writes something wrong: an
/// append at an offset its partition never reached, a partition id or a KV
/// version nobody assigned. Apply refuses such an entry on every node, and
/// each stops.
///
/// So every write names the last entry its plan counts on
/// (`WriteOption::expect_last_log_id`), and openraft compares that log id with
/// the last of its log right before it appends. An entry refused, for whatever
/// reason, takes with it everything planned on it: the log does not end at the
/// refused entry, so none of those finds the end it names. The driver starts
/// over from the log's end ([`ProposeError::Unwritable`]).
///
/// openraft also says where that is not enough (`WriteOption::with_last_log_id`):
/// a log id names whichever entry the leader appended at that index. Suppose
/// the driver starts one entry short of the log's real end, or an entry that is
/// not the driver's gets in first. The first write is refused. The second names
/// the id the first was to have, finds the other entry under it, and is
/// appended without the write it depends on. And the driver, which answers an
/// entry's callers once its index is committed in this term, answers the first
/// one's for that other entry: a write acknowledged and nowhere. Two rules keep
/// both out, and with them the id at an index the driver predicted belongs to
/// the driver's entry or to none:
///
/// - **A pipeline starts at the log's real end.** The driver asks for it here
///   ([`Replicator::log_end`]). The question waits its turn behind every entry
///   proposed before it, and then in openraft's own queue behind every write
///   handed over: when openraft answers, each of those is in the log or never
///   will be. The metrics would not do. They may not show the newest entry yet.
/// - **Nothing else is appended while it runs.** A term's blank entry comes
///   before anything the driver plans in that term, and the log id carries the
///   term, so what was planned under an earlier leadership of this node is
///   refused. A membership change starts once nothing of the driver's can reach
///   the log any more, and the driver waits until it has ended, whoever leads
///   by then (`admin::change_on_leader`, [`crate::rsm::batcher::QuiesceReq`]).
///
/// Until openraft could make that comparison (0.10.2) the order was kept here,
/// by time: an entry went at once only behind one handed over less than 100 ms
/// before it, with three quarters of the lease left, and otherwise once the log
/// had been seen to hold everything before it.
///
/// # What else it does
///
/// - **It holds entries back while the quorum's last acknowledgement is old**
///   ([`Submitter::hold`]). openraft refuses a write on a leader whose lease ran
///   out (`ForwardReason::LeaseExpired`: no RPC it sent in the last
///   `election_timeout_max` was acknowledged by a quorum), and the node goes on
///   leading, in the same term. Handed over then, an entry is refused, the
///   driver starts over, and the next one is refused the same way, for as long
///   as the quorum is slow. Held here it is logged, in its place, once the
///   quorum answers. Before entries were held (2026-10-08) a standby whose
///   leader had been cut off for two seconds could not be promoted (Jepsen W12,
///   `fo-crash-part`), and a five-node cluster whose quorum needed a slow disk
///   answered nothing for the rest of its test (`p11-w2-slow-lz-kill`).
/// - **It drops what the driver gave up** ([`Replicator::drop_unlogged`]):
///   nothing of a dropped pipeline is handed over, so an entry whose caller was
///   told to retry is not logged behind the retry.
struct Submitter<S: Store + 'static> {
    raft: RaftHandle<S>,
    shared: Arc<Shared>,
    /// openraft's leader lease (`election_timeout_max`).
    lease: Duration,
}

impl<S: Store + 'static> Submitter<S> {
    /// Hand everything over in the order the driver put it in the queue, until
    /// openraft stops or nothing more can come. (Stopped, every later proposal
    /// sees its responder dropped, and the role watch reports `Stopped`.) Each
    /// entry's payload compression, started on the codec pool at propose, is
    /// awaited first, in that order, so the leader's writer and every follower
    /// get the same stored bytes.
    async fn run(self, mut queue: mpsc::UnboundedReceiver<Submit>) {
        while let Some(next) = queue.recv().await {
            let p = match next {
                Submit::Entry(p) => p,
                Submit::End(answer) => {
                    let asked = self.raft.external_request(move |st| {
                        let end =
                            st.log_ids
                                .last()
                                .map_or(AppliedAt { index: 0, term: 0 }, |last| AppliedAt {
                                    index: rsm_index(last.index),
                                    term: term_of(last),
                                });
                        let _ = answer.send(end);
                    });
                    if asked.await.is_err() {
                        break;
                    }
                    continue;
                }
            };
            p.app.settle_codec().await;
            if !self.hold(p.pipeline).await {
                // Its responder is dropped with it: the propose answers
                // `OutcomeUnknown`, to a driver that no longer holds it.
                continue;
            }
            let write = self.raft.write(p.app).responder(p.responder);
            let write = match p.after {
                Some(last) => write.with_option(WriteOption::expect_last_log_id(last)),
                None => write,
            };
            if write.await.is_err() {
                break;
            }
        }
    }

    /// Wait until openraft takes writes from this leader. `false`: the driver
    /// dropped `pipeline`, and its entries must not be handed over.
    async fn hold(&self, pipeline: u64) -> bool {
        // Since when the entry waits, and how old the quorum's last
        // acknowledgement was at the first look.
        let mut since: Option<(Instant, Option<Duration>)> = None;
        let mut said = false;
        let admitted = loop {
            if self.shared.pipeline.load(Ordering::Acquire) != pipeline {
                crate::rsm::dbgctr::inc(&crate::rsm::dbgctr::C.submit_gate_dropped, 1);
                break false;
            }
            let age = {
                let metrics = self.raft.metrics();
                let m = metrics.borrow_watched();
                // Not leading (or stopped): openraft says so itself, and a
                // change of role follows.
                if m.state != ServerState::Leader || m.running_state.is_err() {
                    break true;
                }
                quorum_age(&m)
            };
            if age.is_some_and(|a| a < self.lease * 3 / 4) {
                break true;
            }
            let waited = since
                .get_or_insert_with(|| (Instant::now(), age))
                .0
                .elapsed();
            if !said && waited >= Duration::from_millis(500) {
                said = true;
                tracing::warn!(
                    target: "rsm",
                    quorum_ack_age_ms = age.map(|a| a.as_millis() as u64),
                    lease_ms = self.lease.as_millis() as u64,
                    "raft: this leader's entries wait to be logged: no quorum has acknowledged it \
                     recently enough for openraft to take a write",
                );
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        };
        if let Some((at, age0)) = since {
            let waited_ms = at.elapsed().as_millis() as u64;
            crate::rsm::dbgctr::inc(&crate::rsm::dbgctr::C.submit_gate_waits, 1);
            crate::rsm::dbgctr::max(&crate::rsm::dbgctr::C.submit_gate_wait_max_ms, waited_ms);
            let age0_ms = age0.map(|a| a.as_millis() as u64);
            let lease_ms = self.lease.as_millis() as u64;
            if said {
                tracing::warn!(
                    target: "rsm",
                    waited_ms,
                    admitted,
                    quorum_ack_age_ms = age0_ms,
                    lease_ms,
                    "raft: an entry waited to be logged",
                );
            } else if waited_ms >= 20 {
                tracing::info!(
                    target: "rsm",
                    waited_ms,
                    admitted,
                    quorum_ack_age_ms = age0_ms,
                    lease_ms,
                    "raft: an entry waited to be logged",
                );
            }
        }
        admitted
    }
}

/// `QUEEN_RAFT_ELECTION_MS` / `QUEEN_RAFT_HEARTBEAT_MS`: openraft's timers.
/// A cluster defaults to a 100 ms heartbeat and a 1-2 s election timeout
/// (a leader under a disk stall is not deposed by a slow fsync); a single
/// voter elects itself at once.
fn raft_config(cluster: bool) -> io::Result<Arc<openraft::Config>> {
    let (hb, el) = if cluster { (100, 1000) } else { (50, 150) };
    let election = env_positive("QUEEN_RAFT_ELECTION_MS", el);
    let config = openraft::Config {
        cluster_name: "queen".to_string(),
        heartbeat_interval: env_positive("QUEEN_RAFT_HEARTBEAT_MS", hb),
        election_timeout_min: election,
        election_timeout_max: election * 2,
        // Snapshots are built by the purge driver, never on a schedule.
        snapshot_policy: SnapshotPolicy::Never,
        // ...and the purge driver alone purges ([`purge_step`]: the floor of
        // what live members hold, minus `QUEEN_RAFT_LOG_KEEP`). openraft's own
        // purge after every snapshot build keeps only this many entries below
        // the snapshot (default 1000), whatever a lagging member still needs:
        // with it, followers purged 1000 below each snapshot and a new leader
        // had to send full snapshots to members the old one served from its
        // log. u64::MAX turns it off; `trigger().purge_log` ignores it.
        max_in_snapshot_log_to_keep: u64::MAX,
        // A restarted node always runs an election, so a new term's blank entry
        // commits (and applies) everything its log holds before it plans.
        enable_leader_restore: Some(false),
        // A partitioned node that comes back does not depose a healthy leader.
        enable_pre_vote: Some(cluster),
        // Entries are batches (up to the batcher's byte cap each); the wire
        // cuts a request at wire::MAX_APPEND_BYTES too.
        max_payload_entries: 64,
        // A snapshot is streamed whole; the transport has its own deadline.
        install_snapshot_timeout: 3_600_000,
        ..Default::default()
    };
    Ok(Arc::new(config.validate().map_err(|e| {
        io::Error::other(format!("openraft config: {e}"))
    })?))
}

/// The role openraft's metrics describe, with I13 applied: a leader is
/// `Leader` only once an entry of its own term has been applied.
fn role_of(m: &openraft::RaftMetrics<TypeConfig>) -> Role {
    if m.running_state.is_err() {
        return Role::Stopped;
    }
    match m.state {
        ServerState::Leader => {
            let term = m.current_term;
            if m.last_applied.as_ref().map(term_of) == Some(term) {
                Role::Leader { term }
            } else {
                Role::Candidate
            }
        }
        ServerState::Follower => Role::Follower {
            leader: m.current_leader,
        },
        ServerState::Candidate => Role::Candidate,
        ServerState::Learner => Role::Learner,
        ServerState::Shutdown => Role::Stopped,
    }
}

/// How long a node that received a snapshot waits before it exits to load it:
/// the leader is answered that the snapshot is installed, and the answer
/// must leave first (it then replicates from the snapshot on).
const SNAPSHOT_ANSWER_GRACE: Duration = Duration::from_millis(1500);

/// The exit a received snapshot asks for: 75, which the supervisor (run.sh,
/// a pod's restart) reads as "start me again"; the next boot swaps the
/// staged snapshot in.
fn exit_to_load_snapshot(why: &str) -> ! {
    tracing::error!(target: "rsm", why, "raft: the process exits to load a received snapshot");
    std::process::exit(75)
}

/// What [`RaftReplicator::open_with`] does when openraft stopped while it
/// waited for the node to be ready.
#[derive(Debug, PartialEq, Eq)]
enum StoppedAtOpen {
    /// A snapshot a leader sent while this node booted asked for the restart
    /// that loads it: the binary exits for it, as a running node does.
    Restart(String),
    /// The open fails with this.
    Fail(String),
}

/// A snapshot can arrive before the open returns: a node that was away long
/// enough is sent one the moment its leader hears from it. Until 2026-11-16
/// the open failed on it, and the binary logged `FATAL: raft storage failed
/// to open: ... installing the snapshot at ...: the node restarts to load it`
/// and exited 1 (Jepsen p11-w1-member-snap, campaign 3): no restart for a
/// supervisor that restarts on 75 only, and a FATAL that reads like a broken
/// disk to whoever reads the log. A poisoned log still fails the open.
fn stopped_at_open(
    poisoned: Option<String>,
    restart: Option<String>,
    exit_on_restart: bool,
) -> StoppedAtOpen {
    match (poisoned, restart) {
        (Some(why), _) => StoppedAtOpen::Fail(why),
        (None, Some(why)) if exit_on_restart => StoppedAtOpen::Restart(why),
        (None, Some(why)) => StoppedAtOpen::Fail(why),
        (None, None) => StoppedAtOpen::Fail("openraft stopped during recovery".into()),
    }
}

/// The background step's knobs.
struct WatchOpts {
    /// Exit the process when a received snapshot needs a restart (the binary;
    /// tests reopen the node instead).
    exit_on_restart: bool,
    /// `QUEEN_RAFT_PURGE_HOLD_S` (default 600): how long a follower that makes
    /// no progress still holds the log back from being purged.
    hold: Duration,
    /// `QUEEN_RAFT_LOG_KEEP` (default 4096): entries kept below the purge point
    /// anyway, for a follower a moment behind.
    keep: u64,
    /// Purge in steps of at least this many entries.
    batch: u64,
    /// Whether the leader keeps its log for absent members
    /// ([`RaftOpts::member_hold`] above zero).
    member_holds: bool,
    /// The member this group would rather have lead ([`ClusterConfig::for_group`]):
    /// a leader that is not it hands leadership over once it is caught up.
    preferred: Option<NodeId>,
    /// A leader with no quorum acknowledgement for this long hands its
    /// leadership away ([`quorum_step`]); zero: never.
    quorum_loss: Duration,
}

/// How a node runs beyond its [`OpenConfig`]. [`RaftOpts::from_env`] is the
/// binary's; a test sets what it exercises.
#[derive(Clone, Debug)]
pub struct RaftOpts {
    /// Exit the process when a received snapshot needs a restart to be loaded
    /// (the binary). Otherwise the node just stops and
    /// [`RaftReplicator::restart_requested`] says why.
    pub exit_on_restart: bool,
    /// `QUEEN_RAFT_PURGE_HOLD_S` (default 600 s): how long a follower that
    /// makes no progress still holds the log back from being purged.
    pub purge_hold: Duration,
    /// `QUEEN_RAFT_LOG_KEEP` (default 4096): entries kept below the purge point
    /// anyway, for a follower a moment behind.
    pub log_keep: u64,
    /// Purge in steps of at least this many entries (1024).
    pub purge_batch: u64,
    /// `QUEEN_RAFT_LOG_CACHE_MB` (default 512 MiB within 10% of the memory,
    /// `log_store::default_cache_cap`): over this many cached
    /// bytes, applied entries leave memory even if a follower still needs them.
    pub cache_cap: usize,
    /// `QUEEN_RAFT_JOIN` (default off): this node joins a cluster that already
    /// exists. On its first start (an empty data directory) it does NOT
    /// initialize a cluster from `QUEEN_RAFT_PEERS`, and it does not wait for a
    /// leader: it serves 503 until the leader adds it
    /// (`POST /api/v1/system/raft/membership/learners`) and replicates to it. A fresh
    /// node without it still asks its peers first and joins when one of them
    /// already holds cluster state ([`network`] `/raft/v1/state`).
    pub join: bool,
    /// `QUEEN_RAFT_FORCE_RECOVER=<this node's id>`: the unsafe single-survivor
    /// recovery, at boot ([`repair`]). Refused unless it names this node.
    pub force_recover: Option<NodeId>,
    /// `QUEEN_RAFT_APPLY_SKIP=[g<group>/]<index>[:<digest>],...`: entries this
    /// node rewrites into skip markers at boot ([`repair`]); only this node's
    /// group's are used.
    pub apply_skip: Vec<SkipSpec>,
    /// `QUEEN_RAFT_PROMOTE_MAX_LAG` (default 1000): the most entries behind the
    /// leader a learner may be and still be promoted without `force`.
    pub promote_max_lag: u64,
    /// The effect catalogue version this node says it reads on every append
    /// it answers ([`members::KINDS_HEADER`], D20):
    /// [`crate::rsm::effect::SUPPORTED_KINDS_VERSION`]. A test sets another
    /// to play a newer or an older build, or `None` to say nothing, as a node
    /// older than 2.0.0-beta.2 (it then counts as the baseline).
    pub kinds: Option<u32>,
    /// `QUEEN_LINK_HOLD_S` (default 3600 s): how long a standby that stopped
    /// reading still holds this node's log back from being purged
    /// ([`link::Holds`]).
    pub link_hold: Duration,
    /// `QUEEN_LINK_HOLD_DISK_PCT` (default: `QUEEN_RAFT_DISK_LOW_PCT`, 80): how
    /// full the data volume may be while the node still keeps its log for a
    /// standby. 100: the volume's fullness never ends a hold.
    pub link_hold_disk_pct: f64,
    /// `QUEEN_RAFT_MEMBER_HOLD_S` (default 21600 s, 6 h; 0: off): how long the
    /// leader keeps its log for a member that stopped answering, from the
    /// last entry the member had ([`link::HoldKind::Member`]). A member back
    /// within it — a restart, however long its boot, or one that was sent a
    /// snapshot and restarts to load it — catches up from the log instead of
    /// being sent the whole state again. `purge_hold` is the short rule for a
    /// member that is up; this one is for a member that is away, and it ends
    /// sooner when the volume fills (`member_hold_disk_pct`).
    pub member_hold: Duration,
    /// `QUEEN_RAFT_MEMBER_HOLD_DISK_PCT` (default `QUEEN_RAFT_DISK_LOW_PCT`, 80):
    /// how full the data volume may be while the leader still keeps its log
    /// for an absent member. 100: the volume's fullness never ends a hold.
    pub member_hold_disk_pct: f64,
}

/// `QUEEN_RAFT_MEMBER_HOLD_DISK_PCT`, else `QUEEN_RAFT_DISK_LOW_PCT`, else 80
/// (100 in the unit tests, which run on the developer's disk).
fn member_hold_disk_pct_from_env() -> f64 {
    use crate::config::env_pct;
    let low = if cfg!(test) { 100.0 } else { 80.0 };
    env_pct(
        "QUEEN_RAFT_MEMBER_HOLD_DISK_PCT",
        env_pct("QUEEN_RAFT_DISK_LOW_PCT", low),
    )
}

impl RaftOpts {
    pub fn from_env(exit_on_restart: bool) -> io::Result<RaftOpts> {
        let force_recover = match std::env::var("QUEEN_RAFT_FORCE_RECOVER") {
            Ok(v) if !v.trim().is_empty() => Some(v.trim().parse::<NodeId>().map_err(|_| {
                io::Error::other(format!(
                    "QUEEN_RAFT_FORCE_RECOVER={v}: expected this node's id (a number)"
                ))
            })?),
            _ => None,
        };
        let apply_skip =
            repair::parse_apply_skip(&std::env::var("QUEEN_RAFT_APPLY_SKIP").unwrap_or_default())
                .map_err(io::Error::other)?;
        let join = crate::config::env_bool("QUEEN_RAFT_JOIN", false);
        Ok(RaftOpts {
            exit_on_restart,
            purge_hold: Duration::from_secs(env_positive("QUEEN_RAFT_PURGE_HOLD_S", 600)),
            log_keep: env_positive("QUEEN_RAFT_LOG_KEEP", 4096),
            purge_batch: 1024,
            cache_cap: log_store::cache_cap_from_env(),
            join,
            force_recover,
            apply_skip,
            promote_max_lag: admin::promote_max_lag_from_env(),
            kinds: Some(crate::rsm::effect::SUPPORTED_KINDS_VERSION),
            link_hold: link::hold_from_env(),
            link_hold_disk_pct: link::hold_disk_pct_from_env(),
            member_hold: Duration::from_secs(env_positive("QUEEN_RAFT_MEMBER_HOLD_S", 21_600)),
            member_hold_disk_pct: member_hold_disk_pct_from_env(),
        })
    }
}

impl WatchOpts {
    fn of(o: &RaftOpts) -> WatchOpts {
        WatchOpts {
            exit_on_restart: o.exit_on_restart,
            hold: o.purge_hold,
            keep: o.log_keep,
            batch: o.purge_batch.max(1),
            member_holds: !o.member_hold.is_zero(),
            preferred: None,
            quorum_loss: Duration::ZERO,
        }
    }
}

/// A member counts as present for its hold while it acknowledged an RPC this
/// recently (heartbeats go out every 100 ms): its hold then follows the entry
/// it has. A member silent longer keeps the hold it had.
const MEMBER_PRESENT_WITHIN: Duration = Duration::from_secs(2);

/// The member holds' step of the watch task ([`RaftOpts::member_hold`]),
/// returning the openraft index the leader may purge up to for them
/// (`u64::MAX`: no hold, or this node does not lead).
///
/// On the leader, every member it hears from has its hold at the entry it
/// has; a member silent for longer keeps the one it had, for the hold's time
/// or until the volume fills. A member no longer in the membership holds
/// nothing. The view publishes the holds, and on a follower they are mirrored
/// from the leader's last view: whoever leads next keeps the same log.
fn member_holds_step(shared: &Arc<Shared>, m: &openraft::RaftMetrics<TypeConfig>) -> u64 {
    let holds = &shared.member_holds;
    let mut due = false;
    let floor = match &m.replication {
        Some(rep) => {
            let members: std::collections::BTreeSet<NodeId> = m
                .membership_config
                .membership()
                .nodes()
                .map(|(id, _)| *id)
                .collect();
            for r in holds.readers() {
                let gone = r
                    .name
                    .parse::<NodeId>()
                    .map_or(true, |id| !members.contains(&id));
                if gone {
                    due |= holds.forget(&r.name);
                }
            }
            for (id, matched) in rep {
                if *id == m.id {
                    continue;
                }
                let Some(l) = matched else { continue };
                let caught_up = m.last_log_index == Some(l.index);
                if caught_up || acked_within(m, *id, MEMBER_PRESENT_WITHIN) {
                    due |= holds.note(&id.to_string(), rsm_index(l.index));
                }
            }
            let floor = holds.floor();
            let held: BTreeMap<NodeId, u64> = holds
                .readers()
                .into_iter()
                .filter_map(|r| r.name.parse::<NodeId>().ok().map(|id| (id, r.after)))
                .collect();
            shared
                .members
                .set_holds((floor != u64::MAX).then_some(floor), held);
            floor
        }
        None => {
            if let Some((view, _)) = shared.members.received_view() {
                for seen in &view.members {
                    if seen.id == m.id {
                        continue;
                    }
                    if let Some(after) = seen.held {
                        due |= holds.note(&seen.id.to_string(), after);
                    }
                }
            }
            u64::MAX
        }
    };
    if due {
        let holds = holds.clone();
        tokio::task::spawn_blocking(move || holds.save());
    }
    floor
}

/// On the leader: the openraft index every LIVE follower has replicated. A
/// follower is live while it is caught up, or answered a heartbeat or made
/// progress within `hold` — one that is up but behind (catching up, or
/// installing a snapshot) keeps the log it still needs, so the purge never
/// overtakes a follower that is working to catch up. `u64::MAX` when this
/// node is not leading (or leads alone).
fn replicated_floor(
    m: &openraft::RaftMetrics<TypeConfig>,
    seen: &mut HashMap<NodeId, (Option<u64>, Instant)>,
    hold: Duration,
) -> u64 {
    let Some(rep) = &m.replication else {
        seen.clear();
        return u64::MAX;
    };
    let now = Instant::now();
    let mut floor = u64::MAX;
    for (id, matched) in rep.iter() {
        if *id == m.id {
            continue;
        }
        let idx = matched.as_ref().map(|l| l.index);
        let e = seen.entry(*id).or_insert((idx, now));
        if e.0 != idx {
            *e = (idx, now);
        }
        let caught_up = idx.is_some() && idx == m.last_log_index;
        let acked = m
            .heartbeat
            .as_ref()
            .and_then(|h| h.get(id))
            .and_then(|t| t.as_ref())
            .is_some_and(|t| openraft::Instant::elapsed(&**t) < hold);
        if caught_up || acked || now.duration_since(e.1) < hold {
            floor = floor.min(idx.unwrap_or(0));
        }
    }
    seen.retain(|id, _| rep.contains_key(id));
    floor
}

/// One purge-driver step: snapshot at the store's durable index, then purge
/// the log up to it — never past what a live follower needs, and keeping
/// `keep` entries below that anyway.
async fn purge_step<S: Store + 'static>(
    raft: &RaftHandle<S>,
    shared: &Shared,
    m: &openraft::RaftMetrics<TypeConfig>,
    floor: u64,
    opts: &WatchOpts,
) {
    let Some(applied) = m.last_applied.as_ref().map(|l| l.index) else {
        return;
    };
    let durable = shared.durable();
    if durable == 0 {
        return;
    }
    let upto = (durable - 1)
        .min(applied)
        .min(floor)
        // A standby reading this log is no follower, and holds it the same
        // way: the purge stays behind every reader heard from lately.
        .min(shared.link_holds.floor())
        .saturating_sub(opts.keep);
    let next = m.purged.as_ref().map_or(0, |p| p.index + 1);
    if upto < next + opts.batch {
        return;
    }
    match m.snapshot.as_ref().map(|s| s.index) {
        Some(s) if s >= upto => {
            if let Err(e) = raft.trigger().purge_log(upto).await {
                tracing::warn!(target: "rsm", error = %e, "raft purge");
            }
        }
        // The purge follows on the next step, once the snapshot is built.
        _ => {
            if let Err(e) = raft.trigger().snapshot().await {
                tracing::warn!(target: "rsm", error = %e, "raft snapshot");
            }
        }
    }
}

/// The background task of a node: the role watch (I13), the followers'
/// progress (cache eviction), the purge driver, and the restart a received
/// snapshot needs.
async fn watch<S: Store + 'static>(
    raft: RaftHandle<S>,
    shared: Arc<Shared>,
    log: LogStore,
    role_tx: watch::Sender<Role>,
    opts: WatchOpts,
) {
    let mut metrics = raft.metrics();
    let mut tick = tokio::time::interval(Duration::from_millis(500));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut seen: HashMap<NodeId, (Option<u64>, Instant)> = HashMap::new();
    let mut last_handoff: Option<Instant> = None;
    let mut last_quorum_step: Option<Instant> = None;
    loop {
        let m = metrics.borrow_watched().clone();
        shared.members.note(&m);
        let role = role_of(&m);
        let leader_node = m
            .current_leader
            .filter(|l| *l != m.id)
            .and_then(|l| m.membership_config.membership().get_node(&l).cloned());
        let leader_http: Option<Arc<str>> = leader_node
            .as_ref()
            .map(|n| n.http.clone())
            .filter(|h| !h.is_empty())
            .map(Arc::from);
        let leader_raft: Option<Arc<str>> = leader_node
            .as_ref()
            .map(|n| n.raft.clone())
            .filter(|h| !h.is_empty())
            .map(Arc::from);
        {
            let mut cur = shared.leader_http.write().expect("leader_http");
            if *cur != leader_http {
                *cur = leader_http;
            }
        }
        {
            let mut cur = shared.leader_raft.write().expect("leader_raft");
            if *cur != leader_raft {
                *cur = leader_raft;
            }
        }
        role_tx.send_if_modified(|r| {
            if *r != role {
                *r = role;
                true
            } else {
                false
            }
        });
        if role == Role::Stopped {
            if let Some(why) = shared.restart.requested() {
                if opts.exit_on_restart {
                    // The leader is answered that the snapshot is installed
                    // (it then replicates from it): let that answer leave
                    // before the process does.
                    tokio::time::sleep(SNAPSHOT_ANSWER_GRACE).await;
                    exit_to_load_snapshot(&why);
                }
                tracing::warn!(target: "rsm", why, "raft: a received snapshot waits for a restart");
            }
            break;
        }
        let floor = replicated_floor(&m, &mut seen, opts.hold);
        let before = shared.replicated.swap(floor, Ordering::AcqRel);
        if floor != before {
            if let Some(la) = m.last_applied.as_ref() {
                log.evict(la.index, floor);
            }
        }
        tokio::select! {
            r = metrics.changed() => {
                if r.is_err() {
                    let _ = role_tx.send(Role::Stopped);
                    break;
                }
            }
            _ = tick.tick() => {
                // A follower purges by the floor its leader keeps, from the
                // leader's view received on the appends: whoever is elected
                // next still holds what a lagging member needs. No view yet:
                // nothing is purged.
                // Absent members' holds bound the PURGE only. The cache's
                // eviction keeps following `floor`, the members that answer:
                // entries held for a member that is away are read back from
                // the queue logs when it returns.
                let held = if opts.member_holds {
                    member_holds_step(&shared, &m)
                } else {
                    u64::MAX
                };
                let purge_floor = if m.replication.is_some() {
                    floor.min(held)
                } else {
                    shared.members.follower_floor(m.id, opts.hold).unwrap_or(0)
                };
                purge_step(&raft, &shared, &m, purge_floor, &opts).await;
                prefer_step(&raft, &shared.members, &m, &opts, &mut last_handoff).await;
                quorum_step(&raft, &shared.members, &m, &opts, &mut last_quorum_step).await;
            }
        }
    }
}

/// A node that handed its leadership away is not handed it back for this long:
/// it is leaving (the binary hands off on SIGTERM,
/// [`RaftReplicator::hand_off_leadership`]), and leading again would end in an
/// election when it exits. Longer than a drain; the node that comes back from
/// the restart is preferred again once it has passed.
const HANDED_OFF_HOLD: Duration = Duration::from_secs(60);

/// A member is handed leadership only if it acknowledged an RPC this recently
/// (a cluster heartbeats every 100 ms). The leader keeps a member's matched
/// index after the member stops, and a transfer to a stopped node leaves the
/// group without a leader until the election timeout.
const HAND_TO_ACKED_WITHIN: Duration = Duration::from_secs(1);

/// How often a hand-off asks again while no other node has taken over: a
/// target a few entries behind ignores the request, and the leader takes no
/// writes meanwhile, so it has them by the next one.
const HAND_OFF_RETRY: Duration = Duration::from_millis(100);

/// Whether the leader's metrics show `id` acknowledging an RPC within `within`.
fn acked_within(m: &openraft::RaftMetrics<TypeConfig>, id: NodeId, within: Duration) -> bool {
    matches!(
        m.heartbeat.as_ref().and_then(|h| h.get(&id)),
        Some(Some(t)) if openraft::Instant::elapsed(&**t) < within
    )
}

/// The voter, other than this leader, with the most of its log: among those
/// that acknowledged an RPC within [`HAND_TO_ACKED_WITHIN`] and did not just
/// hand leadership away themselves.
fn most_caught_up(
    m: &openraft::RaftMetrics<TypeConfig>,
    members: &members::MembersState,
) -> Option<NodeId> {
    let voters: std::collections::BTreeSet<NodeId> =
        m.membership_config.membership().voter_ids().collect();
    m.replication
        .as_ref()?
        .iter()
        .filter(|(id, _)| {
            **id != m.id
                && voters.contains(*id)
                && acked_within(m, **id, HAND_TO_ACKED_WITHIN)
                && !members.handed_off_within(**id, HANDED_OFF_HOLD)
        })
        .max_by_key(|(_, matched)| matched.as_ref().map(|l| l.index))
        .map(|(id, _)| *id)
}

/// The voter, other than this leader, with the most of its log, heard from or
/// not.
fn furthest_voter(m: &openraft::RaftMetrics<TypeConfig>) -> Option<NodeId> {
    let rep = m.replication.as_ref();
    m.membership_config
        .membership()
        .voter_ids()
        .filter(|id| *id != m.id)
        .max_by_key(|id| {
            rep.and_then(|r| r.get(id))
                .and_then(|l| l.as_ref())
                .map(|l| l.index)
        })
}

/// openraft keeps a leader in office for as long as its followers hear it,
/// whether or not their answers reach it: a leader that can send but not
/// receive commits nothing, and the followers, still receiving its appends,
/// never elect another (openraft GH#2080; Jepsen P5 `leader-deaf`: every write
/// stalled for the whole fault, 25 s in `repro/leader-deaf-stall.sh`). A leader
/// with no quorum acknowledgement for [`WatchOpts::quorum_loss`] hands its
/// leadership to the most caught-up voter: the transfer travels the direction
/// that still works, and the voters elect the target. At most once per
/// `quorum_loss`; a leader cut off both ways only stops heartbeating, and the
/// other side elects as it would anyway.
async fn quorum_step<S: Store + 'static>(
    raft: &RaftHandle<S>,
    members: &members::MembersState,
    m: &openraft::RaftMetrics<TypeConfig>,
    opts: &WatchOpts,
    last: &mut Option<Instant>,
) {
    if opts.quorum_loss.is_zero()
        || m.state != ServerState::Leader
        || m.membership_config.membership().voter_ids().count() < 2
        || last.is_some_and(|t| t.elapsed() < opts.quorum_loss)
    {
        return;
    }
    let silent = match m.last_quorum_acked.as_ref() {
        Some(t) => openraft::Instant::elapsed(&**t),
        None => match members.leading_for(m.current_term) {
            Some(d) => d,
            None => return,
        },
    };
    if silent < opts.quorum_loss {
        return;
    }
    let Some(to) = most_caught_up(m, members).or_else(|| furthest_voter(m)) else {
        return;
    };
    *last = Some(Instant::now());
    match raft.trigger().transfer_leader(to).await {
        Ok(()) => tracing::warn!(
            target: "rsm",
            to,
            silent_ms = silent.as_millis() as u64,
            "raft: no quorum acknowledgement: handing leadership to another voter",
        ),
        Err(e) => tracing::warn!(target: "rsm", to, error = %e, "raft: quorum-loss hand-off"),
    }
}

/// Several groups per process spread their leaders over the nodes: a leader
/// that is not its group's preferred member hands leadership to it once that
/// member has every entry but a few (at most one attempt per 10 s, so a
/// preferred node that keeps failing does not keep the group without a
/// leader). Never to a member that stopped answering, or that just handed
/// leadership away, or that is not a voter yet, and never between the two
/// steps of a membership change.
async fn prefer_step<S: Store + 'static>(
    raft: &RaftHandle<S>,
    members: &members::MembersState,
    m: &openraft::RaftMetrics<TypeConfig>,
    opts: &WatchOpts,
    last: &mut Option<Instant>,
) {
    let Some(pref) = opts.preferred else {
        return;
    };
    if pref == m.id || m.state != ServerState::Leader {
        return;
    }
    // Only to a voter. A node being added is a learner first, and the one a
    // group prefers answers and is nearly caught up the moment it has loaded
    // its snapshot. It cannot be elected, and a leader that hands it
    // leadership no longer hears its learners while nothing is written:
    // their last acknowledgement only ages, so the promotion that would make
    // them voters is refused (`learner_behind`) for as long as the group is
    // idle.
    //
    // And only once it is a voter of ONE voter set. A promotion makes it one
    // of the new set first, beside the old set, and the leader that began the
    // change makes the second step: handing leadership over between the two
    // leaves the group with both sets (`in_flight`) until an operator
    // finishes the change.
    let membership = m.membership_config.membership();
    if membership.get_joint_config().len() != 1 || !membership.voter_ids().any(|v| v == pref) {
        return;
    }
    if last.is_some_and(|t| t.elapsed() < Duration::from_secs(10)) {
        return;
    }
    if !acked_within(m, pref, HAND_TO_ACKED_WITHIN)
        || members.handed_off_within(pref, HANDED_OFF_HOLD)
    {
        return;
    }
    let Some(rep) = &m.replication else {
        return;
    };
    let matched = rep.get(&pref).and_then(|l| l.as_ref()).map(|l| l.index);
    let last_index = m.last_log_index.unwrap_or(0);
    if matched.is_some_and(|i| i + 64 >= last_index) {
        *last = Some(Instant::now());
        match raft.trigger().transfer_leader(pref).await {
            Ok(()) => tracing::info!(
                target: "rsm",
                to = pref,
                "raft: handing leadership to this group's preferred node",
            ),
            Err(e) => {
                tracing::warn!(target: "rsm", to = pref, error = %e, "raft: leadership hand-off")
            }
        }
    }
}

/// Thread and runtime handles drained once on [`RaftReplicator::stop_and_flush`]
/// or `Drop`.
struct Teardown<S: Store + 'static> {
    raft: Option<RaftHandle<S>>,
    rt: Option<tokio::runtime::Runtime>,
    writer_join: Option<JoinHandle<()>>,
    apply_join: Option<JoinHandle<apply::Result<ApplyStats>>>,
    /// Stops the group's own Raft RPC server (a group ≥ 1 with its own port).
    server_stop: Option<oneshot::Sender<()>>,
    /// The group's hold on its node's base Raft port ([`shared_port`]): let
    /// go when the group stops.
    #[cfg(feature = "server")]
    port_hold: Option<shared_port::serve::Hold>,
}

/// The openraft replicator. See the module header.
pub struct RaftReplicator<S: Store + 'static> {
    shared: Arc<Shared>,
    raft: Option<RaftHandle<S>>,
    role_rx: watch::Receiver<Role>,
    submit_tx: Mutex<Option<mpsc::UnboundedSender<Submit>>>,
    log: LogStore,
    teardown: Mutex<Teardown<S>>,
    store: Arc<S>,
    qlog_reader: QLogReader,
    /// A cluster node's client for its own calls to the leader (prepared
    /// commands, read index), and the cluster token.
    rpc: Option<(network::HttpClient, Option<Arc<str>>)>,
}

/// The network a node runs (one per node: the variants' size difference is
/// not worth an indirection).
#[allow(clippy::large_enum_variant)]
enum Net {
    None(NoNetwork),
    Http(HttpNetwork),
}

impl<S: Store + 'static> RaftReplicator<S> {
    /// Open a single voter. See [`RaftReplicator::open_with`].
    pub fn open(
        store: Arc<S>,
        cfg: OpenConfig,
        waker: Arc<dyn Waker>,
        clock: Arc<dyn apply::Clock>,
    ) -> io::Result<RaftReplicator<S>> {
        let opts = RaftOpts::from_env(false)?;
        RaftReplicator::open_with(store, cfg, None, waker, clock, opts, None)
    }

    /// Open the node: recover the log from the queue logs, start the apply
    /// thread and openraft (and, for a node of `cluster`, the Raft RPC
    /// server). A single voter returns once it leads with everything in its log
    /// applied; a cluster node once a leader is known (or after 30 s: its
    /// peers may still be starting). A boot call (blocking I/O); never on a
    /// runtime worker that must stay responsive.
    ///
    /// `opts`: see [`RaftOpts`]. `quiesce`: what a membership change pauses the
    /// batcher with ([`admin::QuiesceHook`]); `None` where no batcher plans over
    /// this replicator. Given here, not later: a node may lead, and take a
    /// change a follower forwards, before this returns.
    pub fn open_with(
        store: Arc<S>,
        cfg: OpenConfig,
        cluster: Option<ClusterConfig>,
        waker: Arc<dyn Waker>,
        clock: Arc<dyn apply::Clock>,
        opts: RaftOpts,
        quiesce: Option<admin::QuiesceHook>,
    ) -> io::Result<RaftReplicator<S>> {
        if let Some(c) = &cluster {
            if c.node_id != cfg.node_id {
                return Err(io::Error::other(format!(
                    "the cluster config is for node {}, the node is {}",
                    c.node_id, cfg.node_id
                )));
            }
        }
        if let Some(id) = opts.force_recover {
            if id != cfg.node_id {
                tracing::error!(
                    target: "rsm",
                    named = id,
                    node = cfg.node_id,
                    "QUEEN_RAFT_FORCE_RECOVER names another node: refusing to start",
                );
                return Err(io::Error::other(format!(
                    "QUEEN_RAFT_FORCE_RECOVER={id}, but this node is {}: it names the ONE \
                     surviving node to recover, and is set on that node only",
                    cfg.node_id
                )));
            }
        }
        let data_dir = cfg.data_dir;
        let state_dir = data_dir.join("raft");
        let group = repair::group_of_dir(&data_dir);

        let (applied, term, durable, qlog_durable, cluster_version) = store
            .read(|r| {
                Ok((
                    r.applied_index()?,
                    r.applied_term()?,
                    r.durable_index()?,
                    r.meta_u64(crate::rsm::store::meta::QLOG_DURABLE_INDEX)?
                        .unwrap_or(0),
                    r.cluster_version()?,
                ))
            })
            .map_err(|e| io::Error::other(format!("read the store's recovery point: {e}")))?;
        // D20: a downgrade below what the cluster already writes.
        super::check_cluster_version(
            cfg.node_id,
            cluster_version,
            opts.kinds
                .unwrap_or(crate::rsm::effect::BASELINE_KINDS_VERSION),
        )?;
        if applied > 0 && !state_dir.join("state.json").exists() {
            return Err(io::Error::other(format!(
                "{} was written by the local replicator: the openraft replicator does not adopt \
                 an existing directory (start it on an empty one)",
                data_dir.display()
            )));
        }

        // The Raft RPC ports first: a taken port fails the open, not a task,
        // once it stayed taken for `QUEEN_BOOT_WAIT_S` (`rsm/boot_wait.rs`).
        // They listen only once openraft exists ([`network::listen`]): until
        // then a peer that connects is refused at once instead of waiting.
        // Every group of the node is served on the node's base port (group
        // 0's, [`shared_port`]); a group ≥ 1 also on its own port, base + g,
        // unless `QUEEN_RAFT_GROUP_PORTS=0`.
        #[cfg(feature = "server")]
        let (listener, mut port_hold) = match &cluster {
            Some(c) => {
                use crate::rsm::boot_wait::{boot_wait, until_free};
                let base = shared_port::base_of(&c.listen, c.group).ok_or_else(|| {
                    io::Error::other(format!(
                        "raft group {}: its listen address {} is not the base port plus {}",
                        c.group, c.listen, c.group
                    ))
                })?;
                let wait = boot_wait();
                let hold = until_free(network::raft_port(wait), || {
                    shared_port::serve::hold(
                        &base,
                        c.group,
                        c.token.as_deref().map(Arc::from),
                        c.group_ports,
                        c.sub_cluster,
                    )
                })?;
                let own = if c.group != 0 && c.group_ports {
                    let bind = || network::bind(&c.listen);
                    Some(until_free(network::raft_port(wait), bind)?)
                } else {
                    None
                };
                (own, Some(hold))
            }
            None => (None, None),
        };
        #[cfg(not(feature = "server"))]
        if cluster.is_some() {
            return Err(io::Error::other(
                "a raft cluster needs the `server` feature (the Raft RPC server)",
            ));
        }

        let store_for_lookup = store.clone();
        let lookup: PartitionLookup = Arc::new(move |pid| {
            store_for_lookup
                .read(|r| {
                    Ok(r.partition(pid)?
                        .map(|p| QLogSet::queue_id_of(&p.tenant, &p.queue)))
                })
                .map_err(|e| {
                    io::Error::other(format!("qlog route: partition read for pid {pid}: {e}"))
                })
        });
        let poison: Poison = Arc::new(Mutex::new(None));
        let opened = LogStore::open(OpenCfg {
            qlog_root: data_dir.join("qlog"),
            qopts: cfg.qopts,
            state_dir: state_dir.clone(),
            lookup,
            durable_index: durable,
            applied: applied_log_id(applied, term),
            qlog_durable_index: qlog_durable,
            qlog_tail: {
                let store = store.clone();
                Box::new(move |log| {
                    store
                        .read(|r| r.meta_u64(&crate::rsm::store::meta::qlog_tail_key(log)))
                        .map_err(|e| io::Error::other(format!("read qlog tail of q{log}: {e}")))
                })
            },
            poison: poison.clone(),
            cache_cap: opts.cache_cap,
            cluster_version: {
                let store = store.clone();
                Some(Arc::new(move || {
                    store
                        .read(|r| r.cluster_version())
                        .unwrap_or(crate::rsm::effect::BASELINE_KINDS_VERSION)
                }))
            },
            warm: super::local::QlogWarm::from_store(
                store.clone(),
                cfg.apply_cfg.apply_warm_threads,
            ),
        })?;
        // The `txns` rows' hash lists the checkpoint left in the queue logs:
        // back before openraft applies the replayed entries or anything reads.
        crate::rsm::txns_refill::refill(&*store, &opened.reader)?;
        crate::rsm::txns_refill::spawn_index_check(opened.reader.clone());
        crate::rsm::txns_refill::spawn_hashside_builder(&opened.reader);
        let qlog_tails = opened.tails.clone();
        let log = opened.store;
        let mut writer_join = Some(opened.writer);

        let restart = Arc::new(Restart::default());
        // A member counts as live for the membership checks while it answered
        // within two election timeouts (2 s by default: heartbeats go out
        // every 100 ms).
        let live_within = Duration::from_millis(
            2 * env_positive(
                "QUEEN_RAFT_ELECTION_MS",
                if cluster.is_some() { 1000 } else { 150 },
            ),
        )
        .max(Duration::from_secs(1));
        let shared = Arc::new(Shared {
            node_id: cfg.node_id,
            group: cluster.as_ref().map_or(0, |c| c.group),
            applied_index: Arc::new(AtomicU64::new(applied)),
            applied_term: watch::Sender::new(term),
            durable_index: AtomicU64::new(durable),
            proposals: AtomicU64::new(0),
            poison,
            waiters: Mutex::new(HashMap::new()),
            applied_notify: Arc::new(ApplyWake::new()),
            edge: Edge::new(applied),
            replicated: AtomicU64::new(u64::MAX),
            terms: Mutex::new(if applied > 0 {
                BTreeMap::from([(applied, term)])
            } else {
                BTreeMap::new()
            }),
            last_term: AtomicU64::new(term),
            restart: restart.clone(),
            leader_http: std::sync::RwLock::new(None),
            leader_raft: std::sync::RwLock::new(None),
            remote: Arc::new(std::sync::OnceLock::new()),
            local: Arc::new(std::sync::OnceLock::new()),
            call: Arc::new(std::sync::OnceLock::new()),
            members: Arc::new(members::MembersState::new(opts.kinds)),
            admin: Arc::new(admin::AdminCtx::new(
                opts.promote_max_lag,
                live_within,
                quiesce,
            )),
            apply_failure: Mutex::new(None),
            state_dir: state_dir.clone(),
            link_holds: link::Holds::open(&state_dir, opts.link_hold, opts.link_hold_disk_pct),
            member_holds: Arc::new(link::Holds::open_kind(
                link::HoldKind::Member,
                &state_dir,
                opts.member_hold,
                opts.member_hold_disk_pct,
            )),
            pipeline: AtomicU64::new(0),
            refused_in: AtomicU64::new(u64::MAX),
        });
        // The membership checks' catalogue inputs (D20): the committed cluster
        // version, and the token a joining node's `/raft/v1/state` takes.
        {
            let store_v = store.clone();
            let _ = shared.admin.kinds.set(admin::KindsCheck {
                cluster_version: Box::new(move || {
                    store_v
                        .read(|r| r.cluster_version())
                        .map_err(|e| e.to_string())
                }),
                token: cluster
                    .as_ref()
                    .and_then(|c| c.token.as_deref())
                    .map(Arc::from),
                group: cluster.as_ref().map_or(0, |c| c.group),
            });
        }

        // The apply thread.
        let (apply_tx, apply_rx) = apply::channel(cfg.apply_channel_capacity);
        let notify: Arc<dyn Notify> = Arc::new(RaftNotify {
            shared: shared.clone(),
            waker,
            gate: opened.gate.clone(),
            group,
        });
        let mut apply_join = None;

        // Everything below owns a thread or a runtime: on failure, unwind in
        // order (openraft, then the log writer, then the apply thread).
        let fail = |e: io::Error,
                    rt: Option<(tokio::runtime::Runtime, Option<RaftHandle<S>>)>,
                    writer_join: &mut Option<JoinHandle<()>>,
                    apply_join: &mut Option<JoinHandle<apply::Result<ApplyStats>>>,
                    log: &LogStore| {
            if let Some((rt, raft)) = rt {
                shutdown_raft(rt, raft);
            }
            log.close();
            if let Some(j) = writer_join.take() {
                let _ = j.join();
            }
            if let Some(j) = apply_join.take() {
                let _ = j.join();
            }
            e
        };

        match apply::spawn(
            store.clone(),
            data_dir.clone(),
            cfg.apply_cfg,
            notify,
            clock,
            apply_rx,
            Some(qlog_tails),
        ) {
            Ok(j) => apply_join = Some(j),
            Err(e) => {
                let e = io::Error::other(format!("start the apply thread: {e}"));
                return Err(fail(e, None, &mut writer_join, &mut apply_join, &log));
            }
        }

        let sm = match QueenSm::new(
            store.clone(),
            state_dir.clone(),
            apply_tx,
            shared.clone(),
            log.clone(),
        ) {
            Ok(sm) => sm,
            Err(e) => return Err(fail(e, None, &mut writer_join, &mut apply_join, &log)),
        };
        let config = match raft_config(cluster.is_some()) {
            Ok(c) => c,
            Err(e) => return Err(fail(e, None, &mut writer_join, &mut apply_join, &log)),
        };
        // Past the leader lease (`election_timeout_max`) and one more election
        // timeout: 3 s by default.
        let quorum_loss =
            Duration::from_millis(config.election_timeout_max + config.election_timeout_min);
        // openraft's leader lease: it takes a write only while a quorum has
        // acknowledged an RPC sent within it ([`Submitter`]).
        let lease = Duration::from_millis(config.election_timeout_max);
        // `QUEEN_RAFT_RT_THREADS` (default 4): openraft's core, the replication
        // streams to every follower and the Raft RPC server share this runtime.
        // Two threads ran ~60% busy on a leader shipping ~700 MB/s to two
        // followers (1M msg/s), and every commit queued behind them.
        let rt = match tokio::runtime::Builder::new_multi_thread()
            .worker_threads(env_positive("QUEEN_RAFT_RT_THREADS", 4))
            .thread_name("queen-raft")
            .enable_all()
            .build()
        {
            Ok(rt) => rt,
            Err(e) => return Err(fail(e, None, &mut writer_join, &mut apply_join, &log)),
        };
        // Committed entries reach the apply thread the moment openraft commits
        // them, not when it next calls the state machine ([`state_machine`]).
        let mut sm = sm;
        sm.start_apply_ahead(rt.handle());

        // The operator's repairs, before openraft reads the log ([`repair`]):
        // an apply-skip rewrite a crash interrupted, the entries
        // `QUEEN_RAFT_APPLY_SKIP` names, then `QUEEN_RAFT_FORCE_RECOVER`.
        {
            let skips: Vec<SkipSpec> = opts
                .apply_skip
                .iter()
                .filter(|s| s.group == group)
                .cloned()
                .collect();
            let skipped_in_store: std::collections::BTreeSet<u64> =
                match store.read(|r| apply::skipped_entries(r)) {
                    Ok(v) => v.into_iter().map(|(i, _)| i).collect(),
                    Err(e) => {
                        // The state machine holds the apply thread's only
                        // sender: it goes first, or the thread never ends.
                        drop(sm);
                        return Err(fail(
                            io::Error::other(format!("read the skipped entries: {e}")),
                            Some((rt, None)),
                            &mut writer_join,
                            &mut apply_join,
                            &log,
                        ));
                    }
                };
            let self_node = cluster
                .as_ref()
                .and_then(|c| c.members.get(&cfg.node_id).cloned());
            let force = opts.force_recover;
            let node_id = cfg.node_id;
            let applied_id = applied_log_id(applied, term);
            let mut log_r = log.clone();
            let state_r = state_dir.clone();
            let handle = rt.handle().clone();
            let repaired: io::Result<()> = std::thread::scope(|s| {
                s.spawn(move || {
                    handle.block_on(async move {
                        repair::finish_journal(&mut log_r, &state_r).await?;
                        repair::apply_skip(
                            &mut log_r,
                            &state_r,
                            &skips,
                            applied,
                            &skipped_in_store,
                        )
                        .await?;
                        if force.is_some() {
                            repair::force_recover(
                                &mut log_r, &state_r, node_id, self_node, applied_id,
                            )
                            .await?;
                        }
                        Ok(())
                    })
                })
                .join()
                .unwrap_or_else(|_| Err(io::Error::other("the boot repair panicked")))
            });
            if let Err(e) = repaired {
                tracing::error!(target: "rsm", error = %e, "raft: the boot repair refused; this node does not start");
                // The state machine holds the apply thread's only sender: it
                // goes first, or the thread never ends and the join hangs.
                drop(sm);
                return Err(fail(
                    e,
                    Some((rt, None)),
                    &mut writer_join,
                    &mut apply_join,
                    &log,
                ));
            }
        }

        // What sends this node's snapshot: to a follower that is too far
        // behind, and to a standby cluster's seed ([`link`]).
        let send_ctx = cluster.as_ref().map(|_| {
            let mut ctx = SendCtx::new(
                data_dir.clone(),
                store.clone(),
                opened.reader.clone(),
                sm.membership_at(),
            );
            if !opts.member_hold.is_zero() {
                let holds = shared.member_holds.clone();
                ctx.sending = Some(Arc::new(move |target: NodeId, applied: u64| {
                    if holds.note(&target.to_string(), applied) {
                        holds.save();
                    }
                }));
            }
            Arc::new(ctx)
        });
        let net = match (&cluster, &send_ctx) {
            (Some(c), Some(snap)) => Net::Http(HttpNetwork::new(
                c.token.clone(),
                snap.clone(),
                shared.members.clone(),
                &log,
                c.group,
            )),
            _ => Net::None(NoNetwork),
        };
        let members: BTreeMap<NodeId, Node> = match &cluster {
            Some(c) => c.members.clone(),
            None => BTreeMap::from([(cfg.node_id, QueenNode::default())]),
        };

        // openraft is built and initialized on a plain thread, never inside the
        // caller's runtime (a `block_on` there would panic).
        let node_id = cfg.node_id;
        let fresh = opened.fresh;
        let handle = rt.handle().clone();
        let log_for_raft = log.clone();
        let join_flag = opts.join;
        let probe = cluster.clone().filter(|c| c.members.len() > 1);
        // Whether this fresh node joins a cluster that exists already (it then
        // does not wait for a leader below: it has none until it is added).
        let mut joining = false;
        let joining_out = &mut joining;
        // The Raft RPC server starts as soon as openraft exists, BEFORE a fresh
        // node initializes: a fresh peer asks it whether it holds cluster
        // state (`/raft/v1/state`) and must get an answer, not a timeout.
        #[allow(unused_mut)]
        let mut server_stop = None;
        #[cfg(feature = "server")]
        let rpc_serve = match &cluster {
            Some(c) => {
                // The group's own port, if it has one: stopped with the group.
                let listener = listener.map(|l| {
                    let (stop_tx, stop_rx) = oneshot::channel::<()>();
                    server_stop = Some(stop_tx);
                    (l, stop_rx)
                });
                Some((
                    listener,
                    c.token.clone().map(Arc::<str>::from),
                    Arc::new(RecvCtx {
                        data_dir: data_dir.clone(),
                        restart: restart.clone(),
                        receiving: tokio::sync::Mutex::new(()),
                        // Where this node's log stands, for a leader that may
                        // send only what it lacks (a delta).
                        basis: {
                            let shared = shared.clone();
                            let reader = opened.reader.clone();
                            Some(Box::new(move || snapshot::Basis {
                                applied: shared.applied_index.load(Ordering::Acquire),
                                lanes: reader.lanes(),
                                shards: reader.shards(),
                                ..Default::default()
                            }))
                        },
                    }),
                    shared.remote.clone(),
                    shared.local.clone(),
                    shared.call.clone(),
                    shared.members.clone(),
                    shared.admin.clone(),
                    // A standby cluster reads this node's log only where the
                    // node has a token to ask it for (`QUEEN_LINK_TOKEN`).
                    c.link_token
                        .as_deref()
                        .zip(send_ctx.clone())
                        .map(|(t, snap)| network::LinkRpc {
                            source: link::LinkSource::new(log.clone(), shared.clone()),
                            snap,
                            token: Arc::<str>::from(t),
                            placement: c.link_placement.clone(),
                        }),
                ))
            }
            _ => None,
        };
        #[cfg(feature = "server")]
        let port_hold_ref = port_hold.as_mut();
        #[cfg(feature = "server")]
        let store_rpc = store.clone();
        let built: io::Result<RaftHandle<S>> = std::thread::scope(|s| {
            s.spawn(move || {
                handle.block_on(async move {
                    let raft = match net {
                        Net::None(n) => {
                            openraft::Raft::new(node_id, config, n, log_for_raft, sm).await
                        }
                        Net::Http(n) => {
                            openraft::Raft::new(node_id, config, n, log_for_raft, sm).await
                        }
                    }
                    .map_err(|e| io::Error::other(format!("openraft start: {e}")))?;
                    #[cfg(feature = "server")]
                    if let Some((
                        listener,
                        token,
                        snap,
                        remote,
                        local,
                        call,
                        view,
                        admin,
                        link_rpc,
                    )) = rpc_serve
                    {
                        let has_token = token.is_some();
                        let router = network::router(network::RpcState {
                            raft: raft.clone(),
                            store: store_rpc,
                            token,
                            snap,
                            remote,
                            local,
                            call,
                            members: view,
                            admin,
                            link: link_rpc,
                        });
                        // Listened on here, not in the serving task: a port
                        // that turns out to be taken fails the open, where a
                        // task that could not listen left a node up that no
                        // peer could reach.
                        if let Some((listener, stop_rx)) = listener {
                            let listener = network::listen(listener)?;
                            tokio::spawn(network::serve_router(
                                listener,
                                router.clone(),
                                has_token,
                                async move {
                                    let _ = stop_rx.await;
                                },
                            ));
                        }
                        if let Some(hold) = port_hold_ref {
                            hold.serve(router)?;
                        }
                    }
                    if fresh {
                        // A node that joins an existing cluster must NOT
                        // initialize one: with two such nodes a fresh majority
                        // of the old voter set would elect a leader of an
                        // empty log and overwrite the members that hold the
                        // data. `QUEEN_RAFT_JOIN` says so; without it, a peer
                        // that already holds cluster state says so.
                        let found = match (&probe, join_flag) {
                            (Some(c), false) => {
                                // The catalog's group joins after a bounded
                                // wait (`catalog_found_wait`); every other
                                // group waits for every peer.
                                let join_after = (c.group == crate::namespaces::CATALOG_GROUP)
                                    .then(catalog_found_wait);
                                founding_peer(c, join_after).await
                            }
                            _ => Found::Nobody,
                        };
                        if let Found::Unanswered(silent) = &found {
                            tracing::warn!(
                                target: "rsm",
                                node = node_id,
                                silent = ?silent,
                                "raft: the catalog's peers did not answer: this node joins the \
                                 catalog without founding it, and goes on asking them (sub-cluster \
                                 0's nodes start the catalog one at a time when a cluster becomes \
                                 one of sub-clusters: the last to start it founds it for all, once \
                                 every peer answers that it holds none)",
                            );
                            if let Some(c) = probe.clone() {
                                tokio::spawn(ask_on(c, raft.clone(), members.clone()));
                            }
                        }
                        if join_flag || !matches!(found, Found::Nobody) {
                            *joining_out = true;
                            // A member that comes back EMPTY (its disk
                            // replaced or wiped): the leader must let its log
                            // go back to nothing, or openraft stops it.
                            if let Some(c) = probe.clone() {
                                tokio::spawn(tell_peers_this_node_is_empty(c));
                            }
                            if let Found::NoneYet(plain) = &found {
                                say_none_yet(node_id, plain);
                            } else {
                                tracing::warn!(
                                    target: "rsm",
                                    node = node_id,
                                    explicit = join_flag,
                                    peer_with_state = ?found,
                                    "raft: this fresh node joins an existing cluster: it does \
                                     not initialize one, and serves 503 until the leader adds it \
                                     (POST /api/v1/system/raft/membership/learners)",
                                );
                            }
                        } else {
                            // Every node of a new cluster initializes with the
                            // same members; one that already heard from a peer
                            // is not allowed to, which is fine.
                            match raft.initialize(members).await {
                                Ok(()) => {}
                                Err(RaftError::APIError(InitializeError::NotAllowed(_))) => {}
                                Err(e) => {
                                    return Err(io::Error::other(format!(
                                        "openraft initialize: {e}"
                                    )))
                                }
                            }
                        }
                    }
                    Ok(raft)
                })
            })
            .join()
            .unwrap_or_else(|_| Err(io::Error::other("openraft start panicked")))
        });
        let raft = match built {
            Ok(r) => r,
            Err(e) => {
                return Err(fail(
                    e,
                    Some((rt, None)),
                    &mut writer_join,
                    &mut apply_join,
                    &log,
                ))
            }
        };

        // A cluster node's own calls to the leader (prepared commands, read
        // index, membership changes): one pooled client. Every node with a Raft
        // network has one, whatever `QUEEN_RAFT_PEERS` listed at its first
        // start: the membership lives in the log and grows past that list (a
        // node started alone, or a force-recovered survivor, gains members).
        let rpc = cluster
            .as_ref()
            .map(|c| (network::http_client(), c.token.clone().map(Arc::from)));

        // The role watch, the followers' progress and the purge driver.
        let (role_tx, role_rx) = watch::channel(Role::Candidate);
        rt.spawn(watch(
            raft.clone(),
            shared.clone(),
            log.clone(),
            role_tx,
            WatchOpts {
                preferred: cluster.as_ref().and_then(|c| c.preferred_leader),
                quorum_loss,
                ..WatchOpts::of(&opts)
            },
        ));

        // The submitter: proposals reach openraft in the order the batcher
        // first-polled them, each right after the entry it was planned on.
        let (submit_tx, submit_rx) = mpsc::unbounded_channel::<Submit>();
        rt.spawn(
            Submitter {
                raft: raft.clone(),
                shared: shared.clone(),
                lease,
            }
            .run(submit_rx),
        );

        // A single voter: wait until it leads with everything applied (I13). A
        // cluster node: until a leader is known, for a while. A node joining a
        // cluster has no leader until the leader adds it: it does not wait.
        let end = Instant::now()
            + if joining {
                Duration::ZERO
            } else if cluster.is_some() {
                cfg.replay_deadline.min(Duration::from_secs(30))
            } else {
                cfg.replay_deadline
            };
        loop {
            let role = *role_rx.borrow();
            let ready = match role {
                Role::Leader { .. } => true,
                Role::Follower { leader: Some(_) } => cluster.is_some(),
                // A learner (a member being added) is ready once it hears a
                // leader, like a follower.
                Role::Learner => {
                    cluster.is_some() && raft.metrics().borrow_watched().current_leader.is_some()
                }
                Role::Stopped => {
                    let why = match stopped_at_open(
                        shared.poisoned(),
                        restart.requested(),
                        opts.exit_on_restart,
                    ) {
                        StoppedAtOpen::Restart(why) => {
                            // The leader is answered that the snapshot is
                            // installed: let that answer leave first, as
                            // a running node does.
                            std::thread::sleep(SNAPSHOT_ANSWER_GRACE);
                            exit_to_load_snapshot(&why)
                        }
                        StoppedAtOpen::Fail(why) => why,
                    };
                    return Err(fail(
                        io::Error::other(why),
                        Some((rt, Some(raft))),
                        &mut writer_join,
                        &mut apply_join,
                        &log,
                    ));
                }
                _ => false,
            };
            if ready {
                break;
            }
            if Instant::now() >= end {
                if cluster.is_some() {
                    tracing::warn!(target: "rsm", node = node_id, role = ?role, "raft: no leader yet; serving 503 until one is elected");
                    break;
                }
                return Err(fail(
                    io::Error::other(format!(
                        "the node did not become a ready leader within {:?} (role {role:?})",
                        cfg.replay_deadline
                    )),
                    Some((rt, Some(raft))),
                    &mut writer_join,
                    &mut apply_join,
                    &log,
                ));
            }
            std::thread::sleep(Duration::from_millis(1));
        }

        tracing::info!(
            target: "rsm",
            node = node_id,
            cluster = cluster.as_ref().map(|c| c.members.len()).unwrap_or(1),
            store_applied = applied,
            store_durable = durable,
            recovered = opened.recovered,
            applied = shared.applied_index.load(Ordering::Acquire),
            last_log = ?log.last_log_id(),
            fresh,
            "openraft replicator open",
        );

        Ok(RaftReplicator {
            shared,
            raft: Some(raft.clone()),
            role_rx,
            submit_tx: Mutex::new(Some(submit_tx)),
            log,
            teardown: Mutex::new(Teardown {
                raft: Some(raft),
                rt: Some(rt),
                writer_join,
                apply_join,
                server_stop,
                #[cfg(feature = "server")]
                port_hold,
            }),
            store,
            qlog_reader: opened.reader,
            rpc,
        })
    }

    /// Install the handler that plans a follower's prepared command on this
    /// node (the facade, once it exists). Set once. The runtime it is set
    /// from is taken for the one the facade serves clients on: the Raft RPC
    /// server hands the followers' command streams to it ([`forward`]).
    pub fn set_remote_handler(&self, h: RemoteHandler) {
        if let Ok(rt) = tokio::runtime::Handle::try_current() {
            let _ = self.shared.admin.clients.set(rt);
        }
        let _ = self.shared.remote.set(h);
    }

    /// Install the handler that answers a peer's `/raft/v1/local` gather of
    /// this node's own dashboard data. Set once.
    pub fn set_local_handler(&self, h: RemoteHandler) {
        let _ = self.shared.local.set(h);
    }

    /// Install the handler that answers `/raft/v1/call`: a call of this
    /// group from a node that does not run it. Set once.
    pub fn set_call_handler(&self, h: RemoteHandler) {
        let _ = self.shared.call.set(h);
    }

    /// The membership as this node sees it, with the leader's view of each
    /// follower's replication when this node leads (the dashboard's Raft view).
    pub fn cluster_view(&self) -> ClusterView {
        let Some(m) = self.metrics_now() else {
            return ClusterView {
                node_id: self.shared.node_id,
                ..ClusterView::default()
            };
        };
        let mc = m.membership_config.membership();
        let voters: std::collections::BTreeSet<NodeId> = mc.voter_ids().collect();
        let mut ids: Vec<NodeId> = voters.iter().copied().collect();
        ids.extend(mc.non_write_voter_ids());
        ids.sort_unstable();
        ids.dedup();
        let members = ids
            .into_iter()
            .map(|id| {
                let node = mc.get_node(&id);
                let matched = m
                    .replication
                    .as_ref()
                    .and_then(|r| r.get(&id))
                    .map(|l| l.as_ref().map(|l| rsm_index(l.index)).unwrap_or(0));
                let heartbeat_age_ms = m
                    .heartbeat
                    .as_ref()
                    .and_then(|h| h.get(&id))
                    .and_then(|t| t.as_ref())
                    .map(|t| openraft::Instant::elapsed(&**t).as_millis() as u64);
                MemberView {
                    node_id: id,
                    raft_addr: node.map(|n| n.raft.clone()).unwrap_or_default(),
                    http_addr: node.map(|n| n.http.clone()).unwrap_or_default(),
                    voter: voters.contains(&id),
                    matched,
                    heartbeat_age_ms,
                }
            })
            .collect();
        ClusterView {
            node_id: self.shared.node_id,
            leader: m.current_leader,
            term: m.current_term,
            members,
        }
    }

    /// POST `body` to a peer's Raft RPC `path` and return the answer's bytes
    /// (a dashboard gather; never on the message path).
    pub async fn call_peer(
        &self,
        raft_addr: &str,
        path: &str,
        body: bytes::Bytes,
        ttl: Duration,
    ) -> Result<bytes::Bytes, String> {
        let Some((client, token)) = self.rpc.as_ref() else {
            return Err("not a cluster node".to_string());
        };
        let url = shared_port::url(raft_addr, self.shared.group, path, token.as_deref()).await;
        network::post(
            client,
            &url,
            token.as_deref(),
            "application/json",
            axum::body::Body::from(body),
            ttl,
        )
        .await
        .map_err(|e| {
            shared_port::refresh(raft_addr, self.shared.group, token.as_deref());
            match e {
                network::Fail::Unreachable(m) | network::Fail::Network(m) => m,
            }
        })
    }

    /// [`RaftReplicator::call_peer`] for a caller with room for `max` bytes: a
    /// longer answer is not read.
    pub async fn call_peer_max(
        &self,
        raft_addr: &str,
        path: &str,
        body: bytes::Bytes,
        ttl: Duration,
        max: u64,
    ) -> Result<AnswerInRoom, String> {
        let Some((client, token)) = self.rpc.as_ref() else {
            return Err("not a cluster node".to_string());
        };
        let url = shared_port::url(raft_addr, self.shared.group, path, token.as_deref()).await;
        let read = network::post_with_room(
            client,
            &url,
            token.as_deref(),
            "application/json",
            axum::body::Body::from(body),
            ttl,
            |declared| match declared {
                Some(n) if n > max => Err(n),
                _ => Ok(((), usize::try_from(max).unwrap_or(usize::MAX))),
            },
        )
        .await;
        match read {
            Ok(network::Read::Whole(text, ())) => Ok(AnswerInRoom::Whole(text)),
            Ok(network::Read::NoRoom(n)) => Ok(AnswerInRoom::TooLarge(n)),
            // How much longer it is, nobody said.
            Ok(network::Read::Longer) => Ok(AnswerInRoom::TooLarge(max.saturating_mul(2))),
            Err(network::Fail::Unreachable(m) | network::Fail::Network(m)) => {
                shared_port::refresh(raft_addr, self.shared.group, token.as_deref());
                Err(m)
            }
        }
    }

    /// Whether this node is part of a multi-node cluster (it has peers to
    /// send prepared commands to).
    pub fn is_cluster(&self) -> bool {
        self.rpc.is_some()
    }

    /// The Raft RPC address of the leader when another node leads.
    pub fn leader_raft(&self) -> Option<String> {
        self.shared
            .leader_raft
            .read()
            .expect("leader_raft")
            .as_deref()
            .map(str::to_string)
    }

    /// [`Self::leader_raft`] with the cluster's token.
    pub fn leader_rpc(&self) -> Option<(String, Option<String>)> {
        let (_, token) = self.rpc.as_ref()?;
        Some((self.leader_raft()?, token.as_deref().map(str::to_string)))
    }

    /// POST `body` to the leader's `path` (`/raft/v1/...`) and return the
    /// answer's bytes. At most `QUEEN_RAFT_FWD_INFLIGHT` calls are in flight.
    async fn call_leader(
        &self,
        path: &str,
        content_type: &str,
        body: bytes::Bytes,
        ttl: Duration,
    ) -> Result<bytes::Bytes, RemoteError> {
        let Some((client, token)) = self.rpc.as_ref() else {
            return Err(RemoteError::NoLeader);
        };
        let Some(addr) = self.leader_raft() else {
            return Err(RemoteError::NoLeader);
        };
        let url = shared_port::url(&addr, self.shared.group, path, token.as_deref()).await;
        // Every call holds one HTTP/1 connection to the leader while in flight,
        // so the calls in flight are the connections open. A push is forwarded
        // as one call per partition, all at once: 32 pushes of 1,000 new
        // partitions each put ~26,500 connections on one follower, the
        // ephemeral ports ran out, and connect() spun on every core of it.
        // Past the gate a call waits here for a free slot, and the connection
        // that slot frees is reused.
        let _slot = match tokio::time::timeout(ttl, forward_gate().acquire()).await {
            Ok(Ok(slot)) => slot,
            _ => {
                return Err(RemoteError::Transport(
                    "no forward slot within the deadline".into(),
                ))
            }
        };
        network::post(
            client,
            &url,
            token.as_deref(),
            content_type,
            axum::body::Body::from(body),
            ttl,
        )
        .await
        .map_err(|e| {
            shared_port::refresh(&addr, self.shared.group, token.as_deref());
            match e {
                network::Fail::Unreachable(m) => RemoteError::Transport(m),
                // Connected: the request may have reached the leader.
                network::Fail::Network(m) => RemoteError::Lost(m),
            }
        })
    }

    /// Send a prepared command to the leader; the answer is the encoded reply.
    /// Over this node's batched streams ([`forward`]), or as one
    /// `/raft/v1/submit` call to a leader that does
    /// not serve them (an older version). `drain`: a command that stores
    /// nothing (a pop, an ack), which does not wait for the forward window.
    pub async fn forward_command(
        &self,
        body: bytes::Bytes,
        ttl: Duration,
        drain: bool,
    ) -> Result<bytes::Bytes, RemoteError> {
        let Some((_, token)) = self.rpc.as_ref() else {
            return Err(RemoteError::NoLeader);
        };
        let Some(addr) = self.shared.leader_raft.read().expect("leader_raft").clone() else {
            return Err(RemoteError::NoLeader);
        };
        let fwd = self.shared.edge.fwd.get_or_init(|| {
            forward::Forwarder::new(
                self.shared.node_id,
                token.clone(),
                forward::FwdConfig::from_env(),
            )
            .for_group(self.shared.group)
        });
        if !fwd.is_legacy(&addr) {
            match fwd.call(&addr, body.clone(), ttl, drain).await {
                Ok(answer) => return Ok(answer),
                Err(forward::FwdError::Transport(m)) => return Err(RemoteError::Transport(m)),
                Err(forward::FwdError::Lost(m)) => return Err(RemoteError::Lost(m)),
                Err(forward::FwdError::Unsupported) => {}
            }
        }
        self.call_leader("/raft/v1/submit", "application/octet-stream", body, ttl)
            .await
    }

    /// What this node must have applied for a linearizable read here, as the
    /// leader names it.
    ///
    /// The read barriers of a follower share their calls: one call is on its
    /// way at a time, and every barrier that starts meanwhile waits for the
    /// NEXT one, which then answers all of them. A call only answers the
    /// barriers that started before it was sent — the leader names its commit
    /// point when the call reaches it, or a later entry, so it covers every write
    /// answered before those barriers started — and the leader sees one
    /// read-index round per round trip, however many reads this node serves.
    pub async fn leader_read_index(&self, ttl: Duration) -> Result<ReadPoint, RemoteError> {
        let Some((client, token)) = self.rpc.clone() else {
            return Err(RemoteError::NoLeader);
        };
        let deadline = Instant::now() + ttl;
        let (tx, rx) = oneshot::channel();
        let start = {
            let mut st = self.shared.edge.reads.lock().expect("reads");
            st.next.push((tx, deadline));
            !std::mem::replace(&mut st.calling, true)
        };
        if start {
            tokio::spawn(read_index_rounds(self.shared.clone(), client, token));
        }
        match tokio::time::timeout_at(tokio::time::Instant::from_std(deadline), rx).await {
            Ok(Ok(r)) => r,
            Ok(Err(_)) => Err(RemoteError::Transport(
                "the read index call was dropped".into(),
            )),
            Err(_) => Err(RemoteError::Transport(
                "no read index within the deadline".into(),
            )),
        }
    }

    /// The reads and writes here that wait until this node has applied an index.
    #[cfg(test)]
    pub(crate) fn waiting_for_applied_for_test(&self) -> usize {
        self.shared.edge.applied.registered()
    }

    /// [`Shared::wait_read`].
    #[cfg(test)]
    pub(crate) async fn wait_read_for_test(&self, at: ReadPoint, deadline: Instant) -> bool {
        self.shared.wait_read(at, deadline).await
    }

    /// Read-index calls this node made to a leader.
    #[cfg(test)]
    pub(crate) fn read_index_calls_for_test(&self) -> u64 {
        self.shared.edge.read_calls.load(Ordering::Relaxed)
    }

    /// Wait until this node has applied `index`; `false` at the deadline, or
    /// once this node stopped applying short of it.
    pub async fn wait_applied(&self, index: u64, deadline: Instant) -> bool {
        self.shared.wait_applied(index, deadline).await
    }

    /// This node's [`Progress`].
    pub fn progress(&self) -> Progress {
        Progress {
            committed: self.log.committed_index(),
            applied: self.shared.applied_index.clone(),
            shared: Arc::downgrade(&self.shared),
        }
    }

    /// [`Replicator::read_barrier`], asked once.
    async fn read_barrier_once(&self, deadline: Instant) -> Result<u64, ProposeError> {
        if let Some(why) = self.shared.poisoned() {
            return Err(ProposeError::Fatal(why));
        }
        let Some(raft) = self.raft.as_ref() else {
            return Err(ProposeError::Fatal("openraft stopped".into()));
        };
        // A follower serving its own clients asks the leader for the read
        // index and waits until it has applied that far itself.
        if self.is_cluster()
            && client_offload_from_env()
            && !matches!(*self.role_rx.borrow(), Role::Leader { .. })
        {
            let ttl = deadline.saturating_duration_since(Instant::now());
            let at = match self.leader_read_index(ttl).await {
                Ok(at) => at,
                // The leader this node knows does not lead any more, or cannot
                // be reached: "who leads?" has no answer now, as with none
                // known. What the connection said names this cluster's
                // addresses, and is for the log.
                Err(e) => {
                    tracing::debug!(target: "rsm", error = ?e, "raft: no read index from the leader");
                    return Err(ProposeError::NotLeader { hint: None });
                }
            };
            if !self.shared.wait_read(at, deadline).await {
                return Err(ProposeError::Timeout);
            }
            return Ok(self.applied_index());
        }
        // openraft waits until this node has applied it.
        tokio::time::timeout_at(
            tokio::time::Instant::from_std(deadline),
            raft.ensure_linearizable(ReadPolicy::ReadIndex),
        )
        .await
        .map_err(|_| ProposeError::Timeout)?
        .map_err(|e| match (e.forward_to_leader(), e.fatal()) {
            (Some(f), _) => ProposeError::NotLeader { hint: f.leader_id },
            (None, Some(f)) => ProposeError::Fatal(f.to_string()),
            // It leads by its own account, and no majority confirms it.
            (None, None) => ProposeError::NotLeader { hint: None },
        })?;
        Ok(self.applied_index())
    }

    /// Wait until this node knows the entry at RSM `index` committed, and say
    /// whether it is of `term` — the leader's reply for an entry it planned at
    /// `(index, term)` — or another term's entry took that index.
    ///
    /// Committed HERE is this node's own view: its log holds the entry and
    /// the leader told it the commit point passed it (openraft's local
    /// committed: the entries up to it match the log that committed them). A
    /// committed entry is never replaced, so its term is final, and the
    /// answer needs nothing from the leader's honesty: a leader that lost its
    /// term and answered for an index the new leader's entry holds (Jepsen
    /// W3c, pause) is caught as `Superseded`, as the applied-term check
    /// caught it — only sooner. The commit point reaches a follower one
    /// append after the leader commits; its apply may run seconds behind.
    pub async fn wait_committed(&self, index: u64, term: u64, deadline: Instant) -> Landed {
        if self.shared.applied_index.load(Ordering::Acquire) >= index {
            return self.landed_applied(index, term);
        }
        self.start_commit_watch();
        if !self.shared.edge.committed.wait(index, deadline).await {
            // The commit watch ends with openraft; apply may still have got
            // there.
            if self.shared.applied_index.load(Ordering::Acquire) >= index {
                return self.landed_applied(index, term);
            }
            return Landed::NotYet;
        }
        match self.log_term_at(index).await {
            Some(t) if t == term => Landed::Committed,
            Some(_) => Landed::Superseded,
            // Only applied entries leave the log's memory: it applied.
            None if self.shared.applied_index.load(Ordering::Acquire) >= index => {
                self.landed_applied(index, term)
            }
            None => Landed::NotYet,
        }
    }

    /// [`RaftReplicator::wait_committed`] for an index this node applied: the
    /// applied term decides. An unknown term (an index below what this run
    /// opened at) is taken as the reply's, as the follower's check always did.
    fn landed_applied(&self, index: u64, term: u64) -> Landed {
        match self.shared.term_at(index) {
            Some(t) if t != term => Landed::Superseded,
            _ => Landed::Committed,
        }
    }

    /// The term of the entry at RSM `index` in this node's log, if the log
    /// still holds it.
    async fn log_term_at(&self, index: u64) -> Option<u64> {
        use openraft::RaftLogReader;
        let at = index.checked_sub(1)?;
        let mut log = self.log.clone();
        let entries = log.try_get_log_entries(at..at + 1).await.ok()?;
        entries
            .first()
            .filter(|e| e.log_id.index == at)
            .map(|e| term_of(&e.log_id))
    }

    /// Start publishing this node's commit point to [`Edge::committed`]: one
    /// task on the caller's runtime (the client-facing one), watching
    /// openraft's metrics, which it flushes on every turn of its loop. Once.
    fn start_commit_watch(&self) {
        let edge = &self.shared.edge;
        if edge.commit_watch.get().is_some() {
            return;
        }
        let (Some(raft), Ok(rt)) = (self.raft.as_ref(), tokio::runtime::Handle::try_current())
        else {
            return;
        };
        edge.commit_watch.get_or_init(|| {
            let mut metrics = raft.metrics();
            let shared = Arc::downgrade(&self.shared);
            let known = self.log.committed_index();
            rt.spawn(async move {
                loop {
                    let committed = metrics
                        .borrow_watched()
                        .local_committed
                        .as_ref()
                        .map_or(0, |l| rsm_index(l.index));
                    let Some(sh) = shared.upgrade() else {
                        return;
                    };
                    // openraft may show a commit here before it saves it.
                    known.fetch_max(committed, Ordering::AcqRel);
                    sh.edge.committed.advance_and_drain(committed);
                    drop(sh);
                    if metrics.changed().await.is_err() {
                        if let Some(sh) = shared.upgrade() {
                            sh.edge.committed.close();
                        }
                        return;
                    }
                }
            });
        });
    }

    /// The HTTP address of the leader when another node leads (a follower
    /// forwards client requests there). `None` when this node leads, no
    /// leader is known, or the leader's address is not in the membership.
    pub fn leader_http(&self) -> Option<String> {
        self.shared
            .leader_http
            .read()
            .expect("leader_http")
            .as_deref()
            .map(str::to_string)
    }

    /// Why this node stopped to restart, if it did (a received snapshot).
    pub fn restart_requested(&self) -> Option<String> {
        self.shared.restart.requested()
    }

    /// Entries in memory and their bytes.
    pub fn log_cache(&self) -> (usize, usize) {
        self.log.cached()
    }

    /// This node's log as a standby cluster reads it ([`link`]).
    pub fn link_source(&self) -> link::LinkSource {
        link::LinkSource::new(self.log.clone(), self.shared.clone())
    }

    /// The RSM index of the last entry openraft purged (0 for none).
    pub fn purged_index(&self) -> u64 {
        self.metrics_now()
            .and_then(|m| m.purged)
            .map(|p| rsm_index(p.index))
            .unwrap_or(0)
    }

    /// The node id.
    pub fn node_id(&self) -> NodeId {
        self.shared.node_id
    }

    /// The highest effect catalogue version this node reads, as it tells the
    /// leader (D20, [`RaftOpts::kinds`]; the baseline when it says nothing).
    pub fn kinds(&self) -> u32 {
        self.shared.members.reads_kinds()
    }

    /// Who is in the cluster and when the leader last heard from each member,
    /// as this node knows it ([`members`]).
    pub fn members(&self) -> super::ClusterMembers {
        let m = self.metrics_now();
        self.shared.members.members(m.as_ref(), self.shared.node_id)
    }

    /// The membership for an operator (`GET /api/v1/system/raft/membership`): the
    /// leader's own view — taken here when this node leads, fetched from the
    /// leader over the Raft RPC port otherwise — or, with no leader to ask,
    /// this node's membership with the last members view the leader sent it
    /// (`source: "follower"`).
    pub async fn membership_status(&self, deadline: Instant) -> MembershipStatus {
        let Some(m) = self.metrics_now() else {
            return MembershipStatus {
                node_id: self.shared.node_id,
                source: "stopped".into(),
                ..MembershipStatus::default()
            };
        };
        if m.state == ServerState::Leader || self.rpc.is_none() {
            return admin::status(&m, &self.shared.members, &self.shared.admin);
        }
        let ttl = deadline
            .saturating_duration_since(Instant::now())
            .min(Duration::from_secs(5));
        let call = admin::AdminCall {
            change: None,
            timeout_ms: ttl.as_millis() as u64,
        };
        if let Ok(body) = serde_json::to_vec(&call) {
            if let Ok(b) = self
                .call_leader(
                    "/raft/v1/membership",
                    "application/json",
                    Bytes::from(body),
                    ttl,
                )
                .await
            {
                if let Ok(Ok(st)) =
                    serde_json::from_slice::<admin::AdminAnswer>(&b).map(|a| a.into_result())
                {
                    return st;
                }
            }
        }
        admin::status(&m, &self.shared.members, &self.shared.admin)
    }

    /// Change the membership (the operator endpoints, [`admin`]): checked and
    /// made on the leader, which answers once the change committed, with the
    /// membership it left. A follower forwards the change to the leader over
    /// the Raft RPC port; with no leader known it answers `NotLeader`.
    pub async fn admin_change(
        &self,
        change: MembershipChange,
        deadline: Instant,
    ) -> Result<MembershipStatus, ReplError> {
        let raft = self
            .raft
            .as_ref()
            .ok_or_else(|| repl_err("openraft stopped"))?;
        if self.rpc.is_none() {
            return Err(ReplError::Unsupported(
                "this node runs as a single voter without a Raft network (QUEEN_RAFT_PEERS \
                 unset): restart it with QUEEN_RAFT_PEERS listing at least itself before \
                 changing its membership"
                    .into(),
            ));
        }
        let Some(m) = self.metrics_now() else {
            return Err(repl_err("openraft stopped"));
        };
        if m.state == ServerState::Leader {
            return admin::change_on_leader(
                raft,
                &self.shared.members,
                &self.shared.admin,
                change,
                deadline,
            )
            .await;
        }
        let ttl = deadline.saturating_duration_since(Instant::now());
        let call = admin::AdminCall {
            change: Some(change),
            timeout_ms: ttl.as_millis() as u64,
        };
        let body = serde_json::to_vec(&call).map_err(repl_err)?;
        match self
            .call_leader(
                "/raft/v1/membership",
                "application/json",
                Bytes::from(body),
                ttl + Duration::from_secs(1),
            )
            .await
        {
            Ok(b) => serde_json::from_slice::<admin::AdminAnswer>(&b)
                .map_err(|e| ReplError::Fatal(format!("the leader's answer: {e}")))?
                .into_result(),
            Err(RemoteError::NoLeader) => Err(ReplError::NotLeader {
                hint: m.current_leader.filter(|l| *l != m.id),
            }),
            Err(RemoteError::Transport(msg)) | Err(RemoteError::Lost(msg)) => {
                Err(ReplError::refused(
                    "leader_unreachable",
                    format!(
                        "the leader did not answer ({msg}): the change may or may not have been \
                         made; read the membership before repeating it"
                    ),
                ))
            }
        }
    }

    /// What `/health` shows about apply: the entries this node applied as skip
    /// markers (an operator's `QUEEN_RAFT_APPLY_SKIP`, with their digests where
    /// this node rewrote them itself), and the entry that stopped apply here,
    /// if one did.
    pub fn apply_status(&self) -> serde_json::Value {
        let in_store = self
            .store
            .read(|r| apply::skipped_entries(r))
            .unwrap_or_default();
        let rewritten = repair::skipped_here(&self.shared.state_dir).unwrap_or_default();
        let skipped: Vec<serde_json::Value> = in_store
            .into_iter()
            .map(|(index, term)| {
                let digest = rewritten
                    .iter()
                    .find(|s| s.index == index)
                    .map(|s| s.digest.clone());
                serde_json::json!({"index": index, "term": term, "digest": digest})
            })
            .collect();
        let failure = self
            .shared
            .apply_failure
            .lock()
            .expect("apply failure")
            .clone();
        serde_json::json!({ "skipped": skipped, "failure": failure })
    }

    /// The store, for a test's reads.
    #[cfg(test)]
    pub(crate) fn store_for_test(&self) -> Arc<S> {
        self.store.clone()
    }

    /// This node's raft log, for a test that holds its replication reads.
    #[cfg(test)]
    pub(crate) fn log_for_test(&self) -> &LogStore {
        &self.log
    }

    /// Append an entry that is not the driver's, as nothing in the broker does
    /// while a driver plans: its index.
    #[cfg(test)]
    pub(crate) async fn append_blank_for_test(&self) -> u64 {
        let written = self.raft.as_ref().expect("raft").write_blank().await;
        rsm_index(written.expect("a blank entry").log_id.index)
    }

    /// openraft itself, for a test that decides who leads.
    #[cfg(test)]
    pub(crate) fn raft_for_test(&self) -> &RaftHandle<S> {
        self.raft.as_ref().expect("raft")
    }

    /// The openraft index openraft has purged up to by its own account: that
    /// moves when it issues a purge, and the log's own
    /// ([`Self::purged_index`]) when the purge runs. The answer comes after
    /// every call made before this one.
    #[cfg(test)]
    pub(crate) async fn purge_issued_for_test(&self) -> Option<u64> {
        self.raft_for_test()
            .with_raft_state(|st| st.log_ids.purged().map(|l| l.index))
            .await
            .expect("raft")
    }

    /// openraft's metrics as they are now.
    #[cfg(test)]
    pub(crate) fn raft_metrics_for_test(&self) -> Option<openraft::RaftMetrics<TypeConfig>> {
        self.metrics_now()
    }

    /// Build a snapshot, then purge the log up to openraft index `upto`
    /// (openraft caps it at the snapshot), as the purge driver does.
    #[cfg(test)]
    pub(crate) async fn snapshot_and_purge_for_test(&self, upto: u64) {
        self.snapshot_for_test(upto).await;
        let raft = self.raft.as_ref().expect("raft");
        raft.trigger().purge_log(upto).await.expect("purge");
    }

    /// Ask openraft for a new snapshot, and to purge all that the one it has
    /// covers, whatever its streams still read: it is openraft that must wait
    /// for them. Only on a node that has built a snapshot already
    /// ([`Self::snapshot_for_test`]).
    #[cfg(test)]
    pub(crate) async fn purge_all_for_test(&self) {
        let raft = self.raft.as_ref().expect("raft");
        let _ = raft.trigger().snapshot().await;
        let _ = raft.trigger().purge_log(u64::MAX - 1).await;
    }

    /// Build a snapshot at openraft index `at_least` or later, and purge
    /// nothing.
    #[cfg(test)]
    pub(crate) async fn snapshot_for_test(&self, at_least: u64) {
        let raft = self.raft.as_ref().expect("raft");
        let end = Instant::now() + Duration::from_secs(60);
        // A snapshot is built at the store's durable index: again until that
        // has reached `at_least`. Asked for only once that index has passed
        // it, which it trails after a burst: a build refused (at a durable
        // index whose term this node never noted, the bootstrap entry, before
        // the first checkpoint past it) is fatal to openraft, and stops the
        // node. The purge driver never asks that early.
        while self
            .metrics_now()
            .and_then(|m| m.snapshot)
            .is_none_or(|s| s.index < at_least)
        {
            assert!(
                Instant::now() < end,
                "no snapshot at {at_least} within 60 s"
            );
            if self.shared.durable() > at_least {
                raft.trigger().snapshot().await.expect("snapshot");
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// openraft's own `last_applied` (RSM numbering), for a test that checks
    /// it never runs ahead of the store.
    #[cfg(test)]
    pub(crate) fn openraft_applied_for_test(&self) -> u64 {
        self.metrics_now()
            .and_then(|m| m.last_applied)
            .map(|l| rsm_index(l.index))
            .unwrap_or(0)
    }

    /// The per-queue-log reader: pop payloads and the planner's dedup reads.
    pub fn qlog_reader(&self) -> QLogReader {
        self.qlog_reader.clone()
    }

    /// On the way out (the binary's SIGTERM): a leader hands its leadership to
    /// the most caught-up live voter and waits, up to `wait`, until another
    /// node leads — so stopping the leader (a rolling restart) costs the
    /// cluster one transfer instead of an election timeout without a leader
    /// (1-2 s). This node also stops campaigning, for good: leading again would
    /// end in an election when it exits. Returns the new leader; `None` when
    /// this node did not lead, had no live voter to hand to, or no other node
    /// took over in time (the cluster then elects as it would have anyway).
    pub async fn hand_off_leadership(&self, wait: Duration) -> Option<NodeId> {
        let raft = self.raft.as_ref()?;
        raft.runtime_config().elect(false);
        let me = self.shared.node_id;
        let mut metrics = raft.metrics();
        {
            let m = metrics.borrow_watched();
            if m.state != ServerState::Leader
                || m.membership_config.membership().voter_ids().count() < 2
            {
                return None;
            }
        }
        let t0 = Instant::now();
        let mut asked: Option<(NodeId, Instant)> = None;
        loop {
            let m = metrics.borrow_watched().clone();
            if let Some(l) = m.current_leader.filter(|l| *l != me) {
                tracing::info!(
                    target: "rsm",
                    to = l,
                    ms = t0.elapsed().as_millis() as u64,
                    "raft: leadership handed off"
                );
                return Some(l);
            }
            if m.state == ServerState::Leader
                && asked.is_none_or(|(_, at)| at.elapsed() >= HAND_OFF_RETRY)
            {
                let Some(to) = most_caught_up(&m, &self.shared.members) else {
                    tracing::warn!(target: "rsm", "raft: no live voter to hand leadership to");
                    return None;
                };
                if let Err(e) = raft.trigger().transfer_leader(to).await {
                    tracing::warn!(target: "rsm", to, error = %e, "raft: leadership hand-off");
                    return None;
                }
                asked = Some((to, Instant::now()));
            }
            let left = wait.saturating_sub(t0.elapsed());
            if left.is_zero() {
                tracing::warn!(
                    target: "rsm",
                    to = ?asked.map(|(to, _)| to),
                    ms = wait.as_millis() as u64,
                    "raft: no other node took leadership over in time"
                );
                return None;
            }
            if let Ok(Err(_)) =
                tokio::time::timeout(left.min(HAND_OFF_RETRY), metrics.changed()).await
            {
                return None;
            }
        }
    }

    /// Stop the node and return the apply thread's stats and the store handle.
    pub fn shutdown(self) -> io::Result<(ApplyStats, Arc<S>)> {
        let stats = self.stop_and_flush()?;
        Ok((stats, self.store.clone()))
    }

    /// Stop consensus, close the log writer, and join the apply thread so the
    /// final checkpoint lands durably on disk. Idempotent and safe via `&self`,
    /// so SIGTERM shutdown flushes the store even if background tasks still
    /// hold an `Arc<NodeReplicator>`.
    pub fn stop_and_flush(&self) -> io::Result<ApplyStats> {
        let mut td = self.teardown.lock().unwrap_or_else(|p| p.into_inner());
        self.submit_tx
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take();
        // The base port first: no request of a peer is handed to this
        // group's runtime once it goes.
        #[cfg(feature = "server")]
        td.port_hold.take();
        if let Some(stop) = td.server_stop.take() {
            let _ = stop.send(());
        }
        if let Some(rt) = td.rt.take() {
            shutdown_raft(rt, td.raft.take());
        }
        // openraft has dropped its log store clones and the state machine (the
        // apply thread's only sender); ours goes too, and the threads drain.
        self.log.close();
        if let Some(j) = td.writer_join.take() {
            j.join()
                .map_err(|_| io::Error::other("raft log writer panicked"))?;
        }
        match td.apply_join.take() {
            Some(j) => match j.join() {
                Ok(Ok(stats)) => Ok(stats),
                Ok(Err(e)) => Err(io::Error::other(format!("apply thread: {e}"))),
                Err(_) => Err(io::Error::other("apply thread panicked")),
            },
            None => Ok(ApplyStats::default()),
        }
    }

    fn metrics_now(&self) -> Option<openraft::RaftMetrics<TypeConfig>> {
        self.raft
            .as_ref()
            .map(|r| r.metrics().borrow_watched().clone())
    }

    /// How long ago a quorum last acknowledged this node as leader (openraft's
    /// `last_quorum_acked`): the consumption engine's leader lease
    /// (`crate::rsm::consume`). `None` while this node does not lead, or no
    /// quorum has acknowledged it yet in this term; a single voter is its own
    /// quorum (zero).
    pub fn quorum_ack_age(&self) -> Option<Duration> {
        let raft = self.raft.as_ref()?;
        let metrics = raft.metrics();
        let m = metrics.borrow_watched();
        if m.state != ServerState::Leader {
            return None;
        }
        quorum_age(&m)
    }

    /// Whether this node leads under openraft's leader lease: a quorum
    /// acknowledged an RPC it sent within `election_timeout_max`, the time each
    /// of those voters refuses to vote for another node. Until then no other
    /// node can be elected; past it one can, while openraft keeps this node
    /// Leader until a newer term reaches it, which never happens while a
    /// partition cuts it off. openraft refuses its writes past it too
    /// ([`Submitter`]).
    pub fn leader_lease_holds(&self) -> bool {
        let Some(raft) = self.raft.as_ref() else {
            return false;
        };
        let lease = Duration::from_millis(raft.config().election_timeout_max);
        self.quorum_ack_age().is_some_and(|age| age < lease)
    }
}

impl<S: Store + 'static> Drop for RaftReplicator<S> {
    fn drop(&mut self) {
        let _ = self.stop_and_flush();
    }
}

/// Stop openraft and its runtime from a plain thread (never inside a runtime).
fn shutdown_raft<S: Store + 'static>(rt: tokio::runtime::Runtime, raft: Option<RaftHandle<S>>) {
    std::thread::scope(|s| {
        s.spawn(move || {
            if let Some(raft) = raft {
                let _ = rt.block_on(raft.shutdown());
                drop(raft);
            }
            rt.shutdown_timeout(Duration::from_secs(5));
        });
    });
}

/// What `POST /raft/v1/state` answers: whether a node holds cluster state (a
/// fresh node asks its peers before it initializes a cluster).
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct NodeState {
    pub node_id: NodeId,
    pub term: u64,
    /// RSM numbering; `None` for an empty log.
    pub last_log_index: Option<u64>,
    pub voters: Vec<NodeId>,
    /// It has a log, a term or a membership: a cluster exists around it.
    pub initialized: bool,
    /// The effect catalogue version it reads (D20), what a leader asks before
    /// it adds the node ([`admin`]). Absent from a node older than
    /// 2.0.0-beta.2, which reads the baseline.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kinds: Option<u32>,
    /// This node's own storage health (2.12, [`health`]): what the leader's
    /// write gate counts. Absent from an older node, which counts as healthy;
    /// an older node reading it ignores it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub storage: Option<crate::rsm::facade::gate::StorageReport>,
}

impl NodeState {
    /// The state `m` describes, of a node that says it reads `kinds`.
    pub(crate) fn of(m: &openraft::RaftMetrics<TypeConfig>, kinds: Option<u32>) -> NodeState {
        let mem = m.membership_config.membership();
        NodeState {
            node_id: m.id,
            term: m.current_term,
            last_log_index: m.last_log_index.map(rsm_index),
            voters: mem.voter_ids().collect(),
            initialized: m.last_log_index.is_some()
                || m.current_term > 0
                || mem.nodes().next().is_some(),
            kinds,
            storage: Some(crate::rsm::facade::gate::local_report()),
        }
    }
}

/// One peer's answer to [`peer_with_state`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PeerAnswer {
    /// It holds cluster state: a log, a term or a membership.
    HoldsState,
    /// It answered, and holds none.
    Empty,
    /// No answer: still starting, unreachable, a refused token, a bad reply.
    Silent,
}

/// What a fresh node does with its peers' answers.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Bootstrap {
    /// A peer holds cluster state: this node joins that cluster.
    Join(NodeId),
    /// Every peer answered that it holds none: a new cluster, which every
    /// founder initializes with the same members.
    Initialize,
    /// These peers did not answer: ask again. A silent peer is never taken
    /// for an empty one, since it may be the one holding the data (starting,
    /// or cut off): founding without it would let the empty nodes elect a
    /// leader of an empty log over it.
    Wait(Vec<NodeId>),
}

pub(crate) fn bootstrap_verdict(answers: &[(NodeId, PeerAnswer)]) -> Bootstrap {
    if let Some((id, _)) = answers.iter().find(|(_, a)| *a == PeerAnswer::HoldsState) {
        return Bootstrap::Join(*id);
    }
    let silent: Vec<NodeId> = answers
        .iter()
        .filter(|(_, a)| *a == PeerAnswer::Silent)
        .map(|(id, _)| *id)
        .collect();
    if silent.is_empty() {
        Bootstrap::Initialize
    } else {
        Bootstrap::Wait(silent)
    }
}

/// A fresh node that joins an existing cluster tells every peer it is a member
/// whose data directory is EMPTY (`/raft/v1/state` with `{"fresh": id}`): the
/// leader among them lets this member's log go back to nothing once
/// (openraft's `allow_next_revert`), where it would otherwise stop on seeing
/// a member it had replicated to answer with no log at all. Told a few times
/// over the first seconds, in case the leader is changing; a node that is no
/// member, or a peer that does not lead, ignores it.
async fn tell_peers_this_node_is_empty(c: ClusterConfig) {
    let client = network::http_client();
    let body = format!("{{\"fresh\":{}}}", c.node_id);
    for round in 0..5 {
        if round > 0 {
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
        for (id, node) in &c.members {
            if *id == c.node_id || node.raft.is_empty() {
                continue;
            }
            let _ = network::post(
                &client,
                &shared_port::url(&node.raft, c.group, "/raft/v1/state", c.token.as_deref()).await,
                c.token.as_deref(),
                "application/json",
                axum::body::Body::from(body.clone()),
                Duration::from_millis(400),
            )
            .await;
        }
    }
}

/// A fresh node's question to its peers before it initializes a cluster from
/// `QUEEN_RAFT_PEERS`: does one of them hold cluster state already? Then this
/// node is a replacement joining that cluster, not a founder. `None` only once
/// EVERY peer has answered that it holds none ([`bootstrap_verdict`]): at a
/// new cluster's first start the peers are starting too and answer within
/// seconds, while a peer that stays silent keeps this node waiting (said every
/// 10 s) instead of letting it found a cluster without that peer.
async fn peer_with_state(c: &ClusterConfig) -> Option<NodeId> {
    match founding_peer(c, None).await {
        Found::Peer(id) => Some(id),
        Found::Nobody | Found::Unanswered(_) | Found::NoneYet(_) => None,
    }
}

/// What a fresh node of a cluster learns from its peers before it opens.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Found {
    /// This peer holds cluster state: the node joins.
    Peer(NodeId),
    /// Every peer answered that it holds none: the node founds the cluster
    /// with its peers.
    Nobody,
    /// These peers still did not answer once `join_after` passed: the node
    /// joins without founding. Only the catalog's group does this.
    Unanswered(Vec<NodeId>),
    /// No catalog exists, and these peers are no nodes of sub-clusters yet: the
    /// node joins without founding, and serves meanwhile ([`before_catalog`]).
    NoneYet(Vec<NodeId>),
}

/// `QUEEN_CATALOG_FOUND_WAIT_S` (default 30): how long a fresh member of the
/// catalog's group waits for every peer before it joins without founding.
/// A cluster that becomes one of sub-clusters starts the catalog on sub-cluster
/// 0's nodes one restart at a time: a node waiting for peers that do not run
/// it yet would never finish its boot, and the next restart never comes.
/// Joining is safe whatever the peers hold: a joiner never initializes, it
/// only takes a log from a leader.
pub(crate) fn catalog_found_wait() -> Duration {
    crate::config::env_u64("QUEEN_CATALOG_FOUND_WAIT_S")
        .map_or(Duration::from_secs(30), Duration::from_secs)
}

/// The verdict on peers that have not all answered, after `waited`: wait
/// more, or with `join_after` passed, join without founding.
pub(crate) fn after_silence(
    silent: Vec<NodeId>,
    waited: Duration,
    join_after: Option<Duration>,
) -> Option<Found> {
    match join_after {
        Some(limit) if waited >= limit => Some(Found::Unanswered(silent)),
        _ => None,
    }
}

/// Asks every peer once, up to the first that holds cluster state.
async fn peer_answers(
    c: &ClusterConfig,
    client: &network::HttpClient,
) -> Vec<(NodeId, PeerAnswer)> {
    let mut answers = Vec::new();
    for (id, node) in &c.members {
        if *id == c.node_id || node.raft.is_empty() {
            continue;
        }
        let url = shared_port::url(&node.raft, c.group, "/raft/v1/state", c.token.as_deref()).await;
        let answer = match network::post(
            client,
            &url,
            c.token.as_deref(),
            "application/json",
            axum::body::Body::empty(),
            Duration::from_millis(400),
        )
        .await
        {
            Ok(b) => match serde_json::from_slice::<NodeState>(&b) {
                Ok(st) if st.initialized => PeerAnswer::HoldsState,
                Ok(_) => PeerAnswer::Empty,
                Err(_) => PeerAnswer::Silent,
            },
            Err(_) => PeerAnswer::Silent,
        };
        answers.push((*id, answer));
        if answer == PeerAnswer::HoldsState {
            break;
        }
    }
    answers
}

/// [`peer_with_state`] with the catalog's bounded wait: see [`Found`].
async fn founding_peer(c: &ClusterConfig, join_after: Option<Duration>) -> Found {
    let client = network::http_client();
    let started = Instant::now();
    let mut said = started;
    loop {
        let answers = peer_answers(c, &client).await;
        match bootstrap_verdict(&answers) {
            Bootstrap::Join(id) => return Found::Peer(id),
            Bootstrap::Initialize => return Found::Nobody,
            Bootstrap::Wait(silent) => {
                if let Some(before) = &c.before_catalog {
                    let plain = plain_peers(c, &silent).await;
                    if !plain.is_empty() {
                        before.waits();
                        before.learned();
                        return Found::NoneYet(plain);
                    }
                }
                if let Some(found) = after_silence(silent.clone(), started.elapsed(), join_after) {
                    return found;
                }
                if said.elapsed() >= Duration::from_secs(10) {
                    said = Instant::now();
                    tracing::warn!(
                        target: "rsm",
                        node = c.node_id,
                        silent = ?silent,
                        waited_s = started.elapsed().as_secs(),
                        "raft: this fresh node founds a cluster only once every peer has \
                         answered that it holds none, and these have not answered; a node \
                         that replaces a member sets QUEEN_RAFT_JOIN=1",
                    );
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
}

/// Nobody told this member of the catalog's group whether there is a catalog,
/// and it joined without founding one ([`Found::Unanswered`]). It asks on, until
/// the catalog itself has answered, or one of these has:
///
/// - A peer that is no node of sub-clusters yet: there is no catalog, and the
///   last of them to restart founds it.
/// - Every peer, that it holds none: this node was the last to restart, and
///   founds it now, by the rule it had at its start ([`bootstrap_verdict`]).
///   Until 2026-12-29 it did not: the others left it to this one, so nobody
///   founded the catalog before one more restart, and this node refused every
///   write until then (Jepsen `sw5-log-part`).
async fn ask_on<S: Store + 'static>(
    mut c: ClusterConfig,
    raft: RaftHandle<S>,
    members: BTreeMap<NodeId, Node>,
) {
    let Some(before) = c.before_catalog.take() else {
        return;
    };
    before.waits();
    let before = Arc::downgrade(&before);
    let client = network::http_client();
    while before.upgrade().is_some_and(|b| b.is_waiting()) {
        match bootstrap_verdict(&peer_answers(&c, &client).await) {
            Bootstrap::Join(_) => {}
            Bootstrap::Initialize => match raft.initialize(members.clone()).await {
                Ok(()) => {
                    tracing::info!(
                        target: "rsm",
                        node = c.node_id,
                        "raft: every node of sub-cluster 0 answers and holds no catalog: this \
                         node, the last to restart into it, founds it",
                    );
                    // It lists sub-cluster 0 there, which the others wait to
                    // read: it does not wait for that itself.
                    if let Some(b) = before.upgrade() {
                        b.ended();
                    }
                    return;
                }
                // It heard of the catalog meanwhile.
                Err(RaftError::APIError(InitializeError::NotAllowed(_))) => return,
                Err(e) => {
                    tracing::warn!(
                        target: "rsm",
                        node = c.node_id,
                        error = %e,
                        "raft: the catalog is not founded: this node tries again",
                    );
                }
            },
            Bootstrap::Wait(silent) => {
                let plain = plain_peers(&c, &silent).await;
                if !plain.is_empty() && before.upgrade().is_some_and(|b| b.learned()) {
                    say_none_yet(c.node_id, &plain);
                    return;
                }
            }
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

fn say_none_yet(node: NodeId, plain: &[NodeId]) {
    tracing::info!(
        target: "rsm",
        node,
        not_restarted = ?plain,
        "raft: the cluster has no catalog yet, and these nodes have not restarted into it: this \
         node serves as before, and joins the catalog that the last of them founds",
    );
}

/// Which of `peers` say that they are not nodes of sub-clusters.
async fn plain_peers(c: &ClusterConfig, peers: &[NodeId]) -> Vec<NodeId> {
    let asked = c.members.iter().filter(|(id, _)| peers.contains(id));
    let asked = asked.map(|(id, node)| async move {
        let token = c.token.as_deref();
        let plain = shared_port::says_plain(&node.raft, c.group, token).await;
        plain.then_some(*id)
    });
    let said = futures_util::future::join_all(asked).await;
    said.into_iter().flatten().collect()
}

/// [`peer_with_state`] from a boot path, before any replicator exists: the
/// node of `c`'s cluster that already holds cluster state, if one does. A
/// standby's seed asks it first ([`crate::rsm::link::seed`]): a node whose
/// disk was emptied under a cluster that lives on must join that cluster,
/// never seed itself into a second one. Blocking, on a thread and a runtime
/// of its own (the caller may be on a runtime worker).
pub fn peer_holding_state(c: &ClusterConfig) -> Option<NodeId> {
    std::thread::scope(|s| {
        s.spawn(|| {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .ok()?;
            rt.block_on(peer_with_state(c))
        })
        .join()
        .ok()
        .flatten()
    })
}

fn repl_err<E: std::fmt::Display>(e: E) -> ReplError {
    ReplError::Fatal(e.to_string())
}

#[async_trait]
impl<S: Store + 'static> Replicator for RaftReplicator<S> {
    async fn propose(&self, entry: Bytes, deadline: Instant) -> Result<AppliedAt, ProposeError> {
        let decoded = crate::rsm::entry::decode_entry(&entry)
            .map_err(|e| ProposeError::Refused(format!("proposal does not decode: {e:?}")))?;
        self.propose_entry(entry, Arc::new(decoded), None, deadline)
            .await
    }

    fn wants_bytes(&self) -> bool {
        false
    }

    async fn propose_entry(
        &self,
        _entry: Bytes,
        planned: Arc<crate::rsm::entry::Entry>,
        at: Option<PlannedAt>,
        deadline: Instant,
    ) -> Result<AppliedAt, ProposeError> {
        // Everything up to the channel send runs in the caller's FIRST poll:
        // that is what fixes the index order to the plan order.
        if let Some(why) = self.shared.poisoned() {
            return Err(ProposeError::Fatal(why));
        }
        match *self.role_rx.borrow() {
            Role::Leader { .. } => {}
            Role::Stopped => return Err(ProposeError::Fatal("openraft stopped".into())),
            r => {
                return Err(ProposeError::NotLeader {
                    hint: r.leader_hint(),
                })
            }
        }
        let pre = planned
            .effects
            .iter()
            .enumerate()
            .filter_map(|(i, eff)| match eff {
                crate::rsm::effect::Effect::Append { .. } => {
                    Some(crate::rsm::qlog::codec::Pre::start_append(&planned, i))
                }
                _ => None,
            })
            .collect();
        // The entry right before its place. Of the same term: a leader plans
        // only once the first entry of its own term has applied (I13).
        let after = match at {
            None => None,
            Some(at) => match applied_log_id(at.index.saturating_sub(1), at.term) {
                Some(last) => Some(last),
                // The log's first place: openraft's own membership entry has it.
                None => return Err(ProposeError::Unwritable),
            },
        };
        let (responder, rx) = ProgressResponder::<TypeConfig, _>::complete_only();
        let pipeline = self.shared.pipeline.load(Ordering::Acquire);
        let sent = self
            .submit_tx
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
            .is_some_and(|tx| {
                tx.send(Submit::Entry(Proposal {
                    app: AppEntry::proposed(planned, pre),
                    responder,
                    pipeline,
                    after,
                }))
                .is_ok()
            });
        if !sent {
            return Err(ProposeError::Fatal(
                "the openraft replicator is stopping".into(),
            ));
        }
        self.shared.proposals.fetch_add(1, Ordering::Relaxed);

        match tokio::time::timeout_at(tokio::time::Instant::from_std(deadline), rx).await {
            // I3: still in flight; it may commit. The batcher holds on it.
            Err(_elapsed) => Err(ProposeError::Timeout),
            Ok(Err(_dropped)) => Err(match self.shared.poisoned() {
                Some(why) => ProposeError::Fatal(why),
                None => ProposeError::OutcomeUnknown,
            }),
            Ok(Ok(Ok(resp))) => Ok(AppliedAt {
                index: rsm_index(resp.log_id.index),
                term: term_of(&resp.log_id),
            }),
            // The lease ran out between the submitter's look and openraft's
            // own (a process that stood still for a quarter of it): this node
            // still leads, and no change of role will tell the driver to plan
            // again.
            Ok(Ok(Err(ClientWriteError::ForwardToLeader(f))))
                if f.reason == ForwardReason::LeaseExpired =>
            {
                Err(ProposeError::Unwritable)
            }
            Ok(Ok(Err(ClientWriteError::ForwardToLeader(f)))) => {
                Err(ProposeError::NotLeader { hint: f.leader_id })
            }
            // The log does not end at the entry this one was planned on:
            // nothing was appended, and nothing planned on it will be
            // ([`Submitter`]). The driver plans again from the end it finds.
            Ok(Ok(Err(ClientWriteError::PreconditionFailed(why)))) => {
                crate::rsm::dbgctr::inc(&crate::rsm::dbgctr::C.submit_refused, 1);
                if self.shared.refused_in.swap(pipeline, Ordering::AcqRel) != pipeline {
                    tracing::warn!(
                        target: "rsm",
                        planned_index = at.map(|at| at.index),
                        planned_term = at.map(|at| at.term),
                        why = %why,
                        "raft: an entry was not logged: the log does not end where it was planned",
                    );
                }
                Err(ProposeError::Unwritable)
            }
            // Appended, then discarded on a leader change: it may still commit
            // under the new leader (GH#2095). The request id finds it on retry.
            Ok(Ok(Err(ClientWriteError::LogEntryDiscarded(_)))) => {
                Err(ProposeError::OutcomeUnknown)
            }
            Ok(Ok(Err(e))) => Err(ProposeError::Refused(e.to_string())),
        }
    }

    /// Asked through the submitter's queue ([`Submitter`]).
    fn log_end(&self) -> oneshot::Receiver<AppliedAt> {
        let (answer, end) = oneshot::channel();
        if let Some(tx) = self
            .submit_tx
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
        {
            // The submitter gone, the answer is dropped with the question.
            let _ = tx.send(Submit::End(answer));
        }
        end
    }

    fn role(&self) -> Role {
        *self.role_rx.borrow()
    }

    fn watch_role(&self) -> watch::Receiver<Role> {
        self.role_rx.clone()
    }

    fn applied_notify(&self) -> Option<Arc<ApplyWake>> {
        Some(self.shared.applied_notify.clone())
    }

    /// The commit point exactly as openraft saves it in this node's log
    /// (`LogStore::save_committed`): `(RSM index, term)` of the last committed
    /// entry — the term OF that entry — moving forward only, the moment
    /// openraft commits and before the entry is applied here; `(0, 0)` before
    /// this run's first commit.
    fn committed_watch(&self) -> Option<watch::Receiver<(u64, u64)>> {
        Some(self.log.subscribe_committed())
    }

    async fn read_barrier(&self, deadline: Instant) -> Result<u64, ProposeError> {
        // A read is safe to ask again, so a leader that hands over, or is
        // gone, is looked for again, wherever it is by then.
        let until = deadline.min(Instant::now() + READ_HANDOVER);
        let mut nap = Duration::from_millis(5);
        loop {
            match self.read_barrier_once(deadline).await {
                Err(ProposeError::NotLeader { .. }) if Instant::now() + nap < until => {
                    tokio::time::sleep(nap).await;
                    nap = (nap * 2).min(Duration::from_millis(80));
                }
                answer => return answer,
            }
        }
    }

    fn applied_index(&self) -> u64 {
        self.shared.applied_index.load(Ordering::Acquire)
    }

    /// `RaftNotify::applied` records the term (`note_term`) before it pulses
    /// `applied_notify`, so the term of every index a wake reports is known.
    fn applied_term_at(&self, index: u64) -> Option<u64> {
        if index > self.shared.applied_index.load(Ordering::Acquire) {
            return None;
        }
        self.shared.term_at(index)
    }

    /// Every proposal still waiting for the submitter belongs to the pipeline
    /// that ends here: it is dropped there, never handed to openraft
    /// ([`Submitter::hold`]).
    fn drop_unlogged(&self) {
        self.shared.pipeline.fetch_add(1, Ordering::AcqRel);
    }

    async fn transfer_leadership(
        &self,
        to: Option<NodeId>,
        _deadline: Instant,
    ) -> Result<(), ReplError> {
        let Some(to) = to.filter(|n| *n != self.shared.node_id) else {
            return Ok(());
        };
        let raft = self
            .raft
            .as_ref()
            .ok_or_else(|| repl_err("openraft stopped"))?;
        raft.trigger().transfer_leader(to).await.map_err(repl_err)
    }

    async fn membership(&self) -> Membership {
        match self.metrics_now() {
            Some(m) => {
                let mc = m.membership_config.membership();
                Membership {
                    voters: mc.voter_ids().collect(),
                    learners: mc.non_write_voter_ids().collect(),
                }
            }
            None => Membership::single(self.shared.node_id),
        }
    }

    /// Checked and made on the leader ([`admin`]); a follower forwards it
    /// there. See [`RaftReplicator::admin_change`].
    async fn change_membership(
        &self,
        change: MembershipChange,
        deadline: Instant,
    ) -> Result<(), ReplError> {
        self.admin_change(change, deadline).await.map(|_| ())
    }

    fn metrics(&self) -> ReplMetrics {
        let applied = self.shared.applied_index.load(Ordering::Acquire);
        let (files, bytes) = self.qlog_reader.totals();
        let role = *self.role_rx.borrow();
        let m = self.metrics_now();
        // From the log itself: openraft publishes its metrics after it has
        // appended, and the driver plans from this index.
        let last_log = self.log.last_log_id().map_or(0, |l| rsm_index(l.index));
        ReplMetrics {
            term: m.as_ref().map(|m| m.current_term).unwrap_or(0),
            leader: m.as_ref().and_then(|m| m.current_leader),
            is_leader: role.is_leader(),
            last_log_index: last_log,
            committed_index: m
                .as_ref()
                .and_then(|m| m.local_committed.as_ref())
                .map(|c| rsm_index(c.index))
                .unwrap_or(0),
            applied_index: applied,
            durable_index: self.shared.durable_index.load(Ordering::Acquire),
            inflight: last_log.saturating_sub(applied),
            proposals: self.shared.proposals.load(Ordering::Relaxed),
            log_files: files,
            log_bytes: bytes,
        }
    }

    /// What every member said it reads, as this leader heard it, while
    /// every member answers within the membership checks' liveness window
    /// ([`members::MembersState::kinds_floor`]).
    fn kinds_floor(&self) -> Option<u32> {
        let m = self.metrics_now()?;
        self.shared
            .members
            .kinds_floor(&m, self.shared.admin.live_within)
    }
}

#[cfg(test)]
mod read_point_tests {
    use super::*;

    fn inputs(noop: LogId, committed: Option<LogId>) -> ReadIndexAnswer {
        let read = openraft::raft::linearizable_read::Linearizer::<TypeConfig>::new(
            3, noop, committed, committed,
        );
        ReadIndexAnswer::of(&read)
    }

    /// What nodes before and after GH#172 read in each other's answers.
    #[test]
    fn the_leaders_answer_is_read_by_older_and_newer_followers() {
        use super::types::log_id;
        let told = inputs(log_id(5, 11), Some(log_id(5, 14)));
        let sent = serde_json::to_string(&told).unwrap();
        assert_eq!(
            sent,
            "{\"index\":15,\"leader\":{\"node_id\":3,\
             \"noop_log_id\":{\"leader_id\":5,\"index\":11},\
             \"committed\":{\"leader_id\":5,\"index\":14},\
             \"applied\":{\"leader_id\":5,\"index\":14}}}"
        );

        #[derive(serde::Deserialize)]
        struct Before {
            index: u64,
        }
        assert_eq!(serde_json::from_str::<Before>(&sent).unwrap().index, 15);

        let read = |s: &str| serde_json::from_str::<ReadIndexAnswer>(s).unwrap().point();
        let (index, term) = (15, Some(5));
        assert_eq!(read(&sent), ReadPoint { index, term });
        assert_eq!(read("{\"index\":15}"), ReadPoint { index, term: None });
    }

    /// A leader that has committed nothing of its own term yet names its own
    /// first entry, whatever it knows committed before that one.
    #[test]
    fn a_new_leader_names_its_first_entry() {
        use super::types::log_id;
        for committed in [None, Some(log_id(4, 9))] {
            let at = inputs(log_id(5, 11), committed).point();
            assert_eq!((at.index, at.term), (12, Some(5)));
        }
    }

    #[test]
    fn a_read_point_is_covered_by_its_entry_and_by_any_later_term() {
        let at = ReadPoint {
            index: 12,
            term: Some(5),
        };
        for (index, term, covered) in [
            (11, 5, false),
            (12, 5, true),
            (13, 5, true),
            // A later leader's entries, in a shorter log.
            (9, 6, true),
            // Entries of an earlier term that no leader has committed for good
            // before its own first one.
            (12, 4, false),
            (40, 4, false),
        ] {
            assert_eq!(at.covered_by(index, term), covered, "({term}, {index})");
        }
        let by_index = ReadPoint {
            index: 12,
            term: None,
        };
        assert!(by_index.covered_by(12, 1) && !by_index.covered_by(11, 9));
    }
}

#[cfg(test)]
mod bootstrap_tests {
    use super::{bootstrap_verdict, Bootstrap, PeerAnswer::*};

    #[test]
    fn a_fresh_node_founds_a_cluster_only_once_every_peer_answered_empty() {
        assert_eq!(
            bootstrap_verdict(&[(2, Empty), (3, Empty)]),
            Bootstrap::Initialize
        );
        // A silent peer may be the one holding the data: starting, cut off, or
        // refusing a wrong token. Two empty nodes must not found without it.
        assert_eq!(
            bootstrap_verdict(&[(2, Empty), (3, Silent)]),
            Bootstrap::Wait(vec![3])
        );
        assert_eq!(
            bootstrap_verdict(&[(2, Silent), (3, Silent)]),
            Bootstrap::Wait(vec![2, 3])
        );
        assert_eq!(
            bootstrap_verdict(&[(2, Silent), (3, HoldsState)]),
            Bootstrap::Join(3)
        );
    }

    /// The catalog's group, and only it, stops waiting for silent peers: it
    /// joins without founding once its wait passed, so a node of sub-cluster
    /// 0 restarted into the catalog finishes its boot while the others do
    /// not run it yet. Every other group waits as long as a peer is silent.
    #[test]
    fn only_the_catalog_joins_without_founding_after_its_wait() {
        use super::{after_silence, Found};
        use std::time::Duration;
        let wait = Some(Duration::from_secs(30));
        assert_eq!(
            after_silence(vec![1, 2], Duration::from_secs(29), wait),
            None
        );
        assert_eq!(
            after_silence(vec![1, 2], Duration::from_secs(30), wait),
            Some(Found::Unanswered(vec![1, 2]))
        );
        assert_eq!(
            after_silence(vec![1, 2], Duration::from_secs(3600), None),
            None
        );
    }
}

#[cfg(test)]
mod stopped_at_open_tests {
    use super::{stopped_at_open, StoppedAtOpen};

    /// Jepsen p11-w1-member-snap, campaign 3 (2026-11-15): a leader sent n2 a
    /// snapshot 0.5 s into its boot; the open failed on the restart the
    /// snapshot asked for and the binary exited 1 with a FATAL. The binary
    /// takes the exit a running node takes for it (75) instead.
    #[test]
    fn a_snapshot_received_while_the_node_opens_restarts_it() {
        let why = "installing the snapshot at 9.9295: the node restarts to load it";
        assert_eq!(
            stopped_at_open(None, Some(why.into()), true),
            StoppedAtOpen::Restart(why.into())
        );
        // Without the exit (the tests reopen the node), the open says why.
        assert_eq!(
            stopped_at_open(None, Some(why.into()), false),
            StoppedAtOpen::Fail(why.into())
        );
    }

    #[test]
    fn a_poisoned_log_still_fails_the_open() {
        assert_eq!(
            stopped_at_open(
                Some("raft log write failed".into()),
                Some("snapshot".into()),
                true
            ),
            StoppedAtOpen::Fail("raft log write failed".into())
        );
        assert_eq!(
            stopped_at_open(None, None, true),
            StoppedAtOpen::Fail("openraft stopped during recovery".into())
        );
    }
}
