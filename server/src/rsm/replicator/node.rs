//! The replicator a node runs, chosen at boot by `QUEEN_RAFT_REPLICATOR`:
//!
//! - `local` (the default): [`LocalReplicator`], a single node with no
//!   consensus protocol;
//! - `openraft` (or `raft`): [`RaftReplicator`], openraft's protocol over the
//!   same queue logs and the same apply thread.
//!
//! Both implement [`Replicator`]; the batcher and the facade cannot tell them
//! apart. A data directory belongs to the replicator that created it: each one
//! refuses a directory the other wrote.

use std::io;
use std::sync::Arc;
use std::time::Instant;

use async_trait::async_trait;
use bytes::Bytes;
use tokio::sync::{watch, Notify as ApplyWake};

use super::local::{LocalReplicator, OpenConfig, Waker};
use super::raft::{ClusterConfig, RaftReplicator};
use super::{
    AppliedAt, Membership, MembershipChange, NodeId, PlannedAt, ProposeError, ReplError,
    ReplMetrics, Replicator, Role,
};
use crate::rsm::apply::{self, ApplyStats};
use crate::rsm::qlog::set::QLogReader;
use crate::rsm::store::Store;

/// Which replicator a node runs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReplicatorKind {
    Local,
    Raft,
}

impl ReplicatorKind {
    /// `QUEEN_RAFT_REPLICATOR`: `local` (default) or `openraft` / `raft`.
    pub fn from_env() -> Result<ReplicatorKind, String> {
        match std::env::var("QUEEN_RAFT_REPLICATOR") {
            Err(_) => Ok(ReplicatorKind::Local),
            Ok(v) => match v.trim().to_ascii_lowercase().as_str() {
                "" | "local" => Ok(ReplicatorKind::Local),
                "openraft" | "raft" => Ok(ReplicatorKind::Raft),
                other => Err(format!(
                    "QUEEN_RAFT_REPLICATOR={other}: expected `local` or `openraft`"
                )),
            },
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            ReplicatorKind::Local => "local",
            ReplicatorKind::Raft => "openraft",
        }
    }
}

/// The node's replicator. One per node, so the variants' size difference costs
/// nothing worth an indirection on every call.
#[allow(clippy::large_enum_variant)]
pub enum NodeReplicator<S: Store + 'static> {
    Local(LocalReplicator<S>),
    Raft(RaftReplicator<S>),
}

impl<S: Store + 'static> NodeReplicator<S> {
    /// Open the chosen replicator over `store`. A boot call (blocking I/O).
    pub fn open(
        kind: ReplicatorKind,
        store: Arc<S>,
        cfg: OpenConfig,
        waker: Arc<dyn Waker>,
        clock: Arc<dyn apply::Clock>,
    ) -> io::Result<NodeReplicator<S>> {
        NodeReplicator::open_with(kind, store, cfg, None, waker, clock, false)
    }

    /// [`NodeReplicator::open`] for a node of `cluster` (openraft only).
    /// `exit_on_restart`: see [`RaftReplicator::open_with`].
    pub fn open_with(
        kind: ReplicatorKind,
        store: Arc<S>,
        cfg: OpenConfig,
        cluster: Option<ClusterConfig>,
        waker: Arc<dyn Waker>,
        clock: Arc<dyn apply::Clock>,
        exit_on_restart: bool,
    ) -> io::Result<NodeReplicator<S>> {
        NodeReplicator::open_with_opts(
            kind,
            store,
            cfg,
            cluster,
            waker,
            clock,
            exit_on_restart,
            None,
            None,
        )
    }

    /// [`NodeReplicator::open_with`], with the openraft replicator's options
    /// given (`Some`, a test's cluster node) instead of read from the
    /// environment (`None`), and what a membership change pauses the batcher
    /// with ([`RaftReplicator::open_with`]).
    #[allow(clippy::too_many_arguments)]
    pub fn open_with_opts(
        kind: ReplicatorKind,
        store: Arc<S>,
        cfg: OpenConfig,
        cluster: Option<ClusterConfig>,
        waker: Arc<dyn Waker>,
        clock: Arc<dyn apply::Clock>,
        exit_on_restart: bool,
        opts: Option<super::raft::RaftOpts>,
        quiesce: Option<super::raft::QuiesceHook>,
    ) -> io::Result<NodeReplicator<S>> {
        let data_dir = &cfg.data_dir;
        match kind {
            ReplicatorKind::Local => {
                if cluster.is_some() {
                    return Err(io::Error::other(
                        "QUEEN_RAFT_PEERS needs QUEEN_RAFT_REPLICATOR=openraft",
                    ));
                }
                if data_dir.join("raft").join("state.json").exists() {
                    return Err(io::Error::other(format!(
                        "{} was written by the openraft replicator: run it with \
                         QUEEN_RAFT_REPLICATOR=openraft",
                        data_dir.display()
                    )));
                }
                LocalReplicator::open(store, cfg, waker, clock).map(NodeReplicator::Local)
            }
            ReplicatorKind::Raft => {
                let opts = match opts {
                    Some(o) => o,
                    None => super::raft::RaftOpts::from_env(exit_on_restart)?,
                };
                RaftReplicator::open_with(store, cfg, cluster, waker, clock, opts, quiesce)
                    .map(NodeReplicator::Raft)
            }
        }
    }

    /// The membership for an operator (`GET /api/v1/system/raft/membership`,
    /// [`RaftReplicator::membership_status`]); `None` for the local replicator,
    /// which has none.
    pub async fn membership_status(
        &self,
        deadline: Instant,
    ) -> Option<super::raft::MembershipStatus> {
        match self {
            NodeReplicator::Local(_) => None,
            NodeReplicator::Raft(r) => Some(r.membership_status(deadline).await),
        }
    }

    /// What `/health` shows about apply ([`RaftReplicator::apply_status`]);
    /// `None` for the local replicator.
    pub fn apply_status(&self) -> Option<serde_json::Value> {
        match self {
            NodeReplicator::Local(_) => None,
            NodeReplicator::Raft(r) => Some(r.apply_status()),
        }
    }

    /// The highest effect catalogue version this node reads (D20): what it
    /// tells the leader on every append ([`super::raft::RaftOpts::kinds`]);
    /// a local replicator reads what its build reads.
    pub fn kinds(&self) -> u32 {
        match self {
            NodeReplicator::Local(_) => crate::rsm::effect::SUPPORTED_KINDS_VERSION,
            NodeReplicator::Raft(r) => r.kinds(),
        }
    }

    pub fn kind(&self) -> ReplicatorKind {
        match self {
            NodeReplicator::Local(_) => ReplicatorKind::Local,
            NodeReplicator::Raft(_) => ReplicatorKind::Raft,
        }
    }

    /// This node's id (`QUEEN_RAFT_NODE_ID`): a field read, cheap enough for
    /// every request (the group router's answer headers).
    pub fn node_id(&self) -> NodeId {
        match self {
            NodeReplicator::Local(r) => r.node_id(),
            NodeReplicator::Raft(r) => r.node_id(),
        }
    }

    /// This node's log as a standby cluster reads it
    /// ([`super::raft::link::LinkSource`]); `None` for the local replicator,
    /// which no standby can reach.
    pub fn link_source(&self) -> Option<super::raft::link::LinkSource> {
        match self {
            NodeReplicator::Local(_) => None,
            NodeReplicator::Raft(r) => Some(r.link_source()),
        }
    }

    /// Who is in the cluster and when the raft leader last heard from each
    /// member (`GET /api/v1/raft/liveness`). A single node is a cluster of
    /// one, heard from now.
    pub fn members(&self) -> super::ClusterMembers {
        match self {
            NodeReplicator::Local(r) => {
                super::ClusterMembers::single(r.node_id(), Replicator::metrics(r).term)
            }
            NodeReplicator::Raft(r) => r.members(),
        }
    }

    /// On the way out: a leader hands its leadership to a caught-up peer
    /// ([`RaftReplicator::hand_off_leadership`]). A local replicator has no
    /// peer.
    pub async fn hand_off_leadership(&self, wait: std::time::Duration) -> Option<NodeId> {
        match self {
            NodeReplicator::Local(_) => None,
            NodeReplicator::Raft(r) => r.hand_off_leadership(wait).await,
        }
    }

    /// How long ago a quorum last acknowledged this node as leader: the
    /// consumption engine's leader lease ([`crate::rsm::consume`]). `None`
    /// while this node does not lead (or no quorum acknowledged it yet this
    /// term). A local replicator is a single node, its own quorum: zero while
    /// it leads.
    pub fn quorum_ack_age(&self) -> Option<std::time::Duration> {
        match self {
            NodeReplicator::Local(r) => Replicator::role(r)
                .is_leader()
                .then_some(std::time::Duration::ZERO),
            NodeReplicator::Raft(r) => r.quorum_ack_age(),
        }
    }

    /// Whether this node leads under openraft's leader lease
    /// ([`RaftReplicator::leader_lease_holds`]). A local replicator is a single
    /// node, its own quorum: while it leads.
    pub fn leader_lease_holds(&self) -> bool {
        match self {
            NodeReplicator::Local(r) => Replicator::role(r).is_leader(),
            NodeReplicator::Raft(r) => r.leader_lease_holds(),
        }
    }

    /// Where a follower forwards client requests: the leader's HTTP address,
    /// when another node leads. `None` on the leader, on a single node, and
    /// while no leader is known.
    pub fn leader_http(&self) -> Option<String> {
        match self {
            NodeReplicator::Local(_) => None,
            NodeReplicator::Raft(r) => r.leader_http(),
        }
    }

    /// The Raft RPC address of the leader and the cluster's token, when
    /// another node leads ([`Self::leader_http`]).
    pub fn leader_rpc(&self) -> Option<(String, Option<String>)> {
        match self {
            NodeReplicator::Local(_) => None,
            NodeReplicator::Raft(r) => r.leader_rpc(),
        }
    }

    /// Whether client commands received here go to the leader as prepared
    /// commands (a follower of a multi-node cluster with
    /// `QUEEN_RAFT_CLIENT_OFFLOAD` on, the default).
    pub fn offloads_clients(&self) -> bool {
        match self {
            NodeReplicator::Local(_) => false,
            NodeReplicator::Raft(r) => r.is_cluster() && super::raft::client_offload_from_env(),
        }
    }

    /// Install the handler that plans a follower's prepared command here.
    pub fn set_remote_handler(&self, h: super::raft::RemoteHandler) {
        if let NodeReplicator::Raft(r) = self {
            r.set_remote_handler(h);
        }
    }

    /// Install the handler that answers a peer's gather of this node's own
    /// dashboard data.
    pub fn set_local_handler(&self, h: super::raft::RemoteHandler) {
        if let NodeReplicator::Raft(r) = self {
            r.set_local_handler(h);
        }
    }

    /// [`super::raft::RaftReplicator::set_call_handler`]; nothing on the
    /// local replicator, which has no RPC server.
    pub fn set_call_handler(&self, h: super::raft::RemoteHandler) {
        if let NodeReplicator::Raft(r) = self {
            r.set_call_handler(h);
        }
    }

    /// The membership as this node sees it; `None` for the local (single
    /// node, no consensus) replicator.
    pub fn cluster_view(&self) -> Option<super::raft::ClusterView> {
        match self {
            NodeReplicator::Local(_) => None,
            NodeReplicator::Raft(r) => Some(r.cluster_view()),
        }
    }

    /// POST a dashboard gather to a peer's Raft RPC `path`.
    pub async fn call_peer(
        &self,
        raft_addr: &str,
        path: &str,
        body: bytes::Bytes,
        ttl: std::time::Duration,
    ) -> Result<bytes::Bytes, String> {
        match self {
            NodeReplicator::Local(_) => Err("not a cluster node".to_string()),
            NodeReplicator::Raft(r) => r.call_peer(raft_addr, path, body, ttl).await,
        }
    }

    /// [`NodeReplicator::call_peer`] for a caller with room for `max` bytes: a
    /// longer answer is not read.
    pub async fn call_peer_max(
        &self,
        raft_addr: &str,
        path: &str,
        body: bytes::Bytes,
        ttl: std::time::Duration,
        max: u64,
    ) -> Result<super::raft::AnswerInRoom, String> {
        match self {
            NodeReplicator::Local(_) => Err("not a cluster node".to_string()),
            NodeReplicator::Raft(r) => r.call_peer_max(raft_addr, path, body, ttl, max).await,
        }
    }

    /// Send a prepared command to the leader.
    pub async fn forward_command(
        &self,
        body: bytes::Bytes,
        ttl: std::time::Duration,
        drain: bool,
    ) -> Result<bytes::Bytes, super::raft::RemoteError> {
        match self {
            NodeReplicator::Local(_) => Err(super::raft::RemoteError::NoLeader),
            NodeReplicator::Raft(r) => r.forward_command(body, ttl, drain).await,
        }
    }

    /// What this node knows committed, against what it has applied. `None` on
    /// a single node, which answers a write only after its own apply.
    pub fn progress(&self) -> Option<super::raft::Progress> {
        match self {
            NodeReplicator::Local(_) => None,
            NodeReplicator::Raft(r) => Some(r.progress()),
        }
    }

    /// Wait until this node has applied `index`; `false` at the deadline.
    pub async fn wait_applied(&self, index: u64, deadline: std::time::Instant) -> bool {
        match self {
            NodeReplicator::Local(r) => {
                // A single node answers only after its own apply.
                let _ = deadline;
                r.applied_index() >= index
            }
            NodeReplicator::Raft(r) => r.wait_applied(index, deadline).await,
        }
    }

    /// Reads the node's live queue logs: pop payloads and the planner's dedup.
    pub fn qlog_reader(&self) -> QLogReader {
        match self {
            NodeReplicator::Local(r) => r.qlog_reader(),
            NodeReplicator::Raft(r) => r.qlog_reader(),
        }
    }

    /// Stop consensus, drain the log writer, and join the apply thread so the
    /// final checkpoint lands durably on disk. Idempotent and safe via `&self`.
    pub fn stop_and_flush(&self) -> io::Result<ApplyStats> {
        match self {
            NodeReplicator::Local(r) => r.stop_and_flush(),
            NodeReplicator::Raft(r) => r.stop_and_flush(),
        }
    }

    /// Stop the node; returns the apply thread's stats and the store handle.
    pub fn shutdown(self) -> io::Result<(ApplyStats, Arc<S>)> {
        match self {
            NodeReplicator::Local(r) => r.shutdown(),
            NodeReplicator::Raft(r) => r.shutdown(),
        }
    }
}

#[async_trait]
impl<S: Store + 'static> Replicator for NodeReplicator<S> {
    async fn propose(&self, entry: Bytes, deadline: Instant) -> Result<AppliedAt, ProposeError> {
        match self {
            NodeReplicator::Local(r) => r.propose(entry, deadline).await,
            NodeReplicator::Raft(r) => r.propose(entry, deadline).await,
        }
    }

    fn wants_bytes(&self) -> bool {
        match self {
            NodeReplicator::Local(r) => r.wants_bytes(),
            NodeReplicator::Raft(r) => r.wants_bytes(),
        }
    }

    async fn propose_entry(
        &self,
        entry: Bytes,
        planned: Arc<crate::rsm::entry::Entry>,
        at: Option<PlannedAt>,
        deadline: Instant,
    ) -> Result<AppliedAt, ProposeError> {
        // Both backends submit in their first poll; this `match` adds no
        // suspension point before it.
        match self {
            NodeReplicator::Local(r) => r.propose_entry(entry, planned, at, deadline).await,
            NodeReplicator::Raft(r) => r.propose_entry(entry, planned, at, deadline).await,
        }
    }

    fn log_end(&self) -> tokio::sync::oneshot::Receiver<AppliedAt> {
        match self {
            NodeReplicator::Local(r) => r.log_end(),
            NodeReplicator::Raft(r) => r.log_end(),
        }
    }

    fn role(&self) -> Role {
        match self {
            NodeReplicator::Local(r) => r.role(),
            NodeReplicator::Raft(r) => r.role(),
        }
    }

    fn watch_role(&self) -> watch::Receiver<Role> {
        match self {
            NodeReplicator::Local(r) => r.watch_role(),
            NodeReplicator::Raft(r) => r.watch_role(),
        }
    }

    fn applied_notify(&self) -> Option<Arc<ApplyWake>> {
        match self {
            NodeReplicator::Local(r) => r.applied_notify(),
            NodeReplicator::Raft(r) => r.applied_notify(),
        }
    }

    fn committed_watch(&self) -> Option<tokio::sync::watch::Receiver<(u64, u64)>> {
        match self {
            NodeReplicator::Local(r) => r.committed_watch(),
            NodeReplicator::Raft(r) => r.committed_watch(),
        }
    }

    async fn read_barrier(&self, deadline: Instant) -> Result<u64, ProposeError> {
        match self {
            NodeReplicator::Local(r) => r.read_barrier(deadline).await,
            NodeReplicator::Raft(r) => r.read_barrier(deadline).await,
        }
    }

    fn applied_index(&self) -> u64 {
        match self {
            NodeReplicator::Local(r) => r.applied_index(),
            NodeReplicator::Raft(r) => r.applied_index(),
        }
    }

    fn applied_term_at(&self, index: u64) -> Option<u64> {
        match self {
            NodeReplicator::Local(r) => r.applied_term_at(index),
            NodeReplicator::Raft(r) => r.applied_term_at(index),
        }
    }

    fn drop_unlogged(&self) {
        match self {
            NodeReplicator::Local(r) => r.drop_unlogged(),
            NodeReplicator::Raft(r) => r.drop_unlogged(),
        }
    }

    async fn transfer_leadership(
        &self,
        to: Option<NodeId>,
        deadline: Instant,
    ) -> Result<(), ReplError> {
        match self {
            NodeReplicator::Local(r) => r.transfer_leadership(to, deadline).await,
            NodeReplicator::Raft(r) => r.transfer_leadership(to, deadline).await,
        }
    }

    async fn membership(&self) -> Membership {
        match self {
            NodeReplicator::Local(r) => r.membership().await,
            NodeReplicator::Raft(r) => r.membership().await,
        }
    }

    async fn change_membership(
        &self,
        change: MembershipChange,
        deadline: Instant,
    ) -> Result<(), ReplError> {
        match self {
            NodeReplicator::Local(r) => r.change_membership(change, deadline).await,
            NodeReplicator::Raft(r) => r.change_membership(change, deadline).await,
        }
    }

    fn metrics(&self) -> ReplMetrics {
        match self {
            NodeReplicator::Local(r) => r.metrics(),
            NodeReplicator::Raft(r) => r.metrics(),
        }
    }

    fn kinds_floor(&self) -> Option<u32> {
        match self {
            NodeReplicator::Local(r) => r.kinds_floor(),
            NodeReplicator::Raft(r) => r.kinds_floor(),
        }
    }
}
