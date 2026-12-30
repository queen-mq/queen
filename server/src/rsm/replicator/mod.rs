//! The consensus seam (PLAN_RAFT.md §12.1): the [`Replicator`] trait the rest
//! of the RSM talks to, the [`StateMachine`] trait the apply side presents, and
//! the errors between them. Two backends implement it: [`local::LocalReplicator`]
//! (a single node, no consensus protocol) and [`raft::RaftReplicator`]
//! (openraft's protocol over the same queue logs and apply thread);
//! [`node::NodeReplicator`] picks one at boot (`QUEEN_RAFT_REPLICATOR`). The
//! rest of the node — the batcher (§7.1), the forwarder (§9.2), the reads
//! (§9.4) — cannot tell one from the other.
//!
//! # What phase 1 wires, and one honest deviation
//!
//! The traits below are §12.1 verbatim. [`LocalReplicator`] implements
//! [`Replicator`]; it does NOT drive the apply side through the [`StateMachine`]
//! trait. WP-1.4's apply thread (`rsm::apply`) is already a `std` thread that
//! consumes committed entries from a channel and reports back through
//! `apply::Notify` (applied / wake / durable), and that channel-and-notify seam
//! is what resolves a `propose` after LOCAL apply (I4) and what tells the queue
//! logs when they may drop files behind a durable point (§11.4). [`StateMachine`] is
//! carried here as the documented seam the openraft adapter (WP-3.3) will
//! implement — its `SnapshotHandle` / `StagedSnapshot` are WP-4.6's — so the
//! shape is fixed now and phase 3 does not reshape the trait the batcher was
//! written against. See the WP-1.6a row of RAFT_STATUS.md.
//!
//! # The propose contract (§7.1, I3, I4)
//!
//! [`Replicator::propose`] resolves only after the entry is committed AND
//! applied on this node. Its errors ([`ProposeError`]) carry the §7.1
//! meanings the planner acts on:
//!
//! - [`ProposeError::NotLeader`] — refused before the log append; the overlay
//!   is dropped and the waiters retry against the hinted leader.
//! - [`ProposeError::OutcomeUnknown`] — leadership was lost AFTER the append;
//!   the entry may still commit under the new leader, so the retry (same
//!   request id) finds it or plans anew (§5.4, I6). The planner stops.
//! - [`ProposeError::Timeout`] — still leader, no answer inside the deadline
//!   (D13's `propose` deadline). The waiters get `Retry` but the entry STAYS
//!   IN FLIGHT (I3): it may still commit, so the planner does not plan the
//!   next cycle until the entry applies or the role changes. `LocalReplicator`
//!   keeps that promise by leaving the entry in its log and its pipeline; only
//!   a stalled disk produces a `Timeout` on a single node.
//! - [`ProposeError::Unwritable`] — still leader, and the log would not take
//!   the entry: nothing was appended, and no change of role follows. The
//!   overlay is dropped as on `NotLeader` (every later entry was planned on
//!   this one), and the planner plans again in the same term, from the log's
//!   end as the replicator gives it ([`Replicator::log_end`]), once everything
//!   logged has applied: a refused entry is never sent again at a guessed
//!   index.
//! - [`ProposeError::Refused`] / [`ProposeError::Fatal`] — a malformed
//!   proposal, or a log/apply failure that stops this node (§12.1 `Fatal`).

use std::io::{self, Read, Seek};
use std::path::{Path, PathBuf};
use std::time::Instant;

use async_trait::async_trait;
use bytes::Bytes;

pub mod fake;
pub mod local;
pub mod node;

/// The openraft replicator: openraft's protocol over the queue logs and the
/// apply thread, behind the same [`Replicator`] trait (see its module header).
pub mod raft;

// Callers reach the concrete types by their module path, the way the rest of
// `rsm` does (`rsm::apply::Applier`, `rsm::store::HeedStore`): `local` and
// `fake` are public, so `rsm::replicator::local::LocalReplicator` and
// `fake::FakeReplicator` are the addresses WP-1.6b's batcher and WP-1.7's seam
// use. No blanket re-export here.

/// A Raft node id (§12.3 TypeConfig: `NodeId = u64`).
pub type NodeId = u64;

/// D20 at boot: a store whose cluster version (§12.8) is above what this node
/// reads (`reads`) belongs to a cluster that already writes formats this build
/// cannot decode — a downgrade. Refused at open, saying what to run, instead
/// of at the first entry it cannot read (I16).
pub(crate) fn check_cluster_version(node: NodeId, cluster: u32, reads: u32) -> io::Result<()> {
    if cluster <= reads {
        return Ok(());
    }
    tracing::error!(
        target: "rsm",
        node,
        cluster_version = cluster,
        reads,
        "rsm: this build cannot read the log of the cluster this store belongs to: refusing to start",
    );
    Err(io::Error::other(format!(
        "this build reads effect catalogue version {reads}, and the cluster this store belongs \
         to writes version {cluster} (§12.8): run a release that reads it (the one the other \
         nodes run), never an older one"
    )))
}

/// The storage the queue logs replaced: messages in `seg/b*/f*.seg` and a log
/// in `log/r*.qlog`. Up to 2.12 a node wrote them with `QUEEN_RAFT_QLOG=0`;
/// this build reads neither. A directory that still holds messages there, or
/// entries its store does not durably hold (`store_durable`), is refused, never
/// served without them. The empty files every older node left behind are not.
pub(crate) fn refuse_old_storage(data_dir: &Path, store_durable: u64) -> io::Result<()> {
    let mut held = None;
    for bucket in dir_entries(&data_dir.join("seg"))? {
        for f in dir_entries(&bucket)? {
            if f.extension().is_some_and(|x| x == "seg") && std::fs::metadata(&f)?.len() > 0 {
                held = Some(f);
            }
        }
    }
    for f in dir_entries(&data_dir.join("log"))? {
        if f.extension().is_some_and(|x| x == "qlog") && last_old_index(&f)? > store_durable {
            held = Some(f);
        }
    }
    let Some(f) = held else {
        return Ok(());
    };
    let why = format!(
        "{} holds data written with QUEEN_RAFT_QLOG=0, a storage this version no longer reads: \
         start this directory with version 2.12 and QUEEN_RAFT_QLOG=0, move its queues to \
         another broker, then start this version on an empty directory",
        f.display()
    );
    tracing::error!(target: "rsm", why, "rsm: refusing to start");
    Err(io::Error::other(why))
}

/// What a directory holds; nothing when it is not there (or is a file).
fn dir_entries(dir: &Path) -> io::Result<Vec<PathBuf>> {
    match std::fs::read_dir(dir) {
        Ok(rd) => rd.map(|e| e.map(|e| e.path())).collect(),
        Err(e)
            if matches!(
                e.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
            ) =>
        {
            Ok(Vec::new())
        }
        Err(e) => Err(e),
    }
}

/// The last index of an old log file: a 32-byte header, then frames of
/// `len:u32 | xxh3:u64 | index:u64 | term:u64 | bytes[len]`. `0` when it holds
/// no whole frame.
fn last_old_index(path: &Path) -> io::Result<u64> {
    let size = std::fs::metadata(path)?.len();
    let mut f = io::BufReader::new(std::fs::File::open(path)?);
    let (mut at, mut last) = (32u64, 0u64);
    f.seek(io::SeekFrom::Start(at))?;
    while at + 28 <= size {
        let mut head = [0u8; 28];
        f.read_exact(&mut head)?;
        let len = u32::from_le_bytes(head[..4].try_into().expect("4 bytes"));
        at += 28 + u64::from(len);
        if at > size {
            break;
        }
        last = u64::from_le_bytes(head[12..20].try_into().expect("8 bytes"));
        f.seek_relative(i64::from(len))?;
    }
    Ok(last)
}

/// The role this node plays. A single-node [`LocalReplicator`] is always
/// [`Role::Leader`] with term 1 until it stops.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    Leader { term: u64 },
    Follower { leader: Option<NodeId> },
    Learner,
    Candidate,
    Stopped,
}

impl Role {
    pub fn is_leader(&self) -> bool {
        matches!(self, Role::Leader { .. })
    }

    pub fn leader_hint(&self) -> Option<NodeId> {
        match self {
            Role::Leader { .. } => None,
            Role::Follower { leader } => *leader,
            _ => None,
        }
    }
}

/// Where a committed-and-applied entry landed. The forward server returns each
/// command's outcome with this commit index (§7.1 step 4).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AppliedAt {
    pub index: u64,
    pub term: u64,
}

/// Where the driver planned an entry to land: at `index`, right after the last
/// entry its plan counts on, in the log of the term it leads in. A backend
/// that can (openraft) appends the entry there or nowhere
/// ([`Replicator::propose_entry`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PlannedAt {
    pub index: u64,
    pub term: u64,
}

/// Why a [`Replicator::propose`] did not return a committed-and-applied entry
/// (§12.1 verbatim; the §7.1 meanings are in the module header).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ProposeError {
    NotLeader {
        hint: Option<NodeId>,
    },
    OutcomeUnknown,
    Timeout,
    /// This node leads and its log took no entry: the log does not end at the
    /// entry this one was planned on ([`PlannedAt`]), or this leader's quorum
    /// lease ran out (openraft takes no write once no RPC it sent in the last
    /// `election_timeout_max` was acknowledged by a quorum). The node goes on
    /// leading in the same term, and its role watch never moves.
    Unwritable,
    Refused(String),
    Fatal(String),
}

impl std::fmt::Display for ProposeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ProposeError::NotLeader { hint } => write!(f, "not the leader (hint: {hint:?})"),
            ProposeError::OutcomeUnknown => {
                write!(f, "leadership lost after append; outcome unknown")
            }
            ProposeError::Timeout => write!(f, "propose deadline elapsed; entry kept in flight"),
            ProposeError::Unwritable => {
                write!(
                    f,
                    "this leader's log did not take the entry; nothing was appended"
                )
            }
            ProposeError::Refused(s) => write!(f, "propose refused: {s}"),
            ProposeError::Fatal(s) => write!(f, "propose fatal: {s}"),
        }
    }
}

impl std::error::Error for ProposeError {}

/// Why a membership or leadership operation failed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReplError {
    NotLeader {
        hint: Option<NodeId>,
    },
    /// The backend cannot do this here (a single-node [`LocalReplicator`] has
    /// no peer to transfer to or add).
    Unsupported(String),
    Timeout,
    Fatal(String),
    /// The change was checked and refused before anything was written (a
    /// membership change that would leave no quorum, a change while another is
    /// in flight, a learner too far behind to promote). `code` is stable, for
    /// a caller to branch on; `message` says what to do instead.
    Refused {
        code: String,
        message: String,
    },
}

impl ReplError {
    /// A [`ReplError::Refused`].
    pub fn refused(code: &str, message: impl Into<String>) -> ReplError {
        ReplError::Refused {
            code: code.to_string(),
            message: message.into(),
        }
    }
}

impl std::fmt::Display for ReplError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ReplError::NotLeader { hint } => write!(f, "not the leader (hint: {hint:?})"),
            ReplError::Unsupported(s) => write!(f, "unsupported: {s}"),
            ReplError::Timeout => write!(f, "deadline elapsed"),
            ReplError::Fatal(s) => write!(f, "fatal: {s}"),
            ReplError::Refused { code, message } => write!(f, "refused ({code}): {message}"),
        }
    }
}

impl std::error::Error for ReplError {}

/// The voter and learner sets (§6.1 `meta.membership`). Minimal for phase 1;
/// the openraft adapter maps this to its own membership config.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Membership {
    pub voters: Vec<NodeId>,
    pub learners: Vec<NodeId>,
}

/// One member of the cluster as the raft LEADER last saw it
/// ([`MembersView`]).
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct MemberSeen {
    pub id: NodeId,
    pub voter: bool,
    /// The member's client address (`QUEEN_RAFT_PEERS`), empty when unknown.
    pub http: String,
    /// The member's Raft RPC address, empty when unknown.
    pub raft: String,
    /// Milliseconds since the leader last had an RPC to this member
    /// acknowledged — a heartbeat or an append — when the view was taken. 0 for
    /// the leader itself. A member not heard from since this leader was
    /// elected counts from the election. `None` only when not even that is
    /// known.
    pub last_ack_ms: Option<u64>,
    /// The last log index the leader knows the member holds (RSM numbering).
    pub matched: Option<u64>,
    /// The highest effect catalogue version the member said it reads (D20,
    /// §12.8: `replicator/raft/members.rs`). `None`: it has said none to this
    /// leader — a node older than 2.0.0-beta.2, at the baseline (3). Optional
    /// on the wire both ways: a leader before beta.2 sends no field, and a
    /// follower before it ignores this one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kinds: Option<u32>,
    /// The RSM index from which the leader keeps its log for this member
    /// while it is away (`QUEEN_RAFT_MEMBER_HOLD_S`): a member back within the
    /// hold catches up from the log instead of a snapshot. Every node keeps
    /// the leader's holds, so whoever leads next keeps them too. Optional on
    /// the wire both ways (2.6).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub held: Option<u64>,
}

/// Who is in the cluster and when the raft leader last heard from each
/// member: the leader's own observations, which is what every node judges a
/// member's liveness by (`GET /api/v1/raft/liveness`). A follower holds a copy
/// it fetched from the leader over the Raft RPC port — never through the
/// client pipeline — so the view keeps flowing when the data path is saturated.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct MembersView {
    /// The leader that took the view.
    pub leader: NodeId,
    pub term: u64,
    pub members: Vec<MemberSeen>,
    /// The openraft index the leader purges no further than for the members
    /// it holds its log for ([`MemberSeen::held`]): a follower purges no
    /// further either, so a new leader still has what an absent member needs.
    /// Optional on the wire both ways (2.6).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hold_floor: Option<u64>,
}

/// What one node knows about the cluster's members.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClusterMembers {
    /// This node.
    pub node_id: NodeId,
    /// The leader as this node knows it.
    pub leader: Option<NodeId>,
    pub term: u64,
    /// The leader's observations: taken here on the leader, a fetched copy on a
    /// follower. `None` before a follower has fetched one.
    pub view: Option<MembersView>,
    /// How old `view` is: 0 on the leader, the copy's age on a follower.
    pub view_age: Option<std::time::Duration>,
}

impl ClusterMembers {
    /// A cluster of one: this node, the leader, heard from now.
    pub fn single(node_id: NodeId, term: u64) -> ClusterMembers {
        ClusterMembers {
            node_id,
            leader: Some(node_id),
            term,
            view: Some(MembersView {
                leader: node_id,
                term,
                members: vec![MemberSeen {
                    id: node_id,
                    voter: true,
                    http: String::new(),
                    raft: String::new(),
                    last_ack_ms: Some(0),
                    matched: None,
                    kinds: Some(crate::rsm::effect::SUPPORTED_KINDS_VERSION),
                    held: None,
                }],
                hold_floor: None,
            }),
            view_age: Some(std::time::Duration::ZERO),
        }
    }

    /// How long ago the leader this node follows (itself, when it leads) last
    /// heard from a majority of the voters, counted to now: the silence of
    /// the voter that completes the majority, the leader included, plus the
    /// view's age. `None` without a view, or while fewer voters than a
    /// majority have ever answered that leader.
    ///
    /// This is what `/health` judges a node's contact with the cluster by
    /// (`QUEEN_RAFT_READY_QUORUM_MS`). A leader that lost its quorum sees its
    /// members' silence grow. A follower cut off from the leader receives no
    /// append, so its copy ages. A follower still reached by a leader that
    /// lost the others reads that leader's own figures.
    pub fn quorum_ack_age(&self) -> Option<std::time::Duration> {
        let view = self.view.as_ref()?;
        let age = self.view_age?;
        let voters = view.members.iter().filter(|m| m.voter).count();
        let mut silences: Vec<u64> = view
            .members
            .iter()
            .filter(|m| m.voter)
            .filter_map(|m| m.last_ack_ms)
            .collect();
        silences.sort_unstable();
        let majority = voters / 2 + 1;
        silences
            .get(majority.checked_sub(1)?)
            .map(|ms| std::time::Duration::from_millis(*ms) + age)
    }

    /// The commit point as the view shows it, and the view's age: the highest
    /// index a majority of the voters hold (RSM numbering), which is what the
    /// leader had committed when it took the view. `None` without a view, or
    /// while fewer voters than a majority have a known position.
    ///
    /// A follower reads this when the leader does not answer its own
    /// question about the commit index (`/health`'s catch-up lag). The view
    /// arrives on the appends, so it reaches even a node the leader cannot
    /// replicate to: a voter that came back empty under its id, whose log the
    /// leader still believes it holds.
    pub fn commit_seen(&self) -> Option<(u64, std::time::Duration)> {
        let view = self.view.as_ref()?;
        let age = self.view_age?;
        let voters = view.members.iter().filter(|m| m.voter).count();
        let mut held: Vec<u64> = view
            .members
            .iter()
            .filter(|m| m.voter)
            .filter_map(|m| m.matched)
            .collect();
        held.sort_unstable_by(|a, b| b.cmp(a));
        let majority = voters / 2 + 1;
        held.get(majority.checked_sub(1)?).map(|i| (*i, age))
    }
}

impl Membership {
    /// The single-voter membership of raft1 / embedded (D2).
    pub fn single(node: NodeId) -> Membership {
        Membership {
            voters: vec![node],
            learners: Vec::new(),
        }
    }
}

/// A membership change (§12.3, §12.6), as the operator endpoints
/// (`/api/v1/system/raft/membership/*`) ask for it. The local replicator cannot apply
/// any of these; the openraft replicator checks each one on the leader first
/// (`replicator/raft/admin.rs`) and refuses what would leave the cluster
/// without a quorum. Serialized as `{"op": "add_learner", ...}` when a
/// follower forwards it to the leader.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum MembershipChange {
    /// Add `node` as a learner: it receives the log (or a snapshot) and never
    /// votes. `raft` is its Raft RPC address, `http` its client address.
    AddLearner {
        node: NodeId,
        raft: String,
        http: String,
    },
    /// Make these learners voters, in one change. Each must be caught up
    /// (`QUEEN_RAFT_PROMOTE_MAX_LAG` entries) unless `force`.
    Promote {
        nodes: Vec<NodeId>,
        #[serde(default)]
        force: bool,
    },
    /// Make the voter set exactly `voters` (each one already a member). A
    /// voter left out is removed from the cluster; a learner put in is
    /// promoted, under the same catch-up rule as [`MembershipChange::Promote`].
    SetVoters {
        voters: Vec<NodeId>,
        #[serde(default)]
        force: bool,
    },
    /// Remove a voter or a learner from the cluster.
    Remove { node: NodeId },
}

/// What `/health`, `/metrics/prometheus` and the dashboard read (§12.3
/// "Metrics"). Node-local, a snapshot in time.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ReplMetrics {
    pub term: u64,
    pub leader: Option<NodeId>,
    pub is_leader: bool,
    /// The last index the log holds durably (fsynced). On a single node this
    /// is also the committed index.
    pub last_log_index: u64,
    pub committed_index: u64,
    /// The last index this node has APPLIED to its store (what readiness and
    /// stale reads gate on, §11.5 step 6).
    pub applied_index: u64,
    /// The last index a durable point covered (§11.4).
    pub durable_index: u64,
    /// `queen_raft_inflight` (I3): appended but not yet applied on this node.
    pub inflight: u64,
    /// Proposals accepted since open.
    pub proposals: u64,
    pub log_files: u64,
    pub log_bytes: u64,
}

// ---------------------------------------------------------------------------
// The seam (§12.1, verbatim)
// ---------------------------------------------------------------------------

/// The consensus backend the rest of the RSM talks to (§12.1). One entry is a
/// batch of commands' effects (§5.1); the backend commits it, applies it on
/// this node, and resolves [`Replicator::propose`].
#[async_trait]
pub trait Replicator: Send + Sync + 'static {
    /// Leader only. Resolves after the entry is committed AND applied on this
    /// node (I4). `entry` is one encoded [`Entry`](crate::rsm::entry).
    ///
    /// # Submission ordering (I5, WP-1.11 F-1)
    ///
    /// SEMANTIC CONTRACT. When several `propose` futures are outstanding at
    /// once, the backend MUST assign their log indexes in the order the driver
    /// FIRST-POLLED them — not the order they later suspend, wake or commit.
    /// This is stated on the ordering the caller depends on, deliberately NOT on
    /// any tokio future-shape detail of how a backend achieves it; a backend is
    /// free to satisfy it with an explicit per-propose sequence number the log
    /// sorts by, by serializing its submissions, or any other means.
    ///
    /// Why it exists: the batcher (§7.1) stamps `now_us` monotone in plan order
    /// and first-polls each `propose` from its one driver task in that same
    /// order ([`crate::rsm::batcher`]). With this contract the log index then
    /// follows the `now_us` stamp, so apply never sees `now_us` go backwards
    /// with the index (I5). A backend that assigned indexes in commit or enqueue
    /// order instead would let concurrent proposes reorder the log and poison
    /// the node at the ratified pipeline depth (D4) — the WP-1.11 F-1 bug.
    ///
    /// [`local::LocalReplicator`] satisfies the contract by handing the entry to
    /// its writer channel in the future's first-poll synchronous prefix, before
    /// its first `.await`; there first-poll order IS the index order. That is one
    /// valid realization of the guarantee above, not the guarantee itself.
    ///
    /// [`raft::RaftReplicator`] meets the contract explicitly: it cannot rely
    /// on `client_write` enqueueing before its first suspension, so its
    /// `propose_entry` pushes the entry onto an unbounded channel in the
    /// first-poll synchronous prefix and ONE submitter task hands the entries
    /// to openraft in channel order, each naming the entry it was planned on
    /// ([`PlannedAt`]). The batcher also checks every answer against the index
    /// it predicted and starts over on a mismatch.
    async fn propose(&self, entry: Bytes, deadline: Instant) -> Result<AppliedAt, ProposeError>;

    /// Whether [`Replicator::propose_entry`] needs the encoded bytes. `false`
    /// lets the batcher skip encoding the entry on its serial task (it runs
    /// `Entry::validate` instead): both real backends take the planned entry
    /// itself and never write the encoded form.
    fn wants_bytes(&self) -> bool {
        true
    }

    /// [`Replicator::propose`] with the planned entry in hand, so a backend
    /// that keeps the entry need not decode `entry` again, and with the place
    /// it was planned for. Same submission-ordering contract as `propose`.
    ///
    /// `at`: the entry belongs at that index of that term's log and nowhere
    /// else, for what it writes was worked out on everything before it. A
    /// backend in whose log something else can take its place
    /// ([`raft::RaftReplicator`]) refuses it there
    /// ([`ProposeError::Unwritable`]), and with it every entry planned on it.
    /// `None`: a caller that predicts nothing.
    ///
    /// The default ignores `planned` and `at`.
    async fn propose_entry(
        &self,
        entry: Bytes,
        planned: std::sync::Arc<crate::rsm::entry::Entry>,
        at: Option<PlannedAt>,
        deadline: Instant,
    ) -> Result<AppliedAt, ProposeError> {
        let _ = (planned, at);
        self.propose(entry, deadline).await
    }

    /// Where this node's log ends: the last entry's index and term, once every
    /// entry proposed before this call is in the log or never will be. The
    /// driver starts a pipeline there, and predicts every index of it from this
    /// one ([`crate::rsm::batcher`]): an answer one entry short would give an
    /// entry's callers the outcome of another. So never the [`metrics`], which
    /// may not show the newest entry yet, and no default: each backend says
    /// how it knows.
    ///
    /// The sender is dropped, unanswered, when the replicator stops.
    ///
    /// [`metrics`]: Replicator::metrics
    fn log_end(&self) -> tokio::sync::oneshot::Receiver<AppliedAt>;

    fn role(&self) -> Role;

    fn watch_role(&self) -> tokio::sync::watch::Receiver<Role>;

    /// A notification pulsed whenever this node's applied index advances
    /// (PERF-G). The driver
    /// wakes on it and resolves every in-flight entry whose index the applied
    /// index has now passed — the freed pipeline slot is reused on ONE
    /// cross-thread wake (the apply thread → the driver), instead of the
    /// two-hop `oneshot` → forwarding task → `mpsc` path the per-propose await
    /// takes. It is a pure NODE-LOCAL wake, never state, and it never replaces
    /// the propose future: that future still runs (it drives commit on a
    /// backend that resolves it, and it still delivers `Timeout`/`Fatal`),
    /// so a resolution the notify reaches first only answers the entry's
    /// waiters sooner. The applied index passing an entry's index proves the
    /// entry applied ONLY while the entry at that index is the one proposed:
    /// after a leadership change the new leader's entries sit at the indexes
    /// the old leader's in-flight entries were predicted at (Jepsen W3c,
    /// pause). The driver resolves an entry off this wake only when
    /// [`Replicator::applied_term_at`] names the term it proposed it in.
    ///
    /// The default is `None`: a backend that does not expose the signal makes
    /// the driver keep its per-propose await path, so this is never a
    /// correctness gap, only the absence of the latency shortcut.
    /// [`local::LocalReplicator`] and [`fake::FakeReplicator`] override it.
    fn applied_notify(&self) -> Option<std::sync::Arc<tokio::sync::Notify>> {
        None
    }

    /// The last log id this node knows COMMITTED, `(index, term)`, in RSM
    /// index numbering, as a watch that moves when the commit index advances
    /// (before the entries apply here). `None`: the backend does not report
    /// commits apart from local apply, and the driver answers and frees its
    /// pipeline at apply, as it always did.
    ///
    /// What it proves (the driver's rule): an entry this leader proposed in
    /// term `T` at index `i` is committed once the watch shows `(c, T)` with
    /// `c >= i` — the committed entry at `c` was written by the term-`T`
    /// leader, this node, and log matching makes every entry up to `c` the one
    /// it wrote. A commit id of another term proves nothing about this node's
    /// entries; those wait for apply (and its term check) as before.
    fn committed_watch(&self) -> Option<tokio::sync::watch::Receiver<(u64, u64)>> {
        None
    }

    /// Wait until this node's state holds every write that was answered before
    /// the call (a linearizable read, §9.4); the index it has applied then. A
    /// single node waits for nothing.
    async fn read_barrier(&self, deadline: Instant) -> Result<u64, ProposeError>;

    fn applied_index(&self) -> u64;

    /// The term of the entry this node applied at `index` (`None`: not applied
    /// yet, or not known). The default knows nothing: the driver then resolves
    /// an entry only from its propose result, which the backend matches to the
    /// entry's own log id.
    fn applied_term_at(&self, index: u64) -> Option<u64> {
        let _ = index;
        None
    }

    /// The driver dropped its pipeline (a lost leadership, an entry the log
    /// refused, a restart from the log's end): whatever it proposed that is
    /// not in the log yet must never get there. Each of those entries was
    /// planned on top of the ones before it, and the driver plans again
    /// without them. Their `propose` answers [`ProposeError::OutcomeUnknown`].
    ///
    /// The default does nothing: a backend that appends in the propose's
    /// first poll holds nothing back. [`raft::RaftReplicator`] hands its
    /// entries to openraft from a queue, and empties it of that pipeline's.
    fn drop_unlogged(&self) {}

    async fn transfer_leadership(
        &self,
        to: Option<NodeId>,
        deadline: Instant,
    ) -> Result<(), ReplError>;

    async fn membership(&self) -> Membership;

    async fn change_membership(
        &self,
        change: MembershipChange,
        deadline: Instant,
    ) -> Result<(), ReplError>;

    fn metrics(&self) -> ReplMetrics;

    /// On the leader: the highest effect catalogue version every member of
    /// the cluster reads (§12.8, D20) — what the cluster version may rise to.
    /// `None` while that is not known: this node does not lead, or a member
    /// has not answered it recently (it may come back as a build nobody heard
    /// from). The default is a node alone: what this build reads.
    fn kinds_floor(&self) -> Option<u32> {
        Some(crate::rsm::effect::SUPPORTED_KINDS_VERSION)
    }
}

/// [`Replicator::log_end`] of a backend that knows it at once.
pub(crate) fn known_end(index: u64, term: u64) -> tokio::sync::oneshot::Receiver<AppliedAt> {
    let (tx, rx) = tokio::sync::oneshot::channel();
    let _ = tx.send(AppliedAt { index, term });
    rx
}

/// The state machine (§12.1). Implemented by the apply side. In phase 1 the
/// apply thread of WP-1.4 fills this role through its own channel-and-notify
/// seam (see the module header); this trait is the shape WP-3.3's openraft
/// adapter implements, so the batcher is written against a stable seam.
pub trait StateMachine: Send + 'static {
    /// Apply one committed entry, in index order.
    fn apply(&mut self, index: u64, term: u64, entry: &[u8]) -> ApplyResult;
    /// `(applied index, applied term, membership)`.
    fn applied(&self) -> (u64, u64, Membership);
    /// Take a durable point and return the index it covered (§11.4).
    fn durable_point(&mut self) -> io::Result<u64>;
    /// Build a snapshot for transfer (§11.6). WP-4.6 defines the handle.
    fn build_snapshot(&mut self) -> io::Result<SnapshotHandle>;
    /// Install a received snapshot (§11.6, I17). WP-4.6 defines the staging.
    fn install_snapshot(&mut self, staged: StagedSnapshot) -> io::Result<()>;
}

/// The result of applying one entry. Phase 1's apply thread reports the richer
/// per-command outcomes through `apply::Notify::applied`; this is the shape the
/// synchronous [`StateMachine::apply`] seam returns.
pub type ApplyResult = io::Result<()>;

/// A built snapshot ready to transfer (§11.6). A placeholder WP-4.6 fills:
/// phase 1 has no snapshots (single voter repairs from its own log, §11.5).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SnapshotHandle {
    pub index: u64,
    pub term: u64,
    pub dir: std::path::PathBuf,
}

/// A received snapshot staged for install (§11.6, I17). A placeholder WP-4.6
/// fills.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StagedSnapshot {
    pub index: u64,
    pub term: u64,
    pub dir: std::path::PathBuf,
}
