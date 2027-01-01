//! `rsm/facade.rs` — the storage seam the HTTP handlers call
//! (PLAN_RAFT.md §3.2 "receiver pipeline", §3.4 map row `mod.rs`, WP-1.7).
//!
//! The receiver does its pre-work (§9.1) and hands a typed command to this
//! facade. The facade is the
//! trait; [`build`] installs the real phase-2 implementation at the composition
//! root. [`NotReady`] remains only as the explicit bootstrap/test fallback and
//! answers with [`RsmError::Unsupported`].
//!
//! This module is deliberately free of `axum`: it speaks domain types and
//! [`RsmError`], and the HTTP layer (`handlers/raft.rs`) owns the mapping to
//! status codes and bodies. It is compiled in every feature set and both crate
//! roots, like the rest of `rsm/`.
//!
//! Invariants this seam keeps:
//! - **D7 / I4** nothing is answered before its entry is committed and applied:
//!   that is the real [`Rsm`]'s job (WP-1.6/1.7c); the stub answers only errors.
//! - **§9.1** the receiver mints one request id per command ([`ReqCtx::new`])
//!   and every command carries a [`Deadline`] (I15).
//! - **WP-1.2 finding R-108** composite name keys `(tenant, queue, group)` and
//!   `(tenant, queue, partition)` are bounded HERE, at the receiver, so no store
//!   key can exceed LMDB's 511-byte limit; [`check_message_key_names`] answers
//!   [`RsmError::NameTooLong`] (413) instead of letting the store refuse a key.

use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use async_trait::async_trait;

use crate::notify::Notifier;
use crate::util::uuidv7_bytes;

pub mod answer_permit;
/// The real state machine (WP-1.7c): store + `LocalReplicator` + apply thread +
/// batcher + queue logs, behind the [`Rsm`] trait. Registered through the builder
/// hook ([`set_builder`]) by the boot paths; the [`NotReady`] stub is what a
/// build with no builder installed (the WP-1.7a seam tests) still gets.
mod autopilot;
pub(crate) mod gate;
pub mod groups;
pub mod heavy_slot;
mod intake;
pub mod pop_stream;
pub mod real;
mod remote;
/// The binary transaction body, read and written in one place.
pub(crate) mod txn_body;
pub(crate) mod warm;
#[cfg(test)]
pub(crate) use remote::fwd_faults;

// ---------------------------------------------------------------------------
// Store key bound (WP-1.2 finding R-108).
// ---------------------------------------------------------------------------

/// LMDB's maximum key length (heed 0.22, the default 511-byte `MDB_MAXKEYSIZE`).
/// The store adapter (WP-1.2) refuses a longer key with a typed `KeyTooLong`,
/// so the receiver must reject it FIRST — with a clear 413 — rather than let a
/// valid-looking request fail deep in apply.
pub const MAX_STORE_KEY_BYTES: usize = 511;

/// Bytes reserved, per composite key, for the keyspace tag byte, the field
/// separators and any fixed key components the store codec prepends — including
/// the derived `pid` in the widest message-path key, `pending: (tenant, queue,
/// group, pid)` (§6.1). Held deliberately generous (the exact codec is WP-1.2's)
/// so the receiver's bound is always at or inside the store's real one — never
/// looser: rejecting a hair early is safe, letting a too-long key reach the
/// store is not.
pub const KEY_OVERHEAD_BYTES: usize = 64;

/// The name-length budget the three user-supplied names of the message path
/// share: `tenant`, `queue`, and the wider of `group`/`partition` (they live in
/// different keyspaces — `(tenant,queue,group)` for cursors/pending and
/// `(tenant,queue,partition)` for `partitions_by_key` — so the binding one is
/// the longer of the two).
pub const NAME_BUDGET_BYTES: usize = MAX_STORE_KEY_BYTES - KEY_OVERHEAD_BYTES;

/// Check the names a client sent with a message-path command: no hidden queue
/// ([`crate::rsm::route::HIDDEN_SEP`]), and a composite store key within
/// [`MAX_STORE_KEY_BYTES`]. `group` and `partition` are the two mutually
/// exclusive third components; pass whichever the command carries (or both, and
/// the wider one binds). On overflow the returned [`RsmError::NameTooLong`]
/// names the single longest offending user field so the client is told what to
/// shorten.
///
/// Until 2026-12-23 only a pop and `configure` refused a hidden name: a push,
/// a transaction or a timer made a queue of it that nothing could then read.
pub fn check_message_key_names(
    tenant: &str,
    queue: &str,
    group: Option<&str>,
    partition: Option<&str>,
) -> Result<(), RsmError> {
    if crate::rsm::route::is_hidden(queue) {
        return Err(RsmError::Rejected {
            code: "bad_request".into(),
            message: "a queue name may not contain U+0001 (the separator of filtered groups)"
                .into(),
        });
    }
    check_name_budget(tenant, queue, group, partition)
}

/// The length half of [`check_message_key_names`].
fn check_name_budget(
    tenant: &str,
    queue: &str,
    group: Option<&str>,
    partition: Option<&str>,
) -> Result<(), RsmError> {
    let g = group.unwrap_or("");
    let p = partition.unwrap_or("");
    // Counted as the store writes them: a 0x00 byte is escaped to two bytes,
    // so a name full of them would pass a raw count and overflow the key.
    let esc = |s: &str| s.len() + s.bytes().filter(|&b| b == 0).count();
    let third = esc(g).max(esc(p));
    if esc(tenant) + esc(queue) + third <= NAME_BUDGET_BYTES {
        return Ok(());
    }
    // Report the largest user-controlled name (never the tenant, which the proxy
    // sets and a client cannot shorten). Ties resolve to `queue`.
    let (field, len) = if queue.len() >= g.len() && queue.len() >= p.len() {
        ("queue", queue.len())
    } else if g.len() >= p.len() {
        ("group", g.len())
    } else {
        ("partition", p.len())
    };
    Err(RsmError::NameTooLong {
        field,
        len,
        limit: NAME_BUDGET_BYTES,
    })
}

/// [`check_message_key_names`] for the reads a command makes BEFORE it is
/// planned (2.12): a queue's encryption policy or configuration, the cursor
/// rows an ack resolves against. Those reads build store keys of the names
/// as the client sent them, and the store refuses a key past its 511-byte
/// limit: a push or a transaction with a 70 KB queue name, or an ack of a
/// 70 KB group, answered `500 internal`. Refused here instead, before the
/// read, with the answer a pop of such a name always had: `413
/// name_too_long` ([`RsmError::NameTooLong`]), naming the field and the room
/// names have. One answer on every route: the SDKs already know it. Lengths
/// alone: the broker reads its own hidden queues through here.
pub fn check_read_names(tenant: &str, queue: &str, group: Option<&str>) -> Result<(), RsmError> {
    check_name_budget(tenant, queue, group, None)
}

/// [`streams_max_state_bytes`]'s default: 16 MiB.
pub const STREAMS_MAX_STATE_BYTES_DEFAULT: usize = 16 * 1024 * 1024;

/// The largest value a Streams cycle may store in one state cell, in bytes of
/// its JSON: `QUEEN_STREAMS_MAX_STATE_BYTES`, else
/// [`STREAMS_MAX_STATE_BYTES_DEFAULT`], read once per process. A larger value
/// is refused `state_too_large` (413) when the cycle is received, before
/// anything is planned, as the KV value ceiling is
/// (`planner::kv::max_value_bytes`).
///
/// A window's state is read whole on every cycle of its partition and on every
/// idle flush, and written whole on every cycle, through the leader and the
/// replicated log. On 2026-10-29 states of 20 to 65 MB took the leader past its
/// memory limit, and each new leader after it.
pub fn streams_max_state_bytes() -> usize {
    static V: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *V.get_or_init(|| {
        crate::config::env_positive(
            "QUEEN_STREAMS_MAX_STATE_BYTES",
            STREAMS_MAX_STATE_BYTES_DEFAULT,
        )
    })
}

/// The most state ops (upserts and deletes) one Streams cycle may carry:
/// `QUEEN_STREAMS_MAX_STATE_OPS`, default 10,000. Every op is one effect of one
/// entry, applied on every node in one step: a cycle of a million tiny ops in
/// a 64 MiB body would hold apply for seconds.
pub fn streams_max_state_ops() -> usize {
    static V: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *V.get_or_init(|| crate::config::env_positive("QUEEN_STREAMS_MAX_STATE_OPS", 10_000))
}

/// The longest stream state key a cycle may write: its store key (query id,
/// partition id, escaped key) must fit [`MAX_STORE_KEY_BYTES`].
pub fn streams_state_key_fits(key: &str) -> bool {
    crate::rsm::planner::keycheck::streams_state_len(key) <= MAX_STORE_KEY_BYTES
}

// ---------------------------------------------------------------------------
// Deadlines (I15) and the per-command context (§9.1, D6).
// ---------------------------------------------------------------------------

/// The longest a pop waits for a message, whatever its `timeout`.
pub(crate) const POP_WAIT_MAX_MS: u64 = 60_000;

/// The least time a pop's answer has. Its `timeout` says how long to wait for
/// a message; messages found are handed out once the checkpoint holding their
/// lease commits, and by a follower once it applied that. When all of it had
/// to fit in the timeout, a pop with less than ~70 ms never looked, and one
/// with a little more was answered 503 for messages it had claimed.
pub(crate) const POP_ANSWER_MIN: Duration = Duration::from_secs(1);

/// A wall-clock deadline every facade call carries (I15: every I/O, RPC and
/// store call has a deadline). Computed by the receiver from the client
/// request's own budget (§9.1 step 5).
#[derive(Clone, Copy, Debug)]
pub struct Deadline {
    at: Instant,
}

impl Deadline {
    /// A deadline `budget` from now.
    pub fn after(budget: Duration) -> Self {
        Deadline {
            at: Instant::now() + budget,
        }
    }

    /// The deadline of a pop that waits `timeout_ms` for a message: that
    /// time, and [`POP_ANSWER_MIN`] at least.
    pub fn for_pop(timeout_ms: u64) -> Self {
        let wait = Duration::from_millis(timeout_ms.min(POP_WAIT_MAX_MS));
        Deadline::after(wait.max(POP_ANSWER_MIN))
    }

    /// Remaining budget, or zero if already elapsed.
    pub fn remaining(&self) -> Duration {
        self.at.saturating_duration_since(Instant::now())
    }

    /// The underlying instant, for a blocking-pool call that takes an
    /// `Option<Instant>` budget (§7.5).
    pub fn instant(&self) -> Instant {
        self.at
    }

    /// Whether the deadline has passed.
    pub fn expired(&self) -> bool {
        Instant::now() >= self.at
    }
}

/// What every command carries besides its payload: the tenant (from the
/// validated token / proxy header, never the body), the 16-byte request id the
/// receiver minted once for this command and reuses on every forwarding retry
/// (§5.4, D6), and the deadline.
#[derive(Clone, Debug)]
pub struct ReqCtx {
    pub tenant: String,
    pub request_id: [u8; 16],
    pub deadline: Deadline,
    /// Authenticated JWT subject stamped by producer-facing writes. It is
    /// never populated from a request body.
    pub producer_sub: Option<String>,
    /// A push's groups as the client compressed them, when this node is not
    /// the leader: sent beside the forwarded command, so the leader stores
    /// them as they are instead of compressing the frames itself.
    pub stored_forms: Option<std::sync::Arc<Vec<StoredForm>>>,
    /// The client asked for a pop's messages as the stored records
    /// (`frames=true`), not rendered as JSON.
    pub pop_frames: bool,
    /// 2.12: the caller can send a pop's answer in pieces
    /// ([`PopOut::stream`]): the HTTP route. Every other caller gets the whole
    /// answer in one buffer, paid from the answers budget.
    pub pop_pieces: bool,
    /// The budget a pop's answer is paid from; `None` = the node's
    /// ([`crate::membudget::answers`]). Tests set their own.
    pub answers: Option<pop_stream::Budget>,
    /// The largest piece of a streamed pop; 0 = `QUEEN_POP_PIECE_BYTES`. Tests
    /// set their own.
    pub pop_piece_bytes: usize,
    /// A fetch's ceiling on the payload bytes of the whole call (`maxBytes`
    /// beside `entries`), whatever each entry may read by itself. `None`: the
    /// entries' own budgets are the only ones.
    pub fetch_max_bytes: Option<usize>,
    /// A push whose caller sends its next push once this one is in the log
    /// ([`OrderedPush`]): the Kafka facade's pipelined produce. `None` for
    /// every other caller.
    pub ordered: Option<std::sync::Arc<OrderedPush>>,
    /// One command of an [`OrderedPush`], set by the push path itself.
    pub ordered_group: Option<std::sync::Arc<OrderedGroup>>,
    /// What a scoped credential may touch (`queen_protocol::scope`): set by
    /// the HTTP layer for a request the proxy scoped, checked where the names
    /// are resolved ([`check_scope`]). `None`: the caller's rights are the
    /// tenant's, as before. Never sent to the leader: this node checks.
    pub scope: Option<std::sync::Arc<queen_protocol::scope::Scope>>,
    /// An internal caller (the group router, `groups::nsroute`) asks a
    /// counts-only answer of a push or an ack to name its refused items too:
    /// `"refused":[{"index":i,"error":"…"}]`, so it can send the items a
    /// group refused for living in another one to that group. An ack's say
    /// `"code":"unknown_partition"` where that is why. Never set by the HTTP
    /// layer.
    pub push_refusals: bool,
    /// A transaction that is one group's part of a step across namespaces
    /// (`planner/cross.rs`): what the group router asks of the group. Never
    /// set by the HTTP layer.
    pub cross: Option<CrossRole>,
    /// The group router looked up where what this call names is, for this
    /// call, and it is this group. The group first applies everything
    /// committed so far; what it does not have then exists nowhere. Without
    /// it a group says that it cannot tell (`real/here.rs`), as the router
    /// may go by a catalog from before a move. Never set by the HTTP layer.
    ///
    /// A configure goes by the router's copy of the catalog, and asks with it
    /// whether the queue is there (`groups/nsroute/names.rs`). For an ephemeral
    /// queue the configure itself is that question: where the queue is not
    /// declared, the answer is 404 and none is made. (A member of a release
    /// before 2026-12-23 makes one.)
    pub placed_here: bool,
    /// This read is one group's part of a list. Its walks end at its deadline
    /// ([`ReqCtx::walks_until`]), and it says which namespaces it has
    /// ([`ApiOut::lives`]). Set by the group router for a list it asks of every
    /// group, and by the member that serves one for another node. Never set by
    /// the HTTP layer: a node of one group reads a list to its end, however long
    /// it takes, except the dashboard's reads (analytics, status), which end
    /// after `QUEEN_LIST_READ_TIMEOUT_MS`.
    pub part_of_list: bool,
    /// The caller may be told the numbers of sub-clusters: set by the HTTP layer
    /// (`handlers/raft.rs`, `may_see_sub_clusters`). Whoever forgets to set it
    /// says less: that a list is incomplete, and not what is missing.
    pub sees_sub_clusters: bool,
}

/// What the group router asks of a group for a step across namespaces.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum CrossRole {
    /// Judge the part and hold its keys: answered `{"vote": "yes"|"no"}`. A NO
    /// has its `reason` and `error`. When the part cannot commit it also has
    /// `answer`, what one sub-cluster answers the whole transaction for it (its
    /// `failedIndex` counts in the part), and for a KV condition that does not
    /// hold `kvKey`, its namespace and key.
    /// `groups`: every group of the step, kept with the part, so whoever
    /// finishes it (the router, or the resolver when the router is gone) can
    /// tell when the whole step is done.
    Prepare {
        step: String,
        deadline_us: i64,
        groups: Vec<u32>,
        /// The group that holds the step's decision, kept with the part so
        /// every resolver asks the same one (`GroupRouter::step_decider`).
        /// `None`: decided where a part without one was, the lowest of
        /// `groups`.
        #[serde(default)]
        decider: Option<u32>,
    },
    /// Apply the part (`commit`) or let it go: answered as a transaction.
    Finish { step: String, commit: bool },
}

/// Refuse what the caller's grants do not cover (a scoped request, see
/// [`ReqCtx::scope`]). A request with no scope passes untouched.
pub fn check_scope(ctx: &ReqCtx, ask: queen_protocol::scope::Ask<'_>) -> Result<(), RsmError> {
    match &ctx.scope {
        Some(s) if !s.allows(&ask) => Err(scope_denied(&ask)),
        _ => Ok(()),
    }
}

/// The refusal of `ask` for a scoped caller: `403 scope_denied`.
pub fn scope_denied(ask: &queen_protocol::scope::Ask<'_>) -> RsmError {
    RsmError::Forbidden {
        code: "scope_denied",
        message: format!("this credential may not {}", ask.describe()),
    }
}

/// A push whose caller pipelines the next one behind it (2026-10-17, the Kafka
/// facade's produce). The receiver from [`OrderedPush::new`] answers `true`
/// once EVERY command of the push has been proposed — from then on anything
/// submitted lands after it in the log — and `false` when the push ends without
/// that (refused, answered at once, failed): the caller then waits for the
/// push's own answer before sending the next, as without pipelining.
///
/// An ordered push is planned only where it arrives, by this node as leader:
/// forwarded, its commands could reach the leader in any order
/// (`replicator::raft::forward`). And once one of its commands was proposed it
/// is never retried by the push path: a retry would land after the push the
/// caller has already sent behind it. Both cases are answered as errors and the
/// caller ends the connection, so the client sends its requests again in order.
pub struct OrderedPush {
    remaining: std::sync::atomic::AtomicUsize,
    tx: std::sync::Mutex<Option<tokio::sync::oneshot::Sender<bool>>>,
}

impl OrderedPush {
    pub fn new() -> (
        std::sync::Arc<OrderedPush>,
        tokio::sync::oneshot::Receiver<bool>,
    ) {
        let (tx, rx) = tokio::sync::oneshot::channel();
        (
            std::sync::Arc::new(OrderedPush {
                remaining: std::sync::atomic::AtomicUsize::new(usize::MAX),
                tx: std::sync::Mutex::new(Some(tx)),
            }),
            rx,
        )
    }

    /// The push is `n` commands: one [`OrderedGroup`] each. Called once.
    pub(crate) fn arm(self: &std::sync::Arc<Self>, n: usize) -> Vec<std::sync::Arc<OrderedGroup>> {
        self.remaining
            .store(n, std::sync::atomic::Ordering::Release);
        if n == 0 {
            self.settle(true);
        }
        (0..n)
            .map(|_| {
                std::sync::Arc::new(OrderedGroup {
                    push: self.clone(),
                    fired: std::sync::atomic::AtomicBool::new(false),
                })
            })
            .collect()
    }

    /// Answer the receiver, once.
    pub(crate) fn settle(&self, proposed: bool) {
        if let Some(tx) = self.tx.lock().unwrap_or_else(|p| p.into_inner()).take() {
            let _ = tx.send(proposed);
        }
    }
}

impl std::fmt::Debug for OrderedPush {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("OrderedPush")
    }
}

impl std::fmt::Debug for OrderedGroup {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "OrderedGroup(fired: {})", self.fired())
    }
}

/// One command of an [`OrderedPush`], fired by the batcher's
/// [`crate::rsm::batcher::ProposedHook`] when its entry is proposed.
pub struct OrderedGroup {
    push: std::sync::Arc<OrderedPush>,
    fired: std::sync::atomic::AtomicBool,
}

impl OrderedGroup {
    pub(crate) fn hook(self: &std::sync::Arc<Self>) -> crate::rsm::batcher::ProposedHook {
        let me = self.clone();
        crate::rsm::batcher::ProposedHook(std::sync::Arc::new(move || me.fire()))
    }

    fn fire(&self) {
        if self.fired.swap(true, std::sync::atomic::Ordering::AcqRel) {
            return;
        }
        if self
            .push
            .remaining
            .fetch_sub(1, std::sync::atomic::Ordering::AcqRel)
            == 1
        {
            self.push.settle(true);
        }
    }

    /// Whether this command was proposed.
    pub(crate) fn fired(&self) -> bool {
        self.fired.load(std::sync::atomic::Ordering::Acquire)
    }
}

/// One push group's stored form: its frames, concatenated, as one zstd frame.
#[derive(Clone, Debug)]
pub struct StoredForm {
    /// `qlog::codec::early_key` of the raw frames.
    pub key: u128,
    pub raw_len: u32,
    pub z: bytes::Bytes,
}

impl ReqCtx {
    /// Mint a fresh request id (uuidv7 bytes, §5.4) for a new command.
    pub fn new(tenant: impl Into<String>, deadline: Deadline) -> Self {
        ReqCtx {
            tenant: tenant.into(),
            request_id: uuidv7_bytes(),
            deadline,
            producer_sub: None,
            stored_forms: None,
            pop_frames: false,
            pop_pieces: false,
            answers: None,
            pop_piece_bytes: 0,
            fetch_max_bytes: None,
            ordered: None,
            ordered_group: None,
            scope: None,
            push_refusals: false,
            cross: None,
            placed_here: false,
            part_of_list: false,
            sees_sub_clusters: false,
        }
    }

    /// When a walk of this call ends, whatever it found by then
    /// ([`crate::rsm::store::Store::read_until`]); `None`: at its own end.
    pub fn walks_until(&self) -> Option<Instant> {
        self.part_of_list.then(|| self.deadline.instant())
    }

    pub fn with_producer_sub(mut self, producer_sub: Option<String>) -> Self {
        self.producer_sub = producer_sub.filter(|s| !s.is_empty());
        self
    }

    pub fn with_scope(
        mut self,
        scope: Option<std::sync::Arc<queen_protocol::scope::Scope>>,
    ) -> Self {
        self.scope = scope;
        self
    }
}

// ---------------------------------------------------------------------------
// Typed errors (task: "typed errors incl. Retry and Unsupported").
// ---------------------------------------------------------------------------

/// The failure a facade call reports. The HTTP layer maps each to a status and
/// a `code`; the codes are the wire contract the SDKs and the proxy read.
#[derive(Clone, Debug)]
pub enum RsmError {
    /// This surface is not wired yet in raft phase 1 → `503 raft_phase1_unsupported`.
    /// The `NotReady` stub returns this for every mutating command.
    Unsupported,
    /// The leader is not known, or a propose was refused before append, or a
    /// step-down dropped the overlay: the command may be retried against the
    /// leader with the same request id (§7.1, D13). Carries the leader hint when
    /// one is known.
    Retry { leader_hint: Option<String> },
    /// No leader is known and the hold elapsed (D13) → `503 no_leader`.
    NoLeader,
    /// A composite store key would exceed LMDB's limit (R-108) → `413`.
    NameTooLong {
        field: &'static str,
        len: usize,
        limit: usize,
    },
    /// The cell is above the disk high-water mark (§11.8) → `507 storage_full`.
    StorageFull,
    /// No memory for this request now → `429 overloaded` + `Retry-After`:
    /// a budget stayed full for the whole wait (push admission,
    /// [`crate::rsm::admit`]; answers, [`crate::membudget`]), or the memory
    /// guard is at a level that refuses it ([`crate::memguard`]).
    Overloaded { retry_after_s: u64 },
    /// The command's deadline elapsed before it could be answered (I15).
    Timeout,
    /// The command may or may not have taken effect: the leader changed while
    /// its change was on its way to the log, or its forwarded call was lost
    /// after it went out — and it is one the next leader cannot recognise as
    /// a retry (an ack the consumption engine served from memory,
    /// [`crate::rsm::batcher::Command::runs_once`]) → `503 outcome_unknown`.
    InDoubt,
    /// This cluster is a standby ([`crate::rsm::link`]): it replays its
    /// source and takes no client write until it is promoted → `503 standby`
    /// + `Retry-After`. Retryable on purpose: a client that keeps retrying
    /// through a switch-over is served the moment the standby is promoted.
    Standby,
    /// A non-retryable, whole-command refusal from the planner (§5.4, I14): a
    /// bad request the client must fix, not retry — rendered `400` with the
    /// planner's own `code`. Distinct from [`RsmError::Internal`] (a broker
    /// fault) and from a per-item refusal (which rides inside a `201` push
    /// body). WP-1.7c added it so the facade can surface `plan_*`'s client
    /// refusals as 4xx rather than 500.
    Rejected { code: String, message: String },
    /// The caller's credential does not cover what the request names
    /// (`scope_denied`, see [`check_scope`]) → `403`. Produced by the node the
    /// client reached, before any command is built: never a leader's answer.
    Forbidden { code: &'static str, message: String },
    /// An internal, non-retryable failure → `500`. Never produced by the stub.
    Internal(String),
}

impl RsmError {
    /// Whether the SDKs send the request again on this answer: all but what
    /// the caller has to change first. The line the HTTP answer draws
    /// (`handlers::raft::err_response`): `5xx` and `429`, or another `4xx`. A
    /// call whose parts are answered separately never puts such an error in a
    /// part's place under a success, where it would read as final.
    pub fn retried_by_clients(&self) -> bool {
        !matches!(
            self,
            RsmError::NameTooLong { .. } | RsmError::Rejected { .. } | RsmError::Forbidden { .. }
        )
    }

    /// The stable `code` string the wire body carries for this error.
    pub fn code(&self) -> &'static str {
        match self {
            RsmError::Unsupported => "raft_phase1_unsupported",
            RsmError::Retry { .. } => "retry",
            RsmError::NoLeader => "no_leader",
            RsmError::NameTooLong { .. } => "name_too_long",
            RsmError::StorageFull => "storage_full",
            RsmError::Overloaded { .. } => "overloaded",
            RsmError::Timeout => "timeout",
            RsmError::InDoubt => "outcome_unknown",
            RsmError::Standby => crate::rsm::link::STANDBY_CODE,
            RsmError::Rejected { .. } => "rejected",
            RsmError::Forbidden { code, .. } => code,
            RsmError::Internal(_) => "internal",
        }
    }
}

impl std::fmt::Display for RsmError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RsmError::Unsupported => write!(
                f,
                "raft phase 1: the message path is routed but not yet wired to the state machine"
            ),
            RsmError::Retry { leader_hint } => match leader_hint {
                Some(h) => write!(f, "not the leader; retry against {h}"),
                None => write!(f, "no quorum-ack lease; retry"),
            },
            RsmError::NoLeader => write!(f, "no leader is known; retry after"),
            RsmError::NameTooLong { field, len, limit } => write!(
                f,
                "{field} name is {len} bytes; the composite store key limit leaves {limit} bytes for names"
            ),
            RsmError::StorageFull => write!(f, "storage is full on at least one node"),
            RsmError::Overloaded { retry_after_s } => write!(
                f,
                "the broker is short of memory for this request now (a budget is full, or the \
                 node is near its memory limit); retry after {retry_after_s} s"
            ),
            RsmError::Timeout => write!(f, "the request deadline elapsed"),
            RsmError::InDoubt => write!(
                f,
                "the leader changed while this change was being made durable: it may or may not \
                 have applied"
            ),
            RsmError::Standby => write!(
                f,
                "this cluster is a standby: it replays its source and takes no writes until it \
                 is promoted"
            ),
            RsmError::Rejected { message, .. } => write!(f, "{message}"),
            RsmError::Forbidden { message, .. } => write!(f, "{message}"),
            RsmError::Internal(m) => write!(f, "{m}"),
        }
    }
}

impl std::error::Error for RsmError {}

// ---------------------------------------------------------------------------
// Command inputs and outcomes.
//
// These are the seam's provisional shapes: enough for the receiver to hand a
// typed command over and for the handler to render the answer. WP-1.7c fills
// the real pre-work (fusion packing, encryption, the repack after a duplicate
// verdict) and may widen these; nothing outside this module and `handlers/raft`
// depends on their internals.
// ---------------------------------------------------------------------------

/// A push command: the receiver's already-validated raw body plus the tenant on
/// the context. (WP-1.7c replaces `raw` with packed, hashed, encrypted frames.)
#[derive(Clone, Debug)]
pub struct PushReq {
    pub raw: Vec<u8>,
}

/// A wildcard (queue-scoped) pop — `GET /api/v1/pop/queue/:queue`.
#[derive(Clone, Debug)]
pub struct PopReq {
    pub queue: String,
    pub group: Option<String>,
    pub batch: u32,
    pub auto_ack: bool,
    pub wait: bool,
    /// How long it waits for a message ([`Deadline::for_pop`]).
    pub timeout_ms: u64,
    pub options: PopOptions,
}

/// A pinned (single-partition) pop — `.../partition/:partition`.
#[derive(Clone, Debug)]
pub struct PopPinnedReq {
    pub queue: String,
    pub partition: String,
    pub group: Option<String>,
    pub batch: u32,
    pub auto_ack: bool,
    pub wait: bool,
    pub timeout_ms: u64,
    pub options: PopOptions,
}

/// A discovery pop — `GET /api/v1/pop` (namespace/task, no queue in the path).
#[derive(Clone, Debug)]
pub struct PopDiscoverReq {
    pub namespace: String,
    pub task: String,
    pub group: Option<String>,
    pub batch: u32,
    pub auto_ack: bool,
    pub wait: bool,
    pub timeout_ms: u64,
    pub options: PopOptions,
}

/// Pop semantics carried by the HTTP query in addition to the basic batch and
/// wait controls. Keeping them together makes it harder for a new pop entry
/// point to silently drop subscription, lease, or conflation semantics.
#[derive(Clone, Debug, Default)]
pub struct PopOptions {
    /// Maximum partitions a wildcard/discovery pop may claim. `0` means one.
    pub max_parts: u32,
    /// Per-request lease override. `0` resolves from the queue configuration.
    pub lease_seconds: i32,
    /// Canonical `new` or `all` for a newly registered named group.
    pub subscription_mode: String,
    /// Explicit subscription timestamp, already parsed by the HTTP receiver.
    pub subscription_from_us: Option<i64>,
    /// The literal `subscriptionFrom=now` intent.
    pub subscription_from_now: bool,
    /// Requested last-value delivery policy; persisted on first registration.
    pub conflate: bool,
    /// The literal `conflation` query value, `None` when the request did not
    /// carry it. Only for the answer (PLAN_CONFLATION §3.1/§3.3): a request that
    /// names a value the group's stored policy does not have is a conflict.
    pub conflate_requested: Option<bool>,
    /// `autopilot=true` and no `partitions`: the broker picks the claim width
    /// (wildcard pops; see `facade::autopilot`).
    pub auto_parts: bool,
    /// `autopilot=true` and no `batch`: the broker picks the batch.
    pub auto_batch: bool,
    /// A filtered group's `where` (PLAN_ROUTING.md §4): sent on the group's
    /// first pop, fixed from then on. `None`: the group is what it is.
    pub where_filter: Option<String>,
}

/// An ack / nack (single or batch): the receiver's raw body plus the resolved
/// consumer group. `queue` is present when the receiver already knows it.
#[derive(Clone, Debug)]
pub struct AckReq {
    pub queue: Option<String>,
    pub group: String,
    pub raw: Vec<u8>,
}

/// A lease renew — `POST /api/v1/lease/:leaseId/extend`.
#[derive(Clone, Debug)]
pub struct RenewReq {
    pub lease_id: String,
    pub seconds: i64,
}

/// A DLQ-head read (005 `log_dlq_head_v1`): the head of a group's dead-letter
/// stream for a queue.
#[derive(Clone, Debug)]
pub struct DlqHeadReq {
    pub queue: String,
    pub group: String,
}

/// A cheap pending probe used by the long-poll gate (§9.5): does this
/// (queue, group) have work?
#[derive(Clone, Debug)]
pub struct PendingReq {
    pub queue: String,
    pub group: Option<String>,
}

/// A depth read — `GET /api/v1/resources/queues/:queue/depth`.
#[derive(Clone, Debug)]
pub struct DepthReq {
    pub queue: String,
    pub group: Option<String>,
}

/// A push outcome: the rendered per-item JSON array the handler returns with
/// `201`. (Compact outcomes per §5.4 are recorded in state; the rendering is
/// the receiver's, §7.5.)
#[derive(Clone, Debug)]
pub struct PushOut {
    pub body: String,
}

/// One record of [`Rsm::push_records`]: the typed twin of one `POST /api/v1/push`
/// item with no `traceId`. `txn` is the item's `transactionId`: a repeat of it
/// in the partition within the queue's dedup window writes nothing and answers
/// `duplicate` with the original offset; `None` lets the broker mint the
/// message id and use it as the transaction id, exactly as it does for an item
/// without one. `payload` must be one JSON document; it is stored as these
/// bytes, as the route stores an item's raw `payload`.
#[derive(Clone, Debug)]
pub struct RecordPush {
    pub queue: String,
    pub partition: String,
    pub payload: Vec<u8>,
    pub txn: Option<String>,
    /// Headers (name, value), stored when every member reads catalogue
    /// version 8 and dropped before it (the Kafka facade keeps the rest of a
    /// record's headers in its envelope).
    pub headers: Vec<(String, String)>,
}

/// What [`Rsm::push_records`] did with one [`RecordPush`]: the per-item
/// `status` and `offset` the JSON answer of the same push carries.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RecordPushed {
    pub status: &'static str,
    pub offset: Option<u64>,
}

/// One partition to read with [`Rsm::fetch_records`]: the typed twin of one
/// `POST /api/v1/fetch` entry, already validated (a non-negative offset, a
/// clamped byte budget).
#[derive(Clone, Debug)]
pub struct RecordFetch {
    pub queue: String,
    pub partition: String,
    pub offset: u64,
    pub max_bytes: usize,
}

/// One stored record as [`Rsm::fetch_records`] reads it: its offset, when it
/// was written, and its payload as stored (decrypted).
#[derive(Clone, Debug)]
pub struct RecordRead {
    pub offset: u64,
    pub created_at_us: i64,
    pub payload: bytes::Bytes,
    /// The record's transaction id, the string the JSON route renders as
    /// `transactionId`: `Some` in a [`Rsm::fetch_log`] answer, `None` in a
    /// [`Rsm::fetch_records`] one (its caller does not keep it).
    pub txn: Option<String>,
    /// The record's headers block (`crate::frames::decode_headers`), when it
    /// carries one.
    pub headers: Option<bytes::Bytes>,
}

/// One entry of a [`Rsm::fetch_records`] answer: the twin of one entry of the
/// `POST /api/v1/fetch` answer.
#[derive(Clone, Debug, Default)]
pub struct RecordsFetched {
    pub records: Vec<RecordRead>,
    pub high_watermark: u64,
    pub log_start_offset: u64,
    /// `UNKNOWN_TOPIC_OR_PARTITION` or `OFFSET_OUT_OF_RANGE`, as the route
    /// spells them.
    pub error: Option<&'static str>,
}

/// A [`Rsm::fetch_records`] answer: the entries, and what they hold of the
/// answers budget (2.12).
///
/// The Kafka facade's fetch is paid until its answer has been WRITTEN to the
/// client's socket, not until the read returns: the records, the record
/// batches encoded from them and the frame waiting in the socket are the
/// memory 500 consumers of 1 MB records took a 6 GiB node down with
/// (2026-12-01). The read reserves twice its payload bytes (the records and
/// their encoded copy exist together while the answer is encoded); the
/// caller fits [`RecordsHeld::held`] to its frame once the frame is built,
/// and drops it once the frame is written or the connection is gone.
#[derive(Debug, Default)]
pub struct RecordsHeld {
    pub entries: Vec<RecordsFetched>,
    /// The bytes of the answers budget this answer holds; `None` for an
    /// answer under the free size.
    pub held: Option<crate::membudget::Permit>,
    /// The read had to wait for room in the answers budget.
    pub waited: bool,
    /// The budget had no room for a single record within the read's wait
    /// (the client's own `max_wait_ms`, 100 ms to 30 s): the entries carry
    /// their bounds and no records, and this is how long the read waited.
    /// Not an error for a Kafka client: it is answered empty with
    /// `throttle_time_ms` set to the wait.
    pub no_room: Option<Duration>,
}

/// One queue to ask [`Rsm::partitions_changed`] about: the typed twin of one
/// `POST /api/v1/partitions/changed` entry, its `since` already parsed.
#[derive(Clone, Debug)]
pub struct ChangedAsk {
    pub queue: String,
    /// Only the partitions whose last write is at or after this stamp (epoch
    /// µs, the clock of a record's `ts`); `None` lists every partition.
    pub since_us: Option<i64>,
    /// The `next` of the previous page, echoed back unmodified; `None` or `""`
    /// starts the pass. Opaque: anything this broker did not issue is
    /// `BAD_CURSOR`.
    pub after: Option<String>,
    /// Partitions per page, clamped to `1..=1000`.
    pub limit: usize,
}

/// One partition of a [`ChangedAnswer`], with the bounds a reader starts from.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChangedPartition {
    pub name: String,
    /// The partition's uuid, as a string: the `id` the route renders. Stable
    /// for the partition's life; a partition deleted and created again under
    /// the same name has a new one.
    pub id: String,
    /// The offset of the last stored record, `-1` for an empty partition.
    pub last_offset: i64,
    /// The oldest offset still retained.
    pub log_start: u64,
    /// The stamp of the newest record (epoch µs).
    pub last_write_at_us: i64,
}

/// One entry of a [`PartitionsChanged`] answer, index-aligned with the asks.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ChangedAnswer {
    pub partitions: Vec<ChangedPartition>,
    /// The cursor of the next page, `Some` exactly when this page is full.
    pub next: Option<String>,
    /// `UNKNOWN_TOPIC_OR_PARTITION` or `BAD_CURSOR`, as the route spells them;
    /// an entry with an error lists nothing.
    pub error: Option<&'static str>,
}

/// The answer of [`Rsm::partitions_changed`]: the twin of the route's.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PartitionsChanged {
    /// The greatest stamp this node has applied (epoch µs): every record
    /// stamped at or below it is already visible to reads on this node, so a
    /// window that ends at or below it is complete here. The route renders it
    /// as `safeTime`.
    pub safe_time_us: i64,
    pub entries: Vec<ChangedAnswer>,
}

/// A pop outcome: the rendered response body, and whether the claim came back
/// empty (so the long-poll path knows to park, §9.5).
#[derive(Debug)]
pub struct PopOut {
    pub body: String,
    pub empty: bool,
    /// PLAN_CONFLATION §3.1: the group's EFFECTIVE policy is conflating. The body
    /// carries `"conflation":true`, and an empty answer is a 200 with that body,
    /// not a bodiless 204.
    pub conflation: bool,
    /// §3.3: the request named a policy the group's stored one overrode. The body
    /// carries `"conflationConflict":true`.
    pub conflation_conflict: bool,
    /// The pop read a filtered group (PLAN_ROUTING.md §4): the body carries
    /// `"filtered":true`, and an empty answer is a 200 with that body, not a
    /// bodiless 204. An SDK that sent a `where` reads a missing key as a
    /// broker that does not filter, which would deliver everything.
    pub filtered: bool,
    /// The answer as stored records ([`ReqCtx::pop_frames`]): the whole HTTP
    /// body, its `QPF1` line included (2.12; `body` holds that line's JSON
    /// keys). See `RaftFacade`'s `render_pop_frames` for the layout.
    pub frames: Option<Vec<u8>>,
    /// 2.12: pays for the answer's bytes (`body` or `frames`) in the answers
    /// budget, when they are 16 KiB or more. The route hands it to hyper with
    /// the body ([`crate::membudget::charged`]), so it is released once the
    /// bytes are written.
    pub permit: Option<crate::membudget::Permit>,
    /// 2.12: an answer larger than one piece, streamed ([`ReqCtx::pop_pieces`]):
    /// `body` is empty and the answer is these pieces, in order.
    pub stream: Option<pop_stream::PopStream>,
}

/// An ack outcome: the rendered response body.
#[derive(Clone, Debug)]
pub struct AckOut {
    pub body: String,
}

/// What one raft group says of a partition of the tenant, by its id
/// ([`Rsm::partitions_at`]). It travels between nodes: a new variant goes
/// last.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum PartitionAt {
    /// It lives in the group that was asked.
    Here,
    /// A move left a copy of it here, or is bringing it: it lives in this
    /// group.
    Elsewhere(u32),
    /// The group does not have it.
    Unknown,
}

/// Which sub-cluster runs a connector ([`Rsm::connectors_at`]).
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(not(feature = "pg"), allow(dead_code))]
pub enum ConnectorHome {
    /// The one that holds this namespace (`""`: the tenant's default one).
    Namespace(String),
    /// The one that holds this queue.
    Queue(String),
}

/// Who can tell a connector's status, and what it said
/// ([`Rsm::connectors_at`]).
#[derive(Clone, Debug, PartialEq)]
#[cfg_attr(not(feature = "pg"), allow(dead_code))]
pub enum ConnectorAt {
    /// This node, as any node of its sub-cluster.
    Here,
    /// A node of another sub-cluster. `None`: it has no connector of that name
    /// (it reads the documents every few seconds).
    There(Option<serde_json::Value>),
    /// Another sub-cluster, and none of its nodes answered.
    NoAnswer,
}

/// A transaction bundle — `POST /api/v1/transaction` (Phase B): the raw body.
#[derive(Clone, Debug)]
pub struct TxnReq {
    pub raw: Vec<u8>,
}

/// A transaction outcome: the rendered response body (HTTP 200 either way).
#[derive(Clone, Debug)]
pub struct TxnOut {
    /// 200 for a commit and for a rollback verdict (`success:false`); 400/413
    /// for a body the wire refuses before anything is planned.
    pub status: u16,
    pub body: String,
    /// It committed (`success:true`): what `queen_process_transactions_total`
    /// counts as `committed`, without reading the body back.
    pub committed: bool,
}

impl TxnOut {
    /// How a transaction request ended, as its caller sees it: the `outcome`
    /// label of `queen_process_transactions_total`.
    pub fn outcome_of<E>(r: &Result<TxnOut, E>) -> crate::metrics::TxnOutcome {
        use crate::metrics::TxnOutcome;
        match r {
            Ok(o) if o.committed => TxnOutcome::Committed,
            Ok(o) if o.status == 200 => TxnOutcome::RolledBack,
            Ok(_) => TxnOutcome::Refused,
            Err(_) => TxnOutcome::Error,
        }
    }
}

/// A renew outcome: the rendered response body.
#[derive(Clone, Debug)]
pub struct RenewOut {
    pub body: String,
}

/// A DLQ-head outcome: the rendered head row, or `None` when the stream is empty.
#[derive(Clone, Debug)]
pub struct DlqHeadOut {
    pub body: Option<String>,
}

/// A depth outcome: pending count for the addressed scope.
#[derive(Clone, Copy, Debug)]
pub struct DepthOut {
    pub pending: i64,
}

/// `POST /api/v1/timers` (and the cancel route, as one `cancel` op): the ops
/// the HTTP edge already shaped (server-owned fields refused, `_messageId`
/// minted, the horizon and payload ceilings enforced), plus the AUTHENTICATED
/// subject, which is stamped on every scheduled frame and never read from an op
/// (025 §4.2). The receiver validates them exactly as 025's
/// `log_timers_apply_v1` does and answers a bad call with
/// [`RsmError::Rejected`] `{code: "timers_bad_request"}`, and a payload that is
/// not JSON with `{code: "timers_payload_not_json"}`.
#[derive(Clone, Debug)]
pub struct TimersReq {
    pub ops: Vec<serde_json::Value>,
    pub producer_sub: Option<String>,
}

/// The index-aligned per-op verdicts (025 §4.1), as the JSON objects the
/// handler wraps in `{"results": …}` (or answers alone, on the cancel route).
#[derive(Clone, Debug)]
pub struct TimersOut {
    pub results: Vec<serde_json::Value>,
}

/// `GET /api/v1/timers/:queue/*timerKey` — one key, with its payload.
#[derive(Clone, Debug)]
pub struct TimerPeekReq {
    pub queue: String,
    pub timer_key: String,
}

/// `GET /api/v1/timers/:queue` — the keyset list (`after` exclusive, `limit`
/// clamped to `[1, 1000]`).
#[derive(Clone, Debug)]
pub struct TimersListReq {
    pub queue: String,
    pub after: Option<String>,
    pub limit: i32,
}

/// `GET /api/v1/timers/:queue?mode=count&prefix=…` — the exact pending count
/// under one literal key prefix.
#[derive(Clone, Debug)]
pub struct TimersCountReq {
    pub queue: String,
    pub prefix: String,
}

/// `GET /api/v1/timers` — every queue's timers in one read: each queue's
/// first `per_queue` rows by timer key (clamped to `[1, 1000]`) and its count,
/// for the console's State page, which read them one queue at a time.
#[derive(Clone, Debug)]
pub struct TimersAllReq {
    pub per_queue: i32,
}

/// A timer read, rendered: the JSON body 025's read procedures return.
#[derive(Clone, Debug)]
pub struct TimerReadOut {
    pub body: String,
}

/// The remaining Queen HTTP surface as a transport-neutral request. Keeping
/// this at the facade boundary lets the Raft router serve the exact public
/// paths without giving handlers access to the ordered store or the planner.
#[derive(Clone, Debug)]
pub struct ApiReq {
    pub method: String,
    pub path: String,
    pub query: Option<String>,
    pub body: Vec<u8>,
}

#[derive(Clone, Debug)]
pub struct ApiOut {
    pub status: u16,
    pub body: String,
    pub content_type: &'static str,
    /// 2.12: pays for a large body in the answers budget until hyper wrote it
    /// ([`answer_permit`]).
    pub permit: Option<std::sync::Arc<crate::membudget::Permit>>,
    /// An answer joined from several sub-clusters that does not have all of
    /// them: the ones it lacks, as far as this node knows their numbers and the
    /// caller may see them ([`ReqCtx::sees_sub_clusters`]). `None`: nothing is
    /// missing.
    pub missing: Option<Vec<usize>>,
    /// Of a part of a list ([`ReqCtx::part_of_list`]): which namespaces it has,
    /// and where the others live as far as this group knows. `None` from a node
    /// of a release before 2026-12-28.
    pub lives: Option<Vec<crate::rsm::lives::Lives>>,
}

/// Replicated control-plane values needed before the raft router starts
/// accepting traffic. The RAM switches and ephemeral rings are caches of this
/// state, never a second authority.
#[derive(Clone, Debug)]
pub struct RsmBootstrap {
    /// Fatal durable-state read failure discovered before the listener opens.
    /// The composition root refuses boot instead of silently using defaults.
    pub startup_error: Option<String>,
    pub kv_enabled: bool,
    pub timers_schedule_enabled: bool,
    pub timers_fire_enabled: bool,
    pub ephemeral_enabled: bool,
    pub ephemeral_configs: Vec<(String, String, serde_json::Value)>,
    /// Durable grants restored before the HTTP listener opens.  KV tuples also
    /// carry what the tenant holds in this group at this checkpoint (rows,
    /// bytes, timers: what the grant limits, as [`KvUsage`] counts it), which
    /// seeds the admission gate's measurement.
    pub kv_grants: Vec<(String, crate::rsm::effect::QuotaGrant, i64, i64, i64)>,
    pub ephemeral_grants: Vec<(String, crate::rsm::effect::QuotaGrant)>,
}

impl Default for RsmBootstrap {
    fn default() -> Self {
        Self {
            startup_error: None,
            kv_enabled: true,
            timers_schedule_enabled: true,
            timers_fire_enabled: true,
            ephemeral_enabled: true,
            ephemeral_configs: Vec::new(),
            kv_grants: Vec::new(),
            ephemeral_grants: Vec::new(),
        }
    }
}

impl ApiOut {
    pub fn json(status: u16, body: impl Into<String>) -> Self {
        ApiOut {
            status,
            body: body.into(),
            content_type: "application/json",
            permit: None,
            missing: None,
            lives: None,
        }
    }
}

// ---------------------------------------------------------------------------
// KV (024, WP-2.2).
// ---------------------------------------------------------------------------

/// A KV call — `POST /api/v1/kv` and the three path routes — as the HTTP layer
/// hands it over: the op array, exactly as `kv_apply_v1` would have received
/// it. The tenant is on the [`ReqCtx`] and is never read from an op (024 §6.1
/// point 6).
#[derive(Clone, Debug)]
pub struct KvReq {
    pub ops: Vec<serde_json::Value>,
}

/// The answer to a KV call: one element per op, index-aligned, in 024's
/// shapes (§6.4).
#[derive(Clone, Debug)]
pub struct KvOut {
    pub results: Vec<serde_json::Value>,
}

/// The console's page read (`POST /api/v1/resources/kv/list`,
/// `kv_list_v1`): every field already resolved by the HTTP layer except the
/// limit, which the store side clamps (its one home).
#[derive(Clone, Debug)]
pub struct KvListReq {
    pub namespace: String,
    pub prefix: String,
    /// The exclusive cursor; `None` (or empty) for the first page.
    pub after: Option<String>,
    pub limit: Option<i64>,
    pub keys_only: bool,
    pub include_expired: bool,
}

/// Why a KV call did not produce an answer array.
#[derive(Clone, Debug)]
pub enum KvFailure {
    /// 024's shape and size refusals: `status` 400 (SQLSTATE 22023) or 413
    /// (22001), `reason` the SP's stable MESSAGE (`kv_bad_namespace`, …),
    /// `detail` its DETAIL (it names only what the caller sent).
    Invalid {
        status: u16,
        reason: String,
        detail: String,
    },
    /// A write that lost its precondition with `"required": true` (024's
    /// 23514): nothing was written, and the answer is a 200 built from this
    /// DETAIL JSON (cut at 4096 characters like the SP's).
    Precondition { detail: String },
    /// An op the cluster cannot take YET (D20): it was minted at a catalogue
    /// version above the cluster's, so a member still runs a release that
    /// cannot decode it. Nothing ran. 503 with this `reason`, retryable: the
    /// version rises by itself when the last member is upgraded.
    NotYet { reason: String, detail: String },
    /// Anything the facade itself answers (retry, no leader, timeout, …).
    Rsm(RsmError),
}

/// A node of one raft group asked about another: 404 `no_such_group`.
pub(crate) fn no_such_group(group: usize) -> ApiOut {
    ApiOut::json(
        404,
        serde_json::json!({
            "ok": false,
            "code": "no_such_group",
            "error": format!("this node runs one raft group: it has no group {group}"),
        })
        .to_string(),
    )
}

/// The write behind [`Rsm::raft_probe`]: one KV row of the probe's own
/// tenant, through `r`, kept ten minutes. `{"applied": true}` once it
/// committed; a refusal or a write that did not apply answers 503.
pub(crate) async fn probe_through<R: Rsm + ?Sized>(r: &R, ctx: ReqCtx) -> Result<ApiOut, RsmError> {
    let ctx = ReqCtx::new(crate::config::PROBE_TENANT, ctx.deadline);
    let at = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0);
    let op = serde_json::json!({
        "op": "put",
        "ns": crate::namespaces::PROBE_KV_NS,
        "key": "probe",
        "value": at,
        "ttlSeconds": 600,
    });
    let refused = |code: &str, error: String| {
        ApiOut::json(
            503,
            serde_json::json!({"applied": false, "code": code, "error": error}).to_string(),
        )
    };
    match r.kv(ctx, KvReq { ops: vec![op] }).await {
        Ok(out) => {
            let applied = out
                .results
                .first()
                .and_then(|v| v.get("applied"))
                .and_then(serde_json::Value::as_bool)
                .unwrap_or(false);
            if applied {
                Ok(ApiOut::json(200, r#"{"applied":true}"#))
            } else {
                Ok(refused(
                    "not_applied",
                    "the probe's write did not apply".into(),
                ))
            }
        }
        Err(KvFailure::Rsm(e)) => Err(e),
        Err(KvFailure::Invalid { reason, detail, .. }) => {
            Ok(refused("invalid", format!("{reason}: {detail}")))
        }
        Err(KvFailure::Precondition { detail }) => Ok(refused("precondition", detail)),
        Err(KvFailure::NotYet { reason, detail }) => {
            Ok(refused("not_yet", format!("{reason}: {detail}")))
        }
    }
}

// ---------------------------------------------------------------------------
// Health (§14.1).
// ---------------------------------------------------------------------------

/// The `raft` block `/health` adds in raft mode (§14.1). Node-local; the values
/// come from the replicator once it exists (WP-1.6/3.x).
#[derive(Clone, Debug)]
pub struct RaftHealth {
    pub role: String,
    pub leader_known: bool,
    pub term: u64,
    pub applied: u64,
    pub commit: u64,
    pub lag_ms: u64,
    /// How long ago (ms) the leader this node follows, or this node when it
    /// leads, last heard from a majority of the voters
    /// ([`crate::rsm::replicator::ClusterMembers::quorum_ack_age`]). `None`
    /// while that is not known: no append has reached this node yet.
    pub quorum_ack_ms: Option<u64>,
    /// Whether the state machine is wired and serving (false under the phase-1
    /// stub). Distinct from process liveness: the broker is up and answers
    /// `/health`, but the message path is not yet on the RSM.
    pub storage_ready: bool,
    /// The openraft replicator's apply record, `{"skipped": [...], "failure":
    /// {...}|null}`: the entries this node stepped over (an operator's
    /// `QUEEN_RAFT_APPLY_SKIP`) and the entry that stopped apply here, with
    /// the exact setting that steps over it. `None` without one.
    pub apply: Option<serde_json::Value>,
    /// The committed cluster version (§12.8, D20): the highest effect
    /// catalogue version the leader writes (`clusterVersion`). `None` without
    /// a state machine.
    pub cluster_version: Option<u32>,
    /// The highest catalogue version this node reads (`kinds`): what it tells
    /// the leader the cluster version may rise to.
    pub kinds: Option<u32>,
    /// The cluster link ([`crate::rsm::link`]), `{"role":"standby", ...}`:
    /// present on a cluster that is or was a standby, and on a node that has
    /// a source configured. `None` on every other node, so an ordinary
    /// cluster's `/health` is what it always was.
    pub link: Option<serde_json::Value>,
}

impl RaftHealth {
    /// Render the `raft` object exactly as `/health` embeds it.
    pub fn to_json(&self) -> String {
        let apply = match &self.apply {
            Some(a) => format!(",\"apply\":{a}"),
            None => String::new(),
        };
        let mut versions = String::new();
        if let Some(v) = self.cluster_version {
            versions.push_str(&format!(",\"clusterVersion\":{v}"));
        }
        if let Some(k) = self.kinds {
            versions.push_str(&format!(",\"kinds\":{k}"));
        }
        let link = match &self.link {
            Some(l) => format!(",\"link\":{l}"),
            None => String::new(),
        };
        let quorum = match self.quorum_ack_ms {
            Some(ms) => ms.to_string(),
            None => "null".to_string(),
        };
        format!(
            "{{\"role\":\"{}\",\"leader\":{},\"term\":{},\"applied\":{},\"commit\":{},\"lag\":{},\"quorumAckMs\":{quorum},\"storageReady\":{}{versions}{apply}{link}}}",
            self.role, self.leader_known, self.term, self.applied, self.commit, self.lag_ms, self.storage_ready
        )
    }

    /// Whether `/health` should answer `200 healthy` (§14.1): a leader is
    /// known, the apply lag is under the ready threshold, and that leader
    /// heard from a majority of the voters within `ready_quorum_ms`. A node
    /// that lost its quorum keeps the id of the last leader it knew, so the
    /// first test alone would hold forever; `ready_quorum_ms` 0 leaves the
    /// third one out. In phase 1 there is no consensus to gate on, so the
    /// stub reports ready.
    pub fn ready(&self, ready_lag_ms: u64, ready_quorum_ms: u64) -> bool {
        self.leader_known
            && self.lag_ms <= ready_lag_ms
            && (ready_quorum_ms == 0 || self.quorum_ack_ms.is_some_and(|ms| ms <= ready_quorum_ms))
    }
}

// ---------------------------------------------------------------------------
// The facade trait.
// ---------------------------------------------------------------------------

/// The storage seam the receiver calls in raft mode. One method per message-path
/// operation the receiver routes in WP-1.7 (push, the three pop variants, ack,
/// renew, dlq-head, the long-poll pending probe, depth). Every mutating call is
/// async, carries a [`Deadline`] (I15), and answers with a typed [`RsmError`].
///
/// `#[async_trait]` boxes the returned futures so the facade can live behind an
/// `Arc<dyn Rsm>` (the same pattern as the `Replicator` seam), which is what the
/// builder hook returns.
/// Where a client request is served (a raft cluster forwards a follower's
/// requests to the leader).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Route {
    /// Here: this node leads (or runs alone).
    Local,
    /// At the leader's client API (`host:port`).
    Leader(String),
    /// Nowhere yet: no leader is known (an election is running).
    NoLeader,
}

#[async_trait]
pub trait Rsm: Send + Sync {
    /// Values restored from the applied state before the HTTP listener opens.
    fn bootstrap(&self) -> RsmBootstrap {
        RsmBootstrap::default()
    }

    /// Where a client request is served right now.
    fn route(&self) -> Route {
        Route::Local
    }

    /// Where a request served only by the leader's consumption engine goes,
    /// whether or not followers serve their own clients: the leader serves it,
    /// a follower forwards it there. Only a stream claim needs this today: a
    /// claim leases partitions in the engine, and every lease lives on the
    /// leader; a pop or a cycle is a command, prepared on any node.
    fn leader_route(&self) -> Route {
        self.route()
    }

    /// The node that leads this group, when another one does: where a node of
    /// several groups sends what only the leader serves, once it has read
    /// which group the call is for ([`Rsm::leader_route`] is asked before).
    fn at_leader(&self) -> Option<Arc<dyn Rsm>> {
        None
    }

    /// The memory guard's level on this node ([`crate::memguard::level`]; a
    /// facade test's probe where one is set): a pop that asks to wait does
    /// not wait at the hard level (`handlers::raft::pop_skips_wait`).
    fn memory_level(&self) -> u8 {
        crate::memguard::level()
    }

    /// Where a feed read of `tenant` that reached this node goes when its
    /// caller cannot follow a 421 to the followers (it asked to be relayed,
    /// `x-queen-feed-relay`: the proxy does): the HTTP addresses of the
    /// followers, when this node leads the tenant's raft group of a cluster
    /// and the leader does not serve the feed itself. Empty: the read is
    /// served here, or answered as `POST /api/v1/feed` answers it.
    fn feed_followers(&self, _tenant: &str) -> Vec<String> {
        Vec::new()
    }
    /// `POST /api/v1/push`.
    async fn push(&self, ctx: ReqCtx, req: PushReq) -> Result<PushOut, RsmError>;

    /// `POST /api/v1/push` for an in-process caller (the Kafka facade): the
    /// same admission, the same commands and the same per-item answers, minus
    /// the JSON body on the way in and the rendered answer on the way out.
    /// `Unsupported` where it is not served; the caller then takes the route.
    async fn push_records(
        &self,
        _ctx: ReqCtx,
        _items: Vec<RecordPush>,
    ) -> Result<Vec<RecordPushed>, RsmError> {
        Err(RsmError::Unsupported)
    }

    /// `POST /api/v1/fetch` for the Kafka facade: the same read and the same
    /// long poll (`max_wait_ms`, `min_bytes`), answered as records rather than
    /// rendered JSON, holding its share of the answers budget until the
    /// caller drops it ([`RecordsHeld`]). No room in the budget is not an
    /// error here: the read waits up to `max_wait_ms` (100 ms to 30 s) and
    /// answers what fitted, possibly nothing ([`RecordsHeld::no_room`]).
    /// `Unsupported` where it is not served.
    async fn fetch_records(
        &self,
        _ctx: ReqCtx,
        _entries: Vec<RecordFetch>,
        _max_wait_ms: u64,
        _min_bytes: usize,
    ) -> Result<RecordsHeld, RsmError> {
        Err(RsmError::Unsupported)
    }

    /// [`Rsm::fetch_records`] for a caller that keeps each record's
    /// transaction id (the in-process S3 sink): the same read, bounds, long
    /// poll and decryption, with [`RecordRead::txn`] set to what the JSON
    /// route renders as `transactionId`. `Unsupported` where it is not served.
    async fn fetch_log(
        &self,
        _ctx: ReqCtx,
        _entries: Vec<RecordFetch>,
        _max_wait_ms: u64,
        _min_bytes: usize,
    ) -> Result<Vec<RecordsFetched>, RsmError> {
        Err(RsmError::Unsupported)
    }

    /// `POST /api/v1/partitions/changed` for an in-process caller (the S3
    /// sink): the same pages, cursors and `safeTime`, answered as typed rows
    /// rather than rendered JSON. `Unsupported` where it is not served.
    async fn partitions_changed(
        &self,
        _ctx: ReqCtx,
        _asks: Vec<ChangedAsk>,
    ) -> Result<PartitionsChanged, RsmError> {
        Err(RsmError::Unsupported)
    }
    /// `GET /api/v1/pop/queue/:queue` (wildcard over the queue's partitions).
    async fn pop_wildcard(&self, ctx: ReqCtx, req: PopReq) -> Result<PopOut, RsmError>;
    /// `GET /api/v1/pop/queue/:queue/partition/:partition` (pinned).
    async fn pop_pinned(&self, ctx: ReqCtx, req: PopPinnedReq) -> Result<PopOut, RsmError>;
    /// `GET /api/v1/pop` (namespace/task discovery).
    async fn pop_discover(&self, ctx: ReqCtx, req: PopDiscoverReq) -> Result<PopOut, RsmError>;
    /// `POST /api/v1/ack` and `POST /api/v1/ack/batch`.
    async fn ack(&self, ctx: ReqCtx, req: AckReq) -> Result<AckOut, RsmError>;
    /// `POST /api/v1/lease/:leaseId/extend`.
    async fn renew(&self, ctx: ReqCtx, req: RenewReq) -> Result<RenewOut, RsmError>;
    /// `POST /api/v1/transaction` (Phase B): push + ack all-or-nothing.
    async fn transaction(&self, ctx: ReqCtx, req: TxnReq) -> Result<TxnOut, RsmError>;
    /// The head of a group's DLQ stream, read on the ack path.
    async fn dlq_head(&self, ctx: ReqCtx, req: DlqHeadReq) -> Result<DlqHeadOut, RsmError>;
    /// A cheap indexed pending probe for the long-poll gate (§9.5). A local
    /// stale read on a follower; never parks by itself.
    async fn has_pending(&self, ctx: ReqCtx, req: PendingReq) -> Result<bool, RsmError>;
    /// Queue depth (pending count) for the addressed scope.
    async fn depth(&self, ctx: ReqCtx, req: DepthReq) -> Result<DepthOut, RsmError>;

    /// A KV call (024 `kv_apply_v1`, HTTP surface: `getPrefix` allowed, the
    /// HTTP budgets). The default is the un-ported answer, so a facade that
    /// does not serve KV needs no code for it.
    async fn kv(&self, _ctx: ReqCtx, _req: KvReq) -> Result<KvOut, KvFailure> {
        Err(KvFailure::Rsm(RsmError::Unsupported))
    }

    /// [`Rsm::kv`] for an answer that goes straight to an HTTP client: stored
    /// values may come back as raw text inside the results, which only
    /// `planner::kv::to_json_spliced` prints correctly. Never for a caller
    /// that reads the values itself. The default is [`Rsm::kv`].
    async fn kv_raw(&self, ctx: ReqCtx, req: KvReq) -> Result<KvOut, KvFailure> {
        self.kv(ctx, req).await
    }

    /// The console's page of one namespace (`kv_list_v1`): the JSON object
    /// `{rows, truncated, nextAfter, bytes}`, rendered.
    async fn kv_list(&self, _ctx: ReqCtx, _req: KvListReq) -> Result<String, KvFailure> {
        Err(KvFailure::Rsm(RsmError::Unsupported))
    }

    /// The console's namespace selector (`kv_namespaces_v1`): the JSON array
    /// `[{namespace, keys}]`, rendered.
    async fn kv_namespaces(&self, _ctx: ReqCtx) -> Result<String, KvFailure> {
        Err(KvFailure::Rsm(RsmError::Unsupported))
    }

    /// How much the tenant holds now, in every sub-cluster it has a namespace
    /// in: KV rows that have not expired, the bytes of their values, pending
    /// timers. It covers every write that was answered before the call,
    /// through any node. The store keeps no such counts, so this walks the
    /// tenant's rows: the quota gate asks for it (`handlers/kv_control.rs`),
    /// and only for a tenant with a limit.
    async fn kv_usage(&self, _ctx: ReqCtx, _caps: KvCaps) -> Result<KvUsage, RsmError> {
        Err(RsmError::Unsupported)
    }

    /// A membership change of raft group `group` alone (`?group=g` on the
    /// membership routes): the group router's, on a node of several groups.
    /// The default is the whole node's change.
    async fn raft_change_group_membership(
        &self,
        ctx: ReqCtx,
        _group: usize,
        change: crate::rsm::replicator::MembershipChange,
    ) -> Result<ApiOut, RsmError> {
        self.raft_change_membership(ctx, change).await
    }

    /// The membership of raft group `group` alone (`GET
    /// /api/v1/system/raft/membership?group=g`), in the shape of a node of
    /// one group: what the operator reads of a sub-cluster, or of the
    /// catalog ([`crate::namespaces::CATALOG_GROUP`]). The default, a node
    /// of one group, answers for group 0 and has no other: a catalog asked
    /// of it must not be taken for its own group.
    async fn raft_group_membership(&self, ctx: ReqCtx, group: usize) -> Result<ApiOut, RsmError> {
        if group != 0 {
            return Ok(no_such_group(group));
        }
        self.raft_membership(ctx).await
    }

    /// One write committed through raft group `group` (`PUT
    /// /api/v1/system/raft/probe?group=g`; `None`: the node's own): what
    /// proves a group commits before the operator stops one of its pods. The
    /// default writes through this facade, in the probe's own tenant
    /// ([`crate::config::PROBE_TENANT`]), which no namespace and no client
    /// has, so the write lands where it is sent.
    async fn raft_probe(&self, ctx: ReqCtx, group: Option<usize>) -> Result<ApiOut, RsmError> {
        if let Some(g) = group.filter(|g| *g != 0) {
            return Ok(no_such_group(g));
        }
        probe_through(self, ctx).await
    }

    /// Write one row of the tenant's namespace catalog on this raft group
    /// (`crate::namespaces`, [`crate::rsm::planner::catalog::CatalogOp`]):
    /// the group router's, when it places a namespace or a queue. `Ok` once
    /// the row is committed (or was already there, the same).
    async fn catalog_change(
        &self,
        _ctx: ReqCtx,
        _op: crate::rsm::planner::catalog::CatalogOp,
    ) -> Result<(), RsmError> {
        Err(RsmError::Unsupported)
    }

    /// A call to the catalog group (PLAN_GROUPS_AND_MOVES.md, part 1): a
    /// node's report, the rows since a version, a conditional write.
    async fn cluster(
        &self,
        _ctx: ReqCtx,
        _req: crate::rsm::catalog::ClusterReq,
    ) -> Result<crate::rsm::catalog::ClusterOut, RsmError> {
        Err(RsmError::Unsupported)
    }

    /// The node reports this catalog member holds; `None` where this is not
    /// a local catalog group.
    fn cluster_reports(&self) -> Option<Arc<crate::rsm::catalog::Reports>> {
        None
    }

    /// Whether this group holds every namespace until its node has checked
    /// the catalog's moves (rule 4; local groups only).
    fn restore_held(&self) -> bool {
        false
    }

    /// The check is done: the hold is over.
    fn release_restore_hold(&self) {}

    /// As this node starts, `copy` being the catalog as the node saved it:
    /// from now on it does not serve the namespaces that another sub-cluster
    /// may have taken back while the node was down
    /// ([`crate::rsm::catalog::TakeBackRow`]), until the catalog has answered
    /// it ([`Rsm::take_backs_left`]; local groups only).
    fn wait_for_take_backs(&self, _copy: &crate::rsm::catalog::CatalogCopy) {}

    /// The catalog has answered this node, and `copy` is what it says: the
    /// take-backs from this group that the group's own rows do not know yet.
    /// The node serves none of those namespaces from now on, and again all the
    /// others that waited for this answer (local groups only).
    fn take_backs_left(
        &self,
        _copy: &crate::rsm::catalog::CatalogCopy,
    ) -> Vec<crate::rsm::catalog::TakeBackRow> {
        Vec::new()
    }

    /// Whether this node waits for the catalog before it serves some namespace
    /// ([`Rsm::wait_for_take_backs`]; local groups only).
    fn waits_for_take_backs(&self) -> bool {
        false
    }

    /// How many namespaces are arriving, frozen and moved in this group
    /// (local groups only).
    fn owner_counts(&self) -> [(&'static str, u64); 3] {
        [("arriving", 0), ("frozen", 0), ("moved", 0)]
    }

    /// How often the namespace guard's backstop refused an effect in this
    /// group since the process began (local groups only).
    fn backstop_hits(&self) -> u64 {
        0
    }

    /// Each namespace this group holds, with its size and the messages ever
    /// pushed to it (the node report's loads; local groups only).
    fn namespace_loads(&self) -> Vec<crate::rsm::catalog::NsLoad> {
        Vec::new()
    }

    /// A namespace move's call to this group (`crate::rsm::moving`): a read
    /// of the source, or one of the move's commands.
    async fn moving(
        &self,
        _ctx: ReqCtx,
        _req: crate::rsm::moving::MoveReq,
    ) -> Result<crate::rsm::moving::MoveOut, RsmError> {
        Err(RsmError::Unsupported)
    }

    /// Whether this group has each partition of `pids`, in their order, with
    /// everything committed until now: what the group router asks for a
    /// partition that the group its id or its lease names does not have. No
    /// catalog says where a partition is.
    async fn partitions_at(
        &self,
        _ctx: ReqCtx,
        _pids: Vec<u64>,
    ) -> Result<Vec<PartitionAt>, RsmError> {
        Err(RsmError::Unsupported)
    }

    /// `POST /api/v1/timers` and the cancel route (WP-2.3): schedule,
    /// reschedule and cancel in ONE command (025 `log_timers_apply_v1`). The
    /// default is the phase-1 answer, so a facade without timers says so.
    async fn timers_apply(&self, _ctx: ReqCtx, _req: TimersReq) -> Result<TimersOut, RsmError> {
        Err(RsmError::Unsupported)
    }
    /// `GET /api/v1/timers/:queue/*timerKey` (025 `log_timers_peek_v1`).
    async fn timer_peek(&self, _ctx: ReqCtx, _req: TimerPeekReq) -> Result<TimerReadOut, RsmError> {
        Err(RsmError::Unsupported)
    }
    /// `GET /api/v1/timers/:queue` (025 `log_timers_list_v1`).
    async fn timers_list(
        &self,
        _ctx: ReqCtx,
        _req: TimersListReq,
    ) -> Result<TimerReadOut, RsmError> {
        Err(RsmError::Unsupported)
    }
    /// `GET /api/v1/timers/:queue?mode=count` (025 `log_timers_count_v1`).
    async fn timers_count(
        &self,
        _ctx: ReqCtx,
        _req: TimersCountReq,
    ) -> Result<TimerReadOut, RsmError> {
        Err(RsmError::Unsupported)
    }
    /// `GET /api/v1/timers`: every queue's timers of the tenant in one read.
    async fn timers_list_all(
        &self,
        _ctx: ReqCtx,
        _req: TimersAllReq,
    ) -> Result<TimerReadOut, RsmError> {
        Err(RsmError::Unsupported)
    }

    /// Phase-2 admin/read/streams surface. Implementations return the final
    /// wire status/body.
    async fn api(&self, _ctx: ReqCtx, _req: ApiReq) -> Result<ApiOut, RsmError> {
        Err(RsmError::Unsupported)
    }

    /// `GET /api/v1/system/raft/membership`: the Raft membership as the leader sees
    /// it — voters, learners, addresses, the leader, each member's matched
    /// index, lag and last acknowledgement. Cluster-wide, never tenant-scoped.
    /// The default: no Raft membership behind this facade.
    async fn raft_membership(&self, _ctx: ReqCtx) -> Result<ApiOut, RsmError> {
        Err(RsmError::Unsupported)
    }

    /// The operator's membership changes (`POST .../learners`,
    /// `POST .../promote`, `PUT .../voters`, `DELETE .../members/:id`):
    /// checked and made on the leader, answered with the membership they left
    /// (`replicator/raft/admin.rs`). The default: none behind this facade.
    async fn raft_change_membership(
        &self,
        _ctx: ReqCtx,
        _change: crate::rsm::replicator::MembershipChange,
    ) -> Result<ApiOut, RsmError> {
        Err(RsmError::Unsupported)
    }

    /// The `/health` raft block (§14.1). Cheap and non-async: a node-local read.
    fn health(&self) -> RaftHealth;

    /// Whether this node leads the raft group that serves `tenant`, now, under
    /// openraft's leader lease: a cheap read for a per-request decision (the
    /// Kafka facade pipelines its produce only where the push is planned,
    /// [`OrderedPush`], answers Metadata, Fetch, ListOffsets and the
    /// coordinator as the leader only where this holds, and drops its groups
    /// and open transactions when it stops holding).
    fn leads(&self, _tenant: &str) -> bool {
        false
    }

    /// The raft node that leads the group serving `tenant`, when this node
    /// follows it and knows it: where a client's produce is relayed to by
    /// the Kafka facade of a follower.
    fn leader_node(&self, _tenant: &str) -> Option<u64> {
        None
    }

    /// The node that leads this raft group now, as this node knows it: its
    /// own id when it leads. What the group router puts in an answer's
    /// `x-queen-group-leader` header (`groups::served`), so it is read on
    /// every request: a role read, nothing more. `None`: not known (an
    /// election), or not one raft group of this node (a remote group, whose
    /// members answer for it).
    fn group_leader(&self) -> Option<u64> {
        None
    }

    /// Node-local Raft/store metric families appended to the ordinary process
    /// exporter.  Kept on the facade seam so the HTTP layer never reaches into
    /// a concrete storage implementation.
    fn prometheus(&self) -> String {
        String::new()
    }

    /// Dead letters per `(tenant, queue)`, exported by the LEADER only: the
    /// figure is replicated state, and one series per queue keeps the alert
    /// rules' `sum by (queue)` exact. Empty elsewhere.
    fn dlq_depth_by_queue(&self) -> Vec<(String, String, i64)> {
        Vec::new()
    }

    /// The timers past their due time that have not fired, exported by the
    /// LEADER only, as the dead letters are: next to nothing while they fire,
    /// the whole backlog while an operator holds them back
    /// (`crate::switches`, `timersFire`). Those of a copy that a move brings
    /// in or left here are the other sub-cluster's to count. Zero elsewhere.
    fn timers_due(&self) -> TimersDue {
        TimersDue::default()
    }

    /// The notifier long-poll pops park on (§9.5). The apply thread wakes it
    /// after applying `Append`s and cursor releases; the receiver parks a
    /// waiting pop on it. `None` when the facade has no notifier yet (the stub
    /// never has messages to wake for).
    fn notifier(&self) -> Option<&Arc<Notifier>> {
        None
    }

    /// The cluster's dashboard id (`rsm::dashboard::cluster_id`): the same
    /// on every node of one cluster. `None` when the facade has no replicator.
    fn cluster_id(&self) -> Option<String> {
        None
    }

    /// On the way out (SIGTERM): where this node leads, it hands leadership to
    /// a caught-up peer, so the cluster does not wait out an election timeout.
    /// Bounded by `wait`. Nothing to do without a cluster.
    async fn hand_off_leadership(&self, _wait: std::time::Duration) {}

    /// On the way out (SIGTERM), after HTTP/Kafka/S3/PG drain and leadership
    /// hand-off: explicitly stop consensus, close the log writer, and join the
    /// apply thread so the final LMDB checkpoint is flushed durably BEFORE the
    /// process runtime exits (even if background tasks still hold an `Arc`).
    async fn shutdown_storage(&self) {}

    /// Who is in the cluster and when the raft leader last heard from each
    /// member, as this node knows it (`GET /api/v1/raft/liveness`). The
    /// ephemeral placement is computed over it. `None`: no replicator.
    fn members(&self) -> Option<crate::rsm::replicator::ClusterMembers> {
        None
    }

    /// The ephemeral control rows as THIS node has applied them: the switch,
    /// the declarations, the grants. Read every second by every node, so a
    /// `configure`, `delete`, switch or grant served by another node reaches
    /// this one's RAM. `None`: nothing stored to read.
    fn ephemeral_control(&self) -> Option<EphControl> {
        None
    }

    /// The KV and timer control rows as THIS node has applied them: the three
    /// switches and the limits. Read every second by every node, so a switch
    /// or a limit set through another node holds on this one too. It reads
    /// these rows only, never the KV rows. `None`: nothing stored to read.
    fn kv_control(&self) -> Option<KvControl> {
        None
    }

    /// Every grant and switch of this node's group, with every change the group
    /// has taken until now (`rsm/limits.rs`). A report compares them with the
    /// cluster's catalog.
    async fn limits(&self) -> Result<Vec<crate::rsm::limits::Limit>, RsmError> {
        Err(RsmError::Unsupported)
    }

    /// Write grants and switches that the catalog has into this node's group,
    /// each where it is later than what is in place there.
    async fn put_limits(
        &self,
        _ctx: ReqCtx,
        _limits: Vec<crate::rsm::limits::Limit>,
    ) -> Result<(), RsmError> {
        Err(RsmError::Unsupported)
    }

    /// When ephemeral queue `queue` (or explicit `namespace`) of `tenant`
    /// lives in a different sub-cluster than this node's own, the HTTP base
    /// URLs of that sub-cluster's nodes to relay to; `None` when this node's
    /// sub-cluster owns it (or single-group mode).
    async fn ephemeral_sub_cluster_addrs(
        &self,
        _tenant: &str,
        _queue: &str,
        _namespace: Option<&str>,
    ) -> Option<Vec<String>> {
        None
    }

    /// Whether THIS node's sub-cluster serves ephemeral queue `queue` (or
    /// explicit `namespace`) of `tenant` now, by its own owner rows: what a
    /// request meets that a router sent here on a catalog copy older than a
    /// move (copies are read again every 10 s). Its rings are node memory
    /// outside the log, so nothing else stops them taking a push the
    /// namespace's new home never sees. [`EphHome::Here`] when nothing of the
    /// tenant moves here (or without sub-clusters).
    fn ephemeral_home(&self, _tenant: &str, _queue: &str, _namespace: Option<&str>) -> EphHome {
        EphHome::Here
    }

    /// Where ephemeral queue `queue` lives, when it is declared in a namespace
    /// of another sub-cluster than this node's: asked for a request that
    /// another sub-cluster relayed here without naming a namespace, and that
    /// this one's own rows ([`Rsm::ephemeral_home`]) would serve. A group's rows
    /// know the queues declared in it and no other, and the node that relayed
    /// it went by a catalog copy that can be older than the declaration. So
    /// the tenant's catalog is asked, as it is now. `None`: serve it here.
    async fn ephemeral_declared_elsewhere(
        &self,
        _tenant: &str,
        _queue: &str,
    ) -> Option<crate::namespaces::WrongGroup> {
        None
    }

    /// What a refusal named of a namespace's home ([`EphHome::Elsewhere`]), or
    /// of a declared queue's ([`Rsm::ephemeral_declared_elsewhere`]):
    /// this node's catalog copy takes it, so its next ephemeral request goes
    /// there (an older placement never replaces a newer one). Nothing to
    /// learn without sub-clusters.
    fn learn_placement(&self, _tenant: &str, _at: &crate::namespaces::WrongGroup) {}

    /// Whether THIS node runs the sub-cluster / raft group that owns
    /// `namespace` of `tenant` (`""` = the tenant's default namespace).
    /// Single-group facades always answer `true`; `GroupRouter` answers
    /// whether the owning group is local to this node, so in-process
    /// connectors (`pg_inproc`) run only on the sub-cluster whose data they
    /// touch.
    async fn owns_namespace(&self, _tenant: &str, _namespace: &str) -> bool {
        true
    }

    /// Whether THIS node runs the sub-cluster / raft group that owns `queue`
    /// of `tenant`. Single-group facades always answer `true`; `GroupRouter`
    /// checks whether `queue`'s owning group is local to this node.
    async fn owns_queue(&self, _tenant: &str, _queue: &str) -> bool {
        true
    }

    /// Who can tell the status of each of these connectors of `ctx`'s tenant,
    /// in their order: this node, or the sub-cluster that runs it, which is
    /// asked here. Single-group facades run every connector themselves.
    async fn connectors_at(
        &self,
        _ctx: ReqCtx,
        asks: Vec<(ConnectorHome, String)>,
    ) -> Vec<ConnectorAt> {
        asks.iter().map(|_| ConnectorAt::Here).collect()
    }

    /// What the node that answers for this group says of each of these
    /// connectors of `ctx`'s tenant, in their order. `None`: it has none of
    /// that name.
    async fn connector_statuses(
        &self,
        ctx: ReqCtx,
        names: Vec<String>,
    ) -> Result<Vec<Option<serde_json::Value>>, RsmError> {
        #[cfg(feature = "pg")]
        let status = |name: &String| crate::pg_inproc::status_of(&ctx.tenant, name);
        #[cfg(not(feature = "pg"))]
        let status = |_: &String| {
            let _ = &ctx;
            None
        };
        Ok(names.iter().map(status).collect())
    }

    /// The declared namespace of `queue` for `tenant` (`""` = the default
    /// namespace). Reads the queue's committed config when the queue exists on
    /// its owning group (and falls back to the tenant catalog when absent).
    async fn queue_namespace(&self, _tenant: &str, _queue: &str) -> String {
        String::new()
    }

    /// This node's sub-cluster number when running as part of a multi-group /
    /// multi-sub-cluster deployment with a single local group, `None` in
    /// single-group mode.
    fn sub_cluster_id(&self) -> Option<usize> {
        None
    }

    /// Whether this node's local data group is currently an unpromoted DR
    /// standby (`Role::Standby`). Used to skip write-side background loops
    /// while replaying a source cluster.
    fn is_standby(&self) -> bool {
        false
    }

    /// Snapshot of every sub-cluster's Kafka brokers and Raft leaders
    /// (`GroupRouter` in sub-cluster mode only; `None` in single-group mode).
    fn kafka_topology(&self, _tenant: &str) -> Option<KafkaTopology> {
        None
    }

    /// Refresh unknown remote sub-cluster Raft leaders in the cluster view so
    /// Kafka `Metadata` learns them without waiting for the next catalog
    /// report interval.
    async fn refresh_kafka_leaders(&self, _tenant: &str) {}

    /// HTTP base URLs of sub-cluster 0's nodes (leader first when known), used
    /// by non-coordinator sub-clusters to forward transactional Produce
    /// records to sub-cluster 0's transaction coordinator.
    fn kafka_coordinator_http_addrs(&self) -> Vec<String> {
        Vec::new()
    }

    /// Ensure the fixed Kafka hash-bucket namespace (`kafka-<bucket>`) is
    /// placed in `tenant`'s catalog once across active sub-clusters, returning
    /// `Some((namespace, sub_cluster))` when sub-cluster namespaces are active.
    async fn ensure_kafka_bucket(
        &self,
        _tenant: &str,
        _bucket: u32,
    ) -> Result<Option<(String, usize)>, RsmError> {
        Ok(None)
    }
}

/// One sub-cluster's Kafka brokers and Raft leader, for [`Rsm::kafka_topology`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KafkaSubCluster {
    pub id: usize,
    pub leader_node: Option<u64>,
    /// `(node_id, host, port)` of every node in this sub-cluster with an
    /// advertised Kafka address.
    pub nodes: Vec<(u64, String, i32)>,
}

/// Cluster-wide Kafka topology across sub-clusters ([`Rsm::kafka_topology`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KafkaTopology {
    pub local_sub_cluster: usize,
    pub local_node_id: u64,
    pub leads_local: bool,
    pub sub_clusters: Vec<KafkaSubCluster>,
}

/// [`Rsm::ephemeral_home`]'s answer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EphHome {
    /// Active here, or nothing of the tenant moves here: served here.
    Here,
    /// Frozen here: a move is about to give the namespace away. A pop or an
    /// ack is served (the rings drain); a push is refused, to be sent again,
    /// as a write of the namespace waits on the raft path.
    Pausing,
    /// Given away, or not taken yet (a move brings it here): `at` names the
    /// sub-cluster that holds it and the placement's version; `addrs` are the
    /// HTTP base URLs of its nodes (empty when this node knows none).
    Elsewhere {
        at: crate::namespaces::WrongGroup,
        addrs: Vec<String>,
    },
}

/// [`Rsm::ephemeral_control`]'s answer.
#[derive(Clone, Debug, Default)]
pub struct EphControl {
    pub enabled: bool,
    /// When the switch was set. 0: never, or by an older release.
    pub enabled_at_us: i64,
    pub configs: Vec<(String, String, serde_json::Value)>,
    pub grants: Vec<(String, crate::rsm::effect::QuotaGrant)>,
}

/// [`Rsm::timers_due`]'s answer: what the `queen_timers_due` families show.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TimersDue {
    pub count: i64,
    /// The count stopped at its bound: there are at least that many.
    pub capped: bool,
    /// How long past its due time the oldest of them is.
    pub oldest_late_ms: i64,
}

/// [`Rsm::kv_control`]'s answer.
#[derive(Clone, Debug)]
pub struct KvControl {
    pub kv_enabled: bool,
    pub timers_schedule_enabled: bool,
    pub timers_fire_enabled: bool,
    pub grants: Vec<(String, crate::rsm::effect::QuotaGrant)>,
}

/// The limits [`Rsm::kv_usage`] counts for: rows are walked only for what has
/// one, and the walk stops once it is past all of them.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct KvCaps {
    pub rows: Option<i64>,
    pub bytes: Option<i64>,
    pub timers: Option<i64>,
}

impl KvCaps {
    /// What `grant` limits. One that is switched off lets nothing in, so there
    /// is nothing to count for it.
    pub fn of(grant: &crate::rsm::effect::QuotaGrant) -> KvCaps {
        if !grant.enabled {
            return KvCaps::default();
        }
        KvCaps {
            rows: grant.max_rows,
            bytes: grant.max_bytes,
            timers: grant.max_timers,
        }
    }
}

/// [`Rsm::kv_usage`]'s answer. Past a limit it means "at least this much", and
/// what has no limit is not counted to its end.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct KvUsage {
    pub rows: i64,
    pub bytes: i64,
    pub timers: i64,
    /// How long the walk over the rows took, without the waits before it.
    pub took: Duration,
}

// ---------------------------------------------------------------------------
// The NotReady stub (WP-1.7a): routes exist, the RSM does not.
// ---------------------------------------------------------------------------

/// The phase-1 facade: every mutating command answers [`RsmError::Unsupported`]
/// (rendered `503 raft_phase1_unsupported`), so the handlers can be routed and
/// tested now while WP-1.7c installs the real state machine behind [`build`].
/// `/health` still answers, reporting `storage_ready: false`.
pub struct NotReady {
    notifier: Option<Arc<Notifier>>,
}

impl NotReady {
    /// A stub with no notifier (there are no messages to wake for).
    pub fn new() -> Self {
        NotReady { notifier: None }
    }

    /// A stub that carries the receiver's notifier, so the long-poll wiring can
    /// be exercised even before the RSM lands.
    pub fn with_notifier(n: Arc<Notifier>) -> Self {
        NotReady { notifier: Some(n) }
    }
}

impl Default for NotReady {
    fn default() -> Self {
        NotReady::new()
    }
}

#[async_trait]
impl Rsm for NotReady {
    async fn push(&self, _ctx: ReqCtx, _req: PushReq) -> Result<PushOut, RsmError> {
        Err(RsmError::Unsupported)
    }
    async fn pop_wildcard(&self, _ctx: ReqCtx, _req: PopReq) -> Result<PopOut, RsmError> {
        Err(RsmError::Unsupported)
    }
    async fn pop_pinned(&self, _ctx: ReqCtx, _req: PopPinnedReq) -> Result<PopOut, RsmError> {
        Err(RsmError::Unsupported)
    }
    async fn pop_discover(&self, _ctx: ReqCtx, _req: PopDiscoverReq) -> Result<PopOut, RsmError> {
        Err(RsmError::Unsupported)
    }
    async fn ack(&self, _ctx: ReqCtx, _req: AckReq) -> Result<AckOut, RsmError> {
        Err(RsmError::Unsupported)
    }
    async fn renew(&self, _ctx: ReqCtx, _req: RenewReq) -> Result<RenewOut, RsmError> {
        Err(RsmError::Unsupported)
    }
    async fn transaction(&self, _ctx: ReqCtx, _req: TxnReq) -> Result<TxnOut, RsmError> {
        Err(RsmError::Unsupported)
    }
    async fn dlq_head(&self, _ctx: ReqCtx, _req: DlqHeadReq) -> Result<DlqHeadOut, RsmError> {
        Err(RsmError::Unsupported)
    }
    async fn has_pending(&self, _ctx: ReqCtx, _req: PendingReq) -> Result<bool, RsmError> {
        Err(RsmError::Unsupported)
    }
    async fn depth(&self, _ctx: ReqCtx, _req: DepthReq) -> Result<DepthOut, RsmError> {
        Err(RsmError::Unsupported)
    }

    fn health(&self) -> RaftHealth {
        // Phase-1 single node: the process is up and reachable, but the state
        // machine is not wired. Report a `single`-node leader so `/health`
        // answers 200 (there is no consensus lag to gate on yet), with
        // `storage_ready: false` telling the truth about the RSM.
        RaftHealth {
            role: "single".to_string(),
            leader_known: true,
            term: 0,
            applied: 0,
            commit: 0,
            lag_ms: 0,
            quorum_ack_ms: Some(0),
            storage_ready: false,
            apply: None,
            cluster_version: None,
            kinds: None,
            link: None,
        }
    }

    fn notifier(&self) -> Option<&Arc<Notifier>> {
        self.notifier.as_ref()
    }
}

// ---------------------------------------------------------------------------
// The builder hook (task: "a function pointer / trait object the integration
// step fills").
// ---------------------------------------------------------------------------

/// What the builder needs to construct a real facade: the data directory
/// (required in raft mode, §11.1), the receiver's notifier, so the RSM's
/// apply thread can wake parked long-polls through it (§9.5), and the disk
/// gate's thresholds (`Config::raft_disk_high_pct` / `raft_disk_low_pct`).
pub struct RsmBuildCtx {
    pub data_dir: String,
    pub notifier: Arc<Notifier>,
    pub disk_high_pct: f64,
    pub disk_low_pct: f64,
}

/// The hook WP-1.7c installs: given the build context, produce the real facade.
pub type RsmBuilder = fn(&RsmBuildCtx) -> Arc<dyn Rsm>;

static BUILDER: OnceLock<RsmBuilder> = OnceLock::new();

/// Install the real facade builder (WP-1.7c). First set wins; a second call is
/// ignored, matching the process-global singletons elsewhere in the broker.
pub fn set_builder(f: RsmBuilder) {
    let _ = BUILDER.set(f);
}

/// Build the facade for this node. Returns the real implementation when a
/// builder has been installed (WP-1.7c), otherwise the [`NotReady`] stub, so
/// WP-1.7a boots and routes with the stub and needs no other change when the
/// real builder is registered.
pub fn build(ctx: &RsmBuildCtx) -> Arc<dyn Rsm> {
    match BUILDER.get() {
        Some(f) => f(ctx),
        None => Arc::new(NotReady::with_notifier(ctx.notifier.clone())),
    }
}

#[cfg(test)]
mod health_tests {
    use super::RaftHealth;

    fn health(leader_known: bool, lag_ms: u64, quorum_ack_ms: Option<u64>) -> RaftHealth {
        RaftHealth {
            role: "follower".into(),
            leader_known,
            term: 3,
            applied: 10,
            commit: 10,
            lag_ms,
            quorum_ack_ms,
            storage_ready: true,
            apply: None,
            cluster_version: None,
            kinds: None,
            link: None,
        }
    }

    /// A node that lost its quorum keeps the id of the last leader it knew
    /// (F8): knowing a leader is not enough, that leader must have heard from
    /// a majority within the window.
    #[test]
    fn a_node_is_ready_only_while_its_leader_hears_from_a_majority() {
        assert!(health(true, 0, Some(120)).ready(2000, 5000));
        assert!(!health(true, 0, Some(5001)).ready(2000, 5000));
        // Before the first append reaches a node, nothing is known.
        assert!(!health(true, 0, None).ready(2000, 5000));
        // The window turned off: the rule as it was.
        assert!(health(true, 0, Some(60_000)).ready(2000, 0));
        assert!(health(true, 0, None).ready(2000, 0));
        // The other two tests still hold on their own.
        assert!(!health(false, 0, Some(1)).ready(2000, 5000));
        assert!(!health(true, 2001, Some(1)).ready(2000, 5000));
    }

    #[test]
    fn the_health_block_carries_the_quorum_figure() {
        let known = health(true, 0, Some(87)).to_json();
        assert!(
            known.contains("\"lag\":0,\"quorumAckMs\":87,\"storageReady\":true"),
            "{known}"
        );
        let unknown = health(true, 0, None).to_json();
        assert!(unknown.contains("\"quorumAckMs\":null"), "{unknown}");
        serde_json::from_str::<serde_json::Value>(&unknown).expect("valid JSON");
    }
}
