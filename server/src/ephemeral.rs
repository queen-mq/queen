//! THE EPHEMERAL ENGINE — EPHEMERAL_QUEUES.md §3.2.
//!
//! A per-queue storage class whose contents live in this process's heap and
//! survive nothing: process exit (clean or crash), ownership movement, deploys.
//! The durable engine is not edited to make this work — not its handlers, not
//! its state machine, not its fusion — and that separation is enforced by
//! construction: **nothing in this file touches the replicated store or awaits
//! anything at all.**
//!
//! ---------------------------------------------------------------------------
//! WHY EVERY METHOD HERE IS SYNCHRONOUS
//!
//! Not an oversight and not a simplification. The engine's locks are
//! `std::sync::Mutex`, and the one rule that makes them safe in an async
//! handler — never hold the guard across an `.await` — is a rule a reviewer has
//! to remember on every future edit. Making the whole surface `fn` instead of
//! `async fn` turns it into a property the compiler keeps: there is no `.await`
//! to hold a guard across, because there is nothing to await. The handler does
//! its parking OUTSIDE these calls, on the notifier (§3.4).
//!
//! ---------------------------------------------------------------------------
//! PLACEMENT: RENDEZVOUS, NO LEASES (§3.7)
//!
//! Every (queue, partition) has exactly ONE owner, chosen by a highest-random-
//! weight hash over `eph_members() ∪ self`. There is no lease row, no heartbeat
//! write and no fencing protocol: every broker computes the same answer from the
//! same membership, and when membership changes the partitions that moved take
//! their contents with them — which is already the §1.2 loss contract, so a
//! membership flap costs CONTENT, never correctness. Stale acks die on the epoch
//! (§3.1), which is the only fence this design needs.
//!
//! THE SINGLE-BROKER PATH IS UNCHANGED AND THAT IS LOAD-BEARING. `route`
//! short-circuits to `Local` before it hashes anything whenever no mesh
//! transport is attached — and one is attached only when `mesh_active()` (sync
//! on AND at least one peer). Every free-tier cell and the embedded
//! `queen::Broker` therefore execute exactly the instructions they executed
//! before this phase existed: one `OnceLock::get` returning `None`.
//!
//! ---------------------------------------------------------------------------
//! ONE RING, N GROUP CURSORS (§1.5)
//!
//! There is no queue-level "mode". Consumption semantics come from the pop's
//! consumer group, exactly as on the durable engine:
//!
//!   * competing consumers = the same `group`, or NO group at all — the
//!     group-less queue mode, which mirrors the durable `__QUEUE_MODE__`
//!     sentinel by literally reusing the name, so "no group" is one shared
//!     cursor here for the same reason it is one shared cursor there;
//!   * fan-out = each subscriber pops with its OWN group, and every group has
//!     its own cursor over the one ring.
//!
//! A message therefore lives in the ring exactly once however many groups read
//! it, and is reclaimed when the last cursor has passed it.
//!
//! ---------------------------------------------------------------------------
//! WHAT THE KEYS ARE (M5, and the isolation rule of `handlers/mod.rs`)
//!
//! Every map key in this file is `tenant_queue_key(tenant, "eph:<name>")`. The
//! `eph:` prefix lives in the QUEUE half and never in the tenant half, because
//! the mesh splits the composite on the FIRST `\x1f` and rejoins on receive: a
//! prefix in the tenant half would not survive the round trip. A durable queue
//! literally named `eph:x` can only ever cause a cross-WAKE, which is a hint —
//! the woken side checks its own store and re-parks — so no name guard is
//! needed on the durable side (§10 Q8: same name on both engines is allowed
//! silently, they are unrelated objects).

//! ---------------------------------------------------------------------------
//! THE GRANT AND THE CAPS (§1.6 rung 2, M7) — WHY THEY LIVE HERE
//!
//! The KV quota reads its occupancy out of a table that a rollup writes, so its
//! enforcer lives in `quota.rs` next to that measurement. This class has no such
//! loop: the bytes are in THIS process's heap and the numbers below are exact,
//! not sampled. So the per-tenant allowance lives on `TenantUsage`, next to the
//! occupancy it bounds, and `switches::decide_ephemeral` reads it through
//! `gate_grant` / `gate_push` — same three rungs, same `Answer`, different
//! authority. What the replicated store holds is only the GRANT ROW, adopted at
//! boot (`apply_grants`) and on every grant write (`upsert_grant`).
//!
//! The `#[allow(dead_code)] // T1b` marks that used to sit on the `configure`
//! seam and the status reads are gone: this phase gave every one of them a
//! caller, which is exactly what the marks were there to make visible.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use crate::metrics::Metrics;

/// The group-less cursor's name. The durable engine's sentinel, reused verbatim
/// rather than re-invented (`handlers/data.rs`: a pop with no `consumerGroup`
/// becomes `__QUEUE_MODE__`), so a reader who knows one engine's group-less
/// semantics knows the other's. It is a reserved name on both.
pub const QUEUE_MODE: &str = "__QUEUE_MODE__";

/// The queue half's namespace prefix. See the module header for why it is here
/// and not in the tenant half.
pub const EPH_PREFIX: &str = "eph:";

/// Partition a push or a pop means when it names none — the durable engine's
/// default, spelled the same way so the two classes are not gratuitously
/// different in the one place a user reads both.
pub const DEFAULT_PARTITION: &str = "Default";

// ===========================================================================
// Knobs and per-queue configuration
// ===========================================================================

/// Process-wide defaults, resolved once at boot from `Config` (§3.8).
#[derive(Clone, Copy, Debug)]
pub struct Knobs {
    /// `QUEEN_EPHEMERAL_MAX_BYTES`. The cell's ceiling; 0 = unlimited.
    pub global_max_bytes: i64,
    /// `QUEEN_EPHEMERAL_QUEUE_MAX_BYTES` — the per-queue default.
    pub queue_max_bytes: i64,
    /// `QUEEN_EPHEMERAL_QUEUE_MAX_LENGTH` — the per-queue default.
    pub queue_max_length: i64,
    /// `QUEEN_EPHEMERAL_LEASE_S`, in milliseconds by the time it gets here.
    pub lease_ms: i64,
    /// `QUEEN_EPHEMERAL_RETRY_LIMIT`.
    pub retry_limit: u32,
    /// `QUEEN_EPHEMERAL_IMPLICIT_IDLE_S`, in milliseconds.
    pub implicit_idle_ms: i64,
    /// `QUEEN_EPHEMERAL_REQUIRE_GRANT` (§1.6 rung 2). ON ⇒ a tenant with no row
    /// in the grant table is REFUSED, not merely unlimited. Derived from the
    /// tenancy flag, which is the whole `config.rs` KV posture: OSS on by
    /// default, cloud off until the plan grants it.
    pub require_grant: bool,
    /// Cell-default per-tenant message rate, overridden by a grant row's
    /// `maxMsgsPerSec`.
    pub rate: u32,
    pub burst: u32,
    /// Size cap on the per-tenant map. It DENIES and does not evict: under an
    /// unvalidated, caller-chosen tenant id an evicting map is an unbounded map
    /// with extra steps, and every rotated id would be handed a fresh budget.
    /// A tenant the control plane knows about is exempt (`quota.rs` §9.4 point 2).
    pub max_tenants: usize,
}

impl Knobs {
    /// The documented defaults, in ONE place, so the `Config` block and every
    /// test read the same numbers (§10 Q2: 256 MiB cell, 16 MiB / 10 000 queue).
    ///
    /// TEST-ONLY IN PRODUCTION BUILDS, and deliberately not `#[cfg(test)]`: the
    /// numbers here are the documented contract, and hiding them behind a test
    /// gate is how a default drifts from the value `config.rs` reads. The allow
    /// says "no production caller", not "no caller".
    #[allow(dead_code)]
    pub fn defaults() -> Knobs {
        Knobs {
            global_max_bytes: 256 * 1024 * 1024,
            queue_max_bytes: 16 * 1024 * 1024,
            queue_max_length: 10_000,
            lease_ms: 30_000,
            retry_limit: 5,
            implicit_idle_ms: 300_000,
            // Never a grant requirement by default: the defaults are the
            // self-hosted posture, and a fail-closed default here would mean a
            // fresh OSS cell answers `feature_gated` to its own operator.
            require_grant: false,
            rate: 5_000,
            burst: 10_000,
            max_tenants: 10_000,
        }
    }
}

/// Bytes charged to the tenant and cell budgets for each message on top of its
/// payload: the `Msg` (seq, payload handle, time) and its deque slot. Without
/// it a stream of 1-byte messages fills RAM while the cap still reads empty.
/// The per-queue `maxBytes` keeps counting payload bytes only: it is the
/// queue owner's declared contract, and `maxLength` already bounds the count.
pub(crate) const MSG_OVERHEAD: i64 = 48;

/// Bytes charged to the cell budget for each live queue: the map entry, the
/// `EqQueue` with its mutexes, maps and budgets. An empty inbox costs RAM too,
/// and a cell of empty inboxes must not read as an empty cell.
pub(crate) const QUEUE_OVERHEAD: i64 = 2048;

/// Consumer groups one ring keeps a cursor for. The names come from clients,
/// so without a cap every pop with a fresh group name pins a cursor forever.
/// Idle groups are expired by the backstop, which frees room under the cap,
/// and a group that pops a full ring takes the place of a cursor the ring was
/// only pre-filled with ([`Ring::group`]).
const RING_GROUPS_CAP: usize = 256;

/// Queues one backstop tick visits. The map can hold `max_queues` entries, and
/// a tick that visited all of them under the global mutex each second would be
/// the stall this loop exists to prevent.
const SWEEP_BATCH: usize = 4096;

fn env_i64(name: &str, default: i64) -> i64 {
    std::env::var(name)
        .ok()
        .and_then(|v| v.trim().parse::<i64>().ok())
        .unwrap_or(default)
}

/// `QUEEN_EPHEMERAL_IMPLICIT_TTL_S` (600), in ms: an implicit queue nobody
/// pushed to, popped or acked for this long is collected EVEN IF it still
/// holds messages. An inbox whose requester went away would otherwise keep its
/// replies for the life of the process. 0 = off.
pub(crate) fn implicit_ttl_ms_env() -> i64 {
    static V: OnceLock<i64> = OnceLock::new();
    *V.get_or_init(|| {
        env_i64("QUEEN_EPHEMERAL_IMPLICIT_TTL_S", 600)
            .max(0)
            .saturating_mul(1000)
    })
}

/// `QUEEN_EPHEMERAL_MAX_QUEUES` (100000): live ephemeral queues per broker,
/// declared and implicit together. Past it, creating one answers 503. 0 = off.
pub(crate) fn max_queues_env() -> usize {
    static V: OnceLock<usize> = OnceLock::new();
    *V.get_or_init(|| env_i64("QUEEN_EPHEMERAL_MAX_QUEUES", 100_000).max(0) as usize)
}

/// `QUEEN_EPHEMERAL_POP_MAX_BYTES` (16 MiB): payload bytes one pop answer may
/// carry. A pop always takes at least one message, whatever its size.
pub(crate) fn pop_max_bytes() -> usize {
    static V: OnceLock<usize> = OnceLock::new();
    *V.get_or_init(|| env_i64("QUEEN_EPHEMERAL_POP_MAX_BYTES", 16 * 1024 * 1024).max(1) as usize)
}

/// What a full queue does to the next push (§1.6 rung 1).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Policy {
    /// 429 `queue_full` — the shape the 1.0.6 SDK backpressure already handles.
    Reject,
    /// Feed semantics: drop from the head until the arrival fits.
    DropOldest,
}

impl Policy {
    /// The wire spelling of `configure`'s `policy` option, parsed in ONE place so
    /// the boot load of a stored blob and the HTTP verb cannot disagree about
    /// what `"dropOldest"` means. `None` = not one of ours; the caller decides
    /// whether that is a 400 (the verb) or a skipped option (the boot load).
    pub fn parse(s: &str) -> Option<Policy> {
        match s {
            "reject" => Some(Policy::Reject),
            "dropOldest" => Some(Policy::DropOldest),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Policy::Reject => "reject",
            Policy::DropOldest => "dropOldest",
        }
    }
}

/// Delivery-side batch fattening (§1.7). Purely about when a WAITING pop
/// returns; it never holds a message back from a pop that is already full.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Window {
    pub ms: u64,
    pub count: usize,
}

impl Window {
    pub const OFF: Window = Window { ms: 0, count: 0 };
    #[inline]
    pub fn enabled(&self) -> bool {
        self.ms > 0 || self.count > 0
    }
}

/// The effective configuration of one queue: the knobs, plus whatever
/// `configure` overrode. Copy, so a hot path reads it out from under the lock
/// in one move instead of holding the lock while it works.
#[derive(Clone, Copy, Debug)]
pub struct QueueConfig {
    pub max_bytes: i64,
    pub max_length: i64,
    pub policy: Policy,
    /// 0 = no age limit. NOT called "retention": durable retention cleans
    /// consumed history and never touches pending, while this drops UNCONSUMED
    /// messages. One word per contract (the plan's naming rule).
    pub ttl_ms: i64,
    pub lease_ms: i64,
    pub retry_limit: u32,
    pub window: Window,
}

impl QueueConfig {
    pub fn from_knobs(k: &Knobs) -> QueueConfig {
        QueueConfig {
            max_bytes: k.queue_max_bytes,
            max_length: k.queue_max_length,
            policy: Policy::Reject,
            ttl_ms: 0,
            lease_ms: k.lease_ms,
            retry_limit: k.retry_limit,
            window: Window::OFF,
        }
    }
}

/// The overrides `configure` may set, all optional. Absent = keep the knob.
///
/// SEAM (phase T1b): `POST /api/v1/ephemeral/configure` and the boot load of
/// the declared configs both land here — this is the ONE place an option blob
/// becomes engine state, so the clamps below cannot be bypassed by adding a
/// second caller. The verb itself is not in this phase.
#[derive(Clone, Copy, Debug, Default)]
pub struct QueueOptions {
    pub max_bytes: Option<i64>,
    pub max_length: Option<i64>,
    pub policy: Option<Policy>,
    pub ttl_ms: Option<i64>,
    pub lease_ms: Option<i64>,
    pub retry_limit: Option<u32>,
    pub window: Option<Window>,
}

impl QueueOptions {
    /// Apply over a base, CLAMPING every value against the broker's own knobs.
    ///
    /// The clamp is why the store keeps the options blob whole and validates
    /// nothing: the engine has to clamp anyway (an operator may lower
    /// `QUEEN_EPHEMERAL_QUEUE_MAX_BYTES` under queues that were declared when it
    /// was higher), so a stored check would be a second authority that drifts
    /// the first time that happens.
    pub fn apply(&self, base: QueueConfig, k: &Knobs) -> QueueConfig {
        let mut c = base;
        if let Some(v) = self.max_bytes {
            c.max_bytes = v.clamp(1, k.queue_max_bytes.max(1));
        }
        if let Some(v) = self.max_length {
            c.max_length = v.clamp(1, k.queue_max_length.max(1));
        }
        if let Some(v) = self.policy {
            c.policy = v;
        }
        if let Some(v) = self.ttl_ms {
            c.ttl_ms = v.max(0);
        }
        if let Some(v) = self.lease_ms {
            c.lease_ms = v.clamp(1, 24 * 3_600_000);
        }
        if let Some(v) = self.retry_limit {
            c.retry_limit = v.min(1_000);
        }
        if let Some(v) = self.window {
            c.window = Window {
                ms: v.ms.min(60_000),
                count: v.count.min(10_000),
            };
        }
        c
    }
}

// ===========================================================================
// Budget arithmetic — charge before append, refund on failure
// ===========================================================================

/// One capped counter with the `quota.rs:34-48` discipline: charge the delta
/// BEFORE the work, refund it the moment anything downstream refuses. The
/// alternative (append then check) is what lets a cell overshoot its ceiling by
/// a whole batch under concurrency, which for a RAM budget is not a rounding
/// error but the OOM.
///
/// `cap <= 0` means unlimited, and that is the value every rung whose limit has
/// not landed yet carries — so an unwired rung is inert rather than a denial.
#[derive(Debug)]
pub struct Budget {
    used: AtomicI64,
    cap: AtomicI64,
}

impl Budget {
    pub fn new(cap: i64) -> Budget {
        Budget {
            used: AtomicI64::new(0),
            cap: AtomicI64::new(cap),
        }
    }

    /// Reserve `n`. False (and nothing charged) when it would cross the cap.
    /// A CAS loop rather than a fetch_add-then-check, because the loser of the
    /// race must not observe its own over-cap value as if it had been granted.
    pub fn charge(&self, n: i64) -> bool {
        if n <= 0 {
            return true;
        }
        let cap = self.cap.load(Ordering::Relaxed);
        loop {
            let cur = self.used.load(Ordering::Relaxed);
            if cap > 0 && cur + n > cap {
                return false;
            }
            if self
                .used
                .compare_exchange_weak(cur, cur + n, Ordering::Relaxed, Ordering::Relaxed)
                .is_ok()
            {
                return true;
            }
        }
    }

    /// Give `n` back. Saturating at zero: a double refund is a bug, but a
    /// NEGATIVE occupancy would silently grant unlimited room to everyone, so
    /// the failure mode is clamped to "the counter is a little high".
    pub fn refund(&self, n: i64) {
        if n <= 0 {
            return;
        }
        // fetch_update is deprecated from Rust 1.99 (renamed try_update), but
        // try_update needs Rust 1.95 and the crate's MSRV is 1.88.
        #[allow(deprecated)]
        let _ = self
            .used
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |cur| {
                Some((cur - n).max(0))
            });
    }

    #[inline]
    pub fn used(&self) -> i64 {
        self.used.load(Ordering::Relaxed)
    }

    #[inline]
    pub fn cap(&self) -> i64 {
        self.cap.load(Ordering::Relaxed)
    }

    /// Raise or lower the ceiling at runtime (a grant refresh). Lowering it
    /// below current occupancy is legal and blocks the next arrival rather than
    /// evicting anything: this budget bounds admission, never contents.
    pub fn set_cap(&self, cap: i64) {
        self.cap.store(cap, Ordering::Relaxed);
    }
}

// ===========================================================================
// Message ids
// ===========================================================================

// ===========================================================================
// §3.7 — rendezvous placement
// ===========================================================================

/// Where one (queue, partition) is served.
///
/// A THREE-STATE ANSWER COLLAPSED TO TWO: "I own it", "that broker owns it".
/// There is deliberately no "nobody owns it yet" — the hash is total over a
/// non-empty candidate set and self is always in that set, so the question
/// always has an answer and no request ever has to wait for a placement
/// decision. That is the whole reason placement is a hash and not a lease.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Route {
    Local,
    Remote {
        server_id: String,
        /// The peer's advertised base URL, e.g. `http://queen-b:6632`.
        http_addr: String,
    },
}

/// Who serves ephemeral partitions, as one node sees it: itself and the live
/// raft members with a client address. Every node computes the same owners
/// from the same view — the raft LEADER's observations, which every node
/// serves (`replicator/raft/members.rs`) — so there is no lease and no vote.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Placement {
    /// This node's raft id, in decimal.
    pub me: String,
    /// The candidates, sorted: `me` (unless leaving) and every live peer.
    pub nodes: Vec<String>,
    /// Base URL per peer, e.g. `http://queen-1.queen-headless:6632`.
    pub addrs: HashMap<String, String>,
}

/// HRW score of `node` for `key` (seeded xxh3: stable across builds).
pub fn hrw_score(node: &str, key: &str) -> u64 {
    xxhash_rust::xxh3::xxh3_64_with_seed(
        key.as_bytes(),
        xxhash_rust::xxh3::xxh3_64(node.as_bytes()),
    )
}

/// The highest-random-weight node for `key`; ties go to the larger id, so the
/// answer never depends on the order of `nodes`.
pub fn hrw_pick<'a>(key: &str, nodes: &'a [String]) -> Option<&'a str> {
    let mut best: Option<(&'a str, u64)> = None;
    for n in nodes {
        let s = hrw_score(n, key);
        let take = match best {
            None => true,
            Some((bn, bs)) => s > bs || (s == bs && n.as_str() > bn),
        };
        if take {
            best = Some((n.as_str(), s));
        }
    }
    best.map(|(n, _)| n)
}

/// The placement key of one partition: the engine's composite queue key plus
/// the partition, so two tenants' same-named queues place independently.
pub fn rendezvous_key(tenant: &str, name: &str, partition: &str) -> String {
    format!("{}\x1f{}", Ephemeral::qkey(tenant, name), partition)
}

/// Which members are live, judged the way the Kafka facade judges them
/// (`queen-kafka/src/cluster/liveness.rs`): a member the leader has not heard
/// from within `ttl_ms` is down; one that was down comes back only once heard
/// within half of it, so a member at the edge does not flap partitions back and
/// forth; and a view older than half the ttl judges nothing. A member the
/// leader has no figure for at all keeps the judgement it had, and one never
/// judged is not live: a partition placed on a node nobody has heard from is a
/// hand-over into the void.
///
/// Raft liveness is not enough to take partitions: a restarted node answers
/// the leader's heartbeats before its HTTP listener is up. What else a peer
/// needs (its leaving notice, its listener's answer) is the engine's
/// ([`Ephemeral::admit`]).
pub struct MemberJudge {
    ttl_ms: u64,
    live: HashMap<u64, bool>,
}

impl MemberJudge {
    pub fn new(ttl_ms: u64) -> MemberJudge {
        MemberJudge {
            ttl_ms: ttl_ms.max(1),
            live: HashMap::new(),
        }
    }

    /// The members the last judgement found down. A node that announced it was
    /// leaving needs no exclusion once raft says it is gone: clearing it then
    /// lets the restarted node back in as soon as it is heard again and its
    /// listener answers, instead of after the notice's full window.
    pub fn down_ids(&self) -> Vec<String> {
        self.live
            .iter()
            .filter(|(_, live)| !**live)
            .map(|(id, _)| id.to_string())
            .collect()
    }

    /// `None`: nothing to judge by (no view yet, or one too old) — keep the
    /// placement in force. `Some(None)`: no live peer — every partition is local.
    pub fn judge(
        &mut self,
        cm: &crate::rsm::replicator::ClusterMembers,
    ) -> Option<Option<Placement>> {
        let view = cm.view.as_ref()?;
        let age = cm.view_age?.as_millis() as u64;
        if age > self.ttl_ms / 2 {
            return None;
        }
        let me = cm.node_id;
        let mut nodes = vec![me.to_string()];
        let mut addrs = HashMap::new();
        for m in &view.members {
            if m.id == me {
                continue;
            }
            let was = self.live.get(&m.id).copied();
            let is = match m.last_ack_ms {
                None => was.unwrap_or(false),
                Some(ack) => {
                    let ack = ack.saturating_add(age);
                    match was {
                        Some(false) => ack <= self.ttl_ms / 2,
                        _ => ack <= self.ttl_ms,
                    }
                }
            };
            self.live.insert(m.id, is);
            let id = m.id.to_string();
            if !is || m.http.is_empty() {
                continue;
            }
            let addr = if m.http.starts_with("http://") || m.http.starts_with("https://") {
                m.http.clone()
            } else {
                format!("http://{}", m.http)
            };
            nodes.push(id.clone());
            addrs.insert(id, addr);
        }
        if addrs.is_empty() {
            return Some(None);
        }
        nodes.sort();
        Some(Some(Placement {
            me: me.to_string(),
            nodes,
            addrs,
        }))
    }
}

/// One consumer group's position in a handed-over ring, as offsets from the
/// ring's first message.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GroupExport {
    pub name: String,
    /// Next message the group had not been handed.
    pub next: u64,
    /// Messages to hand again: awaiting redelivery, or leased and unacked (the
    /// lease does not travel; the new owner redelivers, inside at-least-once).
    pub redeliver: Vec<u64>,
    pub attempts: Vec<(u64, u32)>,
    pub skipped: u64,
    /// Ranges `[from, to)` past `next` the group already took on an earlier
    /// owner (a ring that moved again before the group caught up): the next
    /// owner must not hand them to it once more.
    pub skip: Vec<(u64, u64)>,
    /// The cursor was only pre-filled: its group never read this ring
    /// ([`GroupState::used`]). The new owner keeps it as pre-filled, a place a
    /// group that pops may take, and only while the group is recent
    /// (`seen_ms`). A body from a broker before 2.12.1 has no such flag: every
    /// cursor in it counts as a reader, as before.
    pub pre_filled: bool,
    /// When the group last popped this queue on the old owner (its known-name
    /// list, or the cursor's last pop), epoch ms. The new owner remembers the
    /// name with this time and not its own clock, so a move does not make a
    /// group gone for the idle window recent again. `None` from an older
    /// broker.
    pub seen_ms: Option<i64>,
}

/// How long a ring created while partitions may still be moving keeps the
/// messages its groups took ([`Ephemeral::unsettle`]): until the old owner's
/// ring lands here, or this long. The old ring brings the cursors of the
/// groups that read the partition there; a message one of them took here
/// before it landed must still be in the ring for the others.
pub const HANDOVER_HOLD_MS: i64 = 10_000;

/// One partition's contents on their way to the node that now owns it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RingExport {
    pub tenant: String,
    pub queue: String,
    pub partition: String,
    /// `(enqueued_ms, payload)` in ring order. Payloads are the raw JSON the
    /// push carried.
    pub msgs: Vec<(i64, Box<[u8]>)>,
    pub groups: Vec<GroupExport>,
}

/// A ring queued for its new owner.
#[derive(Debug)]
pub struct Handover {
    pub owner: String,
    pub addr: String,
    pub ring: RingExport,
}

/// What a peer answered when asked whether it takes partitions
/// (`GET /api/v1/ephemeral/_ready`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Probe {
    /// Its listener answered and it is not leaving: the incarnation that
    /// answered, when it said (`None`: an older build, or one that refused a
    /// call it could not verify — up is all that can be learned).
    Ready(Option<u64>),
    /// No answer, or a refusal that says to come back (leaving, starting).
    NotReady,
}

/// Where a hand-over goes now ([`Ephemeral::destination`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Dest {
    /// This node owns the partition again: it adopts the ring back.
    Here,
    /// The partition's owner: its id and base URL.
    Peer(String, String),
    /// Nobody: this node is leaving, and so is every peer it could give the
    /// partition to (a whole cluster stopping).
    Nobody,
}

/// A leaving notice in force ([`Ephemeral::exclude_peer`]).
#[derive(Clone, Copy, Debug)]
struct Exclusion {
    /// Epoch ms it lapses at.
    until_ms: i64,
    /// The incarnation that announced it, when it said: another one answering
    /// the readiness probe is the restarted node, back before the notice
    /// lapses.
    epoch: Option<u64>,
}

/// `e:<epoch_hex>:<partition>:<seq>` — opaque to clients, self-describing to
/// the broker (§3.1).
///
/// The epoch is what makes an ack SAFE across a restart or an ownership move:
/// contents die with the incarnation, so an id minted by a previous one names
/// nothing here, and the honest answer is `stale` rather than an error or —
/// far worse — a collision with a seq this incarnation has since reused.
pub fn mint_id(epoch: u64, partition: &str, seq: u64) -> String {
    format!("e:{epoch:x}:{partition}:{seq}")
}

/// Inverse of [`mint_id`]. `None` on anything that is not one of our ids.
///
/// Parsed from BOTH ends, and that is load-bearing: a partition name may contain
/// `:` (the durable engine forbids only control characters), so a left-to-right
/// `split(':')` would truncate `orders:eu` and mis-attribute the ack. The epoch
/// is the first field and the seq is the last; whatever is between them is the
/// partition, colons and all.
pub fn parse_id(id: &str) -> Option<(u64, &str, u64)> {
    let rest = id.strip_prefix("e:")?;
    let (epoch_hex, rest) = rest.split_once(':')?;
    let (partition, seq) = rest.rsplit_once(':')?;
    if partition.is_empty() {
        return None;
    }
    let epoch = u64::from_str_radix(epoch_hex, 16).ok()?;
    let seq = seq.parse::<u64>().ok()?;
    Some((epoch, partition, seq))
}

// ===========================================================================
// The ring
// ===========================================================================

struct Msg {
    seq: u64,
    /// Copied OUT of the request buffer at push. A 1 KB slice of a 64 MiB body
    /// must not pin the whole body allocation for the life of the message —
    /// with thousands of live inboxes that is the difference between a few MB
    /// and the cell. A `Bytes` over that copy, so a pop hands out a reference
    /// and not a second copy of every payload it answers with.
    payload: bytes::Bytes,
    enqueued_ms: i64,
}

/// One consumer group's view of the ring.
struct GroupState {
    /// The next seq this group has not yet been HANDED. Advances at delivery,
    /// for both ack modes: the lease (not the cursor) is what holds an
    /// unacknowledged message, which is what lets two members of the same group
    /// take disjoint messages concurrently.
    next: u64,
    /// Seqs whose lease expired or whose ack said `failed`/`retry`. Served
    /// BEFORE the cursor, so a redelivery jumps the queue rather than waiting
    /// behind everything pushed since.
    redeliver: VecDeque<u64>,
    /// Delivery count per outstanding seq. Only entries in flight or awaiting
    /// redelivery live here, so it is bounded by this group's in-flight set.
    attempts: HashMap<u64, u32>,
    /// Messages this group never saw because bounds or ttl evicted them under
    /// it (§3.2). Counted per group and never silently swallowed: for a fan-out
    /// consumer this is the difference between "slow" and "lost data".
    skipped: u64,
    /// Last pop or ack by this group on this ring (or its creation). A group
    /// idle past `implicit_idle_ms` with nothing leased is expired by the
    /// backstop: the names come from clients, and a cursor nobody uses pins
    /// both a slot and, through `trim_consumed`'s floor, the messages behind it.
    last_ms: i64,
    /// Sorted, disjoint ranges `[from, to)` of messages this group already
    /// took on the node that owned the ring before ([`Ring::adopt`]): the
    /// cursor jumps over them instead of handing them out a second time.
    skip: Vec<(u64, u64)>,
    /// The group popped this ring, or its cursor came with a moved ring.
    /// False for a cursor the ring was only pre-filled with when it was
    /// created ([`Ring::pre_fill`]): a guess that the group will come. At the
    /// cap a group that pops takes the place of such a cursor, and a ring
    /// that moves does not carry them.
    used: bool,
}

impl GroupState {
    fn new(next: u64, now_ms: i64, used: bool) -> GroupState {
        GroupState {
            next,
            redeliver: VecDeque::new(),
            attempts: HashMap::new(),
            skipped: 0,
            last_ms: now_ms,
            skip: Vec::new(),
            used,
        }
    }

    /// Move the cursor past the ranges it reached that this group already
    /// took elsewhere, and forget the ranges behind it.
    fn jump(&mut self) {
        while let Some(&(from, to)) = self.skip.first() {
            if to <= self.next {
                self.skip.remove(0);
            } else if from <= self.next {
                self.next = to;
                self.skip.remove(0);
            } else {
                break;
            }
        }
    }

    /// Whether this group already took `seq` on an earlier owner.
    fn took(&self, seq: u64) -> bool {
        self.skip.iter().any(|&(from, to)| from <= seq && seq < to)
    }

    /// Add ranges this group took elsewhere, keeping them sorted and merged.
    fn add_skips(&mut self, ranges: impl IntoIterator<Item = (u64, u64)>) {
        self.skip
            .extend(ranges.into_iter().filter(|(from, to)| from < to));
        self.skip.sort_unstable();
        let mut merged: Vec<(u64, u64)> = Vec::with_capacity(self.skip.len());
        for (from, to) in self.skip.drain(..) {
            match merged.last_mut() {
                Some(last) if from <= last.1 => last.1 = last.1.max(to),
                _ => merged.push((from, to)),
            }
        }
        self.skip = merged;
    }

    /// The lowest seq this group could still be handed. `u64::MAX` when it is
    /// caught up with nothing outstanding.
    fn low_water(&self, leased: Option<u64>) -> u64 {
        let mut lo = self.next;
        if let Some(&s) = self.redeliver.iter().min() {
            lo = lo.min(s);
        }
        if let Some(s) = leased {
            lo = lo.min(s);
        }
        lo
    }
}

struct LeaseRec {
    gix: u32,
    seq: u64,
}

/// What a ring operation freed, so the caller can refund the budgets it does
/// not own. The ring deliberately knows nothing about the queue, tenant or cell
/// counters: it holds a lock, and a refund path that reached back up through
/// the queue map from under that lock would be the one lock-order inversion in
/// the engine.
#[derive(Default, Debug, PartialEq, Eq)]
pub struct Freed {
    pub bytes: i64,
    pub count: i64,
    pub by_ttl: u64,
    pub by_bounds: u64,
}

impl Freed {
    fn merge(&mut self, o: Freed) {
        self.bytes += o.bytes;
        self.count += o.count;
        self.by_ttl += o.by_ttl;
        self.by_bounds += o.by_bounds;
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum DropReason {
    Ttl,
    Bounds,
}

struct Ring {
    deque: VecDeque<Msg>,
    /// Seq of `deque.front()`. Kept explicitly so index arithmetic works on an
    /// empty ring too (`head_seq == next_seq` when empty).
    head_seq: u64,
    next_seq: u64,
    groups: Vec<GroupState>,
    gix: HashMap<String, u32>,
    /// Expiry-ordered, which is the ONLY order a sweep needs: `range(..=now)`
    /// is the whole expired set and the map is never scanned whole.
    /// The `u64` breaks deadline ties and gives every lease a stable identity.
    leases: BTreeMap<(i64, u64), LeaseRec>,
    /// (group index, seq) -> the lease key, so an ack is one hash lookup rather
    /// than a walk of the deadline map.
    lease_at: HashMap<(u32, u64), (i64, u64)>,
    next_lease_id: u64,
    bytes: i64,
    /// Last push, pop or ack on this ring. An empty ring idle past
    /// `implicit_idle_ms` is collected by the backstop even inside a busy
    /// queue: a queue that rotates partition names would otherwise keep one
    /// ring per name it ever saw.
    last_ms: i64,
    /// Until this epoch ms nothing a group took is freed: the ring was
    /// created while its partition may still be moving here, and the groups
    /// the old owner's ring brings may not have a cursor here yet
    /// ([`HANDOVER_HOLD_MS`]). 0: no hold. Bounds and ttl still apply.
    hold_until_ms: i64,
}

impl Ring {
    /// `start` is the seq this incarnation of the ring begins numbering at —
    /// never 0 after the first, see `Ephemeral::next_ring_base`.
    fn new(start: u64, now_ms: i64) -> Ring {
        Ring {
            deque: VecDeque::new(),
            head_seq: start,
            next_seq: start,
            groups: Vec::new(),
            gix: HashMap::new(),
            leases: BTreeMap::new(),
            lease_at: HashMap::new(),
            next_lease_id: 0,
            bytes: 0,
            last_ms: now_ms,
            hold_until_ms: 0,
        }
    }

    /// The cursor of `name`, a group that pops this ring (or whose cursor a
    /// moved ring brings), created on first sight and marked used. At
    /// `RING_GROUPS_CAP` it takes the place of a pre-filled cursor its group
    /// never used. `None` only when every cursor here belongs to a group that
    /// read this ring: the caller serves nothing from it to that group until
    /// the backstop expires an idle one.
    ///
    /// Before 2026-12-07 pre-filled cursors counted like any other, so a
    /// ring born with 256 of them, for groups long gone, served nothing to
    /// the group that actually popped it for `implicit_idle_ms` (prod
    /// 2026-12-04, `gate.reply.channel-go`: every new pod waited 300 s for
    /// the replies to its own calls).
    fn group(&mut self, name: &str, now_ms: i64) -> Option<u32> {
        if let Some(&i) = self.gix.get(name) {
            let g = &mut self.groups[i as usize];
            g.last_ms = g.last_ms.max(now_ms);
            g.used = true;
            return Some(i);
        }
        if self.groups.len() >= RING_GROUPS_CAP && !self.drop_an_unused_cursor() {
            return None;
        }
        Some(self.new_cursor(name, now_ms, true))
    }

    /// Pre-fill a cursor for `name`, a group this queue saw pop lately, in a
    /// ring being created ([`EqQueue::known_groups`] says why). Never past the
    /// cap, never in place of another cursor.
    fn pre_fill(&mut self, name: &str, now_ms: i64) {
        if self.gix.contains_key(name) || self.groups.len() >= RING_GROUPS_CAP {
            return;
        }
        self.new_cursor(name, now_ms, false);
    }

    fn new_cursor(&mut self, name: &str, now_ms: i64, used: bool) -> u32 {
        // A brand-new group starts at the ring's HEAD, not at its tail: the
        // messages still in RAM are the only history that exists, and there is
        // no `subscriptionMode` here to choose otherwise (§1.2 — no replay, no
        // history, so the concept has no referent). Starting at the tail would
        // make a fan-out subscriber miss everything already buffered for it.
        let i = self.groups.len() as u32;
        self.groups
            .push(GroupState::new(self.head_seq, now_ms, used));
        self.gix.insert(name.to_string(), i);
        i
    }

    /// Drop the pre-filled cursor, never used by its group, that has waited
    /// longest. `false` when there is none. A cursor nobody used owes no
    /// redelivery: dropping it loses nothing a client saw, and if its group
    /// does pop later it starts at the head like any new group. It cannot hold
    /// a lease either (only a pop leases, and a pop marks the cursor used);
    /// the check below keeps it so whatever changes, as `keep_groups` needs.
    fn drop_an_unused_cursor(&mut self) -> bool {
        let mut leased = vec![false; self.groups.len()];
        for (gi, _) in self.lease_at.keys() {
            if let Some(b) = leased.get_mut(*gi as usize) {
                *b = true;
            }
        }
        let Some(victim) = self
            .groups
            .iter()
            .enumerate()
            .filter(|(i, g)| !g.used && !leased[*i])
            .min_by_key(|(i, g)| (g.last_ms, *i))
            .map(|(i, _)| i)
        else {
            return false;
        };
        let keep: Vec<bool> = (0..self.groups.len()).map(|i| i != victim).collect();
        self.keep_groups(&keep);
        true
    }

    /// Drop every group idle for `idle_ms` that holds no lease. Indices are
    /// compacted, so the lease maps are remapped in the same pass. A group that
    /// comes back starts at the head again, like any new group: possibly a
    /// redelivery, which the class allows (§1.4). Returns how many went.
    fn expire_idle_groups(&mut self, now_ms: i64, idle_ms: i64) -> u64 {
        if idle_ms <= 0 || self.groups.is_empty() {
            return 0;
        }
        let mut leased = vec![false; self.groups.len()];
        for (gi, _) in self.lease_at.keys() {
            if let Some(b) = leased.get_mut(*gi as usize) {
                *b = true;
            }
        }
        let keep: Vec<bool> = self
            .groups
            .iter()
            .enumerate()
            .map(|(i, g)| leased[i] || now_ms - g.last_ms < idle_ms)
            .collect();
        let dropped = keep.iter().filter(|k| !**k).count() as u64;
        if dropped == 0 {
            return 0;
        }
        self.keep_groups(&keep);
        dropped
    }

    /// Keep the groups whose `keep` entry is true, compacting the indices and
    /// remapping the lease maps. No group dropped here may hold a lease.
    fn keep_groups(&mut self, keep: &[bool]) {
        let mut remap = vec![u32::MAX; self.groups.len()];
        let old = std::mem::take(&mut self.groups);
        for (i, g) in old.into_iter().enumerate() {
            if keep[i] {
                remap[i] = self.groups.len() as u32;
                self.groups.push(g);
            }
        }
        self.gix.retain(|_, i| match remap.get(*i as usize) {
            Some(&n) if n != u32::MAX => {
                *i = n;
                true
            }
            _ => false,
        });
        // Every leased group was kept, so every lease has a new index.
        for r in self.leases.values_mut() {
            r.gix = remap[r.gix as usize];
        }
        self.lease_at = std::mem::take(&mut self.lease_at)
            .into_iter()
            .map(|((gi, s), k)| ((remap[gi as usize], s), k))
            .collect();
    }

    /// Nothing held, nothing leased, and every group caught up: dropping the
    /// ring loses nothing a client can observe (a recreated ring takes a fresh
    /// seq base and seeds the known groups at its head).
    fn reclaimable(&self, now_ms: i64, idle_ms: i64) -> bool {
        idle_ms > 0
            && now_ms - self.last_ms >= idle_ms
            && self.deque.is_empty()
            && self.leases.is_empty()
            && self
                .groups
                .iter()
                .all(|g| g.redeliver.is_empty() && g.next >= self.next_seq)
    }

    #[inline]
    fn get(&self, seq: u64) -> Option<&Msg> {
        if seq < self.head_seq {
            return None;
        }
        self.deque.get((seq - self.head_seq) as usize)
    }

    /// Retire the head unconditionally, advancing every cursor that had not
    /// reached it and counting the skip (§3.2). Returns `None` on an empty ring,
    /// which is how the eviction loops terminate.
    fn evict_head(&mut self, reason: DropReason) -> Option<Freed> {
        let m = self.deque.pop_front()?;
        let seq = m.seq;
        let bytes = m.payload.len() as i64;
        self.bytes -= bytes;
        self.head_seq = seq + 1;
        for g in self.groups.iter_mut() {
            if g.next <= seq {
                // A message this group already took on an earlier owner is
                // not one it missed.
                if !g.took(seq) {
                    g.skipped += 1;
                }
                g.next = seq + 1;
                g.jump();
            }
            g.redeliver.retain(|&s| s != seq);
            g.attempts.remove(&seq);
        }
        // A leased message that is evicted under its holder cannot be
        // redelivered and its ack can no longer resolve — dropping the lease
        // here is what keeps the deadline map bounded by LIVE messages, and it
        // is why a late ack for it answers `unknown` rather than resurrecting a
        // seq the ring has reused for nothing.
        let doomed: Vec<(i64, u64)> = self
            .leases
            .iter()
            .filter(|(_, r)| r.seq == seq)
            .map(|(k, _)| *k)
            .collect();
        for k in doomed {
            if let Some(r) = self.leases.remove(&k) {
                self.lease_at.remove(&(r.gix, r.seq));
            }
        }
        Some(Freed {
            bytes,
            count: 1,
            by_ttl: (reason == DropReason::Ttl) as u64,
            by_bounds: (reason == DropReason::Bounds) as u64,
        })
    }

    /// §1.7 — head-drop of everything older than `ttl_ms`. The ring is in seq
    /// (= arrival) order, so the expired set is always a PREFIX and this is a
    /// bounded walk from the head, never a scan.
    fn drop_expired(&mut self, now_ms: i64, ttl_ms: i64) -> Freed {
        let mut out = Freed::default();
        if ttl_ms <= 0 {
            return out;
        }
        while let Some(m) = self.deque.front() {
            if now_ms - m.enqueued_ms < ttl_ms {
                break;
            }
            match self.evict_head(DropReason::Ttl) {
                Some(f) => out.merge(f),
                None => break,
            }
        }
        out
    }

    /// The memory the ring may hand back because every group is past it. This is
    /// the NORMAL reclamation path — bounds and ttl are the abnormal ones — and
    /// it is what makes a competing-consumer queue with one group behave like a
    /// plain FIFO whose memory tracks its backlog and not its history.
    ///
    /// With NO groups at all nothing is reclaimed: a queue that has been pushed
    /// to but never popped is holding messages FOR a consumer that has not
    /// arrived yet, and its bound is `maxBytes`/`ttlSeconds`, not this.
    ///
    /// A ring under a hand-over hold frees nothing yet: see `hold_until_ms`.
    fn trim_consumed(&mut self, now_ms: i64) -> Freed {
        let mut out = Freed::default();
        if self.groups.is_empty() || now_ms < self.hold_until_ms {
            return out;
        }
        // The lowest leased seq of every group in ONE pass over the leases,
        // not one pass per group: an ack batch on a ring with many groups and
        // many leases was groups x leases per call.
        let mut lowest: Vec<Option<u64>> = vec![None; self.groups.len()];
        for (gi, s) in self.lease_at.keys() {
            if let Some(slot) = lowest.get_mut(*gi as usize) {
                *slot = Some(slot.map_or(*s, |c| c.min(*s)));
            }
        }
        let mut floor = u64::MAX;
        for (i, g) in self.groups.iter().enumerate() {
            floor = floor.min(g.low_water(lowest[i]));
        }
        while let Some((seq, bytes)) = self.deque.front().map(|m| (m.seq, m.payload.len() as i64)) {
            if seq >= floor {
                break;
            }
            self.deque.pop_front();
            self.bytes -= bytes;
            self.head_seq = self.head_seq.max(seq + 1);
            out.bytes += bytes;
            out.count += 1;
        }
        out
    }

    /// §3.2/M10 — the opportunistic expiry sweep every ring touch runs.
    ///
    /// Expired leases become redeliveries with `attempts + 1`; a group that has
    /// burned `retry_limit` attempts on a seq gives it up (counted as
    /// `eph_dropped_retry`) WITHOUT touching the message, because on a fan-out
    /// ring another group may still be owed it. "Dropped" is therefore always
    /// per-group; the byte is reclaimed by `trim_consumed` once the last group
    /// has given up or moved past.
    fn sweep_leases(&mut self, now_ms: i64, retry_limit: u32) -> LeaseSweep {
        let mut out = LeaseSweep::default();
        let due: Vec<(i64, u64)> = self
            .leases
            .range(..=(now_ms, u64::MAX))
            .map(|(k, _)| *k)
            .collect();
        for k in due {
            let Some(rec) = self.leases.remove(&k) else {
                continue;
            };
            self.lease_at.remove(&(rec.gix, rec.seq));
            let limit = retry_limit;
            let g = &mut self.groups[rec.gix as usize];
            let n = g.attempts.entry(rec.seq).or_insert(0);
            if *n >= limit {
                g.attempts.remove(&rec.seq);
                out.exhausted += 1;
            } else {
                g.redeliver.push_back(rec.seq);
                out.redelivered += 1;
            }
        }
        // Keep each group's redelivery queue in seq order: two leases that
        // expire in the same sweep arrive here in DEADLINE order, which for
        // renewed or out-of-order acks is not arrival order, and §1.4 promises
        // FIFO per (queue, partition).
        if out.redelivered > 0 {
            for g in self.groups.iter_mut() {
                if g.redeliver.len() > 1 {
                    let mut v: Vec<u64> = g.redeliver.drain(..).collect();
                    v.sort_unstable();
                    v.dedup();
                    g.redeliver = v.into();
                }
            }
        }
        out
    }

    /// The nearest lease deadline, for the sweeper's `hint_in_ms` (§3.2).
    fn next_expiry(&self) -> Option<i64> {
        self.leases.keys().next().map(|(d, _)| *d)
    }

    /// Messages this group could still be handed: everything from its cursor to
    /// the tail, plus its pending redeliveries. Pure arithmetic — the deque is
    /// contiguous over `[head_seq, next_seq)` by construction (every eviction
    /// pops the FRONT and advances `head_seq` with it), so no walk is needed.
    fn pending_of(&self, gi: u32) -> i64 {
        let g = &self.groups[gi as usize];
        let from = g.next.max(self.head_seq);
        let taken: u64 = g
            .skip
            .iter()
            .map(|&(a, b)| b.min(self.next_seq).saturating_sub(a.max(from)))
            .sum();
        let forward = self.next_seq.saturating_sub(from).saturating_sub(taken) as i64;
        // Redeliveries below the head were evicted under the group and were
        // already counted as skips; they are not pending, they are gone.
        let back = g.redeliver.iter().filter(|&&s| s >= self.head_seq).count() as i64;
        forward + back
    }

    /// The number a DEPTH READ should publish for this ring.
    ///
    /// With a named group, that group's own backlog. Without one, the WORST
    /// cursor — the same precedence the durable side's depth read applies,
    /// named groups first and `__QUEUE_MODE__` speaking only when no named
    /// group exists — so the two engines answer the same question the same way.
    /// With no cursor at all the answer is the ring's length: nobody has
    /// consumed anything, so everything is owed.
    fn pending_for(&self, group: Option<&str>) -> i64 {
        if let Some(name) = group {
            return match self.gix.get(name) {
                Some(&gi) => self.pending_of(gi),
                // A group with no cursor here owes the whole retained range —
                // the same convention as everywhere else.
                None => self.deque.len() as i64,
            };
        }
        let mut worst: Option<i64> = None;
        for (name, &gi) in self.gix.iter() {
            if name == QUEUE_MODE {
                continue;
            }
            let p = self.pending_of(gi);
            worst = Some(worst.map_or(p, |w: i64| w.max(p)));
        }
        if let Some(w) = worst {
            return w;
        }
        match self.gix.get(QUEUE_MODE) {
            Some(&gi) => self.pending_of(gi),
            None => self.deque.len() as i64,
        }
    }

    /// §3.1 `reset`, at ring level: everything goes, the cursors land on the tail
    /// and the leases are voided. Returns what the caller must refund; the ring
    /// does not own the budgets (see `Freed`).
    fn wipe(&mut self) -> Freed {
        let freed = Freed {
            bytes: self.bytes,
            count: self.deque.len() as i64,
            by_ttl: 0,
            by_bounds: 0,
        };
        self.deque.clear();
        self.bytes = 0;
        self.head_seq = self.next_seq;
        self.leases.clear();
        self.lease_at.clear();
        for g in self.groups.iter_mut() {
            g.next = self.next_seq;
            g.redeliver.clear();
            g.attempts.clear();
            g.skip.clear();
        }
        freed
    }

    /// Empty the ring INTO a hand-over: the messages, and every group's position
    /// as offsets from the first one. A leased message travels as a redelivery,
    /// and what a group already took on an earlier owner travels as `skip`.
    ///
    /// A pre-filled cursor travels too, marked as such: a subscriber parked on
    /// the queue before the partition existed owns nothing else here, and
    /// without it the partition would land on its new owner with no place for
    /// that subscriber. Whether it is still kept there depends on when its
    /// group was last seen ([`GroupExport::seen_ms`], filled in by the caller,
    /// which has the queue's name list): until 2026-12-07 every cursor
    /// travelled as a reader and every name came back as just seen, and a
    /// broker restart brought 256 departed names back within minutes (prod
    /// 2026-12-03).
    fn export(&mut self) -> (Vec<(i64, Box<[u8]>)>, Vec<GroupExport>, Freed) {
        let base = self.head_seq;
        let mut names = vec![String::new(); self.groups.len()];
        for (n, &i) in &self.gix {
            names[i as usize] = n.clone();
        }
        let mut groups = Vec::with_capacity(self.groups.len());
        for (i, g) in self.groups.iter_mut().enumerate() {
            g.jump();
            let mut redeliver: Vec<u64> = g
                .redeliver
                .iter()
                .filter(|&&s| s >= base)
                .map(|&s| s - base)
                .collect();
            for (gi, s) in self.lease_at.keys() {
                if *gi == i as u32 && *s >= base {
                    redeliver.push(s - base);
                }
            }
            redeliver.sort_unstable();
            redeliver.dedup();
            groups.push(GroupExport {
                name: std::mem::take(&mut names[i]),
                next: g.next.saturating_sub(base),
                redeliver,
                attempts: g
                    .attempts
                    .iter()
                    .filter(|(s, _)| **s >= base)
                    .map(|(s, n)| (s - base, *n))
                    .collect(),
                skipped: g.skipped,
                skip: g
                    .skip
                    .iter()
                    .filter(|&&(_, to)| to > base)
                    .map(|&(from, to)| (from.max(base) - base, to - base))
                    .collect(),
                pre_filled: !g.used,
                // A reader's own last pop here; a pre-filled cursor's group is
                // only known from the queue's name list.
                seen_ms: g.used.then_some(g.last_ms),
            });
        }
        let freed = Freed {
            bytes: self.bytes,
            count: self.deque.len() as i64,
            by_ttl: 0,
            by_bounds: 0,
        };
        let msgs = self
            .deque
            .drain(..)
            .map(|m| (m.enqueued_ms, Vec::from(m.payload).into_boxed_slice()))
            .collect();
        self.bytes = 0;
        self.head_seq = self.next_seq;
        self.leases.clear();
        self.lease_at.clear();
        for g in self.groups.iter_mut() {
            g.next = self.next_seq;
            g.redeliver.clear();
            g.attempts.clear();
            g.skip.clear();
        }
        (msgs, groups, freed)
    }

    /// Take a handed-over ring's messages at the tail.
    ///
    /// Into a ring with nothing in it and nothing in flight (the usual case:
    /// at most a parked pop got here first) every group resumes exactly where
    /// it was. Into a ring that already took new pushes (the seconds while
    /// nodes disagree) the messages land after them, reordered (§1.4); each
    /// group keeps its cursor here, jumps over the old messages it already
    /// took on the old owner, and gets back as a redelivery what it held there
    /// unacked. Until 2026-11-16 the old positions were dropped in that case
    /// and a group was handed again everything the old ring still held
    /// (Jepsen W20: commitOnDelivery messages delivered twice).
    ///
    /// The old ring brings the cursors of the groups that read the partition
    /// there, so the hand-over hold ends here ([`HANDOVER_HOLD_MS`]).
    ///
    /// A cursor the old ring was only pre-filled with lands pre-filled again,
    /// and only for a group seen popping at or after `seen_since_ms`: never in
    /// the place of another cursor, and never as a reader, so a group that
    /// pops here can still take it.
    fn adopt(
        &mut self,
        msgs: Vec<(i64, Box<[u8]>)>,
        groups: &[GroupExport],
        now_ms: i64,
        seen_since_ms: i64,
    ) {
        let fresh = self.deque.is_empty() && self.leases.is_empty();
        let base = self.next_seq;
        self.last_ms = now_ms;
        for (enqueued_ms, payload) in msgs {
            let seq = self.next_seq;
            self.next_seq += 1;
            if self.deque.is_empty() {
                self.head_seq = seq;
            }
            self.bytes += payload.len() as i64;
            self.deque.push_back(Msg {
                seq,
                payload: bytes::Bytes::from(payload),
                enqueued_ms,
            });
        }
        let end = self.next_seq;
        let at = |offset: u64| base.saturating_add(offset).min(end);
        for g in groups {
            let gi = if g.pre_filled {
                // A place kept for a group that never read the partition, so
                // nothing to resume: the cursor this ring already has for the
                // name (pre-filled or a reader here) stays as it is.
                let recent = g.seen_ms.is_some_and(|s| s >= seen_since_ms);
                if !recent || self.gix.contains_key(&g.name) || self.groups.len() >= RING_GROUPS_CAP
                {
                    continue;
                }
                self.new_cursor(&g.name, now_ms, false)
            } else {
                // A group that read the partition takes the place of one this
                // ring was only pre-filled with. Past a cap of such groups it
                // travels without its cursor: it rejoins at the head when it
                // pops, like any new group.
                let Some(gi) = self.group(&g.name, now_ms) else {
                    continue;
                };
                gi
            };
            let st = &mut self.groups[gi as usize];
            let redeliver = g
                .redeliver
                .iter()
                .map(|&o| base.saturating_add(o))
                .filter(|s| *s < end);
            let attempts = g
                .attempts
                .iter()
                .filter(|(o, _)| base.saturating_add(*o) < end)
                .map(|&(o, n)| (base + o, n));
            let skips = g.skip.iter().map(|&(from, to)| (at(from), at(to)));
            if fresh {
                st.next = at(g.next);
                st.redeliver = redeliver.collect();
                st.attempts = attempts.collect();
                st.skip.clear();
                st.add_skips(skips);
            } else {
                // The cursor stays where it is here; the old messages it took
                // are a range it jumps over when it gets there.
                st.add_skips(std::iter::once((base, at(g.next))).chain(skips));
                st.redeliver.extend(redeliver);
                let mut v: Vec<u64> = st.redeliver.drain(..).collect();
                v.sort_unstable();
                v.dedup();
                st.redeliver = v.into();
                st.attempts.extend(attempts);
            }
            st.skipped += g.skipped;
            st.jump();
        }
        if !groups.is_empty() {
            self.hold_until_ms = 0;
        }
    }
}

#[derive(Default, Debug, PartialEq, Eq)]
struct LeaseSweep {
    redelivered: u64,
    exhausted: u64,
}

// ===========================================================================
// Queues
// ===========================================================================

struct EqQueue {
    /// Bare name, without the `eph:` prefix — what the wire says and what a log
    /// line should print.
    name: String,
    config: Mutex<QueueConfig>,
    partitions: Mutex<HashMap<String, Arc<Mutex<Ring>>>>,
    /// Per-QUEUE occupancy (§1.6 rung 1), summed across partitions.
    bytes: Budget,
    length: Budget,
    /// The group names this queue has been popped with, each with the epoch ms
    /// it last popped, so a ring created LATER is born with a cursor at its
    /// head for every group that popped within `implicit_idle_ms`.
    ///
    /// This is what makes fan-out survive the parking race, and it is the whole
    /// reason the list exists. Without it: two subscribers park on an empty
    /// inbox, a push creates the ring and wakes both, the faster one takes the
    /// message and the reclaim frees it before the slower one has registered a
    /// cursor — so a fan-out consumer misses a message for being 50 µs late.
    /// A group's cursor cannot be created before the ring is, but its NAME can,
    /// and the name is all the pre-filling needs.
    ///
    /// Only names seen within the idle window are pre-filled, the window after
    /// which the backstop also expires an idle cursor: a group that has not
    /// popped for that long is not parked, and a cursor for it would only hold
    /// every message behind it. Until 2026-12-07 every name ever seen was kept
    /// and pre-filled, and a queue whose consumers each used their own name
    /// (one per pod) filled every new ring with groups long gone.
    known_groups: Mutex<HashMap<String, i64>>,
    /// False = implicit (§1.1 tier 1), and therefore garbage-collectable.
    declared: AtomicBool,
    last_touch_ms: AtomicI64,
    /// PER-QUEUE drop counters (§5.3: the dashboard's `drops` column). The
    /// process-wide `Metrics` counters answer "is this cell dropping?"; these
    /// answer "WHICH queue is", which is the question an operator actually has,
    /// and a Prometheus label per queue is the cardinality §14.1 forbids. They
    /// are three and not one for the same reason the global ones are: bounds
    /// means the queue is too small, ttl that the consumer is too slow, retry
    /// that the handlers are failing.
    dropped_bounds: AtomicU64,
    dropped_ttl: AtomicU64,
    dropped_retry: AtomicU64,
}

/// Bound on `known_groups`. Fan-out cardinality is small by nature (one group
/// per subscriber ROLE, not per subscriber), and the name comes from the client,
/// so an unbounded list is a per-queue memory pin anyone can grow. A full list
/// first forgets the names unseen for the idle window; past that a new name is
/// not remembered: it still gets a cursor the moment it pops a live ring.
const KNOWN_GROUPS_CAP: usize = 256;

impl EqQueue {
    /// The partition's ring iff it exists. Split from `ring_or_create` rather
    /// than taking a `create: bool`, because creating one now costs a seq base
    /// (below) and a flag would make every read-only caller look like it might
    /// spend one.
    fn ring(&self, partition: &str) -> Option<Arc<Mutex<Ring>>> {
        self.partitions.lock().unwrap().get(partition).cloned()
    }

    /// Get-or-create. `base` is called ONLY on the create path. A new ring is
    /// pre-filled with a cursor for every group that popped this queue at or
    /// after `seen_since_ms` ([`Ephemeral::names_seen_since`]).
    fn ring_or_create(
        &self,
        partition: &str,
        now_ms: i64,
        hold_until_ms: i64,
        seen_since_ms: i64,
        base: impl FnOnce() -> u64,
    ) -> Arc<Mutex<Ring>> {
        if let Some(r) = self.ring(partition) {
            return r;
        }
        // Snapshot the names OUTSIDE the partitions lock: `known_groups` is
        // taken by pop on a path that already holds nothing, and taking the two
        // in a fixed order here (known_groups, then partitions) keeps the pair
        // acyclic without anyone having to remember which.
        let mut seed: Vec<String> = self
            .known_groups
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, seen)| **seen >= seen_since_ms)
            .map(|(name, _)| name.clone())
            .collect();
        // Sorted, so a ring's cursors come in an order that does not depend on
        // hash iteration.
        seed.sort_unstable();
        let start = base();
        let mut p = self.partitions.lock().unwrap();
        p.entry(partition.to_string())
            .or_insert_with(|| {
                let mut r = Ring::new(start, now_ms);
                r.hold_until_ms = hold_until_ms;
                // `known_groups` is capped at the ring's own group cap, so
                // every pre-filled name fits.
                for g in &seed {
                    r.pre_fill(g, now_ms);
                }
                Arc::new(Mutex::new(r))
            })
            .clone()
    }

    /// Remember that `group` popped this queue at `seen_ms` (a pop here: now;
    /// a moved ring: when the old owner last saw it), for the rings this queue
    /// does not have yet. A full list first forgets the names last seen
    /// before `seen_since_ms`; past that a new name is dropped silently, the
    /// only visible consequence being the pre-filling it would have had.
    fn remember_group(&self, group: &str, seen_ms: i64, seen_since_ms: i64) {
        let mut g = self.known_groups.lock().unwrap();
        if let Some(seen) = g.get_mut(group) {
            *seen = (*seen).max(seen_ms);
            return;
        }
        if g.len() >= KNOWN_GROUPS_CAP {
            g.retain(|_, seen| *seen >= seen_since_ms);
            if g.len() >= KNOWN_GROUPS_CAP {
                return;
            }
        }
        g.insert(group.to_string(), seen_ms);
    }

    fn partition_names(&self) -> Vec<String> {
        let mut v: Vec<String> = self.partitions.lock().unwrap().keys().cloned().collect();
        // Sorted, so a partition-less pop visits partitions in an order that
        // does not depend on hash iteration: a batch assembled differently on
        // every call is untestable and, worse, starves whichever partition the
        // hasher happens to visit last under a small batch.
        v.sort_unstable();
        v
    }

    #[inline]
    fn touch(&self, now_ms: i64) {
        self.last_touch_ms.store(now_ms, Ordering::Relaxed);
    }

    /// Distinct consumer groups this queue has been popped with (a full list
    /// forgets the ones unseen for the idle window). Read from `known_groups`
    /// and not from a ring's `gix`, because the list is the union over
    /// partitions and survives a ring that has been collected — which is what
    /// a fan-out operator wants to count.
    fn group_count(&self) -> usize {
        self.known_groups.lock().unwrap().len()
    }

    fn drops(&self) -> (u64, u64, u64) {
        (
            self.dropped_bounds.load(Ordering::Relaxed),
            self.dropped_ttl.load(Ordering::Relaxed),
            self.dropped_retry.load(Ordering::Relaxed),
        )
    }
}

/// A token bucket over PUSHED MESSAGES per second (§1.6 rung 2).
///
/// A near-copy of `quota.rs`'s, and deliberately not a shared one: that bucket
/// spends exactly one token per CALL, because a KV batch is one commit however
/// many ops it carries. Here the unit is the MESSAGE — a push of 10 000 costs
/// 10 000 — since what the rate bounds is arrival into RAM, and a per-call
/// bucket would be defeated by batching, which this class encourages.
#[derive(Debug)]
struct RateBucket {
    tokens: f64,
    last_ms: i64,
}

impl RateBucket {
    fn new(burst: u32) -> RateBucket {
        RateBucket {
            tokens: burst as f64,
            last_ms: crate::util::now_epoch_ms(),
        }
    }

    /// Spend `n` tokens, refilling first. `Retry-After` is never zero: it reads
    /// as "immediately" and produces a spin against a cell that just said no.
    fn take(&mut self, n: f64, rate: u32, burst: u32) -> crate::quota::Verdict {
        use crate::quota::Verdict;
        let now = crate::util::now_epoch_ms();
        let dt = (now - self.last_ms).max(0) as f64 / 1000.0;
        self.last_ms = now;
        self.tokens = (self.tokens + dt * rate as f64).min(burst as f64);
        if self.tokens >= n {
            self.tokens -= n;
            return Verdict::Allow;
        }
        let need = n - self.tokens;
        let secs = if rate == 0 { 1.0 } else { need / rate as f64 };
        Verdict::RateLimited(secs.ceil().max(1.0) as u32)
    }
}

/// Per-tenant occupancy AND allowance (§1.6 rung 2), in one place because the
/// two are read together on every push and a split would be two locks.
///
/// `Budget::cap == 0` is unlimited, which is what an ungranted tenant carries on
/// an OSS cell: the rung is inert rather than a denial, so a self-hosted operator
/// is never gated by a table nobody writes. `granted` is the OTHER half and is
/// the one that bites in cloud — with `require_grant` on, its absence is a
/// refusal, not a permission.
struct TenantUsage {
    bytes: Budget,
    queues: AtomicI64,
    /// `max_queues` from the grant row. 0 = unlimited.
    queues_cap: AtomicI64,
    /// Does a grant row exist for this tenant? Written only by the refresh.
    granted: AtomicBool,
    /// The row's `enabled` column. Meaningless while `granted` is false.
    enabled: AtomicBool,
    /// The row's `max_msgs_per_sec`, 0 = use the cell default.
    rate_per_s: AtomicU32,
    rate: Mutex<RateBucket>,
}

// ===========================================================================
// The engine
// ===========================================================================

/// A refusal that has to become an HTTP status. Deliberately NOT rendered here:
/// the handler owns the `{error, code}` envelope, and an engine that returned
/// `Response` could not be unit-tested without an HTTP stack.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refusal {
    /// §1.6 rung 1, `policy = reject`. 429 `queue_full`.
    QueueFull,
    /// §1.6 rung 3, the cell ceiling. 503 `ephemeral_unavailable`.
    NoRoom,
    /// `QUEEN_EPHEMERAL_MAX_QUEUES` live queues already. 503
    /// `ephemeral_queue_limit`: a cell condition, gone when inboxes are collected.
    TooManyQueues,
    /// §1.6 rung 2. Unreachable until the grant ladder lands; the variant exists
    /// so the handler's match is already exhaustive over the real taxonomy.
    TenantQuota,
}

/// The byte budget of one pop answer (`QUEEN_EPHEMERAL_POP_MAX_BYTES`).
struct PopBudget {
    used: usize,
    max: usize,
    /// The answer has nothing yet, so its first message is taken whatever
    /// its size.
    take_one: bool,
}

impl PopBudget {
    fn fits(&self, len: usize) -> bool {
        (self.take_one && self.used == 0) || self.used.saturating_add(len) <= self.max
    }

    fn spend(&mut self, len: usize) {
        self.used = self.used.saturating_add(len);
        // Past the first message the budget alone decides, so a run of empty
        // payloads after it is still bounded by `max`.
        self.take_one = false;
    }

    fn spent(&self) -> bool {
        !self.take_one && self.used >= self.max
    }
}

/// One message on its way out.
pub struct Delivered {
    pub id: String,
    pub partition: String,
    /// A reference to the ring's copy, not a second one.
    pub payload: bytes::Bytes,
    pub attempts: u32,
}

/// What an ack said about one id (§1.3). `dlq` is deliberately absent: there is
/// no DLQ in this class (§9), so accepting the word would promise storage that
/// does not exist.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AckStatus {
    Completed,
    Failed,
    Retry,
}

impl AckStatus {
    /// Absent status = completed, the durable wire's rule
    /// (`handlers::normalize_ack_status`). Anything unrecognized is a nack, for
    /// the same reason it is there: a typo must not silently retire a message.
    pub fn parse(s: Option<&str>) -> AckStatus {
        match s {
            None => AckStatus::Completed,
            Some("completed" | "success" | "acked" | "ok") => AckStatus::Completed,
            Some("retry") => AckStatus::Retry,
            Some(_) => AckStatus::Failed,
        }
    }
}

/// The per-id answer of §3.1. A CLOSED vocabulary of four, and every terminal
/// outcome is `Acked`:
///
///   * `Acked` — the ack was applied and the message is retired. That
///     includes a `failed` whose attempts were already spent: the message is
///     gone and `eph_dropped_retry` is where that is visible, because
///     inventing a fifth outcome would break every client that matches this
///     enum.
///   * `Redelivered` — the ack was applied and the message comes back.
///   * `Stale` — the id was minted by another incarnation (§3.1). Never an
///     error: this is the fencing that survives restarts.
///   * `Unknown` — our epoch, but no live lease: already acked, already
///     expired and redelivered to someone else, or evicted.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AckOutcome {
    Acked,
    Redelivered,
    Stale,
    Unknown,
}

impl AckOutcome {
    pub fn as_str(self) -> &'static str {
        match self {
            AckOutcome::Acked => "acked",
            AckOutcome::Redelivered => "redelivered",
            AckOutcome::Stale => "stale",
            AckOutcome::Unknown => "unknown",
        }
    }
}

/// One row of `GET /api/v1/ephemeral/queues` (§3.1, §5.3).
///
/// The columns are this class's own truth and are deliberately NOT the durable
/// listing's: there is no `pending` vs `retained` split (nothing is retained), no
/// DLQ (§9) and no lag. `declared` is the tier of §1.1, and it is
/// the one column that tells an operator whether a queue survives a restart —
/// as configuration, never as contents.
#[derive(Clone, Debug)]
pub struct QueueStat {
    pub name: String,
    pub declared: bool,
    pub depth: i64,
    pub bytes: i64,
    pub partitions: i64,
    pub groups: i64,
    pub dropped_bounds: u64,
    pub dropped_ttl: u64,
    pub dropped_retry: u64,
    pub config: QueueConfig,
}

/// `GET /api/v1/ephemeral/queues/:queue/depth` (§3.1).
#[derive(Clone, Debug)]
pub struct Depth {
    pub queue: String,
    pub declared: bool,
    pub pending: i64,
    pub partitions_pending: i64,
    pub bytes: i64,
    pub partitions: Vec<PartitionDepth>,
    pub groups: Vec<GroupDepth>,
}

#[derive(Clone, Debug)]
pub struct PartitionDepth {
    pub partition: String,
    pub pending: i64,
    pub bytes: i64,
}

/// Per-group backlog AND the skip counter (§3.2). `skipped` is on the depth read
/// and not only in a log line because for a fan-out consumer it is the
/// difference between "slow" and "lost data", and this class's whole contract is
/// that the second is legal — so it has to be legible.
#[derive(Clone, Debug)]
pub struct GroupDepth {
    pub group: String,
    pub pending: i64,
    pub skipped: u64,
}

/// One row of the grant table (§1.6 rung 2, §2). `None` is UNLIMITED — the same
/// convention as the proxy's plan columns and as `quota.rs::Limits`.
#[derive(Clone, Debug)]
pub struct Grant {
    pub tenant: String,
    pub enabled: bool,
    pub max_bytes: Option<i64>,
    pub max_queues: Option<i64>,
    pub max_msgs_per_sec: Option<i64>,
}

/// What one sweeper pass did, for its log line and its next-wake hint.
#[derive(Default, Debug)]
pub struct Sweep {
    pub redelivered: u64,
    pub exhausted: u64,
    pub dropped_ttl: u64,
    pub gc_queues: u64,
    /// Messages dropped with implicit queues collected by
    /// `QUEEN_EPHEMERAL_IMPLICIT_TTL_S` while they still held them.
    pub gc_dropped: u64,
    /// Idle empty rings and idle consumer groups collected inside live queues.
    pub gc_rings: u64,
    pub gc_groups: u64,
    /// Epoch ms of the nearest known lease expiry, for `sweeper::hint_in_ms`.
    pub next_expiry_ms: Option<i64>,
}

pub struct Ephemeral {
    queues: Mutex<HashMap<String, Arc<EqQueue>>>,
    global: Budget,
    tenants: Mutex<HashMap<String, TenantUsage>>,
    epoch: u64,
    /// Next seq base to hand a freshly created ring — see [`next_ring_base`].
    ring_seq_base: std::sync::atomic::AtomicU64,
    knobs: Knobs,
    metrics: Arc<Metrics>,
    /// `sweeper::hint_in_ms`, injected rather than called directly.
    ///
    /// `sweeper` is declared in `main.rs` and NOT in `lib.rs` — the embedded
    /// broker has no sweeper at all — so a direct call would not compile for the
    /// library target. Injecting it also states the truth: the hint is a latency
    /// optimization for a loop that may not exist, and the on-touch sweep is the
    /// correctness floor either way. Same shape as `Notifier::attach_transport`.
    wake_hint: OnceLock<fn(i64)>,
    /// §3.7 — who serves which partition, from the raft members' view
    /// ([`Ephemeral::set_placement`]). `None`: no live peer to share with, so
    /// every partition is local — the single-node and embedded path.
    placement: std::sync::RwLock<Option<Arc<Placement>>>,
    /// Set on SIGTERM: this node owns nothing any more and hands every ring to
    /// the next owner ([`Ephemeral::set_leaving`]).
    leaving: AtomicBool,
    /// Peers that announced they are leaving: they are out of the placement
    /// before raft notices they are gone.
    excluded: Mutex<HashMap<String, Exclusion>>,
    /// Peers whose listener answered the readiness probe, at the address it
    /// answered on, with the incarnation that answered. Raft hears a restarted
    /// node before its HTTP listener is up; a peer takes partitions only once
    /// it is in here ([`Ephemeral::admit`]).
    ready: Mutex<HashMap<String, (String, Option<u64>)>>,
    /// Peers with a readiness probe in flight: one at a time each.
    probing: Mutex<std::collections::HashSet<String>>,
    /// Rings detached for their new owner and not shipped yet ([`Handover`]).
    outbox: Mutex<Vec<Handover>>,
    /// Rings taken out of the outbox and not landed yet: being shipped, or
    /// waiting to retry. A drain waits for them.
    shipping: std::sync::atomic::AtomicUsize,
    /// Wakes the placement loop early: a hand-over queued, a drain notice.
    kick: tokio::sync::Notify,
    /// `QUEEN_EPHEMERAL_IMPLICIT_TTL_S` in ms (0 = off). A field and not a
    /// knob read, so the engine tests can set it.
    implicit_ttl_ms: AtomicI64,
    /// `QUEEN_EPHEMERAL_MAX_QUEUES` (0 = off).
    max_queues: std::sync::atomic::AtomicUsize,
    /// The backstop's place in the queue map: the keys the pass in progress
    /// has not visited yet. One key snapshot per PASS, `SWEEP_BATCH` queues
    /// per tick, instead of every key cloned every second.
    sweep_cursor: Mutex<Vec<String>>,
    /// Epoch ms until which partitions may still be moving to or from this
    /// node: a peer said it is leaving, the placement changed, or this node
    /// has just started in a cluster ([`Ephemeral::unsettle`]). 0: settled.
    unsettled_until_ms: AtomicI64,
}

impl Ephemeral {
    pub fn new(knobs: Knobs, metrics: Arc<Metrics>) -> Arc<Ephemeral> {
        Arc::new(Ephemeral {
            queues: Mutex::new(HashMap::new()),
            global: Budget::new(knobs.global_max_bytes),
            tenants: Mutex::new(HashMap::new()),
            // M4 — the boot incarnation id. Random and not derived from
            // `server_id` or the pid: two brokers on one host, and one broker
            // restarted into the same pid, must be distinguishable, and both
            // `lease::holder_id` and the maintenance fence get that wrong for
            // this purpose.
            epoch: rand::random::<u64>(),
            ring_seq_base: std::sync::atomic::AtomicU64::new(0),
            knobs,
            metrics,
            wake_hint: OnceLock::new(),
            placement: std::sync::RwLock::new(None),
            leaving: AtomicBool::new(false),
            excluded: Mutex::new(HashMap::new()),
            ready: Mutex::new(HashMap::new()),
            probing: Mutex::new(std::collections::HashSet::new()),
            outbox: Mutex::new(Vec::new()),
            shipping: std::sync::atomic::AtomicUsize::new(0),
            kick: tokio::sync::Notify::new(),
            implicit_ttl_ms: AtomicI64::new(implicit_ttl_ms_env()),
            max_queues: std::sync::atomic::AtomicUsize::new(max_queues_env()),
            sweep_cursor: Mutex::new(Vec::new()),
            unsettled_until_ms: AtomicI64::new(0),
        })
    }

    /// Wire the sweeper's waker. Only the first call wins; safe to never call.
    pub fn attach_wake_hint(&self, f: fn(i64)) {
        let _ = self.wake_hint.set(f);
    }

    #[inline]
    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    #[inline]
    pub fn knobs(&self) -> &Knobs {
        &self.knobs
    }

    #[inline]
    pub fn global_bytes(&self) -> i64 {
        self.global.used()
    }

    /// `QUEEN_EPHEMERAL_MAX_BYTES` as it is actually in force. Published next to
    /// `global_bytes` by the operator endpoint: a byte count with no ceiling
    /// beside it is a number nobody can act on at three in the morning.
    #[inline]
    pub fn global_cap(&self) -> i64 {
        self.global.cap()
    }

    pub fn queue_count(&self) -> usize {
        self.queues.lock().unwrap().len()
    }

    /// The composite key of one ephemeral queue. EVERY map in this engine is
    /// keyed by this and nothing else (M5); a bare name would let one tenant
    /// read another's inbox on a shared cell.
    pub fn qkey(tenant: &str, name: &str) -> String {
        crate::handlers::tenant_queue_key(tenant, &format!("{EPH_PREFIX}{name}"))
    }

    /// The seq a NEWLY CREATED ring starts numbering at, so that no two
    /// incarnations of the same (queue, partition) inside one broker
    /// incarnation ever mint the same id.
    ///
    /// WHY THIS IS NOT ZERO, which is the obvious answer and is wrong. The
    /// epoch (§3.1) fences ids across a RESTART, but an implicit queue is also
    /// garbage-collected while the process lives (§1.1): idle, empty, gone —
    /// and the next push recreates it. With rings starting at 0 every time, an
    /// ack a client buffered before the collection would name `…:Default:0`,
    /// which the recreated ring has just handed to somebody else, and a
    /// `completed` would retire a message nobody processed. That is silent
    /// message loss, not the duplication-or-loss §1.4 declares legal.
    ///
    /// The stride is per RING INCARNATION and the counter is monotone, so the
    /// hazard needs an old ring to have consumed a whole stride — 268 million
    /// messages in one (queue, partition) incarnation — before the collision is
    /// even representable. Ids are opaque to clients (§3.1), so paying for it
    /// with large numbers costs nothing.
    fn next_ring_base(&self) -> u64 {
        const RING_SEQ_STRIDE: u64 = 1 << 28;
        self.ring_seq_base
            .fetch_add(RING_SEQ_STRIDE, Ordering::Relaxed)
    }

    fn hint(&self, delay_ms: i64) {
        if let Some(f) = self.wake_hint.get() {
            f(delay_ms);
        }
    }

    // -------------------------------------------------------------- queues

    fn lookup(&self, tenant: &str, name: &str, create: bool) -> Option<Arc<EqQueue>> {
        if create {
            return self.get_or_create(tenant, name).ok();
        }
        self.queues
            .lock()
            .unwrap()
            .get(&Self::qkey(tenant, name))
            .cloned()
    }

    /// Get-or-create with the reason a creation was refused: the tenant's
    /// `max_queues` or a full tenant map (`NoRoom`, as before), the cell's
    /// queue count (`TooManyQueues`) or no cell room for the queue's own
    /// overhead (`NoRoom`).
    fn get_or_create(&self, tenant: &str, name: &str) -> Result<Arc<EqQueue>, Refusal> {
        let key = Self::qkey(tenant, name);
        {
            let q = self.queues.lock().unwrap();
            if let Some(x) = q.get(&key) {
                return Ok(x.clone());
            }
        }
        // §1.6 rung 2, the OBJECT half: `max_queues` counts declared plus live
        // implicit (§1.1). Checked HERE, on the auto-vivify path, because that is
        // the only place a queue is born — a check in the `configure` verb alone
        // would bound the tier that costs one row and leave unbounded the tier
        // that costs a ring each.
        if !self
            .with_tenant(tenant, |t| {
                let cap = t.queues_cap.load(Ordering::Relaxed);
                cap <= 0 || t.queues.load(Ordering::Relaxed) < cap
            })
            .unwrap_or(false)
        {
            return Err(Refusal::NoRoom);
        }
        let fresh = Arc::new(EqQueue {
            name: name.to_string(),
            config: Mutex::new(QueueConfig::from_knobs(&self.knobs)),
            partitions: Mutex::new(HashMap::new()),
            bytes: Budget::new(self.knobs.queue_max_bytes),
            length: Budget::new(self.knobs.queue_max_length),
            known_groups: Mutex::new(HashMap::new()),
            declared: AtomicBool::new(false),
            last_touch_ms: AtomicI64::new(crate::util::now_epoch_ms()),
            dropped_bounds: AtomicU64::new(0),
            dropped_ttl: AtomicU64::new(0),
            dropped_retry: AtomicU64::new(0),
        });
        let mut q = self.queues.lock().unwrap();
        if let Some(x) = q.get(&key) {
            // Lost the race to another creator: theirs is the queue.
            return Ok(x.clone());
        }
        let max = self.max_queues.load(Ordering::Relaxed);
        if max > 0 && q.len() >= max {
            return Err(Refusal::TooManyQueues);
        }
        // The queue's own RAM, charged to the cell like a message's. An atomic
        // CAS and no lock, so it is safe under the map lock.
        if !self.global.charge(QUEUE_OVERHEAD) {
            return Err(Refusal::NoRoom);
        }
        q.insert(key, fresh.clone());
        let n = q.len() as i64;
        drop(q);
        // Only on a real creation (the race loser returned above): two racing
        // pushes to the same new inbox must not count it twice, which for the
        // per-tenant `max_queues` grant would be a refusal the tenant cannot
        // explain.
        self.metrics.eph_queues.store(n, Ordering::Relaxed);
        let _ = self.with_tenant(tenant, |t| {
            t.queues.fetch_add(1, Ordering::Relaxed);
        });
        Ok(fresh)
    }

    /// Run `f` against this tenant's usage, creating the entry on first sight.
    ///
    /// `None` means THE MAP IS FULL and this tenant is not already in it — the
    /// `quota.rs` §9.4 point 2 rule, restated because it is the one that looks
    /// like a bug: the cap DENIES rather than evicting. Under a tenant id that is
    /// opaque and unvalidated (`tenant.rs`), an evicting map is an unbounded map
    /// with extra steps, and every rotated header would be handed a fresh budget.
    /// Every caller here fails CLOSED on `None`; the honest 503 for it is
    /// produced one level up, by `gate_grant`, which is what the ladder calls
    /// before any of this runs.
    fn with_tenant<R>(&self, tenant: &str, f: impl FnOnce(&TenantUsage) -> R) -> Option<R> {
        let mut m = self.tenants.lock().unwrap();
        if !m.contains_key(tenant) && m.len() >= self.knobs.max_tenants {
            return None;
        }
        let e = m.entry(tenant.to_string()).or_insert_with(|| TenantUsage {
            // 0 = unlimited, until a grant row says otherwise. The rung is inert
            // rather than a denial for an ungranted tenant on an OSS cell, so
            // nobody is gated by a table nobody writes.
            bytes: Budget::new(0),
            queues: AtomicI64::new(0),
            queues_cap: AtomicI64::new(0),
            granted: AtomicBool::new(false),
            enabled: AtomicBool::new(true),
            rate_per_s: AtomicU32::new(0),
            rate: Mutex::new(RateBucket::new(self.knobs.burst)),
        });
        Some(f(e))
    }

    // -------------------------------------------------------- the grant rungs

    /// Rung 2 alone: is this tenant allowed on the surface at all?
    ///
    /// Called through `switches::decide_ephemeral`, never directly from a
    /// handler — the order of the rungs is decided in one place or it is decided
    /// in several.
    pub fn gate_grant(&self, tenant: &str) -> crate::quota::Verdict {
        use crate::quota::Verdict;
        let seen = self.with_tenant(tenant, |t| {
            (
                t.granted.load(Ordering::Relaxed),
                t.enabled.load(Ordering::Relaxed),
            )
        });
        // The map is full and this tenant is new: a CELL condition, not the
        // tenant's doing, so it takes the cell's status (503) and not a 403.
        let Some((granted, enabled)) = seen else {
            return Verdict::NoRoom;
        };
        if self.knobs.require_grant && !granted {
            return Verdict::NotGranted;
        }
        if granted && !enabled {
            return Verdict::NotGranted;
        }
        Verdict::Allow
    }

    /// Rungs 2 and 3 for a push of `n` messages: the grant, then the per-tenant
    /// message rate. The BYTE allowance is not tested here — it is charged
    /// atomically inside `push`, where the bytes are (see `decide_ephemeral`).
    pub fn gate_push(&self, tenant: &str, n: i64) -> crate::quota::Verdict {
        use crate::quota::Verdict;
        let v = self.gate_grant(tenant);
        if v != Verdict::Allow {
            return v;
        }
        // A push of nothing is not an arrival and costs no token: the SDK's
        // buffered sink can legally flush an empty batch on close.
        if n <= 0 {
            return Verdict::Allow;
        }
        self.with_tenant(tenant, |t| {
            // A grant row's rate is its own burst — `quota.rs::write_rate`'s
            // rule, and for its reason: the cell default gets a burst because an
            // operator sized the pair together, while a plan carries ONE number
            // and inventing a multiplier for it would let a tenant exceed the
            // figure its plan actually names.
            let per_row = t.rate_per_s.load(Ordering::Relaxed);
            let (rate, burst) = if per_row > 0 {
                (per_row, per_row.max(1))
            } else {
                (self.knobs.rate, self.knobs.burst)
            };
            // Clamped to the burst: a single batch larger than the bucket could
            // ever hold would be refused for ever, with a `Retry-After` that
            // never comes true. The edge cap on items per call is the real bound
            // on that shape; this one only has to be non-starving.
            let want = (n as f64).min(burst as f64);
            t.rate.lock().unwrap().take(want, rate, burst)
        })
        .unwrap_or(Verdict::NoRoom)
    }

    /// SEAM (T1b): `configure` and the boot load of declared configs. Creating
    /// the queue here is what makes a declared queue exist "as configured but
    /// empty" across a restart (§1.2).
    pub fn set_config(&self, tenant: &str, name: &str, opts: QueueOptions, declared: bool) {
        let Some(q) = self.lookup(tenant, name, true) else {
            return;
        };
        let base = QueueConfig::from_knobs(&self.knobs);
        let cfg = opts.apply(base, &self.knobs);
        *q.config.lock().unwrap() = cfg;
        q.bytes.set_cap(cfg.max_bytes);
        q.length.set_cap(cfg.max_length);
        if declared {
            q.declared.store(true, Ordering::Relaxed);
        }
    }

    /// The queue's delivery-shaping window, for the pop handler's wait loop.
    /// Default (off) for a queue that does not exist yet — a pop on an unknown
    /// queue must park like any other, not fail.
    pub fn window(&self, tenant: &str, name: &str) -> Window {
        match self.lookup(tenant, name, false) {
            Some(q) => q.config.lock().unwrap().window,
            None => Window::OFF,
        }
    }

    // ------------------------------------------------- §3.7 rendezvous placement

    /// Install the placement the members' view gives (`None`: alone). Returns
    /// whether it changed, so the caller knows to hand over the rings that
    /// moved. A leaving node never places anything on itself.
    pub fn set_placement(&self, p: Option<Placement>) -> bool {
        let leaving = self.leaving.load(Ordering::Relaxed);
        let p = p.map(|mut p| {
            if leaving {
                let me = p.me.clone();
                p.nodes.retain(|n| *n != me);
            }
            Arc::new(p)
        });
        let mut cur = self.placement.write().unwrap();
        let changed = match (&*cur, &p) {
            (None, None) => false,
            (Some(a), Some(b)) => **a != **b,
            _ => true,
        };
        if changed {
            *cur = p;
        }
        changed
    }

    fn placement(&self) -> Option<Arc<Placement>> {
        self.placement.read().unwrap().clone()
    }

    /// The peers ephemeral partitions are shared with: `(node id, base URL)`.
    pub fn peers(&self) -> Vec<(String, String)> {
        let Some(p) = self.placement() else {
            return Vec::new();
        };
        let mut v: Vec<(String, String)> = p
            .addrs
            .iter()
            .map(|(k, a)| (k.clone(), a.clone()))
            .collect();
        v.sort();
        v
    }

    /// Partitions may move to or from this node until `until_ms` (the later of
    /// this and any earlier call wins).
    pub fn unsettle(&self, until_ms: i64) {
        self.unsettled_until_ms
            .fetch_max(until_ms, Ordering::Relaxed);
    }

    /// The hold a ring created now gets: [`HANDOVER_HOLD_MS`] while
    /// partitions may still be moving, none once settled.
    fn hold_for_new_ring(&self, now_ms: i64) -> i64 {
        if now_ms < self.unsettled_until_ms.load(Ordering::Relaxed) {
            now_ms.saturating_add(HANDOVER_HOLD_MS)
        } else {
            0
        }
    }

    /// Group names last seen popping before this are neither pre-filled into
    /// a new ring nor kept in a full name list: the same window
    /// (`QUEEN_EPHEMERAL_IMPLICIT_IDLE_S`) after which the backstop expires an
    /// idle cursor. With the window off (0) every name counts as seen.
    fn names_seen_since(&self, now_ms: i64) -> i64 {
        if self.knobs.implicit_idle_ms > 0 {
            now_ms.saturating_sub(self.knobs.implicit_idle_ms)
        } else {
            i64::MIN
        }
    }

    /// SIGTERM: from now on this node owns nothing. The next `reap_foreign`
    /// detaches every ring for its new owner.
    pub fn set_leaving(&self) {
        self.leaving.store(true, Ordering::Relaxed);
        let cur = self.placement();
        if let Some(p) = cur {
            let mut q = (*p).clone();
            let me = q.me.clone();
            q.nodes.retain(|n| *n != me);
            *self.placement.write().unwrap() = Some(Arc::new(q));
        }
    }

    pub fn is_leaving(&self) -> bool {
        self.leaving.load(Ordering::Relaxed)
    }

    /// A peer said it is leaving: keep it out of the placement until `until_ms`,
    /// before raft notices it is gone. `epoch` is the incarnation that said so,
    /// when it did: another one answering the readiness probe ends the notice
    /// early ([`Ephemeral::probe_done`]). A second word on the same peer keeps
    /// the later end and the incarnation already known (a hand-over's 503
    /// `leaving` names none). What this node knew of its listener goes with
    /// it: the process that comes back is probed again.
    pub fn exclude_peer(&self, id: &str, until_ms: i64, epoch: Option<u64>) {
        {
            let mut m = self.excluded.lock().unwrap();
            let e = m
                .entry(id.to_string())
                .or_insert(Exclusion { until_ms, epoch });
            e.until_ms = e.until_ms.max(until_ms);
            if epoch.is_some() {
                e.epoch = epoch;
            }
        }
        self.forget_ready(id);
        self.kick.notify_one();
    }

    /// Forget a leaving notice: raft has judged that peer down, so whatever
    /// comes back at its address is a new process and joins normally.
    pub fn clear_exclusion(&self, id: &str) {
        self.excluded.lock().unwrap().remove(id);
    }

    /// The peers still excluded at `now_ms` (expired notices are forgotten).
    pub fn excluded_peers(&self, now_ms: i64) -> std::collections::HashSet<String> {
        let mut m = self.excluded.lock().unwrap();
        m.retain(|_, e| e.until_ms > now_ms);
        m.keys().cloned().collect()
    }

    /// Forget what this node knew of a peer's listener: raft judged it down,
    /// or it announced it is leaving. It takes partitions again once a probe
    /// finds its listener up.
    pub fn forget_ready(&self, id: &str) {
        self.ready.lock().unwrap().remove(id);
    }

    /// Of the peers raft finds live (`p`, from [`MemberJudge::judge`]), the
    /// ones that take partitions: not leaving, and whose listener answered at
    /// the address `p` names. Also returns the peers to probe: the ones not
    /// known ready, and the leaving ones whose notice named its incarnation
    /// (another one answering is the restarted node). `None`: no peer takes
    /// partitions — every partition is local.
    pub fn admit(
        &self,
        mut p: Placement,
        now_ms: i64,
    ) -> (Option<Placement>, Vec<(String, String)>) {
        let excluded: HashMap<String, Exclusion> = {
            let mut m = self.excluded.lock().unwrap();
            m.retain(|_, e| e.until_ms > now_ms);
            m.clone()
        };
        let ready = self.ready.lock().unwrap();
        let mut probe = Vec::new();
        p.addrs.retain(|id, addr| {
            let up = ready.get(id).is_some_and(|(at, _)| at == addr);
            match excluded.get(id) {
                Some(e) => {
                    if e.epoch.is_some() {
                        probe.push((id.clone(), addr.clone()));
                    }
                    false
                }
                None => {
                    if !up {
                        probe.push((id.clone(), addr.clone()));
                    }
                    up
                }
            }
        });
        drop(ready);
        let me = p.me.clone();
        p.nodes.retain(|n| *n == me || p.addrs.contains_key(n));
        probe.sort();
        if p.addrs.is_empty() {
            (None, probe)
        } else {
            (Some(p), probe)
        }
    }

    /// Claim the probe of `id`: `false` when one is already in flight.
    pub fn start_probe(&self, id: &str) -> bool {
        self.probing.lock().unwrap().insert(id.to_string())
    }

    /// A probe of `id` at `addr` came back. Returns whether it made the peer
    /// ready, so the caller places at once instead of on the next tick.
    ///
    /// A peer under a leaving notice stays out unless the answer comes from
    /// another incarnation than the one that sent the notice: the process that
    /// announced it is still draining, the one that answers is its successor.
    pub fn probe_done(&self, id: &str, addr: &str, answer: Probe) -> bool {
        self.probing.lock().unwrap().remove(id);
        let Probe::Ready(epoch) = answer else {
            return false;
        };
        {
            let mut ex = self.excluded.lock().unwrap();
            if let Some(e) = ex.get(id) {
                match (e.epoch, epoch) {
                    (Some(left), Some(now)) if left != now => {
                        ex.remove(id);
                    }
                    _ => return false,
                }
            }
        }
        self.ready
            .lock()
            .unwrap()
            .insert(id.to_string(), (addr.to_string(), epoch));
        true
    }

    /// The placement loop's early wake-up.
    pub fn kick_handle(&self) -> &tokio::sync::Notify {
        &self.kick
    }

    /// Who owns `(queue, partition)` under `p`: `None` = this node.
    fn owner_in(
        p: &Placement,
        tenant: &str,
        name: &str,
        partition: &str,
    ) -> Option<(String, String)> {
        let key = rendezvous_key(tenant, name, partition);
        let owner = hrw_pick(&key, &p.nodes)?;
        if owner == p.me {
            return None;
        }
        // The address is looked up on the WINNER: the hash's input is the id
        // set every node agrees on, an address is how this node reaches it.
        let addr = p.addrs.get(owner).filter(|a| !a.is_empty())?;
        Some((owner.to_string(), addr.clone()))
    }

    /// Where `(queue, partition)` lives. A `Remote` answer also DETACHES what
    /// this node still holds for that partition and queues it for the new owner
    /// (option 2: a hand-over, where v1 wiped), so an ownership move carries the
    /// contents with it instead of dropping them.
    pub fn route(&self, tenant: &str, name: &str, partition: &str) -> Route {
        let Some(p) = self.placement() else {
            return Route::Local;
        };
        match Self::owner_in(&p, tenant, name, partition) {
            None => Route::Local,
            Some((server_id, http_addr)) => {
                self.detach_to(tenant, name, partition, &server_id, &http_addr);
                Route::Remote {
                    server_id,
                    http_addr,
                }
            }
        }
    }

    /// The partition-less pop's placement (§3.7, v1 rule): serve here when any
    /// partition of the queue is owned here — the pop sees this node's share —
    /// otherwise route on the default partition. Naming the partition is the
    /// exact answer.
    pub fn route_queue(&self, tenant: &str, name: &str) -> Route {
        if self.placement().is_none() {
            return Route::Local;
        }
        let mut any_local = false;
        if let Some(q) = self.lookup(tenant, name, false) {
            for p in q.partition_names() {
                if self.route(tenant, name, &p) == Route::Local {
                    any_local = true;
                }
            }
        }
        if any_local {
            return Route::Local;
        }
        self.route(tenant, name, DEFAULT_PARTITION)
    }

    /// Take one partition's ring out of this node and queue it for `owner`.
    /// `true` when there was something to hand over.
    fn detach_to(
        &self,
        tenant: &str,
        name: &str,
        partition: &str,
        owner: &str,
        addr: &str,
    ) -> bool {
        let Some(q) = self.lookup(tenant, name, false) else {
            return false;
        };
        let Some(ring) = q.partitions.lock().unwrap().remove(partition) else {
            return false;
        };
        let (msgs, mut groups, freed) = ring.lock().unwrap().export();
        self.release(tenant, &q, &freed);
        if msgs.is_empty() {
            return false;
        }
        // When each group last popped this queue here: the name list knows it
        // for any group it holds, a cursor only for its own ring, and a cursor
        // adopted from an earlier owner only since its adoption.
        {
            let known = q.known_groups.lock().unwrap();
            for g in &mut groups {
                if let Some(&seen) = known.get(&g.name) {
                    g.seen_ms = Some(seen);
                }
            }
        }
        self.outbox.lock().unwrap().push(Handover {
            owner: owner.to_string(),
            addr: addr.to_string(),
            ring: RingExport {
                tenant: tenant.to_string(),
                queue: name.to_string(),
                partition: partition.to_string(),
                msgs,
                groups,
            },
        });
        self.kick.notify_one();
        true
    }

    /// Detach every ring this node holds but no longer owns (a membership
    /// change, a drain). Returns how many were queued for hand-over.
    pub fn reap_foreign(&self) -> u64 {
        let Some(p) = self.placement() else {
            return 0;
        };
        let snapshot: Vec<(String, Arc<EqQueue>)> = self
            .queues
            .lock()
            .unwrap()
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        let mut n = 0u64;
        for (key, q) in &snapshot {
            let (tenant, _) = crate::handlers::split_tenant_queue(key);
            for part in q.partition_names() {
                if let Some((id, addr)) = Self::owner_in(&p, tenant, &q.name, &part) {
                    if self.detach_to(tenant, &q.name, &part, &id, &addr) {
                        n += 1;
                    }
                }
            }
        }
        n
    }

    /// The hand-overs queued for one queue (one partition, or all of them), so
    /// a request that is about to be relayed ships its partition's contents
    /// FIRST and the new owner serves them in order.
    pub fn take_handover(
        &self,
        tenant: &str,
        name: &str,
        partition: Option<&str>,
    ) -> Vec<Handover> {
        let mut out = self.outbox.lock().unwrap();
        let mut mine = Vec::new();
        let mut i = 0;
        while i < out.len() {
            let r = &out[i].ring;
            if r.tenant == tenant
                && r.queue == name
                && (partition.is_none() || partition == Some(r.partition.as_str()))
            {
                mine.push(out.swap_remove(i));
            } else {
                i += 1;
            }
        }
        mine
    }

    /// Every queued hand-over.
    pub fn take_outbox(&self) -> Vec<Handover> {
        std::mem::take(&mut *self.outbox.lock().unwrap())
    }

    /// Hand-overs that could not land yet go back in the queue, for the
    /// placement loop to ship (and retry) in the background.
    pub fn requeue(&self, hs: Vec<Handover>) {
        if hs.is_empty() {
            return;
        }
        self.outbox.lock().unwrap().extend(hs);
        self.kick.notify_one();
    }

    /// Where a hand-over goes now: the partition's owner under the placement
    /// in force, leaving out the peers that said they are leaving since (the
    /// placement catches up on the next tick — or never, on a node that is
    /// itself leaving, which judges no more).
    pub fn destination(&self, tenant: &str, name: &str, partition: &str, now_ms: i64) -> Dest {
        let gone = if self.is_leaving() {
            Dest::Nobody
        } else {
            Dest::Here
        };
        let Some(p) = self.placement() else {
            return gone;
        };
        let excluded = self.excluded_peers(now_ms);
        let nodes: Vec<String> = p
            .nodes
            .iter()
            .filter(|n| !excluded.contains(*n))
            .cloned()
            .collect();
        let key = rendezvous_key(tenant, name, partition);
        match hrw_pick(&key, &nodes) {
            Some(o) if o == p.me => Dest::Here,
            Some(o) => match p.addrs.get(o).filter(|a| !a.is_empty()) {
                Some(addr) => Dest::Peer(o.to_string(), addr.clone()),
                None => gone,
            },
            None => gone,
        }
    }

    /// A hand-over whose partition came back to this node while it waited:
    /// adopted here, charged like any adoption. `false` when refused (bounds,
    /// quotas): then its contents are gone, counted as a lost hand-over.
    pub fn take_back(&self, h: Handover, now_ms: i64) -> bool {
        let (tenant, queue, partition) = (
            h.ring.tenant.clone(),
            h.ring.queue.clone(),
            h.ring.partition.clone(),
        );
        let messages = h.ring.msgs.len();
        match self.adopt(h.ring, now_ms) {
            Ok(_) => true,
            Err(r) => {
                self.metrics.eph_wipes.fetch_add(1, Ordering::Relaxed);
                tracing::warn!(
                    target: "ephemeral",
                    %tenant,
                    %queue,
                    %partition,
                    messages,
                    refusal = ?r,
                    "a hand-over that came back could not be adopted; the partition's contents are dropped"
                );
                false
            }
        }
    }

    /// `n` rings left the outbox for their new owners.
    pub fn shipping_started(&self, n: usize) {
        self.shipping.fetch_add(n, Ordering::Relaxed);
    }

    /// `n` rings landed, came back or were dropped.
    pub fn shipping_done(&self, n: usize) {
        #[allow(deprecated)] // fetch_update: see Budget::refund
        let _ = self
            .shipping
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |v| {
                Some(v.saturating_sub(n))
            });
    }

    /// Rings on their way to a new owner: out of the outbox, not landed.
    pub fn shipping(&self) -> usize {
        self.shipping.load(Ordering::Relaxed)
    }

    /// A hand-over that could not be delivered: its contents are gone, which is
    /// the class's contract (§1.2) — counted, never silent.
    pub fn handover_lost(&self, h: &Handover) {
        self.metrics.eph_wipes.fetch_add(1, Ordering::Relaxed);
        tracing::warn!(
            target: "ephemeral",
            queue = %h.ring.queue,
            partition = %h.ring.partition,
            owner = %h.owner,
            messages = h.ring.msgs.len(),
            "hand-over failed; the partition's contents are dropped"
        );
    }

    /// Take over a ring another node handed over. Charged like a push (bounds,
    /// tenant bytes, the cell), all or nothing.
    pub fn adopt(&self, ring_in: RingExport, now_ms: i64) -> Result<usize, Refusal> {
        let RingExport {
            tenant,
            queue,
            partition,
            msgs,
            groups,
        } = ring_in;
        if msgs.is_empty() {
            return Ok(0);
        }
        let q = self.get_or_create(&tenant, &queue)?;
        let cfg = *q.config.lock().unwrap();
        let since = self.names_seen_since(now_ms);
        // Each name with the time its group was last seen on the old owner,
        // not this node's clock: a move must not make a group gone for the
        // idle window recent again. A body from a broker before 2.12.1 has no
        // time, and every cursor in it reads as a reader, seen now, as before.
        for g in &groups {
            match g.seen_ms {
                Some(seen) if seen >= since => q.remember_group(&g.name, seen, since),
                Some(_) => {}
                None if !g.pre_filled => q.remember_group(&g.name, now_ms, since),
                None => {}
            }
        }
        let ring = q.ring_or_create(&partition, now_ms, 0, since, || self.next_ring_base());
        q.touch(now_ms);
        let total: i64 = msgs.iter().map(|(_, p)| p.len() as i64).sum();
        let count = msgs.len() as i64;
        // The tenant and the cell pay the per-message overhead too.
        let cell = total.saturating_add(count.saturating_mul(MSG_OVERHEAD));
        if !self.charge_queue(&q, cfg.policy, &ring, total, count, &tenant) {
            return Err(Refusal::QueueFull);
        }
        let tenant_ok = self
            .with_tenant(&tenant, |t| t.bytes.charge(cell))
            .unwrap_or(false);
        if !tenant_ok {
            q.bytes.refund(total);
            q.length.refund(count);
            return Err(Refusal::TenantQuota);
        }
        if !self.global.charge(cell) {
            q.bytes.refund(total);
            q.length.refund(count);
            let _ = self.with_tenant(&tenant, |t| t.bytes.refund(cell));
            return Err(Refusal::NoRoom);
        }
        ring.lock().unwrap().adopt(msgs, &groups, now_ms, since);
        self.metrics
            .eph_bytes
            .store(self.global.used(), Ordering::Relaxed);
        if cfg.ttl_ms > 0 {
            self.hint(cfg.ttl_ms);
        }
        Ok(count as usize)
    }

    /// Converge the declared queues on the replicated declarations (every
    /// node, every second): configure the rows present, and drop the declared
    /// queues whose row is gone — a `delete` served by another node.
    pub fn reconcile_declared(&self, rows: Vec<(String, String, QueueOptions)>) {
        let mut present: std::collections::HashSet<String> =
            std::collections::HashSet::with_capacity(rows.len());
        for (tenant, queue, opts) in rows {
            present.insert(Self::qkey(&tenant, &queue));
            self.set_config(&tenant, &queue, opts, true);
        }
        let doomed: Vec<(String, String)> = self
            .queues
            .lock()
            .unwrap()
            .iter()
            .filter(|(k, q)| q.declared.load(Ordering::Relaxed) && !present.contains(*k))
            .map(|(k, q)| {
                let (tenant, _) = crate::handlers::split_tenant_queue(k);
                (tenant.to_string(), q.name.clone())
            })
            .collect();
        for (tenant, name) in doomed {
            self.remove(&tenant, &name);
        }
    }

    // ---------------------------------------------------------------- push

    /// Append `payloads` to one (queue, partition). ALL-OR-NOTHING per call
    /// (§3.1): the budgets are charged for the whole batch up front, so a
    /// request either lands entirely or changes nothing — a partial push would
    /// make the SDK's front-of-buffer retry (M13) duplicate whatever landed.
    ///
    /// The queue is auto-vivified (§1.1 tier 1). That is not a convenience: a
    /// req/reply inbox is a per-client queue with a lifetime of seconds, and a
    /// declaration step would put a round trip in front of every one of them.
    pub fn push(
        &self,
        tenant: &str,
        name: &str,
        partition: &str,
        payloads: Vec<Box<[u8]>>,
        now_ms: i64,
    ) -> Result<usize, Refusal> {
        if payloads.is_empty() {
            return Ok(0);
        }
        let q = self.get_or_create(tenant, name)?;
        let cfg = *q.config.lock().unwrap();
        let hold = self.hold_for_new_ring(now_ms);
        let ring = q.ring_or_create(
            partition,
            now_ms,
            hold,
            self.names_seen_since(now_ms),
            || self.next_ring_base(),
        );
        q.touch(now_ms);

        let total: i64 = payloads.iter().map(|p| p.len() as i64).sum();
        let count = payloads.len() as i64;
        // The tenant and the cell pay the per-message overhead too (see
        // `MSG_OVERHEAD`); the queue's own `maxBytes` counts payload only.
        let cell = total.saturating_add(count.saturating_mul(MSG_OVERHEAD));

        // Opportunistic maintenance BEFORE the charge, never after: room a ttl
        // drop or a consumed-prefix trim is about to free must be visible to
        // this arrival, or a queue at its ceiling refuses a push it had space
        // for and the operator sees `queue_full` on a queue that is empty.
        let mut freed = Freed::default();
        {
            let mut r = ring.lock().unwrap();
            let sweep = r.sweep_leases(now_ms, cfg.retry_limit);
            if sweep.exhausted > 0 {
                self.metrics
                    .eph_dropped_retry
                    .fetch_add(sweep.exhausted, Ordering::Relaxed);
                q.dropped_retry
                    .fetch_add(sweep.exhausted, Ordering::Relaxed);
            }
            freed.merge(r.drop_expired(now_ms, cfg.ttl_ms));
            freed.merge(r.trim_consumed(now_ms));
        }
        self.release(tenant, &q, &freed);

        // §1.6, in order: queue -> tenant -> cell. Rung 1 is the only one with a
        // POLICY, because it is the only one whose pressure the queue's owner
        // chose; the other two are conditions, and a condition cannot be
        // resolved by throwing away somebody else's data.
        if !self.charge_queue(&q, cfg.policy, &ring, total, count, tenant) {
            return Err(Refusal::QueueFull);
        }
        let tenant_ok = self
            .with_tenant(tenant, |t| t.bytes.charge(cell))
            .unwrap_or(false);
        if !tenant_ok {
            q.bytes.refund(total);
            q.length.refund(count);
            return Err(Refusal::TenantQuota);
        }
        if !self.global.charge(cell) {
            q.bytes.refund(total);
            q.length.refund(count);
            let _ = self.with_tenant(tenant, |t| t.bytes.refund(cell));
            return Err(Refusal::NoRoom);
        }

        {
            let mut r = ring.lock().unwrap();
            r.last_ms = now_ms;
            for p in payloads {
                let seq = r.next_seq;
                r.next_seq += 1;
                if r.deque.is_empty() {
                    r.head_seq = seq;
                }
                r.bytes += p.len() as i64;
                r.deque.push_back(Msg {
                    seq,
                    payload: bytes::Bytes::from(p),
                    enqueued_ms: now_ms,
                });
            }
        }
        self.metrics
            .eph_pushed
            .fetch_add(count as u64, Ordering::Relaxed);
        self.metrics
            .eph_bytes
            .store(self.global.used(), Ordering::Relaxed);
        // A ttl'd queue nobody polls still has to shed: the sweeper is what
        // runs the drop, and this is how it learns there is anything to run for.
        if cfg.ttl_ms > 0 {
            self.hint(cfg.ttl_ms);
        }
        Ok(count as usize)
    }

    /// Rung 1, including the `dropOldest` loop.
    ///
    /// The loop is "charge, and on refusal evict exactly one head and try
    /// again", which terminates because every eviction shrinks the ring. It
    /// deliberately does NOT compute how much to free up front: two partitions
    /// of the same queue can be charging concurrently, so any pre-computed
    /// amount is stale by the time it is used, while the retry loop is correct
    /// under any interleaving.
    ///
    /// DECLARED LIMIT of `dropOldest` on a multi-partition queue: the bound is
    /// per-QUEUE (§1.6) but eviction can only reach the partition being pushed
    /// to — reaching into a sibling ring would mean holding two ring locks and
    /// is the one lock-order inversion this engine refuses to have. When the
    /// target ring empties and the queue is still full (its bytes are held by
    /// other partitions), `dropOldest` degrades to `reject`. For the workloads
    /// this class exists for (one partition per inbox) the case does not arise.
    fn charge_queue(
        &self,
        q: &Arc<EqQueue>,
        policy: Policy,
        ring: &Arc<Mutex<Ring>>,
        total: i64,
        count: i64,
        tenant: &str,
    ) -> bool {
        loop {
            if q.bytes.charge(total) {
                if q.length.charge(count) {
                    return true;
                }
                q.bytes.refund(total);
            }
            if policy == Policy::Reject {
                return false;
            }
            let freed = {
                let mut r = ring.lock().unwrap();
                r.evict_head(DropReason::Bounds)
            };
            match freed {
                Some(f) => self.release(tenant, q, &f),
                None => return false, // nothing left to give up
            }
        }
    }

    /// Give freed bytes back to all three budgets and count the drops. ONE
    /// place, because a refund that reached two of the three levels is an
    /// invisible leak that only shows up as a cell that slowly stops accepting.
    fn release(&self, tenant: &str, q: &Arc<EqQueue>, f: &Freed) {
        if f.count == 0 && f.bytes == 0 {
            return;
        }
        q.bytes.refund(f.bytes);
        q.length.refund(f.count);
        // The tenant and the cell were charged the per-message overhead too.
        let cell = f.bytes.saturating_add(f.count.saturating_mul(MSG_OVERHEAD));
        let _ = self.with_tenant(tenant, |t| t.bytes.refund(cell));
        self.global.refund(cell);
        if f.by_ttl > 0 {
            self.metrics
                .eph_dropped_ttl
                .fetch_add(f.by_ttl, Ordering::Relaxed);
            q.dropped_ttl.fetch_add(f.by_ttl, Ordering::Relaxed);
        }
        if f.by_bounds > 0 {
            self.metrics
                .eph_dropped_bounds
                .fetch_add(f.by_bounds, Ordering::Relaxed);
            q.dropped_bounds.fetch_add(f.by_bounds, Ordering::Relaxed);
        }
        self.metrics
            .eph_bytes
            .store(self.global.used(), Ordering::Relaxed);
    }

    // ----------------------------------------------------------------- pop

    /// Take up to `batch` messages for `group`. Never blocks and never waits:
    /// the long-poll is the handler's job, on the notifier (§3.4), because a
    /// wait inside a lock-holding engine call is how a RAM queue acquires the
    /// convoy behaviour it exists to avoid.
    ///
    /// `partition = None` visits every partition of the queue in name order.
    #[allow(clippy::too_many_arguments)]
    pub fn pop(
        &self,
        tenant: &str,
        name: &str,
        partition: Option<&str>,
        group: Option<&str>,
        batch: usize,
        auto_ack: bool,
        now_ms: i64,
    ) -> Vec<Delivered> {
        self.pop_bounded(
            tenant,
            name,
            partition,
            group,
            batch,
            auto_ack,
            now_ms,
            pop_max_bytes(),
            true,
        )
    }

    /// [`Ephemeral::pop`] under a payload byte budget: messages are taken
    /// while they fit in `max_bytes`, and the first one always when
    /// `take_one` (an answer that has nothing yet must make progress, or a
    /// single message over the budget would block its queue for ever). A
    /// message that does not fit stays where it is, unclaimed.
    #[allow(clippy::too_many_arguments)]
    pub fn pop_bounded(
        &self,
        tenant: &str,
        name: &str,
        partition: Option<&str>,
        group: Option<&str>,
        batch: usize,
        auto_ack: bool,
        now_ms: i64,
        max_bytes: usize,
        take_one: bool,
    ) -> Vec<Delivered> {
        let mut out = Vec::new();
        if batch == 0 {
            return out;
        }
        let mut budget = PopBudget {
            used: 0,
            max: max_bytes,
            take_one,
        };
        // Auto-vivify on pop too (§1.1): a consumer that parks on its inbox
        // before the producer's first push is the NORMAL req/reply order, and
        // a pop that created nothing would have no gate for the push to wake.
        let Some(q) = self.lookup(tenant, name, true) else {
            return out;
        };
        let cfg = *q.config.lock().unwrap();
        let group = group.filter(|g| !g.is_empty()).unwrap_or(QUEUE_MODE);
        q.touch(now_ms);
        // BEFORE the rings are visited, and on the empty-result path too: a
        // subscriber parking on an inbox that has no partition yet must still
        // leave its name behind, or the push that creates the partition creates
        // it without a cursor for that subscriber (see `known_groups`).
        q.remember_group(group, now_ms, self.names_seen_since(now_ms));

        let parts: Vec<String> = match partition {
            Some(p) => vec![p.to_string()],
            None => q.partition_names(),
        };
        let mut leased_any = false;
        for p in parts {
            if out.len() >= batch || budget.spent() {
                break;
            }
            // A named partition is created on demand (a pop may legitimately
            // be the first thing that touches an inbox); a partition-less pop
            // only visits the rings that already exist.
            let ring = match partition {
                Some(_) => q.ring_or_create(
                    &p,
                    now_ms,
                    self.hold_for_new_ring(now_ms),
                    self.names_seen_since(now_ms),
                    || self.next_ring_base(),
                ),
                None => match q.ring(&p) {
                    Some(r) => r,
                    None => continue,
                },
            };
            let mut freed = Freed::default();
            {
                let mut r = ring.lock().unwrap();
                let sweep = r.sweep_leases(now_ms, cfg.retry_limit);
                if sweep.exhausted > 0 {
                    self.metrics
                        .eph_dropped_retry
                        .fetch_add(sweep.exhausted, Ordering::Relaxed);
                    q.dropped_retry
                        .fetch_add(sweep.exhausted, Ordering::Relaxed);
                }
                freed.merge(r.drop_expired(now_ms, cfg.ttl_ms));
                r.last_ms = now_ms;

                // `None`: the ring is at its group cap and this group has no
                // cursor on it. Nothing is served from this ring until the
                // backstop expires an idle group.
                if let Some(gi) = r.group(group, now_ms) {
                    let want = batch - out.len();
                    let taken = Self::take(
                        &mut r,
                        gi,
                        want,
                        auto_ack,
                        cfg.lease_ms,
                        now_ms,
                        &mut budget,
                    );
                    leased_any |= !auto_ack && !taken.is_empty();
                    for (seq, attempts) in taken {
                        if let Some(m) = r.get(seq) {
                            out.push(Delivered {
                                id: mint_id(self.epoch, &p, seq),
                                partition: p.clone(),
                                // A refcount, not a copy of the payload.
                                payload: m.payload.clone(),
                                attempts,
                            });
                        }
                    }
                }
                freed.merge(r.trim_consumed(now_ms));
            }
            self.release(tenant, &q, &freed);
        }
        if !out.is_empty() {
            self.metrics
                .eph_popped
                .fetch_add(out.len() as u64, Ordering::Relaxed);
        }
        // The lease-expiry backstop only has to be woken when a lease was
        // actually created; a pure autoAck workload never rings it.
        if leased_any {
            self.hint(cfg.lease_ms);
        }
        out
    }

    /// The claim itself: redeliveries first (they are older than anything the
    /// cursor points at), then forward from the cursor. Returns (seq, attempts)
    /// so the caller renders while it still holds the ring.
    fn take(
        r: &mut Ring,
        gi: u32,
        want: usize,
        auto_ack: bool,
        lease_ms: i64,
        now_ms: i64,
        budget: &mut PopBudget,
    ) -> Vec<(u64, u32)> {
        let mut picked: Vec<(u64, u32)> = Vec::new();
        let tail = r.next_seq;
        while picked.len() < want {
            r.groups[gi as usize].jump();
            // Look before claiming: a message over the byte budget must stay
            // exactly where it is (cursor not advanced, redelivery not popped).
            let (seq, redelivery) = {
                let g = &r.groups[gi as usize];
                match g.redeliver.front() {
                    Some(&s) => (s, true),
                    None => {
                        if g.next >= tail {
                            break;
                        }
                        (g.next, false)
                    }
                }
            };
            let len = r.get(seq).map(|m| m.payload.len());
            if let Some(len) = len {
                if !budget.fits(len) {
                    break;
                }
            }
            {
                let g = &mut r.groups[gi as usize];
                if redelivery {
                    g.redeliver.pop_front();
                } else {
                    g.next += 1;
                }
            }
            // A redelivery whose message has since been evicted (bounds/ttl) is
            // silently skipped: the drop was already counted where it happened,
            // and handing back a hole would be worse than handing back nothing.
            let Some(len) = len else {
                continue;
            };
            budget.spend(len);
            let attempts = {
                let g = &mut r.groups[gi as usize];
                let n = g.attempts.entry(seq).or_insert(0);
                *n += 1;
                *n
            };
            if auto_ack {
                // §1.3 at-most-once: the cursor already moved, there is no
                // lease to keep and no attempt count to remember.
                r.groups[gi as usize].attempts.remove(&seq);
            } else {
                let id = r.next_lease_id;
                r.next_lease_id += 1;
                let key = (now_ms + lease_ms, id);
                r.leases.insert(key, LeaseRec { gix: gi, seq });
                r.lease_at.insert((gi, seq), key);
            }
            picked.push((seq, attempts));
        }
        picked
    }

    // ----------------------------------------------------------------- ack

    /// Resolve a batch of acks for ONE (queue, group). Ids that name another
    /// incarnation answer `stale`, ids with no live lease answer `unknown`, and
    /// neither is an error — §1.3's at-least-once holds only while THIS
    /// incarnation lives, so a client that reconnects after a restart must be
    /// able to flush its outstanding acks without a 4xx storm.
    pub fn ack(
        &self,
        tenant: &str,
        name: &str,
        group: Option<&str>,
        acks: &[(String, AckStatus)],
        now_ms: i64,
    ) -> Vec<(String, AckOutcome)> {
        let mut out = Vec::with_capacity(acks.len());
        let group = group.filter(|g| !g.is_empty()).unwrap_or(QUEUE_MODE);
        let Some(q) = self.lookup(tenant, name, false) else {
            // No queue: every id is either from a dead incarnation or names
            // something that has been garbage-collected. The epoch still
            // decides which, so the client can tell "restart" from "too late".
            for (id, _) in acks {
                let outcome = match parse_id(id) {
                    Some((e, _, _)) if e != self.epoch => AckOutcome::Stale,
                    _ => AckOutcome::Unknown,
                };
                out.push((id.clone(), outcome));
            }
            return out;
        };
        let cfg = *q.config.lock().unwrap();
        q.touch(now_ms);
        let mut acked = 0u64;
        let mut exhausted = 0u64;
        // The rings this call touched, trimmed ONCE each after the loop: a
        // trim per id made a 10,000-id ack 10,000 floor computations.
        let mut touched: HashMap<&str, Arc<Mutex<Ring>>> = HashMap::new();
        for (id, status) in acks {
            let Some((epoch, part, seq)) = parse_id(id) else {
                out.push((id.clone(), AckOutcome::Unknown));
                continue;
            };
            if epoch != self.epoch {
                out.push((id.clone(), AckOutcome::Stale));
                continue;
            }
            let ring = match touched.get(part) {
                Some(r) => r.clone(),
                None => {
                    let Some(r) = q.ring(part) else {
                        out.push((id.clone(), AckOutcome::Unknown));
                        continue;
                    };
                    touched.insert(part, r.clone());
                    r
                }
            };
            let mut r = ring.lock().unwrap();
            let Some(&gi) = r.gix.get(group) else {
                out.push((id.clone(), AckOutcome::Unknown));
                continue;
            };
            r.last_ms = now_ms;
            r.groups[gi as usize].last_ms = now_ms;
            let Some(key) = r.lease_at.remove(&(gi, seq)) else {
                out.push((id.clone(), AckOutcome::Unknown));
                continue;
            };
            r.leases.remove(&key);
            let outcome = match status {
                AckStatus::Completed => {
                    r.groups[gi as usize].attempts.remove(&seq);
                    acked += 1;
                    AckOutcome::Acked
                }
                // failed / retry are the same decision here (§1.3): both
                // redeliver with attempts+1. They are kept distinct on the wire
                // because they mean different things to a human reading a trace,
                // not because the engine branches on them.
                AckStatus::Failed | AckStatus::Retry => {
                    let g = &mut r.groups[gi as usize];
                    let n = *g.attempts.get(&seq).unwrap_or(&0);
                    if n >= cfg.retry_limit {
                        g.attempts.remove(&seq);
                        exhausted += 1;
                        AckOutcome::Acked
                    } else {
                        g.redeliver.push_back(seq);
                        // Keep FIFO among pending redeliveries (§1.4).
                        let mut v: Vec<u64> = g.redeliver.drain(..).collect();
                        v.sort_unstable();
                        v.dedup();
                        g.redeliver = v.into();
                        AckOutcome::Redelivered
                    }
                }
            };
            drop(r);
            out.push((id.clone(), outcome));
        }
        for ring in touched.into_values() {
            let freed = ring.lock().unwrap().trim_consumed(now_ms);
            self.release(tenant, &q, &freed);
        }
        if acked > 0 {
            self.metrics.eph_acked.fetch_add(acked, Ordering::Relaxed);
        }
        if exhausted > 0 {
            self.metrics
                .eph_dropped_retry
                .fetch_add(exhausted, Ordering::Relaxed);
            q.dropped_retry.fetch_add(exhausted, Ordering::Relaxed);
        }
        out
    }

    // --------------------------------------------------------------- sweep

    /// The sweeper's backstop pass (§3.2, M10): expire leases nobody touched,
    /// drop ttl'd heads on queues nobody is polling, expire idle groups and
    /// idle empty rings, and garbage-collect implicit queues that have been
    /// empty and idle past `QUEEN_EPHEMERAL_IMPLICIT_IDLE_S` (or idle past
    /// `QUEEN_EPHEMERAL_IMPLICIT_TTL_S` whatever they hold). One call visits
    /// at most `SWEEP_BATCH` queues; consecutive calls cover the whole map.
    ///
    /// Everything here also happens opportunistically on every ring touch. This
    /// pass exists for the rings NOBODY touches — which, for a class built on
    /// thousands of short-lived inboxes, is most of them most of the time.
    pub fn sweep(&self, now_ms: i64) -> Sweep {
        let mut out = Sweep::default();
        let idle = self.knobs.implicit_idle_ms;
        let ttl = self.implicit_ttl_ms.load(Ordering::Relaxed);
        // This tick's share of the pass. The key snapshot is taken once per
        // PASS and handed out `SWEEP_BATCH` keys per tick, so a cell of 100k
        // inboxes no longer clones every key and walks the whole map under
        // the global mutex every second. Keys and never `Arc`s: an `Arc` held
        // across ticks would defeat the `strong_count == 1` GC interlock.
        let keys: Vec<String> = {
            let mut pending = self.sweep_cursor.lock().unwrap();
            if pending.is_empty() {
                *pending = self.queues.lock().unwrap().keys().cloned().collect();
            }
            let n = pending.len().min(SWEEP_BATCH);
            let at = pending.len() - n;
            pending.split_off(at)
        };
        for key in keys {
            let Some(q) = self.queues.lock().unwrap().get(&key).cloned() else {
                continue;
            };
            let (tenant, _) = crate::handlers::split_tenant_queue(&key);
            let cfg = *q.config.lock().unwrap();
            let mut freed = Freed::default();
            let mut next: Option<i64> = None;
            for p in q.partition_names() {
                let Some(ring) = q.ring(&p) else { continue };
                let mut r = ring.lock().unwrap();
                let ls = r.sweep_leases(now_ms, cfg.retry_limit);
                out.redelivered += ls.redelivered;
                out.exhausted += ls.exhausted;
                if ls.exhausted > 0 {
                    q.dropped_retry.fetch_add(ls.exhausted, Ordering::Relaxed);
                }
                freed.merge(r.drop_expired(now_ms, cfg.ttl_ms));
                // Before the trim: a group that went away must stop holding
                // the floor in this same pass.
                out.gc_groups += r.expire_idle_groups(now_ms, idle);
                freed.merge(r.trim_consumed(now_ms));
                if let Some(d) = r.next_expiry() {
                    next = Some(next.map_or(d, |c: i64| c.min(d)));
                }
            }
            out.dropped_ttl += freed.by_ttl;
            // Refund only what was actually reclaimed — `release` also
            // writes the cell gauge, and a no-op pass over ten thousand
            // idle queues must not write it ten thousand times.
            if freed.count != 0 || freed.bytes != 0 {
                self.release(tenant, &q, &freed);
            }
            if let Some(d) = next {
                out.next_expiry_ms = Some(out.next_expiry_ms.map_or(d, |c| c.min(d)));
            }
            // Idle empty rings inside a live queue. Same interlock as the
            // queue GC: only a ring the map alone holds can go, so a push or
            // pop that has taken it never appends to an orphan.
            {
                let mut parts = q.partitions.lock().unwrap();
                let before = parts.len();
                parts.retain(|_, ring| {
                    Arc::strong_count(ring) != 1
                        || match ring.try_lock() {
                            Ok(r) => !r.reclaimable(now_ms, idle),
                            Err(_) => true,
                        }
                });
                out.gc_rings += (before - parts.len()) as u64;
            }
            // Dropped before the queue GC, whose interlock is the count.
            drop(q);
            if let Some(dropped) = self.gc_one(&key, now_ms, idle, ttl) {
                out.gc_queues += 1;
                out.gc_dropped += dropped;
            }
        }
        // Counted once per PASS and not once per ring, so the counter and the
        // sweeper's log line agree on what one pass did.
        if out.exhausted > 0 {
            self.metrics
                .eph_dropped_retry
                .fetch_add(out.exhausted, Ordering::Relaxed);
        }
        if let Some(d) = out.next_expiry_ms {
            self.hint((d - now_ms).max(0));
        }
        out
    }

    /// §1.1/§3.2 — free one implicit queue: empty and unpolled past
    /// `implicit_idle_ms`, or unpolled past `QUEEN_EPHEMERAL_IMPLICIT_TTL_S`
    /// WHATEVER it holds (a requester that went away leaves its replies
    /// behind, and nobody else will ever pop them). `Some(messages dropped)`
    /// when it went.
    ///
    /// The `strong_count == 1` test under the map lock is the same eviction
    /// interlock `Notifier::evict_idle` uses, and it is not decoration: a push
    /// that has taken its `Arc` and is about to append must not have its queue
    /// removed out from under it, or the message lands in an orphaned ring and
    /// is lost from a queue that is demonstrably in use.
    fn gc_one(&self, key: &str, now_ms: i64, idle: i64, ttl: i64) -> Option<u64> {
        let q = {
            let mut m = self.queues.lock().unwrap();
            let q = m.get(key)?;
            if q.declared.load(Ordering::Relaxed) || Arc::strong_count(q) != 1 {
                return None;
            }
            let quiet = now_ms - q.last_touch_ms.load(Ordering::Relaxed);
            let empty = q.length.used() == 0 && q.bytes.used() == 0;
            let collect = (idle > 0 && empty && quiet >= idle) || (ttl > 0 && quiet >= ttl);
            if !collect {
                return None;
            }
            let q = m.remove(key)?;
            self.metrics
                .eph_queues
                .store(m.len() as i64, Ordering::Relaxed);
            q
        };
        // Out of the map, and nobody else held it: nobody can reach its rings.
        let (tenant, _) = crate::handlers::split_tenant_queue(key);
        let rings: Vec<Arc<Mutex<Ring>>> = q
            .partitions
            .lock()
            .unwrap()
            .drain()
            .map(|(_, r)| r)
            .collect();
        let mut freed = Freed::default();
        for ring in rings {
            freed.merge(ring.lock().unwrap().wipe());
        }
        let dropped = freed.count.max(0) as u64;
        // Counted with the ttl drops: the implicit TTL is an age limit.
        freed.by_ttl = dropped;
        self.release(tenant, &q, &freed);
        self.global.refund(QUEUE_OVERHEAD);
        let _ = self.with_tenant(tenant, |t| {
            #[allow(deprecated)] // fetch_update: see Budget::refund
            let _ = t
                .queues
                .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                    Some((n - 1).max(0))
                });
        });
        if dropped > 0 {
            tracing::warn!(
                target: "ephemeral",
                %tenant,
                queue = %q.name,
                dropped,
                idle_s = (now_ms - q.last_touch_ms.load(Ordering::Relaxed)) / 1000,
                "implicit queue idle past QUEEN_EPHEMERAL_IMPLICIT_TTL_S collected with its messages"
            );
        }
        Some(dropped)
    }

    // ---------------------------------------------------------- inspection

    /// (messages, bytes) held by one queue, straight off the two BUDGET
    /// counters — the numbers the bounds of §1.6 are enforced against, which is
    /// a different question from the cursor arithmetic `depth_detail` publishes.
    /// Reads two atomics and takes no lock.
    ///
    /// No production caller today: the HTTP depth read needs the per-group and
    /// per-partition breakdown, so it goes through `depth_detail`. This is what
    /// the engine's own suite asserts occupancy with, and what the mesh phase
    /// will answer a peer's cheap depth probe from.
    #[allow(dead_code)]
    pub fn depth(&self, tenant: &str, name: &str) -> Option<(i64, i64)> {
        self.lookup(tenant, name, false)
            .map(|q| (q.length.used(), q.bytes.used()))
    }

    /// Per-partition, per-group backlog for `GET .../:queue/depth` (§3.1).
    ///
    /// `None` when the queue does not exist HERE, which the handler turns into
    /// the same 404 shape as the durable depth read. It is the honest answer for
    /// this class: an implicit queue that has been idle-collected is gone, and
    /// saying "0" would present a collected inbox as an empty live one.
    pub fn depth_detail(&self, tenant: &str, name: &str, group: Option<&str>) -> Option<Depth> {
        let q = self.lookup(tenant, name, false)?;
        let group = group.filter(|g| !g.is_empty());
        let mut parts: Vec<PartitionDepth> = Vec::new();
        let mut groups: Vec<GroupDepth> = Vec::new();
        let mut seen_groups: HashMap<String, (i64, u64)> = HashMap::new();
        for p in q.partition_names() {
            let Some(ring) = q.ring(&p) else { continue };
            let r = ring.lock().unwrap();
            parts.push(PartitionDepth {
                pending: r.pending_for(group),
                bytes: r.bytes,
                partition: p,
            });
            for (name, &gi) in r.gix.iter() {
                let e = seen_groups.entry(name.clone()).or_insert((0, 0));
                e.0 += r.pending_of(gi);
                e.1 += r.groups[gi as usize].skipped;
            }
        }
        parts.sort_by(|a, b| a.partition.cmp(&b.partition));
        for (name, (pending, skipped)) in seen_groups {
            groups.push(GroupDepth {
                group: name,
                pending,
                skipped,
            });
        }
        groups.sort_by(|a, b| a.group.cmp(&b.group));
        Some(Depth {
            queue: q.name.clone(),
            declared: q.declared.load(Ordering::Relaxed),
            pending: parts.iter().map(|p| p.pending).sum(),
            partitions_pending: parts.iter().filter(|p| p.pending > 0).count() as i64,
            bytes: q.bytes.used(),
            partitions: parts,
            groups,
        })
    }

    /// Every ephemeral queue of ONE tenant: the declared ones (loaded at boot or
    /// declared since) and the live implicit ones, in one list.
    ///
    /// They come from the same map because a declared config IS a queue here —
    /// the boot load calls `set_config`, which vivifies it empty (§1.2: declared
    /// configuration survives, contents do not). There is therefore no merge to
    /// get wrong, and no way for the list to show a declared queue that the
    /// engine would not actually serve.
    pub fn list(&self, tenant: &str) -> Vec<QueueStat> {
        let prefix = crate::handlers::tenant_queue_key(tenant, EPH_PREFIX);
        let snapshot: Vec<Arc<EqQueue>> = self
            .queues
            .lock()
            .unwrap()
            .iter()
            .filter(|(k, _)| k.starts_with(&prefix))
            .map(|(_, v)| v.clone())
            .collect();
        let mut out: Vec<QueueStat> = snapshot
            .iter()
            .map(|q| {
                let (bounds, ttl, retry) = q.drops();
                let cfg = *q.config.lock().unwrap();
                QueueStat {
                    name: q.name.clone(),
                    declared: q.declared.load(Ordering::Relaxed),
                    depth: q.length.used(),
                    bytes: q.bytes.used(),
                    partitions: q.partitions.lock().unwrap().len() as i64,
                    groups: q.group_count() as i64,
                    dropped_bounds: bounds,
                    dropped_ttl: ttl,
                    dropped_retry: retry,
                    config: cfg,
                }
            })
            .collect();
        out.sort_by(|a, b| a.name.cmp(&b.name));
        out
    }

    /// §3.1 `reset` — drop every message, void every lease, rewind every cursor.
    /// Returns how many messages were dropped, or `None` when the queue is not
    /// here. Legal only because of §1.2, and it is the one operation on this
    /// class that is destructive ON PURPOSE rather than by contract.
    ///
    /// The cursors are rewound TO THE TAIL and not to zero: the seqs are gone,
    /// so a cursor pointing below the tail would make every group replay a range
    /// that no longer exists. A group's own `attempts` bookkeeping goes with it,
    /// because the messages those attempts counted are not coming back.
    pub fn reset(&self, tenant: &str, name: &str) -> Option<i64> {
        let q = self.lookup(tenant, name, false)?;
        let mut freed = Freed::default();
        for p in q.partition_names() {
            let Some(ring) = q.ring(&p) else { continue };
            let mut r = ring.lock().unwrap();
            freed.merge(r.wipe());
        }
        let dropped = freed.count;
        self.release(tenant, &q, &freed);
        q.touch(crate::util::now_epoch_ms());
        Some(dropped)
    }

    /// §3.1 `delete` — reset, then forget the queue entirely.
    ///
    /// `false` when there was nothing here, and that is NOT an error (the house
    /// rule the durable queue delete follows: the status describes the outcome of
    /// the CALL, never the verdict of the predicate). The durable half — the
    /// declared config row — is dropped by the handler through `db.rs`; this is
    /// only the RAM half.
    pub fn remove(&self, tenant: &str, name: &str) -> bool {
        let Some(dropped) = self.reset(tenant, name) else {
            return false;
        };
        let _ = dropped;
        let key = Self::qkey(tenant, name);
        let gone = {
            let mut m = self.queues.lock().unwrap();
            let gone = m.remove(&key).is_some();
            let n = m.len() as i64;
            drop(m);
            self.metrics.eph_queues.store(n, Ordering::Relaxed);
            gone
        };
        if gone {
            self.global.refund(QUEUE_OVERHEAD);
            let _ = self.with_tenant(tenant, |t| {
                #[allow(deprecated)] // fetch_update: see Budget::refund
                let _ = t
                    .queues
                    .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                        Some((n - 1).max(0))
                    });
            });
        }
        gone
    }

    /// §10 Q4 — the ghost-queue backstop for a LOST `delete` broadcast.
    ///
    /// Given the complete set of queue names this tenant still has declared rows
    /// for, forget every DECLARED queue of that tenant which is not in it. That
    /// is the bound the plan promises for a dropped frame: a peer that missed a
    /// `delete` keeps the queue for at most one refresh interval, not for ever.
    ///
    /// ONLY THE DECLARED TIER. An implicit queue has no row BY DEFINITION (§1.1),
    /// so "absent from the row set" says nothing about it — dropping implicit
    /// queues here would delete every live req/reply inbox on the cell twice a
    /// minute. Their lifecycle is idle GC and nothing else.
    ///
    /// The caller must pass a set read in ONE successful list: a partial or
    /// failed read must never reach this function, because "no rows" and "I could
    /// not read the rows" would then be the same instruction.
    ///
    /// Race, stated rather than papered over: a `configure` that commits its row
    /// between this tenant's list read and this call has its RAM half dropped
    /// here and is re-vivified by the next refresh. It costs a declared-but-empty
    /// queue its config for one interval — never a message, because a queue that
    /// was declared moments ago has none.
    pub fn drop_undeclared(
        &self,
        tenant: &str,
        present: &std::collections::HashSet<String>,
    ) -> u64 {
        let prefix = crate::handlers::tenant_queue_key(tenant, EPH_PREFIX);
        let doomed: Vec<String> = self
            .queues
            .lock()
            .unwrap()
            .iter()
            .filter(|(k, q)| {
                k.starts_with(&prefix)
                    && q.declared.load(Ordering::Relaxed)
                    && !present.contains(&q.name)
            })
            .map(|(_, q)| q.name.clone())
            .collect();
        let mut n = 0u64;
        for name in doomed {
            if self.remove(tenant, &name) {
                n += 1;
            }
        }
        n
    }

    /// The tenants a grant row exists for. With `require_grant` on, a tenant
    /// without a row cannot declare anything (§2).
    pub fn granted_tenants(&self) -> Vec<String> {
        self.tenants
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, t)| t.granted.load(Ordering::Relaxed))
            .map(|(k, _)| k.clone())
            .collect()
    }

    /// Adopt the whole grant table (§1.6 rung 2), at boot.
    ///
    /// A row that has DISAPPEARED must revoke, not linger: with `require_grant`
    /// on, deleting a row is how the control plane turns the feature off for a
    /// tenant, and a broker that kept the last grant it saw would keep serving a
    /// customer whose plan ended. So every known tenant is cleared first and only
    /// the rows present re-grant. Occupancy is NOT touched — lowering a cap below
    /// what is already held blocks the next arrival and evicts nothing
    /// (`Budget::set_cap`), because this budget bounds admission, never contents.
    pub fn apply_grants(&self, rows: Vec<Grant>) {
        let mut m = self.tenants.lock().unwrap();
        for t in m.values() {
            t.granted.store(false, Ordering::Relaxed);
            t.enabled.store(true, Ordering::Relaxed);
            t.bytes.set_cap(0);
            t.queues_cap.store(0, Ordering::Relaxed);
            t.rate_per_s.store(0, Ordering::Relaxed);
        }
        let cap = self.knobs.max_tenants;
        let burst = self.knobs.burst;
        for r in rows {
            if !m.contains_key(&r.tenant) && m.len() >= cap {
                // The map denies rather than evicting (see `with_tenant`). A
                // grant row that does not fit is a configuration the operator can
                // see and fix; silently dropping a LIVE tenant to make room is
                // not.
                continue;
            }
            let e = m.entry(r.tenant.clone()).or_insert_with(|| TenantUsage {
                bytes: Budget::new(0),
                queues: AtomicI64::new(0),
                queues_cap: AtomicI64::new(0),
                granted: AtomicBool::new(false),
                enabled: AtomicBool::new(true),
                rate_per_s: AtomicU32::new(0),
                rate: Mutex::new(RateBucket::new(burst)),
            });
            e.granted.store(true, Ordering::Relaxed);
            e.enabled.store(r.enabled, Ordering::Relaxed);
            e.bytes.set_cap(r.max_bytes.unwrap_or(0).max(0));
            e.queues_cap
                .store(r.max_queues.unwrap_or(0).max(0), Ordering::Relaxed);
            e.rate_per_s.store(
                r.max_msgs_per_sec.unwrap_or(0).clamp(0, u32::MAX as i64) as u32,
                Ordering::Relaxed,
            );
        }
    }

    /// Apply one RSM-backed grant after its `QuotaSet` commits, without
    /// revoking unrelated tenants (the boot load, `apply_grants`, is wholesale;
    /// this control-plane path is deliberately incremental).
    pub fn upsert_grant(&self, row: Grant) {
        let mut m = self.tenants.lock().unwrap();
        if !m.contains_key(&row.tenant) && m.len() >= self.knobs.max_tenants {
            return;
        }
        let burst = self.knobs.burst;
        let e = m.entry(row.tenant).or_insert_with(|| TenantUsage {
            bytes: Budget::new(0),
            queues: AtomicI64::new(0),
            queues_cap: AtomicI64::new(0),
            granted: AtomicBool::new(false),
            enabled: AtomicBool::new(true),
            rate_per_s: AtomicU32::new(0),
            rate: Mutex::new(RateBucket::new(burst)),
        });
        e.granted.store(true, Ordering::Relaxed);
        e.enabled.store(row.enabled, Ordering::Relaxed);
        e.bytes.set_cap(row.max_bytes.unwrap_or(0).max(0));
        e.queues_cap
            .store(row.max_queues.unwrap_or(0).max(0), Ordering::Relaxed);
        e.rate_per_s.store(
            row.max_msgs_per_sec.unwrap_or(0).clamp(0, u32::MAX as i64) as u32,
            Ordering::Relaxed,
        );
    }

    pub fn remove_tenant(&self, tenant: &str) {
        let prefix = format!("{tenant}\u{1f}");
        let victims: Vec<String> = self
            .queues
            .lock()
            .unwrap()
            .keys()
            .filter(|key| key.starts_with(&prefix))
            .cloned()
            .collect();
        for key in victims {
            // The key holds the `eph:`-prefixed name and `remove` takes the
            // bare one (it adds the prefix back through `qkey`).
            let queue = key.strip_prefix(&prefix).unwrap_or(&key);
            let queue = queue.strip_prefix(EPH_PREFIX).unwrap_or(queue);
            self.remove(tenant, queue);
        }
        self.tenants.lock().unwrap().remove(tenant);
    }

    /// The `n` heaviest tenants by ephemeral bytes, plus how many there are in
    /// total. `(tenant, bytes, queues, cap)`.
    ///
    /// A LOG LINE AND NOT A PROMETHEUS LABEL, the §14.1 rule this repo already
    /// applies to the KV occupancy: a per-tenant series on a value the caller
    /// chooses is a cardinality the caller chooses. Ranked by bytes because on
    /// this class bytes are the scarce thing — the whole feature is bounded by
    /// one process's RAM, and the top of this list is who to call.
    pub fn tenant_top(&self, n: usize) -> (Vec<(String, i64, i64, i64)>, usize) {
        let m = self.tenants.lock().unwrap();
        let total = m.len();
        let mut v: Vec<(String, i64, i64, i64)> = m
            .iter()
            .map(|(k, t)| {
                (
                    k.clone(),
                    t.bytes.used(),
                    t.queues.load(Ordering::Relaxed),
                    t.bytes.cap(),
                )
            })
            .collect();
        drop(m);
        v.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| b.2.cmp(&a.2)));
        v.truncate(n);
        (v, total)
    }

    /// How many tenants the grant table last granted — the refresh log line's
    /// number, never a per-tenant Prometheus label (§14.1).
    pub fn granted_count(&self) -> usize {
        self.tenants
            .lock()
            .unwrap()
            .values()
            .filter(|t| t.granted.load(Ordering::Relaxed))
            .count()
    }

    /// How many messages `group` never saw because eviction ran under it, for
    /// ONE partition. The HTTP depth read publishes the per-queue sum instead
    /// (`depth_detail`), so this has no production caller; it is how the engine's
    /// own suite pins the per-partition attribution, which a sum cannot show.
    #[allow(dead_code)]
    pub fn skipped(&self, tenant: &str, name: &str, partition: &str, group: &str) -> u64 {
        let Some(q) = self.lookup(tenant, name, false) else {
            return 0;
        };
        let Some(ring) = q.ring(partition) else {
            return 0;
        };
        let r = ring.lock().unwrap();
        match r.gix.get(group) {
            Some(&i) => r.groups[i as usize].skipped,
            None => 0,
        }
    }
}

// ===========================================================================
// §1.7 — the windowBuffer decision, as a pure function
// ===========================================================================

/// Should a waiting pop return NOW?
///
/// Pure (no clock, no config lookup) so the rule is testable without an HTTP
/// stack or a running broker, which is the same reason `sweeper::sleep_ms` is
/// shaped this way.
///
///   * a pop holding nothing keeps waiting — an empty early return would turn a
///     long-poll into a poll loop, which is the one thing this class must not
///     reintroduce;
///   * a FULL batch always returns: the window fattens a batch, it never caps
///     one;
///   * with the window off, the first message returns immediately (the durable
///     pop's behaviour);
///   * otherwise return once `count` messages are held or `ms` has passed since
///     the FIRST of them. The pop's own `timeout` bounds this from outside and
///     is not this function's business.
pub fn window_ready(have: usize, batch: usize, waited_ms: i64, w: Window) -> bool {
    if have == 0 {
        return false;
    }
    if have >= batch {
        return true;
    }
    if !w.enabled() {
        return true;
    }
    if w.count > 0 && have >= w.count {
        return true;
    }
    w.ms > 0 && waited_ms >= w.ms as i64
}

// ===========================================================================
// §2 — the cold path: declared configs and the backstop
// ===========================================================================
//
// This is the ONLY code in the feature that awaits, and it runs at boot and then
// on a slow cadence. Push, pop and ack never reach it.

/// Parse a declared queue's stored options object.
///
/// UNKNOWN KEYS ARE IGNORED HERE, where the `configure` verb rejects them with a
/// 400. That asymmetry is deliberate and one-directional: the verb is the gate
/// (nothing reaches the store without passing it), and the boot load is reading
/// back rows that a FUTURE broker version may have written with options this one
/// does not know. Refusing them would make a rolling downgrade lose the whole
/// queue's configuration instead of the one option it cannot honour.
pub(crate) fn parse_stored_options(v: &serde_json::Value) -> QueueOptions {
    let mut o = QueueOptions::default();
    let g = |k: &str| v.get(k).and_then(|x| x.as_i64());
    o.max_bytes = g("maxBytes");
    o.max_length = g("maxLength");
    o.ttl_ms = g("ttlSeconds").map(|s| s.saturating_mul(1000));
    o.lease_ms = g("leaseSeconds").map(|s| s.saturating_mul(1000));
    o.retry_limit = g("retryLimit").map(|n| n.clamp(0, u32::MAX as i64) as u32);
    o.policy = v
        .get("policy")
        .and_then(|x| x.as_str())
        .and_then(Policy::parse);
    o.window = v.get("windowBuffer").and_then(|w| {
        let ms = w.get("ms").and_then(|x| x.as_u64()).unwrap_or(0);
        let count = w.get("count").and_then(|x| x.as_u64()).unwrap_or(0) as usize;
        (ms > 0 || count > 0).then_some(Window { ms, count })
    });
    o
}

/// The RAM-class backstop: once a second, expire leases, head-drop ttl'd
/// messages and collect idle implicit queues on the rings nobody touched.
/// Leases and ttl are also enforced on every ring touch, so a busy queue needs
/// nothing; an idle implicit queue has no touch at all, and without this loop
/// the broker would hold one ring per short-lived inbox for the life of the
/// process. No lock outside the engine's own maps.
pub(crate) fn spawn_backstop(eph: Arc<Ephemeral>) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut iv = tokio::time::interval(std::time::Duration::from_millis(1000));
        iv.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            iv.tick().await;
            let s = eph.sweep(crate::util::now_epoch_ms());
            if s.redelivered > 0
                || s.exhausted > 0
                || s.dropped_ttl > 0
                || s.gc_queues > 0
                || s.gc_rings > 0
                || s.gc_groups > 0
            {
                tracing::info!(
                    target: "ephemeral",
                    redelivered = s.redelivered,
                    exhausted = s.exhausted,
                    dropped_ttl = s.dropped_ttl,
                    gc_queues = s.gc_queues,
                    gc_dropped = s.gc_dropped,
                    gc_rings = s.gc_rings,
                    gc_groups = s.gc_groups,
                    queues = eph.queue_count(),
                    bytes = eph.global_bytes(),
                    "backstop"
                );
            }
        }
    })
}

// ===========================================================================
// Tests (EPHEMERAL_QUEUES.md §7.1, the "pure logic" half)
// ===========================================================================

#[cfg(test)]
#[path = "tests_unit/ephemeral_engine.rs"]
mod ephemeral_engine_tests;

// §3.7 — the placement half: the rendezvous hash, the single-broker
// short-circuit, the ownership-move wipe and the ghost backstop.
