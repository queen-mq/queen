//! `rsm/` — the replicated state machine of PLAN_RAFT.md: Queen on one
//! replicated log.
//!
//! One leader turns client commands into log entries of EFFECTS; every node
//! applies committed entries, in order, to its own full copy of the state
//! (per-queue logs plus an embedded ordered store). This module is the
//! whole of that machinery; nothing outside it may write committed state.
//!
//! # The module map (§3.4)
//!
//! The map below is the plan's, verbatim, with the work package that owns each
//! module. A module that does not exist yet is declared here as an EMPTY INLINE
//! module with its doc comment, so that:
//!
//! - the map is in the code, not only in the plan, and `cargo doc` shows it;
//! - the crate compiles today, with `rsm::` reachable from both crate roots;
//! - the WP that fills a module changes exactly ONE line here —
//!   `pub mod apply {}` becomes `pub mod apply;` — and creates `apply.rs`
//!   (or `apply/mod.rs`). No other file is touched, so parallel WPs do not
//!   collide on this one.
//!
//! An inline stub must never grow a body. Code goes in the file.
//!
//! | module | role | owner |
//! |---|---|---|
//! | [`effect`] | the effect catalogue and its codec (§5.2) | WP-1.1 (done) |
//! | [`entry`] | entry header, commands, outcomes, request ids (§5.1, §5.4) | WP-1.1 (done) |
//! | `command` | command types built by the receiver (§9.1) | WP-1.7 |
//! | `planner` | leader-side planning, pure over (committed view, overlay) (§7) | WP-1.5, phase 2 |
//! | `apply` | the only mutator of committed state (I1) | WP-1.4 |
//! | `state` | committed view: what the planner reads of the store | WP-1.2 |
//! | `store` | ordered store adapter (heed, D9) and keyspaces (§6.1) | WP-1.2 |
//! | `qlog` | the queue logs: the write-ahead log and the payloads (§11.2) | done |
//! | `dedup` | the dedup index, option (a) lean encoding (D10) | WP-1.2 |
//! | `batcher` | cycle driver: drain, plan, propose, await apply (§7.1) | WP-1.6 |
//! | `replicator` | the consensus seam: trait + `local` + `raft` (§12.1) | WP-1.6, WP-3.1 |
//! | `replicator::raft` | openraft: its log storage on the queue logs, its state machine the apply thread | done |
//! | `snapshot` | durable point, manifest, transfer, install (§11.6) | WP-4.6 |
//! | `net` | port 6634: framing, handshake, connection pools (§12.5) | WP-4.1 |
//! | `forward` | receiver → leader commands, hold, retries (§9.2) | WP-4.2 |
//! | `reads` | local stale reads and the read barrier (§9.4) | WP-2.6, WP-4.5 |
//! | `loops` | leader-only and node-local loops (§10) | phase 2 |
//! | `identity` | IDENTITY, bootstrap, join, replacement (§12.6) | WP-4.3 |
//! | `digest` | divergence detection (§12.9) | WP-4.7 |
//! | `local_metrics` | node-local metrics store (D17) | WP-2.8 |
//! | `faults` | crash points (§13.5) | WP-1.8 |
//!
//! # The rules this module lives under
//!
//! - **I1** committed state is mutated only by `apply`.
//! - **I2** `apply` is a pure function of (committed state, entry): no clock,
//!   no randomness, no environment, no hash-map iteration order, no floats.
//! - **I15** every I/O, RPC and store call has a deadline; no blocking call on
//!   a tokio worker; no `std::sync::Mutex` across an `.await`.
//! - **I16** an unknown effect kind, outcome version or catalogue version
//!   STOPS this node (no votes, no acks, no apply). It is never skipped. So
//!   does a body whose frame verified and which still did not decode: those
//!   bytes are what a quorum committed, so they are not a torn tail and §11.5
//!   must not truncate or discard them (I11). Both are
//!   [`effect::CodecError::fatal`].
//!
//! The HTTP handlers reach all of this through the storage seam, `facade`.

/// Dashboard data in raft mode: node-local metric rows, their collector, the
/// cross-node gather and the views that re-aggregate them (D17, §14.6).
pub mod dashboard;
pub mod effect;
pub mod entry;
pub mod facade;
pub mod local_metrics;
pub mod maintenance;
pub(crate) mod retention_due;
pub mod retention_scan;
/// Traces on disk: the node's trace environment (`PLAN_TRACES_ON_DISK.md`).
pub mod traces;

// ---------------------------------------------------------------------------
// The map as stubs. One line each, replaced by the owning WP (see the header).
// ---------------------------------------------------------------------------

/// Command types built by the receiver (§9.1): request id, deadline, tenant,
/// producer subject, kind, and the receiver's pre-work (hashes, packed blobs,
/// encrypted frames, message ids). Owner: WP-1.7.
pub mod command {}

/// Leader-side planning (§7): pure functions over (committed view, overlay)
/// producing effects and outcomes, never mutations (I1). One submodule per
/// atomic unit of §8. Owners: WP-1.5 (push, pop, ack), phase 2 (the rest).
pub mod planner;

/// The apply thread: the ONLY mutator of the store (I1), deterministic (I2),
/// plus counters, wakes, waiters, durable points (§11.4) and recovery (§11.5).
/// Owner: WP-1.4.
pub mod apply;

/// Push admission: the byte budget that holds, then refuses, storage-growing
/// commands when the planner falls behind.
pub mod admit;
/// Room for request bodies before they are read (2.12, `body_edge.rs`).
pub mod body_edge;

/// The committed view: what the planner reads of the store. Owner: WP-1.2.
pub mod state;

/// The ordered store adapter (heed/LMDB, D9) and the replicated keyspaces of
/// §6.1, with the four ratified pins: `MDB_NOSYNC`, a read-transaction handle
/// (never free-standing get/scan), `max_readers` ≥ the blocking pool, and the
/// map-size rule of §11.8. Owner: WP-1.2.
pub mod store;

/// The store's node-local background repack, paced by `QUEEN_STORE_REPACK_*`
/// (a pass every 10 minutes by default): the RAM tables' rows copied into
/// fresh allocations, so memory left in half-used allocator pages can go back
/// to the kernel.
pub mod repack;

/// The store's node-local background scrub, paced by `QUEEN_STORE_SCRUB_*`.
pub mod scrub;

/// The queue logs (`ALICE_PGLESS_NEWARCH.md` §3): one append-only log per
/// queue, the ONLY write-ahead log and the only copy of the payloads. Record
/// codec, per-queue writer with group commit, sparse `.qidx` index, read/scan,
/// recovery with torn-tail truncation, and retention.
pub mod qlog;

/// Dedup, option (a) in the lean encoding (D10): a store index per hash
/// `(pid, hash) → (offset, created_at)`, pruned by the txns window, whose hash
/// lists outlive the messages retention deletes. Owner: WP-1.2.
pub mod dedup;
/// The boot's refill of the `txns` rows' hash lists from the queue logs
/// (the checkpoint keeps them there, [`dedup::txns_without_hashes`]).
pub mod txns_refill;

/// The cycle driver (§7.1): drain the command channel under the batch caps,
/// plan, propose, wait for local apply, clear the overlay. Owner: WP-1.6.
pub mod batcher;

/// The consensus seam (§12.1): the `Replicator` trait, `local` (one node, no
/// consensus protocol), `raft` (openraft over the queue logs) and `node` (the
/// boot-time choice between them).
pub mod replicator;

/// Durable point, manifest, transfer and the atomic `CURRENT`-flip install
/// (§11.6, I17). Owner: WP-4.6.
pub mod snapshot {}

/// Port 6634 (D12): length-prefixed frames, the mutual HMAC handshake, the
/// sequenced per-frame MAC, one reader task per connection, separate pools for
/// Raft RPCs, forwarding and snapshots. Owner: WP-4.1.
pub mod net {}

/// Receiver → leader: commands, outcomes, `PayloadRead`, request-id retries
/// and the hold of D13 (§9.2). Owner: WP-4.2.
pub mod forward {}

/// Reads (§9.4): local stale reads from store read transactions and immutable
/// file bytes, and the coalesced read barrier for linearizable reads.
/// Owners: WP-2.6, WP-4.5.
pub mod reads {}

/// The loops of §10: leader-only (timer wheel, retention, KV and trace expiry,
/// chunked deletes, cluster version) and node-local (metrics, durable points,
/// snapshot triggers, digest reports). Owner: phase 2.
pub mod loops {}

/// IDENTITY `{cluster_id, node_id, generation, disk_uuid, fence}`, bootstrap,
/// join and replacement (§12.6, D21, I9). Owner: WP-4.3.
pub mod identity {}

/// Divergence detection (§12.9): the digest chain and the state digest.
/// Owner: WP-4.7.
pub mod digest {}

/// The data directory and the ports of a starting node while another process
/// still has them: a lock, and a bounded wait.
pub mod boot_wait;
/// Crash points (§13.5), from the pgless `native/faults.rs`. Owner: WP-1.8.
pub mod fasthash;
/// A storage error that stops the node: restart (exit 75) or stay stopped
/// (2.12, `fatal.rs`).
pub mod fatal;
pub mod faults;

/// A KV call's reads, rendered by apply at the call's own position (Jepsen W4).
pub mod kv_reads;

/// Node-local timing metrics (O18, D17, PERF-1): the lock-free `queen_raft_*`
/// histograms and counters the pipeline feeds and `/metrics/prometheus` reads.
/// Not replicated; gated by `QUEEN_RAFT_METRICS` (default on).
pub mod timing;

pub mod catalog;
/// The consumption engine: the one writer of every group's cursors and leases.
pub mod consume;
/// TEMPORARY claim-scarcity diagnostics (2026-09-21). Not for merge.
pub mod dbgctr;
/// Grants and switches, alike in every group: what a change of one is, which of
/// two is the later, and how a group and the catalog are brought in line.
pub mod limits;

/// The cluster link: a standby cluster replays a source cluster's committed
/// entries until it is promoted.
pub mod link;
/// Whether a list joined from several groups has every namespace, once.
pub mod lives;
/// Moves of namespaces between sub-clusters: owner states, the guard's list,
/// what the groups of a move say to each other (PLAN_GROUPS_AND_MOVES.md).
pub mod moving;
/// Who owns what: the rule a namespace move, its guard and its cleanup share
/// (PLAN_GROUPS_AND_MOVES.md, rule 3).
pub mod owner;
/// Routing without copies (PLAN_ROUTING.md): the `where` language, reading
/// queues and filtered groups, and the link frames they are made of.
pub mod route;

#[cfg(test)]
pub(crate) mod tests;
