//! QueenMQ broker as an embeddable Rust library.
//!
//! This crate root exists alongside `src/main.rs` (the standalone HTTP broker
//! binary) and compiles the SAME module tree. The binary keeps its own crate
//! root and its own `mod` declarations, so the server is byte-identical with or
//! without this file; the library target adds the [`embedded`] facade on top.
//!
//! The embedded facade does not re-implement any broker logic: every operation
//! invokes the same handler functions the HTTP router dispatches to, minus the
//! socket, and parses the rendered bytes back into [`queen_protocol`] types —
//! the same types the `protocol_conformance` tests pin those bytes to. Running
//! embedded therefore IS running the broker, not a lookalike.
//!
//! Entry point: [`embedded::Broker::start`].
//!
//! The engine modules below are compiled for both targets. In the library they
//! are intentionally private — the supported public surface is `embedded` (plus
//! the re-exported protocol types); everything else remains an implementation
//! detail with no stability promise. `dead_code` is allowed crate-wide because
//! the library target does not reference the HTTP-only paths (router, mesh,
//! auth middleware) that the binary uses.
#![allow(dead_code)]
// The handlers module glob-re-exports every handler family for the binary's
// router; the library target dispatches only to the data-path families, so the
// unused-glob lint would fire on files this target deliberately does not edit.
#![allow(unused_imports)]

mod auth;
mod config;
mod encryption;
// EPHEMERAL_QUEUES.md §3.2 — twin of the `mod ephemeral;` in main.rs.
mod ephemeral;
mod frames;
mod handlers;
// The cluster's health score (health_score.rs), GET /api/v1/status/health.
// Twin of the `mod health_score;` in main.rs.
mod health_score;
mod httpget;
// Twin of the `mod kafka_inproc;` in main.rs: the Kafka facade run IN-PROCESS
// (feature `kafka`). Compiled, never started here, and its process-global reads
// `None` for `handlers::status`.
#[cfg(feature = "kafka")]
mod kafka_inproc;
// Locks: a lock and a semaphore as leases stored in KV; `POST /api/v1/locks`
// is turned into KV calls by the node that received it. Twin of the
// `mod locks;` in main.rs.
mod locks;
// The memory guard (memguard.rs): refuses heavy reads and storage-growing
// writes near the memory limit. Twin of the `mod memguard;` in main.rs.
mod memguard;
// Namespaces (PLAN_NAMESPACES.md): the unit that commits together, and the
// raft group each lives in. Twin of the `mod namespaces;` in main.rs.
mod namespaces;
// The memory plan and the byte budgets (membudget.rs). Twin of the
// `mod membudget;` in main.rs.
mod membudget;
// A client that does not take its answer is closed (stallio.rs). Twin of
// the `mod stallio;` in main.rs.
mod metrics;
mod notify;
mod obs;
mod peerclient;
mod stallio;
// Twin of the `mod pg_inproc;` in main.rs: the Postgres connectors run
// IN-PROCESS (feature `pg`). Compiled, never started here, and its
// process-global reads `None` for `handlers::status`.
#[cfg(feature = "pg")]
mod pg_inproc;
mod quota;
// The replicated state machine: the broker's storage. In BOTH crate roots (the
// twin-list rule of this header): the embedded `queen::Broker` is a
// single-node deployment, which is exactly the topology the LocalReplicator
// serves (O15).
mod rsm;
// Twin of the `mod s3_inproc;` in main.rs: the S3 sink run IN-PROCESS (feature
// `s3`). Compiled, never started here, and its process-global reads `None` for
// `handlers::status`.
#[cfg(feature = "s3")]
mod s3_inproc;
// What a scoped client may reach (twin of `mod scope;` in main.rs).
#[allow(dead_code)]
mod scope;
mod switches;
mod syscollect;
mod tenant;
mod util;

// Test builds only: the system allocator, counted on the threads that ask
// (`test_alloc::peak_during`), for the tests that bound a route's memory.
#[cfg(test)]
mod test_alloc;
#[cfg(test)]
#[global_allocator]
static TEST_ALLOC: test_alloc::Counting = test_alloc::Counting;

/// Broker version, embedded from server.json at build time (see build.rs).
/// Same value the binary reports from /health.
pub const VERSION: &str = env!("QUEEN_VERSION");

pub mod embedded;

/// W7 fuzz entry points (PLAN_SINGLE_BINARY.md): the broker's untrusted
/// decoders as `fn(&[u8])`, driven by `server/fuzz` (cargo-fuzz). Not a
/// supported API; compiled for tests and with the `fuzzing` feature only.
#[cfg(any(test, feature = "fuzzing"))]
#[doc(hidden)]
pub mod fuzzing;

/// The canonical wire types, re-exported so embedding applications can name
/// request/response types without adding a second dependency.
pub use queen_protocol as protocol;

pub use embedded::{Broker, BrokerConfig, DeleteQueueResult, Error, StartError};
