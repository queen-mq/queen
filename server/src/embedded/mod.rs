//! Embed the QueenMQ broker in a Rust application.
//!
//! ```no_run
//! use queen::{Broker, BrokerConfig};
//! use queen::protocol as qp;
//!
//! # async fn demo() -> Result<(), Box<dyn std::error::Error>> {
//! let broker = Broker::start(
//!     BrokerConfig::new().raft("/var/lib/myapp/queen"),
//! )
//! .await?;
//!
//! broker
//!     .configure(&qp::ConfigureRequest::new("jobs"))
//!     .await?;
//! broker
//!     .push(vec![qp::PushItem::new("jobs", serde_json::json!({"n": 1}))])
//!     .await?;
//!
//! let popped = broker.pop("jobs", &qp::PopParams::default()).await?;
//! for m in &popped.messages {
//!     broker
//!         .ack(&qp::AckRequest {
//!             transaction_id: m.transaction_id.clone(),
//!             partition_id: m.partition_id.clone(),
//!             status: qp::AckStatus::Completed,
//!             consumer_group: Some(m.consumer_group.clone()),
//!             lease_id: Some(m.lease_id.clone()),
//!             error: None,
//!         })
//!         .await?;
//! }
//! broker.shutdown().await;
//! # Ok(())
//! # }
//! ```
//!
//! Every operation goes through the SAME handler functions the HTTP router
//! dispatches to — constructed extractors in, rendered bytes out, parsed back
//! into [`queen_protocol`] types. Behaviour, defaults and edge cases are
//! therefore the HTTP broker's, by construction. The push/ack render paths are
//! pinned to the protocol types by the `protocol_conformance` tests; the
//! remaining response bodies are covered by the embedded end-to-end test
//! (`tests/embedded_raft_smoke.rs`). The serde round-trip this costs is noise
//! next to the state machine work behind each call.
//!
//! # Scope and caveats (v1)
//!
//! * **Storage** is the broker's own: the replicated state machine on a
//!   single node, durable in the data directory given to
//!   [`BrokerConfig::raft`] (or `QUEEN_RAFT_DIR`). One data directory takes
//!   one broker at a time: [`Broker::start`] waits `QUEEN_BOOT_WAIT_S` (30)
//!   for another one that has it, then returns [`StartError::Config`].
//! * **`shutdown`** hands leadership off (a no-op off a cluster) and stops the
//!   loops this module spawned.
//! * **Panics.** The broker's own doctrine (PLAN_SINGLE_BINARY.md W1) is
//!   unwind everywhere except the core: `start` installs a panic hook
//!   (`obs::panic_policy::install_embedded`, chained to the host's) that
//!   ABORTS the process when a core thread panics (planner, log writer, apply,
//!   checkpoint, openraft) — crash, then replay from the data dir — and leaves
//!   every other panic, including the host's own, to unwind.
//! * **Not exposed in v1**: consumer-group administration (list/seek/delete),
//!   queue listings, traces and the streams surface — the DLQ is covered
//!   ([`Broker::dlq`], [`Broker::retry_message`], [`Broker::dlq_replay`],
//!   [`Broker::delete_message`]). Prefer [`Broker::dlq_replay`]: it addresses
//!   the dead-letter ROW, which names exactly one consumer group's record.
//! * Env tuning knobs (`QUEEN_*`, `LOG_*`) are honoured exactly like the
//!   binary; [`BrokerConfig`] fields win where both are set. Exceptions:
//!   `QUEEN_TENANCY_HEADER` and `JWT_ENABLED` are ignored embedded (a warning
//!   is logged) — see [`BrokerConfig`]. A malformed boolean env var makes the
//!   binary exit; [`Broker::start`] returns [`StartError::Config`] instead.
//!   Logging goes through `tracing` — install your own subscriber (the
//!   library never does).

mod boot;

use std::path::PathBuf;
use std::sync::Arc;

use axum::body::Bytes;
use axum::extract::{Extension, Path, Query, State};
use axum::http::StatusCode;
use axum::response::Response;

use queen_protocol as qp;

use crate::handlers::AppState;

// ---------------------------------------------------------------- errors

/// Why [`Broker::start`] failed. The broker binary exits the process on these;
/// the library reports them.
#[derive(Debug)]
pub enum StartError {
    /// A knob has an unusable value (e.g. an unparseable boolean env var, no
    /// data directory, or one that another broker has). The binary exits on
    /// these; the library refuses to start instead — see the pre-validation
    /// in `embedded/boot.rs`.
    Config(String),
}

impl std::fmt::Display for StartError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Config(e) => write!(f, "configuration: {e}"),
        }
    }
}

impl std::error::Error for StartError {}

/// Operation failure. Mirrors what an HTTP client would see, minus the
/// transport: the broker signals outcomes through a status code plus an
/// `{"error": …}` body, and this enum is that mapping.
#[derive(Debug)]
pub enum Error {
    /// The request was malformed (HTTP 400 territory: bad body, missing field).
    /// Terminal — retrying the same request cannot succeed.
    InvalidRequest(String),
    /// The addressed entity does not exist (HTTP 404 territory). Terminal.
    NotFound(String),
    /// The broker refused or failed the operation. `status` is the HTTP code
    /// the handler chose (`None` when the failure was reported inside a 200
    /// body, as pop and configure do). A 5xx here is usually transient
    /// (overload, no leader yet) and worth a retry with backoff; an in-body
    /// failure is usually semantic and terminal.
    Broker {
        status: Option<u16>,
        message: String,
    },
    /// The broker's response bytes did not parse into the protocol type. This
    /// is a bug, never expected: the push/ack render paths are pinned to the
    /// protocol types by the `protocol_conformance` tests, and the remaining
    /// bodies are covered by the embedded end-to-end test.
    Decode(String),
}

impl Error {
    fn broker(status: Option<u16>, message: impl Into<String>) -> Self {
        Self::Broker {
            status,
            message: message.into(),
        }
    }

    /// The HTTP status code behind this error, when one exists.
    pub fn status(&self) -> Option<u16> {
        match self {
            Self::InvalidRequest(_) => Some(400),
            Self::NotFound(_) => Some(404),
            Self::Broker { status, .. } => *status,
            Self::Decode(_) => None,
        }
    }
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidRequest(e) => write!(f, "invalid request: {e}"),
            Self::NotFound(e) => write!(f, "not found: {e}"),
            Self::Broker {
                status: Some(s),
                message,
            } => write!(f, "broker error (status {s}): {message}"),
            Self::Broker {
                status: None,
                message,
            } => write!(f, "broker error: {message}"),
            Self::Decode(e) => write!(f, "response decode: {e}"),
        }
    }
}

impl std::error::Error for Error {}

// ---------------------------------------------------------------- config

/// Configuration for [`Broker::start`].
///
/// Every field is optional: unset fields fall back to the same environment
/// variables and defaults the broker binary reads (`QUEEN_RAFT_DIR`,
/// `QUEEN_*` tuning knobs, …), so an embedded broker in a container behaves
/// like the image. Two env knobs are deliberately NOT honoured embedded (a
/// warning is logged if set): `QUEEN_TENANCY_HEADER` (embedded is single-tenant
/// by construction) and `JWT_ENABLED` (there is no HTTP surface to
/// authenticate; the in-process caller is trusted). `QUEEN_MAX_BODY_BYTES` has
/// no embedded equivalent either — there is no request body to cap.
#[derive(Debug, Clone, Default)]
pub struct BrokerConfig {
    /// Per-request deadline in milliseconds (env `QUEEN_STMT_TIMEOUT_MS`,
    /// default 30000).
    pub stmt_timeout_ms: Option<u64>,
    /// The durable data directory (env `QUEEN_RAFT_DIR`). Required: one of the
    /// two must be set.
    pub raft_dir: Option<PathBuf>,
    /// Refuse writes (`507`) once the data directory's filesystem is at least
    /// this percent used (env `QUEEN_RAFT_DISK_HIGH_PCT`, default 85). 100
    /// leaves only a full disk to the gate.
    pub raft_disk_high_pct: Option<f64>,
    /// Accept writes again below this percent once the disk gate has closed
    /// (env `QUEEN_RAFT_DISK_LOW_PCT`, default 80).
    pub raft_disk_low_pct: Option<f64>,
}

impl BrokerConfig {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn stmt_timeout_ms(mut self, ms: u64) -> Self {
        self.stmt_timeout_ms = Some(ms);
        self
    }

    /// The broker's durable data directory (PLAN_RAFT WP-2.10).
    pub fn raft(mut self, data_dir: impl Into<PathBuf>) -> Self {
        self.raft_dir = Some(data_dir.into());
        self
    }

    /// Set the disk gate in one call: refuse writes at `high` percent of the
    /// data directory's filesystem used, accept them again below `low`.
    pub fn raft_disk_pct(mut self, high: f64, low: f64) -> Self {
        self.raft_disk_high_pct = Some(high);
        self.raft_disk_low_pct = Some(low);
        self
    }
}

// ---------------------------------------------------------------- results

/// Outcome of [`Broker::delete_queue`]. Deleting a queue that does not exist
/// is not an error (`existed: false`), matching the HTTP API.
///
/// `existed`/`deleted` are deliberately NOT defaulted: if the rendered body
/// ever drops or renames them, the call surfaces [`Error::Decode`] instead of
/// silently reading as "nothing was deleted".
#[derive(Debug, Clone, serde::Deserialize)]
pub struct DeleteQueueResult {
    pub existed: bool,
    pub deleted: bool,
    #[serde(default)]
    pub message: Option<String>,
}

// ---------------------------------------------------------------- broker

/// An in-process QueenMQ broker handle. `Clone` is cheap (one `Arc`) — clone
/// it into every task that produces or consumes; hold at least one for the
/// lifetime of the application and call [`Broker::shutdown`] on the way out.
///
/// Must be created and used inside a Tokio runtime: the engine spawns its
/// background work on the ambient runtime.
#[derive(Clone)]
pub struct Broker {
    inner: Arc<Inner>,
}

struct Inner {
    st: Arc<AppState>,
    tasks: std::sync::Mutex<Vec<tokio::task::JoinHandle<()>>>,
    /// On the data directory. The last field: let go after the state machine.
    _lock: crate::rsm::boot_wait::DirLock,
}

impl Broker {
    /// Boot the broker engine: open the data directory, start the state
    /// machine and the background machinery. Returns once the broker is ready
    /// to serve operations.
    pub async fn start(cfg: BrokerConfig) -> Result<Self, StartError> {
        let booted = boot::boot(&cfg).await?;
        Ok(Self {
            inner: Arc::new(Inner {
                st: booted.st,
                tasks: std::sync::Mutex::new(booted.tasks),
                _lock: booted.lock,
            }),
        })
    }

    /// Push one or more messages. Per-item outcomes (queued / duplicate /
    /// error / failed) are in the returned vector, in request order — a
    /// partial failure is not an `Err`.
    pub async fn push(&self, items: Vec<qp::PushItem>) -> Result<Vec<qp::PushResult>, Error> {
        let body = serde_json::to_vec(&qp::PushRequest::new(items))
            .map_err(|e| Error::InvalidRequest(e.to_string()))?;
        let resp = crate::handlers::handle_push(
            State(self.inner.st.clone()),
            Extension(crate::auth::AuthedSub(None)),
            Extension(crate::tenant::Tenant::default_tenant()),
            None,
            Bytes::from(body),
        )
        .await;
        let (status, bytes) = read_response(resp).await;
        if !status.is_success() {
            return Err(error_from(status, &bytes));
        }
        parse(&bytes)
    }

    /// Claim messages from any partition of `queue`. An empty claim returns an
    /// empty [`qp::PopResponse`], not an error. With `params.wait = true` this
    /// long-polls up to `params.timeout_millis` (broker default 30s), parking
    /// on the broker's in-process waker — no polling loop needed.
    pub async fn pop(&self, queue: &str, params: &qp::PopParams) -> Result<qp::PopResponse, Error> {
        let p: crate::handlers::PopParams = pop_params(params, None, None)?;
        let resp = crate::handlers::handle_pop(
            State(self.inner.st.clone()),
            Extension(crate::tenant::Tenant::default_tenant()),
            None,
            Path(queue.to_string()),
            Query(p),
        )
        .await;
        pop_response(resp, queue).await
    }

    /// Claim messages from one named partition of `queue`.
    pub async fn pop_partition(
        &self,
        queue: &str,
        partition: &str,
        params: &qp::PopParams,
    ) -> Result<qp::PopResponse, Error> {
        let p: crate::handlers::PopParams = pop_params(params, None, None)?;
        let resp = crate::handlers::handle_pop_partition(
            State(self.inner.st.clone()),
            Extension(crate::tenant::Tenant::default_tenant()),
            None,
            Path((queue.to_string(), partition.to_string())),
            Query(p),
        )
        .await;
        pop_response(resp, queue).await
    }

    /// Discovery pop across every queue matching `params.namespace` /
    /// `params.task` (at least one is required).
    pub async fn pop_discover(&self, params: &qp::PopParams) -> Result<qp::PopResponse, Error> {
        let p: crate::handlers::PopDiscoverParams =
            pop_params(params, params.namespace.as_deref(), params.task.as_deref())?;
        let resp = crate::handlers::handle_pop_discover(
            State(self.inner.st.clone()),
            Extension(crate::tenant::Tenant::default_tenant()),
            None,
            Query(p),
        )
        .await;
        pop_response(resp, "").await
    }

    /// Ack (or nack) one message. Like the HTTP API, a REJECTED ack (expired
    /// or foreign lease, unknown message) is
    /// `Ok` with `success: false` and the reason in `error` — inspect the
    /// [`qp::AckResult`]; `Err` here means the request itself was malformed.
    pub async fn ack(&self, req: &qp::AckRequest) -> Result<qp::AckResult, Error> {
        let body = serde_json::to_vec(req).map_err(|e| Error::InvalidRequest(e.to_string()))?;
        let resp = crate::handlers::handle_ack(
            State(self.inner.st.clone()),
            Extension(crate::tenant::Tenant::default_tenant()),
            None,
            Bytes::from(body),
        )
        .await;
        let (status, bytes) = read_response(resp).await;
        if !status.is_success() {
            return Err(error_from(status, &bytes));
        }
        let results: Vec<qp::AckResult> = parse(&bytes)?;
        results
            .into_iter()
            .next()
            .ok_or_else(|| Error::Decode("empty ack result array".into()))
    }

    /// Ack a batch under one consumer group. Per-item outcomes in order.
    pub async fn ack_batch(&self, req: &qp::AckBatchRequest) -> Result<Vec<qp::AckResult>, Error> {
        let body = serde_json::to_vec(req).map_err(|e| Error::InvalidRequest(e.to_string()))?;
        let resp = crate::handlers::handle_ack_batch(
            State(self.inner.st.clone()),
            Extension(crate::tenant::Tenant::default_tenant()),
            None,
            Bytes::from(body),
        )
        .await;
        let (status, bytes) = read_response(resp).await;
        if !status.is_success() {
            return Err(error_from(status, &bytes));
        }
        parse(&bytes)
    }

    /// Extend a lease. Renewal is best-effort: an unknown/expired lease is
    /// `success: false` in the response, not an `Err`.
    pub async fn renew_lease(
        &self,
        lease_id: &str,
        seconds: Option<i32>,
    ) -> Result<qp::RenewLeaseResponse, Error> {
        let body = serde_json::to_vec(&qp::RenewLeaseRequest { seconds })
            .map_err(|e| Error::InvalidRequest(e.to_string()))?;
        let resp = crate::handlers::handle_lease_extend(
            State(self.inner.st.clone()),
            Extension(crate::tenant::Tenant::default_tenant()),
            Path(lease_id.to_string()),
            Bytes::from(body),
        )
        .await;
        let (status, bytes) = read_response(resp).await;
        if !status.is_success() {
            return Err(error_from(status, &bytes));
        }
        parse(&bytes)
    }

    /// Atomically ack messages and/or push new ones. A rollback (an expired
    /// required lease, a duplicate push, an unknown message) is returned as
    /// `success: false` with the database's reason in `error` — inspect the
    /// response rather than expecting an `Err`, which is reserved for
    /// malformed requests and broker failures.
    pub async fn transaction(
        &self,
        req: &qp::TransactionRequest,
    ) -> Result<qp::TransactionResponse, Error> {
        let body = serde_json::to_vec(req).map_err(|e| Error::InvalidRequest(e.to_string()))?;
        let resp = crate::handlers::handle_transaction(
            State(self.inner.st.clone()),
            Extension(crate::auth::AuthedSub(None)),
            Extension(crate::tenant::Tenant::default_tenant()),
            None,
            None,
            Bytes::from(body),
        )
        .await;
        let (status, bytes) = read_response(resp).await;
        if !status.is_success() {
            return Err(error_from(status, &bytes));
        }
        parse(&bytes)
    }

    /// Create or reconfigure a queue.
    pub async fn configure(
        &self,
        req: &qp::ConfigureRequest,
    ) -> Result<qp::ConfigureResponse, Error> {
        let body = serde_json::to_vec(req).map_err(|e| Error::InvalidRequest(e.to_string()))?;
        let resp = crate::handlers::handle_configure(
            State(self.inner.st.clone()),
            Extension(crate::tenant::Tenant::default_tenant()),
            Bytes::from(body),
        )
        .await;
        let (status, bytes) = read_response(resp).await;
        if !status.is_success() {
            return Err(error_from(status, &bytes));
        }
        let parsed: qp::ConfigureResponse = parse(&bytes)?;
        if let Some(err) = &parsed.error {
            return Err(Error::broker(None, err.clone()));
        }
        Ok(parsed)
    }

    /// Delete a queue and everything in it. Idempotent: a missing queue is
    /// `existed: false`, not an error.
    pub async fn delete_queue(&self, queue: &str) -> Result<DeleteQueueResult, Error> {
        let resp = crate::handlers::handle_delete_queue(
            State(self.inner.st.clone()),
            Extension(crate::tenant::Tenant::default_tenant()),
            Path(queue.to_string()),
        )
        .await;
        let (status, bytes) = read_response(resp).await;
        if !status.is_success() {
            return Err(error_from(status, &bytes));
        }
        parse(&bytes)
    }

    /// The broker's main metrics snapshot (the `/metrics` document): counters,
    /// latencies, per-queue rates.
    pub async fn metrics(&self) -> Result<serde_json::Value, Error> {
        let resp = crate::handlers::handle_metrics(State(self.inner.st.clone())).await;
        let (status, bytes) = read_response(resp).await;
        if !status.is_success() {
            return Err(error_from(status, &bytes));
        }
        parse(&bytes)
    }

    /// The same metrics in Prometheus text exposition format.
    pub async fn prometheus(&self) -> Result<String, Error> {
        let resp = crate::handlers::handle_prometheus(State(self.inner.st.clone())).await;
        let (status, bytes) = read_response(resp).await;
        if !status.is_success() {
            return Err(error_from(status, &bytes));
        }
        String::from_utf8(bytes.to_vec()).map_err(|e| Error::Decode(e.to_string()))
    }

    /// Health document (`status`, `database`, `engine`, `version`). It makes a
    /// real database round trip, so it is a READINESS signal, not liveness —
    /// same doctrine as the HTTP `/health`: do not wire it to a restart
    /// policy. The handler answers 200 healthy and 503 unhealthy, both with
    /// the same document shape — both parse here, so read
    /// `status == "unhealthy"` from the document rather than expecting an
    /// `Err` during a DB outage.
    pub async fn health(&self) -> Result<serde_json::Value, Error> {
        let resp = crate::handlers::handle_health(State(self.inner.st.clone())).await;
        let (status, bytes) = read_response(resp).await;
        if !status.is_success() && status != StatusCode::SERVICE_UNAVAILABLE {
            return Err(error_from(status, &bytes));
        }
        parse(&bytes)
    }

    /// Dead-lettered messages, newest first, filtered by `params` (queue,
    /// consumer group, limit/offset).
    pub async fn dlq(&self, params: &qp::DlqParams) -> Result<qp::DlqResponse, Error> {
        let mut query: std::collections::HashMap<String, String> = std::collections::HashMap::new();
        for (k, v) in params.to_pairs() {
            query.insert(k.to_string(), v);
        }
        let resp = crate::handlers::handle_dlq(
            State(self.inner.st.clone()),
            Extension(crate::tenant::Tenant::default_tenant()),
            Query(query),
        )
        .await;
        let (status, bytes) = read_response(resp).await;
        if !status.is_success() {
            return Err(error_from(status, &bytes));
        }
        parse(&bytes)
    }

    /// Replay a dead-lettered message addressed by (partition, transaction id):
    /// a dead-letter row at that address is MOVED back into the log — push and
    /// delete in one log entry.
    ///
    /// Returns the handler's document: `{success, result: "moved"|"duplicate",
    /// queue, partition, consumerGroup, dlqId, originalTransactionId,
    /// replayedAs:{index, message_id, transaction_id, queueName, status,
    /// offset}, dlqRowRemoved}`. The replayed frame's transaction id is
    /// `dlq:<row id>`, so a second call answers 404 (`gone`) rather than
    /// appending a second copy, and only the addressed consumer group's record
    /// is removed. `duplicate` means nothing was written AND nothing was
    /// removed. `Err` for 404 (no dead-letter row at this address), 503 (push
    /// maintenance is on) and the 500s.
    pub async fn retry_message(
        &self,
        partition_id: &str,
        transaction_id: &str,
    ) -> Result<serde_json::Value, Error> {
        let resp = crate::handlers::handle_retry_message(
            State(self.inner.st.clone()),
            Extension(crate::auth::AuthedSub(None)),
            Extension(crate::tenant::Tenant::default_tenant()),
            Path((partition_id.to_string(), transaction_id.to_string())),
        )
        .await;
        let (status, bytes) = read_response(resp).await;
        if !status.is_success() {
            return Err(error_from(status, &bytes));
        }
        parse(&bytes)
    }

    /// `POST /api/v1/dlq/:id/replay` — the same move, addressed by the
    /// dead-letter ROW id (the `id` the DLQ listing returns).
    ///
    /// The form to prefer: an address can carry one row per consumer group,
    /// while a row id names exactly one record, so this cannot remove another
    /// group's. `queue` / `partition` override where the message lands (either
    /// half, independently; an omitted half keeps the source row's), and a
    /// destination this cluster does not carry yet is provisioned exactly as a
    /// first-contact producer push provisions one. Same document as
    /// `retry_message`; `Err` for 404 (`gone` — already replayed, purged, or
    /// not a row id), 400 (a destination named as an empty string), 503 (push
    /// maintenance) and the 500s.
    pub async fn dlq_replay(
        &self,
        dlq_id: &str,
        queue: Option<&str>,
        partition: Option<&str>,
    ) -> Result<serde_json::Value, Error> {
        let mut body = serde_json::Map::new();
        if let Some(q) = queue {
            body.insert("queue".to_string(), serde_json::json!(q));
        }
        if let Some(p) = partition {
            body.insert("partition".to_string(), serde_json::json!(p));
        }
        let resp = crate::handlers::handle_dlq_replay(
            State(self.inner.st.clone()),
            Extension(crate::tenant::Tenant::default_tenant()),
            Path(dlq_id.to_string()),
            Bytes::from(serde_json::Value::Object(body).to_string()),
        )
        .await;
        let (status, bytes) = read_response(resp).await;
        if !status.is_success() {
            return Err(error_from(status, &bytes));
        }
        parse(&bytes)
    }

    /// Delete one message (and its DLQ row, if any) by partition and
    /// transaction id.
    pub async fn delete_message(
        &self,
        partition_id: &str,
        transaction_id: &str,
    ) -> Result<serde_json::Value, Error> {
        let resp = crate::handlers::handle_delete_message(
            State(self.inner.st.clone()),
            Extension(crate::tenant::Tenant::default_tenant()),
            Path((partition_id.to_string(), transaction_id.to_string())),
        )
        .await;
        let (status, bytes) = read_response(resp).await;
        if !status.is_success() {
            return Err(error_from(status, &bytes));
        }
        parse(&bytes)
    }

    // ------------------------------------------------------------ ephemeral
    //
    // EPHEMERAL_QUEUES.md §3.1, in-process. The embedded broker is by definition
    // a single-broker deployment, which is exactly the ownership topology the
    // engine implements, so nothing here is degraded relative to HTTP.
    //
    // WHY THESE TAKE AND RETURN `serde_json::Value` while every method above
    // takes a typed `queen_protocol` struct. The typed ephemeral structs belong
    // in `queen-protocol` (§10 Q7) alongside the ones `client-rust` will use, and
    // that crate is not this phase's to edit — publishing a second, divergent
    // set of owned types here and then having to keep them in step with the
    // protocol crate for ever is a worse outcome than one honest JSON seam. When
    // the protocol structs land, these signatures tighten and the bodies do not
    // move: they already go through the same handler the router dispatches to,
    // which is the property that makes running embedded BE running the broker.
    //
    // The errors are the HTTP ones (`Error::status()` carries the code), so the
    // ladder of §1.6 is observable from here exactly as a client sees it.

    /// `POST /api/v1/ephemeral/push` — `{queue, partition?, messages:[{payload}]}`.
    pub async fn ephemeral_push(
        &self,
        body: serde_json::Value,
    ) -> Result<serde_json::Value, Error> {
        self.eph(
            crate::handlers::handle_ephemeral_push(
                State(self.inner.st.clone()),
                Extension(crate::auth::AuthedSub(None)),
                Extension(crate::tenant::Tenant::default_tenant()),
                // EPHEMERAL_QUEUES.md §3.6 — no inbound headers here, and none
                // are needed: the embedded broker has no mesh, so `route` always
                // answers `Local` and the forwarding branch these carry is
                // unreachable. An EMPTY map is the truthful value (this call
                // arrived through no HTTP request at all), not a placeholder.
                axum::http::HeaderMap::new(),
                Bytes::from(body.to_string()),
            )
            .await,
        )
        .await
    }

    /// `GET /api/v1/ephemeral/pop` — the query string as key/value pairs.
    pub async fn ephemeral_pop(
        &self,
        params: &[(&str, String)],
    ) -> Result<serde_json::Value, Error> {
        let q: std::collections::HashMap<String, String> = params
            .iter()
            .map(|(k, v)| ((*k).to_string(), v.clone()))
            .collect();
        self.eph(
            crate::handlers::handle_ephemeral_pop(
                State(self.inner.st.clone()),
                Extension(crate::auth::AuthedSub(None)),
                Extension(crate::tenant::Tenant::default_tenant()),
                axum::http::HeaderMap::new(),
                // The URI the handler would relay: unreachable without a mesh
                // (see the push above), so the route it names is the only thing
                // that has to be right.
                axum::http::Uri::from_static("/api/v1/ephemeral/pop"),
                Query(q),
            )
            .await,
        )
        .await
    }

    /// `POST /api/v1/ephemeral/ack` — `{queue, group?, acks:[{id, status?}]}`.
    pub async fn ephemeral_ack(&self, body: serde_json::Value) -> Result<serde_json::Value, Error> {
        self.eph(
            crate::handlers::handle_ephemeral_ack(
                State(self.inner.st.clone()),
                Extension(crate::auth::AuthedSub(None)),
                Extension(crate::tenant::Tenant::default_tenant()),
                axum::http::HeaderMap::new(),
                Bytes::from(body.to_string()),
            )
            .await,
        )
        .await
    }

    /// `POST /api/v1/ephemeral/configure` — `{queue, options?}`. The options are
    /// a CLOSED list and an unknown key is a 400, not a silently ignored field.
    pub async fn ephemeral_configure(
        &self,
        body: serde_json::Value,
    ) -> Result<serde_json::Value, Error> {
        self.eph(
            crate::handlers::handle_ephemeral_configure(
                State(self.inner.st.clone()),
                Extension(crate::auth::AuthedSub(None)),
                Extension(crate::tenant::Tenant::default_tenant()),
                Bytes::from(body.to_string()),
            )
            .await,
        )
        .await
    }

    /// `POST /api/v1/ephemeral/reset` — drop every message, void every lease,
    /// rewind every cursor. Legal only because of the loss contract (§1.2).
    pub async fn ephemeral_reset(&self, queue: &str) -> Result<serde_json::Value, Error> {
        self.eph(
            crate::handlers::handle_ephemeral_reset(
                State(self.inner.st.clone()),
                Extension(crate::auth::AuthedSub(None)),
                Extension(crate::tenant::Tenant::default_tenant()),
                axum::http::HeaderMap::new(),
                Bytes::from(serde_json::json!({ "queue": queue }).to_string()),
            )
            .await,
        )
        .await
    }

    /// `DELETE /api/v1/ephemeral/queue/:queue` — the rings AND the declaration.
    pub async fn ephemeral_delete(&self, queue: &str) -> Result<serde_json::Value, Error> {
        self.eph(
            crate::handlers::handle_ephemeral_delete_queue(
                State(self.inner.st.clone()),
                Extension(crate::auth::AuthedSub(None)),
                Extension(crate::tenant::Tenant::default_tenant()),
                axum::http::HeaderMap::new(),
                Path(queue.to_string()),
                Query(std::collections::HashMap::new()),
            )
            .await,
        )
        .await
    }

    /// `GET /api/v1/ephemeral/queues` — declared and live implicit, zero DB.
    pub async fn ephemeral_queues(&self) -> Result<serde_json::Value, Error> {
        self.eph(
            crate::handlers::handle_ephemeral_queues(
                State(self.inner.st.clone()),
                Extension(crate::auth::AuthedSub(None)),
                Extension(crate::tenant::Tenant::default_tenant()),
                axum::http::HeaderMap::new(),
                axum::http::Uri::from_static("/api/v1/ephemeral/queues"),
                Query(std::collections::HashMap::new()),
            )
            .await,
        )
        .await
    }

    /// `GET /api/v1/ephemeral/queues/:queue/depth`. `Error::NotFound` when the
    /// queue is not on this broker — which for an implicit queue means it was
    /// never used or has been idle-collected, and both are honestly "not here".
    pub async fn ephemeral_depth(
        &self,
        queue: &str,
        group: Option<&str>,
    ) -> Result<serde_json::Value, Error> {
        let mut q: std::collections::HashMap<String, String> = std::collections::HashMap::new();
        if let Some(g) = group {
            q.insert("group".into(), g.to_string());
        }
        self.eph(
            crate::handlers::handle_ephemeral_depth(
                State(self.inner.st.clone()),
                Extension(crate::auth::AuthedSub(None)),
                Extension(crate::tenant::Tenant::default_tenant()),
                axum::http::HeaderMap::new(),
                axum::http::Uri::from_static("/api/v1/ephemeral/queues"),
                Path(queue.to_string()),
                Query(q),
            )
            .await,
        )
        .await
    }

    /// One place where an ephemeral handler's rendered bytes become a result, so
    /// the eight methods above cannot disagree about what a refusal is.
    async fn eph(&self, resp: Response) -> Result<serde_json::Value, Error> {
        let (status, bytes) = read_response(resp).await;
        if !status.is_success() {
            return Err(error_from(status, &bytes));
        }
        parse(&bytes)
    }

    /// Hand leadership off (a no-op off a cluster) and stop the loops this
    /// handle owns. Safe to call once from any clone; later calls are no-ops.
    pub async fn shutdown(&self) {
        // A raft cluster node that leads hands its leadership to a caught-up
        // peer first, as the binary does on SIGTERM (a no-op off a cluster).
        self.inner
            .st
            .rsm
            .hand_off_leadership(std::time::Duration::from_secs(3))
            .await;
        for t in self.inner.tasks.lock().unwrap().drain(..) {
            t.abort();
        }
        tracing::info!(target: "shutdown", "embedded broker shut down");
    }
}

// ---------------------------------------------------------------- helpers

async fn read_response(resp: Response) -> (StatusCode, Bytes) {
    let status = resp.status();
    let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .unwrap_or_default();
    (status, bytes)
}

fn parse<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T, Error> {
    serde_json::from_slice(bytes).map_err(|e| {
        Error::Decode(format!(
            "{e} (body: {})",
            String::from_utf8_lossy(&bytes[..bytes.len().min(256)])
        ))
    })
}

/// Map a non-2xx handler response to [`Error`], extracting the `{"error": …}`
/// body text when present.
fn error_from(status: StatusCode, bytes: &[u8]) -> Error {
    let msg = serde_json::from_slice::<serde_json::Value>(bytes)
        .ok()
        .and_then(|v| v.get("error").and_then(|e| e.as_str()).map(String::from))
        .unwrap_or_else(|| String::from_utf8_lossy(bytes).into_owned());
    match status {
        StatusCode::BAD_REQUEST => Error::InvalidRequest(msg),
        StatusCode::NOT_FOUND => Error::NotFound(msg),
        _ => Error::broker(
            Some(status.as_u16()),
            if msg.is_empty() {
                format!("status {}", status.as_u16())
            } else {
                msg
            },
        ),
    }
}

/// Build the handler-side params struct from the protocol one, going through
/// serde with the wire field names — the same names `Query` would parse — so
/// the two structs can never drift apart silently.
fn pop_params<T: serde::de::DeserializeOwned>(
    p: &qp::PopParams,
    namespace: Option<&str>,
    task: Option<&str>,
) -> Result<T, Error> {
    let mut m = serde_json::Map::new();
    if let Some(v) = p.batch {
        m.insert("batch".into(), v.into());
    }
    if let Some(v) = p.partitions {
        m.insert("partitions".into(), v.into());
    }
    // The protocol type keeps its `auto_ack` field (the Rust client renders it as
    // `autoAck`), but this map is read only by the handler's own params structs,
    // which take the documented name, so it is sent under that name.
    if let Some(v) = p.auto_ack {
        m.insert("commitOnDelivery".into(), v.into());
    }
    if let Some(v) = p.wait {
        m.insert("wait".into(), v.into());
    }
    if let Some(v) = p.timeout_millis {
        m.insert("timeout".into(), v.into());
    }
    if let Some(v) = p.lease_seconds {
        m.insert("leaseSeconds".into(), v.into());
    }
    if let Some(v) = &p.consumer_group {
        m.insert("consumerGroup".into(), v.clone().into());
    }
    if let Some(v) = p.subscription_mode {
        m.insert("subscriptionMode".into(), v.as_str().into());
    }
    if let Some(v) = &p.subscription_from {
        m.insert("subscriptionFrom".into(), v.clone().into());
    }
    // PLAN_CONFLATION §3.1. Forwarded like every other pop parameter, and it has
    // to be: this facade builds the handler's params by hand, so a field left out
    // here is not a compile error — it is a `conflation: Some(true)` that the
    // broker never sees, answering with full batches and no echo. There is no SDK
    // in this path to raise the degrade-loudly error either (that check lives in
    // the HTTP clients), so the silent backlog drain §4 forbids would have no
    // remaining guard at all. Sent only when Some, so the flag-off call is
    // byte-identical.
    if let Some(v) = p.conflation {
        m.insert("conflation".into(), v.into());
    }
    if let Some(v) = namespace {
        m.insert("namespace".into(), v.into());
    }
    if let Some(v) = task {
        m.insert("task".into(), v.into());
    }
    serde_json::from_value(serde_json::Value::Object(m)).map_err(|e| Error::Decode(e.to_string()))
}

/// Decode a pop handler response. 200 carries the rendered body; 204 is an
/// empty claim (or pop maintenance) with the body stripped, synthesized here as
/// an empty success. A `success: false` body is a real failure.
async fn pop_response(resp: Response, queue: &str) -> Result<qp::PopResponse, Error> {
    let (status, bytes) = read_response(resp).await;
    if status == StatusCode::NO_CONTENT {
        let mut empty: qp::PopResponse =
            serde_json::from_str("{}").map_err(|e| Error::Decode(e.to_string()))?;
        empty.queue = queue.to_string();
        return Ok(empty);
    }
    if !status.is_success() {
        return Err(error_from(status, &bytes));
    }
    let parsed: qp::PopResponse = parse(&bytes)?;
    if !parsed.success {
        return Err(Error::broker(
            None,
            parsed.error.unwrap_or_else(|| "pop failed".into()),
        ));
    }
    Ok(parsed)
}

#[cfg(all(test, feature = "server"))]
mod route_tests;

#[cfg(test)]
mod tests {
    use super::*;

    /// Pin DeleteQueueResult to the two body shapes handle_delete_queue emits:
    /// the SP's success passthrough and the handler's not-found mutation
    /// (handlers/queues.rs). A drift must surface as a parse error, not as
    /// defaulted fields.
    #[test]
    fn delete_queue_result_pins_both_bodies() {
        let ok: DeleteQueueResult =
            serde_json::from_str(r#"{"deleted":true,"queue":"q","existed":true}"#).unwrap();
        assert!(ok.existed && ok.deleted && ok.message.is_none());

        let missing: DeleteQueueResult = serde_json::from_str(
            r#"{"deleted":false,"queue":"q","existed":false,"message":"Queue not found, nothing was deleted"}"#,
        )
        .unwrap();
        assert!(!missing.existed && !missing.deleted);
        assert!(missing.message.is_some());

        // A body that lost the load-bearing keys must NOT parse.
        assert!(serde_json::from_str::<DeleteQueueResult>(r#"{"queue":"q"}"#).is_err());
    }

    /// PLAN_CONFLATION §3.1 — every pop parameter this facade re-encodes by hand
    /// must actually reach the handler. `pop_params` builds a JSON map field by
    /// field, so an omission is not a compile error: it is a `conflation: true`
    /// the broker never sees, answered with full batches and no echo, and with no
    /// SDK in this path to raise the degrade-loudly error. Asserted against the
    /// handler's OWN params structs so a rename on either side fails here.
    #[test]
    fn pop_params_forward_conflation_to_every_route() {
        let p = qp::PopParams {
            consumer_group: Some("workers".into()),
            conflation: Some(true),
            ..Default::default()
        };

        // The handler structs keep their fields private, so assert on the JSON
        // this function actually hands the extractor: same bytes, no accessors
        // to add just for a test.
        let queue_scoped: serde_json::Value = pop_params(&p, None, None).unwrap();
        assert_eq!(queue_scoped["conflation"], serde_json::json!(true));
        let discovery: serde_json::Value =
            pop_params(&p, Some("billing"), Some("invoice")).unwrap();
        assert_eq!(discovery["conflation"], serde_json::json!(true));
        // And it deserializes into the real params structs, so a rename on the
        // handler side is a failure here rather than a silently ignored key.
        let _: crate::handlers::PopParams = pop_params(&p, None, None).unwrap();
        let _: crate::handlers::PopDiscoverParams =
            pop_params(&p, Some("billing"), Some("invoice")).unwrap();

        // Absent stays absent: a call that never asked must be byte-identical.
        let off = qp::PopParams {
            consumer_group: Some("workers".into()),
            ..Default::default()
        };
        let plain: serde_json::Value = pop_params(&off, None, None).unwrap();
        assert!(plain.get("conflation").is_none(), "{plain}");
    }

    /// The protocol's `auto_ack` reaches every pop route as the handler's
    /// commit at delivery, under the documented name `commitOnDelivery`. A
    /// misspelt key is not an error (the params structs ignore unknown keys), so
    /// the assertion is on what the handler reads, not only on the map.
    #[test]
    fn pop_params_forward_commit_on_delivery_to_every_route() {
        let p = qp::PopParams {
            auto_ack: Some(true),
            ..Default::default()
        };
        let map: serde_json::Value = pop_params(&p, None, None).unwrap();
        assert_eq!(map["commitOnDelivery"], serde_json::json!(true), "{map}");
        assert!(map.get("autoAck").is_none(), "{map}");
        let queue_scoped: crate::handlers::PopParams = pop_params(&p, None, None).unwrap();
        assert!(queue_scoped.commits_on_delivery());
        let discovery: crate::handlers::PopDiscoverParams =
            pop_params(&p, Some("billing"), None).unwrap();
        assert!(discovery.commits_on_delivery());

        // `Some(false)` and absent both lease.
        for auto_ack in [Some(false), None] {
            let p = qp::PopParams {
                auto_ack,
                ..Default::default()
            };
            let h: crate::handlers::PopParams = pop_params(&p, None, None).unwrap();
            assert!(!h.commits_on_delivery(), "{auto_ack:?}");
        }
    }
}
