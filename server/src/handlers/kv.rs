//! KV HTTP surface — PLAN_KV_TIMERS.md §8.1 (routes), §8.4 (the three defences),
//! §5.5 (where getPrefix may live), §9.5 (what every overrun answers), §13.1/§13.5
//! (isolation and error hygiene).
//!
//! ONE RULE ABOUT STATUS CODES, AND IT IS THE REASON THIS FILE READS ODD (§8.1):
//! the status describes the outcome of the CALL, never the verdict of the
//! business predicate. An absent key, a lost putIfAbsent race, a delete that hit
//! nothing — all 200, with an explicit field in the body. `applied:false` is the
//! single most frequent outcome of this product, and a 4xx would put it inside
//! the retry policy, the error metrics and the dashboards of seven clients plus
//! the proxy. The declared cost: `curl` does not behave "RESTfully" on a missing
//! key and anyone scripting this must read the body. The in-house precedent is
//! queue delete, which keeps 200 on `deleted:false` for exactly this reason.
//!
//! THE ISOLATION RULE (§13.1). The tenant is not a filter applied to a key the
//! caller handed us: it IS part of the key. It comes from `Extension<Tenant>`,
//! i.e. from the middleware that reads the trusted header, and never from a
//! request body. `no_operation_reads_or_writes_another_tenants_keys` in
//! `rsm/tests/kv.rs` holds every operation to it.
//!
//! WHAT THIS FILE DELIBERATELY DOES NOT DO:
//!   * NO arbiter lane, for reads OR writes (§8.4 point 2, which corrects the
//!     earlier design). Thirty tenants each inside their own 100 writes/s would
//!     burn 3000 `Lane::Push` slots per second on a stack whose measured
//!     commit-bound ceiling on a free tier is ~480 msg/s: nobody violated
//!     anything and the message path starves, because the weigher cannot tell
//!     the two kinds of work apart once they share a lane. Backpressure here is
//!     the pool, not the arbiter. Do not add `admission::acquire` to this file.
//!   * NO caching of KV values, with any TTL (§8.5). Use case number one is the
//!     idempotency marker: a stale read says "not there" and the caller performs
//!     the external effect twice. Single-flight is the only safe amplifier and it
//!     is a seam below, not a cache.
//!   * NO prefix in a query string, ever (§5.5). `getPrefix` exists only inside
//!     the POST batch body. `?prefix=quota:acme:` would pass through the access
//!     logs of the broker, the proxy, the meter sample, the per-request-id
//!     tracing and any ingress in front — a mitigation living in one component
//!     out of four is not a mitigation. The GET route therefore rejects a
//!     non-empty query string outright rather than ignoring it silently.

use std::collections::HashMap;
use std::sync::{Arc, OnceLock};

use axum::body::Bytes;
use axum::extract::{Extension, Path, Query, State};
use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Response};
use serde::Deserialize;
use serde_json::{Map, Value};

use super::{json, AppState};
use crate::quota::Running;
use crate::switches::{decide, Origin, Surface};
use crate::tenant::Tenant;

// ---------------------------------------------------------------------------
// Edge ceilings.
//
// THERE IS NO FEATURE GATE IN THIS FILE any more, and no handler below opens
// with one. `QUEEN_KV_ENABLED` is gone: the routes are registered
// unconditionally in main.rs, so no call can arrive at a cell that "does not
// have KV", and nothing here answers 404 for that reason. See the header of
// `switches.rs` for why a boot gate and a runtime kill switch are different
// instruments and only the second survived.
//
// The rungs that remain — the operator's runtime kill switch, the grant and the
// occupancy — live in `apply_ops`, in ONE call to `switches::decide`, because
// they need the tenant and because two call sites would be two places to get
// the order of the rungs wrong.
// ---------------------------------------------------------------------------

/// Map a ladder refusal onto the reject counter of §14.2
/// (`queen_kv_read_rejected_total{reason}` = rate_limited|quota|pool|disabled).
///
/// CLASSIFIED FROM THE ANSWER, NOT FROM THE STATUS, and that had to change with
/// the boot flag. While the flag existed, `disabled` was fed by its 404 and the
/// only 503 the ladder could produce was pool-shaped, so reading the status was
/// good enough. Now the operator's kill switch is the ONLY thing that answers
/// 503 from here — and a status-based map would file it under `pool`, i.e. tell
/// whoever pulled the switch that their cell is out of connections. `disabled`
/// would meanwhile have no producer left at all, which is how a label quietly
/// becomes a lie in both directions at once.
///
/// NO new series and NO `tenant` label: §14.1 allows the tenant label only on
/// the occupancy GAUGES, one series per tenant written by the rollup, and
/// forbids it on per-operation counters where it would be tenant × op × outcome,
/// i.e. a cardinality the user chooses — the same disease this endpoint is being
/// defended against. Naming the tenant is the job of the top-N log line.
fn note_reject(st: &AppState, answer: crate::switches::Answer) {
    use crate::metrics::KvReject;
    use crate::quota::Verdict;
    use crate::switches::Answer;
    st.metrics.kvt.kv_read_rejected(match answer {
        // An operator pulled the lever. This is the surface being off, which is
        // exactly and only what `disabled` has ever meant.
        Answer::Paused => KvReject::Disabled,
        Answer::Refused(Verdict::RateLimited(_)) => KvReject::RateLimited,
        // A cell condition, not the tenant's doing (§9.4 point 2) — same bucket
        // as the standalone shed below, which is the other way to run out of the
        // cell's own room.
        Answer::Refused(Verdict::NoRoom) => KvReject::Pool,
        _ => KvReject::Quota,
    });
}

/// The call as the gate has charged it when it may proceed: keep it until the
/// call has answered. Else the rendered ladder answer.
#[allow(clippy::result_large_err)]
pub(super) fn gated(
    st: &AppState,
    tenant: &str,
    surface: Surface,
    rows: i64,
    bytes: i64,
) -> Result<Running, Response> {
    let a = match decide(&st.switches, &st.quota, tenant, surface, rows, bytes) {
        Ok(running) => return Ok(running),
        Err(a) => a,
    };
    let Some(h) = a.http(Origin::Route, surface) else {
        return Ok(Running::default());
    };
    note_reject(st, a);
    let status = StatusCode::from_u16(h.status).unwrap_or(StatusCode::FORBIDDEN);
    // `reason` carries the same stable identifier the code does when the taxonomy
    // has nothing finer to say: clients branch on `error`, never on prose (§13.5).
    let body = err(h.code, Some(h.code), None);
    Err(match h.retry_after {
        Some(secs) => json_retry(status, body, secs),
        None => json(status, body),
    })
}

/// What a batch could ADD, as an upper bound (§9.3: the delta is a majorant).
///
/// Every op that can CREATE a key counts one row; `delete` counts none, which is
/// what makes "deletes are always allowed" structural rather than a special case
/// (§9.5). `incr` is included because its first call on an absent key creates
/// one. The byte figure is the serialized value, the same number the edge
/// ceiling measures — deliberately not the canonical JSONB length the stored
/// procedure would compute, since the gate runs BEFORE a connection is taken and
/// over-counting is the safe direction.
pub(super) fn write_footprint(ops: &[Value]) -> (i64, i64) {
    let mut rows = 0i64;
    let mut bytes = 0i64;
    for o in ops {
        if let Some("put" | "putIfAbsent" | "incr") = o.get("op").and_then(|v| v.as_str()) {
            rows += 1;
            bytes += o
                .get("value")
                .map(|v| v.to_string().len() as i64)
                .unwrap_or(0);
        }
    }
    (rows, bytes)
}

// The ceilings below are the HTTP-edge half of §9.2: the planner is the floor
// nothing can get under, while these guard the body BEFORE any work is done. The
// op and key ceilings here may be stricter than the planner's constants. The
// value ceiling is ONE setting, `QUEEN_KV_MAX_VALUE_BYTES`, resolved once by the
// planner (`crate::rsm::planner::kv::max_value_bytes`) and read here, so the two
// halves cannot disagree — they only measure different things: raw body bytes
// here, compact JSON in the planner, normally shorter. That surprise belongs in
// the documentation, not in a bug report from the first user with a value near
// the ceiling.

fn max_value_bytes() -> usize {
    crate::rsm::planner::kv::max_value_bytes()
}

fn max_ops_per_call() -> usize {
    static V: OnceLock<usize> = OnceLock::new();
    *V.get_or_init(|| crate::config::env_positive("QUEEN_KV_MAX_OPS_PER_CALL", 256))
}

/// 1024 and not the planner's 4096: the edge is allowed to be STRICTER
/// than the floor, and this default is `config.rs`'s, which is the number an
/// operator sees documented. Every default in this block is kept identical to
/// `Config`'s on purpose — the two read the same environment variables, so for
/// the HTTP broker they cannot disagree, and the moment they could is the moment
/// they must move onto `AppState` (see the seam note above).
fn max_keys_per_call() -> usize {
    static V: OnceLock<usize> = OnceLock::new();
    *V.get_or_init(|| crate::config::env_positive("QUEEN_KV_MAX_KEYS_PER_CALL", 1024))
}

// ---------------------------------------------------------------------------
// The three defences of §8.4, and which of them live here.
//
// 1. DEDICATED POOL, `QUEEN_KV_POOL_SIZE = clamp(pool_size / 10, 4, 32)`, derived
//    from the pool and not hardcoded. The pool IS the semaphore, and the property
//    no other defence gives: at ~1 ms reads its capacity is ~16 000/s, far above
//    any rate limit, so it is not the limiter in normal conditions — it becomes
//    the limiter exactly when the DB slows down, and at 100 ms per read capacity
//    collapses to 160/s and the rest gets 503 instead of stealing connections
//    from the message path.
// 2. NO lane (see the module header).
// 3. PER-TENANT TOKEN BUCKET evaluated BEFORE the pool acquire, 429 + Retry-After.
// 4. `resolve_query_timeout` mandatory: a slow getPrefix with no server-side
//    cancel leaves the backend spinning and quarantines the connection, and on a
//    pool of 16 three quarantines are 19% of capacity.
//
// (1) and (3) own state that lives on `AppState`, which this phase does not own.
// `kv_pool` below is the ONE line to change when the dedicated pool lands, and
// `rate_check` is the ONE call site for the bucket. Point (4) is implemented
// here, in full, on every call.
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// Response shapes.
// ---------------------------------------------------------------------------

fn body_obj(pairs: Vec<(&str, Value)>) -> String {
    let mut m = Map::new();
    for (k, v) in pairs {
        m.insert(k.to_string(), v);
    }
    Value::Object(m).to_string()
}

/// Error envelope. `error` is a CODE from the closed §9.5 taxonomy and is the
/// only field a client may branch on: string matching on a message is forbidden
/// everywhere in this codebase. `reason` carries the planner's opaque MESSAGE (also a
/// stable identifier, e.g. `kv_bad_ttl`), `detail` the human half.
pub(super) fn err(code: &str, reason: Option<&str>, detail: Option<&str>) -> String {
    let mut pairs = vec![("error", Value::String(code.to_string()))];
    if let Some(r) = reason {
        pairs.push(("reason", Value::String(r.to_string())));
    }
    if let Some(d) = detail {
        pairs.push(("detail", Value::String(d.to_string())));
    }
    body_obj(pairs)
}

pub(super) fn json_retry(status: StatusCode, body: String, secs: u32) -> Response {
    (
        status,
        [
            (header::CONTENT_TYPE, "application/json".to_string()),
            (header::RETRY_AFTER, secs.to_string()),
        ],
        body,
    )
        .into_response()
}

fn bad_request(reason: &str, detail: &str) -> Response {
    json(
        StatusCode::BAD_REQUEST,
        err("kv_bad_request", Some(reason), Some(detail)),
    )
}

fn unavailable(reason: &str) -> Response {
    json_retry(
        StatusCode::SERVICE_UNAVAILABLE,
        err("kv_unavailable", Some(reason), None),
        1,
    )
}

// ---------------------------------------------------------------------------
// Facade failure → HTTP, per §9.5.
//
// The interesting case: a lost `required:true` precondition. §8.3: this is
// the EXPECTED outcome of every legitimate redelivery, so it is HTTP 200 with
// an explicit body, never a 4xx/5xx. It must pollute neither the error
// metrics nor the retry policies. Everything the client needs is read from
// `detail()`, which is JSON, and NEVER from the message: the message is
// deliberately opaque because handlers echo backend text and namespace/key
// names would land in shared logs and error aggregators (§13.5).
// ---------------------------------------------------------------------------

fn precondition_200(detail: Option<&str>) -> Response {
    // The DETAIL is capped at 4 KiB in the planner, so a pathological value can
    // truncate it into invalid JSON. Degrade to the bare verdict rather than
    // turning a legitimate lost race into a 500.
    let parsed: Option<Value> = detail.and_then(|d| serde_json::from_str(d).ok());
    let mut pairs = vec![
        ("ok", Value::Bool(false)),
        ("reason", Value::String("kv_precondition".to_string())),
    ];
    if let Some(v) = parsed {
        pairs.push((
            "failedIndex",
            v.get("index").cloned().unwrap_or(Value::Null),
        ));
        pairs.push(("kvReason", v.get("reason").cloned().unwrap_or(Value::Null)));
        pairs.push(("version", v.get("version").cloned().unwrap_or(Value::Null)));
        pairs.push(("value", v.get("value").cloned().unwrap_or(Value::Null)));
    }
    json(StatusCode::OK, body_obj(pairs))
}

// ---------------------------------------------------------------------------
// The one path to the database.
// ---------------------------------------------------------------------------

/// Apply a validated op array. `p_in_wire` is FALSE here by construction: this
/// is the HTTP surface, the one place `getPrefix` and `incr` are allowed. The
/// transaction wire passes TRUE from its own call site (§5.5, §6.3) — that flag
/// is a parameter of the planner and not a second procedure, so the two surfaces can
/// never drift apart.
async fn apply_ops(
    st: &Arc<AppState>,
    tenant: &str,
    scope: Option<crate::scope::ClientScope>,
    ops: Vec<Value>,
    write: bool,
) -> Result<Vec<Value>, Response> {
    if ops.is_empty() {
        return Ok(Vec::new());
    }
    if ops.len() > max_ops_per_call() {
        return Err(bad_request(
            "kv_too_many_ops",
            &format!(
                "{} ops in one call, the ceiling is {}",
                ops.len(),
                max_ops_per_call()
            ),
        ));
    }
    // §6.1 point 4: an op count alone bounds nothing — 63 getMany of 256 keys
    // read 16 128 rows. The key sum is a budget of its own, at the edge as well
    // as in the planner, and it is counted the SAME way in both: a getPrefix counts
    // as its CLAMPED limit, which is the most it can return. Counting it as one
    // would let a batch of prefix reads through the edge only to be refused by
    // the planner — after spending the connection this guard exists to protect.
    const PREFIX_DEFAULT: usize = 100;
    const PREFIX_CAP: usize = 1000;
    let keys: usize = ops
        .iter()
        .map(|o| match o.get("op").and_then(|v| v.as_str()) {
            Some("getMany") => o
                .get("keys")
                .and_then(|k| k.as_array())
                .map(|a| a.len())
                .unwrap_or(0),
            Some("getPrefix") => o
                .get("limit")
                .and_then(|v| v.as_u64())
                .map(|n| (n as usize).clamp(1, PREFIX_CAP))
                .unwrap_or(PREFIX_DEFAULT),
            _ => 1,
        })
        .sum();
    if keys > max_keys_per_call() {
        return Err(bad_request(
            "kv_too_many_keys",
            &format!(
                "{} keys in one call, the ceiling is {}",
                keys,
                max_keys_per_call()
            ),
        ));
    }
    // Raw-body half of the value ceiling (§9.2). Measured on the serialized
    // value, before a connection is taken.
    for (i, o) in ops.iter().enumerate() {
        if let Some(v) = o.get("value") {
            let n = v.to_string().len();
            if n > max_value_bytes() {
                return Err(json(
                    StatusCode::PAYLOAD_TOO_LARGE,
                    err(
                        "payload_too_large",
                        Some("kv_value_too_large"),
                        Some(&format!(
                            "op at index {i}: value is {n} bytes, the ceiling is {}",
                            max_value_bytes()
                        )),
                    ),
                ));
            }
        }
    }

    // THE LADDER (§9.5, §12.1), in one call, and evaluated BEFORE the pool acquire
    // because the entire point of a rate limit is not to spend a connection on a
    // request that is over it (§8.4 point 3).
    //
    // `rate_limited` on a tenant that was previously at zero is the EARLIEST of
    // the six pre-incident signals (§14.3.1) — not a fault, but the advance
    // warning of the one new failure mode this feature introduces: a customer
    // who has just put KV reads on their own end users' request path.
    let (add_rows, add_bytes) = if write { write_footprint(&ops) } else { (0, 0) };
    let surface = if write {
        Surface::KvWrite
    } else {
        Surface::KvRead
    };
    // Charged until the call has answered: no count takes it out before.
    let _running = gated(st, tenant, surface, add_rows, add_bytes)?;

    // The op kinds are kept for the metrics: on failure the planner tells us nothing
    // per-op, and a batch whose ops all read as `get` would misattribute the
    // whole error series.
    let kinds: Vec<crate::metrics::KvOp> = ops
        .iter()
        .filter_map(|o| kv_op_label(o.get("op").and_then(|v| v.as_str())))
        .collect();
    let bytes_in: u64 = ops
        .iter()
        .filter_map(|o| o.get("value"))
        .map(|v| v.to_string().len() as u64)
        .sum();

    raft_apply(
        st, tenant, scope, ops, add_rows, add_bytes, &kinds, bytes_in,
    )
    .await
}

// ---------------------------------------------------------------------------
// Raft mode (PLAN_RAFT.md WP-2.2).
//
// The same wire contract, answered by the state machine: 024's pass 1 runs at
// the facade's receiver, the writes are planned serially and answered once
// their entry is committed and applied here, the reads come off this node's
// applied state. The error taxonomy maps consistently onto the cases above —
// 400 on shape, 413 on size, 200 on a lost `required` precondition, 503 +
// Retry-After on a cell condition.
// ---------------------------------------------------------------------------

/// A refusal that never reached a verdict, rendered in this file's envelope.
pub(super) fn raft_failure(f: crate::rsm::facade::KvFailure) -> Response {
    use crate::rsm::facade::{KvFailure, RsmError};
    match f {
        KvFailure::Invalid {
            status,
            reason,
            detail,
        } => {
            if status == 413 {
                json(
                    StatusCode::PAYLOAD_TOO_LARGE,
                    err("payload_too_large", Some(&reason), Some(&detail)),
                )
            } else {
                json(
                    StatusCode::BAD_REQUEST,
                    err("kv_bad_request", Some(&reason), Some(&detail)),
                )
            }
        }
        KvFailure::Precondition { detail } => precondition_200(Some(&detail)),
        // A rolling upgrade is under way and the op is newer than the oldest
        // member: nothing ran, and it works once the last member is upgraded.
        KvFailure::NotYet { reason, detail } => json_retry(
            StatusCode::SERVICE_UNAVAILABLE,
            err("kv_unavailable", Some(&reason), Some(&detail)),
            1,
        ),
        // Transient, and not the tenant's doing: the class 40/08/53 row.
        KvFailure::Rsm(RsmError::Timeout) => unavailable("kv_timeout"),
        KvFailure::Rsm(RsmError::Retry { .. }) => unavailable("kv_retry"),
        KvFailure::Rsm(RsmError::NoLeader) => unavailable("kv_no_leader"),
        KvFailure::Rsm(RsmError::Rejected { code, message }) => json(
            StatusCode::BAD_REQUEST,
            err("kv_bad_request", Some(&code), Some(&message)),
        ),
        KvFailure::Rsm(RsmError::Internal(m)) => json(
            StatusCode::INTERNAL_SERVER_ERROR,
            err("kv_error", Some(&m), None),
        ),
        // The un-ported stub, a full disk, an over-long name: the raft
        // layer's own answers, as every other raft route renders them.
        KvFailure::Rsm(e) => crate::handlers::raft::err_response(e),
    }
}

/// [`apply_ops`]'s raft leg: the call through the facade, with its own metrics
/// and quota bookkeeping.
#[allow(clippy::too_many_arguments)]
async fn raft_apply(
    st: &Arc<AppState>,
    tenant: &str,
    scope: Option<crate::scope::ClientScope>,
    ops: Vec<Value>,
    add_rows: i64,
    add_bytes: i64,
    kinds: &[crate::metrics::KvOp],
    bytes_in: u64,
) -> Result<Vec<Value>, Response> {
    use crate::rsm::facade::{Deadline, KvFailure, KvReq, ReqCtx};
    // A scoped caller's namespaces and keys are checked by the facade, on the
    // ops it parsed (`check_kv_scope`).
    let ctx = ReqCtx::new(tenant, Deadline::after(st.stmt_timeout)).with_scope(scope);
    let t0 = std::time::Instant::now();
    let res = st.rsm.kv_raw(ctx, KvReq { ops }).await;
    // One duration per call, shared out over its ops (see `apply_ops`).
    let ms = t0.elapsed().as_secs_f64() * 1000.0 / (kinds.len().max(1) as f64);
    match res {
        Ok(out) => {
            record_results(st, &out.results, ms, bytes_in);
            Ok(out.results)
        }
        Err(f) => {
            let outcome = if matches!(f, KvFailure::Precondition { .. }) {
                // A lost precondition is a VERDICT, not a fault (§8.3).
                crate::metrics::KvResult::Rejected
            } else {
                crate::metrics::KvResult::Error
            };
            record_all(st, kinds, outcome, ms);
            // Nothing was written — refund the charge — EXCEPT when the
            // outcome is unknown: over-counting blocks early where
            // under-counting blocks late (§9.3).
            if !may_have_run(&f) {
                st.quota.refund(tenant, add_rows, add_bytes, 0);
            }
            Err(raft_failure(f))
        }
    }
}

/// Whether a call that failed like this may have been carried out all the same.
fn may_have_run(f: &crate::rsm::facade::KvFailure) -> bool {
    use crate::rsm::facade::{KvFailure, RsmError};
    matches!(
        f,
        KvFailure::Rsm(RsmError::Timeout | RsmError::Retry { .. } | RsmError::InDoubt)
    )
}

/// `putIfAbsent` is NOT a label of its own: it desugars to `put` with `expect:0`
/// at the entry of the planner, so it is one code path and therefore one series.
fn kv_op_label(op: Option<&str>) -> Option<crate::metrics::KvOp> {
    use crate::metrics::KvOp;
    match op? {
        "get" => Some(KvOp::Get),
        "getMany" => Some(KvOp::GetMany),
        "getPrefix" => Some(KvOp::GetPrefix),
        "put" | "putIfAbsent" => Some(KvOp::Put),
        "delete" => Some(KvOp::Delete),
        "incr" => Some(KvOp::Incr),
        "check" => Some(KvOp::Check),
        _ => None,
    }
}

fn record_all(st: &AppState, kinds: &[crate::metrics::KvOp], r: crate::metrics::KvResult, ms: f64) {
    for k in kinds {
        st.metrics.kvt.kv_op(*k, r, ms);
    }
}

/// Attribute each returned element to its own op and outcome. The element's own
/// `op` field is authoritative rather than the input's: the planner is where
/// `putIfAbsent` becomes `put`, and reading the answer instead of the question
/// keeps the two from drifting.
fn record_results(st: &AppState, results: &[Value], ms: f64, bytes_in: u64) {
    use crate::metrics::KvResult;
    let mut out: u64 = 0;
    for r in results {
        let Some(op) = kv_op_label(r.get("op").and_then(|v| v.as_str())) else {
            continue;
        };
        // Writes report `applied`; reads have no predicate to lose, so a read
        // that reached the database is `applied` whether or not it found a row —
        // `found:false` is a datum, not a rejection.
        let outcome = match r.get("applied").and_then(|v| v.as_bool()) {
            Some(true) => KvResult::Applied,
            Some(false) => KvResult::Rejected,
            None => KvResult::Applied,
        };
        st.metrics.kvt.kv_op(op, outcome, ms);
        if let Some(v) = r.get("value") {
            out += crate::rsm::planner::kv::spliced_len(v) as u64;
        }
        if let Some(rows) = r.get("rows").and_then(|v| v.as_array()) {
            for row in rows {
                if let Some(v) = row.get("value") {
                    out += crate::rsm::planner::kv::spliced_len(v) as u64;
                }
            }
        }
    }
    st.metrics.kvt.kv_bytes(bytes_in, out);
}

/// The batch envelope. `{"results":[…]}` and not a bare array: the results are
/// index-aligned to the input (§6.4) and an object leaves room for the
/// call-level fields that quota and metering will want, without a second shape
/// change on seven clients.
/// `POST /api/v1/kv` for the in-process Kafka facade's OWN coordination keys —
/// committed offsets, topic records, the node registry, all under `qk:` —
/// answered by the state machine with NO rate ladder in front of it
/// (src/kafka_inproc.rs). The in-process twin of the proxy's qk-prefix
/// exemption: a consumer group committing at its own pace is the facade doing
/// its job, and the tenant's KV write rate (`QUEEN_KV_WRITE_RATE`, 100/s by
/// default) turned it into 429s a Kafka client read as COORDINATOR_NOT_AVAILABLE.
/// The in-process S3 sink (src/s3_inproc.rs) commits through it too: its lease
/// claims and refreshes, window intents and commit pointers (namespace
/// `queen-s3`) are the sink doing its job, on every node at once.
/// The answer is byte-for-byte the route's: the same body on success, the same
/// rendering of every failure.
pub fn facade_kv(
    rsm: std::sync::Arc<dyn crate::rsm::facade::Rsm>,
    tenant: String,
    ops: Vec<Value>,
    budget: std::time::Duration,
) -> impl std::future::Future<Output = Response> + Send {
    use crate::rsm::facade::{Deadline, KvReq, ReqCtx};
    async move {
        let ctx = ReqCtx::new(tenant, Deadline::after(budget));
        match rsm.kv_raw(ctx, KvReq { ops }).await {
            Ok(out) => batch_response_charged(out.results).await,
            Err(f) => raft_failure(f),
        }
    }
}

/// 2.12: a large KV answer (a list page, a batch of gets) paid from the
/// answers budget until hyper wrote it. The rows are in memory already: the
/// budget bounds how many such answers wait for their clients at once
/// (waits up to 2 s, then `429`). Under 16 KiB nothing is charged.
async fn charged_json(body: String) -> Response {
    if body.len() < crate::rsm::facade::pop_stream::FREE_BYTES {
        return json(StatusCode::OK, body);
    }
    match crate::membudget::answers()
        .acquire(
            body.capacity(),
            crate::rsm::facade::answer_permit::RESERVE_WAIT,
        )
        .await
    {
        Ok(p) => (
            StatusCode::OK,
            [(axum::http::header::CONTENT_TYPE, "application/json")],
            crate::membudget::charged(body, p),
        )
            .into_response(),
        Err(_) => {
            drop(body);
            crate::handlers::raft::err_response(crate::rsm::facade::RsmError::Overloaded {
                retry_after_s: crate::memguard::retry_after_s(),
            })
        }
    }
}

/// [`batch_response`], charged ([`charged_json`]).
async fn batch_response_charged(results: Vec<Value>) -> Response {
    charged_json(crate::rsm::planner::kv::to_json_spliced(&Value::Object(
        Map::from_iter([("results".to_string(), Value::Array(results))]),
    )))
    .await
}

pub(super) fn batch_response(results: Vec<Value>) -> Response {
    json(
        StatusCode::OK,
        crate::rsm::planner::kv::to_json_spliced(&Value::Object(Map::from_iter([(
            "results".to_string(),
            Value::Array(results),
        )]))),
    )
}

/// Single-op routes answer with the ELEMENT, not a one-element array: the path
/// routes are sugar for the three cases people write by hand, and a batch
/// envelope would make the sugar taste of the batch.
fn single_response(results: Vec<Value>) -> Response {
    match results.into_iter().next() {
        Some(v) => json(StatusCode::OK, crate::rsm::planner::kv::to_json_spliced(&v)),
        None => json(
            StatusCode::INTERNAL_SERVER_ERROR,
            err("kv_error", Some("kv_result_missing"), None),
        ),
    }
}

// ---------------------------------------------------------------------------
// POST /api/v1/kv — the complete surface (§8.1).
//
// The only route that accepts `getPrefix` and `incr`. Body is either a bare
// array of ops or `{"operations":[...]}`, the same key the transaction wire
// uses, so one shape is learned once.
// ---------------------------------------------------------------------------

pub async fn handle_kv_batch(
    State(st): State<Arc<AppState>>,
    Extension(tenant): Extension<Tenant>,
    scope: Option<Extension<crate::scope::ClientScope>>,
    body: Bytes,
) -> Response {
    let root: Value = match serde_json::from_slice(&body) {
        Ok(v) => v,
        Err(e) => return bad_request("kv_bad_body", &e.to_string()),
    };
    let ops = match &root {
        Value::Array(a) => a.clone(),
        Value::Object(o) => match o.get("operations") {
            Some(Value::Array(a)) => a.clone(),
            _ => {
                return bad_request(
                    "kv_bad_body",
                    "body must be an array of operations, or {\"operations\":[...]}",
                )
            }
        },
        _ => {
            return bad_request(
                "kv_bad_body",
                "body must be an array of operations, or {\"operations\":[...]}",
            )
        }
    };
    // A batch is a write as soon as one op writes: the bucket must charge the
    // expensive rate, or a single read in front of 255 writes buys the write
    // rate at the read price. A `check` writes nothing and is charged the
    // same: what the write rate protects is the planner, the one serial point
    // of the broker, and a check is judged there like a write's `expect`.
    let write = ops.iter().any(|o| {
        matches!(
            o.get("op").and_then(|v| v.as_str()),
            Some("put" | "putIfAbsent" | "delete" | "incr" | "check")
        )
    });
    match apply_ops(
        &st,
        tenant.as_str(),
        scope.map(|Extension(s)| s),
        ops,
        write,
    )
    .await
    {
        Ok(results) => batch_response_charged(results).await,
        Err(resp) => resp,
    }
}

// ---------------------------------------------------------------------------
// The three path routes.
//
// `*key` is a catch-all so `order/9f1/items` writes naturally. NO literal
// segment may ever be added under `/api/v1/kv/:ns/`, or it would make any key
// named like it unreachable — which is also why `incr` exists only in the POST
// batch (§8.1).
// ---------------------------------------------------------------------------

/// Guard the privacy rule structurally (§5.5, §13.5). No route on this surface
/// reads a query parameter, so ignoring one would be harmless for behaviour and
/// harmful in practice: `?prefix=quota:acme:` sent here would still be recorded
/// by every access log, proxy sample and tracing span on the way in. Rejecting
/// makes the rule enforceable instead of documentary.
///
/// Used by the three path routes, by the console list — the one route whose
/// entire reason to be a POST is this rule: its cursor is a key — and by the
/// namespace selector, which reads no parameter at all and refuses one anyway so
/// that the surface says ONE thing about KV URLs rather than four-out-of-five.
fn reject_query(q: &HashMap<String, String>) -> Option<Response> {
    if q.is_empty() {
        return None;
    }
    Some(bad_request(
        "kv_no_query_string",
        "the KV routes take no query parameters; a prefix or a cursor lives only \
         in a POST body, because a key in a URL is recorded by every access log \
         between the client and the database",
    ))
}

/// Path-route bodies name the key in the PATH. A body that also carries `op`,
/// `ns` or `key` would be silently ignored, which is the class of silent
/// override this product refuses everywhere else (§4.2).
fn reject_path_shadowing(o: &Map<String, Value>) -> Option<Response> {
    for f in ["op", "ns", "namespace", "key"] {
        if o.contains_key(f) {
            return Some(bad_request(
                "kv_field_in_path",
                &format!("`{f}` is taken from the URL on this route and must not be in the body"),
            ));
        }
    }
    None
}

pub async fn handle_kv_get(
    State(st): State<Arc<AppState>>,
    Extension(tenant): Extension<Tenant>,
    scope: Option<Extension<crate::scope::ClientScope>>,
    Path((ns, key)): Path<(String, String)>,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    if let Some(r) = reject_query(&q) {
        return r;
    }
    let op = Value::Object(Map::from_iter([
        ("op".to_string(), Value::String("get".to_string())),
        ("ns".to_string(), Value::String(ns)),
        ("key".to_string(), Value::String(key)),
    ]));
    match apply_ops(
        &st,
        tenant.as_str(),
        scope.map(|Extension(s)| s),
        vec![op],
        false,
    )
    .await
    {
        Ok(results) => get_response(results),
        Err(resp) => resp,
    }
}

pub async fn handle_kv_put(
    State(st): State<Arc<AppState>>,
    Extension(tenant): Extension<Tenant>,
    scope: Option<Extension<crate::scope::ClientScope>>,
    Path((ns, key)): Path<(String, String)>,
    Query(q): Query<HashMap<String, String>>,
    body: Bytes,
) -> Response {
    if let Some(r) = reject_query(&q) {
        return r;
    }
    let root: Value = match serde_json::from_slice(&body) {
        Ok(v) => v,
        Err(e) => return bad_request("kv_bad_body", &e.to_string()),
    };
    let obj = match root.as_object() {
        Some(o) => o.clone(),
        None => return bad_request("kv_bad_body", "body must be a JSON object"),
    };
    if let Some(r) = reject_path_shadowing(&obj) {
        return r;
    }
    let mut op = Map::new();
    op.insert("op".to_string(), Value::String("put".to_string()));
    op.insert("ns".to_string(), Value::String(ns));
    op.insert("key".to_string(), Value::String(key));
    // Only the fields §8.1 names for this route are forwarded. Expiry is NOT
    // defaulted here: exactly one of ttlSeconds and forever is mandatory and the
    // planner is the single place that says so, so all seven clients and the embedded
    // broker inherit the rule without a line of their own (§5.1). A `put` that
    // silently inherited the previous TTL is the fastest way to make a marker
    // immortal, so an absent expiry must reach the planner as absent.
    for f in ["value", "ttlSeconds", "forever", "expect", "required"] {
        if let Some(v) = obj.get(f) {
            op.insert(f.to_string(), v.clone());
        }
    }
    match apply_ops(
        &st,
        tenant.as_str(),
        scope.map(|Extension(s)| s),
        vec![Value::Object(op)],
        true,
    )
    .await
    {
        Ok(results) => single_response(results),
        Err(resp) => resp,
    }
}

pub async fn handle_kv_delete(
    State(st): State<Arc<AppState>>,
    Extension(tenant): Extension<Tenant>,
    scope: Option<Extension<crate::scope::ClientScope>>,
    Path((ns, key)): Path<(String, String)>,
    Query(q): Query<HashMap<String, String>>,
    body: Bytes,
) -> Response {
    if let Some(r) = reject_query(&q) {
        return r;
    }
    // DELETE with no body is the common case and must not be a 400; `{"expect"}`
    // is optional (§8.1).
    let obj = if body.is_empty() {
        Map::new()
    } else {
        match serde_json::from_slice::<Value>(&body) {
            Ok(Value::Object(o)) => o,
            Ok(Value::Null) => Map::new(),
            Ok(_) => return bad_request("kv_bad_body", "body must be a JSON object"),
            Err(e) => return bad_request("kv_bad_body", &e.to_string()),
        }
    };
    if let Some(r) = reject_path_shadowing(&obj) {
        return r;
    }
    let mut op = Map::new();
    op.insert("op".to_string(), Value::String("delete".to_string()));
    op.insert("ns".to_string(), Value::String(ns));
    op.insert("key".to_string(), Value::String(key));
    for f in ["expect", "required"] {
        if let Some(v) = obj.get(f) {
            op.insert(f.to_string(), v.clone());
        }
    }
    match apply_ops(
        &st,
        tenant.as_str(),
        scope.map(|Extension(s)| s),
        vec![Value::Object(op)],
        true,
    )
    .await
    {
        Ok(results) => single_response(results),
        Err(resp) => resp,
    }
}

/// The GET answer: the element, plus `ETag: "<version>"` when the key was found.
///
/// A miss is 200 with `{"found":false}` — the one status-code rule (§8.1) — and
/// carries no ETag, because there is no version to name.
///
/// ETag YES, If-Match NO (§8.1). The response header is free and informative; a
/// conditional write goes through `expect` in the body and nowhere else, so
/// there is exactly one way to express a precondition. And it must be said in
/// the documentation that the ETag saves BANDWIDTH, not the round trip to the
/// database — there is no cache in front of this and there will not be (§8.5).
fn get_response(results: Vec<Value>) -> Response {
    let elem = match results.into_iter().next() {
        Some(v) => v,
        None => {
            return json(
                StatusCode::INTERNAL_SERVER_ERROR,
                err("kv_error", Some("kv_result_missing"), None),
            )
        }
    };
    let etag = elem
        .get("version")
        .and_then(|x| x.as_i64())
        .filter(|_| elem.get("found").and_then(|f| f.as_bool()) == Some(true))
        .map(|ver| format!("\"{ver}\""));
    match etag {
        Some(tag) => (
            StatusCode::OK,
            [
                (header::CONTENT_TYPE, "application/json".to_string()),
                (header::ETAG, tag),
            ],
            crate::rsm::planner::kv::to_json_spliced(&elem),
        )
            .into_response(),
        None => json(
            StatusCode::OK,
            crate::rsm::planner::kv::to_json_spliced(&elem),
        ),
    }
}

// ---------------------------------------------------------------------------
// The console reads — PLAN_DASHBOARD_ACTIONS.md §2.5.
//
// `GET /api/v1/resources/kv/namespaces` and `POST /api/v1/resources/kv/list`.
// Two things about them are decisions rather than accidents:
//
// WHY THEY ARE NOT `POST /api/v1/kv` WITH A `getPrefix` OP. That route is
// `Gated(Kv, Mixed)` at the proxy, which means a Viewer cannot call it at all
// and every call is metered as a KV batch; and `getPrefix` requires a prefix
// (§5.5) and never returns an expired row (§5.7). A console list is the other
// shape of the same read: read-only, viewer-visible, whole-namespace,
// cursor-paged, with the rows the sweeper has not taken yet SHOWN and labelled.
//
// WHY THEY LIVE UNDER `/api/v1/resources`. The proxy classifies that prefix
// method-agnostically as `RouteClass::Read` — no feature gate, no quota, no
// buffered body — so this pair needs no proxy change at all. That is a
// fall-through and it is pinned by a classify test on the proxy side rather
// than left as an accident.
//
// WHY THE LIST IS A POST. Its cursor is a KEY. `?after=wh.deliver:promo:b15f…`
// in a query string is recorded by the access log of every component between the
// browser and the database — the same rule that makes the path routes above
// reject a query string outright, applied to the one parameter that would
// otherwise have to travel in a URL.
//
// NO PER-OP METRIC on either. `KvOp` is the closed set of the seven wire
// operations (§14.2) and neither of these is one of them; recording a console
// page as `getPrefix` would make one series mean two different statements
// against two different routes. The ladder's reject counter still fires through
// `gated`, which is the series the kill switch and the rate limit are read on.
// When this surface earns its own series it earns its own variant, in
// `metrics.rs`, deliberately.
// ---------------------------------------------------------------------------

/// The list body. Every field but `namespace` is optional, and every default is
/// the planner's: this struct resolves nothing the planner already decides,
/// so the console's own choices (`includeExpired`, the page size) travel on the
/// wire where they can be read in a request log, rather than being implied by a
/// default that a second caller would inherit without asking.
///
/// Parsed with `serde_json::from_slice` into a named struct, not read key by key
/// out of a `Value`, because that is the construct `webdoc/scripts/gen-openapi.mjs`
/// derives a request schema from: a handler that inspects a dynamic document
/// publishes an open object and the field names reach the site only as prose.
#[derive(Deserialize)]
struct KvListBody {
    /// Validated in the planner (charset, ≤ 64 bytes) and nowhere else, so the rule has
    /// one home: an unknown namespace is an empty page, a MALFORMED one is a
    /// 400 — without that, a typo mints a phantom namespace that reads empty
    /// forever and the operator concludes their data is gone.
    namespace: String,
    /// FREE TEXT, not a key: absent or empty lists the whole namespace, which is
    /// what an operator who has just opened a namespace needs. `%` and `_` are
    /// ordinary bytes — matching is a plain `starts_with`, never a wildcard pattern.
    #[serde(default)]
    prefix: Option<String>,
    /// The EXCLUSIVE keyset cursor: the last key of the previous page. Absent
    /// asks for the first page. Not an offset — page 135 of 27k costs exactly
    /// what page 1 costs.
    #[serde(default)]
    after: Option<String>,
    /// Clamped to 1..=1000 by the planner, defaulting to 100 there and
    /// not here, so the number has one home. Never rejected: a 400 on a
    /// too-high limit is an error the caller cannot fix without reading the
    /// server's configuration.
    ///
    /// `i64` and not `i32` so that "never rejected" survives the DESERIALIZER.
    /// The bind is an `int4`, so an `Option<i32>` here would make
    /// `{"limit":5000000000}` a 400 `kv_bad_body` from serde, before the
    /// sentence above ever runs — handing the one caller who most obviously
    /// asked for too much exactly the error this field promises never to give.
    /// It is saturated into i32 range in `limit()` and clamped in the planner.
    #[serde(default)]
    limit: Option<i64>,
    /// Omit the values. The key/version/expiry columns alone are what a browser
    /// needs to render a page, and on a namespace of fat values it is the
    /// difference between one row and a thousand fitting under the byte budget.
    #[serde(rename = "keysOnly", default)]
    keys_only: Option<bool>,
    /// Absent means FALSE, the same default the planner applies and the
    /// same answer every other read on this surface gives: §5.7 says an expired
    /// row is gone, and a caller who did not ask for the exception must not be
    /// handed markers that every `get` on the same cell treats as absent.
    ///
    /// The CONSOLE asks for the exception, on every page, explicitly (§2.5 D5):
    /// an expired row still occupies the namespace and still counts in the
    /// selector's exact per-namespace figure, so a browser that hid it would
    /// print a count its own list contradicts and an operator would file that as
    /// a bug. Those rows come back carrying `expired: true` and the page greys
    /// them. That is a decision of the page, sent on the wire — not a default
    /// inherited by every third party that omits the field.
    #[serde(rename = "includeExpired", default)]
    include_expired: Option<bool>,
}

impl KvListBody {
    fn prefix(&self) -> &str {
        self.prefix.as_deref().unwrap_or("")
    }
    /// `""` is not a cursor, it is the absence of one: a caller that zeroes the
    /// field rather than omitting it must get the FIRST page, not the page after
    /// the empty string — which under `COLLATE "C"` is every key there is.
    fn after(&self) -> Option<&str> {
        self.after.as_deref().filter(|s| !s.is_empty())
    }
    /// `None` reaches the planner as absent, which applies its own
    /// default. Resolving it here would be a second place for the number to live.
    ///
    /// SATURATED, not clamped: the only number this function knows is the width
    /// of the column it binds into, and anything that survives the saturation is
    /// still clamped to 1..=1000 by the planner. So `5_000_000_000`
    /// behaves like `5000` — a limit that is too high, answered with the maximum
    /// page — instead of like a malformed body.
    fn limit(&self) -> Option<i32> {
        self.limit
            .map(|n| n.clamp(i64::from(i32::MIN), i64::from(i32::MAX)) as i32)
    }
    fn keys_only(&self) -> bool {
        self.keys_only.unwrap_or(false)
    }
    fn include_expired(&self) -> bool {
        self.include_expired.unwrap_or(false)
    }
}

pub async fn handle_kv_namespaces(
    State(st): State<Arc<AppState>>,
    Extension(tenant): Extension<Tenant>,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    // The same refusal its four siblings open with, and it belongs here for the
    // rule rather than for this route's own parameters: the selector reads none,
    // so ignoring a query string would never change an answer — it would only
    // make the surface answer TWO ways about whether a KV URL may carry one.
    // `reference/http/kv.mdx` states the boundary route-wide ("a query string on
    // any route but the batch" is a 400), and a surface where four routes refuse
    // and the fifth quietly serves teaches a caller that the rule is advisory —
    // which is exactly how `?prefix=quota:acme:` ends up in four access logs on
    // the route where it DOES leak a key. Cheap to hold: nothing in the product
    // appends a query string here, so the guard costs a caller nothing.
    //
    // First, like on the siblings: it reads no state and spends no connection,
    // so a rejected request never touches the ladder or the pool.
    if let Some(r) = reject_query(&q) {
        return r;
    }
    // The ladder next, before a connection is spent (§8.4 point 3). A read
    // passes rows and bytes 0: occupancy never refuses a read (§9.5), and this
    // call adds neither.
    if let Err(resp) = gated(&st, tenant.as_str(), Surface::KvRead, 0, 0) {
        return resp;
    }

    use crate::rsm::facade::{Deadline, ReqCtx};
    let ctx = ReqCtx::new(tenant.as_str(), Deadline::after(st.stmt_timeout));
    match st.rsm.kv_namespaces(ctx).await {
        Ok(txt) => json(StatusCode::OK, format!("{{\"namespaces\":{txt}}}")),
        Err(f) => raft_failure(f),
    }
}

pub async fn handle_kv_list(
    State(st): State<Arc<AppState>>,
    Extension(tenant): Extension<Tenant>,
    Query(q): Query<HashMap<String, String>>,
    body: Bytes,
) -> Response {
    // The same guard the three path routes open with, on the one route that was
    // CREATED to carry the rule (see the section header): a cursor is a key, and
    // `?after=wh.deliver:acme:b15f…` on this path would be written to the access
    // log of the browser's proxy, the ingress, the queen proxy and the broker —
    // the four-component leak §5.5 forbids — while the handler answered 200 and
    // said nothing. Nothing in the product appends a query string to this POST,
    // so the guard costs a caller nothing and makes the rule structural instead
    // of documentary. First, like its siblings: it reads no state and spends no
    // connection, and everything that touches the backend is still behind the
    // ladder below.
    if let Some(r) = reject_query(&q) {
        return r;
    }
    if let Err(resp) = gated(&st, tenant.as_str(), Surface::KvRead, 0, 0) {
        return resp;
    }
    let req: KvListBody = match serde_json::from_slice(&body) {
        Ok(v) => v,
        Err(e) => return bad_request("kv_bad_body", &e.to_string()),
    };

    use crate::rsm::facade::{Deadline, KvListReq, ReqCtx};
    let ctx = ReqCtx::new(tenant.as_str(), Deadline::after(st.stmt_timeout));
    let list = KvListReq {
        namespace: req.namespace.clone(),
        prefix: req.prefix().to_string(),
        after: req.after().map(str::to_string),
        limit: req.limit().map(i64::from),
        keys_only: req.keys_only(),
        include_expired: req.include_expired(),
    };
    match st.rsm.kv_list(ctx, list).await {
        Ok(txt) => charged_json(txt).await,
        Err(f) => raft_failure(f),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 2.12: a large KV answer holds its bytes in the answers budget until
    /// it is written (dropped here), byte for byte the same body.
    #[tokio::test]
    async fn a_large_kv_answer_is_charged_until_written() {
        let body = format!("{{\"rows\":\"{}\"}}", "k".repeat(40 * 1024));
        let before = crate::membudget::answers().stats().held_bytes;
        let resp = charged_json(body.clone()).await;
        assert_eq!(resp.status(), StatusCode::OK);
        assert!(
            crate::membudget::answers().stats().held_bytes >= before + 40 * 1024,
            "charged while the answer lives"
        );
        let got = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        assert_eq!(&got[..], body.as_bytes());
        // A small one is not charged and is the plain answer.
        let small = charged_json("{}".to_string()).await;
        assert_eq!(small.status(), StatusCode::OK);
    }

    /// A write that may be in the store stays charged to its tenant until a
    /// count says what is there. Until 2026-12-23 one whose answer was lost on
    /// its way from the leader (`outcome_unknown`) was given back.
    #[test]
    fn a_write_that_may_have_landed_stays_charged() {
        use crate::rsm::facade::{KvFailure, RsmError};
        let retry = RsmError::Retry { leader_hint: None };
        for e in [RsmError::Timeout, retry, RsmError::InDoubt] {
            assert!(may_have_run(&KvFailure::Rsm(e)));
        }
        for e in [RsmError::NoLeader, RsmError::StorageFull] {
            assert!(!may_have_run(&KvFailure::Rsm(e)));
        }
    }

    // The two rules of this file that are cheap to break and silent when broken.

    #[test]
    fn path_routes_refuse_body_fields_that_the_url_already_names() {
        let mut m = Map::new();
        m.insert("key".to_string(), Value::String("other".to_string()));
        assert!(reject_path_shadowing(&m).is_some());
        let mut ok = Map::new();
        ok.insert("value".to_string(), Value::Bool(true));
        assert!(reject_path_shadowing(&ok).is_none());
    }

    #[test]
    fn path_routes_refuse_any_query_string() {
        let mut q = HashMap::new();
        q.insert("prefix".to_string(), "quota:acme:".to_string());
        assert!(reject_query(&q).is_some());
        assert!(reject_query(&HashMap::new()).is_none());
    }

    /// The console list body: what a minimal request means, which is entirely a
    /// question of the defaults, and one of them is not the obvious one.
    #[test]
    fn the_console_list_body_carries_the_console_defaults() {
        let b: KvListBody = serde_json::from_slice(br#"{"namespace":"orders"}"#).expect("parse");
        assert_eq!(b.namespace, "orders");
        assert_eq!(b.prefix(), "", "an absent prefix lists the whole namespace");
        assert_eq!(b.after(), None, "no cursor is the first page");
        assert_eq!(b.limit(), None, "the limit's one home is the planner");
        assert!(
            !b.keys_only(),
            "values come back unless the caller opts out"
        );
        assert!(
            !b.include_expired(),
            "§5.7 holds for anyone who did not ask otherwise: an expired row is \
             absent from every other read on this surface, and the stored \
             procedure defaults the same parameter to FALSE. The CONSOLE asks \
             for them explicitly on every page (§2.5 D5) — see the test below."
        );
    }

    /// The console's own body, which is the one that carries the exception.
    ///
    /// D5 is a property of the PAGE, not of the route: the dashboard sends
    /// `includeExpired: true` on every request (app/src/composables/useKvView.js,
    /// pinned by app/test/kv-page.test.js) because an expired row still counts in
    /// the namespace figure beside the list. This asserts the wire spelling that
    /// carries it, so a rename on either side fails here rather than by quietly
    /// dropping the greyed rows off a page whose header still counts them.
    #[test]
    fn the_console_asks_for_expired_rows_explicitly() {
        let b: KvListBody =
            serde_json::from_slice(br#"{"namespace":"orders","includeExpired":true}"#)
                .expect("parse");
        assert!(b.include_expired());
    }

    /// "Clamped, never rejected" has to survive the DESERIALIZER, or the promise
    /// is only kept for callers who were never going to break it.
    ///
    /// A page size is bound as an `int4`, so the obvious field type is `i32` —
    /// and with it `{"limit":5000000000}` is a 400 `kv_bad_body` from serde,
    /// which is precisely the error the field's contract says a too-high limit
    /// must never get. The field is `i64` and saturates instead; the stored
    /// procedure clamps whatever arrives to 1..=1000, and remains the only place
    /// those two numbers are written.
    #[test]
    fn an_absurd_limit_is_saturated_and_not_refused() {
        let b: KvListBody =
            serde_json::from_slice(br#"{"namespace":"n","limit":5000000000}"#).expect("parse");
        assert_eq!(b.limit(), Some(i32::MAX));
        let neg: KvListBody =
            serde_json::from_slice(br#"{"namespace":"n","limit":-9000000000}"#).expect("parse");
        assert_eq!(
            neg.limit(),
            Some(i32::MIN),
            "the SP clamps up to 1 from here"
        );
        // Still a body-shape error, and correctly so: a page size is a whole
        // number, and `1e9` is a JSON float. The contract is about a limit that
        // is too HIGH, not about a value that is not a limit at all.
        assert!(serde_json::from_slice::<KvListBody>(br#"{"namespace":"n","limit":1e9}"#).is_err());
    }

    /// Every optional field on the wire, in the camelCase the rest of this
    /// product speaks, and ONE spelling each: `keys_only` is not a hidden alias
    /// for `keysOnly`.
    ///
    /// What the parse does with it is the forward-compatible thing and not the
    /// strict one — an unknown field is ignored, so a newer dashboard served by
    /// a proxy can send a field an older cell has never heard of and still get
    /// its page. The cost is the mirror image: a caller who MISSPELLS a field
    /// gets the default for it and no signal. That trade is deliberate here and
    /// the opposite of the path routes' `reject_path_shadowing`, which refuses
    /// the specific fields the URL already names because there the body and the
    /// path would be saying two different things about the same key.
    #[test]
    fn the_console_list_body_is_camel_case_on_the_wire() {
        let b: KvListBody = serde_json::from_slice(
            br#"{"namespace":"n","prefix":"wh.","after":"wh.a","limit":7,
                 "keysOnly":true,"includeExpired":false}"#,
        )
        .expect("parse");
        assert_eq!(b.prefix(), "wh.");
        assert_eq!(b.after(), Some("wh.a"));
        assert_eq!(b.limit(), Some(7));
        assert!(b.keys_only());
        assert!(!b.include_expired());

        let snake: KvListBody =
            serde_json::from_slice(br#"{"namespace":"n","keys_only":true}"#).expect("parse");
        assert!(!snake.keys_only(), "keys_only is not an alias for keysOnly");
    }

    /// `""` is the absence of a cursor, not a cursor. Under `COLLATE "C"` the
    /// empty string sorts before every key, so treating it as one would answer
    /// the page after "nothing" — which is the first page by luck today and a
    /// silently dropped first row the moment the predicate changes.
    #[test]
    fn an_empty_cursor_is_not_a_cursor() {
        let b: KvListBody =
            serde_json::from_slice(br#"{"namespace":"n","after":""}"#).expect("parse");
        assert_eq!(b.after(), None);
    }

    /// The namespace is the one mandatory field: there is no tenant-wide key
    /// list, for the reason there is no tenant-wide timer list — it is a scan
    /// whose cost nobody bounded.
    #[test]
    fn the_console_list_body_requires_a_namespace() {
        let r = serde_json::from_slice::<KvListBody>(br#"{"prefix":"wh."}"#);
        assert!(r.is_err(), "a body without a namespace must not parse");
    }

    // A truncated DETAIL must degrade to the bare verdict, never to a 500: the
    // lost precondition is the expected outcome of a legitimate redelivery.
    #[test]
    fn a_truncated_precondition_detail_still_answers_200() {
        let r = precondition_200(Some("{\"index\":0,\"value\":{\"a\":"));
        assert_eq!(r.status(), StatusCode::OK);
    }

    /// The four routes of §8.1, built exactly as main.rs must build them.
    ///
    /// This is a TYPE CHECK plus a router check, and it is here rather than in
    /// main.rs for one reason: the routes cannot be exported as a sub-router to
    /// be merged, because `webdoc/scripts/gen-routes.mjs` derives the public
    /// route reference by regexing main.rs's builder chain for `.route("…",
    /// verb(handler))`. Anything merged from elsewhere disappears from the
    /// documentation silently. So main.rs owns the registration and this owns
    /// the proof that these handlers can be registered — a signature that does
    /// not satisfy axum's `Handler` fails HERE, in this file's own suite, and
    /// not in a stranger's build.
    ///
    /// The static path is declared before the parametric one, which is the rule
    /// main.rs repeats four times, and the catch-all `*key` is what lets
    /// `order/9f1/items` be written naturally. Building the router also proves
    /// the two do not conflict.
    #[test]
    fn the_four_routes_accept_these_handlers() {
        use axum::routing::{get, post};
        let _: axum::Router<Arc<AppState>> = axum::Router::new()
            .route("/api/v1/kv", post(handle_kv_batch))
            .route(
                "/api/v1/kv/:ns/*key",
                get(handle_kv_get)
                    .put(handle_kv_put)
                    .delete(handle_kv_delete),
            );
    }

    /// The two console routes of PLAN_DASHBOARD_ACTIONS.md §2.5, built exactly
    /// as main.rs must build them, and here for the same reason the four above
    /// are: `gen-routes.mjs` derives the published route table by regexing
    /// main.rs's builder chain, so nothing may be merged in from a sub-router —
    /// which leaves main.rs owning the registration and this file owning the
    /// proof that these signatures satisfy axum's `Handler`.
    ///
    /// The static `/kv/namespaces` and `/kv/list` sit under `/api/v1/resources`
    /// beside a `:queue` param route; building the router is also what proves
    /// they do not collide with it.
    #[test]
    fn the_two_console_routes_accept_these_handlers() {
        use axum::routing::{get, post};
        let _: axum::Router<Arc<AppState>> = axum::Router::new()
            .route("/api/v1/resources/kv/namespaces", get(handle_kv_namespaces))
            .route("/api/v1/resources/kv/list", post(handle_kv_list))
            .route("/api/v1/resources/queues/:queue", get(handle_kv_namespaces));
    }

    /// WHAT THE CATCH-ALL ACTUALLY HANDS THE HANDLER.
    ///
    /// The whole key namespace of this product rides on this one answer: if
    /// `*key` arrived with a leading slash, every key written through the path
    /// routes would be stored under a different name than the same key written
    /// through the POST batch, and nothing would ever error — the two surfaces
    /// would simply address different rows. It cannot be settled by reading the
    /// handler, so it is settled by a real request through a real router.
    ///
    /// It also pins the two decisions that would otherwise be discovered in
    /// production: a key MAY contain slashes (`order/9f1/items` writes
    /// naturally, which is why the segment is a catch-all at all), and percent
    /// escapes are decoded once by the extractor, so a key with a literal `/`
    /// in it is expressible as `%2F`.
    // axum::serve lives behind the `server` feature (axum/tokio); the lean
    // embedded build (--no-default-features) has no serve stack, so this
    // routing proof only compiles with it. Caught by CI's server-msrv-and-lean
    // on 2026-08-25 — the first lean compile after the test was added.
    #[cfg(feature = "server")]
    #[tokio::test]
    async fn the_catch_all_key_arrives_without_a_leading_slash() {
        use axum::routing::get;

        async fn probe(Path((ns, key)): Path<(String, String)>) -> String {
            format!("{ns}|{key}")
        }
        let app = axum::Router::new()
            .route("/api/v1/kv/:ns/*key", get(probe))
            .route("/api/v1/timers/:queue/*timerKey", get(probe));

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        assert_eq!(
            get_body(addr, "/api/v1/kv/orders/order/9f1/items").await,
            "orders|order/9f1/items"
        );
        assert_eq!(
            get_body(addr, "/api/v1/kv/orders/simple").await,
            "orders|simple"
        );
        // Percent-decoding happens in the extractor, once: a key that really
        // contains a slash is expressible and does not become two segments.
        assert_eq!(
            get_body(addr, "/api/v1/kv/orders/a%2Fb").await,
            "orders|a/b"
        );
        assert_eq!(
            get_body(addr, "/api/v1/timers/q/tenant/42").await,
            "q|tenant/42"
        );

        server.abort();
    }

    /// Minimal HTTP/1.1 client: the crate has no dev-dependencies and pulling
    /// one in for four assertions is not worth a Cargo.toml change in a file
    /// this phase does not own.
    #[cfg(test)]
    async fn get_body(addr: std::net::SocketAddr, path: &str) -> String {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
        s.write_all(
            format!("GET {path} HTTP/1.1\r\nHost: t\r\nConnection: close\r\n\r\n").as_bytes(),
        )
        .await
        .unwrap();
        let mut buf = String::new();
        s.read_to_string(&mut buf).await.unwrap();
        buf.split_once("\r\n\r\n")
            .map(|(_, b)| b.to_string())
            .unwrap_or_default()
    }
}
