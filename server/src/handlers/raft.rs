//! `handlers/raft.rs` — the raft-mode wiring of the storage seam (PLAN_RAFT.md
//! WP-1.7a, expanded by Phase 2).
//!
//! Three things live here:
//!
//! 1. **Receiver dispatch** (`dispatch_*`): the message-path handlers
//!    (`handle_push`, the three `handle_pop*`, `handle_ack*`,
//!    `handle_lease_extend`) branch here at their very top when
//!    `st.storage.is_raft()`. Each does the pool-free receiver pre-work of §9.1
//!    (the request id, the per-request deadline, and the R-108 name-length
//!    guard) and hands a typed command to `st.rsm` (rsm/facade.rs). The receiver
//!    threads validated producer identity into the facade; the facade owns
//!    frame packing, encryption, dedup repacking, and long-poll parking.
//!
//! 2. **`/health`, `/metrics/prometheus`, `/stats/refresh`**: they read
//!    node-local state only. `/health` keeps `status`/`version`/`engine` and
//!    adds the `raft` block (§14.1); `/stats/refresh` is the no-op 200 §9.6
//!    requires (every SDK's Admin API calls it); `/metrics/prometheus` drops the
//!    DB-backed blob and keeps the in-process families.
//!
//! 3. **The composition roots** `build_raft_state` (the `AppState`) and
//!    `build_raft_router` (the router:
//!    hot routes to the typed handlers and the rest of `/api` and `/streams` to
//!    the generic Phase-2 facade adapter). `build_raft_state` is shared
//!    by `main.rs` (the binary), `embedded/boot.rs` and the seam test, so the
//!    one raft `AppState` shape cannot drift between them.

use std::sync::Arc;

use axum::http::{header, Method, StatusCode, Uri};
use axum::response::{IntoResponse, Response};

use super::{json, AppState};
use crate::config::Config;
use crate::rsm::facade::{
    self, AckReq, Deadline, DepthReq, DlqHeadReq, PopDiscoverReq, PopOptions, PopPinnedReq, PopReq,
    PushReq, RenewReq, ReqCtx, RsmError,
};

// ---------------------------------------------------------------------------
// RsmError → HTTP.
// ---------------------------------------------------------------------------

/// Render a typed [`RsmError`] as the HTTP response the SDKs and the proxy read.
/// Every arm carries a stable `code`; the retryable arms carry `Retry-After`.
/// Never a bare 500 and never a panic — the un-ported surface is a clean 503.
pub(crate) fn err_response(e: RsmError) -> Response {
    let (status, retry_after): (StatusCode, Option<u64>) = match &e {
        RsmError::Unsupported => (StatusCode::SERVICE_UNAVAILABLE, Some(1)),
        RsmError::Retry { .. } => (StatusCode::SERVICE_UNAVAILABLE, Some(1)),
        RsmError::NoLeader => (StatusCode::SERVICE_UNAVAILABLE, Some(1)),
        RsmError::NameTooLong { .. } => (StatusCode::PAYLOAD_TOO_LARGE, None),
        RsmError::StorageFull => (StatusCode::INSUFFICIENT_STORAGE, None),
        RsmError::Overloaded { retry_after_s } => {
            (StatusCode::TOO_MANY_REQUESTS, Some(*retry_after_s))
        }
        RsmError::Timeout => (StatusCode::SERVICE_UNAVAILABLE, Some(1)),
        RsmError::InDoubt => (StatusCode::SERVICE_UNAVAILABLE, Some(1)),
        RsmError::Standby => (StatusCode::SERVICE_UNAVAILABLE, Some(1)),
        RsmError::Rejected { .. } => (StatusCode::BAD_REQUEST, None),
        RsmError::Forbidden { .. } => (StatusCode::FORBIDDEN, None),
        RsmError::Internal(_) => (StatusCode::INTERNAL_SERVER_ERROR, None),
    };
    // Build a valid JSON body {"error":"<escaped>","code":"<code>"} (+ the
    // leader hint when we have one). Reuse `json_escape_into` for the message.
    // A `Rejected` carries the planner's own `code`; every other variant uses
    // its stable static one.
    let mut body = String::from("{\"error\":\"");
    crate::util::json_escape_into(&mut body, &e.to_string());
    body.push_str("\",\"code\":\"");
    match &e {
        RsmError::Rejected { code, .. } => crate::util::json_escape_into(&mut body, code),
        _ => body.push_str(e.code()),
    }
    body.push('"');
    if let RsmError::Retry {
        leader_hint: Some(h),
    } = &e
    {
        body.push_str(",\"leader\":\"");
        crate::util::json_escape_into(&mut body, h);
        body.push('"');
    }
    body.push('}');

    match retry_after {
        Some(secs) => (
            status,
            [
                (header::CONTENT_TYPE, "application/json".to_string()),
                (header::RETRY_AFTER, secs.to_string()),
            ],
            body,
        )
            .into_response(),
        None => json(status, body),
    }
}

/// The response for a route that raft phase 1 does not serve. Named so the
/// fallback and any explicit un-ported route read the same.
#[allow(dead_code)]
pub(crate) fn unsupported() -> Response {
    err_response(RsmError::Unsupported)
}

/// The per-command deadline, derived from the client's timeout budget (§9.1
/// step 5). A generous ceiling for the seam; WP-1.7c derives it from the request.
fn deadline_for(timeout_ms: u64) -> Deadline {
    let ms = timeout_ms.clamp(1, 60_000);
    Deadline::after(std::time::Duration::from_millis(ms))
}

// ---------------------------------------------------------------------------
// Receiver dispatch (called by the storage-aware guards in data.rs).
// ---------------------------------------------------------------------------

/// `POST /api/v1/push`. Bounds every item's `(queue, partition)` name (R-108),
/// then hands the raw body to the facade. WP-1.7c adds the fusion pack/hash,
/// encryption and message-id pre-work of §9.1.
pub(crate) async fn dispatch_push(
    st: &AppState,
    tenant: &str,
    producer_sub: Option<String>,
    scope: Option<crate::scope::ClientScope>,
    body: axum::body::Bytes,
) -> Response {
    // The name-length guard (R-108) runs inside the facade's own parse of the
    // body, per item, before anything is submitted: a second parse here only
    // to read the names cost a full scan of every payload (measured
    // 2026-09-23: serde_json `ignore_value`/`skip_to_escape` among the top
    // HTTP-side symbols at 400k msg/s). A scoped caller's names are checked
    // there too, for the same reason.
    let ctx = ReqCtx::new(tenant, deadline_for(st.pop_default_timeout_ms))
        .with_producer_sub(producer_sub)
        .with_scope(scope);
    // PERF-J: the whole push handler, push-only. Compared to goload's per-request
    // latency this isolates the server-side cost from the loader / axum-accept /
    // auth+tenant middleware wrapper (the ~200 ms C1000 gap PERF-J localizes).
    let _t_total = crate::rsm::timing::stamp();
    let resp = match st.rsm.push(ctx, PushReq { raw: body.to_vec() }).await {
        Ok(out) => json(StatusCode::CREATED, out.body),
        Err(e) => err_response(e),
    };
    if let Some(t) = _t_total {
        crate::rsm::timing::metrics()
            .push_h_total
            .record_dur(t.elapsed());
    }
    resp
}

/// A pop's answer: an empty one is a bodiless 204, unless it has something to
/// say about
/// conflation (the group's effective policy conflates, or the request conflicted
/// with it) — an SDK that asked for conflation reads a 204 as a broker that
/// cannot conflate. A conflict is counted and logged.
fn pop_answer(
    st: &AppState,
    tenant: &str,
    out: crate::rsm::facade::PopOut,
    conflict_scope: Option<(Option<&str>, &str, &str, Option<bool>)>,
) -> Response {
    if out.conflation_conflict {
        if let Some((queue, scope, group, requested)) = conflict_scope {
            crate::handlers::data::note_conflation_conflict(
                st,
                tenant,
                queue,
                scope,
                group,
                out.conflation,
                requested,
            );
        }
    }
    if let Some(stream) = out.stream {
        // 2.12: larger than one piece, streamed (chunked, no
        // `Content-Length`): each piece holds its permit until hyper wrote it.
        return (
            StatusCode::OK,
            [(axum::http::header::CONTENT_TYPE, "application/json")],
            axum::body::Body::from_stream(stream),
        )
            .into_response();
    }
    // An empty answer says so in a header too: with something to say about
    // conflation or a filter it is a `200` with a body, and a follower that
    // forwarded the pop without its wait ([`pop_skips_wait`]) cannot tell
    // that from messages without reading the body.
    let empty = out.empty;
    let mut resp = pop_answer_body(out);
    if empty {
        resp.headers_mut()
            .insert(POP_EMPTY_HEADER, axum::http::HeaderValue::from_static("1"));
    }
    resp
}

/// On every empty pop answer (`204`, or `200` with a body about conflation
/// or a filter).
const POP_EMPTY_HEADER: &str = "x-queen-pop-empty";

fn pop_answer_body(out: crate::rsm::facade::PopOut) -> Response {
    if out.empty && !out.conflation && !out.conflation_conflict && !out.filtered {
        StatusCode::NO_CONTENT.into_response()
    } else if let Some(frames) = out.frames {
        // The stored records as they are (`frames=true`): not JSON. The facade
        // wrote the whole answer, its first line (the answer's own keys)
        // included, so it goes out without a copy.
        let body = match out.permit {
            Some(p) => crate::membudget::charged(frames, p),
            None => axum::body::Bytes::from(frames),
        };
        (
            StatusCode::OK,
            [(axum::http::header::CONTENT_TYPE, "application/x-queen-pop")],
            body,
        )
            .into_response()
    } else if let Some(p) = out.permit {
        // One buffer with `Content-Length`, as 2.11 sends it; the bytes keep
        // their permit until hyper wrote them.
        (
            StatusCode::OK,
            [(axum::http::header::CONTENT_TYPE, "application/json")],
            crate::membudget::charged(out.body, p),
        )
            .into_response()
    } else {
        json(StatusCode::OK, out.body)
    }
}

/// Whether a pop that asked to wait (`wait`) is served WITHOUT waiting, on a
/// node whose memory guard is at `level`: yes at the hard level. A waiting
/// pop holds its connection and its state on the node that received it
/// (about 57 KB each, 2026-12-01: 19,500 of them a node, on a cluster near
/// its hard level, killed two brokers of three). Served at once instead: what
/// it finds is answered as always, and nothing is answered 429 with
/// `Retry-After` ([`pop_found_nothing`]): every SDK backs off on a 429, where
/// an empty answer would bring it straight back. A pop that did not ask to
/// wait is unchanged, and pops already waiting end at their own time. A
/// discovery pop never long-polls (`pop_run`), but one that asked to is
/// answered the same way, so every pop shape tells its client the same thing.
pub(crate) fn pop_skips_wait(level: u8, wait: bool) -> bool {
    wait && level >= crate::memguard::LEVEL_HARD
}

/// A pop served without its wait ([`pop_skips_wait`]) that found nothing:
/// answered `429 overloaded` with `Retry-After`, not empty.
fn pop_found_nothing(skipped_wait: bool, out: &crate::rsm::facade::PopOut) -> bool {
    skipped_wait && out.empty && out.stream.is_none()
}

/// The answer of a pop that skipped its wait and found nothing.
fn pop_overloaded() -> Response {
    err_response(RsmError::Overloaded {
        retry_after_s: crate::memguard::retry_after_s(),
    })
}

/// `wait` as this node serves it: `false` when the memory guard says not to
/// wait ([`pop_skips_wait`]), counted.
fn pop_wait_here(st: &AppState, wait: bool) -> (bool, bool) {
    let skip = pop_skips_wait(st.rsm.memory_level(), wait);
    if skip {
        crate::metrics::note_pop_not_parked_memory();
    }
    (wait && !skip, skip)
}

/// `GET /api/v1/pop/queue/:queue` (wildcard). Fields are extracted by the guard
/// in data.rs (where `PopParams`'s private fields are readable) and passed in.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn dispatch_pop(
    st: &AppState,
    tenant: &str,
    queue: String,
    group: Option<String>,
    batch: i32,
    auto_ack: bool,
    wait: bool,
    timeout_ms: u64,
    options: PopOptions,
    frames: bool,
) -> Response {
    if let Err(e) = facade::check_message_key_names(tenant, &queue, group.as_deref(), None) {
        return err_response(e);
    }
    let mut ctx = ReqCtx::new(tenant, Deadline::for_pop(timeout_ms));
    ctx.pop_frames = frames;
    ctx.pop_pieces = true;
    // A conflict needs the names for its log line; only a request that named a
    // policy can conflict, so nothing is copied otherwise.
    let requested = options.conflate_requested;
    let scope = requested.map(|_| (queue.clone(), group.clone().unwrap_or_default()));
    let (wait, skipped_wait) = pop_wait_here(st, wait);
    let req = PopReq {
        queue,
        group,
        batch: batch.max(0) as u32,
        auto_ack,
        wait,
        timeout_ms,
        options,
    };
    // NOTE(WP-1.7c): on an empty claim with `wait`, park on `st.rsm.notifier()`
    // and re-poll (§9.5). The stub never returns Ok, so there is nothing to park
    // on yet.
    // PERF-J: the whole pop handler, pop-only — confirms the empty polling pops
    // are cheap and dominate the mixed `arrival_to_proposed` p50.
    let _t_total = crate::rsm::timing::stamp();
    let resp = match st.rsm.pop_wildcard(ctx, req).await {
        Ok(out) if pop_found_nothing(skipped_wait, &out) => pop_overloaded(),
        Ok(out) => pop_answer(
            st,
            tenant,
            out,
            scope
                .as_ref()
                .map(|(q, g)| (Some(q.as_str()), q.as_str(), g.as_str(), requested)),
        ),
        Err(e) => err_response(e),
    };
    if let Some(t) = _t_total {
        crate::rsm::timing::metrics()
            .pop_h_total
            .record_dur(t.elapsed());
    }
    resp
}

/// `GET /api/v1/pop/queue/:queue/partition/:partition` (pinned).
#[allow(clippy::too_many_arguments)]
pub(crate) async fn dispatch_pop_partition(
    st: &AppState,
    tenant: &str,
    queue: String,
    partition: String,
    group: Option<String>,
    batch: i32,
    auto_ack: bool,
    wait: bool,
    timeout_ms: u64,
    options: PopOptions,
    frames: bool,
) -> Response {
    if let Err(e) =
        facade::check_message_key_names(tenant, &queue, group.as_deref(), Some(&partition))
    {
        return err_response(e);
    }
    let mut ctx = ReqCtx::new(tenant, Deadline::for_pop(timeout_ms));
    ctx.pop_frames = frames;
    ctx.pop_pieces = true;
    let requested = options.conflate_requested;
    let scope = requested.map(|_| (queue.clone(), group.clone().unwrap_or_default()));
    let (wait, skipped_wait) = pop_wait_here(st, wait);
    let req = PopPinnedReq {
        queue,
        partition,
        group,
        batch: batch.max(0) as u32,
        auto_ack,
        wait,
        timeout_ms,
        options,
    };
    match st.rsm.pop_pinned(ctx, req).await {
        Ok(out) if pop_found_nothing(skipped_wait, &out) => pop_overloaded(),
        Ok(out) => pop_answer(
            st,
            tenant,
            out,
            scope
                .as_ref()
                .map(|(q, g)| (Some(q.as_str()), q.as_str(), g.as_str(), requested)),
        ),
        Err(e) => err_response(e),
    }
}

/// `GET /api/v1/pop` (namespace/task discovery).
#[allow(clippy::too_many_arguments)]
pub(crate) async fn dispatch_pop_discover(
    st: &AppState,
    tenant: &str,
    namespace: String,
    task: String,
    group: Option<String>,
    batch: i32,
    auto_ack: bool,
    wait: bool,
    timeout_ms: u64,
    options: PopOptions,
    frames: bool,
) -> Response {
    // The discovery selectors (namespace/task) are not store keys, but the
    // consumer group is; bound it (queue empty — discovery has none in the path).
    if let Err(e) = facade::check_message_key_names(tenant, "", group.as_deref(), None) {
        return err_response(e);
    }
    let mut ctx = ReqCtx::new(tenant, Deadline::for_pop(timeout_ms));
    ctx.pop_frames = frames;
    ctx.pop_pieces = true;
    // Discovery spans queues: the conflict is attributed to the namespace/task
    // pair, with no per-queue counter.
    let requested = options.conflate_requested;
    let scope = requested.map(|_| {
        let star = |s: &str| {
            if s.is_empty() {
                "*".to_string()
            } else {
                s.to_string()
            }
        };
        (
            format!("{}/{}", star(&namespace), star(&task)),
            group.clone().unwrap_or_default(),
        )
    });
    let (wait, skipped_wait) = pop_wait_here(st, wait);
    let req = PopDiscoverReq {
        namespace,
        task,
        group,
        batch: batch.max(0) as u32,
        auto_ack,
        wait,
        timeout_ms,
        options,
    };
    match st.rsm.pop_discover(ctx, req).await {
        Ok(out) if pop_found_nothing(skipped_wait, &out) => pop_overloaded(),
        Ok(out) => pop_answer(
            st,
            tenant,
            out,
            scope
                .as_ref()
                .map(|(s, g)| (None, s.as_str(), g.as_str(), requested)),
        ),
        Err(e) => err_response(e),
    }
}

/// `POST /api/v1/ack` and `POST /api/v1/ack/batch`. The consumer group is the
/// user-supplied name in the composite cursor key, so bound it (R-108); the
/// partition id is a bounded derived value.
pub(crate) async fn dispatch_ack(
    st: &AppState,
    tenant: &str,
    scope: Option<crate::scope::ClientScope>,
    body: axum::body::Bytes,
) -> Response {
    // The group is the body's `consumerGroup` key: the facade reads and
    // bounds it in the one parse it does anyway (an empty `group` asks for it).
    // A scoped caller's partitions are checked where the facade resolves them.
    let ctx =
        ReqCtx::new(tenant, deadline_for(st.stmt_timeout.as_millis() as u64)).with_scope(scope);
    let req = AckReq {
        queue: None,
        group: String::new(),
        raw: body.to_vec(),
    };
    match st.rsm.ack(ctx, req).await {
        Ok(out) => json(StatusCode::OK, out.body),
        Err(e) => err_response(e),
    }
}

/// Marks a request the in-process Kafka facade sent through the router. Its
/// transaction rider is the facade's own row for a transactional id, which
/// skips the tenant KV rate ladder as the facade's KV calls do
/// (`kafka_inproc::direct_kv`). A request extension, so no client can set it.
#[derive(Clone, Copy, Debug)]
pub(crate) struct KafkaFacadeCall;

/// `POST /api/v1/transaction` (Phase B): the whole bundle to the facade, which
/// renders the SQL wire transaction's body (HTTP 200 on commit AND on rollback).
pub(crate) async fn dispatch_transaction(
    st: &AppState,
    tenant: &str,
    producer_sub: Option<String>,
    scope: Option<crate::scope::ClientScope>,
    body: axum::body::Bytes,
    facade: bool,
) -> Response {
    // The KV rider takes the tenant's KV write rate and quota charge, as POST
    // /api/v1/kv does (`kv::gated`): without it a transaction was a way
    // around both, e.g. a `once()` gate per message at thousands a second.
    // The Kafka facade's commit fence does not: it is one row per producer,
    // and charging it capped Kafka transactions at the KV write rate.
    let kv_charge = match transaction_kv_ops(&body) {
        Some(ops) if !facade && kv_ops_write(&ops) => {
            let (rows, bytes) = super::kv::write_footprint(&ops);
            match super::kv::gated(
                st,
                tenant,
                crate::switches::Surface::KvTxnWrite,
                rows,
                bytes,
            ) {
                // Charged until the call has answered: no count takes it out
                // before.
                Ok(running) => Some((running, rows, bytes)),
                Err(resp) => return resp,
            }
        }
        _ => None,
    };
    let ctx = ReqCtx::new(tenant, deadline_for(st.stmt_timeout.as_millis() as u64))
        .with_producer_sub(producer_sub)
        .with_scope(scope);
    let req = crate::rsm::facade::TxnReq { raw: body.to_vec() };
    match st.rsm.transaction(ctx, req).await {
        Ok(out) => {
            // A refused body or a rolled-back bundle wrote nothing: the
            // charge goes back, as on the KV route.
            if let Some((_, rows, bytes)) = &kv_charge {
                if out.status != 200 || txn_rolled_back(&out.body) {
                    st.quota.refund(tenant, *rows, *bytes, 0);
                }
            }
            json(
                StatusCode::from_u16(out.status).unwrap_or(StatusCode::OK),
                out.body,
            )
        }
        Err(e) => {
            // Nothing was written, unless the outcome is unknown (the KV
            // route's rule: over-counting blocks early, under-counting late).
            let unknown = matches!(
                e,
                RsmError::Timeout | RsmError::Retry { .. } | RsmError::InDoubt
            );
            if let (Some((_, rows, bytes)), false) = (&kv_charge, unknown) {
                st.quota.refund(tenant, *rows, *bytes, 0);
            }
            err_response(e)
        }
    }
}

/// The `kv` rider of a transaction body (JSON, or the JSON head of a binary
/// body), `None` when it has none. The body is parsed again only when its
/// head names a `kv` key at all: a transaction of pushes pays one byte scan.
fn transaction_kv_ops(body: &[u8]) -> Option<Vec<serde_json::Value>> {
    let head = facade::txn_body::TxnBody::open(body).ok()?.head;
    if !head.windows(4).any(|w| w == b"\"kv\"") {
        return None;
    }
    #[derive(serde::Deserialize)]
    struct Rider {
        #[serde(default)]
        kv: Option<Vec<serde_json::Value>>,
    }
    serde_json::from_slice::<Rider>(head).ok()?.kv
}

/// Whether a KV op list writes (the KV batch route's rule: a `check` is
/// judged by the planner like a write's `expect`, so it is charged as one).
fn kv_ops_write(ops: &[serde_json::Value]) -> bool {
    ops.iter().any(|o| {
        matches!(
            o.get("op").and_then(|v| v.as_str()),
            Some("put" | "putIfAbsent" | "delete" | "incr" | "check")
        )
    })
}

/// Whether a transaction answer is a rollback verdict (`success:false`). A
/// rollback's body is small; a committed one is not parsed past that size.
fn txn_rolled_back(body: &str) -> bool {
    body.len() <= 64 * 1024
        && serde_json::from_str::<serde_json::Value>(body)
            .ok()
            .and_then(|v| v.get("success").and_then(|s| s.as_bool()))
            == Some(false)
}

/// `POST /api/v1/lease/:leaseId/extend`.
pub(crate) async fn dispatch_lease_extend(
    st: &AppState,
    tenant: &str,
    lease_id: String,
    seconds: i64,
) -> Response {
    let ctx = ReqCtx::new(tenant, deadline_for(st.stmt_timeout.as_millis() as u64));
    match st.rsm.renew(ctx, RenewReq { lease_id, seconds }).await {
        Ok(out) => json(StatusCode::OK, out.body),
        Err(e) => err_response(e),
    }
}

/// A DLQ-head read on the ack path (kept here so the ack surface's facade calls
/// live together; not yet routed from a handler in WP-1.7a).
#[allow(dead_code)]
pub(crate) async fn dispatch_dlq_head(
    st: &AppState,
    tenant: &str,
    queue: String,
    group: String,
) -> Response {
    if let Err(e) = facade::check_message_key_names(tenant, &queue, Some(&group), None) {
        return err_response(e);
    }
    let ctx = ReqCtx::new(tenant, deadline_for(st.stmt_timeout.as_millis() as u64));
    match st.rsm.dlq_head(ctx, DlqHeadReq { queue, group }).await {
        Ok(out) => match out.body {
            Some(b) => json(StatusCode::OK, b),
            None => json(StatusCode::OK, "{\"message\":null}".to_string()),
        },
        Err(e) => err_response(e),
    }
}

/// Queue depth in raft mode (kept beside the other facade calls; the depth route
/// is a §9.6 local stale read wired in a later WP).
#[allow(dead_code)]
pub(crate) async fn dispatch_depth(
    st: &AppState,
    tenant: &str,
    queue: String,
    group: Option<String>,
) -> Response {
    let ctx = ReqCtx::new(tenant, deadline_for(st.stmt_timeout.as_millis() as u64));
    match st.rsm.depth(ctx, DepthReq { queue, group }).await {
        Ok(out) => json(StatusCode::OK, format!("{{\"pending\":{}}}", out.pending)),
        Err(e) => err_response(e),
    }
}

// ---------------------------------------------------------------------------
// Raft-mode observability handlers (no pool).
// ---------------------------------------------------------------------------

/// `GET /health` in raft mode (§14.1): keeps `status`/`version`/`engine`, adds
/// the `raft` block, and answers `200 healthy` while a leader is known, the
/// apply lag is under the ready threshold and that leader heard from a
/// majority of the voters recently, else `503 settling`. Reads node-local
/// state only.
pub(crate) async fn handle_health(
    axum::extract::State(st): axum::extract::State<Arc<AppState>>,
) -> Response {
    let h = st.rsm.health();
    let (status, label) = if h.ready(st.raft_ready_lag_ms, st.raft_ready_quorum_ms) {
        (StatusCode::OK, "healthy")
    } else {
        (StatusCode::SERVICE_UNAVAILABLE, "settling")
    };
    let body = format!(
        "{{\"status\":\"{}\",\"engine\":\"raft\",\"version\":\"{}\",\"raft\":{}}}",
        label,
        crate::VERSION,
        h.to_json()
    );
    json(status, body)
}

/// `POST /api/v1/stats/refresh` in raft mode: the §9.6 no-op that answers 200.
/// Counters are maintained at apply (D16), so there is nothing to refresh; every
/// SDK's Admin API calls this, so it must not 404 or 503.
pub(crate) async fn handle_stats_refresh(
    axum::extract::State(_st): axum::extract::State<Arc<AppState>>,
) -> Response {
    json(
        StatusCode::OK,
        "{\"success\":true,\"refreshed\":false,\"engine\":\"raft\"}".to_string(),
    )
}

/// `GET /metrics/prometheus`: the in-process families plus the state machine's.
pub(crate) async fn handle_prometheus(
    axum::extract::State(st): axum::extract::State<Arc<AppState>>,
) -> Response {
    // The due timers, counted for this scrape by the groups this node leads
    // (`queen_timers_due` and its two companions). Until 2026-12-23 nothing
    // counted them, and the three always read 0.
    let due = st.rsm.timers_due();
    st.metrics
        .kvt
        .set_timers_due(due.count, due.capped, due.oldest_late_ms);
    let mut body = st.metrics.prometheus();
    // PERF-1 (O18): the node-local rsm timing histograms and counters. Empty
    // (all-zero) until the pipeline has done work, and skipped entirely when
    // QUEEN_RAFT_METRICS is off.
    crate::rsm::timing::render_prometheus(&mut body);
    body.push_str(&st.rsm.prometheus());
    // The in-process S3 sink's `queen_s3_*` families (s3_inproc.rs), when it
    // runs: per node, like every family above.
    #[cfg(feature = "s3")]
    if let Some(sink) = crate::s3_inproc::prometheus_text() {
        body.push_str(&sink);
    }
    // The in-process Postgres connectors' `queen_pg_*` families (pg_inproc.rs),
    // where they run: per node, like every family above.
    #[cfg(feature = "pg")]
    if let Some(pg) = crate::pg_inproc::prometheus_text() {
        body.push_str(&pg);
    }
    let conflated = crate::rsm::dashboard::collector::last_conflated();
    if !conflated.is_empty() {
        body.push_str(
            "# HELP queen_queue_conflated_per_minute Messages conflated away per queue in the last metrics bucket (METRICS_FLUSH_MS)\n# TYPE queen_queue_conflated_per_minute gauge\n",
        );
        for (tenant, queue, n) in conflated {
            let queue = crate::metrics::escape_label(&queue);
            if tenant == crate::config::DEFAULT_TENANT {
                body.push_str(&format!(
                    "queen_queue_conflated_per_minute{{queue=\"{queue}\"}} {n}\n"
                ));
            } else {
                let tenant = crate::metrics::escape_label(&tenant);
                body.push_str(&format!(
                    "queen_queue_conflated_per_minute{{tenant=\"{tenant}\",queue=\"{queue}\"}} {n}\n"
                ));
            }
        }
    }
    // The two families channel-go's queue alerts read, under the names and
    // labels the Postgres engine exported: pop lag per queue as this process
    // measured it at delivery over the last metrics bucket, and the dead-letter
    // depth per queue from the leader.
    let lag = crate::rsm::dashboard::collector::last_queue_lag();
    if !lag.is_empty() {
        body.push_str(
            "# HELP queen_queue_pop_lag_milliseconds Per-queue pop lag (delivery time minus creation time) over the last metrics bucket (METRICS_FLUSH_MS), on this process\n# TYPE queen_queue_pop_lag_milliseconds gauge\n",
        );
        for (tenant, queue, avg, max) in lag {
            let labels = queue_labels(&tenant, &queue);
            body.push_str(&format!(
                "queen_queue_pop_lag_milliseconds{{{labels},stat=\"avg\"}} {avg}\nqueen_queue_pop_lag_milliseconds{{{labels},stat=\"max\"}} {max}\n"
            ));
        }
    }
    let dlq = st.rsm.dlq_depth_by_queue();
    if !dlq.is_empty() {
        body.push_str(
            "# HELP queen_dlq_depth_by_queue Dead letters per queue (exported by the raft leader only)\n# TYPE queen_dlq_depth_by_queue gauge\n",
        );
        for (tenant, queue, n) in dlq {
            let labels = queue_labels(&tenant, &queue);
            body.push_str(&format!("queen_dlq_depth_by_queue{{{labels}}} {n}\n"));
        }
    }
    // Each consumer group's lag on each queue (queen-mq/queen#146): what
    // `GET /api/v1/consumer-groups` answers, as the leader read it at its last
    // metrics bucket, so Prometheus can alert on a group that falls behind.
    if let Some(g) = crate::rsm::dashboard::collector::last_group_lag() {
        render_group_lag(&mut body, &g);
    }
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "text/plain; version=0.0.4")],
        body,
    )
        .into_response()
}

/// The consumer group families of [`handle_prometheus`]: two about the read
/// itself, then one per queue and four per group and queue (none when the
/// read was cut short).
fn render_group_lag(body: &mut String, g: &crate::rsm::dashboard::collector::GroupLagSample) {
    body.push_str(
        "# HELP queen_consumer_group_lag_complete 1 when the last metrics bucket (METRICS_FLUSH_MS) read every consumer group's cursors; 0 when QUEEN_METRICS_GROUP_LAG_MAX_CURSORS stopped the read and the per-queue and per-group families are left out (exported by the raft leader only)\n# TYPE queen_consumer_group_lag_complete gauge\n",
    );
    body.push_str(&format!(
        "queen_consumer_group_lag_complete {}\n",
        u8::from(g.complete)
    ));
    body.push_str(
        "# HELP queen_consumer_group_lag_cursors Cursors (one per consumer group and partition) read for the per-group families at the last metrics bucket (exported by the raft leader only)\n# TYPE queen_consumer_group_lag_cursors gauge\n",
    );
    body.push_str(&format!("queen_consumer_group_lag_cursors {}\n", g.cursors));
    if !g.complete && !g.counted.is_empty() {
        // Phase 5: past the walk's budget, each group's pending count from
        // its counter, so an alert on a group falling behind works at any
        // partition count. The families the counters do not give stay out.
        body.push_str(
            "# HELP queen_consumer_group_lag_from_counters 1 when queen_consumer_group_lag_messages comes from each group's pending counter because the cursor walk stopped at its budget (no seconds or partition families then)\n# TYPE queen_consumer_group_lag_from_counters gauge\nqueen_consumer_group_lag_from_counters 1\n",
        );
        body.push_str(
            "# HELP queen_consumer_group_lag_messages Messages a consumer group has not consumed on a queue, summed over the queue's partitions, at the last metrics bucket (exported by the raft leader only)\n# TYPE queen_consumer_group_lag_messages gauge\n",
        );
        for l in &g.counted {
            body.push_str(&format!(
                "queen_consumer_group_lag_messages{{{},group=\"{}\"}} {}\n",
                queue_labels(&l.tenant, &l.queue),
                crate::metrics::escape_label(&l.group),
                l.pending
            ));
        }
        return;
    }
    if !g.queues.is_empty() {
        body.push_str(
            "# HELP queen_queue_partitions Partitions of a queue, as the queue list counts them, at the last metrics bucket (exported by the raft leader only)\n# TYPE queen_queue_partitions gauge\n",
        );
        for q in &g.queues {
            let labels = queue_labels(&q.tenant, &q.queue);
            body.push_str(&format!(
                "queen_queue_partitions{{{labels}}} {}\n",
                q.partitions
            ));
        }
    }
    if g.groups.is_empty() {
        return;
    }
    let labels: Vec<String> = g
        .groups
        .iter()
        .map(|l| {
            format!(
                "{},group=\"{}\"",
                queue_labels(&l.tenant, &l.queue),
                crate::metrics::escape_label(&l.group)
            )
        })
        .collect();
    body.push_str(
        "# HELP queen_consumer_group_lag_messages Messages a consumer group has not consumed on a queue, summed over the queue's partitions, at the last metrics bucket (exported by the raft leader only)\n# TYPE queen_consumer_group_lag_messages gauge\n",
    );
    for (l, at) in g.groups.iter().zip(&labels) {
        body.push_str(&format!(
            "queen_consumer_group_lag_messages{{{at}}} {}\n",
            l.pending
        ));
    }
    body.push_str(
        "# HELP queen_consumer_group_lag_seconds Age of the oldest message a consumer group has not consumed on a queue, 0 when it is caught up, at the last metrics bucket (exported by the raft leader only)\n# TYPE queen_consumer_group_lag_seconds gauge\n",
    );
    for (l, at) in g.groups.iter().zip(&labels) {
        body.push_str(&format!(
            "queen_consumer_group_lag_seconds{{{at}}} {}\n",
            l.lag_seconds
        ));
    }
    body.push_str(
        "# HELP queen_consumer_group_partitions Partitions of a queue where a consumer group has a cursor (its members in GET /api/v1/consumer-groups), at the last metrics bucket (exported by the raft leader only)\n# TYPE queen_consumer_group_partitions gauge\n",
    );
    for (l, at) in g.groups.iter().zip(&labels) {
        body.push_str(&format!(
            "queen_consumer_group_partitions{{{at}}} {}\n",
            l.partitions
        ));
    }
    body.push_str(
        "# HELP queen_consumer_group_partitions_behind Partitions of a queue where a consumer group has messages left to consume, at the last metrics bucket (exported by the raft leader only)\n# TYPE queen_consumer_group_partitions_behind gauge\n",
    );
    for (l, at) in g.groups.iter().zip(&labels) {
        body.push_str(&format!(
            "queen_consumer_group_partitions_behind{{{at}}} {}\n",
            l.partitions_behind
        ));
    }
}

/// `queue="…"`, with `tenant="…"` in front for any tenant but the default one
/// (the shape `queen_queue_conflated_per_minute` has).
fn queue_labels(tenant: &str, queue: &str) -> String {
    let queue = crate::metrics::escape_label(queue);
    if tenant == crate::config::DEFAULT_TENANT {
        format!("queue=\"{queue}\"")
    } else {
        format!(
            "tenant=\"{}\",queue=\"{queue}\"",
            crate::metrics::escape_label(tenant)
        )
    }
}

/// `GET /metrics`. Process metrics are local; state-machine role/readiness
/// lives in `raft` (§14.6).
pub(crate) async fn handle_metrics(
    axum::extract::State(st): axum::extract::State<Arc<AppState>>,
) -> Response {
    let snap = st.metrics.snapshot();
    let health = st.rsm.health();
    let out = serde_json::json!({
        "uptime": st.metrics.uptime_seconds(),
        "requests": {
            "total": snap.push_requests + snap.pop_requests + snap.ack_requests,
            "rate": 0,
        },
        "messages": {
            "total": snap.push_messages + snap.pop_messages + snap.ack_messages,
            "rate": 0,
        },
        "memory": {
            "rss": st.metrics.resident_bytes(),
            "heapTotal": 0, "heapUsed": 0, "external": 0, "arrayBuffers": 0,
        },
        "cpu": { "user": 0, "system": 0 },
        "engine": "raft",
        "raft": {
            "role": health.role,
            "leader": health.leader_known,
            "term": health.term,
            "applied": health.applied,
            "commit": health.commit,
            "lag": health.lag_ms,
            "quorumAckMs": health.quorum_ack_ms,
            "storageReady": health.storage_ready,
        }
    });
    json(StatusCode::OK, out.to_string())
}

// ---------------------------------------------------------------------------
// Raft membership, for an operator (`/api/v1/system/raft/membership`).
// ---------------------------------------------------------------------------
//
// The routes sit under `/api/v1/system/`, the operator family: `auth` gives
// them the Admin level, the proxy never lets a tenant through to them, and a
// request that names a tenant (`x-queen-tenant`) is refused here — the
// membership is the cell's, not a tenant's. Every node answers them: a
// follower forwards a change to the leader over the Raft RPC port
// (`replicator/raft/admin.rs`), and with no leader known answers the usual
// `503 retry` with the leader hint when there is one.
//
// | route | body | answer |
// |---|---|---|
// | `GET /api/v1/system/raft/membership` | — | `{"engine","membership":{...}}` |
// | `POST .../learners` | `{"id","raft","http"}` | `{"ok":true,"membership"}` |
// | `POST .../promote` | `{"ids":[..],"force"?}` | same |
// | `PUT .../voters` | `{"voters":[..],"force"?}` | same |
// | `DELETE .../members/:id` | — | same |
//
// `?timeoutMs=` bounds the wait for a change (default 30 s): past it the
// answer is `504 timeout`, and the change goes on to its end on the leader
// (raft/admin.rs, change_on_leader). A refused change is `409` (or
// `400` for a malformed one) with a stable `code`: `in_flight`, `no_quorum`,
// `last_voter`, `learner_behind`, `already_voter`, `address_mismatch`,
// `membership_changed`, `leader_changed`, `not_a_learner`, `not_a_member`,
// `bad_request`; `503 leader_unreachable` when the leader did not answer.

/// A membership change's deadline: `?timeoutMs=` (1 ms to 120 s, default 30 s).
#[cfg(feature = "server")]
fn membership_deadline(q: &std::collections::HashMap<String, String>) -> Deadline {
    let ms = q
        .get("timeoutMs")
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(30_000)
        .clamp(1, 120_000);
    Deadline::after(std::time::Duration::from_millis(ms))
}

/// The membership is the cell's: a request scoped to a tenant is refused.
#[cfg(feature = "server")]
fn membership_operator_only(tenant: &crate::tenant::Tenant) -> Option<Response> {
    (tenant.as_str() != crate::config::DEFAULT_TENANT).then(|| {
        json(
            StatusCode::FORBIDDEN,
            serde_json::json!({
                "ok": false,
                "code": "forbidden",
                "error": "the raft membership is cell-wide: only an operator request (no \
                          x-queen-tenant) may read or change it"
            })
            .to_string(),
        )
    })
}

#[cfg(feature = "server")]
fn api_out(out: crate::rsm::facade::ApiOut) -> Response {
    let status = StatusCode::from_u16(out.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    api_body(status, out)
}

/// "Not every sub-cluster is in this answer" (`true`; absent when all are). To
/// every caller, on an answer of any shape.
pub(crate) const INCOMPLETE_HEADER: &str = "x-queen-incomplete";

/// The numbers of the sub-clusters that are not in the answer (`1,7`), to a
/// caller that may see them. The proxy takes it off a tenant's answers too.
pub(crate) const MISSING_HEADER: &str = "x-queen-sub-clusters-missing";

/// An `ApiOut` as the HTTP answer: a large body keeps its permit in the
/// answers budget until hyper wrote it (2.12). One that lacks sub-clusters says
/// so in its headers, and with a refusal, when to ask again.
fn api_body(status: StatusCode, mut out: crate::rsm::facade::ApiOut) -> Response {
    let missing = out.missing.take();
    let mut resp = whole_api_body(status, out);
    if let Some(missing) = missing {
        let h = resp.headers_mut();
        h.insert(INCOMPLETE_HEADER, "true".parse().expect("a header value"));
        let numbers: Vec<String> = missing.iter().map(ToString::to_string).collect();
        if let (false, Ok(v)) = (numbers.is_empty(), numbers.join(",").parse()) {
            h.insert(MISSING_HEADER, v);
        }
        if status == StatusCode::SERVICE_UNAVAILABLE {
            h.insert(header::RETRY_AFTER, axum::http::HeaderValue::from(1));
        }
    }
    resp
}

fn whole_api_body(status: StatusCode, out: crate::rsm::facade::ApiOut) -> Response {
    match out.permit {
        None => (status, [(header::CONTENT_TYPE, out.content_type)], out.body).into_response(),
        Some(p) => (
            status,
            [(header::CONTENT_TYPE, out.content_type)],
            crate::rsm::facade::answer_permit::body_bytes(out.body, Some(p)),
        )
            .into_response(),
    }
}

#[cfg(feature = "server")]
fn membership_bad_request(msg: impl Into<String>) -> Response {
    json(
        StatusCode::BAD_REQUEST,
        serde_json::json!({"ok": false, "code": "bad_request", "error": msg.into()}).to_string(),
    )
}

#[cfg(feature = "server")]
async fn membership_change(
    st: &AppState,
    tenant: &crate::tenant::Tenant,
    q: &std::collections::HashMap<String, String>,
    change: crate::rsm::replicator::MembershipChange,
) -> Response {
    if let Some(r) = membership_operator_only(tenant) {
        return r;
    }
    let ctx = ReqCtx::new(tenant.as_str(), membership_deadline(q));
    // `?group=g`: one raft group's membership (groups on their own nodes,
    // `QUEEN_GROUP_MEMBERS`; a sub-cluster's; `catalog`, the catalog's).
    let out = match membership_group(q) {
        Ok(Some(g)) => st.rsm.raft_change_group_membership(ctx, g, change).await,
        Ok(None) => st.rsm.raft_change_membership(ctx, change).await,
        Err(r) => return r,
    };
    match out {
        Ok(out) => api_out(out),
        Err(e) => err_response(e),
    }
}

/// `?group=`: a raft group's number, or `catalog` for the catalog's own
/// group ([`crate::namespaces::CATALOG_GROUP`]); `None` without it.
#[cfg(feature = "server")]
#[allow(clippy::result_large_err)]
fn membership_group(
    q: &std::collections::HashMap<String, String>,
) -> Result<Option<usize>, Response> {
    let Some(g) = q.get("group") else {
        return Ok(None);
    };
    let g = g.trim();
    if g.eq_ignore_ascii_case("catalog") {
        return Ok(Some(crate::namespaces::CATALOG_GROUP));
    }
    g.parse::<usize>().map(Some).map_err(|_| {
        membership_bad_request(format!("group `{g}` is not a group number or `catalog`"))
    })
}

/// The JSON body of a membership change (an empty body is `{}`).
#[cfg(feature = "server")]
#[allow(clippy::result_large_err)]
fn membership_body(body: &axum::body::Bytes) -> Result<serde_json::Value, Response> {
    if body.iter().all(u8::is_ascii_whitespace) {
        return Ok(serde_json::json!({}));
    }
    serde_json::from_slice(body).map_err(|e| membership_bad_request(format!("body: {e}")))
}

/// `force` from the body or `?force=true`.
#[cfg(feature = "server")]
fn membership_force(v: &serde_json::Value, q: &std::collections::HashMap<String, String>) -> bool {
    v.get("force")
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(false)
        || q.get("force").is_some_and(|f| f == "true" || f == "1")
}

/// A list of node ids from `field` (or a single `one`).
#[cfg(feature = "server")]
fn membership_ids(v: &serde_json::Value, field: &str, one: &str) -> Option<Vec<u64>> {
    if let Some(a) = v.get(field).and_then(serde_json::Value::as_array) {
        return a.iter().map(serde_json::Value::as_u64).collect();
    }
    v.get(one)
        .and_then(serde_json::Value::as_u64)
        .map(|id| vec![id])
}

/// `GET /api/v1/system/raft/membership`.
#[cfg(feature = "server")]
pub(crate) async fn handle_membership_get(
    axum::extract::State(st): axum::extract::State<Arc<AppState>>,
    axum::extract::Extension(tenant): axum::extract::Extension<crate::tenant::Tenant>,
    axum::extract::Query(q): axum::extract::Query<std::collections::HashMap<String, String>>,
) -> Response {
    if let Some(r) = membership_operator_only(&tenant) {
        return r;
    }
    let ctx = ReqCtx::new(tenant.as_str(), membership_deadline(&q));
    // `?group=g`: that group's membership alone, as a node of one group
    // answers it; no other group is asked.
    let out = match membership_group(&q) {
        Ok(Some(g)) => st.rsm.raft_group_membership(ctx, g).await,
        Ok(None) => st.rsm.raft_membership(ctx).await,
        Err(r) => return r,
    };
    match out {
        Ok(out) => api_out(out),
        Err(e) => err_response(e),
    }
}

/// `PUT /api/v1/system/raft/probe[?group=g]`: one write committed through
/// raft group `g` of this node (its first without `?group=`), in a tenant of
/// its own: `{"applied": true}`, or 503 when it did not commit, 409 when this
/// node does not run `g`. The operator's proof that a group commits before
/// it stops one of the group's pods: a KV write of an ordinary namespace goes
/// wherever the catalog places that namespace, not to the group asked about.
#[cfg(feature = "server")]
pub(crate) async fn handle_raft_probe(
    axum::extract::State(st): axum::extract::State<Arc<AppState>>,
    axum::extract::Extension(tenant): axum::extract::Extension<crate::tenant::Tenant>,
    axum::extract::Query(q): axum::extract::Query<std::collections::HashMap<String, String>>,
) -> Response {
    if let Some(r) = membership_operator_only(&tenant) {
        return r;
    }
    let ctx = ReqCtx::new(tenant.as_str(), membership_deadline(&q));
    let group = match membership_group(&q) {
        Ok(g) => g,
        Err(r) => return r,
    };
    match st.rsm.raft_probe(ctx, group).await {
        Ok(out) => api_out(out),
        Err(e) => err_response(e),
    }
}

/// `POST /api/v1/system/raft/membership/learners` `{"id", "raft", "http"}`.
#[cfg(feature = "server")]
pub(crate) async fn handle_membership_add_learner(
    axum::extract::State(st): axum::extract::State<Arc<AppState>>,
    axum::extract::Extension(tenant): axum::extract::Extension<crate::tenant::Tenant>,
    axum::extract::Query(q): axum::extract::Query<std::collections::HashMap<String, String>>,
    body: axum::body::Bytes,
) -> Response {
    let v = match membership_body(&body) {
        Ok(v) => v,
        Err(r) => return r,
    };
    let id = v
        .get("id")
        .or_else(|| v.get("nodeId"))
        .and_then(serde_json::Value::as_u64);
    let raft = v.get("raft").and_then(serde_json::Value::as_str);
    let http = v.get("http").and_then(serde_json::Value::as_str);
    let (Some(node), Some(raft), Some(http)) = (id, raft, http) else {
        return membership_bad_request(
            "expected {\"id\": <node id>, \"raft\": \"host:port\", \"http\": \"host:port\"}",
        );
    };
    let change = crate::rsm::replicator::MembershipChange::AddLearner {
        node,
        raft: raft.to_string(),
        http: http.to_string(),
    };
    membership_change(&st, &tenant, &q, change).await
}

/// `POST /api/v1/system/raft/membership/promote` `{"ids": [..], "force"?}`.
#[cfg(feature = "server")]
pub(crate) async fn handle_membership_promote(
    axum::extract::State(st): axum::extract::State<Arc<AppState>>,
    axum::extract::Extension(tenant): axum::extract::Extension<crate::tenant::Tenant>,
    axum::extract::Query(q): axum::extract::Query<std::collections::HashMap<String, String>>,
    body: axum::body::Bytes,
) -> Response {
    let v = match membership_body(&body) {
        Ok(v) => v,
        Err(r) => return r,
    };
    let Some(nodes) = membership_ids(&v, "ids", "id").filter(|n| !n.is_empty()) else {
        return membership_bad_request("expected {\"ids\": [<learner id>, ...], \"force\"?: bool}");
    };
    let force = membership_force(&v, &q);
    let change = crate::rsm::replicator::MembershipChange::Promote { nodes, force };
    membership_change(&st, &tenant, &q, change).await
}

/// `PUT /api/v1/system/raft/membership/voters` `{"voters": [..], "force"?}`.
#[cfg(feature = "server")]
pub(crate) async fn handle_membership_set_voters(
    axum::extract::State(st): axum::extract::State<Arc<AppState>>,
    axum::extract::Extension(tenant): axum::extract::Extension<crate::tenant::Tenant>,
    axum::extract::Query(q): axum::extract::Query<std::collections::HashMap<String, String>>,
    body: axum::body::Bytes,
) -> Response {
    let v = match membership_body(&body) {
        Ok(v) => v,
        Err(r) => return r,
    };
    let Some(voters) = membership_ids(&v, "voters", "voter") else {
        return membership_bad_request("expected {\"voters\": [<node id>, ...], \"force\"?: bool}");
    };
    let force = membership_force(&v, &q);
    let change = crate::rsm::replicator::MembershipChange::SetVoters { voters, force };
    membership_change(&st, &tenant, &q, change).await
}

/// `DELETE /api/v1/system/raft/membership/members/:id`.
#[cfg(feature = "server")]
pub(crate) async fn handle_membership_remove(
    axum::extract::State(st): axum::extract::State<Arc<AppState>>,
    axum::extract::Extension(tenant): axum::extract::Extension<crate::tenant::Tenant>,
    axum::extract::Path(id): axum::extract::Path<String>,
    axum::extract::Query(q): axum::extract::Query<std::collections::HashMap<String, String>>,
) -> Response {
    let Ok(node) = id.parse::<u64>() else {
        return membership_bad_request(format!("`{id}` is not a node id"));
    };
    let change = crate::rsm::replicator::MembershipChange::Remove { node };
    membership_change(&st, &tenant, &q, change).await
}

// ---------------------------------------------------------------------------
// Composition roots.
// ---------------------------------------------------------------------------

/// Build the broker's [`AppState`] around the state machine facade.
///
/// Shared by `main.rs`, `embedded/boot.rs` and the seam test so the state
/// cannot drift between them.
pub(crate) fn build_raft_state(cfg: &Config) -> Result<Arc<AppState>, String> {
    build_raft_state_with(cfg, None)
}

/// [`build_raft_state`] with the facade supplied by the caller instead of the
/// builder hook — the handler tests' seam: they drive the REAL handlers over a
/// real `RaftFacade` without registering the process-global builder (which
/// would change what the WP-1.7a seam tests get).
pub(crate) fn build_raft_state_with(
    cfg: &Config,
    rsm_override: Option<Arc<dyn facade::Rsm>>,
) -> Result<Arc<AppState>, String> {
    let metrics = Arc::new(crate::metrics::Metrics::new());
    // The facade counts through the global handle, and the dashboard
    // collector (rsm/dashboard/collector.rs) flushes it.
    crate::metrics::install_global(metrics.clone());
    let notifier = crate::notify::Notifier::new(cfg.tenancy_header);

    // The facade: the real state machine when WP-1.7c has registered its
    // builder, the NotReady stub otherwise — or the caller's own.
    let rsm = match rsm_override {
        Some(r) => r,
        None => facade::build(&facade::RsmBuildCtx {
            data_dir: cfg.raft_dir.clone(),
            notifier: notifier.clone(),
            disk_high_pct: cfg.raft_disk_high_pct,
            disk_low_pct: cfg.raft_disk_low_pct,
        }),
    };
    let bootstrap = rsm.bootstrap();
    if let Some(error) = bootstrap.startup_error.as_deref() {
        return Err(format!("raft bootstrap state: {error}"));
    }

    let ephemeral = crate::ephemeral::Ephemeral::new(
        crate::ephemeral::Knobs {
            global_max_bytes: cfg.ephemeral_max_bytes,
            queue_max_bytes: cfg.ephemeral_queue_max_bytes,
            queue_max_length: cfg.ephemeral_queue_max_length,
            lease_ms: cfg.ephemeral_lease_s * 1000,
            retry_limit: cfg.ephemeral_retry_limit,
            implicit_idle_ms: cfg.ephemeral_implicit_idle_s * 1000,
            require_grant: cfg.ephemeral_require_grant,
            rate: cfg.ephemeral_rate,
            burst: cfg.ephemeral_burst,
            max_tenants: cfg.kv_max_tenants,
        },
        metrics.clone(),
    );
    ephemeral.apply_grants(
        bootstrap
            .ephemeral_grants
            .iter()
            .map(|(tenant, grant)| crate::ephemeral::Grant {
                tenant: tenant.clone(),
                enabled: grant.enabled,
                max_bytes: grant.max_bytes,
                max_queues: grant.max_queues.map(i64::from),
                max_msgs_per_sec: grant.max_msgs_per_sec.map(i64::from),
            })
            .collect(),
    );
    for (tenant, queue, options) in &bootstrap.ephemeral_configs {
        ephemeral.set_config(
            tenant,
            queue,
            crate::ephemeral::parse_stored_options(options),
            true,
        );
    }
    let switches = crate::switches::Switches::new();
    switches.set_kv(bootstrap.kv_enabled);
    switches.set_timers_schedule(bootstrap.timers_schedule_enabled);
    switches.set_timers_fire(bootstrap.timers_fire_enabled);
    switches.set_ephemeral(bootstrap.ephemeral_enabled);

    let quota = crate::quota::from_config(cfg);
    quota.refresh(
        bootstrap
            .kv_grants
            .iter()
            .map(
                |(tenant, grant, kv_rows, kv_bytes, timer_rows)| crate::quota::TenantRow {
                    tenant: tenant.clone(),
                    limits: Some(quota_limits(grant)),
                    measure: crate::quota::Measure {
                        kv_rows: *kv_rows,
                        kv_bytes: *kv_bytes,
                        timer_rows: *timer_rows,
                        computed_at_ms: crate::util::now_epoch_ms(),
                    },
                },
            )
            .collect(),
    );

    Ok(Arc::new(AppState {
        metrics,
        stmt_timeout: cfg.stmt_timeout,
        pop_default_timeout_ms: cfg.pop_default_timeout_ms,
        default_subscription_mode: cfg.default_subscription_mode.clone(),
        notifier,
        ephemeral,
        peers: Arc::new(crate::peerclient::PeerClient::new()),
        tenancy_enabled: cfg.tenancy_header,
        quota,
        switches,
        auth_enabled: cfg.auth.refuses(),
        server_id: cfg.server_id.clone(),
        rsm,
        raft_ready_lag_ms: cfg.raft_ready_lag_ms,
        raft_ready_quorum_ms: cfg.raft_ready_quorum_ms,
    }))
}

/// The raft-mode router (server target only). Ported routes go to the real
/// handlers — the message-path ones branch to the facade via their
/// storage-aware guard — and the remaining `/api` or `/streams` routes go
/// through the generic Phase-2 adapter. Auth and tenancy layers wrap them all.
#[cfg(feature = "server")]
pub(crate) fn build_raft_router(
    state: Arc<AppState>,
    authenticator: Arc<crate::auth::Authenticator>,
    tenancy_header: bool,
) -> axum::Router {
    use axum::routing::{get, post};

    let routes = axum::Router::new()
        // ------------------------------------------------ message path → facade
        .route(
            "/api/v1/push",
            post(super::handle_push).layer(axum::middleware::from_fn(admit_edge)),
        )
        .route("/api/v1/pop", get(super::handle_pop_discover))
        .route("/api/v1/pop/queue/:queue", get(super::handle_pop))
        .route(
            "/api/v1/pop/queue/:queue/partition/:partition",
            get(super::handle_pop_partition),
        )
        .route("/api/v1/ack", post(super::handle_ack))
        .route("/api/v1/ack/batch", post(super::handle_ack_batch))
        // Phase B: the wire transaction → one facade command, all-or-nothing.
        .route(
            "/api/v1/transaction",
            post(super::handle_transaction).layer(axum::middleware::from_fn(admit_edge)),
        )
        .route(
            "/api/v1/lease/:leaseId/extend",
            post(super::handle_lease_extend),
        )
        // --------------------------------------------- kv → facade (WP-2.2)
        // Each handler dispatches to the facade after the shared edge ceilings
        // and ladder. The static console paths are under `/api/v1/resources`, and
        // no literal segment may ever sit under `/api/v1/kv/:ns/`.
        .route("/api/v1/kv", post(super::handle_kv_batch))
        .route(
            "/api/v1/kv/:ns/*key",
            get(super::handle_kv_get)
                .put(super::handle_kv_put)
                .delete(super::handle_kv_delete),
        )
        .route(
            "/api/v1/resources/kv/namespaces",
            get(super::handle_kv_namespaces),
        )
        .route("/api/v1/resources/kv/list", post(super::handle_kv_list))
        // ------------------------------------------------- locks → kv → facade
        // A lock and a semaphore, as leases stored in KV: the one route, whose
        // handler turns each operation into the KV calls above (`locks.rs`).
        .route("/api/v1/locks", post(super::handle_locks_batch))
        // ------------------------------------ timers (WP-2.3) → facade, 025's wire
        // The five timer routes; the handlers dispatch to the state machine.
        // `GET /api/v1/timers` is every queue's timers at once (the console's
        // State page).
        .route(
            "/api/v1/timers",
            get(super::handle_timers_list_all).post(super::handle_timers_batch),
        )
        .route("/api/v1/timers/:queue", get(super::handle_timers_list))
        .route(
            "/api/v1/timers/:queue/*timerKey",
            get(super::handle_timer_peek).delete(super::handle_timer_cancel),
        )
        // ---------------------------------------------- observability (no pool)
        .route("/health", get(handle_health))
        .route("/metrics", get(handle_metrics))
        .route("/metrics/prometheus", get(handle_prometheus))
        .route("/status", get(super::handle_status))
        .route("/api/v1/stats/refresh", post(handle_stats_refresh))
        // ------------------------ raft membership (operator: Admin, no tenant)
        .route("/api/v1/system/raft/membership", get(handle_membership_get))
        .route(
            "/api/v1/system/raft/membership/learners",
            post(handle_membership_add_learner),
        )
        .route(
            "/api/v1/system/raft/membership/promote",
            post(handle_membership_promote),
        )
        .route(
            "/api/v1/system/raft/membership/voters",
            axum::routing::put(handle_membership_set_voters),
        )
        .route(
            "/api/v1/system/raft/membership/members/:id",
            axum::routing::delete(handle_membership_remove),
        )
        .route(
            "/api/v1/system/raft/probe",
            axum::routing::put(handle_raft_probe),
        )
        // --------------------------------------------------- broker identity
        .route("/auth/me", get(super::handle_auth_me))
        .route("/auth/login", get(super::handle_auth_login))
        .route("/auth/logout", post(super::handle_auth_logout))
        // --------------------------------------- ephemeral RAM verbs (D24, §14.8)
        .route("/api/v1/ephemeral/push", post(super::handle_ephemeral_push))
        .route("/api/v1/ephemeral/pop", get(super::handle_ephemeral_pop))
        .route("/api/v1/ephemeral/ack", post(super::handle_ephemeral_ack))
        .route(
            "/api/v1/ephemeral/reset",
            post(super::handle_ephemeral_reset),
        )
        .route(
            "/api/v1/ephemeral/queues",
            get(super::handle_ephemeral_queues),
        )
        .route(
            "/api/v1/ephemeral/queues/:queue/depth",
            get(super::handle_ephemeral_depth),
        )
        .route(
            "/api/v1/ephemeral/queue/:queue",
            axum::routing::delete(super::handle_ephemeral_delete_queue),
        )
        // Broker to broker (§3.7 across nodes): a ring hand-over, a drain
        // notice and the readiness probe. Behind auth and tenancy like every
        // route — auth takes the cluster token for these three in place of a
        // JWT (`auth::is_peer_call`) — and the handlers also require the
        // forward mark (and the cluster token when one is set).
        .route(
            "/api/v1/ephemeral/_adopt",
            post(super::handle_ephemeral_adopt),
        )
        .route(
            "/api/v1/ephemeral/_leaving",
            post(super::handle_ephemeral_leaving),
        )
        .route(
            "/api/v1/ephemeral/_ready",
            get(super::handle_ephemeral_ready),
        );
    #[cfg(feature = "kafka")]
    let routes = routes.route(
        "/api/v1/kafka/_txn/stage",
        post(crate::kafka_inproc::handle_txn_stage),
    );
    // ------------------- Postgres connectors (PLAN_PG_CONNECTORS.md §3.1)
    // The documents every node's manager runs (pg_inproc.rs), stored in the
    // broker-internal tenant. A document is small: the body limit here, not
    // the message path's 64 MiB, so a PUT cannot park megabytes in memory.
    #[cfg(feature = "pg")]
    let routes = routes
        .route("/api/v1/connectors", get(super::handle_connectors_list))
        .route(
            "/api/v1/connectors/:name",
            get(super::handle_connector_get)
                .put(super::handle_connector_put)
                .delete(super::handle_connector_delete)
                .layer(axum::extract::DefaultBodyLimit::max(
                    super::connectors::MAX_BODY_BYTES,
                )),
        )
        .route(
            "/api/v1/connectors/:name/resync",
            post(super::handle_connector_resync),
        );
    routes
        // Phase-2 /api and /streams are served by the generic RSM facade;
        // everything else falls through to the SPA/static handler.
        .fallback(raft_fallback)
        // Innermost, around every handler: the raft group the router served
        // the request from and its leader, as two headers (`served_headers`).
        .layer(axum::middleware::from_fn(served_headers))
        .layer(axum::extract::DefaultBodyLimit::max(
            crate::config::max_body_bytes(),
        ))
        // Room for every body but a push's or a transaction's (those take
        // it in `admit_edge`), taken before the body is read
        // (`rsm/body_edge.rs`, 2.12).
        .layer(axum::middleware::from_fn(crate::rsm::body_edge::body_edge))
        // Inside auth and tenancy (an unauthenticated request never takes a
        // heavy-read slot), around every handler and the fallback: the
        // memory guard and the heavy-read slots (`memguard.rs`).
        .layer(axum::middleware::from_fn(memory_guard))
        // Inside auth and tenancy (the relay names the tenant they resolved),
        // outside the memory guard (passing another node's answer on takes no
        // heavy-read slot here): a feed read that asked to be relayed and
        // reached the leader goes to a follower, a stream claim that reached
        // a follower to the leader.
        .layer(axum::middleware::from_fn_with_state(
            state.clone(),
            relay_to_serving_node,
        ))
        // Inside tenancy: it reads the tenant the layer below resolved.
        .layer(axum::middleware::from_fn(refuse_reserved_tenant))
        // A scoped client's scope, resolved once, and every route it has no
        // business on refused (`scope.rs`). Inside forward_to_leader, so a
        // relayed request is checked by the node that serves it.
        .layer(axum::middleware::from_fn(crate::scope::scope_middleware))
        .layer(axum::middleware::from_fn_with_state(
            crate::tenant::TenancyConfig {
                enabled: tenancy_header,
            },
            crate::tenant::tenant_middleware,
        ))
        .layer(axum::middleware::from_fn_with_state(
            authenticator,
            crate::auth::auth_middleware,
        ))
        // A follower hands the request to the leader untouched, before auth or
        // tenancy spend anything on it.
        .layer(axum::middleware::from_fn_with_state(
            state.clone(),
            forward_to_leader,
        ))
        // Outermost: every layer reads the path.
        .layer(axum::middleware::from_fn(one_spelling))
        .with_state(state)
}

/// The group router's two answer headers (`rsm::facade::groups::served`):
/// which raft group served the request (`x-queen-group`) and which node leads
/// that group (`x-queen-group-leader`, absent while the node that answered
/// does not know). A client that sends each request to the leader of its
/// namespace's group notices on the answer itself that its map went stale or
/// that the group failed over. Neither header on an answer no single group
/// gave: a request the router never saw (`/health`, a refusal at the edge),
/// one answered from several groups, a node of one group (no router).
#[cfg(feature = "server")]
async fn served_headers(req: axum::extract::Request, next: axum::middleware::Next) -> Response {
    use crate::rsm::facade::groups::served;
    let (mut resp, by) = served::scope(next.run(req)).await;
    if let Some((group, leader)) = by {
        let h = resp.headers_mut();
        h.insert(
            served::GROUP_HEADER,
            axum::http::HeaderValue::from(group as u64),
        );
        h.insert(
            served::SUB_CLUSTER_HEADER,
            axum::http::HeaderValue::from(group as u64),
        );
        if let Some(leader) = leader {
            h.insert(served::LEADER_HEADER, axum::http::HeaderValue::from(leader));
            h.insert(
                served::SUB_CLUSTER_LEADER_HEADER,
                axum::http::HeaderValue::from(leader),
            );
        }
    }
    resp
}

/// Push admission at the HTTP edge ([`crate::rsm::admit`]): the permits are
/// sized by `Content-Length` and taken BEFORE the body is read, so a push that
/// waits for room holds only its connection — its bytes stay in the socket and
/// TCP slows the sender. Inside auth and tenancy (an unauthenticated request
/// never takes budget); the facade sees the request as already admitted.
///
/// On the leader these are this node's clients' share of the planner's budget
/// ([`crate::rsm::admit::Source::Local`], served in turn with each
/// follower's). On a follower they only guard its memory: the leader admits
/// the prepared commands, and its overload comes back within a short hold as
/// this request's `429` with a `Retry-After`, so a follower's permits are
/// never held for seconds while the leader is saturated.
#[cfg(feature = "server")]
async fn admit_edge(req: axum::extract::Request, next: axum::middleware::Next) -> Response {
    let Some(gate) = crate::rsm::admit::global() else {
        return next.run(req).await;
    };
    let bytes = req
        .headers()
        .get(axum::http::header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.trim().parse::<usize>().ok())
        .unwrap_or(crate::rsm::admit::UNKNOWN_LEN_BYTES);
    match gate.admit(bytes).await {
        Ok(_admitted) => crate::rsm::admit::pre_admitted_scope(next.run(req)).await,
        Err(o) => err_response(RsmError::Overloaded {
            retry_after_s: o.retry_after_s,
        }),
    }
}

/// The path with its escaped letters written out
/// ([`queen_proxy::routes::plain_path`]), as the proxy hands it over: one
/// spelling for every layer, for the handlers and for the leader that a
/// follower hands the call to. The generic facade decodes a path before it
/// looks for its route, so `GET /api/v1/%73tatus/queues/orders` was answered,
/// while the memory guard, and the router over the sub-clusters, took it for no
/// route they know.
#[cfg(feature = "server")]
async fn one_spelling(mut req: axum::extract::Request, next: axum::middleware::Next) -> Response {
    if req.uri().path().contains('%') {
        *req.uri_mut() = queen_proxy::routes::plain_uri(req.uri());
    }
    next.run(req).await
}

/// The memory guard at the HTTP edge ([`crate::memguard`]). Over the hard
/// level a write that grows the stored state (push, transaction, cycle, KV
/// write, timer schedule, traces) answers `429 overloaded` with a
/// `Retry-After` of 1 to 5 s: the answer the leader's write gate gives the
/// same write through a follower (it was `503 memory_pressure` here until
/// 2.12, one status for one cause now). Pops, acks, renewals, deletes,
/// health, metrics, raft and auth routes are never refused: they are how
/// memory drains.
///
/// Over the soft level the heavy reads (message pages, DLQ, traces,
/// analytics, status, resource lists, consumer groups, `state/get`, `fetch`)
/// go ONE AT A TIME on this node ([`crate::memguard::pressure_reads`]); one
/// that waits [`crate::memguard::HEAVY_READ_WAIT`] for its turn answers `429
/// overloaded`. Until 2.12 they were all refused there, which left an
/// operator of a full cluster unable to list its queues to decide what to
/// delete. What one of them holds is bounded by the answers budget, of which a
/// dashboard read (analytics, status) takes half at most.
///
/// Heavy reads also take one of [`crate::memguard::heavy_reads_max`] slots for
/// as long as their handler runs, and answer `503 busy` when none frees up
/// within [`crate::memguard::HEAVY_READ_WAIT`]: a burst of page reads cannot
/// hold more answers in memory at once than that.
#[cfg(feature = "server")]
async fn memory_guard(req: axum::extract::Request, next: axum::middleware::Next) -> Response {
    memory_guard_at(crate::memguard::level(), req, next).await
}

/// [`memory_guard`] at a given level of the guard (the guard's own, or a
/// test's).
#[cfg(feature = "server")]
async fn memory_guard_at(
    level: u8,
    req: axum::extract::Request,
    next: axum::middleware::Next,
) -> Response {
    use crate::memguard::{self, RouteClass};
    let class = memguard::classify(req.method(), req.uri().path());
    if class == RouteClass::Free {
        return next.run(req).await;
    }
    let overloaded = || {
        memguard::note_refused_pressure();
        err_response(RsmError::Overloaded {
            retry_after_s: memguard::retry_after_s(),
        })
    };
    if class != RouteClass::HeavyRead {
        if level >= memguard::LEVEL_HARD {
            return overloaded();
        }
        return next.run(req).await;
    }
    // Under pressure: one heavy read at a time, for as long as it holds its
    // slot below.
    let turn = if level >= memguard::LEVEL_SOFT {
        let one = memguard::pressure_reads().clone().acquire_owned();
        match tokio::time::timeout(memguard::HEAVY_READ_WAIT, one).await {
            Ok(Ok(turn)) => Some(turn),
            _ => return overloaded(),
        }
    } else {
        None
    };
    // 2.12: feed and fetch take their slot from the data-read pool, which
    // the console's pages do not share (`heavy_slot::data_reads`).
    let waits_for_data = matches!(req.uri().path(), "/api/v1/feed" | "/api/v1/fetch");
    let pool = if waits_for_data {
        crate::rsm::facade::heavy_slot::data_reads()
    } else {
        memguard::heavy_reads()
    };
    let slot = tokio::time::timeout(memguard::HEAVY_READ_WAIT, pool.clone().acquire_owned()).await;
    match slot {
        // 2.12: a feed or a fetch holds its slot for its first read only
        // (`heavy_slot`), not while it waits for data.
        Ok(Ok(permit)) if waits_for_data => {
            // Its turn ends with its first read too, not with its wait for
            // data: both ride the slot.
            crate::rsm::facade::heavy_slot::scoped(permit, turn, next.run(req)).await
        }
        Ok(Ok(permit)) => {
            let resp = next.run(req).await;
            drop((permit, turn));
            resp
        }
        _ => {
            memguard::note_refused_busy();
            guard_refusal(
                "busy",
                "too many large reads in progress on this node; retry after the Retry-After delay",
            )
        }
    }
}

/// A memory-guard refusal: `503`, `Retry-After` of 1 to 5 s, and the usual
/// `{"error","code"}` body.
#[cfg(feature = "server")]
fn guard_refusal(code: &'static str, error: &str) -> Response {
    let mut body = String::from("{\"error\":\"");
    crate::util::json_escape_into(&mut body, error);
    body.push_str("\",\"code\":\"");
    body.push_str(code);
    body.push_str("\"}");
    (
        StatusCode::SERVICE_UNAVAILABLE,
        [
            (header::CONTENT_TYPE, "application/json".to_string()),
            (
                header::RETRY_AFTER,
                crate::memguard::retry_after_s().to_string(),
            ),
        ],
        body,
    )
        .into_response()
}

/// No request is served as a reserved tenant ([`crate::config::is_reserved_tenant`]):
/// the proxy's state and the broker's own documents are written and read
/// in-process by their owners, and nothing that arrives over HTTP is one of them.
/// Runs after the tenant middleware, on whatever tenant it resolved — a client
/// header on a router with tenancy on, a relay another broker proved — so every
/// route is covered, the KV and the message path included, on every router.
#[cfg(feature = "server")]
async fn refuse_reserved_tenant(
    req: axum::extract::Request,
    next: axum::middleware::Next,
) -> Response {
    let reserved = req
        .extensions()
        .get::<crate::tenant::Tenant>()
        .is_some_and(|t| crate::config::is_reserved_tenant(t.as_str()));
    if reserved {
        return (
            StatusCode::FORBIDDEN,
            [(header::CONTENT_TYPE, "application/json")],
            "{\"error\":\"this tenant is reserved: no route acts on it\",\"code\":\"reserved_tenant\"}",
        )
            .into_response();
    }
    next.run(req).await
}

/// Marks a request a follower already forwarded: it is served where it lands.
pub(crate) const FORWARDED_HEADER: &str = "x-queen-forwarded";

/// How long a forwarded request may take at the leader (a long-poll pop is
/// capped at 60 s there).
#[cfg(feature = "server")]
const FORWARD_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(120);

/// A follower of a raft cluster forwards every `/api/` and `/streams/` request
/// to the leader, so a client may talk to any node. A request that was already
/// forwarded once is served here whatever the role (the facade then answers a
/// retry naming the leader), so no loop can form while nodes disagree on who
/// leads. With no leader known the answer is a 503 the client retries.
///
/// `/api/v1/raft/` is the exception: those routes describe THE NODE ASKED
/// (its id, its role, the members view it holds), so a follower answers them
/// itself — forwarded, a follower's `nodeId` would be the leader's.
#[cfg(feature = "server")]
async fn forward_to_leader(
    axum::extract::State(st): axum::extract::State<Arc<AppState>>,
    req: axum::extract::Request,
    next: axum::middleware::Next,
) -> Response {
    let path = req.uri().path();
    // The Raft view describes THIS node and gathers its peers itself: it must
    // answer where it lands, above all while no leader is known.
    let forwardable =
        (path.starts_with("/api/") && !is_node_local(path)) || path.starts_with("/streams/");
    if !forwardable || req.headers().contains_key(FORWARDED_HEADER) {
        return next.run(req).await;
    }
    match st.rsm.route() {
        facade::Route::Local => next.run(req).await,
        facade::Route::NoLeader => err_response(RsmError::NoLeader),
        facade::Route::Leader(addr) => {
            // A pop that asks to wait would park on the leader while THIS node
            // holds its connection: at this node's hard level it goes on
            // without its wait (`wait=false`, the leader's ordinary answer),
            // and nothing found is a 429 here, as a pop served here answers
            // ([`pop_skips_wait`]).
            let mut req = req;
            if !pop_skips_wait(st.rsm.memory_level(), true) {
                return forward(&addr, req).await;
            }
            match pop_without_wait(req.method(), req.uri()) {
                PopWait::NotAsked => forward(&addr, req).await,
                // It asks to wait in a spelling this node does not rewrite
                // (`wait=%74rue`): not forwarded as it is, or it would park.
                PopWait::Unrewritable => {
                    crate::metrics::note_pop_not_parked_memory();
                    pop_overloaded()
                }
                PopWait::Without(uri) => {
                    crate::metrics::note_pop_not_parked_memory();
                    *req.uri_mut() = uri;
                    let resp = forward(&addr, req).await;
                    // A 2.12 leader marks every empty answer; a 2.11 one
                    // answers the plain empty pop `204`.
                    if resp.status() == StatusCode::NO_CONTENT
                        || resp.headers().contains_key(POP_EMPTY_HEADER)
                    {
                        return pop_overloaded();
                    }
                    resp
                }
            }
        }
    }
}

/// What [`pop_without_wait`] makes of a request.
#[cfg(feature = "server")]
#[derive(Debug, PartialEq, Eq)]
enum PopWait {
    /// Not a pop, or a pop that does not ask to wait (as its handler will
    /// read it), or one whose query its handler will refuse.
    NotAsked,
    /// The same pop with `wait=false`.
    Without(Uri),
    /// A pop that asks to wait, written so that replacing `wait=true` does
    /// not change it (percent-encoded).
    Unrewritable,
}

/// `wait` as the pop handlers read it (`handlers/data.rs`).
#[cfg(feature = "server")]
#[derive(serde::Deserialize)]
struct PopWaitProbe {
    wait: Option<bool>,
}

/// Whether the pop handlers would read `uri`'s `wait` as true. `None`: they
/// would refuse the query.
#[cfg(feature = "server")]
fn pop_asks_to_wait(uri: &Uri) -> Option<bool> {
    axum::extract::Query::<PopWaitProbe>::try_from_uri(uri)
        .ok()
        .map(|q| q.0.wait == Some(true))
}

/// A pop that asks to wait (`GET` on a pop route whose `wait` reads as
/// true), as the same pop that does not (`wait=false`). The decision is the
/// handlers' own reading of the query, not a match on its text: a spelling
/// the rewrite does not catch is [`PopWait::Unrewritable`], never forwarded
/// with its wait.
#[cfg(feature = "server")]
fn pop_without_wait(method: &Method, uri: &Uri) -> PopWait {
    let path = uri.path();
    let pop = path == "/api/v1/pop" || path.starts_with("/api/v1/pop/queue/");
    if method != Method::GET || !pop || pop_asks_to_wait(uri) != Some(true) {
        return PopWait::NotAsked;
    }
    let pairs: Vec<&str> = uri
        .query()
        .unwrap_or("")
        .split('&')
        .map(|kv| if kv == "wait=true" { "wait=false" } else { kv })
        .collect();
    match format!("{path}?{}", pairs.join("&")).parse::<Uri>() {
        Ok(rewritten) if pop_asks_to_wait(&rewritten) == Some(false) => PopWait::Without(rewritten),
        _ => PopWait::Unrewritable,
    }
}

/// The `/api/` routes a follower answers itself: the ones about the node.
#[cfg(feature = "server")]
fn is_node_local(path: &str) -> bool {
    path.starts_with("/api/v1/raft/")
        // The ephemeral rings are node RAM and place themselves (§3.7): only
        // the two verbs that write the replicated declaration go to the leader.
        || (path.starts_with("/api/v1/ephemeral/")
            && path != "/api/v1/ephemeral/configure"
            && !path.starts_with("/api/v1/ephemeral/queue/"))
}

#[cfg(feature = "server")]
fn is_hop_by_hop(name: &header::HeaderName) -> bool {
    matches!(
        name.as_str(),
        "connection"
            | "keep-alive"
            | "proxy-authenticate"
            | "proxy-authorization"
            | "te"
            | "trailer"
            | "transfer-encoding"
            | "upgrade"
            | "host"
    )
}

/// The HTTP client a node relays client requests to another node with.
#[cfg(feature = "server")]
type PeerClient = hyper_util::client::legacy::Client<
    hyper_util::client::legacy::connect::HttpConnector,
    axum::body::Body,
>;

#[cfg(feature = "server")]
fn peer_client() -> &'static PeerClient {
    use std::sync::OnceLock;
    static CLIENT: OnceLock<PeerClient> = OnceLock::new();
    CLIENT.get_or_init(|| {
        let mut c = hyper_util::client::legacy::connect::HttpConnector::new();
        c.set_nodelay(true);
        c.set_connect_timeout(Some(std::time::Duration::from_secs(2)));
        hyper_util::client::legacy::Client::builder(hyper_util::rt::TokioExecutor::new())
            .pool_max_idle_per_host(256)
            .build::<_, axum::body::Body>(c)
    })
}

/// A caller that cannot reach the followers a feed read's 421 names sets this
/// header: anything behind the proxy, which talks to one node, and the proxy
/// sets it on every feed read. The leader of a cluster then relays the read to
/// a follower itself ([`relay_to_serving_node`]).
#[cfg(feature = "server")]
pub(crate) const FEED_RELAY_HEADER: &str = "x-queen-feed-relay";

/// The most the body of a call relayed by [`relay_to_serving_node`] may
/// weigh: it names queues, partitions and conditions, never data.
#[cfg(feature = "server")]
const NODE_RELAY_BODY_MAX: usize = 4 * 1024 * 1024;

/// How long the other node may take with it: the longest wait a feed read may
/// ask for (`maxWaitMs`, 30 s) and some room, and the proxy's own upstream
/// timeout (35 s): past it nobody is waiting for the answer.
#[cfg(feature = "server")]
const NODE_RELAY_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(35);

/// The two calls that only some nodes of the raft group serve, relayed to one
/// that does when they reach another.
///
/// A feed read is served by followers so that its readers add no load to the
/// leader (`phase2/feed.rs`): the leader answers 421 and names them. A caller
/// that asked to be relayed ([`FEED_RELAY_HEADER`]) gets the read served by a
/// follower through this node instead: the follower reads the log, the leader
/// only passes the bytes on. Followers are tried in the order the facade gives
/// (the freshest heartbeat first); a read moves nothing, so asking the next
/// one after a failure is safe.
///
/// A stream claim leases partitions in the consumption engine, and the
/// engine's leases live on the leader: a follower serving its own clients has
/// none to give, and answered every claim "retry" until the runner gave up (a
/// quiet window on that node never closed). The cycle that uses the lease is a
/// command, prepared on any node.
///
/// Inside auth and tenancy, on purpose. The relay proves itself to the other
/// node with the cluster token (`peerclient::internal_headers`), and a proven
/// relay names its tenant: so it names the tenant THIS node resolved, never a
/// header the caller sent. The caller's own credential goes with it, as with
/// every relay; behind the proxy it has none, and the proof stands for the
/// check made there (`auth.rs`, `checked_by_a_broker`). The forward mark makes
/// the other node serve it where it lands, even with
/// `QUEEN_RAFT_CLIENT_OFFLOAD` off, so it never comes back.
#[cfg(feature = "server")]
async fn relay_to_serving_node(
    axum::extract::State(st): axum::extract::State<Arc<AppState>>,
    req: axum::extract::Request,
    next: axum::middleware::Next,
) -> Response {
    let claim = req.uri().path() == "/streams/v1/claim";
    let feed = req.uri().path() == "/api/v1/feed" && req.headers().contains_key(FEED_RELAY_HEADER);
    if !(claim || feed)
        || req.method() != Method::POST
        || req.headers().contains_key(FORWARDED_HEADER)
    {
        return next.run(req).await;
    }
    let tenant = req
        .extensions()
        .get::<crate::tenant::Tenant>()
        .map(|t| t.0.clone())
        .unwrap_or_else(|| crate::config::DEFAULT_TENANT.to_string());
    let nodes = if feed {
        st.rsm.feed_followers(&tenant)
    } else {
        match st.rsm.leader_route() {
            facade::Route::Local => Vec::new(),
            facade::Route::NoLeader => return err_response(RsmError::NoLeader),
            facade::Route::Leader(addr) => vec![addr],
        }
    };
    if nodes.is_empty() {
        return next.run(req).await;
    }
    let (parts, body) = req.into_parts();
    let body = match axum::body::to_bytes(body, NODE_RELAY_BODY_MAX).await {
        Ok(b) => b,
        Err(_) => {
            let (what, code) = if feed {
                ("a feed read's", "feed_body_too_large")
            } else {
                ("a stream claim's", "claim_body_too_large")
            };
            return (
                StatusCode::PAYLOAD_TOO_LARGE,
                [(header::CONTENT_TYPE, "application/json")],
                serde_json::json!({
                    "error": format!("{what} body is a few names and conditions: this one is too large to relay"),
                    "code": code,
                })
                .to_string(),
            )
                .into_response();
        }
    };
    let mut headers = parts.headers.clone();
    let names: Vec<header::HeaderName> = headers
        .keys()
        .filter(|n| is_hop_by_hop(n))
        .cloned()
        .collect();
    for n in names {
        headers.remove(&n);
    }
    // Whatever the caller spelled to pass for a broker goes; this node's own word replaces it.
    for h in [
        FEED_RELAY_HEADER,
        FORWARDED_HEADER,
        crate::peerclient::FWD_HEADER,
        crate::peerclient::TOKEN_HEADER,
        crate::config::TENANT_HEADER,
    ] {
        headers.remove(h);
    }
    headers.insert(FORWARDED_HEADER, axum::http::HeaderValue::from_static("1"));
    if let Ok(v) = axum::http::HeaderValue::from_str(&tenant) {
        headers.insert(crate::config::TENANT_HEADER, v);
    }
    for (k, v) in crate::peerclient::internal_headers() {
        headers.insert(k, v);
    }
    let pq = parts
        .uri
        .path_and_query()
        .map(|p| p.as_str().to_string())
        .unwrap_or_else(|| parts.uri.path().to_string());
    let mut last = String::new();
    for addr in &nodes {
        let uri: Uri = match format!("http://{addr}{pq}").parse() {
            Ok(u) => u,
            Err(e) => {
                last = format!("{addr}: {e}");
                continue;
            }
        };
        let mut b = axum::http::Request::builder()
            .method(Method::POST)
            .uri(uri)
            .version(axum::http::Version::HTTP_11);
        if let Some(h) = b.headers_mut() {
            *h = headers.clone();
        }
        let Ok(upstream) = b.body(axum::body::Body::from(body.clone())) else {
            continue;
        };
        match tokio::time::timeout(NODE_RELAY_TIMEOUT, peer_client().request(upstream)).await {
            Ok(Ok(resp)) => {
                let (mut parts, body) = resp.into_parts();
                let names: Vec<header::HeaderName> = parts
                    .headers
                    .keys()
                    .filter(|n| is_hop_by_hop(n))
                    .cloned()
                    .collect();
                for n in names {
                    parts.headers.remove(&n);
                }
                return Response::from_parts(parts, axum::body::Body::new(body));
            }
            Ok(Err(e)) => last = format!("{addr}: {e}"),
            Err(_) => last = format!("{addr}: no answer in time"),
        }
    }
    let why = if feed {
        "this node leads the tenant's raft group and relays feed reads to a follower, but none answered"
    } else {
        "this node relays stream claims to the leader of its raft group, which did not answer"
    };
    (
        StatusCode::SERVICE_UNAVAILABLE,
        [
            (header::CONTENT_TYPE, "application/json".to_string()),
            (header::RETRY_AFTER, "1".to_string()),
        ],
        serde_json::json!({ "error": format!("{why} ({last})"), "code": "retry" }).to_string(),
    )
        .into_response()
}

/// Relay `req` to the leader at `addr` and its answer back, both streamed.
#[cfg(feature = "server")]
async fn forward(addr: &str, req: axum::extract::Request) -> Response {
    let client = peer_client();
    let unavailable = |why: String| {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            [
                (header::CONTENT_TYPE, "application/json".to_string()),
                (header::RETRY_AFTER, "1".to_string()),
            ],
            serde_json::json!({ "error": why, "code": "retry" }).to_string(),
        )
            .into_response()
    };
    let (mut parts, body) = req.into_parts();
    let pq = parts
        .uri
        .path_and_query()
        .map(|p| p.as_str().to_string())
        .unwrap_or_else(|| "/".into());
    parts.uri = match format!("http://{addr}{pq}").parse() {
        Ok(u) => u,
        Err(e) => return unavailable(format!("leader address {addr}: {e}")),
    };
    parts.version = axum::http::Version::HTTP_11;
    let names: Vec<header::HeaderName> = parts
        .headers
        .keys()
        .filter(|n| is_hop_by_hop(n))
        .cloned()
        .collect();
    for n in names {
        parts.headers.remove(&n);
    }
    parts
        .headers
        .insert(FORWARDED_HEADER, axum::http::HeaderValue::from_static("1"));
    let upstream = axum::http::Request::from_parts(parts, body);
    match tokio::time::timeout(FORWARD_TIMEOUT, client.request(upstream)).await {
        Ok(Ok(resp)) => {
            let (mut parts, body) = resp.into_parts();
            let names: Vec<header::HeaderName> = parts
                .headers
                .keys()
                .filter(|n| is_hop_by_hop(n))
                .cloned()
                .collect();
            for n in names {
                parts.headers.remove(&n);
            }
            Response::from_parts(parts, axum::body::Body::new(body))
        }
        Ok(Err(e)) => unavailable(format!("the leader at {addr} is unreachable: {e}")),
        Err(_) => unavailable(format!("the leader at {addr} did not answer in time")),
    }
}

/// The query the health score is asked with: the request's, and `view=tenant`
/// when the proxy marked the caller as not the cell's operator
/// ([`crate::config::TENANT_VIEW_HEADER`]), whatever the query says.
#[cfg(feature = "server")]
fn health_view_query(
    path: &str,
    query: Option<&str>,
    headers: &axum::http::HeaderMap,
) -> Option<String> {
    if path != "/api/v1/status/health" || !headers.contains_key(crate::config::TENANT_VIEW_HEADER) {
        return query.map(str::to_string);
    }
    Some(match query {
        Some(q) if !q.is_empty() => format!("{q}&view=tenant"),
        _ => "view=tenant".to_string(),
    })
}

/// Whether the caller may be told the numbers of sub-clusters: the operator, by
/// the proxy's word ([`crate::config::TENANT_VIEW_HEADER`] `0`), or a client of
/// this node itself. A request that came through a proxy without its word is
/// taken for a tenant's. So a mark that was lost, or a route the proxy forgot,
/// shows less and not more.
#[cfg(feature = "server")]
fn may_see_sub_clusters(headers: &axum::http::HeaderMap) -> bool {
    use crate::config::{PROXY_REQUEST_ID_HEADER, TENANT_HEADER, TENANT_VIEW_HEADER};
    match headers.get(TENANT_VIEW_HEADER) {
        Some(mark) => mark == "0",
        None => {
            !headers.contains_key(TENANT_HEADER) && !headers.contains_key(PROXY_REQUEST_ID_HEADER)
        }
    }
}

/// The fallback for the raft router: `/api/` and `/streams/` are delegated to
/// the generic Phase-2 facade, which returns the endpoint's normal response or
/// a JSON 404. Anything else is the dashboard SPA / static assets.
#[cfg(feature = "server")]
async fn raft_fallback(
    axum::extract::State(st): axum::extract::State<Arc<AppState>>,
    axum::extract::Extension(tenant): axum::extract::Extension<crate::tenant::Tenant>,
    scope: Option<axum::extract::Extension<crate::scope::ClientScope>>,
    method: Method,
    uri: Uri,
    headers: axum::http::HeaderMap,
    body: axum::body::Bytes,
) -> Response {
    // The generic facade checks no grant: a scoped request that got this far
    // spelled an allowed route in a way the router did not match.
    if scope.is_some() {
        return crate::scope::refused("scope_denied", "this credential may not call this route");
    }
    let path = uri.path();
    if path.starts_with("/api/") || path.starts_with("/streams/") {
        let query = health_view_query(path, uri.query(), &headers);
        return dispatch_api_as(
            &st,
            tenant.as_str(),
            may_see_sub_clusters(&headers),
            method.as_str(),
            path,
            query.as_deref(),
            body,
        )
        .await;
    }
    super::handle_static(method, uri).await
}

/// Shared Phase-2 HTTP/embedded adapter. The raft fallback and the handlers the
/// embedded API calls both use this path.
pub(crate) async fn dispatch_api(
    st: &Arc<AppState>,
    tenant: &str,
    method: &str,
    path: &str,
    query: Option<&str>,
    body: axum::body::Bytes,
) -> Response {
    dispatch_api_as(st, tenant, false, method, path, query, body).await
}

/// [`dispatch_api`] for a caller that may be told the numbers of sub-clusters
/// (`sees`), or may not.
async fn dispatch_api_as(
    st: &Arc<AppState>,
    tenant: &str,
    sees: bool,
    method: &str,
    path: &str,
    query: Option<&str>,
    body: axum::body::Bytes,
) -> Response {
    use crate::rsm::facade::groups::nsroute;
    let req = crate::rsm::facade::ApiReq {
        method: method.to_string(),
        path: path.to_string(),
        query: query.map(str::to_string),
        body: body.to_vec(),
    };
    let mut deadline = deadline_for(st.pop_default_timeout_ms);
    if nsroute::is_list_read(&req) && deadline.remaining() < nsroute::list_read_timeout() {
        // The setting that says how long such a read may take says it here too.
        deadline = Deadline::after(nsroute::list_read_timeout());
    }
    let mut ctx = ReqCtx::new(tenant, deadline);
    ctx.sees_sub_clusters = sees;
    match st.rsm.api(ctx, req).await {
        Ok(mut out) => {
            let status =
                StatusCode::from_u16(out.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
            if status.is_success() {
                #[cfg(feature = "server")]
                apply_local_control(st, method, path, tenant, &body, &out.body).await;
                if path == "/api/v1/system/kv-timers" {
                    out.body = super::kv_control::with_gate_status(&st.quota, out.body);
                }
            }
            api_body(status, out)
        }
        Err(e) => err_response(e),
    }
}

pub(crate) fn query_string(params: &std::collections::HashMap<String, String>) -> String {
    let mut pairs: Vec<_> = params.iter().collect();
    pairs.sort_by(|a, b| a.0.cmp(b.0));
    pairs
        .into_iter()
        .map(|(key, value)| format!("{}={}", percent_encode(key), percent_encode(value)))
        .collect::<Vec<_>>()
        .join("&")
}

/// Mirrors a successful control call into this node's in-memory state. `answer`
/// is the state machine's success body: a purge or a quota grant names the
/// tenant it acted on there, and the mirror touches exactly that tenant — never
/// one it re-reads out of the request by rules of its own.
#[cfg(feature = "server")]
async fn apply_local_control(
    st: &AppState,
    method: &str,
    path: &str,
    tenant: &str,
    body: &[u8],
    answer: &str,
) {
    let parsed = || serde_json::from_slice::<serde_json::Value>(body).ok();
    match (method, path) {
        ("POST", "/api/v1/system/kv-timers") => {
            if let Some(v) = parsed() {
                if let Some(x) = v.get("kv").and_then(|x| x.as_bool()) {
                    st.switches.set_kv(x);
                }
                if let Some(x) = v.get("timersSchedule").and_then(|x| x.as_bool()) {
                    st.switches.set_timers_schedule(x);
                }
                if let Some(x) = v.get("timersFire").and_then(|x| x.as_bool()) {
                    st.switches.set_timers_fire(x);
                }
            }
        }
        ("POST", "/api/v1/system/ephemeral") => {
            if let Some(v) = parsed().and_then(|v| v.get("enabled").and_then(|x| x.as_bool())) {
                st.switches.set_ephemeral(v);
            }
        }
        ("POST", "/api/v1/ephemeral/configure") => {
            if let Some(v) = parsed() {
                if let Some(queue) = v.get("queue").and_then(|x| x.as_str()) {
                    let ns = serde_json::from_str::<serde_json::Value>(answer)
                        .ok()
                        .and_then(|a| {
                            a.get("namespace")
                                .and_then(|x| x.as_str())
                                .map(str::to_string)
                        })
                        .unwrap_or_default();
                    if st.rsm.owns_namespace(tenant, &ns).await {
                        let options = v
                            .get("options")
                            .cloned()
                            .unwrap_or_else(|| serde_json::json!({}));
                        st.ephemeral.set_config(
                            tenant,
                            queue,
                            crate::ephemeral::parse_stored_options(&options),
                            true,
                        );
                    }
                }
            }
        }
        ("POST", "/api/v1/resources/quota")
        | ("POST", "/api/v1/system/quota")
        | ("POST", "/api/v1/system/quotas") => {
            if let (Some(v), Some(target)) = (parsed(), answered_tenant(answer)) {
                let grant = quota_grant_from_json(&v);
                match v.get("kind").and_then(|x| x.as_str()) {
                    Some("kv") => st.quota.upsert_limits(&target, quota_limits(&grant)),
                    Some("ephemeral") => st.ephemeral.upsert_grant(crate::ephemeral::Grant {
                        tenant: target,
                        enabled: grant.enabled,
                        max_bytes: grant.max_bytes,
                        max_queues: grant.max_queues.map(i64::from),
                        max_msgs_per_sec: grant.max_msgs_per_sec.map(i64::from),
                    }),
                    _ => {}
                }
            }
        }
        ("DELETE", "/api/v1/resources/tenant") => {
            if let Some(target) = answered_tenant(answer) {
                st.quota.remove_tenant(&target);
                st.ephemeral.remove_tenant(&target);
            }
        }
        ("DELETE", p) if p.starts_with("/api/v1/ephemeral/queue/") => {
            let queue = crate::util::pct_decode(&p["/api/v1/ephemeral/queue/".len()..]);
            st.ephemeral.remove(tenant, &queue);
        }
        _ => {}
    }
}

/// The `tenant` a successful purge or quota grant answered with.
#[cfg(feature = "server")]
fn answered_tenant(answer: &str) -> Option<String> {
    serde_json::from_str::<serde_json::Value>(answer)
        .ok()?
        .get("tenant")?
        .as_str()
        .map(str::to_string)
}

pub(crate) fn percent_encode(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            out.push(byte as char);
        } else {
            use std::fmt::Write;
            let _ = write!(&mut out, "%{byte:02X}");
        }
    }
    out
}

pub(super) fn quota_limits(grant: &crate::rsm::effect::QuotaGrant) -> crate::quota::Limits {
    crate::quota::Limits {
        enabled: grant.enabled,
        max_rows: grant.max_rows,
        max_bytes: grant.max_bytes,
        max_timers: grant.max_timers,
        max_timer_horizon_s: grant.max_timer_horizon_s,
        max_reads_per_sec: grant.max_reads_per_sec.and_then(|n| u32::try_from(n).ok()),
        max_writes_per_sec: grant.max_writes_per_sec.and_then(|n| u32::try_from(n).ok()),
    }
}

fn quota_grant_from_json(v: &serde_json::Value) -> crate::rsm::effect::QuotaGrant {
    let i64v = |camel: &str, snake: &str| {
        v.get(camel)
            .or_else(|| v.get(snake))
            .and_then(serde_json::Value::as_i64)
    };
    crate::rsm::effect::QuotaGrant {
        enabled: v.get("enabled").and_then(|x| x.as_bool()).unwrap_or(true),
        max_rows: i64v("maxRows", "max_rows"),
        max_bytes: i64v("maxBytes", "max_bytes"),
        max_timers: i64v("maxTimers", "max_timers"),
        max_timer_horizon_s: i64v("maxTimerHorizonSeconds", "max_timer_horizon_s"),
        max_reads_per_sec: i64v("maxReadsPerSecond", "max_reads_per_sec")
            .and_then(|n| i32::try_from(n).ok()),
        max_writes_per_sec: i64v("maxWritesPerSecond", "max_writes_per_sec")
            .and_then(|n| i32::try_from(n).ok()),
        max_queues: i64v("maxQueues", "max_queues").and_then(|n| i32::try_from(n).ok()),
        max_msgs_per_sec: i64v("maxMessagesPerSecond", "max_msgs_per_sec")
            .and_then(|n| i32::try_from(n).ok()),
        max_queries: i64v("maxQueries", "max_queries"),
        updated_at_us: 0,
    }
}

// ---------------------------------------------------------------------------
// WP-1.7a seam test: boot the broker,
// and confirm the message path routes to the (NotReady) facade — 503
// raft_phase1_unsupported from push and pop, 413 for an over-long name — while
// /health answers 200 with the raft block. Exercises the same handler functions
// the router dispatches to (the storage-aware guards in data.rs → this module →
// the facade), against a raft `AppState` whose lazy pool is never dialled.
// ---------------------------------------------------------------------------
#[cfg(test)]
mod tests {
    use std::sync::Arc;

    /// The consumer group families (queen-mq/queen#146) and each queue's
    /// partitions: the tenant label only for a tenant other than the default
    /// one, label values escaped, and no per-queue or per-group series when
    /// the read was cut short.
    #[test]
    fn the_group_lag_families_name_tenant_queue_and_group() {
        use crate::rsm::dashboard::collector::{GroupLag, GroupLagSample, QueuePartitions};
        let lag =
            |tenant: &str, queue: &str, group: &str, pending, secs, behind, partitions| GroupLag {
                tenant: tenant.into(),
                queue: queue.into(),
                group: group.into(),
                pending,
                lag_seconds: secs,
                partitions_behind: behind,
                partitions,
            };
        let parts = |tenant: &str, queue: &str, partitions| QueuePartitions {
            tenant: tenant.into(),
            queue: queue.into(),
            partitions,
        };
        let mut body = String::new();
        super::render_group_lag(
            &mut body,
            &GroupLagSample {
                groups: vec![
                    lag(
                        crate::config::DEFAULT_TENANT,
                        "orders",
                        "billing",
                        12,
                        75,
                        2,
                        3,
                    ),
                    lag("acme", "q\"x", "g", 0, 0, 0, 0),
                ],
                queues: vec![
                    parts(crate::config::DEFAULT_TENANT, "orders", 4),
                    parts("acme", "q\"x", 0),
                ],
                cursors: 7,
                complete: true,
                counted: vec![],
            },
        );
        for line in [
            "queen_consumer_group_lag_complete 1",
            "queen_consumer_group_lag_cursors 7",
            "queen_consumer_group_lag_messages{queue=\"orders\",group=\"billing\"} 12",
            "queen_consumer_group_lag_seconds{queue=\"orders\",group=\"billing\"} 75",
            "queen_consumer_group_partitions_behind{queue=\"orders\",group=\"billing\"} 2",
            "queen_consumer_group_partitions{queue=\"orders\",group=\"billing\"} 3",
            "queen_consumer_group_lag_messages{tenant=\"acme\",queue=\"q\\\"x\",group=\"g\"} 0",
            "queen_consumer_group_partitions{tenant=\"acme\",queue=\"q\\\"x\",group=\"g\"} 0",
            "queen_queue_partitions{queue=\"orders\"} 4",
            "queen_queue_partitions{tenant=\"acme\",queue=\"q\\\"x\"} 0",
            "# TYPE queen_consumer_group_lag_seconds gauge",
            "# TYPE queen_consumer_group_partitions gauge",
            "# TYPE queen_queue_partitions gauge",
        ] {
            assert!(
                body.lines().any(|l| l == line),
                "missing {line:?} in\n{body}"
            );
        }
        let mut cut = String::new();
        super::render_group_lag(
            &mut cut,
            &GroupLagSample {
                groups: vec![],
                queues: vec![],
                cursors: 200_001,
                complete: false,
                counted: vec![],
            },
        );
        assert!(
            cut.contains("queen_consumer_group_lag_complete 0\n"),
            "{cut}"
        );
        for family in [
            "queen_consumer_group_lag_messages",
            "queen_consumer_group_partitions",
            "queen_queue_partitions",
        ] {
            assert!(!cut.contains(family), "{family} in\n{cut}");
        }
        // Phase 5: past the budget, each group's backlog from its counter.
        let mut counted = String::new();
        super::render_group_lag(
            &mut counted,
            &GroupLagSample {
                groups: vec![],
                queues: vec![],
                cursors: 200_001,
                complete: false,
                counted: vec![lag(
                    crate::config::DEFAULT_TENANT,
                    "orders",
                    "billing",
                    1_234_567,
                    0,
                    0,
                    0,
                )],
            },
        );
        for line in [
            "queen_consumer_group_lag_complete 0",
            "queen_consumer_group_lag_from_counters 1",
            "queen_consumer_group_lag_messages{queue=\"orders\",group=\"billing\"} 1234567",
        ] {
            assert!(
                counted.lines().any(|l| l == line),
                "missing {line:?} in\n{counted}"
            );
        }
        for family in [
            "queen_consumer_group_lag_seconds",
            "queen_consumer_group_partitions",
            "queen_queue_partitions",
        ] {
            assert!(!counted.contains(family), "{family} in\n{counted}");
        }
    }

    /// The routes about THE NODE ASKED are answered by it: a follower that
    /// forwarded `/api/v1/raft/liveness` would report the leader's id as its own
    /// — and a Kafka facade on that follower would file itself under the
    /// leader's raft node. Everything else under `/api/` still goes to the
    /// leader.
    #[cfg(feature = "server")]
    #[test]
    fn a_follower_answers_the_raft_routes_itself() {
        assert!(super::is_node_local("/api/v1/raft/liveness"));
        assert!(super::is_node_local("/api/v1/raft/members"));
        assert!(super::is_node_local("/api/v1/raft/status"));
        for forwarded in [
            "/api/v1/push",
            "/api/v1/kv",
            "/api/v1/resources/queues",
            "/api/v1/raftish",
        ] {
            assert!(!super::is_node_local(forwarded), "{forwarded}");
        }
    }

    use axum::body::Bytes;
    use axum::extract::{Path, Query, State};
    use axum::http::StatusCode;
    use axum::Extension;

    use super::AppState;
    use crate::auth::AuthedSub;
    use crate::tenant::Tenant;

    /// A config with a throwaway data dir. `config::load` is the only
    /// caller of itself in the lib unit-test binary, so setting the env here is
    /// race-free.
    fn raft_config() -> crate::config::Config {
        let dir = std::env::temp_dir().join(format!("queen-raft-seam-{}", std::process::id()));
        std::env::set_var("QUEEN_RAFT_DIR", dir.display().to_string());
        crate::config::load()
    }

    async fn body_of(resp: axum::response::Response) -> (StatusCode, String) {
        let status = resp.status();
        let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .expect("read body");
        (status, String::from_utf8_lossy(&bytes).into_owned())
    }

    fn raft_state() -> Arc<AppState> {
        let cfg = raft_config();
        super::build_raft_state(&cfg).expect("build raft state")
    }

    #[tokio::test]
    async fn push_answers_503_raft_phase1_unsupported() {
        let st = raft_state();
        let body = Bytes::from_static(b"{\"items\":[{\"queue\":\"q\",\"payload\":{}}]}");
        let resp = super::super::handle_push(
            State(st),
            Extension(AuthedSub(None)),
            Extension(Tenant::default_tenant()),
            None,
            body,
        )
        .await;
        let (status, text) = body_of(resp).await;
        assert_eq!(
            status,
            StatusCode::SERVICE_UNAVAILABLE,
            "push status: {text}"
        );
        assert!(
            text.contains("raft_phase1_unsupported"),
            "push body should carry the code: {text}"
        );
    }

    #[tokio::test]
    async fn pop_answers_503_raft_phase1_unsupported() {
        let st = raft_state();
        // All-None PopParams (a plain pop): its fields are private to `data`, but
        // its derived Deserialize builds it from an empty object.
        let p: super::super::PopParams = serde_json::from_str("{}").expect("empty PopParams");
        let resp = super::super::handle_pop(
            State(st),
            Extension(Tenant::default_tenant()),
            None,
            Path("orders".to_string()),
            Query(p),
        )
        .await;
        let (status, text) = body_of(resp).await;
        assert_eq!(
            status,
            StatusCode::SERVICE_UNAVAILABLE,
            "pop status: {text}"
        );
        assert!(
            text.contains("raft_phase1_unsupported"),
            "pop body should carry the code: {text}"
        );
    }

    #[tokio::test]
    async fn over_long_queue_name_answers_413() {
        let st = raft_state();
        let long = "q".repeat(600); // > NAME_BUDGET_BYTES (511 - 64)
        assert!(long.len() > crate::rsm::facade::NAME_BUDGET_BYTES);
        let p: super::super::PopParams = serde_json::from_str("{}").expect("empty PopParams");
        let resp = super::super::handle_pop(
            State(st),
            Extension(Tenant::default_tenant()),
            None,
            Path(long),
            Query(p),
        )
        .await;
        let (status, text) = body_of(resp).await;
        assert_eq!(
            status,
            StatusCode::PAYLOAD_TOO_LARGE,
            "over-long queue: {text}"
        );
        assert!(
            text.contains("name_too_long"),
            "413 body should carry the code: {text}"
        );
    }

    #[tokio::test]
    async fn health_answers_200_with_raft_block() {
        let st = raft_state();
        let resp = super::handle_health(State(st)).await;
        let (status, text) = body_of(resp).await;
        assert_eq!(status, StatusCode::OK, "health status: {text}");
        assert!(
            text.contains("\"status\":\"healthy\""),
            "health body: {text}"
        );
        assert!(
            text.contains("\"raft\":{"),
            "health body should carry the raft block: {text}"
        );
        assert!(
            text.contains("\"storageReady\":false"),
            "phase-1 storage is not ready: {text}"
        );
    }

    /// WP-2.3: the five timer routes, through the REAL handlers, over a REAL
    /// `RaftFacade` — the same funnel a client goes through (body
    /// shape, server-owned fields, horizon, the ladder), the state machine
    /// below it. Schedule → peek → list/count → every queue's list in one
    /// read → it fires → the pop sees the
    /// message; cancel → `absent` with the caller's txn echoed; a bad call is
    /// the SP's `400 timers_bad_request`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 3)]
    async fn timers_routes_serve_raft_mode_end_to_end() {
        use std::collections::HashMap;
        use std::time::Duration;

        use base64::Engine;

        let cfg = raft_config();
        let dir = std::env::temp_dir().join(format!(
            "queen-raft-timers-handlers-{}-{}",
            std::process::id(),
            crate::util::uuidv7_bytes()[15]
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::env::set_var("QUEEN_RAFT_MAP_BYTES", (256usize << 20).to_string());
        let facade = crate::rsm::facade::real::RaftFacade::open_with(
            &crate::rsm::facade::RsmBuildCtx {
                data_dir: dir.display().to_string(),
                notifier: crate::notify::Notifier::new(false),
                disk_high_pct: 85.0,
                disk_low_pct: 80.0,
            },
            crate::rsm::batcher::BatcherConfig {
                timer_tick_ms: 10,
                ..crate::rsm::batcher::BatcherConfig::from_env()
            },
        )
        .expect("open facade");
        let rsm: Arc<dyn crate::rsm::facade::Rsm> = Arc::new(facade);
        let st = super::build_raft_state_with(&cfg, Some(rsm)).expect("raft state");
        let tenant = || Extension(Tenant::default_tenant());
        let payload = base64::engine::general_purpose::STANDARD.encode(br#"{"hello":"raft"}"#);

        // ---- POST /api/v1/timers: one schedule far out, one due soon --------
        let body = format!(
            r#"{{"operations":[
                {{"op":"schedule","queue":"hq","timerKey":"later","delayMs":600000,"txn":"tx-later","payload":"{payload}"}},
                {{"op":"schedule","queue":"hq","timerKey":"soon","delayMs":300,"txn":"tx-soon","payload":"{payload}"}}
            ]}}"#
        );
        let resp = super::super::handle_timers_batch(
            State(st.clone()),
            Extension(AuthedSub(Some("svc-h".into()))),
            tenant(),
            None,
            Bytes::from(body),
        )
        .await;
        let (status, text) = body_of(resp).await;
        assert_eq!(status, StatusCode::OK, "schedule: {text}");
        let v: serde_json::Value = serde_json::from_str(&text).unwrap();
        assert_eq!(v["results"][0]["status"], "scheduled", "{text}");
        assert_eq!(v["results"][1]["status"], "scheduled", "{text}");
        let soon_mid = v["results"][1]["messageId"].as_str().unwrap().to_string();

        // ---- GET peek / list / count ----------------------------------------
        let resp = super::super::handle_timer_peek(
            State(st.clone()),
            tenant(),
            None,
            Path(("hq".to_string(), "later".to_string())),
        )
        .await;
        let (status, text) = body_of(resp).await;
        assert_eq!(status, StatusCode::OK);
        let p: serde_json::Value = serde_json::from_str(&text).unwrap();
        assert_eq!(p["found"], true, "{text}");
        assert_eq!(p["producerSub"], "svc-h", "stamped from the JWT sub");
        assert_eq!(p["payload"], payload);

        let q: super::super::timers::TimerReadParams =
            serde_json::from_str(r#"{"mode":"count","prefix":"so"}"#).unwrap();
        let resp = super::super::handle_timers_list(
            State(st.clone()),
            tenant(),
            None,
            Path("hq".to_string()),
            Query(q),
        )
        .await;
        let (status, text) = body_of(resp).await;
        assert_eq!((status, text.as_str()), (StatusCode::OK, r#"{"count":1}"#));

        // ---- GET /api/v1/timers: every queue's timers in one read -----------
        let q: super::super::timers::TimersAllParams =
            serde_json::from_str(r#"{"perQueue":"1"}"#).unwrap();
        let resp =
            super::super::handle_timers_list_all(State(st.clone()), tenant(), None, Query(q)).await;
        let (status, text) = body_of(resp).await;
        assert_eq!(status, StatusCode::OK, "every timer: {text}");
        let all: serde_json::Value = serde_json::from_str(&text).unwrap();
        assert_eq!(
            (all["timers"].clone(), all["complete"].clone()),
            (2.into(), true.into()),
            "{text}"
        );
        let hq = &all["queues"][0];
        assert_eq!(all["queues"].as_array().map(Vec::len), Some(1), "{text}");
        assert_eq!(
            (
                hq["queue"].clone(),
                hq["count"].clone(),
                hq["truncated"].clone()
            ),
            ("hq".into(), 2.into(), true.into())
        );
        assert_eq!(
            hq["rows"].as_array().map(Vec::len),
            Some(1),
            "perQueue=1: {text}"
        );
        assert_eq!(hq["rows"][0]["timerKey"], "later", "the first row by key");
        assert_eq!(hq["rows"][0]["producerSub"], "svc-h");

        // ---- it fires on its own; the pop route sees the message ------------
        let mut fired = false;
        for _ in 0..500 {
            let resp = super::super::handle_timer_peek(
                State(st.clone()),
                tenant(),
                None,
                Path(("hq".to_string(), "soon".to_string())),
            )
            .await;
            let (_, text) = body_of(resp).await;
            if text.contains("\"found\":false") {
                fired = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(fired, "the due timer never fired");
        let p: super::super::PopParams = serde_json::from_str("{}").expect("PopParams");
        let resp = super::super::handle_pop(
            State(st.clone()),
            tenant(),
            None,
            Path("hq".to_string()),
            Query(p),
        )
        .await;
        let (status, text) = body_of(resp).await;
        assert_eq!(status, StatusCode::OK, "pop: {text}");
        let pop: serde_json::Value = serde_json::from_str(&text).unwrap();
        let msgs = pop["messages"].as_array().expect("messages");
        assert_eq!(msgs.len(), 1, "only the due one fired: {text}");
        assert_eq!(msgs[0]["id"], soon_mid.as_str());
        assert_eq!(msgs[0]["transactionId"], "tx-soon");
        assert_eq!(msgs[0]["data"]["hello"], "raft");

        // ---- DELETE: cancel the pending one, then `absent` ------------------
        let resp = super::super::handle_timer_cancel(
            State(st.clone()),
            tenant(),
            None,
            Path(("hq".to_string(), "later".to_string())),
            Query(HashMap::new()),
        )
        .await;
        let (status, text) = body_of(resp).await;
        assert_eq!(status, StatusCode::OK);
        let c: serde_json::Value = serde_json::from_str(&text).unwrap();
        assert_eq!(c["status"], "cancelled", "{text}");
        let mut qp = HashMap::new();
        qp.insert("txn".to_string(), "tx-later".to_string());
        let resp = super::super::handle_timer_cancel(
            State(st.clone()),
            tenant(),
            None,
            Path(("hq".to_string(), "later".to_string())),
            Query(qp),
        )
        .await;
        let (_, text) = body_of(resp).await;
        let c: serde_json::Value = serde_json::from_str(&text).unwrap();
        assert_eq!(
            (c["ok"].clone(), c["status"].clone()),
            (false.into(), "absent".into())
        );
        assert_eq!(
            c["txn"], "tx-later",
            "the expected txn is echoed (025 §4.4)"
        );

        // ---- a bad call: the SP's 400, nothing scheduled --------------------
        let bad = format!(
            r#"[{{"op":"schedule","queue":"hq","timerKey":"x","delayMs":5,"payload":"{payload}"}}]"#
        );
        let resp = super::super::handle_timers_batch(
            State(st.clone()),
            Extension(AuthedSub(None)),
            tenant(),
            None,
            Bytes::from(bad),
        )
        .await;
        let (status, text) = body_of(resp).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{text}");
        assert!(text.contains("timers_bad_request"), "{text}");
        assert!(text.contains("txn is required"), "{text}");

        // ---- the payload `hi`, which is not JSON: a reason of its own -------
        let raw = serde_json::json!([{"op": "schedule", "queue": "hq", "timerKey": "x",
                                      "delayMs": 5, "txn": "tx-x", "payload": "aGk="}]);
        let resp = super::super::handle_timers_batch(
            State(st.clone()),
            Extension(AuthedSub(None)),
            tenant(),
            None,
            Bytes::from(raw.to_string()),
        )
        .await;
        let (status, text) = body_of(resp).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{text}");
        let says: serde_json::Value = serde_json::from_str(&text).unwrap();
        assert_eq!(says["error"], "timers_bad_request", "{text}");
        assert_eq!(says["reason"], "timers_payload_not_json", "{text}");

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// PLAN_RAFT.md WP-2.2: the KV routes, through the REAL handlers, answered
    /// by the REAL state machine. The builder hook is not registered in the
    /// unit-test binary (the seam tests above keep the stub), so the facade is
    /// swapped into a raft `AppState` by hand. Every answer here is the wire
    /// answer a client gets for the same call.
    #[tokio::test(flavor = "multi_thread", worker_threads = 3)]
    async fn kv_routes_are_served_by_the_state_machine_in_raft_mode() {
        use std::collections::HashMap;

        use crate::rsm::facade::real::RaftFacade;
        use crate::rsm::facade::RsmBuildCtx;

        std::env::set_var("QUEEN_RAFT_MAP_BYTES", (256usize << 20).to_string());
        let dir = std::env::temp_dir().join(format!("queen-raft-kv-routes-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let facade = Arc::new(
            RaftFacade::open(&RsmBuildCtx {
                data_dir: dir.display().to_string(),
                notifier: crate::notify::Notifier::new(false),
                disk_high_pct: 85.0,
                disk_low_pct: 80.0,
            })
            .expect("open the facade"),
        );
        let mut s = Arc::try_unwrap(raft_state())
            .ok()
            .expect("a fresh raft state has one owner");
        s.rsm = facade.clone();
        let st = Arc::new(s);
        let t = || Extension(Tenant::default_tenant());
        let q = || Query(HashMap::<String, String>::new());
        let path = |k: &str| Path(("orders".to_string(), k.to_string()));

        // PUT /api/v1/kv/:ns/*key — a key with slashes.
        let (status, text) = body_of(
            super::super::handle_kv_put(
                State(st.clone()),
                t(),
                None,
                path("order/9f1/items"),
                q(),
                Bytes::from_static(br#"{"value":{"n":1},"ttlSeconds":60}"#),
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{text}");
        let put: serde_json::Value = serde_json::from_str(&text).unwrap();
        assert_eq!(put["applied"], true, "{text}");
        let v = put["version"].as_u64().expect("version");

        // GET: the element, and the ETag of its version.
        let resp =
            super::super::handle_kv_get(State(st.clone()), t(), None, path("order/9f1/items"), q())
                .await;
        let etag = resp
            .headers()
            .get(axum::http::header::ETAG)
            .map(|h| h.to_str().unwrap().to_string());
        let (status, text) = body_of(resp).await;
        assert_eq!(status, StatusCode::OK, "{text}");
        assert_eq!(etag.as_deref(), Some(format!("\"{v}\"").as_str()));
        let got: serde_json::Value = serde_json::from_str(&text).unwrap();
        assert_eq!(got["found"], true);
        assert_eq!(got["value"], serde_json::json!({"n":1}));

        // A miss is 200 with found:false and no ETag.
        let resp =
            super::super::handle_kv_get(State(st.clone()), t(), None, path("nope"), q()).await;
        assert!(resp.headers().get(axum::http::header::ETAG).is_none());
        let (status, text) = body_of(resp).await;
        assert_eq!(
            (status, text.contains("\"found\":false")),
            (StatusCode::OK, true),
            "{text}"
        );

        // POST /api/v1/kv: the batch envelope, a CAS loser answered 200.
        let body = format!(
            r#"{{"operations":[
                {{"op":"put","ns":"orders","key":"order/9f1/items","value":2,"ttlSeconds":60,"expect":{}}},
                {{"op":"incr","ns":"ctr","key":"hits","delta":1,"forever":true}},
                {{"op":"getPrefix","ns":"orders","prefix":"order/"}}
            ]}}"#,
            v + 1000
        );
        let (status, text) = body_of(
            super::super::handle_kv_batch(State(st.clone()), t(), None, Bytes::from(body)).await,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{text}");
        let b: serde_json::Value = serde_json::from_str(&text).unwrap();
        let r = b["results"].as_array().expect("results");
        assert_eq!(r[0]["applied"], false);
        assert_eq!(r[0]["reason"], "version");
        assert_eq!(r[0]["value"], serde_json::json!({"n":1}));
        assert_eq!(r[1]["value"], 1);
        assert_eq!(r[2]["rows"][0]["key"], "order/9f1/items");

        // 024's shape refusal: 400 with the stable reason.
        let (status, text) = body_of(
            super::super::handle_kv_batch(
                State(st.clone()),
                t(),
                None,
                Bytes::from_static(br#"[{"op":"put","ns":"orders","key":"k","value":1}]"#),
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{text}");
        assert!(text.contains("\"error\":\"kv_bad_request\""), "{text}");
        assert!(text.contains("kv_expiry_not_specified"), "{text}");

        // A lost `required` precondition: 200, ok:false, the DETAIL's fields.
        let (status, text) = body_of(
            super::super::handle_kv_batch(
                State(st.clone()),
                t(),
                None,
                Bytes::from_static(
                    br#"[{"op":"putIfAbsent","ns":"orders","key":"order/9f1/items","value":0,"forever":true,"required":true}]"#,
                ),
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{text}");
        let p: serde_json::Value = serde_json::from_str(&text).unwrap();
        assert_eq!(p["ok"], false);
        assert_eq!(p["reason"], "kv_precondition");
        assert_eq!(p["failedIndex"], 0);
        assert_eq!(p["kvReason"], "exists");
        assert_eq!(p["version"].as_u64(), Some(v));

        // The console reads.
        let (status, text) =
            body_of(super::super::handle_kv_namespaces(State(st.clone()), t(), q()).await).await;
        assert_eq!(status, StatusCode::OK, "{text}");
        let ns: serde_json::Value = serde_json::from_str(&text).unwrap();
        assert_eq!(
            ns,
            serde_json::json!({"namespaces":[
                {"namespace":"ctr","keys":1},{"namespace":"orders","keys":1}]})
        );
        let (status, text) = body_of(
            super::super::handle_kv_list(
                State(st.clone()),
                t(),
                q(),
                Bytes::from_static(br#"{"namespace":"orders","includeExpired":true}"#),
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{text}");
        let l: serde_json::Value = serde_json::from_str(&text).unwrap();
        assert_eq!(l["rows"][0]["key"], "order/9f1/items");
        assert_eq!(l["rows"][0]["expired"], false);
        assert!(l["rows"][0]["expiresAt"].as_str().unwrap().ends_with('Z'));

        // DELETE, then the key is gone.
        let (status, text) = body_of(
            super::super::handle_kv_delete(
                State(st.clone()),
                t(),
                None,
                path("order/9f1/items"),
                q(),
                Bytes::new(),
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{text}");
        assert!(text.contains("\"applied\":true"), "{text}");
        let (_, text) = body_of(
            super::super::handle_kv_get(State(st.clone()), t(), None, path("order/9f1/items"), q())
                .await,
        )
        .await;
        assert!(text.contains("\"found\":false"), "{text}");

        drop(st);
        if let Ok(f) = Arc::try_unwrap(facade) {
            f.shutdown().await;
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// `POST /api/v1/locks`, through the REAL handler and the REAL state
    /// machine: the envelope, the status rule (a held lock is a 200), the
    /// refusals by name, the series, and the claim the whole feature rests on
    /// — a permit is a KV row, so the KV routes show it and an operator
    /// breaks a stuck lock with a KV delete.
    #[tokio::test(flavor = "multi_thread", worker_threads = 3)]
    async fn the_locks_route_is_served_through_kv_in_raft_mode() {
        use std::collections::HashMap;

        use crate::metrics::{KvResult, LockOp};
        use crate::rsm::facade::real::RaftFacade;
        use crate::rsm::facade::RsmBuildCtx;

        std::env::set_var("QUEEN_RAFT_MAP_BYTES", (256usize << 20).to_string());
        let dir =
            std::env::temp_dir().join(format!("queen-raft-locks-route-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let facade = Arc::new(
            RaftFacade::open(&RsmBuildCtx {
                data_dir: dir.display().to_string(),
                notifier: crate::notify::Notifier::new(false),
                disk_high_pct: 85.0,
                disk_low_pct: 80.0,
            })
            .expect("open the facade"),
        );
        let mut s = Arc::try_unwrap(raft_state())
            .ok()
            .expect("a fresh raft state has one owner");
        s.rsm = facade.clone();
        let st = Arc::new(s);
        let t = || Extension(Tenant::default_tenant());
        let q = || Query(HashMap::<String, String>::new());
        let locks = |body: &str| {
            super::super::handle_locks_batch(State(st.clone()), t(), Bytes::from(body.to_string()))
        };
        let results = |text: &str| -> Vec<serde_json::Value> {
            let b: serde_json::Value = serde_json::from_str(text).expect("json");
            b["results"].as_array().expect("results").clone()
        };

        // Acquire, in the envelope and as a bare array.
        let (status, text) = body_of(
            locks(r#"{"operations":[{"op":"acquire","name":"daily-report","ttlSeconds":30,"owner":"a"}]}"#)
                .await,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{text}");
        let a = results(&text).remove(0);
        assert_eq!(a["acquired"], true, "{text}");
        let token = a["token"].as_u64().expect("a token");
        assert_eq!(a["guard"]["key"], "daily-report#0");

        // Held by somebody else: 200, with the verdict in the body.
        let (status, text) = body_of(
            locks(r#"[{"op":"acquire","name":"daily-report","ttlSeconds":30,"owner":"b"}]"#).await,
        )
        .await;
        assert_eq!(
            status,
            StatusCode::OK,
            "a held lock is not an error: {text}"
        );
        let b = results(&text).remove(0);
        assert_eq!(b["acquired"], false, "{text}");
        assert_eq!(b["reason"], "held");
        assert_eq!(b["holders"][0]["owner"], "a");

        // The series: one acquire applied, one rejected, no error.
        let m = &st.metrics.kvt;
        assert_eq!(m.lock_ops_total(LockOp::Acquire, KvResult::Applied), 1);
        assert_eq!(m.lock_ops_total(LockOp::Acquire, KvResult::Rejected), 1);
        assert_eq!(m.lock_ops_total(LockOp::Acquire, KvResult::Error), 0);

        // Refused by name, before anything is sent.
        for (body, reason) in [
            ("{", "locks_bad_body"),
            (r#"{"ops":[]}"#, "locks_bad_body"),
            (r#"[{"op":"acquire","name":"x"}]"#, "locks_ttl_required"),
            (
                r#"[{"op":"acquire","name":"a#b","ttlSeconds":1}]"#,
                "locks_bad_name",
            ),
            (r#"[{"op":"release","name":"x"}]"#, "locks_token_required"),
        ] {
            let (status, text) = body_of(locks(body).await).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{body}: {text}");
            assert!(text.contains("\"error\":\"locks_bad_request\""), "{text}");
            assert!(text.contains(reason), "{body}: {text}");
        }
        // An empty call is an empty answer.
        let (status, text) = body_of(locks("[]").await).await;
        assert_eq!(
            (status, text.as_str()),
            (StatusCode::OK, r#"{"results":[]}"#)
        );

        // The permit is a KV row: the console list of the lock namespace
        // shows it, at the version that is the token.
        let (status, text) = body_of(
            super::super::handle_kv_list(
                State(st.clone()),
                t(),
                q(),
                Bytes::from_static(br#"{"namespace":"queen-locks"}"#),
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{text}");
        let l: serde_json::Value = serde_json::from_str(&text).unwrap();
        assert_eq!(l["rows"].as_array().map(Vec::len), Some(1), "{text}");
        assert_eq!(l["rows"][0]["key"], "daily-report#0");
        assert_eq!(l["rows"][0]["value"], serde_json::json!({"owner":"a"}));
        assert_eq!(l["rows"][0]["version"].as_u64(), Some(token));

        // An operator breaks the lock with a KV delete; b takes it, and a's
        // release is told the permit is b's.
        let (status, text) = body_of(
            super::super::handle_kv_delete(
                State(st.clone()),
                t(),
                None,
                Path(("queen-locks".to_string(), "daily-report#0".to_string())),
                q(),
                Bytes::new(),
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{text}");
        assert!(text.contains("\"applied\":true"), "{text}");
        let (_, text) = body_of(
            locks(r#"[{"op":"acquire","name":"daily-report","ttlSeconds":30,"owner":"b"}]"#).await,
        )
        .await;
        let b = results(&text).remove(0);
        assert_eq!(b["acquired"], true, "{text}");
        assert!(b["token"].as_u64().unwrap() > token);
        let (_, text) = body_of(
            locks(&format!(
                r#"[{{"op":"release","name":"daily-report","token":{token}}},{{"op":"get","name":"gpu"}}]"#
            ))
            .await,
        )
        .await;
        let r = results(&text);
        assert_eq!(r[0]["released"], false, "{text}");
        assert_eq!(r[0]["holders"][0]["owner"], "b");
        assert_eq!(r[1]["held"], false, "{text}");

        // The operator's KV switch turns the locks off with the keys: a
        // permit is a KV row, and the ladder is KV's.
        st.switches.set_kv(false);
        let (status, text) = body_of(
            locks(r#"[{"op":"acquire","name":"other","ttlSeconds":30,"owner":"a"}]"#).await,
        )
        .await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{text}");
        let (status, _) = body_of(locks(r#"[{"op":"get","name":"other"}]"#).await).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        st.switches.set_kv(true);
        let (status, text) = body_of(locks(r#"[{"op":"get","name":"other"}]"#).await).await;
        assert_eq!(status, StatusCode::OK, "{text}");

        drop(st);
        if let Ok(f) = Arc::try_unwrap(facade) {
            f.shutdown().await;
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(feature = "server")]
    #[tokio::test]
    async fn phase2_fallback_serves_api_and_unknown_routes_are_404() {
        use crate::rsm::facade::real::RaftFacade;
        use crate::rsm::facade::{Rsm, RsmBuildCtx};

        std::env::set_var("QUEEN_RAFT_MAP_BYTES", (256usize << 20).to_string());
        let dir = std::env::temp_dir().join(format!(
            "queen-raft-phase2-fallback-{}-{}",
            std::process::id(),
            crate::util::uuidv7_bytes()[15]
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let facade = Arc::new(
            RaftFacade::open(&RsmBuildCtx {
                data_dir: dir.display().to_string(),
                notifier: crate::notify::Notifier::new(false),
                disk_high_pct: 85.0,
                disk_low_pct: 80.0,
            })
            .expect("open the facade"),
        );
        let rsm: Arc<dyn Rsm> = facade.clone();
        let st = super::build_raft_state_with(&raft_config(), Some(rsm)).expect("raft state");
        let resp = super::raft_fallback(
            State(st.clone()),
            Extension(Tenant::default_tenant()),
            None,
            axum::http::Method::GET,
            "/api/v1/does-not-exist".parse().unwrap(),
            axum::http::HeaderMap::new(),
            Bytes::new(),
        )
        .await;
        let (status, text) = body_of(resp).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{text}");
        assert!(text.contains("not found"), "fallback body: {text}");

        drop(st);
        if let Ok(f) = Arc::try_unwrap(facade) {
            f.shutdown().await;
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A list that lacks a sub-cluster says so in a header to every caller. The
    /// number is for a client of this node and for the operator, by the proxy's
    /// word: a request that came through a proxy without it shows less, and a
    /// mark that says anything else does too.
    #[cfg(feature = "server")]
    #[tokio::test]
    async fn a_list_says_in_its_headers_that_a_part_is_missing() {
        use axum::http::{HeaderMap, HeaderValue, Method};

        use crate::config::{PROXY_REQUEST_ID_HEADER, TENANT_HEADER, TENANT_VIEW_HEADER};
        use crate::rsm::facade::groups::GroupRouter;
        use crate::rsm::facade::Rsm;
        use crate::rsm::tests::parts::Part;

        let state = |second: Part| {
            let first = Part::answers(200, serde_json::json!({"queues": []}));
            let groups = vec![Arc::new(first) as Arc<dyn Rsm>, Arc::new(second)];
            let router = GroupRouter::with_namespaces(groups, 1, Default::default());
            super::build_raft_state_with(&raft_config(), Some(Arc::new(router))).expect("state")
        };
        let get = |st: Arc<AppState>, uri: &'static str, headers: HeaderMap| async move {
            let tenant = Extension(Tenant::default_tenant());
            let uri = uri.parse().unwrap();
            let (state, body) = (State(st), Bytes::new());
            super::raft_fallback(state, tenant, None, Method::GET, uri, headers, body).await
        };
        let with = |headers: &[(&'static str, &'static str)]| -> HeaderMap {
            let one = |(k, v): &(&'static str, &'static str)| {
                (k.parse().unwrap(), HeaderValue::from_static(v))
            };
            headers.iter().map(one).collect()
        };
        const LIST: &str = "/api/v1/resources/queues";
        const PROGRAMS: &str = "/api/v1/resources/queues?stats=cached";

        let down = state(Part::down());
        let (tenant, id) = ((TENANT_HEADER, "acme"), (PROXY_REQUEST_ID_HEADER, "7f"));
        for (headers, sees) in [
            (with(&[]), true),
            (with(&[tenant, id, (TENANT_VIEW_HEADER, "0")]), true),
            (with(&[tenant, id, (TENANT_VIEW_HEADER, "1")]), false),
            (with(&[tenant, id, (TENANT_VIEW_HEADER, "")]), false),
            (with(&[(TENANT_VIEW_HEADER, "operator")]), false),
            (with(&[tenant]), false),
            (with(&[id]), false),
        ] {
            for (uri, status) in [(LIST, 200), (PROGRAMS, 503)] {
                let resp = get(down.clone(), uri, headers.clone()).await;
                let got = resp.headers().clone();
                let (s, body) = body_of(resp).await;
                assert_eq!(s, status, "{uri} {headers:?}: {body}");
                assert_eq!(got["x-queen-incomplete"], "true", "{uri} {headers:?}");
                let number = got.get("x-queen-sub-clusters-missing");
                let want = sees.then(|| HeaderValue::from_static("1"));
                assert_eq!(number, want.as_ref(), "{uri} {headers:?}");
                let named = body.contains("subClustersMissing");
                assert_eq!(named, sees, "{uri} {headers:?}: {body}");
                let again = got.get(axum::http::header::RETRY_AFTER);
                assert_eq!(again.is_some(), status == 503, "{uri}: {got:?}");
            }
        }
        // Nothing is missing.
        let whole = state(Part::answers(200, serde_json::json!({"queues": []})));
        for uri in [LIST, PROGRAMS] {
            let resp = get(whole.clone(), uri, with(&[])).await;
            assert_eq!(resp.status(), 200, "{uri}");
            let ours = |k: &axum::http::HeaderName| {
                k.as_str().contains("incomplete") || k.as_str().contains("missing")
            };
            assert!(!resp.headers().keys().any(ours), "{:?}", resp.headers());
        }
    }

    /// The health score through the whole router: a request the proxy marked
    /// as not the cell's operator's (`TENANT_VIEW_HEADER`) gets the score
    /// without node details, whatever its query asks; an unmarked one gets
    /// every node.
    #[cfg(all(feature = "server", feature = "kafka"))]
    #[tokio::test(flavor = "multi_thread", worker_threads = 3)]
    async fn the_health_score_leaves_the_nodes_out_for_a_caller_the_proxy_marked() {
        use axum::http::{Method, Request};
        use serde_json::Value;
        use tower::ServiceExt;

        use crate::rsm::facade::real::RaftFacade;
        use crate::rsm::facade::{Rsm, RsmBuildCtx};

        async fn health(router: &axum::Router, path: &str, marked: bool) -> Value {
            let mut req = Request::builder().method(Method::GET).uri(path);
            if marked {
                req = req.header(crate::config::TENANT_VIEW_HEADER, "1");
            }
            let req = req.body(axum::body::Body::empty()).expect("request");
            let (status, text) = body_of(router.clone().oneshot(req).await.expect("answer")).await;
            assert_eq!(status, StatusCode::OK, "{text}");
            serde_json::from_str(&text).expect("json")
        }

        std::env::set_var("QUEEN_RAFT_MAP_BYTES", (256usize << 20).to_string());
        let dir = std::env::temp_dir().join(format!(
            "queen-raft-health-view-{}-{}",
            std::process::id(),
            crate::util::uuidv7_bytes()[15]
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let facade = Arc::new(
            RaftFacade::open(&RsmBuildCtx {
                data_dir: dir.display().to_string(),
                notifier: crate::notify::Notifier::new(false),
                disk_high_pct: 85.0,
                disk_low_pct: 80.0,
            })
            .expect("open the facade"),
        );
        let rsm: Arc<dyn Rsm> = facade.clone();
        let st = super::build_raft_state_with(&raft_config(), Some(rsm)).expect("raft state");
        let auth = crate::auth::Authenticator::new(crate::config::AuthConfig {
            enabled: false,
            report_only: false,
            algorithm: "HS256".into(),
            secret: String::new(),
            public_key: String::new(),
            jwks_url: String::new(),
            jwks_refresh_interval_seconds: 3600,
            jwks_request_timeout_ms: 5000,
            issuer: String::new(),
            audience: String::new(),
            clock_skew_seconds: 30,
            skip_paths: Vec::new(),
            roles_claim: "role".into(),
            roles_array_claim: "roles".into(),
            role_admin: "admin".into(),
            role_read_write: "read-write".into(),
            role_read_only: "read-only".into(),
            role_write_only: "write-only".into(),
        });
        let router = super::build_raft_router(st.clone(), auth, false);

        let op = health(&router, "/api/v1/status/health", false).await;
        assert_eq!(op["view"], "operator", "{op}");
        assert!(
            op["nodes"].as_array().is_some_and(|n| !n.is_empty()),
            "{op}"
        );
        assert!(op.get("answeredBy").is_some(), "{op}");

        let t = health(&router, "/api/v1/status/health", true).await;
        assert_eq!(t["view"], "tenant", "{t}");
        assert_eq!(t["score"], op["score"], "{t}");
        for k in ["nodes", "leaderId", "answeredBy", "ackRowsMissing"] {
            assert!(t.get(k).is_none(), "{k}: {t}");
        }
        assert!(!t.to_string().contains("hostname"), "{t}");
        // The caller's own query cannot ask for the nodes back.
        let t2 = health(&router, "/api/v1/status/health?view=operator", true).await;
        assert_eq!(t2["view"], "tenant", "{t2}");

        drop(router);
        drop(st);
        if let Ok(f) = Arc::try_unwrap(facade) {
            f.shutdown().await;
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A queue whose name has to be encoded in a path (`laravel:default`, a
    /// space, a slash) is one queue on every route: the push files it under
    /// the name in its body, and the depth read (the Laravel supervisor's
    /// scaling input), the resource view, the sizes, the status read, the pop
    /// and the delete all reach it through the encoded segment, as
    /// `rawurlencode` and `encodeURIComponent` write it. Through the whole
    /// router, the way a client reaches it. The embedded API's delete hands
    /// the handler the plain name and reaches the same queue.
    #[cfg(all(feature = "server", feature = "kafka"))]
    #[tokio::test(flavor = "multi_thread", worker_threads = 3)]
    async fn an_encoded_queue_name_reaches_its_queue_on_every_path_route() {
        use axum::http::{Method, Request};
        use serde_json::{json, Value};
        use tower::ServiceExt;

        use crate::rsm::facade::real::RaftFacade;
        use crate::rsm::facade::{Rsm, RsmBuildCtx};

        async fn call(
            router: &axum::Router,
            method: Method,
            path: &str,
            body: Option<Value>,
        ) -> (StatusCode, Value) {
            let req = Request::builder()
                .method(method)
                .uri(path)
                .header("content-type", "application/json")
                .body(axum::body::Body::from(
                    body.map(|b| b.to_string()).unwrap_or_default(),
                ))
                .expect("request");
            let (status, text) = body_of(router.clone().oneshot(req).await.expect("answer")).await;
            (status, serde_json::from_str(&text).unwrap_or(Value::Null))
        }
        // A write is answered before the store commit a fresh read sees (the
        // commit cadence): read until the queue is there, briefly.
        async fn get(router: &axum::Router, path: &str) -> (StatusCode, Value) {
            for _ in 0..400 {
                let (s, v) = call(router, Method::GET, path, None).await;
                if s != StatusCode::NOT_FOUND {
                    return (s, v);
                }
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
            call(router, Method::GET, path, None).await
        }

        std::env::set_var("QUEEN_RAFT_MAP_BYTES", (256usize << 20).to_string());
        let dir = std::env::temp_dir().join(format!(
            "queen-raft-encoded-names-{}-{}",
            std::process::id(),
            crate::util::uuidv7_bytes()[15]
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let facade = Arc::new(
            RaftFacade::open(&RsmBuildCtx {
                data_dir: dir.display().to_string(),
                notifier: crate::notify::Notifier::new(false),
                disk_high_pct: 85.0,
                disk_low_pct: 80.0,
            })
            .expect("open the facade"),
        );
        let rsm: Arc<dyn Rsm> = facade.clone();
        let st = super::build_raft_state_with(&raft_config(), Some(rsm)).expect("raft state");
        let auth = crate::auth::Authenticator::new(crate::config::AuthConfig {
            enabled: false,
            report_only: false,
            algorithm: "HS256".into(),
            secret: String::new(),
            public_key: String::new(),
            jwks_url: String::new(),
            jwks_refresh_interval_seconds: 3600,
            jwks_request_timeout_ms: 5000,
            issuer: String::new(),
            audience: String::new(),
            clock_skew_seconds: 30,
            skip_paths: Vec::new(),
            roles_claim: "role".into(),
            roles_array_claim: "roles".into(),
            role_admin: "admin".into(),
            role_read_write: "read-write".into(),
            role_read_only: "read-only".into(),
            role_write_only: "write-only".into(),
        });
        let router = super::build_raft_router(st.clone(), auth, false);
        let push = |name: &str| {
            let items: Vec<Value> = (0..3)
                .map(|n| json!({"queue": name, "payload": {"n": n}}))
                .collect();
            json!({ "items": items })
        };

        for (name, seg) in [
            ("laravel:default", "laravel%3Adefault"),
            ("jobs/eu west", "jobs%2Feu%20west"),
        ] {
            let (s, v) = call(&router, Method::POST, "/api/v1/push", Some(push(name))).await;
            assert_eq!(s, StatusCode::CREATED, "{name}: push {v}");

            let (s, v) = get(&router, &format!("/api/v1/resources/queues/{seg}/depth")).await;
            assert_eq!(s, StatusCode::OK, "{name}: depth {v}");
            assert_eq!(v["queue"], name, "{v}");
            assert_eq!(v["pending"], 3, "{name}: depth {v}");

            let (s, v) = get(&router, &format!("/api/v1/resources/queues/{seg}")).await;
            assert_eq!(s, StatusCode::OK, "{name}: resource view {v}");
            assert_eq!(v["name"], name, "{v}");
            assert_eq!(v["totals"]["total"], 3, "{name}: resource view {v}");

            let (s, v) = get(&router, &format!("/api/v1/resources/queues/{seg}/sizes")).await;
            assert_eq!(s, StatusCode::OK, "{name}: sizes {v}");
            assert_eq!(v["queue"], name, "{v}");

            let (s, v) = get(&router, &format!("/api/v1/status/queues/{seg}")).await;
            assert_eq!(s, StatusCode::OK, "{name}: status {v}");
            assert_eq!(v["queue"]["name"], name, "{v}");

            let pop = format!("/api/v1/pop/queue/{seg}?batch=10&wait=false&autoAck=true");
            let (s, v) = call(&router, Method::GET, &pop, None).await;
            assert_eq!(s, StatusCode::OK, "{name}: pop {v}");
            assert_eq!(v["messages"].as_array().map(Vec::len), Some(3), "{v}");

            let path = format!("/api/v1/resources/queues/{seg}");
            let (s, v) = call(&router, Method::DELETE, &path, None).await;
            assert_eq!(s, StatusCode::OK, "{name}: delete {v}");
            assert_eq!(v["deleted"], true, "{name}: delete {v}");
            let depth = format!("/api/v1/resources/queues/{seg}/depth");
            let (s, v) = call(&router, Method::GET, &depth, None).await;
            assert_eq!(s, StatusCode::NOT_FOUND, "{name}: depth after delete {v}");
        }

        // The embedded API's delete: the handler is handed the plain name.
        let (s, v) = call(
            &router,
            Method::POST,
            "/api/v1/push",
            Some(push("jobs/eu west")),
        )
        .await;
        assert_eq!(s, StatusCode::CREATED, "push {v}");
        get(&router, "/api/v1/resources/queues/jobs%2Feu%20west").await;
        let resp = super::super::handle_delete_queue(
            State(st.clone()),
            Extension(Tenant::default_tenant()),
            Path("jobs/eu west".to_string()),
        )
        .await;
        let (status, text) = body_of(resp).await;
        assert_eq!(status, StatusCode::OK, "{text}");
        assert!(text.contains("\"deleted\":true"), "embedded delete: {text}");

        // The tenant-wide timer read names a queue as its timers were filed,
        // through the router (a GET on the batch route's path).
        let sched = json!({"operations": [{"op": "schedule", "queue": "laravel:default",
            "timerKey": "k", "delayMs": 600000, "txn": "tx-k", "payload": "e30="}]});
        let (s, v) = call(&router, Method::POST, "/api/v1/timers", Some(sched)).await;
        assert_eq!(s, StatusCode::OK, "schedule {v}");
        let (s, v) = call(&router, Method::GET, "/api/v1/timers?perQueue=5", None).await;
        assert_eq!(s, StatusCode::OK, "every timer {v}");
        assert_eq!(
            (v["timers"].clone(), v["complete"].clone()),
            (json!(1), json!(true)),
            "{v}"
        );
        assert_eq!(v["queues"][0]["queue"], "laravel:default", "{v}");
        assert_eq!(v["queues"][0]["rows"][0]["timerKey"], "k", "{v}");

        drop((router, st));
        if let Ok(f) = Arc::try_unwrap(facade) {
            f.shutdown().await;
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The reserved tenants (the embedded proxy's `...fffe`, which holds its
    /// tenants, users, API-key hashes, plans and usage; the broker-internal
    /// `...fffd`) are reachable only in-process by their owners, never over
    /// HTTP. Two defences compose through the whole router, proven here with
    /// auth OFF (the weakest posture, the internal broker port) so nothing but
    /// the tenant rules can be doing the refusing:
    ///   * a request SCOPED to a reserved tenant (`x-queen-tenant`) is a 403
    ///     before any handler — it would otherwise read and write the proxy's
    ///     own state by name;
    ///   * a tenant purge or quota grant that NAMES a reserved tenant as its
    ///     target is a 403 at the facade — the target is in the query or body,
    ///     not the header, so the scope check above never sees it.
    /// A normal tenant is still purged and still takes a quota, so the guard is
    /// the reserved ids and nothing wider.
    #[cfg(feature = "server")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 3)]
    async fn the_reserved_tenants_are_unreachable_over_http() {
        use axum::http::{Method, Request};
        use serde_json::{json, Value};
        use tower::ServiceExt;

        use crate::rsm::facade::real::RaftFacade;
        use crate::rsm::facade::{Rsm, RsmBuildCtx};

        const PROXY: &str = crate::config::PROXY_SYSTEM_TENANT; // ...fffe
        const INTERNAL: &str = crate::config::SYSTEM_TENANT; // ...fffd
        const ACME: &str = "aabbccdd-1122-3344-5566-778899aabbcc";

        async fn call(
            router: &axum::Router,
            method: Method,
            path: &str,
            tenant_header: Option<&str>,
            body: Option<Value>,
        ) -> (StatusCode, Value) {
            let mut req = Request::builder()
                .method(method)
                .uri(path)
                .header("content-type", "application/json");
            if let Some(t) = tenant_header {
                req = req.header(crate::config::TENANT_HEADER, t);
            }
            let req = req
                .body(axum::body::Body::from(
                    body.map(|b| b.to_string()).unwrap_or_default(),
                ))
                .expect("request");
            let (status, text) = body_of(router.clone().oneshot(req).await.expect("answer")).await;
            (status, serde_json::from_str(&text).unwrap_or(Value::Null))
        }

        std::env::set_var("QUEEN_RAFT_MAP_BYTES", (256usize << 20).to_string());
        let dir = std::env::temp_dir().join(format!(
            "queen-raft-reserved-tenant-{}-{}",
            std::process::id(),
            crate::util::uuidv7_bytes()[15]
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let facade = Arc::new(
            RaftFacade::open(&RsmBuildCtx {
                data_dir: dir.display().to_string(),
                notifier: crate::notify::Notifier::new(false),
                disk_high_pct: 85.0,
                disk_low_pct: 80.0,
            })
            .expect("open the facade"),
        );
        let rsm: Arc<dyn Rsm> = facade.clone();
        let st = super::build_raft_state_with(&raft_config(), Some(rsm)).expect("raft state");
        let mut auth_cfg = crate::config::load().auth;
        auth_cfg.enabled = false;
        let auth = crate::auth::Authenticator::new(auth_cfg);
        // Tenancy ON so the header resolves to a tenant: the real posture of the
        // router that sits behind the proxy, where a leaked `x-queen-tenant`
        // would otherwise be honoured.
        let router = super::build_raft_router(st.clone(), auth, true);

        // (1) A request SCOPED to a reserved tenant: refused before any handler,
        // on a read as much as a write.
        for reserved in [PROXY, INTERNAL] {
            for (method, path, body) in [
                (Method::GET, "/api/v1/resources/queues".to_string(), None),
                (
                    Method::POST,
                    "/api/v1/kv".to_string(),
                    Some(json!({"ops":[{"op":"get","namespace":"px.keys","key":"#x"}]})),
                ),
            ] {
                let (s, v) = call(&router, method.clone(), &path, Some(reserved), body).await;
                assert_eq!(
                    s,
                    StatusCode::FORBIDDEN,
                    "{method} {path} as {reserved}: {v}"
                );
                assert_eq!(
                    v["code"], "reserved_tenant",
                    "{method} {path} as {reserved}: {v}"
                );
            }
        }

        // (2) A purge or a quota grant that NAMES a reserved tenant as its
        // target (query or body), the request itself scoped to the default
        // tenant: refused at the facade.
        for reserved in [PROXY, INTERNAL] {
            let (s, v) = call(
                &router,
                Method::DELETE,
                &format!("/api/v1/resources/tenant?tenant={reserved}"),
                None,
                None,
            )
            .await;
            assert_eq!(s, StatusCode::FORBIDDEN, "purge target {reserved}: {v}");
            assert_eq!(v["code"], "reserved_tenant", "purge target {reserved}: {v}");

            let (s, v) = call(
                &router,
                Method::POST,
                "/api/v1/resources/quota",
                None,
                Some(json!({"tenant": reserved, "kind": "kv", "maxRows": 1})),
            )
            .await;
            assert_eq!(s, StatusCode::FORBIDDEN, "quota target {reserved}: {v}");
            assert_eq!(v["code"], "reserved_tenant", "quota target {reserved}: {v}");
        }

        // The same target in the body of the purge (not only the query): still
        // refused, so neither spelling of the target slips past.
        let (s, v) = call(
            &router,
            Method::DELETE,
            "/api/v1/resources/tenant",
            None,
            Some(json!({"tenant": PROXY})),
        )
        .await;
        assert_eq!(s, StatusCode::FORBIDDEN, "purge body target: {v}");
        assert_eq!(v["code"], "reserved_tenant", "purge body target: {v}");

        // (3) A NORMAL tenant is untouched: the purge runs (nothing there, so a
        // clean done) and the quota is accepted. The guard is the reserved ids,
        // not every tenant that is not the default.
        let (s, v) = call(
            &router,
            Method::DELETE,
            &format!("/api/v1/resources/tenant?tenant={ACME}"),
            None,
            None,
        )
        .await;
        assert_eq!(s, StatusCode::OK, "purge normal tenant: {v}");
        assert_eq!(v["success"], true, "purge normal tenant: {v}");

        let (s, v) = call(
            &router,
            Method::POST,
            "/api/v1/resources/quota",
            None,
            Some(json!({"tenant": ACME, "kind": "kv", "maxRows": 10})),
        )
        .await;
        assert_eq!(s, StatusCode::OK, "quota normal tenant: {v}");
        assert_eq!(v["success"], true, "quota normal tenant: {v}");

        drop((router, st));
        if let Ok(f) = Arc::try_unwrap(facade) {
            f.shutdown().await;
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The decision of a pop's wait under the memory guard: only a pop that
    /// asked to wait, only at the hard level.
    #[test]
    fn a_pop_skips_its_wait_only_at_the_hard_level() {
        use crate::memguard::{LEVEL_HARD, LEVEL_OK, LEVEL_SOFT};
        assert!(super::pop_skips_wait(LEVEL_HARD, true));
        assert!(!super::pop_skips_wait(LEVEL_HARD, false));
        assert!(!super::pop_skips_wait(LEVEL_SOFT, true));
        assert!(!super::pop_skips_wait(LEVEL_OK, true));
        assert!(!super::pop_skips_wait(LEVEL_OK, false));
    }

    /// A follower forwards a waiting pop as the same pop without its wait;
    /// anything that does not ask to wait is not rewritten; and a pop that
    /// asks to wait in a spelling the rewrite does not catch is told apart,
    /// so it is never forwarded with its wait.
    #[cfg(feature = "server")]
    #[test]
    fn a_follower_forwards_a_waiting_pop_without_its_wait() {
        use super::PopWait;
        use axum::http::{Method, Uri};
        let rw = |m: Method, u: &str| super::pop_without_wait(&m, &u.parse::<Uri>().unwrap());
        let without = |u: &str| PopWait::Without(u.parse::<Uri>().unwrap());
        assert_eq!(
            rw(Method::GET, "/api/v1/pop/queue/q?wait=true&timeout=30000"),
            without("/api/v1/pop/queue/q?wait=false&timeout=30000")
        );
        assert_eq!(
            rw(
                Method::GET,
                "/api/v1/pop/queue/q/partition/p?consumerGroup=g&wait=true"
            ),
            without("/api/v1/pop/queue/q/partition/p?consumerGroup=g&wait=false")
        );
        assert_eq!(
            rw(Method::GET, "/api/v1/pop?namespace=n&wait=true"),
            without("/api/v1/pop?namespace=n&wait=false")
        );
        for (m, u) in [
            (Method::GET, "/api/v1/pop/queue/q?wait=false"),
            (Method::GET, "/api/v1/pop/queue/q"),
            (Method::GET, "/api/v1/pop/queue/q?await=true"),
            (Method::POST, "/api/v1/pop/queue/q?wait=true"),
            (Method::GET, "/api/v1/popular?wait=true"),
            (Method::GET, "/api/v1/messages?wait=true"),
            // The handlers refuse these queries: nothing parks.
            (Method::GET, "/api/v1/pop/queue/q?wait=yes"),
            (Method::GET, "/api/v1/pop/queue/q?wait=true&wait=true"),
        ] {
            assert_eq!(rw(m.clone(), u), PopWait::NotAsked, "{m} {u}");
        }
        // The handlers read these as `wait=true`; the text does not say so.
        for u in [
            "/api/v1/pop/queue/q?wait=%74rue",
            "/api/v1/pop/queue/q?w%61it=true&timeout=30000",
            "/api/v1/pop?namespace=n&wait=tru%65",
        ] {
            assert_eq!(rw(Method::GET, u), PopWait::Unrewritable, "{u}");
        }
    }

    /// The memory guard at the HTTP edge, at each level. A write that grows
    /// the stored state is refused at the hard level only, with `429
    /// overloaded` and `Retry-After` (it was `503 memory_pressure`). A heavy
    /// read is served at every level: from the soft level one at a time, and
    /// one that waits too long for its turn answers 429 (they were all
    /// refused from the soft level). What drains memory is never touched.
    #[cfg(feature = "server")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 3)]
    async fn the_memory_guard_refuses_growth_with_429_and_serves_heavy_reads_one_at_a_time() {
        use std::sync::atomic::{AtomicU8, AtomicUsize, Ordering};
        use std::time::Duration;

        use axum::body::Body;
        use axum::http::Request;
        use axum::routing::{get, post};
        use tower::ServiceExt;

        use crate::memguard::{LEVEL_HARD, LEVEL_OK, LEVEL_SOFT};

        let level = Arc::new(AtomicU8::new(LEVEL_OK));
        // A heavy read that takes 150 ms, counting how many run at once.
        let running = Arc::new(AtomicUsize::new(0));
        let most = Arc::new(AtomicUsize::new(0));
        let (r, m) = (running.clone(), most.clone());
        let page = move || {
            let (r, m) = (r.clone(), m.clone());
            async move {
                let now = r.fetch_add(1, Ordering::SeqCst) + 1;
                m.fetch_max(now, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(150)).await;
                r.fetch_sub(1, Ordering::SeqCst);
                "page"
            }
        };
        let l = level.clone();
        let app = axum::Router::new()
            .route("/api/v1/messages", get(page))
            .route("/api/v1/push", post(|| async { "queued" }))
            .route("/api/v1/ack", post(|| async { "acked" }))
            .layer(axum::middleware::from_fn(move |req, next| {
                super::memory_guard_at(l.load(Ordering::SeqCst), req, next)
            }));
        let call = |method: &str, path: &str| {
            let app = app.clone();
            let req = Request::builder()
                .method(method)
                .uri(path)
                .body(Body::empty())
                .unwrap();
            async move { app.oneshot(req).await.unwrap() }
        };

        // No pressure: everything is served, heavy reads side by side.
        assert_eq!(call("POST", "/api/v1/push").await.status(), StatusCode::OK);
        let (a, b) = tokio::join!(
            call("GET", "/api/v1/messages"),
            call("GET", "/api/v1/messages")
        );
        assert_eq!((a.status(), b.status()), (StatusCode::OK, StatusCode::OK));
        assert_eq!(
            most.swap(0, Ordering::SeqCst),
            2,
            "side by side below the soft level"
        );

        // The soft level: writes go on; heavy reads are SERVED, one at a time.
        level.store(LEVEL_SOFT, Ordering::SeqCst);
        assert_eq!(call("POST", "/api/v1/push").await.status(), StatusCode::OK);
        let (a, b, c) = tokio::join!(
            call("GET", "/api/v1/messages"),
            call("GET", "/api/v1/messages"),
            call("GET", "/api/v1/messages")
        );
        for resp in [&a, &b, &c] {
            assert_eq!(
                resp.status(),
                StatusCode::OK,
                "a heavy read at the soft level is served"
            );
        }
        assert_eq!(
            most.swap(0, Ordering::SeqCst),
            1,
            "one at a time from the soft level"
        );

        // The hard level: a write that grows the state is 429 with Retry-After;
        // an ack is served; a heavy read still gets its turn.
        level.store(LEVEL_HARD, Ordering::SeqCst);
        let refused = call("POST", "/api/v1/push").await;
        assert_eq!(refused.status(), StatusCode::TOO_MANY_REQUESTS);
        let after = refused
            .headers()
            .get(axum::http::header::RETRY_AFTER)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.parse::<u64>().ok())
            .expect("Retry-After");
        assert!((1..=5).contains(&after), "{after}");
        let body = axum::body::to_bytes(refused.into_body(), 4096)
            .await
            .unwrap();
        assert!(
            String::from_utf8_lossy(&body).contains("\"code\":\"overloaded\""),
            "{}",
            String::from_utf8_lossy(&body)
        );
        assert_eq!(call("POST", "/api/v1/ack").await.status(), StatusCode::OK);
        assert_eq!(
            call("GET", "/api/v1/messages").await.status(),
            StatusCode::OK
        );

        // A heavy read that cannot get its turn within the wait is 429, not
        // held: the turn is taken for longer than HEAVY_READ_WAIT here.
        let turn = crate::memguard::pressure_reads()
            .clone()
            .acquire_owned()
            .await
            .unwrap();
        let t = std::time::Instant::now();
        let late = call("GET", "/api/v1/messages").await;
        assert_eq!(late.status(), StatusCode::TOO_MANY_REQUESTS);
        assert!(t.elapsed() >= crate::memguard::HEAVY_READ_WAIT);
        drop(turn);
        assert_eq!(
            call("GET", "/api/v1/messages").await.status(),
            StatusCode::OK
        );
    }

    /// The guard judges the route that answers, however its letters are
    /// spelled. A name keeps the escapes it needs, and the query stays as it
    /// came.
    #[cfg(feature = "server")]
    #[tokio::test]
    async fn every_layer_reads_one_spelling_of_a_path() {
        use axum::http::{Method, StatusCode, Uri};
        use tower::ServiceExt;

        let app = axum::Router::new()
            .fallback(|uri: Uri| async move { uri.to_string() })
            .layer(axum::middleware::from_fn(|req, next| {
                super::memory_guard_at(crate::memguard::LEVEL_HARD, req, next)
            }))
            .layer(axum::middleware::from_fn(super::one_spelling));
        let call = |method: Method, uri: &'static str| {
            let app = app.clone();
            async move {
                let req = axum::http::Request::builder().method(method).uri(uri);
                let req = req.body(axum::body::Body::empty()).expect("request");
                let resp = app.oneshot(req).await.expect("answer");
                let status = resp.status();
                let body = axum::body::to_bytes(resp.into_body(), 1 << 16).await;
                (status, body.expect("body"))
            }
        };
        for push in ["/api/v1/push", "/api/v1/%70ush"] {
            let (status, _) = call(Method::POST, push).await;
            assert_eq!(status, StatusCode::TOO_MANY_REQUESTS, "{push}");
        }
        let (status, seen) = call(Method::POST, "/api/v1/%61ck/a%2Fb%2571?q=%71").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(seen, "/api/v1/ack/a%2Fb%2571?q=%71");
    }

    /// Every HTTP pop shape (queue, pinned partition, namespace discovery;
    /// with and without a consumer group), through the real handlers over a
    /// real `RaftFacade` whose memory level is the test's (the write gate's
    /// probe, as the write-gate tests set it). At the hard level a pop that
    /// asks to wait does not: nothing found is a 429 with `Retry-After`, at
    /// once; messages are answered as always. A pop that did not ask to wait,
    /// and every pop below the hard level, is served as before.
    #[tokio::test(flavor = "multi_thread", worker_threads = 3)]
    async fn at_the_hard_level_a_waiting_pop_answers_at_once() {
        use std::sync::atomic::{AtomicU8, Ordering};
        use std::time::{Duration, Instant};

        use crate::memguard::{LEVEL_HARD, LEVEL_SOFT};
        use crate::rsm::facade::{ApiReq, Deadline, PushReq, ReqCtx};

        let cfg = raft_config();
        let dir = std::env::temp_dir().join(format!(
            "queen-raft-pop-hard-{}-{}",
            std::process::id(),
            crate::util::uuidv7_bytes()[15]
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::env::set_var("QUEEN_RAFT_MAP_BYTES", (256usize << 20).to_string());
        let facade = crate::rsm::facade::real::RaftFacade::open_with(
            &crate::rsm::facade::RsmBuildCtx {
                data_dir: dir.display().to_string(),
                notifier: crate::notify::Notifier::new(false),
                disk_high_pct: 100.0,
                disk_low_pct: 100.0,
            },
            crate::rsm::batcher::BatcherConfig::from_env(),
        )
        .expect("open facade");
        let level = Arc::new(AtomicU8::new(LEVEL_HARD));
        let l = level.clone();
        facade
            .write_gate_for_test()
            .set_memory_probe(Arc::new(move || l.load(Ordering::SeqCst)));
        let rsm: Arc<dyn crate::rsm::facade::Rsm> = Arc::new(facade);
        let st = super::build_raft_state_with(&cfg, Some(rsm.clone())).expect("raft state");
        let ctx = || {
            ReqCtx::new(
                crate::config::DEFAULT_TENANT,
                Deadline::after(Duration::from_secs(20)),
            )
        };

        // Two queues: "full" (one message, namespace "fullns") and "empty"
        // (none, namespace "emptyns"), each with its partition "p1". Written
        // at the OK level: the hard level refuses new data.
        level.store(crate::memguard::LEVEL_OK, Ordering::SeqCst);
        for (q, ns) in [("full", "fullns"), ("empty", "emptyns")] {
            let body = format!(r#"{{"queue":"{q}","namespace":"{ns}"}}"#).into_bytes();
            let out = rsm
                .api(
                    ctx(),
                    ApiReq {
                        method: "POST".into(),
                        path: "/api/v1/configure".into(),
                        query: None,
                        body,
                    },
                )
                .await
                .expect("configure");
            assert_eq!(out.status, 200, "{}", out.body);
        }
        let push = |q: &str, txn: &str| {
            PushReq {
            raw: format!(
                r#"{{"items":[{{"queue":"{q}","partition":"p1","payload":{{"n":1}},"transactionId":"{txn}"}}]}}"#
            )
            .into_bytes(),
        }
        };
        for (q, txn) in [("full", "m1"), ("empty", "e1")] {
            let out = rsm.push(ctx(), push(q, txn)).await.expect("push");
            assert!(out.body.contains("queued"), "push {q}: {}", out.body);
        }
        // "empty" is drained in queue mode and for group "g" (from the
        // start), so every later pop of it finds nothing. A new leader serves
        // pops after its first pause: until then they answer empty.
        for group in [None, Some("g")] {
            let end = Instant::now() + Duration::from_secs(10);
            loop {
                let (s, _, text) = pop_queue(&st, "empty", params(group, false, 2_000)).await;
                if s == StatusCode::OK {
                    assert!(text.contains("\"e1\""), "{text}");
                    break;
                }
                assert!(
                    Instant::now() < end,
                    "draining empty ({group:?}): {s} {text}"
                );
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }

        // ---- the hard level -------------------------------------------------
        level.store(LEVEL_HARD, Ordering::SeqCst);
        let counted = crate::metrics::pops_not_parked_memory();
        let shapes: [(&str, Option<&str>); 2] = [("queue mode", None), ("group", Some("g"))];
        for (what, group) in shapes {
            let t = Instant::now();
            let (s, head, text) = pop_queue(&st, "empty", params(group, true, 10_000)).await;
            assert_eq!(s, StatusCode::TOO_MANY_REQUESTS, "queue, {what}: {text}");
            assert!(text.contains("\"overloaded\""), "{text}");
            assert!(head.is_some(), "queue, {what}: a 429 carries Retry-After");
            assert!(
                t.elapsed() < Duration::from_secs(3),
                "queue, {what}: waited"
            );

            let t = Instant::now();
            let (s, head, text) =
                pop_partition(&st, "empty", "p1", params(group, true, 10_000)).await;
            assert_eq!(s, StatusCode::TOO_MANY_REQUESTS, "pinned, {what}: {text}");
            assert!(head.is_some(), "pinned, {what}: Retry-After");
            assert!(
                t.elapsed() < Duration::from_secs(3),
                "pinned, {what}: waited"
            );

            let t = Instant::now();
            let (s, head, text) = pop_discover(&st, "emptyns", group, true, 10_000).await;
            assert_eq!(s, StatusCode::TOO_MANY_REQUESTS, "discover, {what}: {text}");
            assert!(head.is_some(), "discover, {what}: Retry-After");
            assert!(
                t.elapsed() < Duration::from_secs(3),
                "discover, {what}: waited"
            );
        }
        assert!(
            crate::metrics::pops_not_parked_memory() >= counted + 6,
            "every pop that skipped its wait is counted"
        );
        // A pop that did not ask to wait: as before, an empty answer.
        let (s, _, text) = pop_queue(&st, "empty", params(Some("g"), false, 2_000)).await;
        assert_eq!(s, StatusCode::NO_CONTENT, "no wait asked: {text}");
        // Messages found: answered as always, every shape (a group of its own
        // each, from the start).
        let (s, _, text) = pop_queue(&st, "full", params(Some("h1"), true, 10_000)).await;
        assert_eq!(s, StatusCode::OK, "queue: {text}");
        assert!(text.contains("\"m1\""), "{text}");
        let (s, _, text) = pop_partition(&st, "full", "p1", params(Some("h2"), true, 10_000)).await;
        assert_eq!(s, StatusCode::OK, "pinned: {text}");
        assert!(text.contains("\"m1\""), "{text}");
        let (s, _, text) = pop_discover(&st, "fullns", Some("h3"), true, 10_000).await;
        assert_eq!(s, StatusCode::OK, "discover: {text}");
        assert!(text.contains("\"m1\""), "{text}");
        let (s, _, text) = pop_queue(&st, "full", params(None, true, 10_000)).await;
        assert_eq!(s, StatusCode::OK, "queue mode: {text}");
        assert!(text.contains("\"m1\""), "{text}");

        // ---- the soft level: a waiting pop waits, then answers empty --------
        level.store(LEVEL_SOFT, Ordering::SeqCst);
        let t = Instant::now();
        let (s, _, text) = pop_queue(&st, "empty", params(Some("g"), true, 600)).await;
        assert_eq!(s, StatusCode::NO_CONTENT, "soft level: {text}");
        assert!(
            t.elapsed() >= Duration::from_millis(400),
            "soft level: the pop waits ({:?})",
            t.elapsed()
        );
        let t = Instant::now();
        let (s, _, text) = pop_partition(&st, "empty", "p1", params(None, true, 600)).await;
        assert_eq!(s, StatusCode::NO_CONTENT, "soft level, pinned: {text}");
        assert!(t.elapsed() >= Duration::from_millis(400), "soft, pinned");
        // A discovery pop never long-polls (`pop_run`): empty at once, as
        // before.
        let (s, _, text) = pop_discover(&st, "emptyns", Some("g"), true, 600).await;
        assert_eq!(s, StatusCode::NO_CONTENT, "soft level, discover: {text}");

        drop((st, rsm));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Every HTTP pop shape gets what is there however short its `timeout`:
    /// that is how long it waits for a message, not how long the answer may
    /// take (`Deadline::for_pop`).
    #[tokio::test(flavor = "multi_thread", worker_threads = 3)]
    async fn every_pop_route_with_a_short_timeout_gets_what_is_there() {
        use std::time::Duration;

        use crate::rsm::facade::{ApiReq, Deadline, PushReq, ReqCtx};

        let dir = std::env::temp_dir().join(format!(
            "queen-raft-pop-short-{}-{}",
            std::process::id(),
            crate::util::uuidv7_bytes()[15]
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::env::set_var("QUEEN_RAFT_MAP_BYTES", (256usize << 20).to_string());
        let rsm: Arc<dyn crate::rsm::facade::Rsm> = Arc::new(
            crate::rsm::facade::real::RaftFacade::open_with(
                &crate::rsm::facade::RsmBuildCtx {
                    data_dir: dir.display().to_string(),
                    notifier: crate::notify::Notifier::new(false),
                    disk_high_pct: 100.0,
                    disk_low_pct: 100.0,
                },
                crate::rsm::batcher::BatcherConfig::from_env(),
            )
            .expect("open facade"),
        );
        let st =
            super::build_raft_state_with(&raft_config(), Some(rsm.clone())).expect("raft state");
        let ctx = || {
            ReqCtx::new(
                crate::config::DEFAULT_TENANT,
                Deadline::after(Duration::from_secs(20)),
            )
        };
        let configure = ApiReq {
            method: "POST".into(),
            path: "/api/v1/configure".into(),
            query: None,
            body: br#"{"queue":"short","namespace":"shortns"}"#.to_vec(),
        };
        let out = rsm.api(ctx(), configure).await.expect("configure");
        assert_eq!(out.status, 200, "{}", out.body);
        let raw = br#"{"items":[{"queue":"short","partition":"p1","payload":{"n":1}}]}"#;
        rsm.push(ctx(), PushReq { raw: raw.to_vec() })
            .await
            .expect("push");
        // One group each, so each finds the message.
        for (group, wait) in [("waits", true), ("looks", false)] {
            let named = |shape: &str| format!("{group}-{shape}");
            let p = |shape: &str| params(Some(&named(shape)), wait, 1);
            let (s, _, text) = pop_queue(&st, "short", p("queue")).await;
            assert_eq!(s, StatusCode::OK, "{group}, by queue: {text}");
            let (s, _, text) = pop_partition(&st, "short", "p1", p("partition")).await;
            assert_eq!(s, StatusCode::OK, "{group}, by partition: {text}");
            let (s, _, text) = pop_discover(&st, "shortns", Some(&named("ns")), wait, 1).await;
            assert_eq!(s, StatusCode::OK, "{group}, by namespace: {text}");
        }
        drop((st, rsm));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A `subscriptionFrom` that is no time is refused on every pop route, and
    /// starts no group: ignored, the group started at the end and skipped what
    /// it asked for. A date alone is one.
    #[tokio::test(flavor = "multi_thread", worker_threads = 3)]
    async fn a_group_start_that_is_no_time_is_refused() {
        use std::time::Duration;

        use crate::rsm::facade::{ApiReq, Deadline, PushReq, ReqCtx};

        let dir = std::env::temp_dir().join(format!(
            "queen-raft-group-start-{}-{}",
            std::process::id(),
            crate::util::uuidv7_bytes()[15]
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::env::set_var("QUEEN_RAFT_MAP_BYTES", (256usize << 20).to_string());
        let rsm: Arc<dyn crate::rsm::facade::Rsm> = Arc::new(
            crate::rsm::facade::real::RaftFacade::open_with(
                &crate::rsm::facade::RsmBuildCtx {
                    data_dir: dir.display().to_string(),
                    notifier: crate::notify::Notifier::new(false),
                    disk_high_pct: 100.0,
                    disk_low_pct: 100.0,
                },
                crate::rsm::batcher::BatcherConfig::from_env(),
            )
            .expect("open facade"),
        );
        let st =
            super::build_raft_state_with(&raft_config(), Some(rsm.clone())).expect("raft state");
        let ctx = || {
            ReqCtx::new(
                crate::config::DEFAULT_TENANT,
                Deadline::after(Duration::from_secs(20)),
            )
        };
        let configure = ApiReq {
            method: "POST".into(),
            path: "/api/v1/configure".into(),
            query: None,
            body: br#"{"queue":"starts","namespace":"startns"}"#.to_vec(),
        };
        let out = rsm.api(ctx(), configure).await.expect("configure");
        assert_eq!(out.status, 200, "{}", out.body);
        let raw = br#"{"items":[{"queue":"starts","partition":"p1","payload":{"n":1}}]}"#;
        rsm.push(ctx(), PushReq { raw: raw.to_vec() })
            .await
            .expect("push");
        let from = |group: &str, from: &str| {
            serde_json::json!({"consumerGroup": group, "subscriptionFrom": from,
                               "wait": false, "batch": 10})
        };
        for way in ["queue", "partition", "discover"] {
            // The refused start left the group unborn: the second still sets it.
            for (start, want) in [
                ("yesterday", StatusCode::BAD_REQUEST),
                ("1790238300000", StatusCode::BAD_REQUEST),
                ("2026-09-24", StatusCode::OK),
            ] {
                let p = from(way, start);
                let (s, _, text) = match way {
                    "queue" => pop_queue(&st, "starts", p).await,
                    "partition" => pop_partition(&st, "starts", "p1", p).await,
                    _ => {
                        let mut p = p;
                        p["namespace"] = "startns".into();
                        pop_discover_with(&st, p).await
                    }
                };
                assert_eq!(s, want, "{way} from {start}: {text}");
                assert!(s.is_success() || text.contains(start), "{text}");
            }
        }
        drop((st, rsm));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A word that is no ack status is a nack, whichever way the ack comes:
    /// a misspelled `failed` must not retire its message.
    #[tokio::test(flavor = "multi_thread", worker_threads = 3)]
    async fn a_misspelled_ack_status_retires_no_message() {
        use std::time::Duration;

        use serde_json::{json, Value};

        use crate::rsm::facade::{AckReq, ApiReq, Deadline, PushReq, ReqCtx, TxnReq};

        let dir = std::env::temp_dir().join(format!(
            "queen-raft-ack-status-{}-{}",
            std::process::id(),
            crate::util::uuidv7_bytes()[15]
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::env::set_var("QUEEN_RAFT_MAP_BYTES", (256usize << 20).to_string());
        let rsm: Arc<dyn crate::rsm::facade::Rsm> = Arc::new(
            crate::rsm::facade::real::RaftFacade::open_with(
                &crate::rsm::facade::RsmBuildCtx {
                    data_dir: dir.display().to_string(),
                    notifier: crate::notify::Notifier::new(false),
                    disk_high_pct: 100.0,
                    disk_low_pct: 100.0,
                },
                crate::rsm::batcher::BatcherConfig::from_env(),
            )
            .expect("open facade"),
        );
        let st =
            super::build_raft_state_with(&raft_config(), Some(rsm.clone())).expect("raft state");
        let ctx = || {
            ReqCtx::new(
                crate::config::DEFAULT_TENANT,
                Deadline::after(Duration::from_secs(20)),
            )
        };
        let configure = ApiReq {
            method: "POST".into(),
            path: "/api/v1/configure".into(),
            query: None,
            body: br#"{"queue":"typo","options":{"retryDelay":0,"retryLimit":5}}"#.to_vec(),
        };
        let out = rsm.api(ctx(), configure).await.expect("configure");
        assert_eq!(out.status, 200, "{}", out.body);

        let pop = |partition: String| {
            let st = st.clone();
            async move {
                let (s, _, text) =
                    pop_partition(&st, "typo", &partition, params(None, false, 1000)).await;
                let got: Value = serde_json::from_str(&text).unwrap_or(Value::Null);
                (s, got)
            }
        };
        let words = [
            ("fail", false),
            ("done", false),
            ("failed", false),
            ("retry", false),
            ("completed", true),
            ("Success", true),
            ("acked", true),
            ("ok", true),
            ("", true),
        ];
        for way in ["ack", "batch", "transaction"] {
            for (word, retires) in words {
                let partition = format!("{way}-{word}");
                let raw =
                    json!({"items": [{"queue": "typo", "partition": partition, "payload": 1}]});
                let raw = raw.to_string().into_bytes();
                rsm.push(ctx(), PushReq { raw }).await.expect("push");
                let (s, got) = pop(partition.clone()).await;
                assert_eq!(s, StatusCode::OK, "{partition}: {got}");
                let mut ack = json!({
                    "transactionId": got["messages"][0]["transactionId"],
                    "partitionId": got["partitionId"],
                    "leaseId": got["leaseId"],
                    "status": word,
                });
                if way == "transaction" {
                    ack["type"] = "ack".into();
                    let raw = json!({"operations": [ack]}).to_string().into_bytes();
                    rsm.transaction(ctx(), TxnReq { raw })
                        .await
                        .expect("transaction");
                } else {
                    let raw = match way {
                        "ack" => ack,
                        _ => json!({"acknowledgments": [ack]}),
                    };
                    let req = AckReq {
                        queue: None,
                        group: "__QUEUE_MODE__".into(),
                        raw: raw.to_string().into_bytes(),
                    };
                    rsm.ack(ctx(), req).await.expect("ack");
                }
                let (s, again) = pop(partition.clone()).await;
                let want = match retires {
                    true => StatusCode::NO_CONTENT,
                    false => StatusCode::OK,
                };
                assert_eq!(s, want, "after {way} with {word:?}: {again}");
            }
        }
        drop((st, rsm));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// `PopParams` of a pop: its group (from the start), whether it waits,
    /// and for how long.
    fn params(group: Option<&str>, wait: bool, timeout_ms: u64) -> serde_json::Value {
        let mut p = serde_json::json!({"wait": wait, "timeout": timeout_ms, "batch": 10});
        if let Some(g) = group {
            p["consumerGroup"] = g.into();
            p["subscriptionMode"] = "all".into();
        }
        p
    }

    /// (status, Retry-After, body) of a response.
    async fn answer(resp: axum::response::Response) -> (StatusCode, Option<String>, String) {
        let retry = resp
            .headers()
            .get(axum::http::header::RETRY_AFTER)
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);
        let (s, text) = body_of(resp).await;
        (s, retry, text)
    }

    async fn pop_queue(
        st: &Arc<AppState>,
        queue: &str,
        p: serde_json::Value,
    ) -> (StatusCode, Option<String>, String) {
        let p: super::super::PopParams = serde_json::from_value(p).expect("PopParams");
        answer(
            super::super::handle_pop(
                State(st.clone()),
                Extension(Tenant::default_tenant()),
                None,
                Path(queue.to_string()),
                Query(p),
            )
            .await,
        )
        .await
    }

    async fn pop_partition(
        st: &Arc<AppState>,
        queue: &str,
        partition: &str,
        p: serde_json::Value,
    ) -> (StatusCode, Option<String>, String) {
        let p: super::super::PopParams = serde_json::from_value(p).expect("PopParams");
        answer(
            super::super::handle_pop_partition(
                State(st.clone()),
                Extension(Tenant::default_tenant()),
                None,
                Path((queue.to_string(), partition.to_string())),
                Query(p),
            )
            .await,
        )
        .await
    }

    async fn pop_discover(
        st: &Arc<AppState>,
        namespace: &str,
        group: Option<&str>,
        wait: bool,
        timeout_ms: u64,
    ) -> (StatusCode, Option<String>, String) {
        let mut p = params(group, wait, timeout_ms);
        p["namespace"] = namespace.into();
        pop_discover_with(st, p).await
    }

    async fn pop_discover_with(
        st: &Arc<AppState>,
        p: serde_json::Value,
    ) -> (StatusCode, Option<String>, String) {
        let p: super::super::PopDiscoverParams = serde_json::from_value(p).expect("params");
        answer(
            super::super::handle_pop_discover(
                State(st.clone()),
                Extension(Tenant::default_tenant()),
                None,
                Query(p),
            )
            .await,
        )
        .await
    }

    /// The group router's two answer headers through the whole HTTP router
    /// (`served_headers`, `rsm::facade::groups::served`): an answer one raft
    /// group gave names that group and the node that leads it; an answer of
    /// two groups, an answer the router gives itself (the routing call) and
    /// the edge's own (`/health`) name none. One node that runs a tenant
    /// group and two namespace groups on the local replicator: node 1 leads
    /// every group.
    #[cfg(all(feature = "server", feature = "kafka"))]
    #[tokio::test(flavor = "multi_thread", worker_threads = 3)]
    async fn the_routers_answers_name_the_group_that_served_and_its_leader() {
        use std::collections::HashMap;

        use axum::http::{HeaderMap, Method, Request};
        use serde_json::{json, Value};
        use tower::ServiceExt;

        use crate::rsm::facade::groups::{group_place, placement_with, served, GroupRouter};
        use crate::rsm::facade::real::RaftFacade;
        use crate::rsm::facade::{Rsm, RsmBuildCtx};

        async fn call(
            router: &axum::Router,
            method: Method,
            path: &str,
            body: Option<Value>,
        ) -> (StatusCode, HeaderMap, Value) {
            let req = Request::builder()
                .method(method)
                .uri(path)
                .header("content-type", "application/json")
                .body(axum::body::Body::from(
                    body.map(|b| b.to_string()).unwrap_or_default(),
                ))
                .expect("request");
            let resp = router.clone().oneshot(req).await.expect("answer");
            let headers = resp.headers().clone();
            let (status, text) = body_of(resp).await;
            (
                status,
                headers,
                serde_json::from_str(&text).unwrap_or(Value::Null),
            )
        }
        fn served_by(h: &HeaderMap) -> (Option<&str>, Option<&str>) {
            let get = |k: &str| h.get(k).and_then(|v| v.to_str().ok());
            // The sub-cluster's word carries the same values.
            assert_eq!(get(served::SUB_CLUSTER_HEADER), get(served::GROUP_HEADER));
            assert_eq!(
                get(served::SUB_CLUSTER_LEADER_HEADER),
                get(served::LEADER_HEADER)
            );
            (get(served::GROUP_HEADER), get(served::LEADER_HEADER))
        }

        std::env::set_var("QUEEN_RAFT_MAP_BYTES", (256usize << 20).to_string());
        let dir = std::env::temp_dir().join(format!(
            "queen-raft-served-headers-{}-{}",
            std::process::id(),
            crate::util::uuidv7_bytes()[15]
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let pins = Arc::new(HashMap::new());
        let mut groups = Vec::new();
        for g in 0..3 {
            let f = RaftFacade::open_group_for_test(
                &RsmBuildCtx {
                    data_dir: dir.display().to_string(),
                    notifier: crate::notify::Notifier::new(false),
                    disk_high_pct: 99.0,
                    disk_low_pct: 98.0,
                },
                crate::rsm::batcher::BatcherConfig {
                    maintenance_every_ms: 0,
                    ..crate::rsm::batcher::BatcherConfig::from_env()
                },
                placement_with(g, 1, 2, &pins),
                group_place(g, 1, &pins),
            )
            .unwrap_or_else(|e| panic!("open group {g}: {e}"));
            groups.push(Arc::new(f));
        }
        let end = std::time::Instant::now() + std::time::Duration::from_secs(20);
        for f in &groups {
            while !f.cluster_allows(crate::rsm::effect::VERSION_9) {
                assert!(std::time::Instant::now() < end, "version 9");
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        }
        let rsm: Arc<dyn Rsm> = Arc::new(GroupRouter::with_namespaces(
            groups.iter().map(|f| f.clone() as Arc<dyn Rsm>).collect(),
            1,
            HashMap::new(),
        ));
        let st = super::build_raft_state_with(&raft_config(), Some(rsm)).expect("raft state");
        let auth = crate::auth::Authenticator::new(crate::config::AuthConfig {
            enabled: false,
            report_only: false,
            algorithm: "HS256".into(),
            secret: String::new(),
            public_key: String::new(),
            jwks_url: String::new(),
            jwks_refresh_interval_seconds: 3600,
            jwks_request_timeout_ms: 5000,
            issuer: String::new(),
            audience: String::new(),
            clock_skew_seconds: 30,
            skip_paths: Vec::new(),
            roles_claim: "role".into(),
            roles_array_claim: "roles".into(),
            role_admin: "admin".into(),
            role_read_write: "read-write".into(),
            role_read_only: "read-only".into(),
            role_write_only: "write-only".into(),
        });
        let app = super::build_raft_router(st.clone(), auth, false);

        let (s, _, v) = call(
            &app,
            Method::PUT,
            "/api/v1/namespaces/billing",
            Some(json!({"group": 1})),
        )
        .await;
        assert_eq!(s, StatusCode::OK, "place: {v}");
        let (s, _, v) = call(
            &app,
            Method::POST,
            "/api/v1/configure",
            Some(json!({"queue": "invoices", "namespace": "billing"})),
        )
        .await;
        assert!(s.is_success(), "configure: {s} {v}");
        let item = |q: &str, n: u64| json!({"queue": q, "partition": "p0", "payload": {"n": n}});

        // A push of a queue of billing: group 1, led by node 1.
        let (s, h, v) = call(
            &app,
            Method::POST,
            "/api/v1/push",
            Some(json!({"items": [item("invoices", 1)]})),
        )
        .await;
        assert_eq!(s, StatusCode::CREATED, "{v}");
        assert_eq!(served_by(&h), (Some("1"), Some("1")), "{h:?}");
        // A queue of the default namespace: the tenant's group 0.
        let (s, h, _) = call(
            &app,
            Method::POST,
            "/api/v1/push",
            Some(json!({"items": [item("orders", 2)]})),
        )
        .await;
        assert_eq!(s, StatusCode::CREATED);
        assert_eq!(served_by(&h), (Some("0"), Some("1")), "{h:?}");
        // Its pop and its ack: group 1.
        let (s, h, got) = call(
            &app,
            Method::GET,
            "/api/v1/pop/queue/invoices?batch=10",
            None,
        )
        .await;
        assert_eq!(s, StatusCode::OK, "{got}");
        assert_eq!(served_by(&h), (Some("1"), Some("1")), "{h:?}");
        let m = &got["messages"][0];
        let (s, h, acked) = call(
            &app,
            Method::POST,
            "/api/v1/ack",
            Some(
                json!({"transactionId": m["transactionId"], "partitionId": m["partitionId"],
                        "leaseId": m["leaseId"], "status": "completed"}),
            ),
        )
        .await;
        assert_eq!(s, StatusCode::OK, "{acked}");
        assert_eq!(served_by(&h), (Some("1"), Some("1")), "{h:?}");

        // Two groups in one push, the routing call, the health probe: none.
        let (s, h, _) = call(
            &app,
            Method::POST,
            "/api/v1/push",
            Some(json!({"items": [item("invoices", 3), item("orders", 4)]})),
        )
        .await;
        assert_eq!(s, StatusCode::CREATED);
        assert_eq!(served_by(&h), (None, None), "{h:?}");
        let (s, h, map) = call(&app, Method::GET, "/api/v1/namespaces", None).await;
        assert_eq!(s, StatusCode::OK, "{map}");
        assert_eq!(map["routes"].as_array().map(Vec::len), Some(3), "{map}");
        assert_eq!(served_by(&h), (None, None), "{h:?}");
        let (_, h, _) = call(&app, Method::GET, "/health", None).await;
        assert_eq!(served_by(&h), (None, None), "{h:?}");

        drop(app);
        drop(st);
        for f in groups {
            if let Ok(f) = Arc::try_unwrap(f) {
                f.shutdown().await;
            }
        }
        let _ = std::fs::remove_dir_all(&dir);
    }
}
