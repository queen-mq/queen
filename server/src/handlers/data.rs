//! The message-path handlers: push, the three pop routes, ack, lease renew and
//! the wire transaction. Each one validates the request at the edge and hands a
//! typed command to the replicated state machine (`handlers::raft::dispatch_*`).
#![allow(unused_imports)]
use super::*;

use std::sync::atomic::Ordering;
use std::sync::Arc;

use axum::body::Bytes;
use axum::extract::{Extension, Path, Query, State};
use axum::http::StatusCode;
use axum::response::Response;
use serde::Deserialize;

// ------------------------------------------------------------------ push

pub async fn handle_push(
    State(st): State<Arc<AppState>>,
    Extension(authed): Extension<crate::auth::AuthedSub>,
    Extension(tenant): Extension<crate::tenant::Tenant>,
    scope: Option<Extension<crate::scope::ClientScope>>,
    body: Bytes,
) -> Response {
    // Producer identity is server-owned: only the validated JWT subject is
    // forwarded to either storage backend, never a body-supplied field.
    let producer_sub = authed.0.filter(|s| !s.is_empty());
    crate::handlers::raft::dispatch_push(
        &st,
        tenant.as_str(),
        producer_sub,
        scope.map(|Extension(s)| s),
        body,
    )
    .await
}

/// A scoped caller's pop: the queue, the partition (`None` when the broker
/// picks it) and the consumer group, against its grants.
fn pop_scope_refusal(
    scope: &Option<Extension<crate::scope::ClientScope>>,
    queue: &str,
    partition: Option<&str>,
    group: Option<&str>,
) -> Option<Response> {
    let Extension(s) = scope.as_ref()?;
    crate::scope::denied(
        Some(s),
        queen_protocol::scope::Ask::Consume {
            queue,
            partition,
            group: group.unwrap_or(queen_protocol::QUEUE_MODE_GROUP),
        },
    )
}

// ------------------------------------------------------------------- pop
#[derive(Deserialize)]
pub struct PopParams {
    batch: Option<i32>,
    partitions: Option<i32>,
    // Commit at delivery: the broker moves the group's cursor past the messages
    // as it hands them out, with no lease and nothing to ack (at-most-once).
    // The documented name; read together with `autoAck` by `commit_on_delivery`.
    #[serde(rename = "commitOnDelivery")]
    commit_on_delivery: Option<bool>,
    // The same switch under its first name, which the released Go and Rust SDKs
    // and the CLI send. Not a serde `alias`, which would refuse a request
    // carrying both names as a duplicate field. The doc comment below is what
    // webdoc/scripts/gen-openapi.mjs publishes, as a deprecated parameter.
    /// Deprecated alias of `commitOnDelivery`.
    #[serde(rename = "autoAck")]
    auto_ack: Option<bool>,
    wait: Option<bool>,
    timeout: Option<u64>,
    // RUSTFIX item 18: per-request lease override (?leaseSeconds=N). Wins over the
    // queue's configured leaseTime; 0/absent = use the queue value (else 60).
    #[serde(rename = "leaseSeconds")]
    lease_seconds: Option<i32>,
    #[serde(rename = "consumerGroup")]
    consumer_group: Option<String>,
    // Subscription seeding for a NEW (partition, group) cursor on first contact:
    // subscriptionMode 'new' | 'all', subscriptionFrom 'now' | ISO. When omitted,
    // the broker applies DEFAULT_SUBSCRIPTION_MODE (default 'new' — see
    // config::normalize_subscription_mode). Group-less "queue mode" pops are
    // hard-pinned to 'all' by the SQL and ignore both.
    // timestamp | '' (default). Threaded to the log pop SPs (p_sub_mode /
    // p_sub_from); existing cursors are never re-seeded.
    #[serde(rename = "subscriptionMode")]
    subscription_mode: Option<String>,
    #[serde(rename = "subscriptionFrom")]
    subscription_from: Option<String>,
    // PLAN_CONFLATION §3.1 — last-value delivery for this consumer GROUP on this
    // queue: a pop of a partition delivers exactly the newest visible message and
    // leases (committed, tail]. Declared here (query string, never a body field —
    // the subscriptionMode shape), persisted on the group's first registration,
    // and from then on the STORED value wins for every consumer of that group
    // (§1.1/§3.3). Absent ⇒ off ⇒ byte-identical behaviour.
    #[serde(rename = "conflation")]
    conflation: Option<bool>,
    // POP AUTOPILOT (server/src/pop_autopilot.rs) — "choose the knobs I did not
    // send". Emitted ONLY when true, the `conflation` shape and for the same
    // reason: a consumer that does not opt in sends the request it sent before
    // this option existed, byte for byte.
    //
    // It has to be a NEW parameter and could not be "field absent ⇒ broker
    // decides": absent `partitions` already MEANS 1 and absent `batch` already
    // MEANS 200, and today's SDKs omit both at their defaults (the Go SDK only
    // sends `partitions` when > 1), so the absent-field encoding would silently
    // change the behaviour of every consumer in the field that never touched the
    // knob. Per DIMENSION: `autopilot=true&partitions=1` is a manual width of 1
    // with an automatic batch, and the controller never touches a dimension the
    // client sent. Absent ⇒ off ⇒ byte-identical behaviour.
    #[serde(rename = "autopilot")]
    autopilot: Option<bool>,
    // `frames=true`: answer with the stored records as they are (binary,
    // still compressed) instead of rendering every message as JSON. Absent ⇒
    // the JSON answer, byte for byte.
    frames: Option<bool>,
    /// A filtered group's conditions (PLAN_ROUTING.md §4): one string
    /// (`data.kind in ('a', 'b')`) or a JSON list of `{field, op, value}`.
    /// Fixed at the group's first pop; a later pop sends the same or none.
    #[serde(rename = "where")]
    where_filter: Option<String>,
}

impl PopParams {
    /// Whether this pop commits at delivery (see [`commit_on_delivery`]).
    pub(crate) fn commits_on_delivery(&self) -> bool {
        commit_on_delivery(self.commit_on_delivery, self.auto_ack)
    }
}

/// §3.3 items 2 and 4 — group-setting-wins, LOUDLY: the counters and a
/// rate-limited line, never a per-request log line (a mismatched fleet would turn
/// that into a flood — the `POOL_SAT` idiom in obs.rs). The third channel, the
/// response echo, is `Conflation::conflict` and is rendered by the caller.
///
/// `queue` is `None` on the discovery route, which spans queues and so has no
/// single per-queue counter to attribute to; `scope` is the label for the log
/// line either way (a queue name, or the `namespace/task` pair). The raft pop
/// answers call it too (`handlers::raft::pop_answer`).
pub(crate) fn note_conflation_conflict(
    st: &AppState,
    tenant: &str,
    queue: Option<&str>,
    scope: &str,
    group: &str,
    stored: bool,
    requested: Option<bool>,
) {
    if let Some(q) = queue {
        st.metrics.per_queue.add_conflation_conflict(tenant, q);
    }
    st.metrics
        .conflation_conflicts
        .fetch_add(1, Ordering::Relaxed);
    static CFL_CONFLICT: crate::obs::Sampler = crate::obs::Sampler::new(60_000);
    if let Some(suppressed) = CFL_CONFLICT.tick(crate::util::now_epoch_ms()) {
        tracing::warn!(
            target: "conflation",
            queue = scope,
            group,
            stored,
            requested = requested.unwrap_or(false),
            suppressed,
            "consumer declared a conflation policy the group does not have — \
             the STORED group setting wins"
        );
    }
}

/// Whether a pop commits at delivery: `commitOnDelivery`, or `autoAck`, its
/// deprecated alias, set to true. Either one is enough, so a request that sends
/// both names is never refused, and a released client that sends only `autoAck`
/// keeps the behaviour it had.
fn commit_on_delivery(named: Option<bool>, alias: Option<bool>) -> bool {
    named == Some(true) || alias == Some(true)
}

/// §3.3 — the two refused combinations, rejected at the handler with a 400 that
/// names the reason. This is the one place conflation REJECTS rather than warns,
/// because both are consumer bugs whose silent form is unfixable in production.
/// Returns the refusal response when the request is illegal.
fn conflation_refusal(
    requested: Option<bool>,
    has_group: bool,
    commit_on_delivery: bool,
) -> Option<Response> {
    if requested != Some(true) {
        return None;
    }
    if !has_group {
        return Some(json(
            StatusCode::BAD_REQUEST,
            "{\"success\":false,\"error\":\"conflation requires consumerGroup: queue mode is a \
             shared cursor with no group identity to hang a delivery policy on\",\"messages\":[]}"
                .to_string(),
        ));
    }
    if commit_on_delivery {
        return Some(json(
            StatusCode::BAD_REQUEST,
            "{\"success\":false,\"error\":\"conflation cannot be combined with commitOnDelivery \
             (or its deprecated alias autoAck): a commit at delivery takes no lease, so a failed \
             handler loses the tail and the at-least-once guarantee conflation exists to \
             provide degrades to at-most-once\",\"messages\":[]}"
                .to_string(),
        ));
    }
    None
}

/// Where a new group starts, from `subscriptionFrom`: a time (microseconds), or
/// `now`. A text that is neither is refused, as on every other route: a group's
/// start is fixed at its first pop, and it would start at the default, the end,
/// and skip what its caller asked for.
fn start_of(from: Option<&str>) -> Result<(Option<i64>, bool), Response> {
    let Some(from) = from.map(str::trim).filter(|v| !v.is_empty()) else {
        return Ok((None, false));
    };
    if from.eq_ignore_ascii_case("now") {
        return Ok((None, true));
    }
    // The second reads a date alone and a time without seconds, too.
    let us = crate::util::parse_iso_ms(from)
        .map(|ms| ms.saturating_mul(1_000))
        .or_else(|| crate::rsm::dashboard::model::parse_ts_us(from));
    if us.is_some() {
        return Ok((us, false));
    }
    let error = format!(
        "subscriptionFrom is not a time: {from:?} (send ISO 8601, such as \
         2026-09-24T08:25:00Z, or `now`)"
    );
    Err(json(
        StatusCode::BAD_REQUEST,
        serde_json::json!({"success": false, "error": error, "messages": []}).to_string(),
    ))
}

pub async fn handle_pop(
    State(st): State<Arc<AppState>>,
    Extension(tenant): Extension<crate::tenant::Tenant>,
    scope: Option<Extension<crate::scope::ClientScope>>,
    Path(queue): Path<String>,
    Query(p): Query<PopParams>,
) -> Response {
    if let Some(r) = pop_scope_refusal(&scope, &queue, None, p.consumer_group.as_deref()) {
        return r;
    }
    // Clamped, never refused (`QUEEN_POP_MAX_BATCH`): a batch without a
    // ceiling let one pop lease and render millions of messages.
    let batch = p
        .batch
        .unwrap_or(200)
        .min(crate::frames::pop_max_batch().min(i32::MAX as usize) as i32);
    let commit = p.commits_on_delivery();
    if let Some(r) = conflation_refusal(p.conflation, p.consumer_group.is_some(), commit) {
        return r;
    }
    let (from_us, from_now) = match start_of(p.subscription_from.as_deref()) {
        Ok(start) => start,
        Err(refused) => return refused,
    };
    let conflate = p.conflation == Some(true) && p.consumer_group.is_some();
    // POP AUTOPILOT (rsm/facade/autopilot.rs): opt-in per dimension; a
    // conflating pop is exempt (its `partitions` is the message budget, not a
    // width).
    let autopilot = p.autopilot == Some(true) && !conflate;
    crate::handlers::raft::dispatch_pop(
        &st,
        tenant.as_str(),
        queue,
        p.consumer_group.clone(),
        batch,
        commit,
        p.wait.unwrap_or(false),
        p.timeout.unwrap_or(st.pop_default_timeout_ms),
        crate::rsm::facade::PopOptions {
            auto_parts: autopilot && p.partitions.is_none(),
            auto_batch: autopilot && p.batch.is_none(),
            max_parts: if conflate {
                p.partitions.unwrap_or(batch).clamp(1, 64) as u32
            } else {
                p.partitions.unwrap_or(1).clamp(1, 64) as u32
            },
            lease_seconds: p.lease_seconds.unwrap_or(0),
            subscription_mode: p
                .subscription_mode
                .as_deref()
                .map(crate::config::normalize_subscription_mode)
                .unwrap_or_else(|| st.default_subscription_mode.clone()),
            subscription_from_us: from_us,
            subscription_from_now: from_now,
            conflate,
            conflate_requested: p.conflation,
            where_filter: p.where_filter.clone(),
        },
        p.frames == Some(true),
    )
    .await
}

// GET /api/v1/pop/queue/:queue/partition/:partition — pop from ONE named
// partition. Same query params + long-poll + lease/leaseId semantics as the
// wildcard path; only the SP call and response adapter differ (single-partition
// shape). `partitions` is ignored here (a specific pop is one partition).
pub async fn handle_pop_partition(
    State(st): State<Arc<AppState>>,
    Extension(tenant): Extension<crate::tenant::Tenant>,
    scope: Option<Extension<crate::scope::ClientScope>>,
    Path((queue, partition)): Path<(String, String)>,
    Query(p): Query<PopParams>,
) -> Response {
    if let Some(r) = pop_scope_refusal(
        &scope,
        &queue,
        Some(&partition),
        p.consumer_group.as_deref(),
    ) {
        return r;
    }
    // Clamped, never refused (`QUEEN_POP_MAX_BATCH`): a batch without a
    // ceiling let one pop lease and render millions of messages.
    let batch = p
        .batch
        .unwrap_or(200)
        .min(crate::frames::pop_max_batch().min(i32::MAX as usize) as i32);
    let commit = p.commits_on_delivery();
    if let Some(r) = conflation_refusal(p.conflation, p.consumer_group.is_some(), commit) {
        return r;
    }
    let (from_us, from_now) = match start_of(p.subscription_from.as_deref()) {
        Ok(start) => start,
        Err(refused) => return refused,
    };
    crate::handlers::raft::dispatch_pop_partition(
        &st,
        tenant.as_str(),
        queue,
        partition,
        p.consumer_group.clone(),
        batch,
        commit,
        p.wait.unwrap_or(false),
        p.timeout.unwrap_or(st.pop_default_timeout_ms),
        crate::rsm::facade::PopOptions {
            auto_parts: false,
            auto_batch: false,
            max_parts: 1,
            lease_seconds: p.lease_seconds.unwrap_or(0),
            subscription_mode: p
                .subscription_mode
                .as_deref()
                .map(crate::config::normalize_subscription_mode)
                .unwrap_or_else(|| st.default_subscription_mode.clone()),
            subscription_from_us: from_us,
            subscription_from_now: from_now,
            conflate: p.conflation == Some(true) && p.consumer_group.is_some(),
            conflate_requested: p.conflation,
            where_filter: p.where_filter.clone(),
        },
        p.frames == Some(true),
    )
    .await
}

// Discovery pop params — same knobs as PopParams plus the namespace/task scope.
// This is the bare `GET /api/v1/pop` the clients issue for
// `client.queue().namespace_name(ns).consume(...)` (no queue in the path).
#[derive(Deserialize)]
pub struct PopDiscoverParams {
    // See `PopParams::frames`.
    frames: Option<bool>,
    batch: Option<i32>,
    partitions: Option<i32>,
    // Commit at delivery, and its deprecated alias: as on `PopParams`.
    #[serde(rename = "commitOnDelivery")]
    commit_on_delivery: Option<bool>,
    /// Deprecated alias of `commitOnDelivery`.
    #[serde(rename = "autoAck")]
    auto_ack: Option<bool>,
    wait: Option<bool>,
    timeout: Option<u64>,
    // RUSTFIX item 18: per-request lease override; 0/absent lets each discovered
    // partition use its own queue's queues.lease_time (else 60).
    #[serde(rename = "leaseSeconds")]
    lease_seconds: Option<i32>,
    #[serde(rename = "consumerGroup")]
    consumer_group: Option<String>,
    namespace: Option<String>,
    task: Option<String>,
    #[serde(rename = "subscriptionMode")]
    subscription_mode: Option<String>,
    #[serde(rename = "subscriptionFrom")]
    subscription_from: Option<String>,
    // PLAN_CONFLATION §3.1 — same query parameter as the queue-scoped routes.
    #[serde(rename = "conflation")]
    conflation: Option<bool>,
}

impl PopDiscoverParams {
    /// Whether this pop commits at delivery (see [`commit_on_delivery`]).
    pub(crate) fn commits_on_delivery(&self) -> bool {
        commit_on_delivery(self.commit_on_delivery, self.auto_ack)
    }
}

// GET /api/v1/pop?namespace=&task=&consumerGroup=... — namespace/task discovery
// pop. Resolves every queue whose namespace/task matches the request and pops
// across their partitions in one call, returning the SAME response shape as
// handle_pop. Same lease/leaseId semantics; ack/attempt work identically.
// At least one of namespace/task must be provided (the clients never send a bare
// pop without one — QueueBuilder.pop throws first — so a neither-provided call is
// a 400 rather than an unbounded scan of every queue).
pub async fn handle_pop_discover(
    State(st): State<Arc<AppState>>,
    Extension(tenant): Extension<crate::tenant::Tenant>,
    scope: Option<Extension<crate::scope::ClientScope>>,
    Query(p): Query<PopDiscoverParams>,
) -> Response {
    // Discovery picks queues by label: no grant names them. The scope layer
    // already refuses the route; this keeps the handler safe on its own.
    if scope.is_some() {
        return crate::scope::refused(
            "scope_denied",
            "this credential may not pop by namespace or task",
        );
    }
    if p.namespace.as_deref().unwrap_or_default().is_empty()
        && p.task.as_deref().unwrap_or_default().is_empty()
    {
        return json(
            StatusCode::BAD_REQUEST,
            "{\"success\":false,\"error\":\"namespace or task is required\",\"messages\":[]}"
                .to_string(),
        );
    }
    // Clamped, never refused (`QUEEN_POP_MAX_BATCH`): a batch without a
    // ceiling let one pop lease and render millions of messages.
    let batch = p
        .batch
        .unwrap_or(200)
        .min(crate::frames::pop_max_batch().min(i32::MAX as usize) as i32);
    let commit = p.commits_on_delivery();
    if let Some(r) = conflation_refusal(p.conflation, p.consumer_group.is_some(), commit) {
        return r;
    }
    let (from_us, from_now) = match start_of(p.subscription_from.as_deref()) {
        Ok(start) => start,
        Err(refused) => return refused,
    };
    let conflate = p.conflation == Some(true) && p.consumer_group.is_some();
    crate::handlers::raft::dispatch_pop_discover(
        &st,
        tenant.as_str(),
        p.namespace.clone().unwrap_or_default(),
        p.task.clone().unwrap_or_default(),
        p.consumer_group.clone(),
        batch,
        commit,
        p.wait.unwrap_or(false),
        p.timeout.unwrap_or(st.pop_default_timeout_ms),
        crate::rsm::facade::PopOptions {
            auto_parts: false,
            auto_batch: false,
            max_parts: if conflate {
                p.partitions.unwrap_or(batch).clamp(1, 64) as u32
            } else {
                p.partitions.unwrap_or(1).clamp(1, 64) as u32
            },
            lease_seconds: p.lease_seconds.unwrap_or(0),
            subscription_mode: p
                .subscription_mode
                .as_deref()
                .map(crate::config::normalize_subscription_mode)
                .unwrap_or_else(|| st.default_subscription_mode.clone()),
            subscription_from_us: from_us,
            subscription_from_now: from_now,
            conflate,
            conflate_requested: p.conflation,
            where_filter: None,
        },
        p.frames == Some(true),
    )
    .await
}

// ------------------------------------------------------------------- ack
pub async fn handle_ack(
    State(st): State<Arc<AppState>>,
    Extension(tenant): Extension<crate::tenant::Tenant>,
    scope: Option<Extension<crate::scope::ClientScope>>,
    body: Bytes,
) -> Response {
    crate::handlers::raft::dispatch_ack(&st, tenant.as_str(), scope.map(|Extension(s)| s), body)
        .await
}

pub async fn handle_ack_batch(
    State(st): State<Arc<AppState>>,
    Extension(tenant): Extension<crate::tenant::Tenant>,
    scope: Option<Extension<crate::scope::ClientScope>>,
    body: Bytes,
) -> Response {
    crate::handlers::raft::dispatch_ack(&st, tenant.as_str(), scope.map(|Extension(s)| s), body)
        .await
}

// ----------------------------------------------------------- lease renew
// ---------------------------------------------------------------- lease/extend
// POST /api/v1/lease/:leaseId/extend  body {"seconds":60} (default 60).
// Renews every lease held by :leaseId (= the worker id minted at pop). HTTP 200
// also when it renewed nothing (`success: false`). The response carries every
// key the clients read:
//   JS:  result.leaseId ? result.newExpiresAt : result.lease_expires_at
//   Go:  result["newExpiresAt"] (RFC3339 string)

/// How long a renewal asks for, in whole seconds: `seconds`, a part of one
/// counted as one; 60 when the body names none (`{}`, or the `[]` the PHP
/// client sends). A `seconds` that is no number is refused: read as 60, a
/// worker that asked for more lost its messages while it still worked.
fn renew_seconds(body: &[u8]) -> Result<i64, String> {
    const DEFAULT: i64 = 60;
    if body.is_empty() {
        return Ok(DEFAULT);
    }
    let body: serde_json::Value =
        serde_json::from_slice(body).map_err(|e| format!("bad body: {e}"))?;
    match body.get("seconds") {
        None | Some(serde_json::Value::Null) => Ok(DEFAULT),
        // A float cast to an integer stops at the integer's ends.
        Some(serde_json::Value::Number(n)) => Ok(n.as_f64().unwrap_or(0.0).ceil() as i64),
        Some(other) => Err(format!("seconds must be a number, got {other}")),
    }
}

pub async fn handle_lease_extend(
    State(st): State<Arc<AppState>>,
    Extension(tenant): Extension<crate::tenant::Tenant>,
    Path(lease_id): Path<String>,
    body: Bytes,
) -> Response {
    let seconds = match renew_seconds(&body) {
        Ok(s) => s,
        Err(error) => {
            return json(
                StatusCode::BAD_REQUEST,
                serde_json::json!({"success": false, "error": error, "code": "bad_request"})
                    .to_string(),
            )
        }
    };
    crate::handlers::raft::dispatch_lease_extend(&st, tenant.as_str(), lease_id, seconds).await
}

// ------------------------------------------------------------ transaction
pub async fn handle_transaction(
    State(st): State<Arc<AppState>>,
    Extension(authed): Extension<crate::auth::AuthedSub>,
    Extension(tenant): Extension<crate::tenant::Tenant>,
    facade: Option<Extension<crate::handlers::raft::KafkaFacadeCall>>,
    scope: Option<Extension<crate::scope::ClientScope>>,
    body: Bytes,
) -> Response {
    // As on the standalone push path, identity comes only from validated auth.
    let producer_sub = authed.0.filter(|s| !s.is_empty());
    crate::handlers::raft::dispatch_transaction(
        &st,
        tenant.as_str(),
        producer_sub,
        scope.map(|Extension(s)| s),
        body,
        facade.is_some(),
    )
    .await
}

#[cfg(test)]
#[path = "../tests_unit/pop_commit_on_delivery.rs"]
mod pop_commit_on_delivery_tests;

#[cfg(test)]
mod renew_seconds_tests {
    use super::renew_seconds;

    /// A renewal lasts what it asks for, or is refused. 90.5 and 5,000,000,000
    /// were read as 60, and so was a text.
    #[test]
    fn a_renewal_lasts_what_it_asks_for() {
        for (body, want) in [
            ("", 60),
            ("{}", 60),
            ("[]", 60),
            (r#"{"seconds":null}"#, 60),
            (r#"{"seconds":5}"#, 5),
            (r#"{"seconds":90.5}"#, 91),
            (r#"{"seconds":5000000000}"#, 5_000_000_000),
            (r#"{"seconds":1e300}"#, i64::MAX),
        ] {
            assert_eq!(renew_seconds(body.as_bytes()), Ok(want), "{body}");
        }
        for body in [r#"{"seconds":"90"}"#, r#"{"seconds":true}"#, "seconds=90"] {
            assert!(renew_seconds(body.as_bytes()).is_err(), "{body}");
        }
    }
}
