//! Room for request bodies before they are read (2.12).
//!
//! The router lets every route read a body of up to `QUEEN_MAX_BODY_BYTES`
//! (64 MiB) into memory. Push and transaction take the push admission budget
//! by `Content-Length` BEFORE their body is read (`handlers::raft::admit_edge`,
//! [`crate::rsm::admit`]); until 2.12 nothing else did, so a few dozen 64 MiB
//! ack bodies (or KV batches, or fetch asks) read at once could take a node
//! down. This layer gives every other route a bound, by what its body is:
//!
//! | Class | Routes | Bound |
//! |---|---|---|
//! | admitted | `POST /api/v1/push`, `/api/v1/transaction` | the push admission budget (`admit_edge`) |
//! | small | names and ids only: membership, auth, stats refresh, ephemeral reset and `_leaving`, connector resync, seeks, a group's subscription, a message retry, a DLQ replay, streams claim, configure, quotas, the system switches, link promote, every `GET`/`HEAD` | `QUEEN_SMALL_BODY_MAX_KB` (64): larger is `413` |
//! | drain | acks, ack batches, lease renewals, nacks, the ephemeral ack, every `DELETE` | the drain budget (`QUEEN_DRAIN_BODY_BUDGET_MB`), never behind pushes nor read asks |
//! | read | fetch, fetch offsets, feed, KV list, partitions changed, streams state get and partitions | the ask budget (`QUEEN_ASK_BODY_BUDGET_MB`): a long poll holds its room while it waits, so asks never share room with acks |
//! | write | everything else that carries a body (KV, locks, timers, traces, streams cycle, ephemeral push, admin, the Phase-2 routes) | the push admission budget, as a push |
//!
//! A body of at most `QUEEN_BODY_FREE_KB` (8 KiB) takes no budget: a normal
//! ack, renewal or KV put pays nothing and is never refused here. A larger
//! one takes its `Content-Length` of room first (waiting up to the budget's
//! hold, then `429` + `Retry-After`), and holds it until its handler answered.
//! A body's size is its `Content-Length`, else what the body itself says
//! (`size_hint().exact()`: a request made inside the process, by the Kafka
//! facade's router calls or the embedded proxy, has a body and no header;
//! the layer then writes the header, so `admit_edge` charges a push its real
//! size too). A body of unknown size (chunked) is charged
//! `QUEEN_CHUNKED_BODY_MAX_KB` (1024) and cut at that size (`413`), a push
//! or a transaction included (charged [`crate::rsm::admit::UNKNOWN_LEN_BYTES`],
//! 1 MiB, and cut there): an unknown length can no longer read 64 MiB on a
//! small charge.
//!
//! What this leaves unbounded, by design: bodies of at most 8 KiB, one per
//! open connection (`QUEEN_MAX_CONNECTIONS`, 20,000: 160 MiB at worst).
//!
//! A body that stops arriving (2.12, OFF by default): with
//! `QUEEN_HTTP_BODY_STALL_MS` set (30,000 is a sensible value; 0 or unset =
//! off), a body being read that receives no byte for that long ends the
//! request with `408` and the connection is closed. The head has its own
//! limit (`port_header_read_timeout`) and an answer the client does not read
//! has its own (`QUEEN_HTTP_WRITE_STALL_MS`); without this one a client that
//! sent its headers and then a byte a minute, or nothing, holds a
//! connection, a handler and the body's room in a budget for as long as it
//! likes. An idle keep-alive connection is not a body being read and is
//! never touched; a slow upload that keeps moving is never cut.
//!
//! Why it is off by default: watching every body costs speed. Measured on
//! the 3-node test cluster on 2026-12-01, at the load both 2.11.0 and 2.12
//! carry (32x: 4,576 messages a second with their pops and acks), with the
//! watch on every push, ack and transaction took about 3 ms longer, the
//! consumers fell behind and the end-to-end p99 went from 40-80 ms to 1-5 s;
//! with it off the same build carried the load as before. The cause of the
//! 3 ms is not found yet (the watch wraps the body in a stream with a timer
//! around every chunk). Until it is, a deployment that needs the limit (a
//! public port, untrusted clients) turns it on and pays for it; a slow body
//! holds one connection of `QUEEN_MAX_CONNECTIONS` and at most its class's
//! room in a budget, which is bounded either way.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::OnceLock;
use std::time::Duration;

use crate::membudget::ByteBudget;

const KIB: u64 = 1024;
const MIB: u64 = 1 << 20;

/// What a route's body is, for its bound.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BodyClass {
    /// Push and transaction: `admit_edge` took room already.
    Admitted,
    /// A few names and ids: a small fixed cap.
    Small,
    /// What drains (acks, renewals, deletes): the drain budget.
    Drain,
    /// The ask of a read: the ask budget.
    Read,
    /// What adds data: the push admission budget.
    Write,
}

/// The class of `method path`.
pub fn body_class(method: &axum::http::Method, path: &str) -> BodyClass {
    use axum::http::Method;
    if *method == Method::GET || *method == Method::HEAD || *method == Method::OPTIONS {
        return BodyClass::Small;
    }
    if *method == Method::DELETE {
        return BodyClass::Drain;
    }
    match path {
        "/api/v1/push" | "/api/v1/transaction" => return BodyClass::Admitted,
        "/api/v1/ack" | "/api/v1/ack/batch" | "/api/v1/ephemeral/ack" => return BodyClass::Drain,
        "/api/v1/fetch"
        | "/api/v1/fetch/offsets"
        | "/api/v1/feed"
        | "/api/v1/partitions/changed"
        | "/api/v1/resources/kv/list"
        | "/streams/v1/state/get"
        | "/streams/v1/state/partitions" => return BodyClass::Read,
        "/api/v1/stats/refresh"
        | "/auth/logout"
        | "/api/v1/ephemeral/reset"
        | "/api/v1/ephemeral/_leaving"
        | "/api/v1/configure"
        | "/api/v1/ephemeral/configure"
        | "/api/v1/resources/quota"
        | "/api/v1/system/quota"
        | "/api/v1/system/quotas"
        | "/api/v1/system/kv-timers"
        | "/api/v1/system/ephemeral"
        | "/api/v1/system/link/promote"
        | "/streams/v1/claim" => return BodyClass::Small,
        _ => {}
    }
    if path.starts_with("/api/v1/lease/") || path.contains("/nack") || path.ends_with("/extend") {
        return BodyClass::Drain;
    }
    // Seeks, a group's subscription, a message retry, a DLQ replay: a few
    // names and a position, and what they do drains or moves, never adds.
    if path.starts_with("/api/v1/system/raft/membership")
        || path.starts_with("/auth/")
        || (path.starts_with("/api/v1/connectors/") && path.ends_with("/resync"))
        || (path.starts_with("/api/v1/consumer-groups/")
            && (path.ends_with("/seek") || path.ends_with("/subscription")))
        || (path.starts_with("/api/v1/messages/") && path.ends_with("/retry"))
        || (path.starts_with("/api/v1/dlq/") && path.ends_with("/replay"))
    {
        return BodyClass::Small;
    }
    BodyClass::Write
}

fn env_kb(key: &str, default_kb: u64) -> u64 {
    std::env::var(key)
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .unwrap_or(default_kb)
        .saturating_mul(KIB)
}

/// The limits, read once.
#[derive(Clone, Copy, Debug)]
pub struct BodyLimits {
    /// `QUEEN_BODY_FREE_KB` (default 8): a body this small takes no budget.
    pub free_bytes: u64,
    /// `QUEEN_SMALL_BODY_MAX_KB` (default 64): the cap of a [`BodyClass::Small`] route.
    pub small_max_bytes: u64,
    /// `QUEEN_CHUNKED_BODY_MAX_KB` (default 1024): what a body with no
    /// `Content-Length` is charged, and the most it may carry.
    pub chunked_max_bytes: u64,
    /// How long a body waits for room in the drain budget before `429`.
    pub drain_hold: Duration,
    /// `QUEEN_HTTP_BODY_STALL_MS` (default 0 = off): a body being read that
    /// receives no byte for this long ends its request (`408`). What it
    /// costs: about 3 ms on every request with a body under load (measured,
    /// see the module's notes), and a client that pauses its upload longer
    /// than this (a stalled network, a producer stopped mid-body) has its
    /// request cut and sends it again.
    pub body_stall: Option<Duration>,
}

impl BodyLimits {
    pub fn from_env() -> BodyLimits {
        static V: OnceLock<BodyLimits> = OnceLock::new();
        *V.get_or_init(|| BodyLimits {
            free_bytes: env_kb("QUEEN_BODY_FREE_KB", 8),
            small_max_bytes: env_kb("QUEEN_SMALL_BODY_MAX_KB", 64).max(KIB),
            chunked_max_bytes: env_kb("QUEEN_CHUNKED_BODY_MAX_KB", 1024).max(KIB),
            drain_hold: Duration::from_secs(5),
            body_stall: {
                let ms = std::env::var("QUEEN_HTTP_BODY_STALL_MS")
                    .ok()
                    .and_then(|v| v.trim().parse::<u64>().ok())
                    .unwrap_or(0);
                (ms > 0).then(|| Duration::from_millis(ms))
            },
        })
    }
}

/// Requests ended `408` because their body stopped arriving.
static BODY_STALL_CUTS: AtomicU64 = AtomicU64::new(0);

/// Requests ended `408` because their body received no byte for
/// `QUEEN_HTTP_BODY_STALL_MS`, for the metrics.
pub fn body_stall_cuts() -> u64 {
    BODY_STALL_CUTS.load(Ordering::Relaxed)
}

/// `body`, failing once it has received no byte for `stall` while its
/// reader waits for one, and saying so on `stalled`. The clock runs only
/// while the body is read and has nothing: a handler that has not started
/// reading never arms it, and a chunk already in memory never waits.
#[cfg(feature = "server")]
fn watch_stall(
    body: axum::body::Body,
    stall: Duration,
    stalled: std::sync::Arc<std::sync::atomic::AtomicBool>,
) -> axum::body::Body {
    use futures_util::StreamExt;
    let chunks = body.into_data_stream();
    let watched = futures_util::stream::unfold(Some(chunks), move |chunks| {
        let stalled = stalled.clone();
        async move {
            let mut chunks = chunks?;
            match tokio::time::timeout(stall, chunks.next()).await {
                Ok(Some(Ok(bytes))) => Some((Ok(bytes), Some(chunks))),
                Ok(Some(Err(e))) => Some((Err(axum::BoxError::from(e)), None)),
                Ok(None) => None,
                Err(_) => {
                    stalled.store(true, Ordering::Relaxed);
                    let why = format!(
                        "the request body received no byte for {} ms",
                        stall.as_millis()
                    );
                    Some((Err(axum::BoxError::from(why)), None))
                }
            }
        }
    });
    axum::body::Body::from_stream(watched)
}

/// `QUEEN_DRAIN_BODY_BUDGET_MB` (default: 4% of the memory plan, 16 MiB to
/// 512 MiB): the bodies of acks, renewals, deletes and read asks larger than
/// `QUEEN_BODY_FREE_KB` being read and handled at once, node-wide. Its own,
/// so a drain never waits behind pushes; what it costs is a large ack batch
/// waiting (up to 5 s, then `429`) while others hold it.
pub fn drain_budget() -> &'static ByteBudget {
    static B: OnceLock<ByteBudget> = OnceLock::new();
    B.get_or_init(|| {
        let cap = std::env::var("QUEEN_DRAIN_BODY_BUDGET_MB")
            .ok()
            .and_then(|v| v.trim().parse::<u64>().ok())
            .filter(|mb| *mb > 0)
            .map(|mb| mb.saturating_mul(MIB))
            .unwrap_or_else(|| crate::membudget::share(4, 16 * MIB, 512 * MIB));
        ByteBudget::new("drain_bodies", cap)
    })
}

/// `QUEEN_ASK_BODY_BUDGET_MB` (default: 2% of the memory plan, 8 MiB to
/// 256 MiB): the asks of reads (fetch, feed, KV list, streams state) larger
/// than `QUEEN_BODY_FREE_KB`, held until their answer, long polls included.
/// Its own, so parked long polls never take an ack's room; what it costs is
/// a large ask waiting (up to 5 s, then `429`) while others hold it.
pub fn ask_budget() -> &'static ByteBudget {
    static B: OnceLock<ByteBudget> = OnceLock::new();
    B.get_or_init(|| {
        let cap = std::env::var("QUEEN_ASK_BODY_BUDGET_MB")
            .ok()
            .and_then(|v| v.trim().parse::<u64>().ok())
            .filter(|mb| *mb > 0)
            .map(|mb| mb.saturating_mul(MIB))
            .unwrap_or_else(|| crate::membudget::share(2, 8 * MIB, 256 * MIB));
        ByteBudget::new("ask_bodies", cap)
    })
}

/// The budgets the layer takes room in.
#[derive(Clone, Copy)]
pub struct Budgets<'a> {
    pub drain: &'a ByteBudget,
    pub ask: &'a ByteBudget,
    pub admit: Option<&'a crate::rsm::admit::AdmitGate>,
}

/// What the layer decides for one request, before its body is read.
#[derive(Debug, PartialEq, Eq)]
pub enum Plan {
    /// Read it as it is.
    Pass,
    /// Refuse it at once: `413`.
    TooLarge,
    /// Take this many bytes of the drain budget first.
    Drain(u64),
    /// Take this many bytes of the ask budget first.
    Ask(u64),
    /// Take this many bytes of the push admission budget first.
    Write(u64),
}

/// The decision for a body of `len` bytes (`None`: chunked) on a route of
/// `class`. Also says whether the body must be cut at the charge (chunked).
pub fn plan(class: BodyClass, len: Option<u64>, l: &BodyLimits) -> (Plan, Option<u64>) {
    let (charge, cut) = match len {
        Some(n) => (n, None),
        None => (l.chunked_max_bytes, Some(l.chunked_max_bytes)),
    };
    let p = match class {
        // `admit_edge` charges a push of unknown size `UNKNOWN_LEN_BYTES`:
        // cut there.
        BodyClass::Admitted => {
            return (
                Plan::Pass,
                len.is_none()
                    .then_some(crate::rsm::admit::UNKNOWN_LEN_BYTES as u64),
            )
        }
        BodyClass::Small if len == Some(0) => return (Plan::Pass, None),
        BodyClass::Small => {
            let cap = l.small_max_bytes;
            return match len {
                Some(n) if n > cap => (Plan::TooLarge, None),
                Some(_) => (Plan::Pass, None),
                None => (Plan::Pass, Some(cap)),
            };
        }
        _ if len.is_some_and(|n| n <= l.free_bytes) => Plan::Pass,
        BodyClass::Drain => Plan::Drain(charge),
        BodyClass::Read => Plan::Ask(charge),
        BodyClass::Write => Plan::Write(charge),
    };
    (p, cut)
}

/// The layer (`handlers::raft::build_raft_router`), over the process's
/// budgets.
#[cfg(feature = "server")]
pub async fn body_edge(
    req: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    body_edge_with(
        req,
        next,
        &BodyLimits::from_env(),
        Budgets {
            drain: drain_budget(),
            ask: ask_budget(),
            admit: crate::rsm::admit::global(),
        },
    )
    .await
}

/// [`body_edge`] over given limits and budgets (tests).
#[cfg(feature = "server")]
pub async fn body_edge_with(
    req: axum::extract::Request,
    next: axum::middleware::Next,
    limits: &BodyLimits,
    budgets: Budgets<'_>,
) -> axum::response::Response {
    use axum::body::HttpBody;
    use axum::response::IntoResponse;
    let mut req = req;
    let class = body_class(req.method(), req.uri().path());
    let header = req
        .headers()
        .get(axum::http::header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.trim().parse::<u64>().ok());
    // No header: the body's own size. A request made inside the process
    // (the Kafka facade's router calls, the embedded proxy) carries a body
    // and no header; an exact size is its length, and the header is written
    // for the layers inside (`admit_edge` charges a push by it). An unknown
    // size is a chunked body.
    let len = match header {
        Some(n) => Some(n),
        None => {
            let exact = req.body().size_hint().exact();
            if let Some(n) = exact.filter(|n| *n > 0) {
                req.headers_mut().insert(
                    axum::http::header::CONTENT_LENGTH,
                    axum::http::HeaderValue::from(n),
                );
            }
            exact
        }
    };
    let (p, cut) = plan(class, len, limits);
    let req = match cut {
        Some(n) => req.map(|b| axum::body::Body::new(http_body_util::Limited::new(b, n as usize))),
        None => req,
    };
    // A body still to come is watched while it is read (`watch_stall`); a
    // request without one (every pop) pays nothing for it.
    let mut stalled: Option<std::sync::Arc<std::sync::atomic::AtomicBool>> = None;
    let req = match limits.body_stall {
        Some(stall) if !req.body().is_end_stream() => {
            let flag = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
            stalled = Some(flag.clone());
            req.map(|b| watch_stall(b, stall, flag))
        }
        _ => req,
    };
    let resp = match p {
        Plan::Pass => next.run(req).await,
        Plan::TooLarge => too_large(limits.small_max_bytes).into_response(),
        Plan::Drain(n) | Plan::Ask(n) => {
            let budget = if matches!(p, Plan::Drain(_)) {
                budgets.drain
            } else {
                budgets.ask
            };
            match budget.acquire(n as usize, limits.drain_hold).await {
                Ok(permit) => {
                    let resp = next.run(req).await;
                    drop(permit);
                    resp
                }
                Err(_) => overloaded(),
            }
        }
        Plan::Write(n) => match budgets.admit {
            None => next.run(req).await,
            Some(gate) => match gate.admit(n as usize).await {
                // The facade sees the request as admitted: it does not take
                // the command's room a second time.
                Ok(_admitted) => crate::rsm::admit::pre_admitted_scope(next.run(req)).await,
                Err(o) => {
                    crate::handlers::raft::err_response(crate::rsm::facade::RsmError::Overloaded {
                        retry_after_s: o.retry_after_s,
                    })
                }
            },
        },
    };
    // Whatever the handler made of the failed read (400 for most), the
    // client is told the body stopped, and the connection is not kept: the
    // rest of that body may still come down it.
    match (limits.body_stall, stalled) {
        (Some(stall), Some(flag)) if flag.load(Ordering::Relaxed) => {
            BODY_STALL_CUTS.fetch_add(1, Ordering::Relaxed);
            body_stalled(stall)
        }
        _ => resp,
    }
}

#[cfg(feature = "server")]
fn body_stalled(stall: Duration) -> axum::response::Response {
    use axum::response::IntoResponse;
    (
        axum::http::StatusCode::REQUEST_TIMEOUT,
        [
            (axum::http::header::CONTENT_TYPE, "application/json"),
            (axum::http::header::CONNECTION, "close"),
        ],
        format!(
            "{{\"error\":\"the request body stopped arriving: no byte for {} ms (QUEEN_HTTP_BODY_STALL_MS); send the request again\",\"code\":\"body_stalled\"}}",
            stall.as_millis()
        ),
    )
        .into_response()
}

#[cfg(feature = "server")]
fn too_large(
    cap: u64,
) -> (
    axum::http::StatusCode,
    [(axum::http::HeaderName, &'static str); 1],
    String,
) {
    (
        axum::http::StatusCode::PAYLOAD_TOO_LARGE,
        [(axum::http::header::CONTENT_TYPE, "application/json")],
        format!(
            "{{\"error\":\"this route takes a body of at most {cap} bytes (QUEEN_SMALL_BODY_MAX_KB)\",\"code\":\"body_too_large\"}}"
        ),
    )
}

#[cfg(feature = "server")]
fn overloaded() -> axum::response::Response {
    crate::handlers::raft::err_response(crate::rsm::facade::RsmError::Overloaded {
        retry_after_s: crate::memguard::retry_after_s(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::Method;

    fn limits() -> BodyLimits {
        BodyLimits {
            free_bytes: 8 * KIB,
            small_max_bytes: 64 * KIB,
            chunked_max_bytes: 1024 * KIB,
            drain_hold: Duration::from_millis(200),
            body_stall: None,
        }
    }

    #[test]
    fn every_route_has_a_class() {
        let post = |p: &str| body_class(&Method::POST, p);
        assert_eq!(post("/api/v1/push"), BodyClass::Admitted);
        assert_eq!(post("/api/v1/transaction"), BodyClass::Admitted);
        assert_eq!(post("/api/v1/ack"), BodyClass::Drain);
        assert_eq!(post("/api/v1/ack/batch"), BodyClass::Drain);
        assert_eq!(post("/api/v1/lease/abc/extend"), BodyClass::Drain);
        assert_eq!(post("/api/v1/ephemeral/ack"), BodyClass::Drain);
        assert_eq!(
            body_class(&Method::DELETE, "/api/v1/kv/ns/k"),
            BodyClass::Drain
        );
        assert_eq!(post("/api/v1/fetch"), BodyClass::Read);
        assert_eq!(post("/api/v1/feed"), BodyClass::Read);
        assert_eq!(post("/streams/v1/state/get"), BodyClass::Read);
        assert_eq!(post("/api/v1/kv"), BodyClass::Write);
        assert_eq!(
            body_class(&Method::PUT, "/api/v1/kv/ns/k"),
            BodyClass::Write
        );
        assert_eq!(post("/api/v1/locks"), BodyClass::Write);
        assert_eq!(post("/api/v1/timers"), BodyClass::Write);
        assert_eq!(post("/api/v1/traces"), BodyClass::Write);
        assert_eq!(post("/streams/v1/cycle"), BodyClass::Write);
        assert_eq!(post("/api/v1/ephemeral/push"), BodyClass::Write);
        assert_eq!(
            post("/api/v1/system/raft/membership/learners"),
            BodyClass::Small
        );
        assert_eq!(post("/api/v1/stats/refresh"), BodyClass::Small);
        assert_eq!(post("/api/v1/connectors/x/resync"), BodyClass::Small);
        assert_eq!(body_class(&Method::GET, "/api/v1/pop"), BodyClass::Small);
        // Phase-2 routes that drain or read are never writes (they would
        // wait behind pushes).
        assert_eq!(post("/api/v1/fetch/offsets"), BodyClass::Read);
        assert_eq!(post("/api/v1/partitions/changed"), BodyClass::Read);
        assert_eq!(post("/streams/v1/state/partitions"), BodyClass::Read);
        assert_eq!(
            post("/api/v1/consumer-groups/g/queues/q/seek"),
            BodyClass::Small
        );
        assert_eq!(
            post("/api/v1/consumer-groups/g/queues/q/partitions/p/seek"),
            BodyClass::Small
        );
        assert_eq!(
            post("/api/v1/consumer-groups/g/subscription"),
            BodyClass::Small
        );
        assert_eq!(post("/api/v1/messages/3/t1/retry"), BodyClass::Small);
        assert_eq!(post("/api/v1/dlq/abc/replay"), BodyClass::Small);
        assert_eq!(post("/streams/v1/claim"), BodyClass::Small);
        assert_eq!(post("/api/v1/configure"), BodyClass::Small);
        assert_eq!(body_class(&Method::DELETE, "/api/v1/dlq"), BodyClass::Drain);
    }

    #[test]
    fn a_normal_body_pays_nothing_and_a_large_one_takes_room() {
        let l = limits();
        // A normal ack, renewal or KV put: no budget, never refused.
        assert_eq!(plan(BodyClass::Drain, Some(300), &l), (Plan::Pass, None));
        assert_eq!(
            plan(BodyClass::Write, Some(8 * KIB), &l),
            (Plan::Pass, None)
        );
        // A 64 MiB ack batch takes its size of the drain budget first.
        assert_eq!(
            plan(BodyClass::Drain, Some(64 * MIB), &l),
            (Plan::Drain(64 * MIB), None)
        );
        assert_eq!(plan(BodyClass::Read, Some(MIB), &l), (Plan::Ask(MIB), None));
        assert_eq!(
            plan(BodyClass::Write, Some(MIB), &l),
            (Plan::Write(MIB), None)
        );
        // A small route refuses megabytes at once.
        assert_eq!(
            plan(BodyClass::Small, Some(MIB), &l),
            (Plan::TooLarge, None)
        );
        assert_eq!(plan(BodyClass::Small, Some(100), &l), (Plan::Pass, None));
        // Chunked: charged the chunked maximum, and cut there.
        assert_eq!(
            plan(BodyClass::Drain, None, &l),
            (Plan::Drain(MIB), Some(MIB))
        );
        assert_eq!(
            plan(BodyClass::Small, None, &l),
            (Plan::Pass, Some(64 * KIB))
        );
        // Push and transaction: admit_edge's.
        assert_eq!(
            plan(BodyClass::Admitted, Some(64 * MIB), &l),
            (Plan::Pass, None)
        );
    }

    /// Bodies being read at once on drain routes stay within the drain
    /// budget: with room for one 1 MiB ack batch, a second one waits and is
    /// refused `429` while the first is in its handler; a small ack still
    /// passes at once; a megabyte on a small route is `413`; a chunked body
    /// past its charge is `413`. Without the layer all of them were read.
    // `tower` (its `oneshot`) is linked with the `kafka` feature, a default.
    #[cfg(feature = "kafka")]
    #[tokio::test]
    async fn large_bodies_are_bounded_before_they_are_read() {
        use axum::body::Body;
        use axum::http::{Request, StatusCode};
        use std::sync::Arc;
        use tower::ServiceExt;
        let drain: &'static ByteBudget = Box::leak(Box::new(ByteBudget::new("t", MIB)));
        let ask: &'static ByteBudget = Box::leak(Box::new(ByteBudget::new("a", MIB)));
        let gate = Arc::new(tokio::sync::Notify::new());
        let g = gate.clone();
        let app = axum::Router::new()
            .route(
                "/api/v1/ack/batch",
                axum::routing::post(move |b: axum::body::Bytes| {
                    let g = g.clone();
                    async move {
                        if b.len() > 1000 {
                            g.notified().await;
                        }
                        b.len().to_string()
                    }
                }),
            )
            .route(
                "/api/v1/stats/refresh",
                axum::routing::post(|b: axum::body::Bytes| async move { b.len().to_string() }),
            )
            .layer(axum::extract::DefaultBodyLimit::max(64 << 20))
            .layer(axum::middleware::from_fn(move |req, next| async move {
                body_edge_with(
                    req,
                    next,
                    &limits(),
                    Budgets {
                        drain,
                        ask,
                        admit: None,
                    },
                )
                .await
            }));
        let big = || {
            Request::post("/api/v1/ack/batch")
                .header("content-length", MIB.to_string())
                .body(Body::from(vec![b'x'; MIB as usize]))
                .unwrap()
        };
        let first = tokio::spawn(app.clone().oneshot(big()));
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(drain.stats().held_bytes, MIB, "the first holds its room");
        let second = app.clone().oneshot(big()).await.unwrap();
        assert_eq!(second.status(), StatusCode::TOO_MANY_REQUESTS);
        let small = app
            .clone()
            .oneshot(
                Request::post("/api/v1/ack/batch")
                    .header("content-length", "3")
                    .body(Body::from("abc"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            small.status(),
            StatusCode::OK,
            "a normal ack is never refused"
        );
        gate.notify_waiters();
        assert_eq!(first.await.unwrap().unwrap().status(), StatusCode::OK);
        assert_eq!(drain.stats().held_bytes, 0, "given back after the answer");
        let tiny_route = app
            .clone()
            .oneshot(
                Request::post("/api/v1/stats/refresh")
                    .header("content-length", MIB.to_string())
                    .body(Body::from(vec![b'x'; MIB as usize]))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(tiny_route.status(), StatusCode::PAYLOAD_TOO_LARGE);
        // Chunked, past the 64 KiB a small route takes.
        let chunks = futures_util::stream::iter(
            (0..100).map(|_| Ok::<_, std::io::Error>(axum::body::Bytes::from(vec![b'x'; 1024]))),
        );
        let chunked = app
            .clone()
            .oneshot(
                Request::post("/api/v1/stats/refresh")
                    .header("transfer-encoding", "chunked")
                    .body(Body::from_stream(chunks))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(chunked.status(), StatusCode::PAYLOAD_TOO_LARGE);
    }

    /// Parked long polls hold the ASK budget, never the drain budget: with
    /// the ask budget full of parked 20 KB asks, a 100 KB ack batch passes at
    /// once.
    #[cfg(feature = "kafka")]
    #[tokio::test]
    async fn acks_never_wait_behind_read_asks() {
        use axum::body::Body;
        use axum::http::{Request, StatusCode};
        use std::sync::Arc;
        use tower::ServiceExt;
        let drain: &'static ByteBudget = Box::leak(Box::new(ByteBudget::new("d", 100 * KIB)));
        let ask: &'static ByteBudget = Box::leak(Box::new(ByteBudget::new("a", 100 * KIB)));
        let park = Arc::new(tokio::sync::Notify::new());
        let p = park.clone();
        let app = axum::Router::new()
            .route(
                "/api/v1/fetch",
                axum::routing::post(move |_b: axum::body::Bytes| {
                    let p = p.clone();
                    async move {
                        p.notified().await;
                        "data"
                    }
                }),
            )
            .route(
                "/api/v1/ack/batch",
                axum::routing::post(|b: axum::body::Bytes| async move { b.len().to_string() }),
            )
            .layer(axum::middleware::from_fn(move |req, next| async move {
                body_edge_with(
                    req,
                    next,
                    &limits(),
                    Budgets {
                        drain,
                        ask,
                        admit: None,
                    },
                )
                .await
            }));
        let ask_req = || {
            Request::post("/api/v1/fetch")
                .header("content-length", (20 * KIB).to_string())
                .body(Body::from(vec![b'x'; 20 * KIB as usize]))
                .unwrap()
        };
        let mut parked = Vec::new();
        for _ in 0..5 {
            parked.push(tokio::spawn(app.clone().oneshot(ask_req())));
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(
            ask.stats().held_bytes,
            100 * KIB,
            "the asks fill their budget"
        );
        let t0 = std::time::Instant::now();
        let ack = app
            .clone()
            .oneshot(
                Request::post("/api/v1/ack/batch")
                    .header("content-length", (100 * KIB).to_string())
                    .body(Body::from(vec![b'x'; 100 * KIB as usize]))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(ack.status(), StatusCode::OK);
        assert!(
            t0.elapsed() < Duration::from_millis(100),
            "at once: {:?}",
            t0.elapsed()
        );
        // A sixth ask waits in its own budget and is refused there.
        let sixth = app.clone().oneshot(ask_req()).await.unwrap();
        assert_eq!(sixth.status(), StatusCode::TOO_MANY_REQUESTS);
        park.notify_waiters();
        for h in parked {
            assert_eq!(h.await.unwrap().unwrap().status(), StatusCode::OK);
        }
    }

    /// A request made inside the process has a body and no header: it is
    /// sized by its body (`size_hint().exact()`), not taken for an empty one,
    /// and the header is written for the layers inside it.
    #[cfg(feature = "kafka")]
    #[tokio::test]
    async fn an_in_process_body_is_sized_by_itself() {
        use axum::body::Body;
        use axum::http::{Request, StatusCode};
        use tower::ServiceExt;
        let drain: &'static ByteBudget = Box::leak(Box::new(ByteBudget::new("d", MIB)));
        let ask: &'static ByteBudget = Box::leak(Box::new(ByteBudget::new("a", MIB)));
        let app = axum::Router::new()
            .route(
                "/api/v1/stats/refresh",
                axum::routing::post(|b: axum::body::Bytes| async move { b.len().to_string() }),
            )
            .route(
                "/api/v1/kv",
                axum::routing::post(
                    |h: axum::http::HeaderMap, b: axum::body::Bytes| async move {
                        format!(
                            "{} {}",
                            b.len(),
                            h.get("content-length")
                                .and_then(|v| v.to_str().ok())
                                .unwrap_or("-")
                        )
                    },
                ),
            )
            .layer(axum::extract::DefaultBodyLimit::max(64 << 20))
            .layer(axum::middleware::from_fn(move |req, next| async move {
                body_edge_with(
                    req,
                    next,
                    &limits(),
                    Budgets {
                        drain,
                        ask,
                        admit: None,
                    },
                )
                .await
            }));
        // 1 MiB, no header, on a small route: 413 by its real size.
        let r = app
            .clone()
            .oneshot(
                Request::post("/api/v1/stats/refresh")
                    .body(Body::from(vec![b'x'; MIB as usize]))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::PAYLOAD_TOO_LARGE);
        // A normal in-process body (exact size, no header) passes as before,
        // and the layers inside see its length.
        let r = app
            .clone()
            .oneshot(
                Request::post("/api/v1/kv")
                    .body(Body::from(r#"{"ops":[]}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::OK);
        let b = axum::body::to_bytes(r.into_body(), 1024).await.unwrap();
        assert_eq!(&b[..], b"10 10");
        // No body at all: passes on every class.
        let r = app
            .clone()
            .oneshot(
                Request::post("/api/v1/stats/refresh")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::OK);
    }

    #[test]
    fn a_push_of_unknown_length_is_cut_at_its_charge() {
        let l = limits();
        assert_eq!(
            plan(BodyClass::Admitted, None, &l),
            (
                Plan::Pass,
                Some(crate::rsm::admit::UNKNOWN_LEN_BYTES as u64)
            )
        );
        assert_eq!(
            plan(BodyClass::Admitted, Some(64 * MIB), &l),
            (Plan::Pass, None)
        );
    }

    /// An app whose `/api/v1/kv` reads its body whole, behind the layer
    /// with `stall` as `QUEEN_HTTP_BODY_STALL_MS`.
    #[cfg(feature = "kafka")]
    fn stall_app(stall: Option<Duration>) -> axum::Router {
        let drain: &'static ByteBudget = Box::leak(Box::new(ByteBudget::new("d", MIB)));
        let ask: &'static ByteBudget = Box::leak(Box::new(ByteBudget::new("a", MIB)));
        axum::Router::new()
            .route(
                "/api/v1/kv",
                axum::routing::post(|b: axum::body::Bytes| async move { b.len().to_string() }),
            )
            .layer(axum::middleware::from_fn(move |req, next| async move {
                let l = BodyLimits {
                    body_stall: stall,
                    ..limits()
                };
                body_edge_with(
                    req,
                    next,
                    &l,
                    Budgets {
                        drain,
                        ask,
                        admit: None,
                    },
                )
                .await
            }))
    }

    /// A request of 100 announced bytes: `head` of them, then `trickle`
    /// one-byte chunks `every` apart, then (when `stall`) nothing more, ever.
    #[cfg(feature = "kafka")]
    fn slow_body(
        head: usize,
        trickle: usize,
        every: Duration,
        stall: bool,
    ) -> axum::http::Request<axum::body::Body> {
        use futures_util::StreamExt;
        let first = futures_util::stream::once(async move {
            Ok::<_, std::io::Error>(axum::body::Bytes::from(vec![b'x'; head]))
        });
        let drip = futures_util::stream::iter(0..trickle).then(move |_| async move {
            tokio::time::sleep(every).await;
            Ok::<_, std::io::Error>(axum::body::Bytes::from_static(b"x"))
        });
        let body = first.chain(drip);
        let len = if stall { 100 } else { head + trickle };
        let body = if stall {
            axum::body::Body::from_stream(body.chain(futures_util::stream::pending()))
        } else {
            axum::body::Body::from_stream(body)
        };
        axum::http::Request::post("/api/v1/kv")
            .header("content-length", len.to_string())
            .body(body)
            .unwrap()
    }

    /// 2.12 (fix B): a body that receives no byte for the limit ends its
    /// request `408`, and the connection is not kept. Until 2.12 the request
    /// was held for as long as the client liked.
    #[cfg(feature = "kafka")]
    #[tokio::test]
    async fn a_body_that_stops_arriving_is_cut_after_the_limit() {
        use axum::http::StatusCode;
        use tower::ServiceExt;
        let app = stall_app(Some(Duration::from_millis(150)));
        let cuts = body_stall_cuts();
        let t0 = std::time::Instant::now();
        let r = tokio::time::timeout(
            Duration::from_secs(3),
            app.oneshot(slow_body(10, 0, Duration::ZERO, true)),
        )
        .await
        .expect("cut, not held")
        .unwrap();
        assert_eq!(r.status(), StatusCode::REQUEST_TIMEOUT);
        assert!(
            t0.elapsed() >= Duration::from_millis(140),
            "{:?}",
            t0.elapsed()
        );
        assert_eq!(r.headers().get("connection").unwrap(), "close");
        let b = axum::body::to_bytes(r.into_body(), 4096).await.unwrap();
        assert!(String::from_utf8_lossy(&b).contains("body_stalled"));
        assert!(body_stall_cuts() > cuts, "counted");
    }

    /// 2.12 (fix B): a slow upload that keeps moving is never cut, even when
    /// it takes longer in all than the limit; on the same limit a body that
    /// stops is cut.
    #[cfg(feature = "kafka")]
    #[tokio::test]
    async fn a_body_that_trickles_is_not_cut() {
        use axum::http::StatusCode;
        use tower::ServiceExt;
        let app = stall_app(Some(Duration::from_millis(150)));
        let t0 = std::time::Instant::now();
        let r = app
            .clone()
            .oneshot(slow_body(10, 8, Duration::from_millis(50), false))
            .await
            .unwrap();
        assert!(
            t0.elapsed() >= Duration::from_millis(300),
            "it took its time"
        );
        assert_eq!(r.status(), StatusCode::OK);
        let b = axum::body::to_bytes(r.into_body(), 64).await.unwrap();
        assert_eq!(&b[..], b"18");
        let r = tokio::time::timeout(
            Duration::from_secs(3),
            app.oneshot(slow_body(10, 2, Duration::from_millis(50), true)),
        )
        .await
        .expect("cut, not held")
        .unwrap();
        assert_eq!(r.status(), StatusCode::REQUEST_TIMEOUT);
    }

    /// 2.12 (fix B): without `QUEEN_HTTP_BODY_STALL_MS` (or with 0) there is
    /// no limit: a stopped body is held as before, while the same body is cut
    /// with a limit. Off is the default (the watch costs speed, see the
    /// module's notes).
    #[cfg(feature = "kafka")]
    #[tokio::test]
    async fn a_body_stall_limit_of_zero_is_off() {
        use axum::http::StatusCode;
        use tower::ServiceExt;
        let off = stall_app(None);
        let held = tokio::time::timeout(
            Duration::from_millis(600),
            off.oneshot(slow_body(10, 0, Duration::ZERO, true)),
        )
        .await;
        assert!(held.is_err(), "still reading after 600 ms");
        let on = stall_app(Some(Duration::from_millis(150)));
        let r = tokio::time::timeout(
            Duration::from_secs(3),
            on.oneshot(slow_body(10, 0, Duration::ZERO, true)),
        )
        .await
        .expect("cut, not held")
        .unwrap();
        assert_eq!(r.status(), StatusCode::REQUEST_TIMEOUT);
        assert!(
            BodyLimits::from_env().body_stall.is_none(),
            "off by default"
        );
    }
}
