//! BROKER → BROKER HTTP — EPHEMERAL_QUEUES.md §3.6.
//!
//! One pooled client, used by exactly one caller: the ephemeral handler, when a
//! (queue, partition) belongs to another broker of the same cell (§3.7) and the
//! request has to be relayed to its owner.
//!
//! ---------------------------------------------------------------------------
//! NO REQWEST, BY DESIGN (M2)
//!
//! The repository has one HTTP client pattern and this is a copy of it: the
//! proxy's `hyper_util::client::legacy::Client` (`proxy/src/main.rs`), with the
//! same two settings and for the same two reasons.
//!
//!   * `set_nodelay(true)` — every body on this path is small (a push item, a
//!     pop batch, an ack list) and Nagle would sit on it for up to ~40 ms
//!     waiting to coalesce, on a keep-alive pool with one request in flight.
//!     That would be a latency tax on the exact hop §7.6 exists to measure.
//!   * `pool_max_idle_per_host` — the peer set of a cell is tiny and stable, so
//!     the pool is reused rather than churned; a modest ceiling keeps the idle
//!     set bounded without ever closing a live connection.
//!
//! Adding a second HTTP stack (reqwest brings its own TLS, its own resolver and
//! its own runtime assumptions) to a binary that already links hyper through
//! axum would be paying twice for one capability.
//!
//! ---------------------------------------------------------------------------
//! WHAT THIS MODULE DELIBERATELY DOES NOT DO
//!
//! No retries, no circuit breaker, no health tracking. A forward is one attempt
//! against one address, and its failure is a 503 the caller renders — because on
//! this class the alternative to a fast honest failure is not durability, it is a
//! longer wait for the same answer. The ONE retry the design does allow (an
//! `owner_moved` re-hash, §3.6) is a placement decision and lives with the
//! placement code, not here.
//!
//! Plaintext `http` only. Mesh traffic is intra-cell — the same trust boundary
//! the TCP mesh's HMAC handshake assumes — and the peer address is advertised by
//! that authenticated handshake, never discovered from a request.

use std::time::Duration;

use axum::body::{Body, Bytes};
use axum::http::{HeaderMap, HeaderName, HeaderValue, Method, Request};
use http_body_util::BodyExt;

/// Cap on a relayed response body. Generous enough for the largest legal pop
/// (10 000 messages against the edge's body limit) and bounded so a hostile or
/// broken peer cannot make this broker buffer without limit on ITS behalf.
const MAX_RESPONSE_BYTES: usize = 64 * 1024 * 1024;

/// Marks a request as ALREADY FORWARDED (§3.6). A broker that sees it and finds
/// it is not the owner answers `owner_moved` instead of forwarding again, which
/// is what makes a forwarding loop unrepresentable rather than merely unlikely
/// during the seconds of membership disagreement §1.4 permits.
pub const FWD_HEADER: &str = "x-queen-eph-fwd";

/// Marks an ephemeral request relayed across sub-clusters (from a node whose
/// sub-cluster does not own the queue's namespace to a node of the owning
/// sub-cluster). Separate from [`FWD_HEADER`] so the owning sub-cluster can
/// still perform its single rendezvous hop to the owning node, while never
/// re-relaying across sub-clusters.
pub const SC_FWD_HEADER: &str = "x-queen-eph-sc-fwd";

/// The cluster's shared secret on the HTTP port (`QUEEN_RAFT_TOKEN`, the value
/// every Raft RPC already carries). A request presenting it comes from another
/// broker of this cluster: a relayed ephemeral request, a ring hand-over, a
/// drain notice. The proxy strips it from client requests.
pub const TOKEN_HEADER: &str = "x-queen-raft-token";

/// `QUEEN_RAFT_TOKEN`, read once ([`cluster_token`]).
static TOKEN: std::sync::OnceLock<Option<String>> = std::sync::OnceLock::new();

/// `QUEEN_RAFT_TOKEN`, read once. `None` when unset or blank: a cluster without
/// a token (a dev cluster) has no credential for broker-to-broker calls.
fn cluster_token() -> Option<&'static str> {
    TOKEN
        .get_or_init(|| {
            let set = std::env::var("QUEEN_RAFT_TOKEN")
                .ok()
                .filter(|t| !t.trim().is_empty());
            // Every test of the process shares this value, and most don't know
            // that they read it: it is [`TEST_TOKEN`] whichever comes first.
            #[cfg(test)]
            let set = set.or_else(|| Some(TEST_TOKEN.to_string()));
            set
        })
        .as_deref()
}

/// Does `h` carry `want`? `false` when there is nothing to match. Compared in
/// constant time: it is a credential.
fn token_ok(want: Option<&str>, h: &HeaderMap) -> bool {
    let (Some(want), Some(got)) = (want, h.get(TOKEN_HEADER)) else {
        return false;
    };
    let (a, b) = (want.as_bytes(), got.as_bytes());
    if a.len() != b.len() {
        return false;
    }
    a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

/// Does this request carry the cluster token? Always `false` when no token is
/// configured.
pub fn token_matches(h: &HeaderMap) -> bool {
    token_ok(cluster_token(), h)
}

/// Was this request relayed by another broker, and may it be believed?
///
/// The mark alone used to be enough, and a client could set it: a relayed push
/// skips the per-tenant rate charge. With a token configured the mark counts
/// only next to the token; without one (a dev cluster) the mark alone, as before.
pub fn forwarded(h: &HeaderMap) -> bool {
    if !h.contains_key(FWD_HEADER) {
        return false;
    }
    match cluster_token() {
        Some(_) => token_matches(h),
        None => true,
    }
}

/// Was this request already relayed from another sub-cluster?
pub fn sub_cluster_forwarded(h: &HeaderMap) -> bool {
    if !h.contains_key(SC_FWD_HEADER) {
        return false;
    }
    match cluster_token() {
        Some(_) => token_matches(h),
        None => true,
    }
}

/// A relay PROVEN to come from another broker of this cluster: a forward
/// mark and the cluster token. Unlike [`forwarded`] it is never true without a
/// configured token, because of what it unlocks: the tenant the relay names
/// (`tenant.rs`), believed whatever `QUEEN_TENANCY_HEADER` says, and the
/// broker router behind a proxy that shares PORT (`proxy_embed.rs`). A
/// client that sets the mark alone gets neither.
pub fn verified_relay(h: &HeaderMap) -> bool {
    relay_proven(cluster_token(), h)
}

fn relay_proven(want: Option<&str>, h: &HeaderMap) -> bool {
    (h.contains_key(FWD_HEADER) || h.contains_key(SC_FWD_HEADER)) && token_ok(want, h)
}

/// Is `path` one that a broker of this cluster calls on another? The
/// ephemeral requests it relays to their owner and the brokers' own about
/// them (`handlers/ephemeral.rs`), a feed read that a leader hands to a
/// follower and a stream claim that a follower hands to its leader
/// (`relay_to_serving_node` in `handlers/raft.rs`), and a Kafka transaction's
/// records on their way to its coordinator (`kafka_inproc.rs`).
///
/// On these alone a proven relay ([`verified_relay`]) passes where a client
/// would need a credential: PORT behind the proxy that shares it
/// (`proxy_embed.rs`), and PORT with `JWT_ENABLED` (`auth.rs`).
pub fn is_peer_path(path: &str) -> bool {
    path.starts_with("/api/v1/ephemeral/")
        || matches!(
            path,
            "/api/v1/feed" | "/streams/v1/claim" | "/api/v1/kafka/_txn/stage"
        )
}

/// The cluster token of a test process ([`cluster_token`]).
#[cfg(test)]
const TEST_TOKEN: &str = "test-cluster-token";

/// The token for a test that needs one. Panics when the environment sets
/// another `QUEEN_RAFT_TOKEN`.
#[cfg(test)]
pub(crate) fn test_token() -> &'static str {
    let t = cluster_token().expect("a test process has a cluster token");
    assert_eq!(t, TEST_TOKEN, "QUEEN_RAFT_TOKEN is set in the environment");
    t
}

/// The headers that make a request this broker sends to a peer recognisable
/// as internal: the forward mark, and the token when one is configured.
pub fn internal_headers() -> Vec<(HeaderName, HeaderValue)> {
    let mut out = Vec::with_capacity(2);
    out.push((
        HeaderName::from_static(FWD_HEADER),
        HeaderValue::from_static("1"),
    ));
    if let Some(t) = cluster_token() {
        if let Ok(v) = HeaderValue::from_str(t) {
            out.push((HeaderName::from_static(TOKEN_HEADER), v));
        }
    }
    out
}

/// The headers for a sub-cluster-to-sub-cluster ephemeral relay
/// ([`SC_FWD_HEADER`] plus the cluster token when configured).
pub fn sub_cluster_headers() -> Vec<(HeaderName, HeaderValue)> {
    let mut out = Vec::with_capacity(2);
    out.push((
        HeaderName::from_static(SC_FWD_HEADER),
        HeaderValue::from_static("1"),
    ));
    if let Some(t) = cluster_token() {
        if let Ok(v) = HeaderValue::from_str(t) {
            out.push((HeaderName::from_static(TOKEN_HEADER), v));
        }
    }
    out
}

/// What a peer answered. Status and bytes only: the ephemeral wire is JSON with
/// no meaningful response headers, and copying an arbitrary header set from one
/// broker's response into another's is how a hop-by-hop header becomes a bug.
pub struct PeerResponse {
    pub status: axum::http::StatusCode,
    pub body: Bytes,
    /// The ONE header worth carrying back to the caller: a 429 from the owner's
    /// rate bucket without its `Retry-After` is a refusal the client cannot pace
    /// against. Everything else is deliberately dropped (see the struct's note).
    pub retry_after: Option<HeaderValue>,
}

/// Why a call to a peer has no answer. It reads as its message: the log line's,
/// and the 503's.
#[derive(Debug)]
pub struct CallError {
    message: String,
    /// The peer has not seen the request: no connection was made. Otherwise it
    /// may have done all of it, and only its answer is missing.
    pub unsent: bool,
}

impl CallError {
    fn unsent(message: impl Into<String>) -> CallError {
        CallError {
            message: message.into(),
            unsent: true,
        }
    }

    fn unanswered(message: impl Into<String>) -> CallError {
        CallError {
            message: message.into(),
            unsent: false,
        }
    }
}

impl std::fmt::Display for CallError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl From<CallError> for String {
    fn from(e: CallError) -> String {
        e.message
    }
}

pub struct PeerClient {
    inner: hyper_util::client::legacy::Client<
        hyper_util::client::legacy::connect::HttpConnector,
        Body,
    >,
}

impl PeerClient {
    pub fn new() -> PeerClient {
        let mut connector = hyper_util::client::legacy::connect::HttpConnector::new();
        connector.set_nodelay(true);
        let inner =
            hyper_util::client::legacy::Client::builder(hyper_util::rt::TokioExecutor::new())
                .pool_max_idle_per_host(64)
                .build::<_, Body>(connector);
        PeerClient { inner }
    }

    /// One relayed request. `Err` has a message and never a status, because a
    /// transport failure has no status and inventing one here would let the
    /// caller confuse "the peer refused" with "the peer could not be reached".
    ///
    /// `deadline` bounds the whole call INCLUDING the body read. It is the
    /// caller's timeout plus slack (§3.6): a forwarded `wait=true` pop is held
    /// open at the owner for the client's full timeout, so an internal deadline
    /// equal to that timeout would race the peer's own answer and turn a
    /// legitimately empty long-poll into a spurious 503.
    pub async fn call(
        &self,
        method: Method,
        url: &str,
        headers: &[(HeaderName, HeaderValue)],
        body: Bytes,
        deadline: Duration,
    ) -> Result<PeerResponse, CallError> {
        let mut req = Request::builder().method(method).uri(url);
        {
            let h = req
                .headers_mut()
                .ok_or_else(|| CallError::unsent("bad peer url"))?;
            let mut base = HeaderMap::new();
            base.insert(
                axum::http::header::CONTENT_TYPE,
                HeaderValue::from_static("application/json"),
            );
            for (k, v) in headers {
                base.insert(k.clone(), v.clone());
            }
            *h = base;
        }
        let req = req
            .body(Body::from(body))
            .map_err(|e| CallError::unsent(e.to_string()))?;

        let resp = tokio::time::timeout(deadline, self.inner.request(req))
            .await
            .map_err(|_| {
                CallError::unanswered("peer did not answer within the forwarding deadline")
            })?
            .map_err(|e| CallError {
                unsent: e.is_connect(),
                message: e.to_string(),
            })?;
        let status = resp.status();
        let retry_after = resp.headers().get(axum::http::header::RETRY_AFTER).cloned();
        // The cap is enforced WHILE reading, not after collecting: checked
        // after, a peer answering more than the cap had already put all of it
        // in this process's RAM. A declared length over the cap is refused
        // before a byte is read.
        let declared = resp
            .headers()
            .get(axum::http::header::CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.parse::<u64>().ok());
        if declared.is_some_and(|n| n > MAX_RESPONSE_BYTES as u64) {
            return Err(CallError::unanswered("peer response exceeds the relay cap"));
        }
        let limited = http_body_util::Limited::new(resp.into_body(), MAX_RESPONSE_BYTES);
        let collected = tokio::time::timeout(deadline, limited.collect())
            .await
            .map_err(|_| CallError::unanswered("peer response body stalled"))?
            .map_err(|e| {
                if e.downcast_ref::<http_body_util::LengthLimitError>()
                    .is_some()
                {
                    CallError::unanswered("peer response exceeds the relay cap")
                } else {
                    CallError::unanswered(e.to_string())
                }
            })?;
        let bytes = collected.to_bytes();
        Ok(PeerResponse {
            status,
            body: bytes,
            retry_after,
        })
    }
}

impl Default for PeerClient {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn headers(pairs: &[(&'static str, &str)]) -> HeaderMap {
        let mut h = HeaderMap::new();
        for (k, v) in pairs {
            h.insert(*k, HeaderValue::from_str(v).unwrap());
        }
        h
    }

    /// The mark proves nothing without the token, and nothing at all on a
    /// cluster with no token: what a verified relay unlocks (the tenant it
    /// names, the broker router behind the proxy) is never a client's to take.
    #[test]
    fn a_relay_is_verified_only_by_the_mark_and_the_configured_token() {
        let both = headers(&[(FWD_HEADER, "1"), (TOKEN_HEADER, "s3cret")]);
        assert!(relay_proven(Some("s3cret"), &both));
        // No token configured (a dev cluster): the mark alone is never proof.
        assert!(!relay_proven(None, &both));
        assert!(!relay_proven(None, &headers(&[(FWD_HEADER, "1")])));
        // The wrong token, a token of another length, no token.
        assert!(!relay_proven(
            Some("s3cret"),
            &headers(&[(FWD_HEADER, "1"), (TOKEN_HEADER, "s3creT")])
        ));
        assert!(!relay_proven(
            Some("s3cret"),
            &headers(&[(FWD_HEADER, "1"), (TOKEN_HEADER, "s3cret-and-more")])
        ));
        assert!(!relay_proven(
            Some("s3cret"),
            &headers(&[(FWD_HEADER, "1")])
        ));
        // The token without the mark is a call, not a relay.
        assert!(!relay_proven(
            Some("s3cret"),
            &headers(&[(TOKEN_HEADER, "s3cret")])
        ));
    }

    /// Tests share the process and its token, and one that doesn't know it can
    /// read it first (it sends a call to a peer): the value is the same.
    #[test]
    fn the_token_is_the_tests_own_whoever_reads_it_first() {
        let sent = internal_headers();
        let token = sent.iter().find(|(k, _)| k.as_str() == TOKEN_HEADER);
        assert_eq!(
            token.map(|(_, v)| v.as_bytes()),
            Some(test_token().as_bytes())
        );
    }

    /// What this broker sends a peer is what the peer's check accepts.
    #[test]
    fn internal_headers_make_a_verified_relay() {
        let token = test_token();
        let mut h = HeaderMap::new();
        for (k, v) in internal_headers() {
            h.insert(k, v);
        }
        assert_eq!(h.get(TOKEN_HEADER).unwrap(), token);
        assert!(verified_relay(&h));
        assert!(forwarded(&h));
        h.remove(TOKEN_HEADER);
        assert!(!verified_relay(&h));
        assert!(
            !forwarded(&h),
            "with a token configured the mark alone is not believed"
        );
    }
}
