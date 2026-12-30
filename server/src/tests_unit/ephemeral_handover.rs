//! The ephemeral hand-over between raft nodes over real HTTP — §3.7 across
//! raft nodes, the half `ephemeral_engine.rs` cannot reach: the auth layer, the
//! peer client, the retries.
//!
//! Two brokers on localhost, each its own state and router with JWT auth ON,
//! sharing the cluster token (`peerclient::test_token`). What it pins:
//!
//! - a SIGTERM drain hands every ring over — delivered = rings, lost = 0 —
//!   and the leaving notice lands: the calls between brokers prove themselves
//!   with the cluster token, never a client's JWT (they got 401 before,
//!   2026-10-02); the forward mark without the token proves nothing;
//! - a hand-over to a peer whose listener is not up yet (raft hears a restarted
//!   node first) waits for it and lands, where it was dropped on the first
//!   refused connection (two prod rolls, 2026-10-02);
//! - a hand-over whose peer drops out while it waits comes back to this node;
//! - the readiness probe a peer must pass before it takes partitions.
//!
//! The module is a child of `handlers/ephemeral.rs` (`#[path]`, resolved from
//! `src/handlers/`), so `use super::*` reaches its private items.

use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::body::Bytes;
use axum::http::{HeaderName, HeaderValue, Method, StatusCode};

use super::*;
use crate::config::DEFAULT_TENANT;
use crate::ephemeral::{Placement, Probe};
use crate::handlers::AppState;
use crate::peerclient::{FWD_HEADER, TOKEN_HEADER};

const SECRET: &str = "ephemeral-handover-test-secret";

/// The broker's JWT auth, on: HS256 over [`SECRET`], nothing skipped.
fn jwt_on() -> crate::config::AuthConfig {
    let mut a = crate::config::load().auth;
    a.enabled = true;
    a.algorithm = "HS256".into();
    a.secret = SECRET.into();
    a.public_key.clear();
    a.jwks_url.clear();
    a.issuer.clear();
    a.audience.clear();
    a.skip_paths = Vec::new();
    a
}

/// One broker's state, over the state machine's stub: the ephemeral rings
/// are all this file needs, and they are node RAM.
fn node() -> Arc<AppState> {
    let mut cfg = crate::config::load();
    cfg.ephemeral_require_grant = false;
    cfg.tenancy_header = false;
    let stub: Arc<dyn crate::rsm::facade::Rsm> = Arc::new(crate::rsm::facade::NotReady::new());
    crate::handlers::raft::build_raft_state_with(&cfg, Some(stub)).expect("state")
}

/// Serve `st`'s router — JWT on — on `listener`; its base URL.
fn serve_on(st: &Arc<AppState>, listener: tokio::net::TcpListener) -> String {
    let addr = listener.local_addr().expect("addr");
    let router = crate::handlers::raft::build_raft_router(
        st.clone(),
        crate::auth::Authenticator::new(jwt_on()),
        false,
    );
    tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    format!("http://{addr}")
}

async fn serve(st: &Arc<AppState>) -> String {
    let l = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    serve_on(st, l)
}

/// A port nothing listens on yet.
fn free_port() -> u16 {
    crate::rsm::tests::ports::free_ports(1)[0]
}

/// A placement that gives every partition to one peer at `addr`, as a node
/// that is leaving sees its only peer.
fn to_peer(me: &str, peer: &str, addr: &str) -> Placement {
    Placement {
        me: me.to_string(),
        nodes: vec![peer.to_string()],
        addrs: [(peer.to_string(), addr.to_string())].into(),
    }
}

fn msgs(n: usize, tag: &str) -> Vec<Box<[u8]>> {
    (0..n)
        .map(|i| {
            format!("{{\"m\":\"{tag}-{i}\"}}")
                .into_bytes()
                .into_boxed_slice()
        })
        .collect()
}

/// Every message the queues `q0..qn` hold here.
fn held(st: &AppState, queues: usize) -> i64 {
    (0..queues)
        .map(|q| {
            st.ephemeral
                .depth(DEFAULT_TENANT, &format!("q{q}"))
                .map_or(0, |d| d.0)
        })
        .sum()
}

/// A client's own credential: a read-write JWT, valid for an hour.
fn client_jwt() -> String {
    let exp = crate::util::now_epoch_ms() / 1000 + 3600;
    jsonwebtoken::encode(
        &jsonwebtoken::Header::new(jsonwebtoken::Algorithm::HS256),
        &serde_json::json!({"sub": "a-client", "role": "read-write", "exp": exp}),
        &jsonwebtoken::EncodingKey::from_secret(SECRET.as_bytes()),
    )
    .expect("jwt")
}

fn header(k: &str, v: &str) -> (HeaderName, HeaderValue) {
    (
        HeaderName::from_bytes(k.as_bytes()).expect("name"),
        HeaderValue::from_str(v).expect("value"),
    )
}

async fn post(
    st: &AppState,
    url: &str,
    headers: &[(HeaderName, HeaderValue)],
    body: &str,
) -> StatusCode {
    st.peers
        .call(
            Method::POST,
            url,
            headers,
            Bytes::from(body.to_string()),
            Duration::from_secs(5),
        )
        .await
        .expect("answer")
        .status
}

/// With JWT auth on, SIGTERM hands every ring to the peer: the leaving notice
/// and the hand-over pass the peer's auth on the cluster token, every ring is
/// delivered and none lost, and a group resumes where it was. Without the
/// token the same calls are refused: a client's JWT, or the mark alone, is not
/// a broker.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn with_jwt_on_a_sigterm_hand_over_delivers_every_message() {
    let token = crate::peerclient::test_token();
    let (a, b) = (node(), node());
    let base_b = serve(&b).await;
    let now = crate::util::now_epoch_ms();
    for q in 0..5 {
        for p in 0..4 {
            a.ephemeral
                .push(
                    DEFAULT_TENANT,
                    &format!("q{q}"),
                    &format!("p{p}"),
                    msgs(10, &format!("q{q}p{p}")),
                    now,
                )
                .expect("push");
        }
    }
    // A group part-way through one ring: its position travels with the ring.
    assert_eq!(
        a.ephemeral
            .pop(DEFAULT_TENANT, "q0", Some("p0"), Some("g"), 3, true, now)
            .len(),
        3
    );
    let before = held(&a, 5);
    assert!(before >= 197);
    a.ephemeral.set_placement(Some(to_peer("1", "2", &base_b)));

    // The calls between brokers, as a client would have to make them.
    let adopt = format!("{base_b}/api/v1/ephemeral/_adopt");
    let ring = "{\"rings\":[]}";
    assert_eq!(
        post(&a, &adopt, &[header(FWD_HEADER, "1")], ring).await,
        StatusCode::UNAUTHORIZED,
        "the forward mark alone is not a credential"
    );
    assert_eq!(
        post(
            &a,
            &adopt,
            &[
                header(FWD_HEADER, "1"),
                header(TOKEN_HEADER, "not-the-token")
            ],
            ring
        )
        .await,
        StatusCode::UNAUTHORIZED,
        "nor is a wrong token"
    );
    let bearer = format!("Bearer {}", client_jwt());
    assert_eq!(
        post(
            &a,
            &adopt,
            &[header(FWD_HEADER, "1"), header("authorization", &bearer)],
            ring
        )
        .await,
        StatusCode::FORBIDDEN,
        "a client's JWT passes auth, and the route is still the brokers'"
    );
    // A client's call that another broker relays. Until 2026-12-30 one without
    // a credential was refused here, and every relay from behind the proxy is
    // one: the proxy checked the caller and took the credential off.
    let push = format!("{base_b}/api/v1/ephemeral/push");
    let one = "{\"queue\":\"x\",\"messages\":[{\"payload\":1}]}";
    let proof = [header(FWD_HEADER, "1"), header(TOKEN_HEADER, token)];
    assert_eq!(
        post(&a, &push, &proof, one).await,
        StatusCode::CREATED,
        "its broker checked the caller"
    );
    let mut bad = proof.to_vec();
    bad.push(header("authorization", "Bearer not.a.jwt"));
    assert_eq!(
        post(&a, &push, &bad, one).await,
        StatusCode::UNAUTHORIZED,
        "a relay that carries a credential is judged by it"
    );
    assert_eq!(
        post(&a, &format!("{base_b}/api/v1/push"), &proof, one).await,
        StatusCode::UNAUTHORIZED,
        "the token opens no route that brokers do not call"
    );

    let d = ephemeral_drain(&a).await;
    assert_eq!((d.peers, d.told), (1, 1), "B took the leaving notice");
    assert_eq!(d.rings, 20);
    assert_eq!(
        (d.shipped.delivered, d.shipped.lost, d.shipped.kept),
        (20, 0, 0),
        "delivered = every ring, lost = 0"
    );
    assert_eq!(d.shipped.messages as i64, before);
    assert_eq!(d.still_shipping, 0);
    assert_eq!(held(&a, 5), 0, "nothing left behind");
    // Only the queues' own overhead is left on A: every message moved.
    assert_eq!(
        a.ephemeral.global_bytes(),
        a.ephemeral.queue_count() as i64 * crate::ephemeral::QUEUE_OVERHEAD
    );
    assert_eq!(held(&b, 5), before, "every message is on B");

    let g = b
        .ephemeral
        .pop(DEFAULT_TENANT, "q0", Some("p0"), Some("g"), 100, true, now);
    assert_eq!(g.len(), 7);
    assert_eq!(
        &*g[0].payload, b"{\"m\":\"q0p0-3\"}",
        "g resumes at its fourth"
    );
    let other = b
        .ephemeral
        .pop(DEFAULT_TENANT, "q4", Some("p3"), Some("h"), 100, true, now);
    assert_eq!(other.len(), 10);

    // B knows A is leaving: A is out of B's placement until another A answers.
    assert_eq!(b.ephemeral.excluded_peers(now).len(), 1);
    // And a leaving A takes nothing back: B's hand-overs go elsewhere.
    let base_a = serve(&a).await;
    assert_eq!(
        post(
            &b,
            &format!("{base_a}/api/v1/ephemeral/_adopt"),
            &crate::peerclient::internal_headers(),
            ring
        )
        .await,
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert_eq!(probe(&b, "1", &base_a).await, Probe::NotReady);
}

/// A restarted node answers raft before its HTTP listener is up. A hand-over
/// sent into that gap is tried again until the listener answers, and lands —
/// nothing dropped. A single attempt (a relayed request's) puts what did not
/// land back in the queue rather than dropping it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_hand_over_to_a_peer_still_starting_waits_and_delivers() {
    crate::peerclient::test_token();
    let (a, b) = (node(), node());
    let port = free_port();
    let base_b = format!("http://127.0.0.1:{port}");
    let now = crate::util::now_epoch_ms();
    for q in 0..3 {
        for p in 0..2 {
            a.ephemeral
                .push(
                    DEFAULT_TENANT,
                    &format!("q{q}"),
                    &format!("p{p}"),
                    msgs(5, &format!("q{q}p{p}")),
                    now,
                )
                .expect("push");
        }
    }
    a.ephemeral.set_placement(Some(to_peer("1", "2", &base_b)));
    assert_eq!(a.ephemeral.reap_foreign(), 6);

    // Nobody listens yet: the probe says so, and one attempt drops nothing.
    assert_eq!(probe(&a, "2", &base_b).await, Probe::NotReady);
    assert_eq!(ship(&a, a.ephemeral.take_outbox()).await, (0, 0));
    let out = a.ephemeral.take_outbox();
    assert_eq!(out.len(), 6, "back in the queue, not dropped");

    // B starts listening 1.5 s into the hand-over.
    let b2 = b.clone();
    let starting = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(1_500)).await;
        let l = tokio::net::TcpListener::bind(("127.0.0.1", port))
            .await
            .expect("bind B's port");
        serve_on(&b2, l)
    });
    let t0 = Instant::now();
    let s = ship_until(&a, out, Instant::now() + Duration::from_secs(20)).await;
    assert!(
        t0.elapsed() >= Duration::from_millis(1_400),
        "it waited for B's listener ({:?})",
        t0.elapsed()
    );
    assert_eq!(
        (s.delivered, s.lost, s.kept, s.messages),
        (6, 0, 0, 30),
        "delivered = every ring, lost = 0"
    );
    assert_eq!(starting.await.expect("B"), base_b);
    assert_eq!(held(&b, 3), 30);
    assert_eq!(held(&a, 3), 0);
    assert_eq!(a.ephemeral.shipping(), 0);

    // Now B answers the probe with its incarnation: it takes partitions.
    assert_eq!(
        probe(&a, "2", &base_b).await,
        Probe::Ready(Some(b.ephemeral.epoch()))
    );
}

/// A hand-over waiting on a peer that drops out of the placement comes back to
/// this node when the partition is its own again: adopted here, not dropped.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_hand_over_whose_peer_drops_out_comes_back_here() {
    crate::peerclient::test_token();
    let a = node();
    let base_dead = format!("http://127.0.0.1:{}", free_port());
    let now = crate::util::now_epoch_ms();
    a.ephemeral
        .push(DEFAULT_TENANT, "q0", "p0", msgs(4, "q0p0"), now)
        .expect("push");
    a.ephemeral
        .push(DEFAULT_TENANT, "q1", "p0", msgs(6, "q1p0"), now)
        .expect("push");
    a.ephemeral
        .set_placement(Some(to_peer("1", "2", &base_dead)));
    assert_eq!(a.ephemeral.reap_foreign(), 2);
    let out = a.ephemeral.take_outbox();
    assert_eq!(held(&a, 2), 0);

    let a2 = a.clone();
    let shipping = tokio::spawn(async move {
        ship_until(&a2, out, Instant::now() + Duration::from_secs(20)).await
    });
    // The peer is judged down while the hand-over retries.
    tokio::time::sleep(Duration::from_millis(600)).await;
    a.ephemeral.set_placement(None);
    let s = shipping.await.expect("ship");
    assert_eq!((s.delivered, s.lost, s.kept), (0, 0, 2));
    assert_eq!(held(&a, 2), 10, "every message is back here");
    let got = a
        .ephemeral
        .pop(DEFAULT_TENANT, "q0", Some("p0"), None, 10, true, now);
    assert_eq!(got.len(), 4);
}

/// A whole cluster stopping (`docker compose down`): every peer answers the
/// hand-over 503 `leaving`. The drain takes that peer out at once and, with
/// nobody left to take the rings, drops them — what any stop of every node
/// costs this class — instead of retrying for its whole bound.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn when_every_peer_is_leaving_the_drain_does_not_wait_out_its_bound() {
    crate::peerclient::test_token();
    let (a, b) = (node(), node());
    let base_b = serve(&b).await;
    let now = crate::util::now_epoch_ms();
    a.ephemeral
        .push(DEFAULT_TENANT, "q0", "p0", msgs(3, "q0p0"), now)
        .expect("push");
    a.ephemeral.set_placement(Some(to_peer("1", "2", &base_b)));
    b.ephemeral.set_leaving();

    let t0 = Instant::now();
    let d = ephemeral_drain(&a).await;
    assert!(
        t0.elapsed() < Duration::from_secs(3),
        "the drain gave up at once ({:?})",
        t0.elapsed()
    );
    assert_eq!((d.told, d.rings), (1, 1));
    assert_eq!(
        (d.shipped.delivered, d.shipped.lost, d.shipped.kept),
        (0, 1, 0)
    );
    assert!(a.ephemeral.excluded_peers(now).contains("2"));
}

/// Jepsen W20 eph-restart (2026-11-16): a node that took a peer's leaving
/// notice holds what one group takes from a ring it creates before the
/// peer's ring lands, so the group that ring brings still gets it. The
/// notice, over HTTP, is what opens that window on the receiving node.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_leaving_notice_keeps_a_new_ring_whole_for_the_groups_on_their_way() {
    crate::peerclient::test_token();
    let (a, b) = (node(), node());
    let base_b = serve(&b).await;
    let now = crate::util::now_epoch_ms();
    // Both groups read the partition on A from the start.
    for g in ["gl", "gc"] {
        assert!(a
            .ephemeral
            .pop(DEFAULT_TENANT, "q", Some("p"), Some(g), 1, true, now)
            .is_empty());
    }
    a.ephemeral
        .push(DEFAULT_TENANT, "q", "p", msgs(2, "a"), now)
        .expect("push");
    for g in ["gl", "gc"] {
        assert_eq!(
            a.ephemeral
                .pop(DEFAULT_TENANT, "q", Some("p"), Some(g), 1, true, now)
                .len(),
            1
        );
    }
    a.ephemeral.set_placement(Some(to_peer("1", "2", &base_b)));

    // A's notice reaches B; a push and gc reach B before A's ring does.
    assert_eq!(
        post(
            &a,
            &format!("{base_b}/api/v1/ephemeral/_leaving"),
            &crate::peerclient::internal_headers(),
            "{\"node\":\"1\"}"
        )
        .await,
        StatusCode::OK
    );
    b.ephemeral
        .push(DEFAULT_TENANT, "q", "p", msgs(1, "b"), now)
        .expect("push on B");
    let gc = b
        .ephemeral
        .pop(DEFAULT_TENANT, "q", Some("p"), Some("gc"), 10, true, now);
    assert_eq!(gc.len(), 1, "gc takes B's push");

    let d = ephemeral_drain(&a).await;
    assert_eq!((d.shipped.delivered, d.shipped.lost), (1, 0));
    let gl: Vec<Vec<u8>> = b
        .ephemeral
        .pop(DEFAULT_TENANT, "q", Some("p"), Some("gl"), 10, true, now)
        .iter()
        .map(|m| m.payload.to_vec())
        .collect();
    assert_eq!(
        gl,
        [b"{\"m\":\"b-0\"}".to_vec(), b"{\"m\":\"a-1\"}".to_vec()],
        "gl gets the push gc took on B, then A's"
    );
    let gc_again = b
        .ephemeral
        .pop(DEFAULT_TENANT, "q", Some("p"), Some("gc"), 10, true, now);
    assert_eq!(gc_again.len(), 1, "gc gets A's a-1 once, and b-0 not again");
}

/// A ring that moves on again carries, per group, what it already took on an
/// earlier owner (`skip`); a body from a broker without the field still reads.
#[test]
fn a_hand_over_body_carries_what_a_group_already_took() {
    let ring = crate::ephemeral::RingExport {
        tenant: DEFAULT_TENANT.to_string(),
        queue: "q".to_string(),
        partition: "p".to_string(),
        msgs: vec![(1, b"{\"n\":1}".to_vec().into_boxed_slice())],
        groups: vec![crate::ephemeral::GroupExport {
            name: "gc".to_string(),
            next: 0,
            redeliver: Vec::new(),
            attempts: Vec::new(),
            skipped: 0,
            skip: vec![(1, 3)],
            pre_filled: false,
            seen_ms: None,
        }],
    };
    let mut body = String::from("{\"rings\":[");
    ring_json(&mut body, &ring);
    body.push_str("]}");
    let parsed: AdoptBody = serde_json::from_str(&body).expect("parses");
    assert_eq!(parsed.rings[0].groups[0].skip, vec![(1, 3)]);
    let older: AdoptBody = serde_json::from_str(
        "{\"rings\":[{\"queue\":\"q\",\"partition\":\"p\",\"messages\":[],\"groups\":[{\"g\":\"gc\",\"next\":0}]}]}",
    )
    .expect("an older broker's body");
    assert!(older.rings[0].groups[0].skip.is_empty());
}

/// 2.12.1: a hand-over says which cursors were only pre-filled and when each
/// group was last seen, and the new owner reads back exactly what was sent. A
/// body from an older broker has neither: every cursor reads as a reader with
/// no time, which is how the new owner treats it as before. A reader's body
/// carries no flag at all, so an older broker reads what it always read.
#[test]
fn a_hand_over_body_carries_pre_filled_places_and_when_groups_were_seen() {
    let group =
        |name: &str, pre_filled: bool, seen_ms: Option<i64>| crate::ephemeral::GroupExport {
            name: name.to_string(),
            next: 0,
            redeliver: Vec::new(),
            attempts: Vec::new(),
            skipped: 0,
            skip: Vec::new(),
            pre_filled,
            seen_ms,
        };
    let sent = vec![
        group("reader", false, Some(1_700_000_000_123)),
        group("parked", true, Some(1_700_000_000_456)),
        group("unknown", true, None),
    ];
    let ring = crate::ephemeral::RingExport {
        tenant: DEFAULT_TENANT.to_string(),
        queue: "q".to_string(),
        partition: "p".to_string(),
        msgs: vec![(1, b"{\"n\":1}".to_vec().into_boxed_slice())],
        groups: sent.clone(),
    };
    let mut body = String::from("{\"rings\":[");
    ring_json(&mut body, &ring);
    body.push_str("]}");
    assert!(
        !body.contains("\"g\":\"reader\",\"next\":0,\"redeliver\":[],\"attempts\":[],\"skipped\":0,\"prefilled\""),
        "a reader carries no flag: {body}"
    );
    let parsed: AdoptBody = serde_json::from_str(&body).expect("parses");
    let got: Vec<crate::ephemeral::GroupExport> = parsed
        .rings
        .into_iter()
        .next()
        .unwrap()
        .groups
        .into_iter()
        .map(Into::into)
        .collect();
    assert_eq!(got, sent);
    let older: AdoptBody = serde_json::from_str(
        "{\"rings\":[{\"queue\":\"q\",\"partition\":\"p\",\"messages\":[],\"groups\":[{\"g\":\"gc\",\"next\":0}]}]}",
    )
    .expect("an older broker's body");
    let old: crate::ephemeral::GroupExport = older
        .rings
        .into_iter()
        .next()
        .unwrap()
        .groups
        .into_iter()
        .next()
        .unwrap()
        .into();
    assert!(!old.pre_filled);
    assert_eq!(old.seen_ms, None);
}

/// The nodes of the sub-cluster that has `billing-eph`, as a node of another one
/// knows them.
struct RelayStub {
    inner: crate::rsm::facade::NotReady,
    targets: Vec<String>,
}
#[async_trait::async_trait]
impl crate::rsm::facade::Rsm for RelayStub {
    async fn push(
        &self,
        ctx: crate::rsm::facade::ReqCtx,
        req: crate::rsm::facade::PushReq,
    ) -> Result<crate::rsm::facade::PushOut, crate::rsm::facade::RsmError> {
        self.inner.push(ctx, req).await
    }
    async fn pop_wildcard(
        &self,
        ctx: crate::rsm::facade::ReqCtx,
        req: crate::rsm::facade::PopReq,
    ) -> Result<crate::rsm::facade::PopOut, crate::rsm::facade::RsmError> {
        self.inner.pop_wildcard(ctx, req).await
    }
    async fn pop_pinned(
        &self,
        ctx: crate::rsm::facade::ReqCtx,
        req: crate::rsm::facade::PopPinnedReq,
    ) -> Result<crate::rsm::facade::PopOut, crate::rsm::facade::RsmError> {
        self.inner.pop_pinned(ctx, req).await
    }
    async fn pop_discover(
        &self,
        ctx: crate::rsm::facade::ReqCtx,
        req: crate::rsm::facade::PopDiscoverReq,
    ) -> Result<crate::rsm::facade::PopOut, crate::rsm::facade::RsmError> {
        self.inner.pop_discover(ctx, req).await
    }
    async fn ack(
        &self,
        ctx: crate::rsm::facade::ReqCtx,
        req: crate::rsm::facade::AckReq,
    ) -> Result<crate::rsm::facade::AckOut, crate::rsm::facade::RsmError> {
        self.inner.ack(ctx, req).await
    }
    async fn renew(
        &self,
        ctx: crate::rsm::facade::ReqCtx,
        req: crate::rsm::facade::RenewReq,
    ) -> Result<crate::rsm::facade::RenewOut, crate::rsm::facade::RsmError> {
        self.inner.renew(ctx, req).await
    }
    async fn transaction(
        &self,
        ctx: crate::rsm::facade::ReqCtx,
        req: crate::rsm::facade::TxnReq,
    ) -> Result<crate::rsm::facade::TxnOut, crate::rsm::facade::RsmError> {
        self.inner.transaction(ctx, req).await
    }
    async fn dlq_head(
        &self,
        ctx: crate::rsm::facade::ReqCtx,
        req: crate::rsm::facade::DlqHeadReq,
    ) -> Result<crate::rsm::facade::DlqHeadOut, crate::rsm::facade::RsmError> {
        self.inner.dlq_head(ctx, req).await
    }
    async fn has_pending(
        &self,
        ctx: crate::rsm::facade::ReqCtx,
        req: crate::rsm::facade::PendingReq,
    ) -> Result<bool, crate::rsm::facade::RsmError> {
        self.inner.has_pending(ctx, req).await
    }
    async fn depth(
        &self,
        ctx: crate::rsm::facade::ReqCtx,
        req: crate::rsm::facade::DepthReq,
    ) -> Result<crate::rsm::facade::DepthOut, crate::rsm::facade::RsmError> {
        self.inner.depth(ctx, req).await
    }
    fn health(&self) -> crate::rsm::facade::RaftHealth {
        self.inner.health()
    }
    async fn ephemeral_sub_cluster_addrs(
        &self,
        _tenant: &str,
        queue: &str,
        namespace: Option<&str>,
    ) -> Option<Vec<String>> {
        if queue == "billing-eph" || namespace == Some("billing") {
            Some(self.targets.clone())
        } else {
            None
        }
    }
    async fn api(
        &self,
        _ctx: crate::rsm::facade::ReqCtx,
        req: crate::rsm::facade::ApiReq,
    ) -> Result<crate::rsm::facade::ApiOut, crate::rsm::facade::RsmError> {
        if req.method == "DELETE" && req.path.starts_with("/api/v1/ephemeral/queue/") {
            return Ok(crate::rsm::facade::ApiOut::json(
                200,
                r#"{"queue":"billing-eph","deleted":true,"declared":true}"#,
            ));
        }
        Err(crate::rsm::facade::RsmError::Unsupported)
    }
}

/// A node of a sub-cluster that relays `billing-eph` to `targets`, in their order.
fn relays_to(targets: Vec<String>) -> Arc<AppState> {
    let mut cfg = crate::config::load();
    cfg.ephemeral_require_grant = false;
    cfg.tenancy_header = false;
    let stub: Arc<dyn crate::rsm::facade::Rsm> = Arc::new(RelayStub {
        inner: crate::rsm::facade::NotReady::new(),
        targets,
    });
    crate::handlers::raft::build_raft_state_with(&cfg, Some(stub)).expect("state")
}

/// Cross-sub-cluster ephemeral HTTP relay over real JWT-authenticated axum
/// routers: broker A (sub-cluster 0) relays `push`, `pop`, `ack`, `depth`,
/// `reset`, `queues?namespace=...`, and `delete` to broker B (sub-cluster 1)
/// with `x-queen-eph-sc-fwd` + the cluster token + the caller's JWT.
#[tokio::test]
async fn sub_cluster_relay_routes_push_pop_ack_depth_reset_and_delete() {
    let _tok = crate::peerclient::test_token();
    let sc1 = node();
    let sc1_addr = serve(&sc1).await;

    let sc0 = relays_to(vec![sc1_addr]);
    let sc0_addr = serve(&sc0).await;

    // Mint a valid HS256 JWT for the client (proving `Authorization` survives
    // the sub-cluster relay hop).
    let claims = serde_json::json!({
        "sub": "client-1",
        "roles": ["admin"],
        "exp": (crate::util::now_epoch_ms() / 1000) + 3600,
    });
    let jwt = jsonwebtoken::encode(
        &jsonwebtoken::Header::new(jsonwebtoken::Algorithm::HS256),
        &claims,
        &jsonwebtoken::EncodingKey::from_secret(SECRET.as_bytes()),
    )
    .expect("jwt");
    let auth_hdr = vec![(
        axum::http::header::AUTHORIZATION,
        HeaderValue::from_str(&format!("Bearer {jwt}")).unwrap(),
    )];
    let client = crate::peerclient::PeerClient::new();

    // 1. Push via sc0 -> lands in sc1's RAM (not sc0's).
    let r = client
        .call(
            Method::POST,
            &format!("{sc0_addr}/api/v1/ephemeral/push"),
            &auth_hdr,
            Bytes::from_static(
                br#"{"queue":"billing-eph","namespace":"billing","messages":[{"payload":{"v":42}}]}"#,
            ),
            Duration::from_secs(5),
        )
        .await
        .expect("push");
    assert_eq!(
        r.status,
        StatusCode::CREATED,
        "{}",
        String::from_utf8_lossy(&r.body)
    );
    assert!(sc0
        .ephemeral
        .depth_detail(DEFAULT_TENANT, "billing-eph", None)
        .is_none());
    assert_eq!(
        sc1.ephemeral
            .depth_detail(DEFAULT_TENANT, "billing-eph", None)
            .expect("ring on sc1")
            .pending,
        1
    );

    // 2. Depth & queues?namespace=billing via sc0 -> answered from sc1.
    let r = client
        .call(
            Method::GET,
            &format!("{sc0_addr}/api/v1/ephemeral/queues/billing-eph/depth"),
            &auth_hdr,
            Bytes::new(),
            Duration::from_secs(5),
        )
        .await
        .expect("depth");
    assert_eq!(r.status, StatusCode::OK);
    let dv: serde_json::Value = serde_json::from_slice(&r.body).unwrap();
    assert_eq!(dv["pending"], 1, "{dv}");

    let r = client
        .call(
            Method::GET,
            &format!("{sc0_addr}/api/v1/ephemeral/queues?namespace=billing"),
            &auth_hdr,
            Bytes::new(),
            Duration::from_secs(5),
        )
        .await
        .expect("queues");
    assert_eq!(r.status, StatusCode::OK);
    let qv: serde_json::Value = serde_json::from_slice(&r.body).unwrap();
    assert_eq!(qv["count"], 1, "{qv}");

    // 3. Pop & Ack via sc0 -> served by sc1.
    let r = client
        .call(
            Method::GET,
            &format!("{sc0_addr}/api/v1/ephemeral/pop?queue=billing-eph&batch=1"),
            &auth_hdr,
            Bytes::new(),
            Duration::from_secs(5),
        )
        .await
        .expect("pop");
    assert_eq!(r.status, StatusCode::OK);
    let pv: serde_json::Value = serde_json::from_slice(&r.body).unwrap();
    let msg_id = pv["messages"][0]["id"].as_str().expect("id").to_string();
    assert_eq!(pv["messages"][0]["payload"]["v"], 42);

    let r = client
        .call(
            Method::POST,
            &format!("{sc0_addr}/api/v1/ephemeral/ack"),
            &auth_hdr,
            Bytes::from(
                serde_json::json!({
                    "queue": "billing-eph",
                    "acks": [{"id": msg_id, "status": "completed"}]
                })
                .to_string(),
            ),
            Duration::from_secs(5),
        )
        .await
        .expect("ack");
    assert_eq!(r.status, StatusCode::OK);
    let av: serde_json::Value = serde_json::from_slice(&r.body).unwrap();
    assert_eq!(av["results"][0]["outcome"], "acked", "{av}");

    // 4. Push another, Reset via sc0 -> drops ring on sc1.
    let _ = client
        .call(
            Method::POST,
            &format!("{sc0_addr}/api/v1/ephemeral/push"),
            &auth_hdr,
            Bytes::from_static(br#"{"queue":"billing-eph","messages":[{"payload":{"v":99}}]}"#),
            Duration::from_secs(5),
        )
        .await
        .expect("push 2");
    let r = client
        .call(
            Method::POST,
            &format!("{sc0_addr}/api/v1/ephemeral/reset"),
            &auth_hdr,
            Bytes::from_static(br#"{"queue":"billing-eph"}"#),
            Duration::from_secs(5),
        )
        .await
        .expect("reset");
    assert_eq!(r.status, StatusCode::OK);
    let rv: serde_json::Value = serde_json::from_slice(&r.body).unwrap();
    assert_eq!(rv["dropped"], 1, "{rv}");

    // 5. Delete via sc0 -> relays DELETE with `x-queen-eph-sc-fwd` to sc1 and
    //    removes sc1's RAM ring.
    let r = client
        .call(
            Method::DELETE,
            &format!("{sc0_addr}/api/v1/ephemeral/queue/billing-eph"),
            &auth_hdr,
            Bytes::new(),
            Duration::from_secs(5),
        )
        .await
        .expect("delete");
    assert_eq!(
        r.status,
        StatusCode::OK,
        "{}",
        String::from_utf8_lossy(&r.body)
    );
    assert!(
        sc1.ephemeral
            .depth_detail(DEFAULT_TENANT, "billing-eph", None)
            .is_none(),
        "sc1 ring must be dropped after cross-sub-cluster delete"
    );
}

/// A push to another sub-cluster is stored once. A node of it that took the
/// push, passed it on to the partition's owner and died has not answered: the
/// push is not sent to the next node, which would store it again (Jepsen
/// mv-eph-kill, 2026-12-29: one push answered 201, its message twice). A node
/// that is not there took nothing, so the next one gets the push; and a pop goes
/// on to the next node in both cases.
#[tokio::test]
async fn a_push_that_a_dying_node_may_have_passed_on_is_not_sent_again() {
    use tokio::io::AsyncReadExt;
    let _tok = crate::peerclient::test_token();
    let owner = node();
    let owner_addr = serve(&owner).await;
    let dying = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let dying_addr = format!("http://{}", dying.local_addr().expect("addr"));
    let passes_on = owner.clone();
    tokio::spawn(async move {
        while let Ok((mut conn, _)) = dying.accept().await {
            let mut seen = Vec::new();
            let mut buf = [0u8; 4096];
            let push = loop {
                let n = conn.read(&mut buf).await.unwrap_or(0);
                seen.extend_from_slice(&buf[..n]);
                let text = String::from_utf8_lossy(&seen);
                if text.starts_with("POST") && text.contains("]}") {
                    break true;
                }
                if n == 0 || (text.starts_with("GET") && text.contains("\r\n\r\n")) {
                    break false;
                }
            };
            if push {
                let now = crate::util::now_epoch_ms();
                let one = msgs(1, "passed-on");
                let to = &passes_on.ephemeral;
                to.push(DEFAULT_TENANT, "billing-eph", "e0", one, now)
                    .expect("push");
            }
            // It dies: the connection ends without an answer.
        }
    });
    let stored = || {
        let held = &owner.ephemeral;
        held.depth(DEFAULT_TENANT, "billing-eph").map_or(0, |d| d.0)
    };
    let client = crate::peerclient::PeerClient::new();
    let auth = [header("authorization", &format!("Bearer {}", client_jwt()))];
    let ask = |method: Method, url: String, body: &'static str| {
        let (client, auth) = (&client, &auth);
        async move {
            let within = Duration::from_secs(10);
            let r = client
                .call(method, &url, auth, Bytes::from(body), within)
                .await;
            let r = r.expect("an answer");
            (r.status, String::from_utf8_lossy(&r.body).into_owned())
        }
    };
    let push = r#"{"queue":"billing-eph","namespace":"billing","partition":"e0","messages":[{"payload":{"v":1}}]}"#;

    let sc0 = serve(&relays_to(vec![dying_addr.clone(), owner_addr.clone()])).await;
    let (status, body) = ask(Method::POST, format!("{sc0}/api/v1/ephemeral/push"), push).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert!(body.contains("ephemeral_forward_failed"), "{body}");
    assert_eq!(stored(), 1, "the push the dying node passed on, once");

    let gone = format!("http://127.0.0.1:{}", free_port());
    let over = serve(&relays_to(vec![gone, owner_addr.clone()])).await;
    let (status, body) = ask(Method::POST, format!("{over}/api/v1/ephemeral/push"), push).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    assert_eq!(stored(), 2);

    let pop = "/api/v1/ephemeral/pop?queue=billing-eph&partition=e0&batch=10";
    let (status, body) = ask(Method::GET, format!("{sc0}{pop}"), "").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body.matches("\"id\"").count(), 2, "{body}");
}
