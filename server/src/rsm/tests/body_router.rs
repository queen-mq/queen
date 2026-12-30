//! 2.12: request bodies through the real router (`build_raft_router`, every
//! layer: auth, tenancy, the memory guard, the body layer `rsm/body_edge.rs`,
//! `admit_edge`, the handlers), called in-process like the embedded proxy
//! (no `Content-Length`: the body layer sizes each body by itself).

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use serde_json::{json, Value};
use tower::ServiceExt;

use crate::rsm::facade::real::RaftFacade;
use crate::rsm::facade::{Rsm, RsmBuildCtx};

static SEQ: AtomicU64 = AtomicU64::new(0);

fn scratch(tag: &str) -> PathBuf {
    std::env::set_var("QUEEN_RAFT_MAP_BYTES", (256usize << 20).to_string());
    let dir = std::env::temp_dir().join(format!(
        "queen-rsm-body-router-{tag}-{}-{}",
        std::process::id(),
        SEQ.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn build_ctx(dir: &Path) -> RsmBuildCtx {
    RsmBuildCtx {
        data_dir: dir.display().to_string(),
        notifier: crate::notify::Notifier::new(false),
        disk_high_pct: 99.0,
        disk_low_pct: 98.0,
    }
}

fn auth_off() -> Arc<crate::auth::Authenticator> {
    crate::auth::Authenticator::new(crate::config::AuthConfig {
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
    })
}

async fn call(
    router: &axum::Router,
    method: Method,
    uri: &str,
    body: Vec<u8>,
) -> (StatusCode, String) {
    let req = Request::builder()
        .method(method)
        .uri(uri)
        .header("content-type", "application/json")
        .body(Body::from(body))
        .expect("request");
    let resp = router.clone().oneshot(req).await.expect("answer");
    let status = resp.status();
    let b = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .expect("body");
    (status, String::from_utf8_lossy(&b).into_owned())
}

fn bounded(s: StatusCode) -> bool {
    s == StatusCode::PAYLOAD_TOO_LARGE || s == StatusCode::TOO_MANY_REQUESTS
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bodies_through_the_router_get_their_bound() {
    let dir = scratch("all");
    let facade = Arc::new(RaftFacade::open(&build_ctx(&dir)).expect("open facade"));
    std::env::set_var("QUEEN_RAFT_DIR", dir.join("cfg").display().to_string());
    let cfg = crate::config::load();
    let rsm: Arc<dyn Rsm> = facade.clone();
    let state = crate::handlers::raft::build_raft_state_with(&cfg, Some(rsm)).expect("state");
    let router = crate::handlers::raft::build_raft_router(state, auth_off(), false);
    let js = |v: Value| v.to_string().into_bytes();

    // A normal push and a normal KV put: answered as before.
    let (s, b) = call(
        &router,
        Method::POST,
        "/api/v1/push",
        js(json!({"items":[{"queue":"q","partition":"p","transactionId":"t1","payload":{"n":1}}]})),
    )
    .await;
    assert_eq!(s, StatusCode::CREATED, "{b}");
    let (s, b) = call(
        &router,
        Method::PUT,
        "/api/v1/kv/ns/k",
        js(json!({"value":{"x":1},"forever":true})),
    )
    .await;
    assert!(s.is_success(), "{s} {b}");

    // A normal ack: no budget, reaches its handler.
    let ack = json!({"transactionId":"t1","partitionId":"00000000-0000-0000-0000-000000000000","leaseId":"w","status":"completed"});
    let (s, b) = call(&router, Method::POST, "/api/v1/ack", js(ack.clone())).await;
    assert!(!bounded(s), "{s} {b}");

    // A 100 KB ack batch: the drain budget, passes to its handler.
    let many: Vec<Value> = (0..1000).map(|_| ack.clone()).collect();
    let body = js(json!({"acknowledgments": many}));
    assert!(body.len() > 100_000, "{}", body.len());
    let (s, b) = call(&router, Method::POST, "/api/v1/ack/batch", body).await;
    assert!(!bounded(s), "{s} {b}");

    // 1 MiB on a small route: 413, by the body's own size (no header).
    let (s, _) = call(
        &router,
        Method::POST,
        "/api/v1/stats/refresh",
        vec![b' '; 1 << 20],
    )
    .await;
    assert_eq!(s, StatusCode::PAYLOAD_TOO_LARGE);

    // Phase-2 routes that drain or read: a seek is small (no budget), a fetch
    // ask is read (its own budget); neither waits behind pushes.
    assert_eq!(
        crate::rsm::body_edge::body_class(&Method::POST, "/api/v1/consumer-groups/g/queues/q/seek"),
        crate::rsm::body_edge::BodyClass::Small
    );
    let (s, b) = call(
        &router,
        Method::POST,
        "/api/v1/consumer-groups/g/queues/q/seek",
        js(json!({"toEnd": true})),
    )
    .await;
    assert!(!bounded(s), "{s} {b}");
    let (s, b) = call(
        &router,
        Method::POST,
        "/api/v1/fetch",
        js(json!({"queue":"q","partition":"p","offset":0,"pad":"x".repeat(20_000)})),
    )
    .await;
    assert!(!bounded(s), "{s} {b}");

    drop(router);
    let _ = std::fs::remove_dir_all(&dir);
}
