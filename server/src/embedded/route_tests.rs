//! 2.12 READS: the real pop route end to end, over TCP.
//!
//! The broker's state (`AppState`), the real HTTP handler (`handle_pop`, so
//! `dispatch_pop` and `pop_answer`), served by hyper as `serve_port` serves
//! it (auto builder, `StallIo` around the socket), and a raw HTTP/1.1
//! client. What it does not include: the rest of the router's middleware
//! (auth, tenant, the memory guard).

use std::sync::Arc;
use std::time::Duration;

use axum::extract::{Path, Query, State};
use axum::Extension;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use crate::handlers::AppState;
use crate::rsm::facade::{Deadline, PushReq, ReqCtx};

async fn serve(st: Arc<AppState>, stall: Duration) -> std::net::SocketAddr {
    use hyper_util::rt::{TokioExecutor, TokioIo};
    let app = axum::Router::new()
        .route(
            "/api/v1/pop/queue/:queue",
            axum::routing::get(
                |State(st): State<Arc<AppState>>,
                 Path(q): Path<String>,
                 Query(p): Query<crate::handlers::PopParams>| async move {
                    crate::handlers::handle_pop(
                        State(st),
                        Extension(crate::tenant::Tenant::default_tenant()),
                        None,
                        Path(q),
                        Query(p),
                    )
                    .await
                },
            ),
        )
        .with_state(st);
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let Ok((s, _)) = l.accept().await else { return };
            let app = app.clone();
            tokio::spawn(async move {
                let svc = hyper_util::service::TowerToHyperService::new(app);
                let io = crate::stallio::StallIo::new(s, Some(stall));
                let _ = hyper_util::server::conn::auto::Builder::new(TokioExecutor::new())
                    .serve_connection_with_upgrades(TokioIo::new(io), svc)
                    .await;
            });
        }
    });
    addr
}

async fn push(st: &AppState, queue: &str, n: usize, size: usize) {
    let pad = "z".repeat(size);
    let mut done = 0;
    while done < n {
        let take = (n - done).min(20);
        let items: Vec<String> = (done..done + take)
            .map(|i| {
                format!(
                    r#"{{"queue":"{queue}","partition":"p","payload":{{"i":{i},"pad":"{pad}"}},"transactionId":"t{i}"}}"#
                )
            })
            .collect();
        let raw = format!(r#"{{"items":[{}]}}"#, items.join(",")).into_bytes();
        let ctx = ReqCtx::new(
            crate::config::DEFAULT_TENANT,
            Deadline::after(Duration::from_secs(20)),
        );
        st.rsm.push(ctx, PushReq { raw }).await.expect("push");
        done += take;
    }
}

/// A whole response: (head, body bytes after de-chunking, chunked, ended).
async fn get(addr: std::net::SocketAddr, path: &str) -> (String, Vec<u8>, bool, bool) {
    let mut c = tokio::net::TcpStream::connect(addr).await.unwrap();
    c.write_all(format!("GET {path} HTTP/1.1\r\nhost: x\r\nconnection: close\r\n\r\n").as_bytes())
        .await
        .unwrap();
    let mut raw = Vec::new();
    let _ = tokio::time::timeout(Duration::from_secs(20), c.read_to_end(&mut raw)).await;
    let at = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .expect("a head")
        + 4;
    let head = String::from_utf8_lossy(&raw[..at]).to_ascii_lowercase();
    let rest = &raw[at..];
    if !head.contains("transfer-encoding: chunked") {
        return (head, rest.to_vec(), false, true);
    }
    let (mut body, mut p, mut ended) = (Vec::new(), 0usize, false);
    while let Some(nl) = rest[p..].windows(2).position(|w| w == b"\r\n") {
        let n = usize::from_str_radix(std::str::from_utf8(&rest[p..p + nl]).unwrap().trim(), 16)
            .unwrap();
        p += nl + 2;
        if n == 0 {
            ended = true;
            break;
        }
        if p + n > rest.len() {
            break;
        }
        body.extend_from_slice(&rest[p..p + n]);
        p += n + 2;
    }
    (head, body, true, ended)
}

fn messages(body: &[u8]) -> Vec<serde_json::Value> {
    let v: serde_json::Value = serde_json::from_slice(body).expect("a JSON answer");
    v["messages"].as_array().cloned().unwrap_or_default()
}

// It boots a whole embedded broker, which registers process-global state
// (the facade builder hook) that the `handlers::raft` seam tests must not
// see in the same process: run it alone,
// `cargo +1.99.0 test --lib --locked -- --ignored route_tests`.
#[ignore = "boots an embedded broker (process-global state): run alone with --ignored"]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_pop_route_one_buffer_pieces_and_a_stalled_client() {
    let dir = std::env::temp_dir().join(format!("queen-route-pop-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::env::set_var("QUEEN_RAFT_DISK_HIGH_PCT", "100");
    std::env::set_var("QUEEN_RAFT_DISK_LOW_PCT", "100");
    let broker = crate::embedded::Broker::start(crate::embedded::BrokerConfig::new().raft(&dir))
        .await
        .expect("broker start");
    let st = broker.inner.st.clone();
    let addr = serve(st.clone(), Duration::from_millis(500)).await;

    // (a) A small answer: one buffer with Content-Length, not chunked.
    push(&st, "small", 1, 10).await;
    let (head, body, chunked, _) = get(addr, "/api/v1/pop/queue/small?batch=10").await;
    assert!(head.starts_with("http/1.1 200"), "{head}");
    assert!(
        !chunked && head.contains(&format!("content-length: {}", body.len())),
        "{head}"
    );
    assert_eq!(messages(&body).len(), 1);

    // (b) Several pieces (4 MiB each): chunked, the last chunk, every
    // message in order.
    push(&st, "big", 120, 100 * 1024).await;
    let (head, body, chunked, ended) = get(addr, "/api/v1/pop/queue/big?batch=1000").await;
    assert!(head.starts_with("http/1.1 200"), "{head}");
    assert!(chunked && !head.contains("content-length"), "{head}");
    assert!(ended, "the last chunk");
    assert!(body.len() > 8 << 20, "{}", body.len());
    let got = messages(&body);
    assert_eq!(got.len(), 120);
    assert!(got
        .iter()
        .enumerate()
        .all(|(i, m)| m["data"]["i"] == i as u64));

    // (c) A client that asks for ~40 MB and never reads is cut after the
    // stall; the claims come back at once, their attempt not counted.
    push(&st, "stall", 400, 100 * 1024).await;
    let before = crate::rsm::facade::pop_stream::counters()
        .write_stall_cuts
        .load(std::sync::atomic::Ordering::Relaxed);
    let mut c = tokio::net::TcpStream::connect(addr).await.unwrap();
    c.write_all(b"GET /api/v1/pop/queue/stall?batch=1000 HTTP/1.1\r\nhost: x\r\n\r\n")
        .await
        .unwrap();
    let mut cut = false;
    for _ in 0..100 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        if crate::rsm::facade::pop_stream::counters()
            .write_stall_cuts
            .load(std::sync::atomic::Ordering::Relaxed)
            > before
        {
            cut = true;
            break;
        }
    }
    assert!(cut, "the stalled connection was closed");
    let mut back = Vec::new();
    for _ in 0..100 {
        let (head, body, _, ended) = get(addr, "/api/v1/pop/queue/stall?batch=1000").await;
        if head.starts_with("http/1.1 200") && ended {
            back = messages(&body);
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(back.len(), 400, "every claim was handed back");
    assert!(back.iter().all(|m| m["deliveryAttempt"] == 1));
    drop(c);
    // The node's budget: every answer above was written or dropped.
    let mut zero = false;
    for _ in 0..200 {
        if crate::membudget::answers().stats().held_bytes == 0 {
            zero = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(zero, "the answers budget is back to zero");
    broker.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}
