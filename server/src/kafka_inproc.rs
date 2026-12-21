//! The Kafka wire protocol, IN this broker (`QUEEN_KAFKA_EMBEDDED=true`).
//!
//! The `queen-kafka` library is a translation layer: every Kafka request
//! becomes operations of this broker ([`queen_kafka::core::Broker`]), and the
//! facade keeps nothing that outlives a connection or a leader's term. This
//! module is that door:
//!
//! - **push / fetch** are the state machine's own typed record path
//!   ([`Rsm::push_records`], [`Rsm::fetch_records`]), authorized as the routes;
//! - every other call (queues, configure, KV, positions, the time index) is one
//!   of the broker's JSON routes, handed to its router in-process, so routing,
//!   auth, tenancy and admission are the ones every HTTP client meets;
//! - **cluster** is the raft membership: every voter is a Kafka broker, and the
//!   raft leader leads every partition and coordinates every group.
//!
//! ## Threads
//! The facade's protocol work runs on its own runtime, threads named
//! `queen-kafka` (`QUEEN_KAFKA_THREADS`, default `min(4, cores / 2)`); every
//! call into the broker is spawned onto the broker's runtime. A panic on a
//! facade thread kills one connection; a serve loop that ends is restarted
//! (1 s doubling to 30 s).

use std::collections::BTreeMap;
use std::panic::AssertUnwindSafe;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use futures_util::FutureExt;
use queen_kafka::core::{
    broker_id, AnswerHold, BoxFuture, Broker, ClusterView, FetchEntry, FetchRead, FetchedFrom,
    Holds, LocalAnswer, LocalRequest, LocalResponse, Node, OrderedLocal, Permit, Pushed,
    RawFetched, RawPush, RawRecord, SubClusterView,
};
use tower::ServiceExt;

use crate::config::KafkaFacadeConfig;
use crate::rsm::facade::Rsm;
use crate::util::AbortOnDrop;

const THREAD_NAME: &str = "queen-kafka";
const BACKOFF_INITIAL: Duration = Duration::from_secs(1);
const BACKOFF_MAX: Duration = Duration::from_secs(30);
const HEALTHY_RUN: Duration = Duration::from_secs(3600);
const MAX_BLOCKING_THREADS: usize = 64;

/// How long one of the facade's KV calls may take.
const KV_BUDGET: Duration = Duration::from_secs(10);

/// The deadline of a typed push or fetch (plus the fetch's own wait).
const RECORDS_BUDGET: Duration = Duration::from_secs(30);

// ---------------------------------------------------------------------------
// A fetch's share of the answers budget (2.12).
// ---------------------------------------------------------------------------

/// A Kafka fetch answer's permit of the answers budget, handed to the facade
/// with the records ([`RecordsHeld`](crate::rsm::facade::RecordsHeld)): it is
/// dropped once the answer's frame has been written to the client's socket.
struct AnswerPermit(crate::membudget::Permit);

impl AnswerHold for AnswerPermit {
    fn bytes(&self) -> usize {
        self.0.bytes() as usize
    }

    fn fit(&mut self, bytes: usize) {
        crate::rsm::facade::answer_permit::fit(&mut self.0, bytes);
    }
}

/// Kafka fetches that waited for room in the answers budget, and those
/// answered empty (with `throttle_time_ms`) because none came within their
/// wait.
static FETCH_WAITED_FOR_ROOM: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static FETCH_EMPTY_NO_ROOM: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// `(waited, answered empty)` Kafka fetches, for the metrics.
pub fn fetch_room_counts() -> (u64, u64) {
    use std::sync::atomic::Ordering::Relaxed;
    (
        FETCH_WAITED_FOR_ROOM.load(Relaxed),
        FETCH_EMPTY_NO_ROOM.load(Relaxed),
    )
}

/// The facade's view of one read: the records as Kafka records, the permit
/// as an opaque hold, no room as a throttle.
fn fetch_read(read: crate::rsm::facade::RecordsHeld) -> FetchRead {
    use std::sync::atomic::Ordering::Relaxed;
    if read.waited {
        FETCH_WAITED_FOR_ROOM.fetch_add(1, Relaxed);
    }
    if read.no_room.is_some() {
        FETCH_EMPTY_NO_ROOM.fetch_add(1, Relaxed);
    }
    let mut hold = Holds::default();
    hold.push(
        read.held
            .map(|p| Box::new(AnswerPermit(p)) as Box<dyn AnswerHold>),
    );
    FetchRead {
        parts: read
            .entries
            .into_iter()
            .map(|f| RawFetched {
                records: f
                    .records
                    .into_iter()
                    .map(|r| RawRecord {
                        offset: r.offset as i64,
                        payload: if r.payload.is_empty() {
                            bytes::Bytes::from_static(b"null")
                        } else {
                            r.payload
                        },
                        timestamp_ms: Some(r.created_at_us.div_euclid(1000)),
                    })
                    .collect(),
                high_watermark: f.high_watermark as i64,
                log_start_offset: f.log_start_offset as i64,
                error: f.error.map(str::to_string),
            })
            .collect(),
        hold,
        throttle_ms: read
            .no_room
            .map_or(0, |w| w.as_millis().min(i32::MAX as u128) as i32),
    }
}

// ---------------------------------------------------------------------------
// The door.
// ---------------------------------------------------------------------------

struct RouterDispatch {
    router: axum::Router,
    broker: tokio::runtime::Handle,
    rsm: Arc<dyn Rsm>,
    auth: Arc<crate::auth::Authenticator>,
    peers: Arc<crate::peerclient::PeerClient>,
    /// Last time we triggered a background probe for missing remote sub-cluster
    /// Raft leaders (throttled to avoid spamming remote membership calls).
    last_leader_probe: Mutex<Option<Instant>>,
    /// This node's raft id.
    node_id: u64,
    /// Every voter as a Kafka broker: raft id → (host, port).
    nodes: BTreeMap<u64, (String, i32)>,
}

/// Wire body for internal cross-sub-cluster transactional Produce staging
/// (`POST /api/v1/kafka/_txn/stage`).
#[derive(serde::Serialize, serde::Deserialize)]
struct StageBody {
    tid: String,
    pid: i64,
    epoch: i16,
    topic: String,
    partition: i32,
    records: Vec<StageRecord>,
}

#[derive(serde::Serialize, serde::Deserialize)]
struct StageRecord {
    queue: String,
    partition: String,
    payload_b64: String,
    txn: Option<String>,
}

/// Active transaction-staging handle for the in-process Kafka facade on this
/// node (present while `queen_kafka::serve_with_stage` is running).
static TXN_STAGE: OnceLock<Mutex<Option<(tokio::runtime::Handle, queen_kafka::TxnStageHandle)>>> =
    OnceLock::new();

fn set_txn_stage(handle: Option<(tokio::runtime::Handle, queen_kafka::TxnStageHandle)>) {
    let slot = TXN_STAGE.get_or_init(|| Mutex::new(None));
    *slot.lock().unwrap_or_else(|e| e.into_inner()) = handle;
}

/// `POST /api/v1/kafka/_txn/stage` — broker to broker: stage decoded
/// transactional Produce records from a non-coordinator sub-cluster's
/// partition leader onto sub-cluster 0's transaction coordinator.
pub async fn handle_txn_stage(
    headers: axum::http::HeaderMap,
    body: axum::body::Bytes,
) -> axum::response::Response {
    use axum::http::StatusCode;
    use axum::response::IntoResponse;
    use base64::{engine::general_purpose::STANDARD, Engine};
    if !crate::peerclient::forwarded(&headers) {
        return (
            StatusCode::FORBIDDEN,
            [(axum::http::header::CONTENT_TYPE, "application/json")],
            "{\"error\":\"internal_only\"}",
        )
            .into_response();
    }
    let req: StageBody = match serde_json::from_slice(&body) {
        Ok(r) => r,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                [(axum::http::header::CONTENT_TYPE, "application/json")],
                format!("{{\"error\":\"bad stage body: {e}\"}}"),
            )
                .into_response();
        }
    };
    let mut records = Vec::with_capacity(req.records.len());
    for r in req.records {
        let Ok(payload) = STANDARD.decode(&r.payload_b64) else {
            return (
                StatusCode::BAD_REQUEST,
                [(axum::http::header::CONTENT_TYPE, "application/json")],
                "{\"error\":\"invalid payload_b64\"}",
            )
                .into_response();
        };
        records.push(RawPush {
            queue: r.queue,
            partition: r.partition,
            payload,
            txn: r.txn,
        });
    }
    let bearer = headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .map(|raw| {
            if raw.len() > 7 && raw[..7].eq_ignore_ascii_case("bearer ") {
                raw[7..].to_string()
            } else {
                raw.to_string()
            }
        });
    let active = TXN_STAGE
        .get()
        .and_then(|m| m.lock().ok().and_then(|g| g.clone()));
    let Some((rt, handle)) = active else {
        // 16 = NOT_COORDINATOR
        return (
            StatusCode::OK,
            [(axum::http::header::CONTENT_TYPE, "application/json")],
            "{\"code\":16}",
        )
            .into_response();
    };
    let code = match rt
        .spawn(async move {
            handle
                .stage_records(
                    bearer.as_deref(),
                    &req.tid,
                    req.pid,
                    req.epoch,
                    &req.topic,
                    req.partition,
                    records,
                )
                .await
        })
        .await
    {
        Ok(code) => code,
        Err(_) => 16,
    };
    (
        StatusCode::OK,
        [(axum::http::header::CONTENT_TYPE, "application/json")],
        format!("{{\"code\":{code}}}"),
    )
        .into_response()
}

impl RouterDispatch {
    fn tenant() -> String {
        crate::tenant::Tenant::default_tenant().as_str().to_string()
    }
}

/// The facade's KV call without the router: authorized as the route, then
/// straight to the state machine, minus the tenant KV rate ladder.
async fn direct_kv(
    rsm: Arc<dyn Rsm>,
    auth: Arc<crate::auth::Authenticator>,
    req: LocalRequest,
) -> axum::response::Response {
    use axum::response::IntoResponse;
    if let Err((status, why)) = crate::auth::authorize_route(
        &auth,
        &axum::http::Method::POST,
        "/api/v1/kv",
        req.bearer.as_deref(),
    )
    .await
    {
        return (status, format!("{{\"error\":\"{why}\"}}")).into_response();
    }
    let ops = match req
        .body
        .as_deref()
        .map(serde_json::from_str::<serde_json::Value>)
    {
        Some(Ok(serde_json::Value::Object(mut o))) => match o.remove("operations") {
            Some(serde_json::Value::Array(ops)) => ops,
            _ => {
                return (
                    axum::http::StatusCode::BAD_REQUEST,
                    "{\"error\":\"kv_bad_body\"}",
                )
                    .into_response()
            }
        },
        _ => {
            return (
                axum::http::StatusCode::BAD_REQUEST,
                "{\"error\":\"kv_bad_body\"}",
            )
                .into_response()
        }
    };
    crate::handlers::facade_kv(rsm, RouterDispatch::tenant(), ops, KV_BUDGET).await
}

/// The answer the route would have given for `e`.
/// A Kafka record's headers as Queen headers (PLAN_ROUTING.md §6.2), read
/// from the facade's envelope (`queen_kafka::records`: `"h": [{"k", "v"}]`,
/// values base64): every header whose value is UTF-8 and whose name, in lower
/// case, is a Queen header name, the first of a repeated name, within the
/// limits. The envelope keeps them all, so a Kafka consumer reads the record
/// exactly as it was produced; the copy is what `where` and native consumers
/// read. Stored only where every member reads catalogue version 8 (the push
/// path drops it before).
fn kafka_headers_of(payload: &[u8]) -> Vec<(String, String)> {
    use base64::{engine::general_purpose::STANDARD, Engine};
    // Only an envelope with headers carries `"h"`; anything else has none.
    if !payload.windows(4).any(|w| w == b"\"h\":") {
        return Vec::new();
    }
    let Ok(v) = serde_json::from_slice::<serde_json::Value>(payload) else {
        return Vec::new();
    };
    let Some(list) = v.get("h").and_then(serde_json::Value::as_array) else {
        return Vec::new();
    };
    let mut out: Vec<(String, String)> = Vec::new();
    let mut bytes = 2usize;
    for h in list {
        let (Some(k), Some(raw)) = (
            h.get("k").and_then(serde_json::Value::as_str),
            h.get("v").and_then(serde_json::Value::as_str),
        ) else {
            continue;
        };
        let key = k.to_ascii_lowercase();
        if !crate::frames::header_key_valid(&key)
            || key.starts_with(crate::frames::RESERVED_HEADER_PREFIX)
            || out.iter().any(|(n, _)| *n == key)
        {
            continue;
        }
        let Ok(decoded) = STANDARD.decode(raw) else {
            continue;
        };
        let Ok(text) = String::from_utf8(decoded) else {
            continue;
        };
        bytes += 3 + key.len() + text.len();
        if out.len() >= crate::frames::max_headers() || bytes > crate::frames::max_header_bytes() {
            break;
        }
        out.push((key, text));
    }
    out
}

async fn refusal(e: crate::rsm::facade::RsmError) -> LocalResponse {
    let response = crate::handlers::raft::err_response(e);
    let status = response.status().as_u16();
    let retry_after = response
        .headers()
        .get(axum::http::header::RETRY_AFTER)
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .map(|b| String::from_utf8_lossy(&b).into_owned())
        .unwrap_or_default();
    LocalResponse {
        status,
        retry_after,
        body,
    }
}

/// The route's authorization for a typed call: the JWT subject, or the
/// refusal the router would have answered.
async fn authorize(
    auth: &crate::auth::Authenticator,
    path: &str,
    bearer: Option<&str>,
) -> Result<Option<String>, LocalResponse> {
    crate::auth::authorize_route(auth, &axum::http::Method::POST, path, bearer)
        .await
        .map_err(|(status, why)| LocalResponse {
            status: status.as_u16(),
            retry_after: None,
            body: format!("{{\"error\":\"{why}\"}}"),
        })
}

impl Broker for RouterDispatch {
    fn call(&self, req: LocalRequest) -> BoxFuture<'static, Result<LocalResponse, String>> {
        let router = self.router.clone();
        let (rsm, auth) = (Arc::clone(&self.rsm), Arc::clone(&self.auth));
        let task = self.broker.spawn(async move {
            let response = if req.method == "POST"
                && req.path == "/api/v1/kv"
                && rsm.route() == crate::rsm::facade::Route::Local
            {
                direct_kv(rsm, auth, req).await
            } else {
                let request = build_request(req)?;
                match router.oneshot(request).await {
                    Ok(r) => r,
                    Err(never) => match never {},
                }
            };
            let status = response.status().as_u16();
            let retry_after = response
                .headers()
                .get(axum::http::header::RETRY_AFTER)
                .and_then(|v| v.to_str().ok())
                .map(str::to_string);
            let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .map_err(|e| format!("in-process response body: {e}"))?;
            Ok(LocalResponse {
                status,
                retry_after,
                body: String::from_utf8_lossy(&bytes).into_owned(),
            })
        });
        Box::pin(async move {
            task.await
                .map_err(|e| format!("the broker task serving an in-process call ended: {e}"))?
        })
    }

    /// The broker's push admission ([`crate::rsm::admit`]), taken by the
    /// facade for a Produce frame before it decodes a record.
    fn admit(&self, bytes: usize) -> BoxFuture<'static, Result<Option<Permit>, u64>> {
        Box::pin(async move {
            match crate::rsm::admit::global() {
                None => Ok(None),
                Some(gate) => gate
                    .admit(bytes)
                    .await
                    .map(|a| Some(Box::new(a) as Permit))
                    .map_err(|o| o.retry_after_s),
            }
        })
    }

    fn push(
        &self,
        bearer: Option<String>,
        items: Vec<RawPush>,
        admitted: Option<Permit>,
    ) -> OrderedLocal {
        let (rsm, auth) = (Arc::clone(&self.rsm), Arc::clone(&self.auth));
        let (ordered, in_log) = crate::rsm::facade::OrderedPush::new();
        let task = self.broker.spawn(async move {
            // Admitted by its frame before the facade decoded it: held until
            // the push answers, and not taken a second time by the push.
            let pre_admitted = admitted.is_some();
            let _admitted = admitted;
            let sub = match authorize(&auth, "/api/v1/push", bearer.as_deref()).await {
                Ok(sub) => sub,
                Err(refused) => return LocalAnswer::Refused(refused),
            };
            let mut ctx = crate::rsm::facade::ReqCtx::new(
                RouterDispatch::tenant(),
                crate::rsm::facade::Deadline::after(RECORDS_BUDGET),
            )
            .with_producer_sub(sub);
            ctx.ordered = Some(ordered);
            let records = items
                .into_iter()
                .map(|i| crate::rsm::facade::RecordPush {
                    headers: kafka_headers_of(&i.payload),
                    queue: i.queue,
                    partition: i.partition,
                    payload: i.payload,
                    txn: i.txn,
                })
                .collect();
            let pushed = if pre_admitted {
                crate::rsm::admit::pre_admitted_scope(rsm.push_records(ctx, records)).await
            } else {
                rsm.push_records(ctx, records).await
            };
            match pushed {
                Ok(out) => LocalAnswer::Done(
                    out.into_iter()
                        .map(|o| Pushed {
                            status: o.status.to_string(),
                            offset: o.offset.map(|v| v as i64),
                        })
                        .collect(),
                ),
                Err(e) => LocalAnswer::Refused(refusal(e).await),
            }
        });
        OrderedLocal {
            in_log: Box::pin(async move { in_log.await.unwrap_or(false) }),
            done: Box::pin(async move {
                task.await
                    .map_err(|e| format!("the broker task serving an in-process push ended: {e}"))
            }),
        }
    }

    fn fetch(
        &self,
        bearer: Option<String>,
        entries: Vec<FetchEntry>,
        max_wait_ms: i64,
        min_bytes: i64,
        max_bytes: Option<i64>,
    ) -> BoxFuture<'static, Result<LocalAnswer<FetchRead>, String>> {
        let (rsm, auth) = (Arc::clone(&self.rsm), Arc::clone(&self.auth));
        let task = self.broker.spawn(async move {
            if let Err(refused) = authorize(&auth, "/api/v1/fetch", bearer.as_deref()).await {
                return LocalAnswer::Refused(refused);
            }
            let max_wait_ms = max_wait_ms.clamp(0, 30_000) as u64;
            let mut ctx = crate::rsm::facade::ReqCtx::new(
                RouterDispatch::tenant(),
                crate::rsm::facade::Deadline::after(
                    RECORDS_BUDGET + Duration::from_millis(max_wait_ms),
                ),
            );
            // Never unlimited: absent, zero or negative is the facade's ceiling
            // (QUEEN_KAFKA_FETCH_MAX_BYTES), and nothing asks past it.
            let ceiling = queen_kafka::config::fetch_max_bytes();
            ctx.fetch_max_bytes = Some(
                max_bytes
                    .filter(|b| *b > 0)
                    .map_or(ceiling, |b| b.min(ceiling))
                    .max(1) as usize,
            );
            let asks = entries
                .into_iter()
                .map(|e| crate::rsm::facade::RecordFetch {
                    queue: e.queue,
                    partition: e.partition,
                    offset: e.offset.max(0) as u64,
                    max_bytes: e.max_bytes.clamp(1, 8 << 20) as usize,
                })
                .collect();
            match rsm
                .fetch_records(ctx, asks, max_wait_ms, min_bytes.max(0) as usize)
                .await
            {
                Ok(read) => LocalAnswer::Done(fetch_read(read)),
                Err(e) => LocalAnswer::Refused(refusal(e).await),
            }
        });
        // A fetch nobody waits for any more (its connection closed, or the
        // facade answered from another read of a split fetch) stops parking.
        let task = AbortOnDrop(task);
        Box::pin(async move {
            let mut task = task;
            (&mut task.0)
                .await
                .map_err(|e| format!("the broker task serving an in-process fetch ended: {e}"))
        })
    }

    fn cluster(&self) -> ClusterView {
        let tenant = RouterDispatch::tenant();
        if let Some(topo) = self.rsm.kafka_topology(&tenant) {
            let mut nodes = Vec::new();
            let mut sub_clusters = Vec::with_capacity(topo.sub_clusters.len());
            let mut missing_leader = false;
            for sc in &topo.sub_clusters {
                if sc.leader_node.is_none() && sc.id != topo.local_sub_cluster {
                    missing_leader = true;
                }
                let sc_nodes: Vec<i32> = sc
                    .nodes
                    .iter()
                    .map(|(nid, host, port)| {
                        let id = broker_id(sc.id, *nid);
                        nodes.push(Node {
                            id,
                            host: host.clone(),
                            port: *port,
                        });
                        id
                    })
                    .collect();
                sub_clusters.push(SubClusterView {
                    id: sc.id,
                    leader: sc.leader_node.map(|l| broker_id(sc.id, l)),
                    nodes: sc_nodes,
                });
            }
            if missing_leader {
                let should_probe = {
                    let mut last = self
                        .last_leader_probe
                        .lock()
                        .unwrap_or_else(|e| e.into_inner());
                    if last.is_none_or(|t| t.elapsed() >= Duration::from_secs(2)) {
                        *last = Some(Instant::now());
                        true
                    } else {
                        false
                    }
                };
                if should_probe {
                    let rsm = Arc::clone(&self.rsm);
                    let t = tenant.clone();
                    self.broker.spawn(async move {
                        rsm.refresh_kafka_leaders(&t).await;
                    });
                }
            }
            let leader0 = sub_clusters
                .iter()
                .find(|s| s.id == 0)
                .and_then(|s| s.leader);
            return ClusterView {
                node_id: broker_id(topo.local_sub_cluster, topo.local_node_id),
                leader: leader0,
                nodes,
                local_sub_cluster: topo.local_sub_cluster,
                leads_local: topo.leads_local,
                sub_clusters,
            };
        }
        let leader = if self.rsm.leads(&tenant) {
            Some(self.node_id)
        } else {
            self.rsm.leader_node(&tenant)
        };
        ClusterView::single(
            self.node_id as i32,
            leader.map(|l| l as i32),
            self.nodes
                .iter()
                .map(|(id, (host, port))| Node {
                    id: *id as i32,
                    host: host.clone(),
                    port: *port,
                })
                .collect(),
        )
    }

    fn place_topic_namespace(
        &self,
        _bearer: Option<String>,
        topic: String,
        buckets: u32,
    ) -> BoxFuture<'static, Result<Option<(String, usize)>, String>> {
        let rsm = Arc::clone(&self.rsm);
        let bucket = queen_kafka::bucket_of(&topic, buckets);
        let task = self.broker.spawn(async move {
            rsm.ensure_kafka_bucket(&RouterDispatch::tenant(), bucket)
                .await
                .map_err(|e| e.to_string())
        });
        Box::pin(async move {
            task.await
                .map_err(|e| format!("topic bucket placement task failed: {e}"))?
        })
    }

    fn stage_txn_records(
        &self,
        bearer: Option<String>,
        tid: String,
        pid: i64,
        epoch: i16,
        topic: String,
        partition: i32,
        records: Vec<RawPush>,
    ) -> BoxFuture<'static, Result<i16, String>> {
        use base64::{engine::general_purpose::STANDARD, Engine};
        let rsm = Arc::clone(&self.rsm);
        let peers = Arc::clone(&self.peers);
        let task = self.broker.spawn(async move {
            let addrs = rsm.kafka_coordinator_http_addrs();
            if addrs.is_empty() {
                return Err("no coordinator (sub-cluster 0) HTTP addresses known".to_string());
            }
            let body = StageBody {
                tid,
                pid,
                epoch,
                topic,
                partition,
                records: records
                    .into_iter()
                    .map(|r| StageRecord {
                        queue: r.queue,
                        partition: r.partition,
                        payload_b64: STANDARD.encode(&r.payload),
                        txn: r.txn,
                    })
                    .collect(),
            };
            let raw = serde_json::to_vec(&body).map_err(|e| format!("encode stage body: {e}"))?;
            let bytes = axum::body::Bytes::from(raw);
            let mut headers = crate::peerclient::internal_headers();
            if let Some(tok) = bearer.filter(|s| !s.is_empty()) {
                if let Ok(v) = axum::http::HeaderValue::from_str(&format!("Bearer {tok}")) {
                    headers.push((axum::http::header::AUTHORIZATION, v));
                }
            }
            let mut last_err = String::from("coordinator unreachable");
            for addr in addrs {
                let url = format!("{}/api/v1/kafka/_txn/stage", addr.trim_end_matches('/'));
                match peers
                    .call(
                        axum::http::Method::POST,
                        &url,
                        &headers,
                        bytes.clone(),
                        RECORDS_BUDGET,
                    )
                    .await
                {
                    Ok(resp) if resp.status.is_success() => {
                        let v: serde_json::Value = serde_json::from_slice(&resp.body)
                            .map_err(|e| format!("bad stage response: {e}"))?;
                        let code = v.get("code").and_then(|c| c.as_i64()).unwrap_or(16) as i16;
                        // 16 = NOT_COORDINATOR: try next sub-cluster 0 node.
                        if code == 16 {
                            last_err = format!("node {addr} is not coordinator");
                            continue;
                        }
                        return Ok(code);
                    }
                    Ok(resp) => {
                        last_err = format!(
                            "coordinator {addr} answered {}: {}",
                            resp.status.as_u16(),
                            String::from_utf8_lossy(&resp.body)
                        );
                    }
                    Err(e) => last_err = e,
                }
            }
            Err(last_err)
        });
        Box::pin(async move {
            task.await
                .map_err(|e| format!("txn stage task failed: {e}"))?
        })
    }

    /// The dashboard's count of Kafka reads, per queue, as the answer carried
    /// them: a pop as a native consumer's pop counts (the pop rate, its lag,
    /// the node's pop throughput), and the Kafka fetch series beside it.
    fn note_fetched(&self, _bearer: Option<&str>, from: &[FetchedFrom]) {
        let Some(m) = crate::metrics::global() else {
            return;
        };
        let tenant = crate::tenant::Tenant::default_tenant();
        let total: u64 = from.iter().map(|f| f.records).sum();
        if total > 0 {
            m.pop.record_request(total as usize);
        }
        for f in from {
            m.per_queue
                .add_fetched(tenant.as_str(), &f.queue, f.records);
            m.per_queue.add_pop(tenant.as_str(), &f.queue, f.records);
            m.per_queue.add_pop_lag(
                tenant.as_str(),
                &f.queue,
                f.lag_sum_ms,
                f.lag_max_ms,
                f.records,
            );
        }
    }
}

/// The HTTP request the facade stands for, as an axum request.
fn build_request(req: LocalRequest) -> Result<axum::http::Request<axum::body::Body>, String> {
    use axum::http::header;
    let mut builder = axum::http::Request::builder()
        .method(req.method)
        .uri(req.path.as_str())
        .header(header::CONTENT_TYPE, "application/json")
        .extension(crate::handlers::raft::KafkaFacadeCall);
    if let Some(host) = &req.host {
        builder = builder.header(header::HOST, host.as_str());
    }
    if let Some(token) = &req.bearer {
        builder = builder.header(header::AUTHORIZATION, format!("Bearer {token}"));
    }
    let body = match req.body {
        Some(b) => {
            builder = builder.header(header::CONTENT_LENGTH, b.len());
            axum::body::Body::from(b)
        }
        None => axum::body::Body::empty(),
    };
    builder
        .body(body)
        .map_err(|e| format!("in-process request for {}: {e}", req.path))
}

/// Every raft voter as a Kafka broker. This node is advertised at
/// `QUEEN_KAFKA_ADVERTISED_ADDR`; another at its entry in `QUEEN_KAFKA_PEERS`
/// (`1=host:port,2=host:port,…`) when that is set, else at the host of its raft
/// HTTP address with the same Kafka port, which is the shape of a StatefulSet
/// (one headless name per pod, one port everywhere).
fn kafka_nodes(cfg: &queen_kafka::Config) -> (u64, BTreeMap<u64, (String, i32)>) {
    let own = (cfg.advertised_host.clone(), cfg.advertised_port);
    let explicit: BTreeMap<u64, (String, i32)> = std::env::var("QUEEN_KAFKA_PEERS")
        .unwrap_or_default()
        .split(',')
        .filter_map(|part| {
            let (id, addr) = part.trim().split_once('=')?;
            Some((
                id.trim().parse().ok()?,
                queen_kafka::config::split_host_port(addr.trim())?,
            ))
        })
        .collect();
    match crate::rsm::replicator::raft::cluster::ClusterConfig::from_env() {
        Ok(Some(c)) => {
            let nodes = c
                .members
                .iter()
                .map(|(id, n)| {
                    if *id == c.node_id {
                        return (*id, own.clone());
                    }
                    if let Some(addr) = explicit.get(id) {
                        return (*id, addr.clone());
                    }
                    let host = queen_kafka::config::split_host_port(&n.http)
                        .map(|(h, _)| h)
                        .unwrap_or_else(|| n.http.clone());
                    (*id, (host, cfg.advertised_port))
                })
                .collect();
            (c.node_id, nodes)
        }
        _ => {
            let id = crate::rsm::replicator::raft::cluster::node_id_from_env().unwrap_or(1);
            (id, BTreeMap::from([(id, own)]))
        }
    }
}

// ---------------------------------------------------------------------------
// Boot.
// ---------------------------------------------------------------------------

/// The facade's configuration, resolved at BOOT so a missing
/// `QUEEN_KAFKA_ADVERTISED_ADDR` fails the broker's boot with its own sentence.
pub fn preflight() -> Result<queen_kafka::Config, String> {
    // The request frames the listener may hold at once, by default a share
    // of this node's memory (2.12, `membudget.rs`): a fixed 256 MiB was half
    // of a 512 MiB node. `QUEEN_KAFKA_INFLIGHT_BYTES` still wins.
    queen_kafka::config::set_default_inflight_bytes(kafka_inflight_default(
        crate::membudget::plan_limit_bytes(),
    ));
    queen_kafka::Config::from_env()
}

/// The Kafka listener's in-flight default on a node with `limit` bytes of
/// memory: 12% of it, at least 16 MiB, never more than the 256 MiB it was.
fn kafka_inflight_default(limit: u64) -> u64 {
    crate::membudget::share_of(limit, 12, 16 << 20, 256 << 20)
}

#[cfg(test)]
mod inflight_tests {
    #[test]
    fn the_kafka_inflight_default_fits_the_node() {
        let mib = 1u64 << 20;
        assert_eq!(
            super::kafka_inflight_default(512 * mib),
            512 * mib / 100 * 12
        );
        assert_eq!(super::kafka_inflight_default(64 * mib), 16 * mib);
        assert_eq!(
            super::kafka_inflight_default(6 << 30),
            256 * mib,
            "never raised"
        );
    }
}

/// `QUEEN_KAFKA_THREADS`, default `min(4, cores / 2)`, at least 1.
fn worker_threads() -> usize {
    let cores = std::thread::available_parallelism().map_or(2, |n| n.get());
    let default = (cores / 2).clamp(1, 4);
    std::env::var("QUEEN_KAFKA_THREADS")
        .ok()
        .and_then(|v| v.trim().parse::<usize>().ok())
        .filter(|n| (1..=256).contains(n))
        .unwrap_or(default)
}

/// A running in-process facade: what `run_raft` holds to stop it.
pub struct InProcess {
    stop: tokio::sync::watch::Sender<bool>,
    done: Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
    grace: Duration,
}

/// Start the facade on its own runtime. Must be called from the broker
/// runtime: calls into the broker are spawned onto the runtime current here.
pub fn start(
    knobs: &KafkaFacadeConfig,
    cfg: queen_kafka::Config,
    router: axum::Router,
    _own_port: &str,
    _raft_dir: &str,
    rsm: Arc<dyn Rsm>,
    auth: Arc<crate::auth::Authenticator>,
) -> Arc<InProcess> {
    let (node_id, nodes) = kafka_nodes(&cfg);
    let broker: Arc<dyn Broker> = Arc::new(RouterDispatch {
        router,
        broker: tokio::runtime::Handle::current(),
        rsm,
        auth,
        peers: Arc::new(crate::peerclient::PeerClient::new()),
        last_leader_probe: Mutex::new(None),
        node_id,
        nodes,
    });
    let threads = worker_threads();
    let status = Arc::new(Status::new(&cfg, threads));
    let _ = STATUS.set(Arc::clone(&status));
    let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let (done_tx, done_rx) = tokio::sync::oneshot::channel();
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .worker_threads(threads)
        .max_blocking_threads(MAX_BLOCKING_THREADS)
        .thread_name(THREAD_NAME)
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(e) => crate::obs::fatal(format!("cannot build the Kafka facade runtime: {e}")),
    };
    tracing::info!(
        target: "kafka",
        threads,
        node_id,
        listen = %cfg.listen,
        advertised = %cfg.advertised(),
        "starting the Kafka facade in-process"
    );
    let spawned = std::thread::Builder::new()
        .name(format!("{THREAD_NAME}-main"))
        .spawn(move || {
            runtime.block_on(supervise(cfg, broker, stop_rx, status));
            runtime.shutdown_timeout(Duration::from_millis(500));
            let _ = done_tx.send(());
        });
    if let Err(e) = spawned {
        crate::obs::fatal(format!("cannot start the Kafka facade thread: {e}"));
    }
    Arc::new(InProcess {
        stop: stop_tx,
        done: Mutex::new(Some(done_rx)),
        grace: Duration::from_millis(knobs.shutdown_grace_ms),
    })
}

impl InProcess {
    /// Stop accepting and wait for the facade, bounded by
    /// `QUEEN_KAFKA_SHUTDOWN_GRACE_MS`.
    pub async fn shutdown(&self) {
        let _ = self.stop.send(true);
        let done = self.done.lock().ok().and_then(|mut d| d.take());
        if let Some(done) = done {
            if tokio::time::timeout(self.grace, done).await.is_err() {
                tracing::warn!(
                    target: "shutdown",
                    grace_ms = self.grace.as_millis() as u64,
                    "the in-process Kafka facade did not stop inside its grace window"
                );
            }
        }
    }
}

async fn supervise(
    cfg: queen_kafka::Config,
    broker: Arc<dyn Broker>,
    stop: tokio::sync::watch::Receiver<bool>,
    status: Arc<Status>,
) {
    let mut backoff = BACKOFF_INITIAL;
    loop {
        if *stop.borrow() {
            break;
        }
        let started = Instant::now();
        status.running();
        let mut until = stop.clone();
        let stop_signal = async move {
            let _ = until.wait_for(|stopping| *stopping).await;
        };
        let rt_handle = tokio::runtime::Handle::current();
        let outcome = AssertUnwindSafe(queen_kafka::serve_with_stage(
            cfg.clone(),
            Arc::clone(&broker),
            stop_signal,
            move |handle| set_txn_stage(Some((rt_handle, handle))),
        ))
        .catch_unwind()
        .await;
        set_txn_stage(None);
        if *stop.borrow() {
            break;
        }
        let reason = match outcome {
            Ok(Ok(())) => "the accept loop ended".to_string(),
            Ok(Err(e)) => e,
            Err(payload) => format!("panicked: {}", panic_text(payload.as_ref())),
        };
        if started.elapsed() >= HEALTHY_RUN {
            backoff = BACKOFF_INITIAL;
        }
        status.exited(&reason, backoff);
        tracing::error!(
            target: "kafka",
            reason = %reason,
            backoff_ms = backoff.as_millis() as u64,
            "the in-process Kafka facade stopped; restarting it"
        );
        let mut until = stop.clone();
        tokio::select! {
            _ = tokio::time::sleep(backoff) => {}
            _ = until.wait_for(|stopping| *stopping) => break,
        }
        backoff = (backoff * 2).min(BACKOFF_MAX);
    }
    status.stopped();
}

fn panic_text(payload: &(dyn std::any::Any + Send)) -> String {
    payload
        .downcast_ref::<&str>()
        .map(|s| s.to_string())
        .or_else(|| payload.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "<non-string panic payload>".to_string())
}

// ---------------------------------------------------------------------------
// /status
// ---------------------------------------------------------------------------

static STATUS: OnceLock<Arc<Status>> = OnceLock::new();

struct Status {
    threads: usize,
    listen: String,
    advertised: String,
    inner: Mutex<StatusInner>,
}

struct StatusInner {
    phase: &'static str,
    since: Instant,
    restarts: u64,
    last_exit: Option<String>,
    backoff_ms: u64,
}

impl Status {
    fn new(cfg: &queen_kafka::Config, threads: usize) -> Status {
        Status {
            threads,
            listen: cfg.listen.clone(),
            advertised: cfg.advertised(),
            inner: Mutex::new(StatusInner {
                phase: "starting",
                since: Instant::now(),
                restarts: 0,
                last_exit: None,
                backoff_ms: 0,
            }),
        }
    }

    fn with(&self, f: impl FnOnce(&mut StatusInner)) {
        if let Ok(mut g) = self.inner.lock() {
            f(&mut g);
        }
    }

    fn running(&self) {
        self.with(|s| {
            if s.phase == "backoff" {
                s.restarts += 1;
            }
            s.phase = "running";
            s.since = Instant::now();
            s.backoff_ms = 0;
        });
    }

    fn exited(&self, reason: &str, backoff: Duration) {
        self.with(|s| {
            s.phase = "backoff";
            s.since = Instant::now();
            s.last_exit = Some(reason.chars().take(512).collect());
            s.backoff_ms = backoff.as_millis() as u64;
        });
    }

    fn stopped(&self) {
        self.with(|s| {
            s.phase = "stopped";
            s.since = Instant::now();
        });
    }
}

/// The `kafka` block of `GET /status`, or `None` when the facade is off.
pub fn status_value() -> Option<serde_json::Value> {
    let st = STATUS.get()?;
    let g = st.inner.lock().ok()?;
    Some(serde_json::json!({
        "mode": "in-process",
        "transport": "in-process",
        "phase": g.phase,
        "threads": st.threads,
        "listen": st.listen,
        "advertised": st.advertised,
        "restarts": g.restarts,
        "lastExit": g.last_exit,
        "uptimeMs": if g.phase == "running" { g.since.elapsed().as_millis() as u64 } else { 0 },
        "backoffMs": g.backoff_ms,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The facade's threads must not be core threads, or a facade panic would
    /// abort the broker (obs::panic_policy aborts only on the core).
    #[test]
    fn the_facade_threads_are_not_core_threads() {
        use crate::obs::panic_policy::is_core_thread_name;
        assert!(!is_core_thread_name(THREAD_NAME));
        assert!(!is_core_thread_name(&format!("{THREAD_NAME}-main")));
        assert!(is_core_thread_name("queen-rsm-log"));
    }

    /// The request the router sees is the one HTTP would have carried.
    #[test]
    fn a_local_request_becomes_the_http_request_it_stands_for() {
        let req = build_request(LocalRequest {
            method: "POST",
            path: "/api/v1/push".into(),
            host: Some("t1.example".into()),
            bearer: Some("tok".into()),
            body: Some("{\"items\":[]}".into()),
        })
        .unwrap();
        assert_eq!(req.method(), axum::http::Method::POST);
        assert_eq!(req.uri().path(), "/api/v1/push");
        let h = req.headers();
        assert_eq!(h["host"], "t1.example");
        assert_eq!(h["authorization"], "Bearer tok");
        assert_eq!(h["content-type"], "application/json");
        assert_eq!(h["content-length"], "12");
    }
}
