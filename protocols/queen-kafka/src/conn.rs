//! One client connection: read a request, answer it, in order.
//!
//! Kafka's own rule is one request at a time per connection, answered in
//! order. Produce is the one exception here, for throughput: once a push is in
//! the raft log the next request is read while it commits, because anything
//! sent after it lands after it. Answers still leave in request order.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use bytes::{BufMut, Bytes, BytesMut};
use kafka_protocol::messages::*;
use kafka_protocol::protocol::{Decodable, Encodable};
use tokio::io::{AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, Semaphore, SemaphorePermit};

use crate::config;
use crate::core::BoxFuture;
use crate::handlers;
use crate::server::Ctx;
use crate::versions;

/// What a connection knows about its client.
pub struct Conn {
    /// The Queen token SASL/PLAIN carried, sent as the bearer of every call.
    pub bearer: Option<String>,
    pub authenticated: bool,
    pub handshaken: bool,
    pub client_id: String,
    pub client_host: String,
}

/// One answer, in the order its request came.
pub type Reply = BoxFuture<'static, Option<Bytes>>;

pub enum Step {
    Reply(Reply),
    /// Answer, then close: a failed authentication.
    ReplyThenClose(Reply),
    /// `acks=0`: Kafka sends nothing back.
    Silent,
    Close,
}

pub fn ready(bytes: Option<Bytes>) -> Step {
    match bytes {
        Some(b) => Step::Reply(Box::pin(async move { Some(b) })),
        None => Step::Close,
    }
}

pub async fn serve(ctx: Arc<Ctx>, stream: TcpStream, peer: SocketAddr) {
    let (mut rd, wr) = stream.into_split();
    let (tx, rx) = mpsc::channel::<Reply>(16);
    let writer = tokio::spawn(write_loop(wr, rx));
    let mut conn = Conn {
        bearer: None,
        authenticated: false,
        handshaken: false,
        client_id: String::new(),
        client_host: format!("/{}", peer.ip()),
    };
    let (idle, frame_timeout) = (config::idle_timeout(), config::frame_read_timeout());
    // 2.12: at most FETCH_ANSWERS_PER_CONN Fetch answers built and not yet
    // written; the permit rides the answer's bytes until they are written.
    let fetches = Arc::new(Semaphore::new(config::FETCH_ANSWERS_PER_CONN));
    loop {
        // Until the login, a frame is a login's size: nobody known yet makes
        // the broker allocate `max_request_bytes`.
        let max = if ctx.cfg.sasl_required && !conn.authenticated {
            config::PRE_AUTH_MAX_FRAME_BYTES.min(ctx.cfg.max_request_bytes)
        } else {
            ctx.cfg.max_request_bytes
        };
        let (frame, _room) =
            match read_frame(&mut rd, max, &ctx.frame_bytes, idle, frame_timeout).await {
                Ok(Some(f)) => f,
                Ok(None) => break,
                Err(e) => {
                    tracing::debug!(target: "kafka", %peer, error = %e, "connection closed");
                    break;
                }
            };
        // `_room` (the frame's share of QUEEN_KAFKA_INFLIGHT_BYTES) is held
        // until the request is handled: an answer still in flight after this
        // holds the broker's own admission instead (Produce).
        let is_fetch =
            frame.len() >= 2 && i16::from_be_bytes([frame[0], frame[1]]) == ApiKey::Fetch as i16;
        let fetch_slot = if is_fetch {
            match fetches.clone().acquire_owned().await {
                Ok(p) => Some(p),
                Err(_) => break,
            }
        } else {
            None
        };
        match handle(&ctx, &mut conn, frame).await {
            Step::Reply(r) => {
                let r: Reply = match fetch_slot {
                    Some(slot) => Box::pin(async move {
                        r.await
                            .map(|bytes| Bytes::from_owner(Held { bytes, _slot: slot }))
                    }),
                    None => r,
                };
                if tx.send(r).await.is_err() {
                    break;
                }
            }
            Step::ReplyThenClose(r) => {
                let _ = tx.send(r).await;
                break;
            }
            Step::Silent => {}
            Step::Close => break,
        }
    }
    drop(tx);
    let _ = writer.await;
}

/// An answer's bytes and the Fetch slot they hold until written.
struct Held {
    bytes: Bytes,
    _slot: tokio::sync::OwnedSemaphorePermit,
}

impl AsRef<[u8]> for Held {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

/// Writes each answer in turn. An answer's bytes, and whatever rides them
/// (a Fetch's slot and its share of the broker's answers budget), are
/// dropped once written, or with the loop when the connection goes.
async fn write_loop<W: AsyncWrite + Unpin>(mut wr: W, mut rx: mpsc::Receiver<Reply>) {
    let stall = config::write_stall();
    while let Some(reply) = rx.recv().await {
        match reply.await {
            Some(bytes) => {
                if write_all_progressing(&mut wr, &bytes, stall).await.is_err() {
                    break;
                }
            }
            None => break,
        }
    }
    let _ = wr.shutdown().await;
}

/// `write_all`, failing when the client takes none of the bytes for `stall`
/// (2.12, `QUEEN_KAFKA_WRITE_STALL_MS`); each write that takes some resets
/// the clock, so a slow client that reads is never cut.
async fn write_all_progressing<W: AsyncWrite + Unpin>(
    wr: &mut W,
    mut bytes: &[u8],
    stall: Option<Duration>,
) -> std::io::Result<()> {
    let Some(stall) = stall else {
        return wr.write_all(bytes).await;
    };
    while !bytes.is_empty() {
        match tokio::time::timeout(stall, wr.write(bytes)).await {
            Ok(Ok(0)) => return Err(std::io::ErrorKind::WriteZero.into()),
            Ok(Ok(n)) => bytes = &bytes[n..],
            Ok(Err(e)) => return Err(e),
            Err(_) => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "the client took none of its answer: connection closed",
                ))
            }
        }
    }
    Ok(())
}

/// One request frame, and its room in the in-flight frame budget.
///
/// The connection may sit idle for `idle` before a frame starts; once its
/// first byte is in, the rest of the length must follow within
/// `frame_timeout`, and so must the body once it has room. The room is taken
/// BEFORE the buffer is allocated, sized by the announced length: when every
/// connection together holds `QUEEN_KAFKA_INFLIGHT_BYTES` of frames, the next
/// one waits with its bytes in the socket, and TCP slows its sender down.
async fn read_frame<'a>(
    rd: &mut tokio::net::tcp::OwnedReadHalf,
    max: usize,
    room: &'a Semaphore,
    idle: Duration,
    frame_timeout: Duration,
) -> std::io::Result<Option<(Bytes, SemaphorePermit<'a>)>> {
    let timed_out =
        |what: &str| std::io::Error::new(std::io::ErrorKind::TimedOut, what.to_string());
    let mut len = [0u8; 4];
    let first = match tokio::time::timeout(idle, rd.read(&mut len)).await {
        Err(_) => return Err(timed_out("idle past QUEEN_KAFKA_IDLE_TIMEOUT_MS")),
        Ok(Ok(0)) => return Ok(None),
        Ok(Ok(n)) => n,
        Ok(Err(e)) => return Err(e),
    };
    match tokio::time::timeout(frame_timeout, rd.read_exact(&mut len[first..])).await {
        Err(_) => {
            return Err(timed_out(
                "a frame slower than QUEEN_KAFKA_FRAME_READ_TIMEOUT_MS",
            ))
        }
        Ok(Err(e)) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Ok(Err(e)) => return Err(e),
        Ok(Ok(_)) => {}
    }
    let n = i32::from_be_bytes(len);
    if n < 8 || n as usize > max {
        return Err(std::io::Error::other(format!(
            "a request of {n} bytes (at most {max} now)"
        )));
    }
    let n = n as usize;
    // A frame larger than the whole budget takes all of it and runs alone.
    let want = n.min(config::inflight_bytes()).min(u32::MAX as usize) as u32;
    let permit = room
        .acquire_many(want)
        .await
        .map_err(|_| std::io::Error::other("the frame budget is closed"))?;
    let mut buf = vec![0u8; n];
    match tokio::time::timeout(frame_timeout, rd.read_exact(&mut buf)).await {
        Err(_) => Err(timed_out(
            "a frame slower than QUEEN_KAFKA_FRAME_READ_TIMEOUT_MS",
        )),
        Ok(Err(e)) => Err(e),
        Ok(Ok(_)) => Ok(Some((Bytes::from(buf), permit))),
    }
}

/// Header and body of one answer, length-prefixed.
pub fn encode<R: Encodable>(
    key: ApiKey,
    version: i16,
    correlation_id: i32,
    body: &R,
) -> Option<Bytes> {
    let header = ResponseHeader::default().with_correlation_id(correlation_id);
    let header_version = key.response_header_version(version);
    // Sized before it is written: a buffer grown by doubling keeps up to
    // twice a large Fetch answer's bytes for as long as it is in flight.
    let size = header
        .compute_size(header_version)
        .and_then(|h| body.compute_size(version).map(|b| 4 + h + b))
        .unwrap_or(256);
    let mut buf = BytesMut::with_capacity(size);
    buf.put_i32(0);
    if let Err(e) = header.encode(&mut buf, header_version) {
        tracing::error!(target: "kafka", ?key, version, error = %e, "cannot encode a response header");
        return None;
    }
    if let Err(e) = body.encode(&mut buf, version) {
        tracing::error!(target: "kafka", ?key, version, error = %e, "cannot encode a response");
        return None;
    }
    let len = (buf.len() - 4) as i32;
    buf[0..4].copy_from_slice(&len.to_be_bytes());
    Some(buf.freeze())
}

macro_rules! decode {
    ($t:ty, $buf:expr, $version:expr, $key:expr) => {
        match <$t>::decode(&mut $buf, $version) {
            Ok(r) => r,
            Err(e) => {
                tracing::warn!(target: "kafka", key = ?$key, version = $version, error = %e, "undecodable request");
                return Step::Close;
            }
        }
    };
}

async fn handle(ctx: &Arc<Ctx>, conn: &mut Conn, frame: Bytes) -> Step {
    let frame_len = frame.len();
    let key_raw = i16::from_be_bytes([frame[0], frame[1]]);
    let version = i16::from_be_bytes([frame[2], frame[3]]);
    let correlation = i32::from_be_bytes([frame[4], frame[5], frame[6], frame[7]]);
    let Ok(key) = ApiKey::try_from(key_raw) else {
        tracing::debug!(target: "kafka", key_raw, "unknown API key; closing");
        return Step::Close;
    };
    if key == ApiKey::ApiVersions {
        return ready(handlers::meta::api_versions(version, correlation));
    }
    let Some(api) = versions::lookup(key_raw) else {
        tracing::debug!(target: "kafka", ?key, "API not served; closing");
        return Step::Close;
    };
    if version < api.min || version > api.max {
        tracing::debug!(target: "kafka", ?key, version, "version not advertised; closing");
        return Step::Close;
    }
    let mut buf = frame;
    let header = match RequestHeader::decode(&mut buf, key.request_header_version(version)) {
        Ok(h) => h,
        Err(e) => {
            tracing::warn!(target: "kafka", ?key, error = %e, "undecodable request header");
            return Step::Close;
        }
    };
    if let Some(id) = &header.client_id {
        if conn.client_id.as_str() != id.as_str() {
            conn.client_id = id.to_string();
        }
    }
    let gated = !matches!(key, ApiKey::SaslHandshake | ApiKey::SaslAuthenticate);
    if gated && ctx.cfg.sasl_required && !conn.authenticated {
        tracing::info!(target: "kafka", ?key, "request before SASL authentication; closing");
        return Step::Close;
    }
    let reply = |body: Option<Bytes>| ready(body);
    use handlers::*;
    match key {
        ApiKey::Produce => {
            let req = decode!(ProduceRequest, buf, version, key);
            produce::produce(ctx, conn, req, version, correlation, frame_len).await
        }
        ApiKey::Fetch => {
            let req = decode!(FetchRequest, buf, version, key);
            let (out, hold) = fetch::fetch(ctx, conn, req, version).await;
            // The records and their batches go with `out`: from here the
            // frame is the answer's only memory, and its holds ride it until
            // the write loop has written it (2.12).
            let frame = encode(key, version, correlation, &out);
            drop(out);
            reply(frame.map(|f| hold.ride(f)))
        }
        ApiKey::ListOffsets => {
            let req = decode!(ListOffsetsRequest, buf, version, key);
            let out = fetch::list_offsets(ctx, conn, req, version).await;
            reply(encode(key, version, correlation, &out))
        }
        ApiKey::Metadata => {
            let req = decode!(MetadataRequest, buf, version, key);
            match meta::metadata(ctx, conn, req, version).await {
                Some(out) => reply(encode(key, version, correlation, &out)),
                None => Step::Close,
            }
        }
        ApiKey::FindCoordinator => {
            let req = decode!(FindCoordinatorRequest, buf, version, key);
            let out = meta::find_coordinator(ctx, req, version);
            reply(encode(key, version, correlation, &out))
        }
        ApiKey::InitProducerId => {
            let req = decode!(InitProducerIdRequest, buf, version, key);
            let out = meta::init_producer_id(ctx, conn, req).await;
            reply(encode(key, version, correlation, &out))
        }
        ApiKey::AddPartitionsToTxn => {
            let req = decode!(AddPartitionsToTxnRequest, buf, version, key);
            let out = txn::add_partitions(ctx, conn, req).await;
            reply(encode(key, version, correlation, &out))
        }
        ApiKey::AddOffsetsToTxn => {
            let req = decode!(AddOffsetsToTxnRequest, buf, version, key);
            let out = txn::add_offsets(ctx, conn, req).await;
            reply(encode(key, version, correlation, &out))
        }
        ApiKey::TxnOffsetCommit => {
            let req = decode!(TxnOffsetCommitRequest, buf, version, key);
            let out = txn::offset_commit(ctx, conn, req, version).await;
            reply(encode(key, version, correlation, &out))
        }
        ApiKey::EndTxn => {
            let req = decode!(EndTxnRequest, buf, version, key);
            let out = txn::end(ctx, conn, req).await;
            reply(encode(key, version, correlation, &out))
        }
        ApiKey::JoinGroup => {
            let req = decode!(JoinGroupRequest, buf, version, key);
            let out = group::join(ctx, conn, req, version).await;
            reply(encode(key, version, correlation, &out))
        }
        ApiKey::SyncGroup => {
            let req = decode!(SyncGroupRequest, buf, version, key);
            let out = group::sync(ctx, req).await;
            reply(encode(key, version, correlation, &out))
        }
        ApiKey::Heartbeat => {
            let req = decode!(HeartbeatRequest, buf, version, key);
            let out = group::heartbeat(ctx, conn, req);
            reply(encode(key, version, correlation, &out))
        }
        ApiKey::LeaveGroup => {
            let req = decode!(LeaveGroupRequest, buf, version, key);
            let out = group::leave(ctx, req);
            reply(encode(key, version, correlation, &out))
        }
        ApiKey::OffsetCommit => {
            let req = decode!(OffsetCommitRequest, buf, version, key);
            let out = offsets::commit(ctx, conn, req).await;
            reply(encode(key, version, correlation, &out))
        }
        ApiKey::OffsetFetch => {
            let req = decode!(OffsetFetchRequest, buf, version, key);
            let out = offsets::fetch(ctx, conn, req, version).await;
            reply(encode(key, version, correlation, &out))
        }
        ApiKey::ListGroups => {
            let req = decode!(ListGroupsRequest, buf, version, key);
            let out = group::list(ctx, req);
            reply(encode(key, version, correlation, &out))
        }
        ApiKey::DescribeGroups => {
            let req = decode!(DescribeGroupsRequest, buf, version, key);
            let out = group::describe(ctx, req);
            reply(encode(key, version, correlation, &out))
        }
        ApiKey::DeleteGroups => {
            let req = decode!(DeleteGroupsRequest, buf, version, key);
            let out = group::delete(ctx, conn, req).await;
            reply(encode(key, version, correlation, &out))
        }
        ApiKey::CreateTopics => {
            let req = decode!(CreateTopicsRequest, buf, version, key);
            let out = admin::create_topics(ctx, conn, req, version).await;
            reply(encode(key, version, correlation, &out))
        }
        ApiKey::DeleteTopics => {
            let req = decode!(DeleteTopicsRequest, buf, version, key);
            let out = admin::delete_topics(ctx, conn, req, version).await;
            reply(encode(key, version, correlation, &out))
        }
        ApiKey::CreatePartitions => {
            let req = decode!(CreatePartitionsRequest, buf, version, key);
            let out = admin::create_partitions(ctx, conn, req).await;
            reply(encode(key, version, correlation, &out))
        }
        ApiKey::DescribeConfigs => {
            let req = decode!(DescribeConfigsRequest, buf, version, key);
            let out = admin::describe_configs(ctx, conn, req).await;
            reply(encode(key, version, correlation, &out))
        }
        ApiKey::SaslHandshake => {
            let req = decode!(SaslHandshakeRequest, buf, version, key);
            let out = sasl::handshake(conn, req);
            reply(encode(key, version, correlation, &out))
        }
        ApiKey::SaslAuthenticate => {
            let req = decode!(SaslAuthenticateRequest, buf, version, key);
            let (out, close) = sasl::authenticate(ctx, conn, req).await;
            match encode(key, version, correlation, &out) {
                // A failed authentication is answered, then the connection
                // closes, as Kafka does.
                Some(bytes) if close => Step::ReplyThenClose(Box::pin(async move { Some(bytes) })),
                b => reply(b),
            }
        }
        _ => Step::Close,
    }
}

#[cfg(test)]
mod tests {
    //! A Fetch answer's share of the broker's answers budget (2.12): held from
    //! the read to the end of the write, through the real handler and the
    //! real write loop, against a broker that answers from memory.

    use std::pin::Pin;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::Mutex;
    use std::task::{Context, Poll};

    use kafka_protocol::messages::fetch_request::{FetchPartition, FetchTopic};
    use kafka_protocol::protocol::StrBytes;

    use super::*;
    use crate::core::{
        AnswerHold, Broker, ClusterView, FetchEntry, FetchRead, Holds, LocalAnswer, LocalRequest,
        LocalResponse, OrderedLocal, Permit, RawFetched, RawPush, RawRecord,
    };

    /// What the test sees of a hold: its bytes, and whether it was dropped.
    #[derive(Default)]
    struct Seen {
        bytes: AtomicUsize,
        dropped: AtomicBool,
    }

    struct TestHold(Arc<Seen>);

    impl AnswerHold for TestHold {
        fn bytes(&self) -> usize {
            self.0.bytes.load(Ordering::SeqCst)
        }
        fn fit(&mut self, bytes: usize) {
            self.0.bytes.store(bytes, Ordering::SeqCst);
        }
    }

    impl Drop for TestHold {
        fn drop(&mut self) {
            self.0.dropped.store(true, Ordering::SeqCst);
        }
    }

    /// One topic `t` of one partition; every fetch answers `records` (and
    /// `throttle_ms`), holding a [`TestHold`] of twice their bytes, as the
    /// broker reserves for the records and their encoded copy.
    struct Memory {
        records: Vec<RawRecord>,
        throttle_ms: i32,
        seen: Mutex<Vec<Arc<Seen>>>,
    }

    impl Broker for Memory {
        fn call(&self, req: LocalRequest) -> BoxFuture<'static, Result<LocalResponse, String>> {
            let body = if req.path.starts_with("/api/v1/resources/queues") {
                r#"{"queues":[{"name":"t","partitions":1}]}"#
            } else if req.path == "/api/v1/kv" {
                r#"{"ok":true,"results":[{"index":0,"rows":[]}]}"#
            } else {
                panic!("a route this broker does not answer: {}", req.path)
            };
            Box::pin(async move {
                Ok(LocalResponse {
                    status: 200,
                    retry_after: None,
                    body: body.to_string(),
                })
            })
        }

        fn push(&self, _: Option<String>, _: Vec<RawPush>, _: Option<Permit>) -> OrderedLocal {
            unreachable!("the test does not produce")
        }

        fn fetch(
            &self,
            _: Option<String>,
            entries: Vec<FetchEntry>,
            _: i64,
            _: i64,
            _: Option<i64>,
        ) -> BoxFuture<'static, Result<LocalAnswer<FetchRead>, String>> {
            let records = self.records.clone();
            let bytes: usize = records.iter().map(|r| r.payload.len()).sum();
            let seen = Arc::new(Seen::default());
            seen.bytes.store(2 * bytes, Ordering::SeqCst);
            self.seen.lock().unwrap().push(Arc::clone(&seen));
            let mut hold = Holds::default();
            hold.push(Some(Box::new(TestHold(seen))));
            let parts = entries
                .iter()
                .map(|_| RawFetched {
                    records: records.clone(),
                    high_watermark: records.len() as i64,
                    log_start_offset: 0,
                    error: None,
                })
                .collect();
            let throttle_ms = self.throttle_ms;
            Box::pin(async move {
                Ok(LocalAnswer::Done(FetchRead {
                    parts,
                    hold,
                    throttle_ms,
                }))
            })
        }

        fn cluster(&self) -> ClusterView {
            ClusterView::single(1, Some(1), Vec::new())
        }
    }

    fn ctx_of(broker: Arc<Memory>) -> Arc<Ctx> {
        let cfg = crate::config::Config {
            listen: "127.0.0.1:0".into(),
            advertised_host: "localhost".into(),
            advertised_port: 9092,
            default_partitions: 1,
            join_delay: Duration::from_millis(10),
            dedup_window_seconds: 0,
            auto_create: false,
            sasl_required: false,
            max_connections: 10,
            max_request_bytes: 1 << 20,
            buckets: 0,
        };
        let broker: Arc<dyn Broker> = broker;
        let queen = crate::core::Queen::new(Arc::clone(&broker));
        Arc::new(Ctx {
            topics: Arc::new(crate::topics::Topics::new(queen.clone(), 1, 0)),
            groups: crate::groups::Coordinator::new(cfg.join_delay),
            txns: crate::txn::Txns::new(queen.clone()),
            producer_ids: std::sync::atomic::AtomicU64::new(0),
            indexed: crate::presence::Indexed::default(),
            frame_bytes: Semaphore::new(1 << 20),
            logins: crate::handlers::sasl::Logins::default(),
            queen,
            broker,
            cfg,
        })
    }

    fn conn() -> Conn {
        Conn {
            bearer: None,
            authenticated: false,
            handshaken: false,
            client_id: String::new(),
            client_host: "/127.0.0.1".into(),
        }
    }

    /// A Fetch v4 of partition 0 of `t` from offset 0, as its frame (no
    /// length prefix).
    fn fetch_frame() -> Bytes {
        const V: i16 = 4;
        let header = RequestHeader::default()
            .with_request_api_key(ApiKey::Fetch as i16)
            .with_request_api_version(V)
            .with_correlation_id(7)
            .with_client_id(Some(StrBytes::from_static_str("t")));
        let req = FetchRequest::default()
            .with_replica_id(BrokerId(-1))
            .with_max_wait_ms(500)
            .with_min_bytes(1)
            .with_max_bytes(50 << 20)
            .with_topics(vec![FetchTopic::default()
                .with_topic(TopicName(StrBytes::from_static_str("t")))
                .with_partitions(vec![FetchPartition::default()
                    .with_partition(0)
                    .with_fetch_offset(0)
                    .with_partition_max_bytes(8 << 20)])]);
        let mut buf = BytesMut::new();
        header
            .encode(&mut buf, ApiKey::Fetch.request_header_version(V))
            .unwrap();
        req.encode(&mut buf, V).unwrap();
        buf.freeze()
    }

    fn records(n: usize, size: usize) -> Vec<RawRecord> {
        (0..n)
            .map(|i| RawRecord {
                offset: i as i64,
                payload: Bytes::from(format!("\"{}\"", "x".repeat(size))),
                timestamp_ms: Some(1),
            })
            .collect()
    }

    async fn answer_of(ctx: &Arc<Ctx>) -> Bytes {
        match handle(ctx, &mut conn(), fetch_frame()).await {
            Step::Reply(r) => r.await.expect("an answer"),
            _ => panic!("a Fetch is answered"),
        }
    }

    /// A socket that takes `chunk` bytes per write, one write every `every`.
    struct Slow {
        chunk: usize,
        every: Duration,
        nap: Option<Pin<Box<tokio::time::Sleep>>>,
        taken: Arc<AtomicUsize>,
    }

    impl AsyncWrite for Slow {
        fn poll_write(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<std::io::Result<usize>> {
            let every = self.every;
            let nap = self
                .nap
                .get_or_insert_with(|| Box::pin(tokio::time::sleep(every)));
            if nap.as_mut().poll(cx).is_pending() {
                return Poll::Pending;
            }
            self.nap = None;
            let n = buf.len().min(self.chunk);
            self.taken.fetch_add(n, Ordering::SeqCst);
            Poll::Ready(Ok(n))
        }
        fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Poll::Ready(Ok(()))
        }
        fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    use std::future::Future;

    /// The answer's hold outlives the encode, is fitted to the frame (the
    /// records and their batches are gone by then), and is dropped only once
    /// a slow client has taken the frame's last byte.
    #[tokio::test]
    async fn a_fetch_answer_holds_its_room_until_it_is_written() {
        let broker = Arc::new(Memory {
            records: records(50, 2000),
            throttle_ms: 0,
            seen: Mutex::new(Vec::new()),
        });
        let ctx = ctx_of(Arc::clone(&broker));
        let frame = answer_of(&ctx).await;
        let seen = Arc::clone(&broker.seen.lock().unwrap()[0]);
        assert!(
            !seen.dropped.load(Ordering::SeqCst),
            "the hold outlives the encode"
        );
        assert_eq!(
            seen.bytes.load(Ordering::SeqCst),
            frame.len(),
            "fitted to the frame"
        );
        assert!(frame.len() > 100_000, "{}", frame.len());
        let taken = Arc::new(AtomicUsize::new(0));
        let slow = Slow {
            chunk: 16 * 1024,
            every: Duration::from_millis(5),
            nap: None,
            taken: Arc::clone(&taken),
        };
        let (tx, rx) = mpsc::channel::<Reply>(1);
        let len = frame.len();
        let writer = tokio::spawn(write_loop(slow, rx));
        tx.send(Box::pin(async move { Some(frame) })).await.unwrap();
        // Part way through the write: still held.
        while taken.load(Ordering::SeqCst) < len / 2 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        assert!(taken.load(Ordering::SeqCst) < len);
        assert!(
            !seen.dropped.load(Ordering::SeqCst),
            "held while the client reads"
        );
        drop(tx);
        writer.await.unwrap();
        assert_eq!(taken.load(Ordering::SeqCst), len);
        assert!(
            seen.dropped.load(Ordering::SeqCst),
            "given back once written"
        );
    }

    /// The broker found no room within the fetch's wait: the answer carries
    /// the bounds, no records, no error, and the wait as `throttle_time_ms`.
    #[tokio::test]
    async fn a_fetch_without_room_is_answered_empty_with_its_throttle() {
        let broker = Arc::new(Memory {
            records: Vec::new(),
            throttle_ms: 500,
            seen: Mutex::new(Vec::new()),
        });
        let ctx = ctx_of(broker);
        let frame = answer_of(&ctx).await;
        let mut buf = frame.slice(4..);
        let header =
            ResponseHeader::decode(&mut buf, ApiKey::Fetch.response_header_version(4)).unwrap();
        assert_eq!(header.correlation_id, 7);
        let out = FetchResponse::decode(&mut buf, 4).unwrap();
        assert_eq!(out.throttle_time_ms, 500);
        let p = &out.responses[0].partitions[0];
        assert_eq!(p.error_code, crate::errors::NONE);
        assert_eq!(p.records.as_ref().map(|r| r.len()), Some(0));
    }

    /// Multi-sub-cluster Kafka facade test:
    /// - Metadata advertises every sub-cluster's brokers and each topic's
    ///   owning sub-cluster's leader & replicas (controller = sub-cluster 0).
    /// - FindCoordinator always points to sub-cluster 0's leader.
    /// - Fetch / ListOffsets / Produce accept topics owned by the local
    ///   sub-cluster's leader and return NOT_LEADER_OR_FOLLOWER for topics
    ///   owned by another sub-cluster.
    /// - Transactional Produce on a non-coordinator sub-cluster leader stages
    ///   decoded records onto sub-cluster 0 via `Broker::stage_txn_records`.
    /// - CreateTopics supports explicit `queen.namespace` and hash buckets.
    #[tokio::test]
    async fn sub_cluster_metadata_routing_buckets_and_txn_staging() {
        use crate::core::{broker_id, Node, SubClusterView};
        use kafka_protocol::messages::create_topics_request::{
            CreatableTopic, CreatableTopicConfig,
        };
        use kafka_protocol::messages::list_offsets_request::{
            ListOffsetsPartition, ListOffsetsTopic,
        };
        use kafka_protocol::messages::metadata_request::MetadataRequestTopic;
        use kafka_protocol::messages::produce_request::{PartitionProduceData, TopicProduceData};
        use kafka_protocol::messages::{
            CreateTopicsRequest, CreateTopicsResponse, FindCoordinatorRequest,
            FindCoordinatorResponse, ListOffsetsRequest, ListOffsetsResponse, MetadataRequest,
            MetadataResponse, ProduceRequest, ProduceResponse, TransactionalId,
        };
        use kafka_protocol::records::{
            Compression, Record, RecordBatchEncoder, RecordEncodeOptions, TimestampType,
        };

        /// A staged produce: transactional id, producer id and epoch, topic,
        /// partition, number of records.
        type Staged = (String, i64, i16, String, i32, usize);

        struct SubClusterMock {
            view: ClusterView,
            calls: Mutex<Vec<(String, String, Option<String>)>>,
            staged: Mutex<Vec<Staged>>,
            placed: Mutex<Vec<(String, u32)>>,
        }

        impl Broker for SubClusterMock {
            fn call(&self, req: LocalRequest) -> BoxFuture<'static, Result<LocalResponse, String>> {
                self.calls.lock().unwrap().push((
                    req.method.to_string(),
                    req.path.clone(),
                    req.body.clone(),
                ));
                let body = if req.path.starts_with("/api/v1/resources/queues") {
                    serde_json::json!({
                        "queues": [
                            {"name": "orders", "partitions": 4, "namespace": "", "subCluster": 0, "kafkaWidth": 4},
                            {"name": "events", "partitions": 6, "namespace": "kafka-1", "subCluster": 1, "kafkaWidth": 6},
                        ]
                    })
                    .to_string()
                } else if req.path == "/api/v1/kv" {
                    r#"{"ok":true,"results":[{"index":0,"rows":[],"applied":true,"version":1}]}"#
                        .to_string()
                } else if req.path == "/api/v1/configure" {
                    r#"{"configured":true}"#.to_string()
                } else {
                    "{}".to_string()
                };
                Box::pin(async move {
                    Ok(LocalResponse {
                        status: 200,
                        retry_after: None,
                        body,
                    })
                })
            }

            fn push(
                &self,
                _: Option<String>,
                items: Vec<crate::core::RawPush>,
                _: Option<crate::core::Permit>,
            ) -> crate::core::OrderedLocal {
                let n = items.len();
                crate::core::OrderedLocal {
                    in_log: Box::pin(async { true }),
                    done: Box::pin(async move {
                        Ok(LocalAnswer::Done(
                            (0..n)
                                .map(|i| crate::core::Pushed {
                                    status: "queued".into(),
                                    offset: Some(i as i64),
                                })
                                .collect(),
                        ))
                    }),
                }
            }

            fn fetch(
                &self,
                _: Option<String>,
                entries: Vec<FetchEntry>,
                _: i64,
                _: i64,
                _: Option<i64>,
            ) -> BoxFuture<'static, Result<LocalAnswer<FetchRead>, String>> {
                let parts = entries
                    .into_iter()
                    .map(|_| RawFetched {
                        records: Vec::new(),
                        high_watermark: 10,
                        log_start_offset: 0,
                        error: None,
                    })
                    .collect();
                Box::pin(async move {
                    Ok(LocalAnswer::Done(FetchRead {
                        parts,
                        hold: Holds::default(),
                        throttle_ms: 0,
                    }))
                })
            }

            fn cluster(&self) -> ClusterView {
                self.view.clone()
            }

            fn place_topic_namespace(
                &self,
                _: Option<String>,
                topic: String,
                buckets: u32,
            ) -> BoxFuture<'static, Result<Option<(String, usize)>, String>> {
                self.placed.lock().unwrap().push((topic.clone(), buckets));
                let b = crate::topics::bucket_of(&topic, buckets);
                let sc = (b as usize) % 2;
                Box::pin(async move { Ok(Some((format!("kafka-{b}"), sc))) })
            }

            fn stage_txn_records(
                &self,
                _: Option<String>,
                tid: String,
                pid: i64,
                epoch: i16,
                topic: String,
                partition: i32,
                records: Vec<crate::core::RawPush>,
            ) -> BoxFuture<'static, Result<i16, String>> {
                self.staged.lock().unwrap().push((
                    tid,
                    pid,
                    epoch,
                    topic,
                    partition,
                    records.len(),
                ));
                Box::pin(async { Ok(crate::errors::NONE) })
            }
        }

        let sc0_l = broker_id(0, 1);
        let sc1_l = broker_id(1, 1);
        let view = ClusterView {
            node_id: sc1_l,
            leader: Some(sc0_l),
            nodes: vec![
                Node {
                    id: broker_id(0, 1),
                    host: "sc0-1".into(),
                    port: 9092,
                },
                Node {
                    id: broker_id(0, 2),
                    host: "sc0-2".into(),
                    port: 9092,
                },
                Node {
                    id: broker_id(1, 1),
                    host: "sc1-1".into(),
                    port: 9092,
                },
                Node {
                    id: broker_id(1, 2),
                    host: "sc1-2".into(),
                    port: 9092,
                },
            ],
            local_sub_cluster: 1,
            leads_local: true,
            sub_clusters: vec![
                SubClusterView {
                    id: 0,
                    leader: Some(sc0_l),
                    nodes: vec![broker_id(0, 1), broker_id(0, 2)],
                },
                SubClusterView {
                    id: 1,
                    leader: Some(sc1_l),
                    nodes: vec![broker_id(1, 1), broker_id(1, 2)],
                },
            ],
        };
        let mock = Arc::new(SubClusterMock {
            view,
            calls: Mutex::new(Vec::new()),
            staged: Mutex::new(Vec::new()),
            placed: Mutex::new(Vec::new()),
        });
        let cfg = crate::config::Config {
            listen: "127.0.0.1:0".into(),
            advertised_host: "sc1-1".into(),
            advertised_port: 9092,
            default_partitions: 4,
            join_delay: Duration::from_millis(10),
            dedup_window_seconds: 0,
            auto_create: false,
            sasl_required: false,
            max_connections: 10,
            max_request_bytes: 1 << 20,
            buckets: 32,
        };
        let broker: Arc<dyn Broker> = Arc::clone(&mock) as Arc<dyn Broker>;
        let queen = crate::core::Queen::new(Arc::clone(&broker));
        let ctx = Arc::new(Ctx {
            topics: Arc::new(crate::topics::Topics::new(queen.clone(), 4, 0)),
            groups: crate::groups::Coordinator::new(cfg.join_delay),
            txns: crate::txn::Txns::new(queen.clone()),
            producer_ids: std::sync::atomic::AtomicU64::new(0),
            indexed: crate::presence::Indexed::default(),
            frame_bytes: Semaphore::new(1 << 20),
            logins: crate::handlers::sasl::Logins::default(),
            queen,
            broker,
            cfg,
        });
        let c = conn();

        // 1. Metadata advertises each topic's owning sub-cluster leader & replicas.
        let mreq = MetadataRequest::default().with_topics(Some(vec![
            MetadataRequestTopic::default()
                .with_name(Some(TopicName(StrBytes::from_static_str("orders")))),
            MetadataRequestTopic::default()
                .with_name(Some(TopicName(StrBytes::from_static_str("events")))),
        ]));
        let mresp: MetadataResponse = crate::handlers::meta::metadata(&ctx, &c, mreq, 9)
            .await
            .expect("an answer");
        assert_eq!(mresp.brokers.len(), 4);
        assert_eq!(mresp.controller_id.0, sc0_l);
        let t_orders = mresp
            .topics
            .iter()
            .find(|t| t.name.as_ref().unwrap().0.as_str() == "orders")
            .unwrap();
        let t_events = mresp
            .topics
            .iter()
            .find(|t| t.name.as_ref().unwrap().0.as_str() == "events")
            .unwrap();
        assert_eq!(t_orders.partitions.len(), 4);
        assert_eq!(t_orders.partitions[0].leader_id.0, sc0_l);
        assert_eq!(
            t_orders.partitions[0].replica_nodes,
            vec![BrokerId(broker_id(0, 1)), BrokerId(broker_id(0, 2))]
        );
        assert_eq!(t_events.partitions.len(), 6);
        assert_eq!(t_events.partitions[0].leader_id.0, sc1_l);
        assert_eq!(
            t_events.partitions[0].replica_nodes,
            vec![BrokerId(broker_id(1, 1)), BrokerId(broker_id(1, 2))]
        );

        // 2. FindCoordinator points to sub-cluster 0's leader.
        let fc: FindCoordinatorResponse =
            crate::handlers::meta::find_coordinator(&ctx, FindCoordinatorRequest::default(), 2);
        assert_eq!(fc.error_code, crate::errors::NONE);
        assert_eq!(fc.node_id.0, sc0_l);
        assert_eq!(fc.host.as_str(), "sc0-1");

        // 3. Fetch: local sub-cluster 1 topic succeeds; sub-cluster 0 topic -> NOT_LEADER_OR_FOLLOWER.
        let freq = FetchRequest::default()
            .with_max_wait_ms(0)
            .with_min_bytes(0)
            .with_topics(vec![
                FetchTopic::default()
                    .with_topic(TopicName(StrBytes::from_static_str("events")))
                    .with_partitions(vec![FetchPartition::default()
                        .with_partition(0)
                        .with_fetch_offset(0)
                        .with_partition_max_bytes(1024)]),
                FetchTopic::default()
                    .with_topic(TopicName(StrBytes::from_static_str("orders")))
                    .with_partitions(vec![FetchPartition::default()
                        .with_partition(0)
                        .with_fetch_offset(0)
                        .with_partition_max_bytes(1024)]),
            ]);
        let (fresp, _hold) = crate::handlers::fetch::fetch(&ctx, &c, freq, 4).await;
        assert_eq!(
            fresp.responses[0].partitions[0].error_code,
            crate::errors::NONE
        );
        assert_eq!(
            fresp.responses[1].partitions[0].error_code,
            crate::errors::NOT_LEADER_OR_FOLLOWER
        );

        // 4. ListOffsets: local sub-cluster 1 succeeds; sub-cluster 0 -> NOT_LEADER_OR_FOLLOWER.
        let loreq = ListOffsetsRequest::default().with_topics(vec![
            ListOffsetsTopic::default()
                .with_name(TopicName(StrBytes::from_static_str("events")))
                .with_partitions(vec![ListOffsetsPartition::default()
                    .with_partition_index(0)
                    .with_timestamp(-1)]),
            ListOffsetsTopic::default()
                .with_name(TopicName(StrBytes::from_static_str("orders")))
                .with_partitions(vec![ListOffsetsPartition::default()
                    .with_partition_index(0)
                    .with_timestamp(-1)]),
        ]);
        let loresp: ListOffsetsResponse =
            crate::handlers::fetch::list_offsets(&ctx, &c, loreq, 1).await;
        assert_eq!(
            loresp.topics[0].partitions[0].error_code,
            crate::errors::NONE
        );
        assert_eq!(loresp.topics[0].partitions[0].offset, 10);
        assert_eq!(
            loresp.topics[1].partitions[0].error_code,
            crate::errors::NOT_LEADER_OR_FOLLOWER
        );

        // 5. Transactional Produce on sub-cluster 1 leader stages records to coordinator.
        let mut batch_bytes = BytesMut::new();
        RecordBatchEncoder::encode(
            &mut batch_bytes,
            &[Record {
                transactional: true,
                control: false,
                partition_leader_epoch: 0,
                producer_id: 99,
                producer_epoch: 1,
                timestamp_type: TimestampType::Creation,
                offset: 0,
                sequence: 0,
                timestamp: 1000,
                key: None,
                value: Some(Bytes::from_static(b"hello")),
                headers: Default::default(),
                delete_horizon: false,
            }],
            &RecordEncodeOptions {
                version: 2,
                compression: Compression::None,
            },
        )
        .unwrap();
        let raw_batch = batch_bytes.freeze();
        let preq = ProduceRequest::default()
            .with_transactional_id(Some(TransactionalId(StrBytes::from_static_str("tx-1"))))
            .with_acks(-1)
            .with_topic_data(vec![
                TopicProduceData::default()
                    .with_name(TopicName(StrBytes::from_static_str("events")))
                    .with_partition_data(vec![PartitionProduceData::default()
                        .with_index(0)
                        .with_records(Some(raw_batch.clone()))]),
                TopicProduceData::default()
                    .with_name(TopicName(StrBytes::from_static_str("orders")))
                    .with_partition_data(vec![PartitionProduceData::default()
                        .with_index(0)
                        .with_records(Some(raw_batch))]),
            ]);
        let step = crate::handlers::produce::produce(&ctx, &c, preq, 7, 42, 128).await;
        let frame = match step {
            Step::Reply(f) => f.await.unwrap(),
            _ => panic!("expected reply"),
        };
        let mut fbuf = frame.slice(4..);
        let _rh =
            ResponseHeader::decode(&mut fbuf, ApiKey::Produce.response_header_version(7)).unwrap();
        let presp = ProduceResponse::decode(&mut fbuf, 7).unwrap();
        assert_eq!(
            presp.responses[0].partition_responses[0].error_code,
            crate::errors::NONE
        );
        assert_eq!(
            presp.responses[1].partition_responses[0].error_code,
            crate::errors::NOT_LEADER_OR_FOLLOWER
        );
        let staged = mock.staged.lock().unwrap().clone();
        assert_eq!(
            staged,
            vec![("tx-1".to_string(), 99, 1, "events".to_string(), 0, 1)]
        );

        // 6. CreateTopics: explicit queen.namespace, invalid queen.namespace, and hash bucket.
        mock.calls.lock().unwrap().clear();
        let creq = CreateTopicsRequest::default().with_topics(vec![
            CreatableTopic::default()
                .with_name(TopicName(StrBytes::from_static_str("invoices")))
                .with_num_partitions(3)
                .with_configs(vec![CreatableTopicConfig::default()
                    .with_name(StrBytes::from_static_str("queen.namespace"))
                    .with_value(Some(StrBytes::from_static_str("billing")))]),
            CreatableTopic::default()
                .with_name(TopicName(StrBytes::from_static_str("badns")))
                .with_num_partitions(2)
                .with_configs(vec![CreatableTopicConfig::default()
                    .with_name(StrBytes::from_static_str("queen.namespace"))
                    .with_value(Some(StrBytes::from_static_str("queen-reserved")))]),
            CreatableTopic::default()
                .with_name(TopicName(StrBytes::from_static_str("clicks")))
                .with_num_partitions(5),
        ]);
        let cresp: CreateTopicsResponse =
            crate::handlers::admin::create_topics(&ctx, &c, creq, 5).await;
        assert_eq!(cresp.topics[0].error_code, crate::errors::NONE);
        assert_eq!(cresp.topics[1].error_code, crate::errors::INVALID_CONFIG);
        assert_eq!(cresp.topics[2].error_code, crate::errors::NONE);
        assert_eq!(
            mock.placed.lock().unwrap().as_slice(),
            &[("clicks".to_string(), 32)]
        );
        let calls = mock.calls.lock().unwrap().clone();
        assert!(
            calls.iter().any(|(_, p, b)| p == "/api/v1/kv"
                && b.as_deref().unwrap_or("").contains("queen-kafka.billing")),
            "expected topic record in queen-kafka.billing: {calls:?}"
        );
        assert!(
            calls.iter().any(|(_, p, b)| p == "/api/v1/configure"
                && b.as_deref()
                    .unwrap_or("")
                    .contains("\"namespace\":\"billing\"")),
            "expected configure with namespace billing: {calls:?}"
        );
        let clicks_bucket = format!("kafka-{}", crate::topics::bucket_of("clicks", 32));
        assert!(
            calls.iter().any(|(_, p, b)| p == "/api/v1/kv"
                && b.as_deref()
                    .unwrap_or("")
                    .contains(&format!("queen-kafka.{clicks_bucket}"))),
            "expected topic record in queen-kafka.{clicks_bucket}: {calls:?}"
        );
    }
}
