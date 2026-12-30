//! The Raft network: HTTP between the cluster's nodes.
//!
//! Each node runs a small Raft RPC server (`QUEEN_RAFT_LISTEN`) on openraft's
//! own runtime, so client load never delays a vote or an append, and reaches
//! its peers with one pooled HTTP/1.1 client (the repository's one client
//! pattern, [`crate::peerclient`]: hyper-util, `nodelay`, no reqwest).
//!
//! | route | body | answer |
//! |---|---|---|
//! | `POST /raft/v1/stream` | append frames, for the connection's life | answer frames ([`super::stream`]: pipelined replication) |
//! | `POST /raft/v1/append` | [`super::wire`] binary | `Result<AppendEntriesResponse, RaftError>` JSON |
//! | `POST /raft/v1/vote` | `VoteRequest` JSON | `Result<VoteResponse, RaftError>` JSON |
//! | `POST /raft/v1/prevote` | `VoteRequest` JSON | `Result<VoteResponse, RaftError>` JSON |
//! | `POST /raft/v1/transfer` | `TransferLeaderRequest` JSON | `Result<TransferLeaderResponse, RaftError>` JSON |
//! | `POST /raft/v1/snapshot` | [`super::snapshot`] stream | `Result<SnapshotResponse, RaftError>` JSON |
//! | `POST /raft/v1/snapshot/basis` | `{}` | where this node's log stands ([`super::snapshot::Basis`]): a delta's base |
//! | `POST /raft/v1/members` | empty | the leader's `MembersView` JSON, 503 on a non-leader ([`super::members`]) |
//! | `POST /raft/v1/membership` | `AdminCall` JSON | `AdminAnswer` JSON, always 200: a follower's forwarded membership read or change, run on the leader ([`super::admin`]) |
//! | `POST /raft/v1/state` | empty, or `{"fresh": id}` | `NodeState` JSON: whether this node holds cluster state (a fresh node asks before it initializes one; a member whose disk is empty says so, and a leader lets its log revert once) |
//!
//! Every `append` from the leader also carries its members view in the
//! `x-queen-raft-members` header ([`super::members`]), and every stream frame
//! carries it too. A follower's answers to both say which wire features it
//! reads ([`super::wire::WIRE_HEADER`]: compressed entries) and which effect
//! catalogue version ([`super::members::KINDS_HEADER`]: what the cluster
//! version may rise to, D20); the leader keeps the latest of each per member.
//!
//! A transport failure is `Unreachable` when the peer could not be connected
//! (openraft backs off) and a network error otherwise (openraft retries).
//! When `QUEEN_RAFT_TOKEN` is set every request carries it and every server
//! refuses a request without it.
//!
//! A single voter never sends an RPC (it is its own quorum): it runs
//! [`NoNetwork`].

use std::future::Future;
use std::io;
use std::sync::Arc;
use std::time::Duration;

use axum::body::{Body, Bytes};
use axum::http::{header, Method, Request, StatusCode};
use http_body_util::BodyExt;
use openraft::base::{BoxFuture, BoxStream};
use openraft::errors::{
    NetworkError, RPCError, RaftError, ReplicationClosed, StreamingError, Unreachable,
};
use openraft::network::v2::RaftNetworkV2;
use openraft::network::{stream_append_sequential, RPCOption, RaftNetworkFactory};
use openraft::raft::{
    AppendEntriesRequest, AppendResult, SnapshotResponse, TransferLeaderRequest,
    TransferLeaderResponse, VoteRequest, VoteResponse,
};
use openraft::OptionalSend;
use openraft_legacy::network_v1::AppendEntriesResponse;
use serde::de::DeserializeOwned;

use super::cluster::TOKEN_HEADER;
use super::log_store::LogStore;
use super::state_machine::{Checkpoint, Snapshot};
use super::stream::{Session, SessionCtx, StreamPeer};
use super::types::{Node, NodeId, TypeConfig, Vote};
use super::wire;

// ---------------------------------------------------------------------------
// A single voter: no network
// ---------------------------------------------------------------------------

fn no_peer() -> RPCError<TypeConfig> {
    RPCError::Unreachable(Unreachable::new(&io::Error::other(
        "no raft network: this node runs as a single voter",
    )))
}

#[derive(Clone, Default)]
pub(crate) struct NoNetwork;

impl RaftNetworkFactory<TypeConfig> for NoNetwork {
    type Network = NoPeer;

    async fn new_client(&mut self, _target: NodeId, _node: &Node) -> NoPeer {
        NoPeer
    }
}

pub(crate) struct NoPeer;

impl RaftNetworkV2<TypeConfig> for NoPeer {
    type SnapshotData = Checkpoint;

    async fn append_entries(
        &mut self,
        _rpc: AppendEntriesRequest<TypeConfig>,
        _option: RPCOption,
    ) -> Result<AppendResult<TypeConfig>, RPCError<TypeConfig>> {
        Err(no_peer())
    }

    async fn vote(
        &mut self,
        _rpc: VoteRequest<TypeConfig>,
        _option: RPCOption,
    ) -> Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>> {
        Err(no_peer())
    }

    async fn full_snapshot(
        &mut self,
        _vote: Vote,
        _snapshot: Snapshot,
        _cancel: impl Future<Output = ReplicationClosed> + OptionalSend + 'static,
        _option: RPCOption,
    ) -> Result<SnapshotResponse<TypeConfig>, StreamingError<TypeConfig>> {
        Err(StreamingError::from(no_peer()))
    }
}

// ---------------------------------------------------------------------------
// HTTP: the client side
// ---------------------------------------------------------------------------

pub(crate) type HttpClient =
    hyper_util::client::legacy::Client<hyper_util::client::legacy::connect::HttpConnector, Body>;

/// `QUEEN_RAFT_RPC_POOL`: idle connections kept per peer (default: no cap).
fn rpc_pool_from_env() -> usize {
    crate::config::env_usize("QUEEN_RAFT_RPC_POOL")
        .unwrap_or(usize::MAX)
        .max(1)
}

/// One pooled client for every peer.
pub(crate) fn http_client() -> HttpClient {
    let mut connector = hyper_util::client::legacy::connect::HttpConnector::new();
    connector.set_nodelay(true);
    connector.set_connect_timeout(Some(Duration::from_secs(2)));
    hyper_util::client::legacy::Client::builder(hyper_util::rt::TokioExecutor::new())
        // Idle connections kept per peer: `QUEEN_RAFT_RPC_POOL` (default: no cap,
        // hyper's own default). A connection the pool will not keep is closed after
        // its request, and a closed one sits in TIME_WAIT: whenever the forwards in
        // flight exceed the cap, the churn exhausts the ephemeral ports. Measured
        // twice: with a cap of 1024, ~2,500 concurrent forwards (the ordered pipeline,
        // 2,000 single-message producer shards) froze every request for ~35 s out of
        // each minute. Idle connections cost a socket each, nothing else. Earlier,
        // with 8 kept idle, every other request opened (and then
        // closed) a connection, and the TIME_WAIT sockets exhausted the ephemeral
        // ports in ~20 s at 100k msg/s — connect() then spun in the kernel on
        // every core of the follower.
        .pool_max_idle_per_host(rpc_pool_from_env())
        .pool_idle_timeout(Duration::from_secs(90))
        .build::<_, Body>(connector)
}

/// What a peer RPC can fail with, before it becomes openraft's error.
#[derive(Debug)]
pub(crate) enum Fail {
    /// The peer could not be connected (or refused this node): back off.
    Unreachable(String),
    /// Anything else in transit: retry.
    Network(String),
}

impl Fail {
    fn rpc(self) -> RPCError<TypeConfig> {
        match self {
            Fail::Unreachable(m) => RPCError::Unreachable(Unreachable::new(&io::Error::other(m))),
            Fail::Network(m) => RPCError::Network(NetworkError::new(&io::Error::other(m))),
        }
    }

    pub(crate) fn streaming(self) -> StreamingError<TypeConfig> {
        match self {
            Fail::Unreachable(m) => {
                StreamingError::Unreachable(Unreachable::new(&io::Error::other(m)))
            }
            Fail::Network(m) => StreamingError::Network(NetworkError::new(&io::Error::other(m))),
        }
    }
}

/// The network factory of a cluster node.
#[derive(Clone)]
pub(crate) struct HttpNetwork {
    client: HttpClient,
    token: Option<Arc<str>>,
    snap: Arc<super::snapshot::SendCtx>,
    /// The leader's members view, carried on every append it sends
    /// ([`super::members`]).
    members: Arc<super::members::MembersState>,
    /// This node's raft log, where a test holds its sessions
    /// (`log_store::StreamGate`, `log_store::HeartbeatGate`).
    #[cfg(test)]
    log: LogStore,
    /// Which raft group of its nodes this network carries: a peer that runs
    /// without its groups' own ports is called on its base port, under
    /// `/g/<group>` ([`super::shared_port`]).
    group: usize,
}

impl HttpNetwork {
    pub(crate) fn new(
        token: Option<String>,
        snap: Arc<super::snapshot::SendCtx>,
        members: Arc<super::members::MembersState>,
        log: &LogStore,
        group: usize,
    ) -> HttpNetwork {
        #[cfg(not(test))]
        let _ = log;
        HttpNetwork {
            client: http_client(),
            token: token.map(Arc::from),
            snap,
            members,
            #[cfg(test)]
            log: log.clone(),
            group,
        }
    }
}

impl RaftNetworkFactory<TypeConfig> for HttpNetwork {
    type Network = HttpPeer;

    async fn new_client(&mut self, target: NodeId, node: &Node) -> HttpPeer {
        HttpPeer {
            target,
            node: node.clone(),
            group: self.group,
            base0: format!("http://{}", node.raft.trim()).into(),
            base: std::sync::Mutex::new(None),
            client: self.client.clone(),
            token: self.token.clone(),
            snap: self.snap.clone(),
            members: self.members.clone(),
            reads_zstd: false,
            stream: StreamPeer::default(),
            #[cfg(test)]
            log: self.log.clone(),
            #[cfg(test)]
            heartbeat: false,
        }
    }

    /// The same peer, marked: a test holds a member's replication sessions
    /// and lets its heartbeats through (`log_store::StreamGate`), or holds its
    /// heartbeats alone (`log_store::HeartbeatGate`).
    #[cfg(test)]
    async fn new_heartbeat_client(&mut self, target: NodeId, node: &Node) -> HttpPeer {
        let mut peer = self.new_client(target, node).await;
        peer.heartbeat = true;
        peer
    }
}

/// The connection to one peer.
pub(crate) struct HttpPeer {
    target: NodeId,
    node: Node,
    /// The raft group this peer is called for.
    group: usize,
    /// The peer's address as a URL prefix: group 0's every time.
    base0: Arc<str>,
    /// The URL prefix of a group ≥ 1 on the peer, and the shared-port
    /// generation it was found at ([`HttpPeer::base`]).
    base: std::sync::Mutex<Option<(u64, Arc<str>)>>,
    client: HttpClient,
    token: Option<Arc<str>>,
    snap: Arc<super::snapshot::SendCtx>,
    members: Arc<super::members::MembersState>,
    /// The peer said it reads compressed entries ([`wire::WIRE_HEADER`]): its
    /// appends carry them from then on.
    reads_zstd: bool,
    /// The pipelined append stream to this peer ([`super::stream`]).
    stream: StreamPeer,
    /// This node's raft log ([`HttpNetwork`]).
    #[cfg(test)]
    log: LogStore,
    /// openraft's heartbeat client for this peer (tests).
    #[cfg(test)]
    heartbeat: bool,
}

/// POST `body` to `url` and return the answer's bytes; anything but a 2xx is a
/// failure.
pub(crate) async fn post(
    client: &HttpClient,
    url: &str,
    token: Option<&str>,
    content_type: &str,
    body: Body,
    ttl: Duration,
) -> Result<Bytes, Fail> {
    post_with(client, url, token, content_type, body, ttl, None).await
}

/// [`post`], with one more header: the leader's members view on an append
/// ([`super::members::MEMBERS_HEADER`]).
async fn post_with(
    client: &HttpClient,
    url: &str,
    token: Option<&str>,
    content_type: &str,
    body: Body,
    ttl: Duration,
    members: Option<axum::http::HeaderValue>,
) -> Result<Bytes, Fail> {
    post_answer(client, url, token, content_type, body, ttl, members)
        .await
        .map(|a| a.bytes)
}

/// A peer's answer and what its headers said about it.
struct Answered {
    bytes: Bytes,
    /// It reads compressed entries ([`wire::WIRE_HEADER`]).
    reads_zstd: bool,
    /// The catalogue version it reads, if it said
    /// ([`super::members::KINDS_HEADER`]).
    kinds: Option<u32>,
}

/// [`post`], with the status of a peer that answered, whatever it was: `Ok`
/// with the status and the body, `Err` only when no answer came back. For a
/// caller that tells statuses apart (a 404 from a node that lacks the route);
/// a failure's text names the URL, whose port may contain any digits.
pub(crate) async fn post_status(
    client: &HttpClient,
    url: &str,
    token: Option<&str>,
    content_type: &str,
    body: Body,
    ttl: Duration,
) -> Result<(StatusCode, Bytes), Fail> {
    post_raw(client, url, token, content_type, body, ttl, None)
        .await
        .map(|r| (r.status, r.bytes))
}

/// A peer's answer before its status is judged.
struct Raw {
    status: StatusCode,
    bytes: Bytes,
    reads_zstd: bool,
    kinds: Option<u32>,
}

/// [`post_with`], also answering what the peer's answer headers said: whether
/// it reads compressed entries ([`wire::WIRE_HEADER`]) and which catalogue
/// version it reads ([`super::members::KINDS_HEADER`]).
async fn post_answer(
    client: &HttpClient,
    url: &str,
    token: Option<&str>,
    content_type: &str,
    body: Body,
    ttl: Duration,
    members: Option<axum::http::HeaderValue>,
) -> Result<Answered, Fail> {
    let raw = post_raw(client, url, token, content_type, body, ttl, members).await?;
    if !raw.status.is_success() {
        return Err(refused(url, raw.status, &raw.bytes));
    }
    Ok(Answered {
        bytes: raw.bytes,
        reads_zstd: raw.reads_zstd,
        kinds: raw.kinds,
    })
}

/// A peer answered `status`, which is no success, and `text`.
fn refused(url: &str, status: StatusCode, text: &[u8]) -> Fail {
    if status == StatusCode::UNAUTHORIZED {
        return Fail::Unreachable(format!("{url}: refused this node's QUEEN_RAFT_TOKEN"));
    }
    let text = String::from_utf8_lossy(&text[..text.len().min(512)]);
    Fail::Network(format!("{url}: {status}: {text}"))
}

/// What came of a [`post_with_room`] that a peer answered.
pub(crate) enum Read<T, E> {
    /// The whole answer, and what the caller gave for it.
    Whole(Bytes, T),
    /// The caller has no room for it: nothing was read.
    NoRoom(E),
    /// It is longer than the caller allows, and did not say so before. What
    /// was read of it is gone.
    Longer,
}

/// [`post`] for an answer that may be long: `room` hears how long it says it
/// is before any of it is read, and gives what holds the room for it and the
/// most bytes to read.
pub(crate) async fn post_with_room<T, E>(
    client: &HttpClient,
    url: &str,
    token: Option<&str>,
    content_type: &str,
    body: Body,
    ttl: Duration,
    room: impl FnOnce(Option<u64>) -> Result<(T, usize), E>,
) -> Result<Read<T, E>, Fail> {
    use http_body_util::{LengthLimitError, Limited};
    let resp = post_head(client, url, token, content_type, body, ttl, None).await?;
    let status = resp.status();
    if !status.is_success() {
        let text = Limited::new(resp.into_body(), 64 << 10).collect();
        let text = in_time(url, ttl, text).await?;
        let text = text.map(|t| t.to_bytes()).unwrap_or_default();
        return Err(refused(url, status, &text));
    }
    let declared = resp
        .headers()
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u64>().ok());
    let (paid, most) = match room(declared) {
        Ok(r) => r,
        Err(e) => return Ok(Read::NoRoom(e)),
    };
    let bytes = match in_time(url, ttl, Limited::new(resp.into_body(), most).collect()).await? {
        Ok(b) => b.to_bytes(),
        Err(e) if e.is::<LengthLimitError>() => return Ok(Read::Longer),
        Err(e) => return Err(Fail::Network(format!("{url}: {e}"))),
    };
    let channel = super::traffic::channel_of(url);
    super::traffic::add(channel, super::traffic::Dir::Received, bytes.len());
    Ok(Read::Whole(bytes, paid))
}

/// One POST and its whole answer, whatever its status.
async fn post_raw(
    client: &HttpClient,
    url: &str,
    token: Option<&str>,
    content_type: &str,
    body: Body,
    ttl: Duration,
    members: Option<axum::http::HeaderValue>,
) -> Result<Raw, Fail> {
    let resp = post_head(client, url, token, content_type, body, ttl, members).await?;
    let status = resp.status();
    let reads_zstd = wire::reads_zstd(resp.headers().get(wire::WIRE_HEADER).map(|v| v.as_bytes()));
    let kinds = super::members::kinds_of_header(
        resp.headers()
            .get(super::members::KINDS_HEADER)
            .map(|v| v.as_bytes()),
    );
    let bytes = in_time(url, ttl, resp.into_body().collect())
        .await?
        .map_err(|e| Fail::Network(format!("{url}: {e}")))?
        .to_bytes();
    let channel = super::traffic::channel_of(url);
    super::traffic::add(channel, super::traffic::Dir::Received, bytes.len());
    Ok(Raw {
        status,
        bytes,
        reads_zstd,
        kinds,
    })
}

/// An answer's body as `read` gives it, within `ttl`.
async fn in_time<T>(url: &str, ttl: Duration, read: impl Future<Output = T>) -> Result<T, Fail> {
    tokio::time::timeout(ttl, read)
        .await
        .map_err(|_| Fail::Network(format!("{url}: the answer stalled")))
}

/// One POST, up to the head of its answer: nothing of its body is read yet.
async fn post_head(
    client: &HttpClient,
    url: &str,
    token: Option<&str>,
    content_type: &str,
    body: Body,
    ttl: Duration,
    members: Option<axum::http::HeaderValue>,
) -> Result<
    axum::http::Response<
        impl axum::body::HttpBody<Data = Bytes, Error = impl std::error::Error + Send + Sync + 'static>,
    >,
    Fail,
> {
    let mut req = Request::builder()
        .method(Method::POST)
        .uri(url)
        .header(header::CONTENT_TYPE, content_type);
    if let Some(t) = token {
        req = req.header(TOKEN_HEADER, t);
    }
    if let Some(v) = members {
        req = req.header(super::members::MEMBERS_HEADER, v);
    }
    // A body of known length counts once an answer shows it went out (a peer
    // that is down took none of it); a stream (a snapshot) as it is sent.
    let channel = super::traffic::channel_of(url);
    let known = axum::body::HttpBody::size_hint(&body).exact();
    let body = match known {
        Some(_) => body,
        None => super::traffic::counted(body, channel, super::traffic::Dir::Sent),
    };
    let req = req.body(body).map_err(|e| Fail::Network(e.to_string()))?;
    let resp = match tokio::time::timeout(ttl, client.request(req)).await {
        Err(_) => return Err(Fail::Network(format!("{url}: no answer within {ttl:?}"))),
        Ok(Err(e)) if e.is_connect() => return Err(Fail::Unreachable(format!("{url}: {e}"))),
        Ok(Err(e)) => return Err(Fail::Network(format!("{url}: {e}"))),
        Ok(Ok(r)) => r,
    };
    if let Some(n) = known {
        super::traffic::add(channel, super::traffic::Dir::Sent, n as usize);
    }
    Ok(resp)
}

fn decode<T: DeserializeOwned>(bytes: &[u8], what: &str) -> Result<T, Fail> {
    serde_json::from_slice(bytes).map_err(|e| Fail::Network(format!("{what} answer: {e}")))
}

impl HttpPeer {
    /// The peer's URL prefix for its group: for a group ≥ 1, its base port
    /// under `/g/<g>` when the peer runs without its groups' own ports, else
    /// the group's own port ([`super::shared_port`]). Found again only when
    /// what a base port said changed.
    async fn base(&self) -> Arc<str> {
        if self.group == 0 {
            return self.base0.clone();
        }
        let now = super::shared_port::generation();
        if let Some((at, b)) = &*self.base.lock().unwrap_or_else(|p| p.into_inner()) {
            if *at == now {
                return b.clone();
            }
        }
        let b: Arc<str> =
            super::shared_port::prefix(&self.node.raft, self.group, self.token.as_deref())
                .await
                .into();
        *self.base.lock().unwrap_or_else(|p| p.into_inner()) = Some((now, b.clone()));
        b
    }

    /// A call to the peer failed: its base port is asked again what it
    /// serves (a node restarted with its own ports turned off, or with an
    /// older release, is called where it listens now).
    fn failed(&self) {
        super::shared_port::refresh(&self.node.raft, self.group, self.token.as_deref());
    }

    async fn call<T: DeserializeOwned>(
        &self,
        path: &str,
        content_type: &str,
        body: Vec<u8>,
        ttl: Duration,
        members: Option<axum::http::HeaderValue>,
    ) -> Result<Result<T, RaftError<TypeConfig>>, RPCError<TypeConfig>> {
        let url = format!("{}{}", self.base().await, path);
        let bytes = post_with(
            &self.client,
            &url,
            self.token.as_deref(),
            content_type,
            Body::from(body),
            ttl,
            members,
        )
        .await
        .map_err(|f| {
            self.failed();
            f.rpc()
        })?;
        decode(&bytes, path).map_err(Fail::rpc)
    }

    /// The peer answered with its own error: for these RPCs only `Fatal` (the
    /// peer's Raft stopped), so to this node the peer is unreachable.
    fn remote(&self, e: RaftError<TypeConfig>) -> RPCError<TypeConfig> {
        RPCError::Unreachable(Unreachable::new(&io::Error::other(format!(
            "node {} ({}) failed: {e}",
            self.target, self.node
        ))))
    }

    async fn json_rpc<Q: serde::Serialize, T: DeserializeOwned>(
        &self,
        path: &str,
        req: &Q,
        ttl: Duration,
    ) -> Result<T, RPCError<TypeConfig>> {
        let body = serde_json::to_vec(req)
            .map_err(|e| RPCError::Network(NetworkError::new(&io::Error::other(e))))?;
        self.call::<T>(path, "application/json", body, ttl, None)
            .await?
            .map_err(|e| self.remote(e))
    }
}

/// The deadline of an append. openraft's soft TTL (three quarters of a
/// heartbeat: 75 ms by default) fits one without entries. One with entries has
/// its bytes to cross the wire and to be written and fsynced before the answer,
/// so it gets [`APPEND_SLACK`] more and a microsecond for every
/// [`APPEND_MIN_BYTES_PER_US`] bytes. At a flat 75 ms, once a follower fell a
/// moment behind, each catch-up append (up to [`wire::MAX_APPEND_BYTES`])
/// missed its deadline and was resent bigger: at 1M msg/s over three nodes
/// both followers stopped catching up ~500 s in and commits went from ~30 ms
/// to ~1.5 s (2026-09-29).
pub(crate) fn append_ttl(soft: Duration, entries: usize, body_len: usize) -> Duration {
    if entries == 0 {
        return soft;
    }
    soft + APPEND_SLACK + Duration::from_micros((body_len / APPEND_MIN_BYTES_PER_US) as u64)
}

/// What an append with entries may take on top of the soft TTL whatever its
/// size: a follower's write and fsync under memory pressure.
const APPEND_SLACK: Duration = Duration::from_secs(1);

/// 50 MB/s: the transfer rate an append's deadline assumes, far under what a
/// cluster's private network carries (~350 MB/s to each follower measured).
const APPEND_MIN_BYTES_PER_US: usize = 50;

impl RaftNetworkV2<TypeConfig> for HttpPeer {
    type SnapshotData = Checkpoint;

    /// Pipelined: every request of openraft's stream goes out on this peer's
    /// one append stream as soon as it is read, up to the in-flight budget,
    /// and the answers come back in order ([`super::stream`]). The unary route
    /// (one append in flight) for a follower that does not serve the stream.
    fn stream_append<'s, S>(
        &'s mut self,
        input: S,
        option: RPCOption,
    ) -> BoxFuture<
        's,
        Result<
            BoxStream<'s, Result<AppendResult<TypeConfig>, RPCError<TypeConfig>>>,
            RPCError<TypeConfig>,
        >,
    >
    where
        S: futures_util::Stream<Item = AppendEntriesRequest<TypeConfig>>
            + OptionalSend
            + Unpin
            + 'static,
    {
        if self.stream.unary() {
            return stream_append_sequential(self, input, option);
        }
        Box::pin(async move {
            #[cfg(test)]
            if self.heartbeat {
                self.log.heartbeat_gate().pass(self.target).await;
            } else {
                self.log.stream_gate().pass(self.target).await;
            }
            let base = self.base().await;
            let open = match self.stream.conn(&self.client, &base, &self.token).await {
                Ok(c) => c.map(|c| c.kinds),
                Err(e) => {
                    self.failed();
                    return Err(e);
                }
            };
            let Some(kinds) = open else {
                return stream_append_sequential(self, input, option).await;
            };
            // What the follower said it reads, on the stream's handshake
            // (D20): the process at the other end of this connection.
            self.members.note_kinds(self.target, kinds);
            let ctx = SessionCtx {
                id: self.stream.session(),
                target: self.target,
                soft: option.soft_ttl(),
                members: self.members.clone(),
            };
            let conn = self.stream.open_conn().expect("the stream is open");
            let s: BoxStream<'s, _> = Box::pin(Session::new(conn, ctx, input).into_stream());
            Ok(s)
        })
    }

    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<AppendResult<TypeConfig>, RPCError<TypeConfig>> {
        // The unary route's heartbeats wait at the same test gate.
        #[cfg(test)]
        if self.heartbeat {
            self.log.heartbeat_gate().pass(self.target).await;
        }
        let zstd = self.reads_zstd && !rpc.entries.is_empty();
        if zstd {
            wire::prepare_zstd(&rpc).await.map_err(|e| {
                tracing::error!(target: "rsm", target_node = self.target, error = %e, "raft append does not compress");
                RPCError::Network(NetworkError::new(&e))
            })?;
        }
        let (body, n) = wire::encode_append(&rpc, zstd).map_err(|e| {
            tracing::error!(target: "rsm", target_node = self.target, error = %e, "raft append does not encode");
            RPCError::Network(NetworkError::new(&e))
        })?;
        // The last entry this request carries (a heartbeat: its prev_log_id);
        // under MAX_APPEND_BYTES only a prefix goes, and openraft sends the
        // rest next.
        let last_sent = n
            .checked_sub(1)
            .map(|i| rpc.entries[i].log_id)
            .or(rpc.prev_log_id);
        let ttl = append_ttl(option.soft_ttl(), n, body.len());
        // Every append — heartbeats included — carries the leader's members
        // view: the liveness evidence and the view of it travel together
        // (super::members).
        let t_rpc = std::time::Instant::now();
        let url = format!("{}/raft/v1/append", self.base().await);
        let answered = post_answer(
            &self.client,
            &url,
            self.token.as_deref(),
            "application/octet-stream",
            Body::from(body),
            ttl,
            self.members.header(),
        )
        .await
        .map_err(|f| {
            self.failed();
            f.rpc()
        })?;
        self.reads_zstd = answered.reads_zstd;
        // What the follower says it reads, on every answer (D20).
        self.members.note_kinds(self.target, answered.kinds);
        let bytes = answered.bytes;
        let res: Result<AppendEntriesResponse<TypeConfig>, RaftError<TypeConfig>> =
            decode(&bytes, "/raft/v1/append").map_err(Fail::rpc)?;
        if n > 0 {
            super::state_machine::stage_add(6, t_rpc.elapsed());
        }
        // The wire keeps the answer 2.9.0 sends (no conflict hint): a success
        // acknowledges what this request carried.
        match res {
            Ok(r) => Ok(r.into_append_result(rpc.prev_log_id, last_sent)),
            Err(e) => Err(self.remote(e)),
        }
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>> {
        self.json_rpc("/raft/v1/vote", &rpc, option.soft_ttl())
            .await
    }

    async fn pre_vote(
        &mut self,
        rpc: VoteRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>> {
        self.json_rpc("/raft/v1/prevote", &rpc, option.soft_ttl())
            .await
    }

    async fn transfer_leader(
        &mut self,
        req: TransferLeaderRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<TransferLeaderResponse<TypeConfig>, RPCError<TypeConfig>> {
        self.json_rpc("/raft/v1/transfer", &req, option.soft_ttl())
            .await
    }

    async fn full_snapshot(
        &mut self,
        vote: Vote,
        snapshot: Snapshot,
        cancel: impl Future<Output = ReplicationClosed> + OptionalSend + 'static,
        _option: RPCOption,
    ) -> Result<SnapshotResponse<TypeConfig>, StreamingError<TypeConfig>> {
        let url = format!("{}/raft/v1/snapshot", self.base().await);
        let target = self.target;
        let node = self.node.clone();
        tokio::select! {
            closed = cancel => Err(StreamingError::Closed(closed)),
            res = super::snapshot::send(
                &self.snap,
                &self.client,
                &url,
                self.token.as_deref(),
                target,
                vote,
                snapshot,
            ) => match res {
                Ok(Ok(resp)) => Ok(resp),
                Ok(Err(remote)) => Err(StreamingError::Network(NetworkError::new(&io::Error::other(
                    format!("node {target} ({node}) refused the snapshot: {remote}"),
                )))),
                Err(fail) => {
                    self.failed();
                    Err(fail.streaming())
                }
            },
        }
    }
}

// ---------------------------------------------------------------------------
// HTTP: the server side
// ---------------------------------------------------------------------------

#[cfg(feature = "server")]
pub(crate) use server::{bind, listen, raft_port, router, serve_router, LinkRpc, RpcState};

#[cfg(feature = "server")]
mod server {
    use std::sync::Arc;

    use axum::body::{Body, Bytes};
    use axum::extract::State;
    use axum::http::{header, HeaderMap, StatusCode};
    use axum::response::{IntoResponse, Response};
    use axum::routing::post;
    use openraft::errors::RaftError;
    use openraft::raft::{TransferLeaderRequest, VoteRequest};
    use openraft_legacy::network_v1::AppendEntriesResponse;

    use super::super::cluster::TOKEN_HEADER;
    use super::super::snapshot::RecvCtx;
    use super::super::types::TypeConfig;
    use super::super::{wire, RaftHandle};
    use crate::rsm::boot_wait::{port_remedy, Needed};
    use crate::rsm::store::Store;

    pub(crate) struct RpcState<S: Store + 'static> {
        pub(crate) raft: RaftHandle<S>,
        pub(crate) store: Arc<S>,
        pub(crate) token: Option<Arc<str>>,
        pub(crate) snap: Arc<RecvCtx>,
        /// Plans a follower's prepared command here, on the leader: set by the
        /// facade once it exists ([`super::super::RaftReplicator::set_remote_handler`]).
        pub(crate) remote: Arc<std::sync::OnceLock<super::super::RemoteHandler>>,
        /// Answers a peer's gather of this node's dashboard data: set by the
        /// facade ([`super::super::RaftReplicator::set_local_handler`]).
        pub(crate) local: Arc<std::sync::OnceLock<super::super::RemoteHandler>>,
        /// Answers a call of this group from a node that does not run it
        /// (`facade/groups/remote.rs`).
        pub(crate) call: Arc<std::sync::OnceLock<super::super::RemoteHandler>>,
        /// This node's members view, answered to a follower's relay.
        pub(crate) members: Arc<super::super::members::MembersState>,
        /// The membership changes a follower forwards here, on the leader
        /// ([`super::super::admin`]).
        pub(crate) admin: Arc<super::super::admin::AdminCtx>,
        /// This node's log for a standby cluster's reads, when the node
        /// serves a link ([`super::super::link`]).
        pub(crate) link: Option<LinkRpc>,
    }

    /// What a standby's calls need: this node's log for its reads, this
    /// node's snapshot for its seed, the token the standby presents
    /// (`QUEEN_LINK_TOKEN`), and which raft group of the cluster this log is
    /// ([`crate::rsm::link::wire::Placement`]).
    pub(crate) struct LinkRpc {
        pub(crate) source: super::super::link::LinkSource,
        pub(crate) snap: Arc<super::super::snapshot::SendCtx>,
        pub(crate) token: Arc<str>,
        pub(crate) placement: crate::rsm::link::wire::Placement,
    }

    impl LinkRpc {
        /// Check the link token only (404 when no link is served, 401 for a
        /// bad token): used by `link_catalog` and as the first step of `admit`.
        #[allow(clippy::result_large_err)]
        fn admit_token<'a>(
            link: &'a Option<LinkRpc>,
            headers: &HeaderMap,
        ) -> Result<&'a LinkRpc, Response> {
            use crate::rsm::link::wire::TOKEN_HEADER;
            let Some(link) = link else {
                return Err((
                    StatusCode::NOT_FOUND,
                    "this node serves no cluster link: QUEEN_LINK_TOKEN is not set",
                )
                    .into_response());
            };
            let presented = headers.get(TOKEN_HEADER).map(|v| v.as_bytes());
            if !presented.is_some_and(|g| token_eq(g, link.token.as_bytes())) {
                return Err((StatusCode::UNAUTHORIZED, "bad link token").into_response());
            }
            Ok(link)
        }

        /// The link's own checks: 404 on a node that serves no link, 401 for
        /// any other token than the link's, and 409 for a standby that is
        /// not this group's counterpart — another group, or a cluster that
        /// places its tenants another way.
        #[allow(clippy::result_large_err)]
        fn admit<'a>(
            link: &'a Option<LinkRpc>,
            headers: &HeaderMap,
        ) -> Result<&'a LinkRpc, Response> {
            use crate::rsm::link::wire::{Placement, PLACEMENT_HEADER};
            let link = Self::admit_token(link, headers)?;
            let stated = match headers.get(PLACEMENT_HEADER) {
                None => None,
                Some(v) => match v.to_str() {
                    Ok(v) => Some(v),
                    Err(_) => return Err(bad_request(format!("{PLACEMENT_HEADER} is not text"))),
                },
            };
            let asked = Placement::parse(stated).map_err(bad_request)?;
            if let Err(why) = link.placement.admits(&asked) {
                return Err(link.placed((StatusCode::CONFLICT, why).into_response()));
            }
            Ok(link)
        }

        /// `resp` with this group's placement stated: a standby of several
        /// groups checks every answer against its own
        /// ([`crate::rsm::link::wire::Placement::check_answer`]).
        fn placed(&self, mut resp: Response) -> Response {
            if let Ok(v) = axum::http::HeaderValue::from_str(&self.placement.header()) {
                resp.headers_mut()
                    .insert(crate::rsm::link::wire::PLACEMENT_HEADER, v);
            }
            resp
        }
    }

    impl<S: Store + 'static> RpcState<S> {
        #[allow(clippy::result_large_err)]
        fn check(&self, headers: &HeaderMap) -> Result<(), Response> {
            match &self.token {
                None => Ok(()),
                Some(want) => {
                    let got = headers.get(TOKEN_HEADER).map(|v| v.as_bytes());
                    if got.is_some_and(|g| token_eq(g, want.as_bytes())) {
                        Ok(())
                    } else {
                        Err((StatusCode::UNAUTHORIZED, "bad raft token").into_response())
                    }
                }
            }
        }
    }

    /// Compare a presented token with the cluster's without an early exit on
    /// the first differing byte (the length is not secret).
    fn token_eq(got: &[u8], want: &[u8]) -> bool {
        if got.len() != want.len() {
            return false;
        }
        let diff = got.iter().zip(want).fold(0u8, |d, (a, b)| d | (a ^ b));
        std::hint::black_box(diff) == 0
    }

    /// Every RPC: the token is checked from the headers before the body is
    /// read, and the handler runs as non-core work — the listener shares the
    /// `queen-raft` runtime, whose threads are core, and a panic in one RPC
    /// (a decode, a dashboard gather) must kill that request, not the node.
    async fn guard<S: Store + 'static>(
        State(st): State<Arc<RpcState<S>>>,
        req: axum::extract::Request,
        next: axum::middleware::Next,
    ) -> Response {
        if let Err(r) = st.check(req.headers()) {
            return r;
        }
        crate::obs::panic_policy::non_core(next.run(req)).await
    }

    /// Every route, refused ones and the standby link's included: the bytes
    /// it reads and writes, on its channel ([`super::super::traffic`]).
    async fn count_traffic(req: axum::extract::Request, next: axum::middleware::Next) -> Response {
        use super::super::traffic::{channel_of, counted, Dir};
        let ch = channel_of(req.uri().path());
        let req = req.map(|b| counted(b, ch, Dir::Received));
        next.run(req).await.map(|b| counted(b, ch, Dir::Sent))
    }

    /// Body cap of the RPCs that carry log entries or a client command (an
    /// append, a follower's prepared command): one entry can be as large as a
    /// client request (`QUEEN_MAX_BODY_BYTES`) and an append carries up to
    /// [`wire::MAX_APPEND_BYTES`], never fewer than one entry.
    fn entry_body_cap() -> usize {
        let client = crate::config::max_body_bytes();
        2 * client.max(wire::MAX_APPEND_BYTES) + (1 << 20)
    }

    /// Body cap of the control RPCs (vote, pre-vote, transfer, read index,
    /// dashboard gather).
    const CONTROL_BODY_CAP: usize = 1 << 20;

    fn json_answer<T: serde::Serialize>(v: &T) -> Response {
        match serde_json::to_vec(v) {
            Ok(b) => (
                StatusCode::OK,
                [(header::CONTENT_TYPE, "application/json")],
                b,
            )
                .into_response(),
            Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
        }
    }

    fn bad_request(e: impl std::fmt::Display) -> Response {
        (StatusCode::BAD_REQUEST, e.to_string()).into_response()
    }

    async fn append<S: Store + 'static>(
        State(st): State<Arc<RpcState<S>>>,
        headers: HeaderMap,
        body: Bytes,
    ) -> Response {
        // The leader's members view rides every append (super::members); the
        // token was already checked by `guard`, before the body was read.
        if let Some(v) = headers.get(super::super::members::MEMBERS_HEADER) {
            st.members.receive(v.as_bytes());
        }
        let t0 = std::time::Instant::now();
        let req = match wire::decode_append(&body) {
            Ok(r) => r,
            Err(e) => return bad_request(e),
        };
        let has_entries = !req.entries.is_empty();
        let t1 = std::time::Instant::now();
        // Answered in the format 2.9.0 reads: the acknowledged log id is the
        // request's own last one, and the conflict hint is dropped.
        let res = st
            .raft
            .append_entries(req)
            .await
            .map(AppendEntriesResponse::<TypeConfig>::from);
        if has_entries {
            crate::rsm::replicator::raft::state_machine::stage_add(4, t1.duration_since(t0));
            crate::rsm::replicator::raft::state_machine::stage_add(5, t1.elapsed());
        }
        let mut answer = json_answer(&res);
        // What this node reads: the leader may send it compressed entries,
        // and the effect catalogue up to this version (D20).
        answer.headers_mut().insert(
            wire::WIRE_HEADER,
            axum::http::HeaderValue::from_static(wire::WIRE_FEATURES),
        );
        if let Some(v) = st.members.kinds_header() {
            answer
                .headers_mut()
                .insert(super::super::members::KINDS_HEADER, v);
        }
        answer
    }

    async fn vote<S: Store + 'static>(State(st): State<Arc<RpcState<S>>>, body: Bytes) -> Response {
        match serde_json::from_slice::<VoteRequest<TypeConfig>>(&body) {
            Ok(req) => json_answer(&st.raft.vote(req).await),
            Err(e) => bad_request(e),
        }
    }

    async fn prevote<S: Store + 'static>(
        State(st): State<Arc<RpcState<S>>>,
        body: Bytes,
    ) -> Response {
        match serde_json::from_slice::<VoteRequest<TypeConfig>>(&body) {
            Ok(req) => json_answer(&st.raft.pre_vote(req).await),
            Err(e) => bad_request(e),
        }
    }

    async fn transfer<S: Store + 'static>(
        State(st): State<Arc<RpcState<S>>>,
        body: Bytes,
    ) -> Response {
        match serde_json::from_slice::<TransferLeaderRequest<TypeConfig>>(&body) {
            Ok(req) => {
                // Whoever leads next must not hand it straight back
                // (super::super::prefer_step).
                st.members
                    .note_hand_off(req.from_leader().leader_id().voted_for);
                let res: Result<_, RaftError<TypeConfig>> = st
                    .raft
                    .handle_transfer_leader(req)
                    .await
                    .map_err(RaftError::Fatal);
                json_answer(&res)
            }
            Err(e) => bad_request(e),
        }
    }

    /// A follower's prepared command (`QUEEN_RAFT_CLIENT_OFFLOAD`): planned by
    /// this node's batcher exactly as a local one, answered with the encoded
    /// reply. 503 when this node cannot plan (no facade yet, or not leader —
    /// the reply then says so and the follower retries elsewhere).
    async fn submit<S: Store + 'static>(
        State(st): State<Arc<RpcState<S>>>,
        body: Bytes,
    ) -> Response {
        let Some(h) = st.remote.get().cloned() else {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                "no facade on this node yet",
            )
                .into_response();
        };
        match h(body).await {
            Ok(b) => (
                StatusCode::OK,
                [(header::CONTENT_TYPE, "application/octet-stream")],
                b,
            )
                .into_response(),
            Err(e) => (StatusCode::SERVICE_UNAVAILABLE, e).into_response(),
        }
    }

    /// A peer's gather of this node's own dashboard data (PLAN_RAFT.md D17:
    /// node-local metrics, cluster views gather from every node). JSON in and
    /// out; never on the message path.
    async fn local<S: Store + 'static>(
        State(st): State<Arc<RpcState<S>>>,
        body: Bytes,
    ) -> Response {
        let Some(h) = st.local.get().cloned() else {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                "no facade on this node yet",
            )
                .into_response();
        };
        match h(body).await {
            Ok(b) => (
                StatusCode::OK,
                [(header::CONTENT_TYPE, "application/json")],
                b,
            )
                .into_response(),
            Err(e) => (StatusCode::SERVICE_UNAVAILABLE, e).into_response(),
        }
    }

    /// A call of this group from a node that does not run it: its facade
    /// answers it (`facade/groups/remote.rs`).
    async fn call<S: Store + 'static>(State(st): State<Arc<RpcState<S>>>, body: Bytes) -> Response {
        let Some(h) = st.call.get().cloned() else {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                "this group serves no calls on this node yet",
            )
                .into_response();
        };
        match h(body).await {
            Ok(b) => (
                StatusCode::OK,
                [(header::CONTENT_TYPE, "application/octet-stream")],
                b,
            )
                .into_response(),
            Err(e) => (StatusCode::BAD_REQUEST, e).into_response(),
        }
    }

    /// A follower's linearizable read point: this node confirms it still leads
    /// (a heartbeat round) and answers what the follower must have applied
    /// before it reads ([`super::super::ReadIndexAnswer`]). It does not wait to
    /// apply that itself: the follower's reads would wait for this node's apply
    /// and then for their own.
    async fn read_index<S: Store + 'static>(State(st): State<Arc<RpcState<S>>>) -> Response {
        match st
            .raft
            .get_read_linearizer(openraft::raft::ReadPolicy::ReadIndex)
            .await
        {
            Ok(read) => json_answer(&super::super::ReadIndexAnswer::of(&read)),
            Err(e) => (StatusCode::SERVICE_UNAVAILABLE, e.to_string()).into_response(),
        }
    }

    /// The leader's members view as it stands now, for an operator (a
    /// follower gets it on every append instead: [`super::super::members`]).
    /// 503 on a node that does not lead.
    async fn members<S: Store + 'static>(State(st): State<Arc<RpcState<S>>>) -> Response {
        let m = {
            use openraft::async_runtime::WatchReceiver;
            st.raft.metrics().borrow_watched().clone()
        };
        match st.members.leader_view(&m) {
            Some(view) => json_answer(&view),
            None => (StatusCode::SERVICE_UNAVAILABLE, "not the leader").into_response(),
        }
    }

    /// A membership call a follower forwards ([`super::super::admin`]): the
    /// status when the body names no change, else the change, checked and made
    /// here if this node leads. Always a 200 with an `AdminAnswer`: a refusal
    /// is the caller's to relay, not a transport failure.
    async fn membership<S: Store + 'static>(
        State(st): State<Arc<RpcState<S>>>,
        body: Bytes,
    ) -> Response {
        use super::super::admin::{self, AdminAnswer, AdminCall};
        use openraft::async_runtime::WatchReceiver;
        let call: AdminCall = match serde_json::from_slice(&body) {
            Ok(c) => c,
            Err(e) => return bad_request(e),
        };
        let answer = match call.change {
            None => {
                let m = st.raft.metrics().borrow_watched().clone();
                if m.state != openraft::ServerState::Leader {
                    AdminAnswer::of(Err(crate::rsm::replicator::ReplError::NotLeader {
                        hint: m.current_leader.filter(|l| *l != m.id),
                    }))
                } else {
                    AdminAnswer::of(Ok(admin::status(&m, &st.members, &st.admin)))
                }
            }
            Some(change) => {
                let wait = std::time::Duration::from_millis(call.timeout_ms.clamp(1, 120_000));
                AdminAnswer::of(
                    admin::change_on_leader(
                        &st.raft,
                        &st.members,
                        &st.admin,
                        change,
                        std::time::Instant::now() + wait,
                    )
                    .await,
                )
            }
        };
        json_answer(&answer)
    }

    /// Whether this node holds cluster state: what a fresh node asks before
    /// it initializes a cluster (`QUEEN_RAFT_JOIN`).
    async fn node_state<S: Store + 'static>(
        State(st): State<Arc<RpcState<S>>>,
        body: Bytes,
    ) -> Response {
        use openraft::async_runtime::WatchReceiver;
        let m = st.raft.metrics().borrow_watched().clone();
        // A member that restarted on an EMPTY data directory (a disk replaced
        // or wiped) says so: its log goes back to nothing, which openraft
        // refuses to see (it stops the leader) unless told, once, for that
        // member. The leader is told; it then sends the member a snapshot.
        #[derive(serde::Deserialize, Default)]
        struct Ask {
            #[serde(default)]
            fresh: Option<super::super::NodeId>,
        }
        let ask: Ask = serde_json::from_slice(&body).unwrap_or_default();
        if let Some(id) = ask.fresh {
            let member = m.membership_config.membership().get_node(&id).is_some();
            if m.state == openraft::ServerState::Leader && member && id != m.id {
                match st.raft.trigger().allow_next_revert(&id, true).await {
                    Ok(Ok(())) => tracing::warn!(
                        target: "rsm",
                        member = id,
                        "raft: a member restarted with an empty data directory: its log may go \
                         back to nothing once, and it is sent a snapshot",
                    ),
                    Ok(Err(e)) => {
                        tracing::debug!(target: "rsm", member = id, error = %e, "raft: no revert allowed")
                    }
                    Err(e) => {
                        tracing::warn!(target: "rsm", member = id, error = %e, "raft: no revert allowed")
                    }
                }
            }
        }
        json_answer(&super::super::NodeState::of(&m, st.members.own_kinds()))
    }

    /// The leader's append stream ([`super::super::stream`]): the body is
    /// read as it arrives and the answers are written back into the
    /// response's, for as long as the connection lives.
    async fn stream<S: Store + 'static>(
        State(st): State<Arc<RpcState<S>>>,
        body: Body,
    ) -> Response {
        let (tx, rx) = tokio::sync::mpsc::channel::<Bytes>(1024);
        tokio::spawn(crate::obs::panic_policy::non_core(
            super::super::stream::serve(st.raft.clone(), st.members.clone(), body, tx),
        ));
        let out = futures_util::stream::unfold(rx, |mut rx| async move {
            rx.recv()
                .await
                .map(|b| (Ok::<Bytes, std::convert::Infallible>(b), rx))
        });
        let mut resp = Response::new(Body::from_stream(out));
        let h = resp.headers_mut();
        h.insert(
            header::CONTENT_TYPE,
            axum::http::HeaderValue::from_static("application/octet-stream"),
        );
        // What this node reads: the leader may send it compressed entries,
        // and the effect catalogue up to this version (D20).
        h.insert(
            wire::WIRE_HEADER,
            axum::http::HeaderValue::from_static(wire::WIRE_FEATURES),
        );
        if let Some(v) = st.members.kinds_header() {
            h.insert(super::super::members::KINDS_HEADER, v);
        }
        resp
    }

    async fn snapshot<S: Store + 'static>(
        State(st): State<Arc<RpcState<S>>>,
        body: Body,
    ) -> Response {
        match super::super::snapshot::receive(&st.snap, &st.raft, body).await {
            Ok(res) => json_answer(&res),
            Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
        }
    }

    /// Where this node's log stands, asked by a leader before it builds a
    /// snapshot for this node: with it, the leader sends only the records
    /// above it (a delta, [`super::super::snapshot`]). 404 on a node that
    /// does not say.
    async fn snapshot_basis<S: Store + 'static>(State(st): State<Arc<RpcState<S>>>) -> Response {
        // A received snapshot waits to be swapped in: this node's log is about
        // to change, and it takes no other snapshot (`receive`). No answer, so
        // the leader builds nothing until the node is back.
        if let Some(why) = st.snap.restart.requested() {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                format!("this node is restarting: {why}"),
            )
                .into_response();
        }
        match st.snap.basis.as_ref() {
            // It reads a resumable stream, and says what it kept of one that
            // broke (`snapshot::Kept`).
            Some(basis) => match serde_json::to_vec(&super::super::snapshot::Basis {
                resume: true,
                kept: super::super::snapshot::kept(&st.snap.data_dir),
                ..basis()
            }) {
                Ok(body) => (
                    StatusCode::OK,
                    [(header::CONTENT_TYPE, "application/json")],
                    body,
                )
                    .into_response(),
                Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
            },
            None => StatusCode::NOT_FOUND.into_response(),
        }
    }

    /// A standby cluster's read of this node's log ([`super::super::link`]).
    /// Not behind [`guard`]: a standby presents the LINK's token, never the
    /// cluster's, so what it holds lets it read and nothing else — no vote,
    /// no append, no membership change. Without `QUEEN_LINK_TOKEN` the node
    /// serves no link at all.
    async fn link_read<S: Store + 'static>(
        State(st): State<Arc<RpcState<S>>>,
        headers: HeaderMap,
        body: Bytes,
    ) -> Response {
        let link = match LinkRpc::admit(&st.link, &headers) {
            Ok(link) => link,
            Err(refused) => return refused,
        };
        let req: crate::rsm::link::wire::Request = match serde_json::from_slice(&body) {
            Ok(r) => r,
            Err(e) => return bad_request(e),
        };
        // Non-core, as every RPC behind the guard is: a panic in one read
        // fails that read.
        match crate::obs::panic_policy::non_core(link.source.serve(req)).await {
            Ok(answer) => link.placed(
                (
                    StatusCode::OK,
                    [(header::CONTENT_TYPE, "application/octet-stream")],
                    answer,
                )
                    .into_response(),
            ),
            Err(e) => (StatusCode::SERVICE_UNAVAILABLE, e.to_string()).into_response(),
        }
    }

    /// A standby cluster's SEED: this node's snapshot as a stream
    /// ([`super::super::snapshot::stream_checkpoint`]) — what a follower
    /// that is too far behind receives, asked for with the link's token
    /// instead of pushed by a leader. Any node can serve it, and the one
    /// that does keeps its log from the snapshot's position for the standby
    /// the call names ([`super::super::link::LinkSource::seed`]).
    async fn link_snapshot<S: Store + 'static>(
        State(st): State<Arc<RpcState<S>>>,
        headers: HeaderMap,
        body: Bytes,
    ) -> Response {
        let link = match LinkRpc::admit(&st.link, &headers) {
            Ok(link) => link,
            Err(refused) => return refused,
        };
        // No body names no reader: a snapshot nobody reads after.
        let req: crate::rsm::link::wire::SeedRequest = if body.is_empty() {
            Default::default()
        } else {
            match serde_json::from_slice(&body) {
                Ok(r) => r,
                Err(e) => return bad_request(e),
            }
        };
        let built =
            crate::obs::panic_policy::non_core(link.source.seed(&link.snap, &req.reader)).await;
        match built {
            Ok(body) => {
                let mut resp = Response::new(body);
                resp.headers_mut().insert(
                    header::CONTENT_TYPE,
                    axum::http::HeaderValue::from_static("application/octet-stream"),
                );
                link.placed(resp)
            }
            Err(e) => (StatusCode::SERVICE_UNAVAILABLE, e.to_string()).into_response(),
        }
    }

    /// Logical catalog rows (`home/*`, `default-home`, `flag/*`, `quota/*`)
    /// served to a standby cluster's catalog leader over the link token.
    /// Physical cluster topology (`node/*`, `sub/*`) is never returned.
    async fn link_catalog<S: Store + 'static>(
        State(st): State<Arc<RpcState<S>>>,
        headers: HeaderMap,
        body: Bytes,
    ) -> Response {
        let _link = match LinkRpc::admit_token(&st.link, &headers) {
            Ok(link) => link,
            Err(refused) => return refused,
        };
        let req: crate::rsm::link::wire::CatalogRequest = if body.is_empty() {
            Default::default()
        } else {
            match serde_json::from_slice(&body) {
                Ok(r) => r,
                Err(e) => return bad_request(e),
            }
        };
        let store = st.store.clone();
        let read = crate::obs::panic_policy::non_core(tokio::task::spawn_blocking(move || {
            store.read(|r| crate::rsm::catalog::logical_rows_since(r, req.since))
        }))
        .await;
        match read {
            Ok(Ok((version, rows))) => {
                json_answer(&crate::rsm::link::wire::CatalogAnswer { version, rows })
            }
            Ok(Err(e)) => (StatusCode::SERVICE_UNAVAILABLE, e.to_string()).into_response(),
            Err(e) => (StatusCode::SERVICE_UNAVAILABLE, e.to_string()).into_response(),
        }
    }

    /// Reserve the Raft RPC port. Blocking, at boot: a taken port fails the
    /// open instead of a background task. Bound, not listening: until
    /// [`serve`] listens, once openraft exists, a peer that connects is
    /// refused at once. A port that listened from the start of a boot (which
    /// opens the queue logs and refills the dedup rows first: 20 s to
    /// minutes) took connections nobody read, and every question a peer asked
    /// waited for its timeout — a leader that asked a starting member where
    /// its log stands got no answer and sent it the whole state (566 GB,
    /// 15 minutes, three GCP nodes, 2026-10-20).
    ///
    /// One try. The error keeps its kind: a port in use is waited for
    /// ([`raft_port`]).
    pub(crate) fn bind(addr: &str) -> std::io::Result<tokio::net::TcpSocket> {
        use std::net::ToSocketAddrs;
        let failed = |e: std::io::Error| {
            std::io::Error::new(e.kind(), format!("bind the raft listener on {addr}: {e}"))
        };
        let at = addr
            .to_socket_addrs()
            .map_err(failed)?
            .next()
            .ok_or_else(|| failed(std::io::Error::other("the address resolves to nothing")))?;
        let socket = if at.is_ipv4() {
            tokio::net::TcpSocket::new_v4()
        } else {
            tokio::net::TcpSocket::new_v6()
        }
        .map_err(failed)?;
        // As `std::net::TcpListener::bind`: a restart binds while the last
        // life's connections are in TIME_WAIT.
        socket.set_reuseaddr(true).map_err(failed)?;
        socket.bind(at).map_err(failed)?;
        Ok(socket)
    }

    /// What gives a node another raft port.
    const PORT_SETTINGS: &str = "its raft address in QUEEN_RAFT_PEERS, or QUEEN_RAFT_LISTEN";

    /// A raft port that a starting node waits for, `wait` at most, while
    /// another process has it (`crate::rsm::boot_wait`).
    pub(crate) fn raft_port(wait: std::time::Duration) -> Needed {
        Needed::port("the raft port", PORT_SETTINGS, wait)
    }

    /// Listen on the port [`bind`] reserved. A failure here fails the open:
    /// on Linux a second socket can bind a port that another socket bound
    /// with SO_REUSEADDR and has not listened on yet, and only the second
    /// `listen` fails, so the port can turn out to be taken only here. There
    /// is no wait for it: the other process starts too, it does not end.
    pub(crate) fn listen(
        socket: tokio::net::TcpSocket,
    ) -> std::io::Result<tokio::net::TcpListener> {
        let at = socket.local_addr();
        socket.listen(1024).map_err(|e| {
            let on = at.map(|a| format!(" on {a}")).unwrap_or_default();
            let todo = match e.kind() {
                std::io::ErrorKind::AddrInUse => format!(". {}", port_remedy(PORT_SETTINGS)),
                _ => String::new(),
            };
            std::io::Error::new(e.kind(), format!("listen for raft RPCs{on}: {e}{todo}"))
        })
    }

    /// A group's Raft RPC routes. Served on the group's own port
    /// ([`serve_router`]) and on its node's base port
    /// ([`super::super::shared_port`]).
    pub(crate) fn router<S: Store + 'static>(state: RpcState<S>) -> axum::Router {
        let state = Arc::new(state);
        use axum::extract::DefaultBodyLimit;
        axum::Router::new()
            .route("/raft/v1/append", post(append::<S>))
            .route("/raft/v1/submit", post(submit::<S>))
            .route("/raft/v1/call", post(call::<S>))
            .layer(DefaultBodyLimit::max(entry_body_cap()))
            .merge(
                axum::Router::new()
                    .route("/raft/v1/vote", post(vote::<S>))
                    .route("/raft/v1/prevote", post(prevote::<S>))
                    .route("/raft/v1/transfer", post(transfer::<S>))
                    .route("/raft/v1/read_index", post(read_index::<S>))
                    .route("/raft/v1/local", post(local::<S>))
                    .route("/raft/v1/members", post(members::<S>))
                    .route("/raft/v1/membership", post(membership::<S>))
                    .route("/raft/v1/state", post(node_state::<S>))
                    .route("/raft/v1/snapshot/basis", post(snapshot_basis::<S>))
                    .layer(DefaultBodyLimit::max(CONTROL_BODY_CAP)),
            )
            // A snapshot is streamed to disk, and the append stream is read
            // frame by frame (the `Body` extractor has no cap; each frame is
            // capped by `stream::max_frame`).
            .merge(
                axum::Router::new()
                    .route("/raft/v1/snapshot", post(snapshot::<S>))
                    .route(super::super::stream::STREAM_PATH, post(stream::<S>)),
            )
            // A follower's stream of commands, open as long as it lives: no
            // cap either (each frame is capped, super::forward).
            .merge(axum::Router::new().route(
                super::super::forward::ROUTE,
                post(super::super::forward::intake::<S>),
            ))
            .layer(axum::middleware::from_fn_with_state(
                state.clone(),
                guard::<S>,
            ))
            // A standby's calls: after the guard's layer, so outside it (they
            // check the link's own token, `LinkRpc::admit`).
            .merge(
                axum::Router::new()
                    .route(crate::rsm::link::wire::READ_PATH, post(link_read::<S>))
                    .route(
                        crate::rsm::link::wire::SNAPSHOT_PATH,
                        post(link_snapshot::<S>),
                    )
                    .route(
                        crate::rsm::link::wire::CATALOG_PATH,
                        post(link_catalog::<S>),
                    )
                    .layer(DefaultBodyLimit::max(CONTROL_BODY_CAP)),
            )
            // Outermost: every route's bytes, the guard's refusals included.
            .layer(axum::middleware::from_fn(count_traffic))
            .with_state(state)
    }

    /// Serve `router` (a group's, [`router`]) on `listener` until `shutdown`
    /// resolves. Runs on openraft's runtime.
    pub(crate) async fn serve_router(
        listener: tokio::net::TcpListener,
        router: axum::Router,
        token: bool,
        shutdown: impl std::future::Future<Output = ()> + Send + 'static,
    ) {
        if !token {
            if let Ok(a) = listener.local_addr() {
                if !a.ip().is_loopback() {
                    tracing::warn!(
                        target: "rsm",
                        addr = %a,
                        "the raft RPC listener is reachable beyond loopback without \
                         QUEEN_RAFT_TOKEN: anyone who can reach it can vote, append and \
                         install snapshots"
                    );
                }
            }
        }
        // No Nagle: the append stream's answers are small frames written one
        // at a time, and a unary answer is one small body; either would wait
        // for the peer's delayed ACK.
        if let Err(e) = axum::serve(listener, router)
            .tcp_nodelay(true)
            .with_graceful_shutdown(shutdown)
            .await
        {
            tracing::error!(target: "rsm", error = %e, "raft RPC server stopped");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_append_without_entries_keeps_the_heartbeat_deadline() {
        let soft = Duration::from_millis(75);
        assert_eq!(append_ttl(soft, 0, 300), soft);
    }

    #[test]
    fn an_append_with_entries_gets_time_for_its_bytes() {
        let soft = Duration::from_millis(75);
        let small = append_ttl(soft, 1, 4 << 20);
        let full = append_ttl(soft, 64, wire::MAX_APPEND_BYTES);
        assert!(small >= soft + APPEND_SLACK, "{small:?}");
        assert!(full > small, "{full:?} vs {small:?}");
        // 32 MiB at 50 MB/s: ~671 ms on top of the slack.
        assert_eq!(full, soft + APPEND_SLACK + Duration::from_micros(671_088));
    }

    /// A port that another node reserved is refused to the second one: at
    /// the bind on macOS, at the listen on Linux (which binds a second
    /// SO_REUSEADDR socket while neither listens). Either way the open fails;
    /// a listen that failed inside the serving task left a node running that
    /// no peer could reach (2026-10-21, tests on Linux).
    #[cfg(feature = "server")]
    #[tokio::test]
    async fn a_port_another_node_reserved_is_refused_at_bind_or_at_listen() {
        let first = bind("127.0.0.1:0").expect("bind");
        let at = first.local_addr().expect("addr").to_string();
        match bind(&at) {
            Err(e) => assert!(e.to_string().contains(&at), "{e}"),
            Ok(second) => {
                let _serving = listen(first).expect("the first listen");
                let e = listen(second).expect_err("a second listen on the same port");
                assert!(e.to_string().contains(&at), "{e}");
                assert!(e.to_string().contains("QUEEN_RAFT_LISTEN"), "{e}");
            }
        }
    }

    /// A second broker beside a running one: its raft port stays in use, and
    /// the error names the port and what to do. Until 2026-12-23 it was
    /// `Address already in use` alone.
    #[cfg(feature = "server")]
    #[test]
    fn a_raft_port_that_stays_in_use_says_what_to_do() {
        use crate::rsm::boot_wait::until_free;
        let running = std::net::TcpListener::bind("127.0.0.1:0").expect("a running broker's");
        let at = running.local_addr().expect("addr").to_string();
        let said = until_free(raft_port(Duration::from_millis(300)), || bind(&at))
            .expect_err("a second broker on the port")
            .to_string();
        for part in [
            at.as_str(),
            "still after 300ms (QUEEN_BOOT_WAIT_S)",
            "QUEEN_RAFT_LISTEN",
        ] {
            assert!(said.contains(part), "`{part}` is missing: {said}");
        }
    }

    /// A reader with room for 1 MiB never holds the 8 MiB a peer sends: a node
    /// of an older release does not know its limit.
    #[cfg(feature = "server")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_peers_answer_over_the_limit_is_not_read() {
        use super::super::traffic::{totals, Channel};
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc;
        const MIB: usize = 1 << 20;
        let sent = Arc::new(AtomicUsize::new(0));
        let streamed = sent.clone();
        let router = axum::Router::new()
            .route(
                "/whole",
                axum::routing::post(|len: String| async move {
                    vec![b' '; len.parse::<usize>().expect("a length")]
                }),
            )
            .route(
                "/stream",
                axum::routing::post(move || async move {
                    let pieces = (0..8 * 16).map(move |_| {
                        streamed.fetch_add(MIB / 16, Ordering::Relaxed);
                        Ok::<_, std::convert::Infallible>(Bytes::from(vec![b' '; MIB / 16]))
                    });
                    Body::from_stream(futures_util::stream::iter(pieces))
                }),
            )
            .route(
                "/refused",
                axum::routing::post(|| async { (StatusCode::BAD_REQUEST, "no such kind") }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let at = listener.local_addr().expect("addr");
        let serving = tokio::spawn(async move { axum::serve(listener, router).await });
        let client = http_client();
        let read = |path: &str, body: String| {
            let (client, url) = (client.clone(), format!("http://{at}{path}"));
            async move {
                post_with_room(
                    &client,
                    &url,
                    None,
                    "text/plain",
                    Body::from(body),
                    Duration::from_secs(20),
                    |declared| match declared {
                        Some(n) if n > MIB as u64 => Err(n),
                        _ => Ok(("room", MIB)),
                    },
                )
                .await
            }
        };
        // Every call of this process on that channel, tests beside this one too:
        // they read a few KB.
        let received = || totals()[Channel::ALL.len() - 1][1];
        assert_eq!(Channel::ALL[Channel::ALL.len() - 1], Channel::Control);

        // It says how long it is: nothing is read.
        let before = received();
        let got = read("/whole", (8 * MIB).to_string()).await;
        assert!(matches!(got, Ok(Read::NoRoom(n)) if n == 8 * MIB as u64));
        // It does not: it is read as far as there is room.
        let got = read("/stream", String::new()).await;
        assert!(matches!(got, Ok(Read::Longer)));
        let went = sent.load(Ordering::Relaxed);
        assert!(went < 6 * MIB, "{went} bytes were taken off the peer");
        assert!(
            received() - before < MIB as u64,
            "nothing of it counts as read"
        );

        // One that fits, to the last byte.
        let got = read("/whole", MIB.to_string()).await;
        match got {
            Ok(Read::Whole(b, paid)) => assert_eq!((b.len(), paid), (MIB, "room")),
            _ => panic!("an answer of 1 MiB is read"),
        }
        assert!(received() - before >= MIB as u64);
        // An error is the peer's own words, and needs no room.
        match read("/refused", String::new()).await {
            Err(Fail::Network(m)) => {
                assert!(m.contains("400") && m.contains("no such kind"), "{m}")
            }
            _ => panic!("a refusal is an error"),
        }
        serving.abort();
    }
}
