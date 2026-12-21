//! The facade's only door into Queen: the broker it runs inside.
//!
//! [`Broker`] is implemented by the server (server/src/kafka_inproc.rs). The
//! record path (push, fetch) is typed; everything else is one of the broker's
//! own JSON routes handed to its router in-process ([`Broker::call`]), the same
//! operations a native client uses. [`Queen`] wraps those routes.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use bytes::Bytes;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// The broker's admission of a request ([`Broker::admit`]): its bytes go back
/// to the budget when this drops.
pub type Permit = Box<dyn std::any::Any + Send + Sync>;

/// What one Queen transaction may set at once (`POST /api/v1/transaction`).
pub const MAX_POSITION_WRITES: usize = 16_384;
/// What one positions read may name (`POST /api/v1/consumer-groups/positions`).
pub const MAX_POSITION_READS: usize = 65_536;
/// What one time lookup may name (`POST /api/v1/fetch/offsets`).
pub const MAX_TIME_LOOKUPS: usize = 1_024;
/// What one typed fetch may name ([`Broker::fetch`]).
pub const MAX_FETCH_ENTRIES: usize = 1_024;

/// One record to push: queue, partition NAME, one JSON document, and the
/// transaction id that makes a retry of it a duplicate (`None`: the broker
/// mints one).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawPush {
    pub queue: String,
    pub partition: String,
    pub payload: Vec<u8>,
    pub txn: Option<String>,
}

/// The broker's answer for one pushed record.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct Pushed {
    /// `queued`, `duplicate`, `error`.
    #[serde(default)]
    pub status: String,
    /// The record's offset in its partition; absent on an error.
    #[serde(default)]
    pub offset: Option<i64>,
}

/// One partition to read from an offset.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FetchEntry {
    pub queue: String,
    pub partition: String,
    pub offset: i64,
    pub max_bytes: i64,
}

/// One stored record as read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawRecord {
    pub offset: i64,
    pub payload: Bytes,
    /// The log's own timestamp, epoch ms: the fallback for a payload with none.
    pub timestamp_ms: Option<i64>,
}

/// One partition of a fetch answer.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct RawFetched {
    pub records: Vec<RawRecord>,
    pub high_watermark: i64,
    pub log_start_offset: i64,
    /// `UNKNOWN_TOPIC_OR_PARTITION` or `OFFSET_OUT_OF_RANGE`.
    pub error: Option<String>,
}

/// What one fetch answer holds of the broker's memory for answers (2.12),
/// opaque to the facade. Held until the answer's frame has been written to
/// the client's socket, or the connection is gone: the records, the batches
/// encoded from them and the frame are all memory of that answer, and 500
/// consumers of 1 MB records once took a node down with it.
pub trait AnswerHold: Send + Sync {
    /// The bytes held now.
    fn bytes(&self) -> usize;
    /// Hold `bytes` from now on: give back what the answer no longer needs,
    /// or take more if it is free now (never waits).
    fn fit(&mut self, bytes: usize);
}

/// The holds of one fetch answer ([`AnswerHold`]): one per broker read, and
/// a fetch split over several reads holds them all.
#[derive(Default)]
pub struct Holds(Vec<Box<dyn AnswerHold>>);

impl Holds {
    pub fn push(&mut self, hold: Option<Box<dyn AnswerHold>>) {
        self.0.extend(hold);
    }

    pub fn extend(&mut self, other: Holds) {
        self.0.extend(other.0);
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// The bytes held now, all reads together.
    pub fn bytes(&self) -> usize {
        self.0.iter().map(|h| h.bytes()).sum()
    }

    /// Hold `total` bytes from now on, all reads together: each keeps what
    /// it holds while the total lasts, and the first takes what is missing,
    /// if it is free.
    pub fn fit(&mut self, total: usize) {
        let mut left = total;
        for h in &mut self.0 {
            let keep = h.bytes().min(left);
            h.fit(keep);
            left -= keep;
        }
        if left > 0 {
            if let Some(first) = self.0.first_mut() {
                let had = first.bytes();
                first.fit(had + left);
            }
        }
    }

    /// `frame`, holding these until its last reference goes (no copy): fitted
    /// to the frame first, since the records and batches it was built from
    /// are gone by now.
    pub fn ride(mut self, frame: Bytes) -> Bytes {
        if self.0.is_empty() {
            return frame;
        }
        self.fit(frame.len());
        Bytes::from_owner(Riding {
            frame,
            _holds: self,
        })
    }
}

impl std::fmt::Debug for Holds {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Holds({} B in {})", self.bytes(), self.0.len())
    }
}

/// A frame and the holds that pay for it.
struct Riding {
    frame: Bytes,
    _holds: Holds,
}

impl AsRef<[u8]> for Riding {
    fn as_ref(&self) -> &[u8] {
        &self.frame
    }
}

/// One broker read ([`Broker::fetch`]): the partitions in the order asked,
/// what they hold of the broker's memory, and how long the broker waited
/// for room for them and found none.
#[derive(Debug, Default)]
pub struct FetchRead {
    pub parts: Vec<RawFetched>,
    pub hold: Holds,
    /// Non-zero: the broker had no room for a single record within the
    /// fetch's wait, and `parts` carry their bounds only. The answer's
    /// `throttle_time_ms`: a client that honours it slows down.
    pub throttle_ms: i32,
}

/// One route call, as an HTTP client would make it, minus the socket.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LocalRequest {
    pub method: &'static str,
    pub path: String,
    pub host: Option<String>,
    pub bearer: Option<String>,
    pub body: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LocalResponse {
    pub status: u16,
    pub retry_after: Option<String>,
    pub body: String,
}

/// A typed call's value, or the HTTP answer the route would have given instead.
#[derive(Debug)]
pub enum LocalAnswer<T> {
    Done(T),
    Refused(LocalResponse),
}

/// An ordered push: `in_log` answers `true` once every command of the push
/// was proposed by this node as leader, so anything sent after it lands after
/// it; `false` when the push ended without that.
pub struct OrderedLocal {
    pub in_log: BoxFuture<'static, bool>,
    pub done: BoxFuture<'static, Result<LocalAnswer<Vec<Pushed>>, String>>,
}

/// The records one Fetch answer carried from one queue, and how long they had
/// waited (now minus the log's own timestamp of each).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct FetchedFrom {
    pub queue: String,
    pub records: u64,
    pub lag_sum_ms: u64,
    pub lag_max_ms: u64,
}

/// Encode `(sub_cluster, raft_node_id)` into a Kafka `BrokerId` (`i32`).
/// For `sub_cluster == 0`, this equals `node_id as i32`, preserving exact
/// single-cluster broker IDs.
pub fn broker_id(sub_cluster: usize, node_id: u64) -> i32 {
    (((sub_cluster as i32) & 0x7fff) << 16) | ((node_id as i32) & 0xffff)
}

/// One raft member as Kafka sees it: a broker.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Node {
    pub id: i32,
    pub host: String,
    pub port: i32,
}

/// One sub-cluster's Kafka brokers and Raft leader.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubClusterView {
    pub id: usize,
    /// Encoded broker ID (`broker_id(id, raft_leader_id)`) of this
    /// sub-cluster's Raft leader, when known.
    pub leader: Option<i32>,
    /// Encoded broker IDs of every Kafka-enabled node in this sub-cluster.
    pub nodes: Vec<i32>,
}

/// The raft cluster now, as this node knows it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClusterView {
    /// This node's encoded broker ID (`broker_id(local_sub_cluster, raft_id)`).
    pub node_id: i32,
    /// Sub-cluster 0's Raft leader (the Kafka controller and group/txn
    /// coordinator), when known.
    pub leader: Option<i32>,
    /// Every Kafka-enabled broker across all sub-clusters, this node included.
    pub nodes: Vec<Node>,
    /// This node's sub-cluster ID (`0` in single-group mode).
    pub local_sub_cluster: usize,
    /// Whether this node currently leads its own sub-cluster's Raft group.
    pub leads_local: bool,
    /// Per-sub-cluster leaders and replica lists. Empty in single-group mode
    /// (every topic falls back to `leader` and `nodes`).
    pub sub_clusters: Vec<SubClusterView>,
}

impl ClusterView {
    /// Convenience constructor for a single-group cluster (sub-cluster 0 only).
    pub fn single(node_id: i32, leader: Option<i32>, nodes: Vec<Node>) -> ClusterView {
        ClusterView {
            leads_local: leader == Some(node_id),
            local_sub_cluster: 0,
            node_id,
            leader,
            nodes,
            sub_clusters: Vec::new(),
        }
    }

    /// Whether this node leads the coordinator sub-cluster (sub-cluster 0).
    pub fn leads(&self) -> bool {
        self.leads_coordinator()
    }

    /// Whether this node leads sub-cluster 0 (controller, group coordinator,
    /// transaction coordinator).
    pub fn leads_coordinator(&self) -> bool {
        self.local_sub_cluster == 0 && self.leader == Some(self.node_id)
    }

    /// Whether this node leads either its own sub-cluster or the coordinator
    /// sub-cluster (i.e. may serve Produce/Fetch/ListOffsets for at least one
    /// sub-cluster).
    pub fn leads_any(&self) -> bool {
        self.leads_local || self.leads_coordinator()
    }

    /// The Kafka sub-cluster entry for `sc`, when `sc` has Kafka brokers.
    pub fn sub_cluster(&self, sc: usize) -> Option<&SubClusterView> {
        self.sub_clusters
            .iter()
            .find(|s| s.id == sc && !s.nodes.is_empty())
    }

    /// Encoded broker ID of the leader for topics owned by sub-cluster `sc`.
    /// Falls back to sub-cluster 0's leader in single-group mode or when `sc`
    /// has no Kafka brokers of its own.
    pub fn sub_cluster_leader(&self, sc: usize) -> Option<i32> {
        match self.sub_cluster(sc) {
            Some(s) => s.leader,
            None => self.leader,
        }
    }

    /// Encoded broker IDs of the replica set for topics owned by sub-cluster
    /// `sc`. Falls back to sub-cluster 0 (or all nodes in single-group mode)
    /// when `sc` has no Kafka brokers of its own.
    pub fn sub_cluster_replicas(&self, sc: usize) -> Vec<i32> {
        if let Some(s) = self.sub_cluster(sc) {
            return s.nodes.clone();
        }
        if let Some(s0) = self.sub_cluster(0) {
            return s0.nodes.clone();
        }
        self.nodes.iter().map(|n| n.id).collect()
    }

    /// Whether THIS node is the Kafka partition leader for topics owned by
    /// sub-cluster `sc`.
    pub fn leads_sub_cluster(&self, sc: usize) -> bool {
        match self.sub_cluster(sc) {
            Some(s) => s.id == self.local_sub_cluster && self.leads_local,
            None => self.leads_coordinator(),
        }
    }

    pub fn leader_node(&self) -> Option<&Node> {
        let id = self.leader?;
        self.nodes.iter().find(|n| n.id == id)
    }
}

/// What the broker gives the facade.
pub trait Broker: Send + Sync + 'static {
    /// One of the broker's JSON routes, through its router.
    fn call(&self, req: LocalRequest) -> BoxFuture<'static, Result<LocalResponse, String>>;

    /// Push records, ordered (see [`OrderedLocal`]). `admitted` is the
    /// request's admission taken by [`Broker::admit`] before it was decoded:
    /// the push holds it until it answers and takes none of its own.
    fn push(
        &self,
        bearer: Option<String>,
        items: Vec<RawPush>,
        admitted: Option<Permit>,
    ) -> OrderedLocal;

    /// Admission for a request of `bytes` (its frame), BEFORE it is decoded:
    /// the HTTP edge's rule, which sizes a push by its `Content-Length` before
    /// it reads the body. `Err(retry_after_s)` when the broker stayed saturated
    /// for its whole hold. The default admits everything.
    fn admit(&self, _bytes: usize) -> BoxFuture<'static, Result<Option<Permit>, u64>> {
        Box::pin(async { Ok(None) })
    }

    /// Read partitions from offsets, long poll included. No room for the
    /// answer is not a refusal: the read waits up to `max_wait_ms` (at least
    /// 100 ms) and answers what fitted ([`FetchRead::throttle_ms`]).
    fn fetch(
        &self,
        bearer: Option<String>,
        entries: Vec<FetchEntry>,
        max_wait_ms: i64,
        min_bytes: i64,
        max_bytes: Option<i64>,
    ) -> BoxFuture<'static, Result<LocalAnswer<FetchRead>, String>>;

    /// The raft cluster now.
    fn cluster(&self) -> ClusterView;

    /// What one Fetch answer carried, per queue, for the dashboard: Kafka
    /// reads count there as pops do.
    fn note_fetched(&self, _bearer: Option<&str>, _from: &[FetchedFrom]) {}

    /// Ensure the fixed hash-bucket namespace (`kafka-<b>`) for a new topic
    /// is placed in Queen's catalog, returning `Some((namespace, sub_cluster))`
    /// when sub-cluster bucketing is active, or `None` in single-group mode.
    fn place_topic_namespace(
        &self,
        _bearer: Option<String>,
        _topic: String,
        _buckets: u32,
    ) -> BoxFuture<'static, Result<Option<(String, usize)>, String>> {
        Box::pin(async { Ok(None) })
    }

    /// Forward decoded transactional Produce records from a non-coordinator
    /// sub-cluster's partition leader to sub-cluster 0's transaction
    /// coordinator (`POST /api/v1/kafka/_txn/stage`), returning the Kafka
    /// error code.
    #[allow(clippy::too_many_arguments)]
    fn stage_txn_records(
        &self,
        _bearer: Option<String>,
        _tid: String,
        _pid: i64,
        _epoch: i16,
        _topic: String,
        _partition: i32,
        _records: Vec<RawPush>,
    ) -> BoxFuture<'static, Result<i16, String>> {
        Box::pin(async { Err("cross-sub-cluster txn staging is not supported".to_string()) })
    }
}

// ------------------------------------------------------------------ routes

/// A route call that did not answer 2xx, or answered something unreadable.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CallError {
    /// No answer at all: the broker task died.
    Transport(String),
    Status {
        code: u16,
        body: String,
    },
    Body(String),
}

impl std::fmt::Display for CallError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            CallError::Transport(e) => write!(f, "broker call failed: {e}"),
            CallError::Status { code, body } => {
                write!(f, "broker answered {code}: {}", clip(body, 300))
            }
            CallError::Body(e) => write!(f, "unreadable broker answer: {e}"),
        }
    }
}

fn clip(s: &str, max: usize) -> &str {
    match s.char_indices().nth(max) {
        Some((i, _)) => &s[..i],
        None => s,
    }
}

/// One queue of the queue list.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct QueueRow {
    pub name: String,
    /// How many partitions exist (any name).
    #[serde(default)]
    pub partitions: i64,
    /// Queen namespace holding this queue (`""` = default namespace).
    #[serde(default)]
    pub namespace: String,
    /// Sub-cluster owning this queue (`0` in single-group mode).
    #[serde(rename = "subCluster", default)]
    pub sub_cluster: usize,
    /// Declared Kafka partition width from this sub-cluster's `queen-kafka` /
    /// `queen-kafka.<ns>` topic record, when present.
    #[serde(rename = "kafkaWidth", default)]
    pub kafka_width: Option<i32>,
}

/// One KV operation (`POST /api/v1/kv`, or a rider of a transaction).
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(tag = "op")]
pub enum KvOp {
    /// A write; with `expect` it is conditional on the row's version (`0`:
    /// absent), and `required` makes a lost condition roll the whole
    /// transaction back instead of skipping this op.
    #[serde(rename = "put")]
    Put {
        ns: String,
        key: String,
        value: Value,
        /// Exactly one of `forever` and `ttlSeconds` is sent.
        #[serde(skip_serializing_if = "std::ops::Not::not")]
        forever: bool,
        #[serde(rename = "ttlSeconds", skip_serializing_if = "Option::is_none")]
        ttl_seconds: Option<i64>,
        #[serde(skip_serializing_if = "Option::is_none")]
        expect: Option<i64>,
        #[serde(skip_serializing_if = "std::ops::Not::not")]
        required: bool,
    },
    #[serde(rename = "getMany")]
    GetMany { ns: String, keys: Vec<String> },
    #[serde(rename = "getPrefix")]
    GetPrefix {
        ns: String,
        prefix: String,
        limit: i64,
        #[serde(skip_serializing_if = "Option::is_none")]
        after: Option<String>,
    },
    #[serde(rename = "delete")]
    Delete { ns: String, key: String },
}

impl KvOp {
    /// An unconditional write that never expires.
    pub fn put(ns: &str, key: &str, value: Value) -> KvOp {
        KvOp::Put {
            ns: ns.to_string(),
            key: key.to_string(),
            value,
            forever: true,
            ttl_seconds: None,
            expect: None,
            required: false,
        }
    }

    /// A write at a version (`0`: only when absent), skipped when it moved.
    pub fn put_at(ns: &str, key: &str, value: Value, expect: i64) -> KvOp {
        KvOp::Put {
            ns: ns.to_string(),
            key: key.to_string(),
            value,
            forever: true,
            ttl_seconds: None,
            expect: Some(expect),
            required: false,
        }
    }

    /// A write at a version that rolls its transaction back when it moved.
    pub fn fence(ns: &str, key: &str, value: Value, expect: i64) -> KvOp {
        KvOp::Put {
            ns: ns.to_string(),
            key: key.to_string(),
            value,
            forever: true,
            ttl_seconds: None,
            expect: Some(expect),
            required: true,
        }
    }

    /// The same write, expiring `seconds` after it lands instead of never:
    /// a row nobody writes again goes by itself.
    pub fn expiring(mut self, seconds: i64) -> KvOp {
        if let KvOp::Put {
            forever,
            ttl_seconds,
            ..
        } = &mut self
        {
            *forever = false;
            *ttl_seconds = Some(seconds.max(1));
        }
        self
    }
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct KvRow {
    pub key: String,
    #[serde(default)]
    pub value: Value,
    #[serde(default)]
    pub version: i64,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct KvAnswer {
    #[serde(default)]
    pub index: usize,
    /// `false` when a conditional write was skipped.
    #[serde(default)]
    pub applied: Option<bool>,
    /// The row's version after a write.
    #[serde(default)]
    pub version: i64,
    #[serde(default)]
    pub rows: Vec<KvRow>,
    #[serde(rename = "nextAfter", default)]
    pub next_after: Option<String>,
}

/// Where `group` reads `partition` of `queue` next (a Kafka committed offset).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct PositionOp {
    pub queue: String,
    pub partition: String,
    #[serde(rename = "consumerGroup")]
    pub group: String,
    /// The next offset the group reads; `None` forgets the position.
    pub offset: Option<i64>,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub metadata: String,
}

/// One answer of [`Queen::positions`].
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct Position {
    pub queue: String,
    pub partition: String,
    #[serde(default)]
    pub offset: Option<i64>,
    #[serde(default)]
    pub metadata: String,
}

/// One time lookup (`POST /api/v1/fetch/offsets`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct TimeLookup {
    pub queue: String,
    pub partition: String,
    #[serde(rename = "timestamp")]
    pub timestamp_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct TimeFound {
    pub offset: Option<i64>,
    pub timestamp_ms: Option<i64>,
    pub error: Option<String>,
}

/// The broker's routes the facade uses, typed.
#[derive(Clone)]
pub struct Queen {
    pub broker: Arc<dyn Broker>,
}

impl Queen {
    pub fn new(broker: Arc<dyn Broker>) -> Queen {
        Queen { broker }
    }

    async fn call(
        &self,
        method: &'static str,
        path: String,
        bearer: Option<&str>,
        body: Option<Value>,
    ) -> Result<Value, CallError> {
        let text = self
            .call_text(method, path, bearer, body.map(|b| b.to_string()))
            .await?;
        if text.trim().is_empty() {
            return Ok(Value::Null);
        }
        serde_json::from_str(&text).map_err(|e| CallError::Body(e.to_string()))
    }

    /// A route call whose 2xx body is read straight into `T`, never through a
    /// `Value` tree; `body` is already JSON text (a typed struct serialized).
    async fn call_typed<T: DeserializeOwned>(
        &self,
        method: &'static str,
        path: String,
        bearer: Option<&str>,
        body: Option<String>,
    ) -> Result<T, CallError> {
        let text = self.call_text(method, path, bearer, body).await?;
        let text = if text.trim().is_empty() {
            "null"
        } else {
            &text
        };
        serde_json::from_str(text).map_err(|e| CallError::Body(e.to_string()))
    }

    /// A route call: the body of a 2xx answer, or the refusal.
    async fn call_text(
        &self,
        method: &'static str,
        path: String,
        bearer: Option<&str>,
        body: Option<String>,
    ) -> Result<String, CallError> {
        let resp = self
            .broker
            .call(LocalRequest {
                method,
                path,
                host: None,
                bearer: bearer.map(str::to_string),
                body,
            })
            .await
            .map_err(CallError::Transport)?;
        if !(200..300).contains(&resp.status) {
            return Err(CallError::Status {
                code: resp.status,
                body: resp.body,
            });
        }
        Ok(resp.body)
    }

    /// Whether the broker takes `token` (SASL): a call every token must be
    /// allowed to make, its answer read for the status alone.
    pub async fn check_token(&self, token: &str) -> Result<(), CallError> {
        self.call_text("GET", "/api/v1/resources/queues".into(), Some(token), None)
            .await
            .map(|_| ())
    }

    /// Every queue of the caller's tenant.
    pub async fn queues(&self, bearer: Option<&str>) -> Result<Vec<QueueRow>, CallError> {
        #[derive(Deserialize)]
        struct Body {
            #[serde(default)]
            queues: Vec<QueueRow>,
        }
        let b: Body = self
            .call_typed(
                "GET",
                "/api/v1/resources/queues?stats=lanes".into(),
                bearer,
                None,
            )
            .await?;
        Ok(b.queues)
    }

    /// Create a queue for a Kafka topic: Queen's own defaults, but the
    /// facade's dedup window when it has one (0 keeps Queen's).
    /// Create a topic's queue with the facade's dedup window and, when the
    /// topic's configs ask for one, a retention in whole seconds
    /// (`retention.ms`, see `handlers::admin::retention_of`).
    pub async fn create_queue(
        &self,
        bearer: Option<&str>,
        name: &str,
        dedup_window_seconds: i64,
        retention_seconds: Option<i64>,
        namespace: Option<&str>,
    ) -> Result<(), CallError> {
        let mut options = serde_json::Map::new();
        if dedup_window_seconds > 0 {
            options.insert("dedupWindowSeconds".into(), json!(dedup_window_seconds));
        }
        if let Some(s) = retention_seconds {
            options.insert("retentionEnabled".into(), json!(true));
            options.insert("retentionSeconds".into(), json!(s));
        }
        if let Some(ns) = namespace.filter(|s| !s.is_empty()) {
            options.insert("namespace".into(), json!(ns));
        }
        self.configure(bearer, name, Value::Object(options)).await
    }

    /// Set some options of a queue (creating it when it is missing); options
    /// not named keep their value.
    pub async fn configure(
        &self,
        bearer: Option<&str>,
        name: &str,
        options: Value,
    ) -> Result<(), CallError> {
        let mut body = match options {
            Value::Object(o) => o,
            _ => serde_json::Map::new(),
        };
        body.insert("queue".into(), Value::String(name.to_string()));
        let v = self
            .call(
                "POST",
                "/api/v1/configure".into(),
                bearer,
                Some(Value::Object(body)),
            )
            .await?;
        if v.get("configured").and_then(Value::as_bool) == Some(true) {
            Ok(())
        } else {
            Err(CallError::Body(format!("configure did not confirm: {v}")))
        }
    }

    /// A queue's options (`leaseTime`, `dedupWindowSeconds`, …); `None` when
    /// there is no such queue.
    pub async fn queue_options(
        &self,
        bearer: Option<&str>,
        name: &str,
    ) -> Result<Option<Value>, CallError> {
        match self
            .call(
                "GET",
                format!("/api/v1/resources/queues/{}", encode_segment(name)),
                bearer,
                None,
            )
            .await
        {
            Ok(v) => Ok(v.get("options").cloned()),
            Err(CallError::Status { code: 404, .. }) => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// Delete a queue; `false` when there was none. A delete still running
    /// when the broker answers (`202 deleting`: from 2.12 a queue with many
    /// partitions is deleted in steps, and goes on after the answer) is a
    /// topic being deleted, as Kafka's own DeleteTopics leaves one.
    pub async fn delete_queue(&self, bearer: Option<&str>, name: &str) -> Result<bool, CallError> {
        match self
            .call(
                "DELETE",
                format!("/api/v1/resources/queues/{}", encode_segment(name)),
                bearer,
                None,
            )
            .await
        {
            Ok(v) => Ok(deleted_or_deleting(&v)),
            Err(CallError::Status { code: 404, .. }) => Ok(false),
            Err(e) => Err(e),
        }
    }

    pub async fn kv(&self, bearer: Option<&str>, ops: &[KvOp]) -> Result<Vec<KvAnswer>, CallError> {
        #[derive(Deserialize)]
        struct Body {
            #[serde(default = "yes")]
            ok: bool,
            #[serde(default)]
            reason: String,
            #[serde(default)]
            results: Vec<KvAnswer>,
        }
        #[derive(Serialize)]
        struct Request<'a> {
            operations: &'a [KvOp],
        }
        let request = serde_json::to_string(&Request { operations: ops })
            .map_err(|e| CallError::Body(e.to_string()))?;
        let b: Body = self
            .call_typed("POST", "/api/v1/kv".into(), bearer, Some(request))
            .await?;
        if !b.ok {
            return Err(CallError::Body(format!(
                "kv answered ok=false: {}",
                b.reason
            )));
        }
        let mut out: Vec<KvAnswer> = b.results;
        out.sort_by_key(|a| a.index);
        Ok(out)
    }

    /// A group's positions: on the given partitions, or every one it has.
    pub async fn positions(
        &self,
        bearer: Option<&str>,
        group: &str,
        entries: Option<&[(String, String)]>,
    ) -> Result<Vec<Position>, CallError> {
        #[derive(Deserialize)]
        struct Body {
            #[serde(default)]
            entries: Vec<Position>,
        }
        #[derive(Serialize)]
        struct Entry<'a> {
            queue: &'a str,
            partition: &'a str,
        }
        #[derive(Serialize)]
        struct Request<'a> {
            #[serde(rename = "consumerGroup")]
            group: &'a str,
            #[serde(skip_serializing_if = "Option::is_none")]
            entries: Option<Vec<Entry<'a>>>,
        }
        if entries.is_some_and(|e| e.len() > MAX_POSITION_READS) {
            return Err(CallError::Status {
                code: 400,
                body: format!("more than {MAX_POSITION_READS} positions in one read"),
            });
        }
        let request = Request {
            group,
            entries: entries.map(|e| {
                e.iter()
                    .map(|(queue, partition)| Entry { queue, partition })
                    .collect()
            }),
        };
        let request =
            serde_json::to_string(&request).map_err(|e| CallError::Body(e.to_string()))?;
        let b: Body = self
            .call_typed(
                "POST",
                "/api/v1/consumer-groups/positions".into(),
                bearer,
                Some(request),
            )
            .await?;
        Ok(b.entries)
    }

    /// Write positions: one transaction, one raft entry.
    pub async fn commit(&self, bearer: Option<&str>, ops: &[PositionOp]) -> Result<(), CallError> {
        if ops.len() > MAX_POSITION_WRITES {
            return Err(CallError::Status {
                code: 400,
                body: format!("more than {MAX_POSITION_WRITES} positions in one commit"),
            });
        }
        let request = serde_json::to_string(&TxnRequest {
            operations: &[],
            kv: &[],
            positions: ops,
        })
        .map_err(|e| CallError::Body(e.to_string()))?;
        let text = self
            .call_text("POST", "/api/v1/transaction".into(), bearer, Some(request))
            .await?;
        if text.trim().is_empty() {
            return Ok(());
        }
        let v: TxnAnswer =
            serde_json::from_str(&text).map_err(|e| CallError::Body(e.to_string()))?;
        if v.success == Some(false) {
            return Err(CallError::Body(format!(
                "the commit rolled back: {}",
                clip(&text, 300)
            )));
        }
        Ok(())
    }

    /// One Queen transaction: the records pushed, the KV riders written and
    /// the positions set, all or nothing. `Err` is an unknown outcome.
    pub async fn transaction(
        &self,
        bearer: Option<&str>,
        records: &[RawPush],
        kv: &[KvOp],
        positions: &[PositionOp],
    ) -> Result<crate::txn::Committed, CallError> {
        use crate::txn::Committed;
        // Typed and borrowed: each payload is written as the JSON it already
        // is, never parsed into a tree and written again.
        let mut items = Vec::with_capacity(records.len());
        for r in records {
            let payload: &serde_json::value::RawValue = std::str::from_utf8(&r.payload)
                .ok()
                .and_then(|p| serde_json::from_str(p).ok())
                .ok_or_else(|| {
                    CallError::Body("a staged record is not one JSON document".into())
                })?;
            items.push(PushItem {
                queue: &r.queue,
                partition: &r.partition,
                payload,
                transaction_id: r.txn.as_deref(),
            });
        }
        let pushes = !items.is_empty();
        let push = [PushOperation {
            kind: "push",
            items,
        }];
        let operations: &[PushOperation<'_>] = if pushes { &push } else { &[] };
        let body = TxnRequest {
            operations,
            kv,
            positions,
        };
        let body = serde_json::to_string(&body).map_err(|e| CallError::Body(e.to_string()))?;
        let resp = self
            .broker
            .call(LocalRequest {
                method: "POST",
                path: "/api/v1/transaction".into(),
                host: None,
                bearer: bearer.map(str::to_string),
                body: Some(body),
            })
            .await
            .map_err(CallError::Transport)?;
        if (400..500).contains(&resp.status) && resp.status != 408 && resp.status != 429 {
            return Ok(Committed::Refused(format!(
                "{}: {}",
                resp.status,
                clip(&resp.body, 300)
            )));
        }
        if !(200..300).contains(&resp.status) {
            return Err(CallError::Status {
                code: resp.status,
                body: resp.body,
            });
        }
        let v: TxnAnswer =
            serde_json::from_str(&resp.body).map_err(|e| CallError::Body(e.to_string()))?;
        if v.success == Some(false) {
            let reason = v.reason.as_deref().unwrap_or_default();
            let why = || format!("{reason}: {}", clip(&resp.body, 300));
            return Ok(match reason {
                "kv_precondition" => Committed::Fenced,
                // The broker's "retry": nothing was written, and the same
                // commit can land later (docs: reference/transaction.mdx).
                "reserved" | "unavailable" => Committed::Busy(why()),
                // A commit whose records or offsets live in several
                // sub-clusters is a step across namespaces, and a step the
                // broker answers rolled back was aborted in every one of
                // them: nothing was written anywhere.
                STEP_VOTED_NO if step_no_passes(v.error.as_deref().unwrap_or_default()) => {
                    Committed::Busy(why())
                }
                // One of its parts could not be prepared now (a group with
                // no leader yet, a deadline, a call that did not answer), or
                // a resolver aborted it past its deadline.
                "retry" | "no_leader" | "timeout" | "overloaded" | "outcome_unknown"
                | "cross_aborted" => Committed::Busy(why()),
                _ => Committed::Refused(why()),
            });
        }
        let fence_version = v
            .results
            .iter()
            .filter(|r| r.kind.as_deref() == Some("kv"))
            .find_map(|r| r.version);
        Ok(Committed::Done { fence_version })
    }

    /// Forget a group's positions; how many partitions it had.
    pub async fn forget_group(&self, bearer: Option<&str>, group: &str) -> Result<u64, CallError> {
        let v = self
            .call(
                "DELETE",
                format!(
                    "/api/v1/consumer-groups/{}?deleteMetadata=true",
                    encode_segment(group)
                ),
                bearer,
                None,
            )
            .await?;
        Ok(v.get("deletedPartitions")
            .and_then(Value::as_u64)
            .unwrap_or(0))
    }

    /// The first offset at or after each timestamp.
    pub async fn times(
        &self,
        bearer: Option<&str>,
        lookups: &[TimeLookup],
    ) -> Result<Vec<TimeFound>, CallError> {
        #[derive(Deserialize)]
        struct Wire {
            #[serde(default)]
            offset: Option<i64>,
            #[serde(default)]
            ts: Option<String>,
            #[serde(default)]
            error: Option<String>,
        }
        #[derive(Deserialize)]
        struct Body {
            #[serde(default)]
            entries: Vec<Wire>,
        }
        #[derive(Serialize)]
        struct Request<'a> {
            entries: &'a [TimeLookup],
        }
        if lookups.len() > MAX_TIME_LOOKUPS {
            return Err(CallError::Status {
                code: 400,
                body: format!("more than {MAX_TIME_LOOKUPS} time lookups in one call"),
            });
        }
        let request = serde_json::to_string(&Request { entries: lookups })
            .map_err(|e| CallError::Body(e.to_string()))?;
        let b: Body = self
            .call_typed(
                "POST",
                "/api/v1/fetch/offsets".into(),
                bearer,
                Some(request),
            )
            .await?;
        if b.entries.len() != lookups.len() {
            return Err(CallError::Body(format!(
                "{} time lookups answered for {} asked",
                b.entries.len(),
                lookups.len()
            )));
        }
        Ok(b.entries
            .into_iter()
            .map(|w| TimeFound {
                offset: w.offset,
                timestamp_ms: w.ts.as_deref().and_then(epoch_millis),
                error: w.error,
            })
            .collect())
    }
}

fn yes() -> bool {
    true
}

/// `POST /api/v1/transaction`, typed: nothing of it is built as a `Value`.
#[derive(Serialize)]
struct TxnRequest<'a> {
    operations: &'a [PushOperation<'a>],
    kv: &'a [KvOp],
    positions: &'a [PositionOp],
}

#[derive(Serialize)]
struct PushOperation<'a> {
    #[serde(rename = "type")]
    kind: &'static str,
    items: Vec<PushItem<'a>>,
}

#[derive(Serialize)]
struct PushItem<'a> {
    queue: &'a str,
    partition: &'a str,
    payload: &'a serde_json::value::RawValue,
    #[serde(rename = "transactionId", skip_serializing_if = "Option::is_none")]
    transaction_id: Option<&'a str>,
}

/// The part of a transaction's answer the facade reads.
#[derive(Deserialize)]
struct TxnAnswer {
    #[serde(default)]
    success: Option<bool>,
    #[serde(default)]
    reason: Option<String>,
    #[serde(default)]
    error: Option<String>,
    #[serde(default)]
    results: Vec<TxnResult>,
}

/// The reason of a step across namespaces that one of its groups voted
/// against (the broker's `rsm::planner::cross::VOTE_NO`).
const STEP_VOTED_NO: &str = "cross_vote_no";

/// Whether the same commit, sent again, can pass the NO a step met: the NO
/// says why in its own words (`error`, written by the broker's planner,
/// `rsm/planner/cross.rs`). Another step held what this one needs (a
/// partition it pushes to, a cursor it sets, a key), and lets go once it
/// finishes, in milliseconds, or past its deadline; or this step's own
/// deadline passed before a part was prepared, and the retry is a new step.
/// Any other NO (the fence's precondition lost, a part too large, a record
/// refused) would be met again.
fn step_no_passes(error: &str) -> bool {
    error.contains(" is held by ")
        || error.starts_with("the step's deadline passed before this part was prepared")
}

#[derive(Deserialize)]
struct TxnResult {
    #[serde(rename = "type", default)]
    kind: Option<String>,
    #[serde(default)]
    version: Option<i64>,
}

/// Percent-encode everything but RFC 3986's unreserved set.
pub fn encode_segment(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                out.push(b as char)
            }
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

/// `2026-10-20T08:00:00.123Z` → epoch ms.
pub fn epoch_millis(ts: &str) -> Option<i64> {
    let ts = ts.strip_suffix('Z').unwrap_or(ts);
    let (date, time) = ts.split_once('T')?;
    let mut d = date.splitn(3, '-');
    let (y, mo, da) = (d.next()?, d.next()?, d.next()?);
    let mut t = time.splitn(3, ':');
    let (h, mi, rest) = (t.next()?, t.next()?, t.next()?);
    let (s, frac) = rest.split_once('.').unwrap_or((rest, ""));
    let frac: String = frac.chars().take_while(|c| c.is_ascii_digit()).collect();
    let millis: i64 = format!("{frac:0<3}")[..3].parse().ok()?;
    let num = |s: &str| s.parse::<i64>().ok();
    let (y, mo, da) = (num(y)?, num(mo)?, num(da)?);
    let (h, mi, s) = (num(h)?, num(mi)?, num(s)?);
    if !(1..=12).contains(&mo) || !(1..=31).contains(&da) {
        return None;
    }
    let days = days_from_civil(y, mo, da);
    Some(((days * 86_400 + h * 3_600 + mi * 60 + s) * 1_000) + millis)
}

fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let mp = (m + 9) % 12;
    let doy = (153 * mp + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn timestamps_parse_to_epoch_millis() {
        assert_eq!(epoch_millis("1970-01-01T00:00:00Z"), Some(0));
        assert_eq!(epoch_millis("1970-01-01T00:00:01.5Z"), Some(1500));
        assert_eq!(
            epoch_millis("2026-10-20T00:00:00.000Z"),
            Some(1_792_454_400_000)
        );
        assert_eq!(epoch_millis("nonsense"), None);
    }

    #[test]
    fn segments_are_percent_encoded() {
        assert_eq!(encode_segment("a b/c"), "a%20b%2Fc");
        assert_eq!(encode_segment("orders-1.x_y~"), "orders-1.x_y~");
    }
}

/// A queue delete's answer: gone (`deleted`), or going (`deleting`, the `202`
/// of a delete in steps). An answer that says neither is an older broker's
/// success.
fn deleted_or_deleting(answer: &Value) -> bool {
    let flag = |k: &str| answer.get(k).and_then(Value::as_bool);
    flag("deleted").unwrap_or(true) || flag("deleting").unwrap_or(false)
}

#[cfg(test)]
mod delete_answer_tests {
    use super::deleted_or_deleting;
    use serde_json::json;

    #[test]
    fn a_delete_still_running_is_a_topic_being_deleted() {
        assert!(deleted_or_deleting(
            &json!({"deleted": true, "existed": true})
        ));
        // 2.12: the delete of a large queue goes on after its `202`.
        assert!(deleted_or_deleting(
            &json!({"deleted": false, "deleting": true, "partitionsLeft": 12})
        ));
        // No such queue.
        assert!(!deleted_or_deleting(
            &json!({"deleted": false, "existed": false})
        ));
        // An older broker's bare success.
        assert!(deleted_or_deleting(&json!({})));
    }
}
