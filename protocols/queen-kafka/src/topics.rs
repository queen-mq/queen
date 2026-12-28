//! Topics: the queues of the caller's tenant, each with a Kafka width.
//!
//! Queen declares no partition count, so a topic's width is
//! `max(declared or QUEEN_KAFKA_DEFAULT_PARTITIONS, partitions that exist)`.
//! A declared width is a KV row, written before the queue on CreateTopics so a
//! node that lists the queue has already applied its width (raft applies in
//! order). The row's key and its `partitions` field are the first facade's, so
//! the topics it created keep their width.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::json;

use crate::core::{CallError, KvOp, Queen};
use crate::errors::{NOT_LEADER_OR_FOLLOWER, UNKNOWN_TOPIC_OR_PARTITION};

pub const NS: &str = "queen-kafka";
pub const NS_PREFIX: &str = "queen-kafka.";
pub const WIDTH_PREFIX: &str = "qk:topiccfg:";
const TTL: Duration = Duration::from_millis(1000);
/// A snapshot younger than this is not re-read for a missing name: a client
/// asking for a topic that does not exist cannot turn every request into a
/// queue list.
const MISS_FLOOR: Duration = Duration::from_millis(100);
/// How long a caller waits for a re-read while an earlier snapshot is there to
/// serve it. A sub-cluster that hangs keeps every list waiting for the
/// broker's whole time limit, and the topics of the others are up meanwhile.
const PATIENCE: Duration = Duration::from_millis(500);
const PAGE: i64 = 1000;
const MAX_PAGES: usize = 100;

/// The KV namespace that stores topic records for Queen namespace `namespace`:
/// `"queen-kafka"` for the default namespace (`""`), else
/// `"queen-kafka.<namespace>"` so topic records travel with their namespace.
pub fn kafka_kv_ns(namespace: &str) -> String {
    if namespace.is_empty() {
        NS.to_string()
    } else {
        format!("{NS_PREFIX}{namespace}")
    }
}

/// Deterministic bucket index in `0..buckets` for a topic name.
/// Only consulted when placing a new topic; once its `kafka-<b>` namespace is
/// placed in Queen's catalog, the catalog owns the mapping permanently.
pub fn bucket_of(topic: &str, buckets: u32) -> u32 {
    if buckets <= 1 {
        return 0;
    }
    let mut h: u64 = 0xcbf29ce484222325;
    for &b in topic.as_bytes() {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x100000001b3);
    }
    // SplitMix64 finalizer so sequential names (e.g. "t0", "t1", "t2") spread
    // uniformly across power-of-two bucket counts.
    h ^= h >> 30;
    h = h.wrapping_mul(0xbf58476d1ce4e5b9);
    h ^= h >> 27;
    h = h.wrapping_mul(0x94d049bb133111eb);
    h ^= h >> 31;
    (h % u64::from(buckets)) as u32
}

/// Matches Queen's `namespaces::valid_name` rule for explicit `queen.namespace`
/// topic configs (1..=52 ASCII alphanumeric/`-`/`_`, not starting with `queen`).
pub fn valid_namespace_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 52
        && !name.starts_with("queen")
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

/// Every topic of one tenant at one moment: name → width, namespace, sub-cluster.
#[derive(Debug, Clone)]
pub struct Snapshot {
    pub widths: HashMap<String, i32>,
    /// Topics with a width row: the ones the console shows as Kafka topics.
    pub declared: std::collections::HashSet<String>,
    /// Queen namespace of each topic (`""` = default namespace).
    pub namespaces: HashMap<String, String>,
    /// Owning sub-cluster ID of each topic (`0` in single-group mode).
    pub sub_clusters: HashMap<String, usize>,
    /// The list lacks a part: a sub-cluster did not answer, or a namespace is on
    /// its way to another one. What an earlier list had is here as it was; a
    /// topic that is not here may have been created since.
    pub incomplete: bool,
    /// The list lacks a part, and no earlier one says what is in it: these are
    /// not all the topics.
    pub unseen: bool,
    pub at: Instant,
}

impl Snapshot {
    pub fn namespace(&self, topic: &str) -> &str {
        self.namespaces.get(topic).map(String::as_str).unwrap_or("")
    }

    pub fn sub_cluster(&self, topic: &str) -> usize {
        self.sub_clusters.get(topic).copied().unwrap_or(0)
    }

    /// The error of a partition whose topic is not here: unknown, or, while the
    /// topic may be in the part that the list lacks, one that every client reads
    /// its metadata again on.
    pub fn absent(&self) -> i16 {
        match self.incomplete {
            true => NOT_LEADER_OR_FOLLOWER,
            false => UNKNOWN_TOPIC_OR_PARTITION,
        }
    }

    /// Take over from `last` the topics that this incomplete list does not have,
    /// as Kafka goes on naming a topic that is offline. One that was deleted
    /// meanwhile is among them until a list is whole, but for a delete made here
    /// ([`Topics::forget`]): nothing tells it from one that is on its way from a
    /// sub-cluster that answered to another.
    fn keep(&mut self, last: &Snapshot) {
        for (name, width) in &last.widths {
            if self.widths.contains_key(name) {
                continue;
            }
            self.widths.insert(name.clone(), *width);
            if last.declared.contains(name) {
                self.declared.insert(name.clone());
            }
            if let Some(ns) = last.namespaces.get(name) {
                self.namespaces.insert(name.clone(), ns.clone());
            }
            if let Some(sc) = last.sub_clusters.get(name) {
                self.sub_clusters.insert(name.clone(), *sc);
            }
        }
    }
}

struct Entry {
    at: Instant,
    snap: Arc<Snapshot>,
}

/// A re-read under way for one caller's topics, until it ends in any way.
struct Rereading<'a>(&'a Topics, &'a Option<String>);

impl Drop for Rereading<'_> {
    fn drop(&mut self) {
        self.0.rereading().remove(self.1);
    }
}

pub struct Topics {
    queen: Queen,
    default_partitions: i32,
    dedup_window_seconds: i64,
    cache: Mutex<HashMap<Option<String>, Entry>>,
    refreshing: tokio::sync::Mutex<()>,
    /// Whose topics a task of its own re-reads now ([`Topics::snapshot`]).
    rereading: Mutex<std::collections::HashSet<Option<String>>>,
    /// Topics whose dedup window this process has checked.
    deduped: Mutex<std::collections::HashSet<String>>,
    /// Topics this process gave a width row.
    marked: Mutex<std::collections::HashSet<String>>,
}

impl Topics {
    pub fn new(queen: Queen, default_partitions: i32, dedup_window_seconds: i64) -> Topics {
        Topics {
            queen,
            default_partitions,
            dedup_window_seconds,
            cache: Mutex::new(HashMap::new()),
            refreshing: tokio::sync::Mutex::new(()),
            rereading: Mutex::new(std::collections::HashSet::new()),
            deduped: Mutex::new(std::collections::HashSet::new()),
            marked: Mutex::new(std::collections::HashSet::new()),
        }
    }

    /// A topic Kafka clients write to and that has no width row gets one (its
    /// width now), once per process: that row is what the console reads as
    /// "a Kafka topic". Written only where no row is: a width another node
    /// declared a moment ago (CreateTopics there) is never overwritten.
    pub async fn ensure_marked(
        &self,
        bearer: Option<&str>,
        snap: &Snapshot,
        topic: &str,
        width: i32,
    ) {
        if snap.declared.contains(topic) {
            return;
        }
        if !self
            .marked
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(topic.to_string())
        {
            return;
        }
        if let Err(e) = self
            .declare_if_absent(bearer, topic, width, snap.namespace(topic))
            .await
        {
            tracing::debug!(target: "kafka", %topic, error = %e, "cannot write the topic's width row");
            self.marked
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .remove(topic);
        }
    }

    /// Before an idempotent producer's first write to `topic` in this process:
    /// a queue with no dedup window (every topic the first facade created had
    /// none) gets `QUEEN_KAFKA_DEDUP_WINDOW_SECONDS`, so a retried batch is a
    /// duplicate there as on any Queen queue. A queue that has a window keeps
    /// it. Failures are logged and retried on the next write.
    pub async fn ensure_dedup(&self, bearer: Option<&str>, topic: &str) {
        if self.dedup_window_seconds <= 0 {
            return;
        }
        if self
            .deduped
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .contains(topic)
        {
            return;
        }
        let window = match self.queen.queue_options(bearer, topic).await {
            Ok(Some(o)) => o.get("dedupWindowSeconds").and_then(|v| v.as_i64()),
            Ok(None) => None,
            Err(e) => {
                tracing::warn!(target: "kafka", %topic, error = %e, "cannot read the dedup window");
                return;
            }
        };
        if window == Some(0) {
            let options = json!({ "dedupWindowSeconds": self.dedup_window_seconds });
            match self.queen.configure(bearer, topic, options).await {
                Ok(()) => tracing::info!(
                    target: "kafka",
                    %topic,
                    window_s = self.dedup_window_seconds,
                    "dedup window set on a topic an idempotent producer writes to (it had none)"
                ),
                Err(e) => {
                    tracing::warn!(target: "kafka", %topic, error = %e, "cannot set the dedup window");
                    return;
                }
            }
        }
        self.deduped
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(topic.to_string());
    }

    pub fn default_partitions(&self) -> i32 {
        self.default_partitions
    }

    fn cached(&self, bearer: Option<&str>, fresh: bool) -> Option<Arc<Snapshot>> {
        let cache = self.cache.lock().unwrap_or_else(|p| p.into_inner());
        let e = cache.get(&bearer.map(str::to_string))?;
        (!fresh || e.at.elapsed() < TTL).then(|| Arc::clone(&e.snap))
    }

    /// The topics, at most [`TTL`] old, or the last ones while a re-read takes
    /// longer than [`PATIENCE`]: the re-read goes on without its caller, and
    /// meanwhile no other caller waits for it.
    pub async fn snapshot(
        self: &Arc<Self>,
        bearer: Option<&str>,
    ) -> Result<Arc<Snapshot>, CallError> {
        if let Some(s) = self.cached(bearer, true) {
            return Ok(s);
        }
        let Some(last) = self.cached(bearer, false) else {
            return self.reread(bearer).await;
        };
        let who = bearer.map(str::to_string);
        if !self.rereading().insert(who.clone()) {
            return Ok(last);
        }
        let me = Arc::clone(self);
        let read = tokio::spawn(async move {
            let _done = Rereading(&me, &who);
            me.reread(who.as_deref()).await
        });
        match tokio::time::timeout(PATIENCE, read).await {
            Ok(Ok(read)) => read,
            Ok(Err(e)) => Err(CallError::Transport(format!("the topic list ended: {e}"))),
            Err(_) => Ok(last),
        }
    }

    fn rereading(&self) -> std::sync::MutexGuard<'_, std::collections::HashSet<Option<String>>> {
        self.rereading.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// The topics read now, or by another caller while this one waited.
    async fn reread(&self, bearer: Option<&str>) -> Result<Arc<Snapshot>, CallError> {
        let _one = self.refreshing.lock().await;
        if let Some(s) = self.cached(bearer, true) {
            return Ok(s);
        }
        self.load(bearer).await
    }

    /// The topics, re-read once when one of `names` is missing: a topic that
    /// another node just created is not answered unknown for the rest of a TTL.
    /// The re-read waits until the snapshot is [`MISS_FLOOR`] old (a topic
    /// created within the floor is found too), and one that another request
    /// made meanwhile serves this one. No re-read while a sub-cluster does not
    /// answer: it would wait for that one, and [`Snapshot::absent`] has the
    /// client ask again.
    pub async fn covering<'a>(
        self: &Arc<Self>,
        bearer: Option<&str>,
        names: impl IntoIterator<Item = &'a str>,
    ) -> Result<Arc<Snapshot>, CallError> {
        let snap = self.snapshot(bearer).await?;
        let missing = names
            .into_iter()
            .any(|n| valid_topic_name(n) && !snap.widths.contains_key(n));
        if !missing || snap.incomplete {
            return Ok(snap);
        }
        if let Some(wait) = MISS_FLOOR.checked_sub(snap.at.elapsed()) {
            tokio::time::sleep(wait).await;
        }
        let _one = self.refreshing.lock().await;
        match self.cached(bearer, true) {
            Some(newer) if newer.at > snap.at => Ok(newer),
            _ => self.load(bearer).await,
        }
    }

    /// The topics, read now.
    pub async fn refresh(&self, bearer: Option<&str>) -> Result<Arc<Snapshot>, CallError> {
        let _one = self.refreshing.lock().await;
        self.load(bearer).await
    }

    /// Every snapshot is re-read before it serves again. Kept, not dropped:
    /// a re-read that cannot reach the width rows (an election under way)
    /// falls back to it rather than to default widths.
    pub fn invalidate(&self) {
        let mut cache = self.cache.lock().unwrap_or_else(|p| p.into_inner());
        for e in cache.values_mut() {
            if let Some(old) = Instant::now().checked_sub(TTL) {
                e.at = old;
            }
        }
    }

    async fn load(&self, bearer: Option<&str>) -> Result<Arc<Snapshot>, CallError> {
        // The queues first, then the width rows: CreateTopics writes the row
        // before it creates the queue, so a queue this list holds has its row
        // in the read that follows. Read side by side, a row written between
        // the two reads went missing and its topic took the default width.
        let list = self.queen.queues(bearer).await?;
        let queues = list.queues;
        let declared = match self.declared(bearer).await {
            Ok(d) => d,
            // Unreadable rows never become default widths (Metadata would
            // advertise them, a produce would write partitions past the real
            // width and mark the default as the topic's width): the last
            // snapshot is served for another TTL, else the caller answers a
            // retriable error.
            Err(e) => {
                tracing::warn!(target: "kafka", error = %e, "cannot read the topic widths");
                let mut cache = self.cache.lock().unwrap_or_else(|p| p.into_inner());
                return match cache.get_mut(&bearer.map(str::to_string)) {
                    Some(last) => {
                        last.at = Instant::now();
                        if list.incomplete {
                            Arc::make_mut(&mut last.snap).incomplete = true;
                        }
                        Ok(Arc::clone(&last.snap))
                    }
                    None => Err(e),
                };
            }
        };
        let mut widths = HashMap::with_capacity(queues.len());
        let mut declared_set: std::collections::HashSet<String> =
            declared.keys().cloned().collect();
        let mut namespaces = HashMap::with_capacity(queues.len());
        let mut sub_clusters = HashMap::with_capacity(queues.len());
        for q in queues {
            if !valid_topic_name(&q.name) {
                continue;
            }
            let row_width = q.kafka_width.filter(|&w| w > 0);
            if row_width.is_some() {
                declared_set.insert(q.name.clone());
            }
            let floor = row_width
                .or_else(|| declared.get(&q.name).copied())
                .unwrap_or(self.default_partitions);
            let width = floor
                .max(q.partitions.clamp(0, i32::MAX as i64) as i32)
                .max(1);
            if !q.namespace.is_empty() {
                namespaces.insert(q.name.clone(), q.namespace);
            }
            if q.sub_cluster != 0 {
                sub_clusters.insert(q.name.clone(), q.sub_cluster);
            }
            widths.insert(q.name, width);
        }
        let mut snap = Snapshot {
            declared: declared_set,
            widths,
            namespaces,
            sub_clusters,
            incomplete: list.incomplete,
            unseen: false,
            at: Instant::now(),
        };
        if list.incomplete {
            let last = self.cached(bearer, false);
            snap.unseen = last.as_ref().is_none_or(|last| last.unseen);
            if let Some(last) = last {
                snap.keep(&last);
            }
        }
        let snap = Arc::new(snap);
        self.cache.lock().unwrap_or_else(|p| p.into_inner()).insert(
            bearer.map(str::to_string),
            Entry {
                at: Instant::now(),
                snap: Arc::clone(&snap),
            },
        );
        Ok(snap)
    }

    async fn declared(&self, bearer: Option<&str>) -> Result<HashMap<String, i32>, CallError> {
        let mut out = HashMap::new();
        let mut after: Option<String> = None;
        for _ in 0..MAX_PAGES {
            let ops = [KvOp::GetPrefix {
                ns: NS.to_string(),
                prefix: WIDTH_PREFIX.to_string(),
                limit: PAGE,
                after: after.take(),
            }];
            let answer = self.queen.kv(bearer, &ops).await?.into_iter().next();
            let Some(answer) = answer else { break };
            for row in &answer.rows {
                let Some(topic) = row.key.strip_prefix(WIDTH_PREFIX) else {
                    continue;
                };
                if let Some(p) = row.value.get("partitions").and_then(|p| p.as_i64()) {
                    if p > 0 {
                        out.insert(topic.to_string(), p.min(i32::MAX as i64) as i32);
                    }
                }
            }
            match answer.next_after {
                Some(next) if !next.is_empty() => after = Some(next),
                _ => break,
            }
        }
        Ok(out)
    }

    /// Declare a topic's width in its namespace's Kafka KV, before its queue
    /// exists.
    pub async fn declare(
        &self,
        bearer: Option<&str>,
        topic: &str,
        partitions: i32,
        namespace: &str,
    ) -> Result<(), CallError> {
        let kv_ns = kafka_kv_ns(namespace);
        let ops = [KvOp::put(
            &kv_ns,
            &format!("{WIDTH_PREFIX}{topic}"),
            json!({ "partitions": partitions, "at": now_ms(), "set": {} }),
        )];
        self.queen.kv(bearer, &ops).await.map(|_| ())
    }

    /// [`Topics::declare`], only where the topic has no width row yet.
    pub async fn declare_if_absent(
        &self,
        bearer: Option<&str>,
        topic: &str,
        partitions: i32,
        namespace: &str,
    ) -> Result<(), CallError> {
        let kv_ns = kafka_kv_ns(namespace);
        let ops = [KvOp::put_at(
            &kv_ns,
            &format!("{WIDTH_PREFIX}{topic}"),
            json!({ "partitions": partitions, "at": now_ms(), "set": {} }),
            0,
        )];
        self.queen.kv(bearer, &ops).await.map(|_| ())
    }

    /// `topic` was deleted: so is what the last list said of it, and its width
    /// row.
    pub async fn forget(
        &self,
        bearer: Option<&str>,
        topic: &str,
        namespace: &str,
    ) -> Result<(), CallError> {
        let who = bearer.map(str::to_string);
        if let Some(last) = self
            .cache
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get_mut(&who)
        {
            Arc::make_mut(&mut last.snap).widths.remove(topic);
        }
        let kv_ns = kafka_kv_ns(namespace);
        let ops = [KvOp::Delete {
            ns: kv_ns,
            key: format!("{WIDTH_PREFIX}{topic}"),
        }];
        self.queen.kv(bearer, &ops).await.map(|_| ())
    }
}

pub fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// Kafka's rule: 1 to 249 of `[A-Za-z0-9._-]`, and not `.` or `..`.
pub fn valid_topic_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 249
        && name != "."
        && name != ".."
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn topic_names_follow_kafka() {
        assert!(valid_topic_name("orders.v1_x-2"));
        assert!(!valid_topic_name(""));
        assert!(!valid_topic_name(".."));
        assert!(!valid_topic_name("a/b"));
        assert!(!valid_topic_name(&"x".repeat(250)));
    }

    #[test]
    fn kafka_kv_ns_and_buckets_and_namespace_names() {
        assert_eq!(kafka_kv_ns(""), "queen-kafka");
        assert_eq!(kafka_kv_ns("billing"), "queen-kafka.billing");
        assert_eq!(kafka_kv_ns("kafka-7"), "queen-kafka.kafka-7");

        assert!(valid_namespace_name("billing"));
        assert!(valid_namespace_name("kafka-0"));
        assert!(valid_namespace_name("a_b-1"));
        assert!(!valid_namespace_name(""));
        assert!(!valid_namespace_name("queen"));
        assert!(!valid_namespace_name("queen-kafka"));
        assert!(!valid_namespace_name("bad.name"));
        assert!(!valid_namespace_name(&"a".repeat(53)));

        assert_eq!(bucket_of("anything", 0), 0);
        assert_eq!(bucket_of("anything", 1), 0);
        let b = bucket_of("orders", 32);
        assert!(b < 32);
        assert_eq!(bucket_of("orders", 32), b, "deterministic");
        let mut hit = std::collections::HashSet::new();
        for i in 0..64 {
            hit.insert(bucket_of(&format!("topic-{i}"), 32));
        }
        assert!(
            hit.len() >= 20,
            "sequential topic names should spread across 32 buckets, hit {}",
            hit.len()
        );
    }
}
