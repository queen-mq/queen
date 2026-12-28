//! The topics while the queue list lacks a part: those of the sub-clusters that
//! answered go on, and none of the others is taken for one that does not exist.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use kafka_protocol::messages::create_partitions_request::CreatePartitionsTopic;
use kafka_protocol::messages::create_topics_request::CreatableTopic;
use kafka_protocol::messages::fetch_request::{FetchPartition, FetchTopic};
use kafka_protocol::messages::metadata_request::MetadataRequestTopic;
use kafka_protocol::messages::{
    CreatePartitionsRequest, CreateTopicsRequest, DeleteTopicsRequest, FetchRequest,
    MetadataRequest, TopicName,
};
use kafka_protocol::protocol::StrBytes;
use serde_json::{json, Value};

use crate::conn::Conn;
use crate::core::{
    BoxFuture, Broker, ClusterView, FetchEntry, FetchRead, Holds, LocalAnswer, LocalRequest,
    LocalResponse, OrderedLocal, Permit, Queen, RawFetched, RawPush,
};
use crate::errors::*;
use crate::handlers::{admin, fetch, meta};
use crate::server::Ctx;

/// A broker of two sub-clusters. `orders` is in 0, `events` in 1.
struct Two {
    /// What the list answers, as the broker does.
    list: Mutex<(u16, Value)>,
    hangs: AtomicBool,
    calls: Mutex<Vec<String>>,
}

fn whole() -> (u16, Value) {
    let queues = json!([
        {"name": "orders", "partitions": 1, "subCluster": 0, "kafkaWidth": 4},
        {"name": "events", "partitions": 1, "subCluster": 1, "kafkaWidth": 6},
    ]);
    (
        200,
        json!({"queues": queues, "incomplete": false, "subClustersMissing": []}),
    )
}

/// Sub-cluster 1 does not answer.
fn partial() -> (u16, Value) {
    let queues = json!([{"name": "orders", "partitions": 1, "subCluster": 0, "kafkaWidth": 4}]);
    (
        200,
        json!({"queues": queues, "incomplete": true, "subClustersMissing": [1]}),
    )
}

impl Broker for Two {
    fn call(&self, req: LocalRequest) -> BoxFuture<'static, Result<LocalResponse, String>> {
        self.calls.lock().unwrap().push(req.path.clone());
        let list = req.path.starts_with("/api/v1/resources/queues?");
        let (status, body) = match req.path.as_str() {
            _ if list => {
                let (status, body) = self.list.lock().unwrap().clone();
                // The broker refuses a part to who does not say it will do.
                let refused = body["incomplete"] == true && !req.path.contains("partial=true");
                (if refused { 503 } else { status }, body)
            }
            "/api/v1/kv" => (
                200,
                json!({"results": [{"index": 0, "rows": [], "applied": true}]}),
            ),
            _ => (200, json!({"configured": true, "deleted": true})),
        };
        let hangs = list && self.hangs.load(SeqCst);
        Box::pin(async move {
            if hangs {
                std::future::pending::<()>().await;
            }
            Ok(LocalResponse {
                status,
                retry_after: None,
                body: body.to_string(),
            })
        })
    }

    fn push(&self, _: Option<String>, _: Vec<RawPush>, _: Option<Permit>) -> OrderedLocal {
        unreachable!("the tests do not produce")
    }

    fn fetch(
        &self,
        _: Option<String>,
        entries: Vec<FetchEntry>,
        _: i64,
        _: i64,
        _: Option<i64>,
    ) -> BoxFuture<'static, Result<LocalAnswer<FetchRead>, String>> {
        let empty = |_| RawFetched {
            records: Vec::new(),
            high_watermark: 0,
            log_start_offset: 0,
            error: None,
        };
        let read = FetchRead {
            parts: entries.into_iter().map(empty).collect(),
            hold: Holds::default(),
            throttle_ms: 0,
        };
        Box::pin(async move { Ok(LocalAnswer::Done(read)) })
    }

    fn cluster(&self) -> ClusterView {
        ClusterView::single(1, Some(1), Vec::new())
    }
}

fn door(list: (u16, Value)) -> (Arc<Two>, Arc<Ctx>) {
    let two = Arc::new(Two {
        list: Mutex::new(list),
        hangs: AtomicBool::new(false),
        calls: Mutex::default(),
    });
    let cfg = crate::config::Config {
        listen: "127.0.0.1:0".into(),
        advertised_host: "localhost".into(),
        advertised_port: 9092,
        default_partitions: 1,
        join_delay: Duration::from_millis(10),
        dedup_window_seconds: 0,
        auto_create: true,
        sasl_required: false,
        max_connections: 10,
        max_request_bytes: 1 << 20,
        buckets: 0,
    };
    let broker: Arc<dyn Broker> = two.clone();
    let queen = Queen::new(Arc::clone(&broker));
    let ctx = Arc::new(Ctx {
        topics: Arc::new(crate::topics::Topics::new(queen.clone(), 1, 0)),
        groups: crate::groups::Coordinator::new(cfg.join_delay),
        txns: crate::txn::Txns::new(queen.clone()),
        producer_ids: AtomicU64::new(0),
        indexed: crate::presence::Indexed::default(),
        frame_bytes: tokio::sync::Semaphore::new(1 << 20),
        logins: crate::handlers::sasl::Logins::default(),
        queen,
        broker,
        cfg,
    });
    (two, ctx)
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

fn topic(name: &'static str) -> TopicName {
    TopicName(StrBytes::from_static_str(name))
}

/// Each topic Metadata names: its error and how many partitions it has. `None`:
/// the connection ends. `names` empty: every topic.
async fn metadata(ctx: &Arc<Ctx>, names: &[&'static str]) -> Option<Vec<(String, i16, usize)>> {
    let of = |n: &&'static str| MetadataRequestTopic::default().with_name(Some(topic(n)));
    let asked = (!names.is_empty()).then(|| names.iter().map(of).collect());
    let req = MetadataRequest::default()
        .with_topics(asked)
        .with_allow_auto_topic_creation(true);
    let conn = conn();
    let call = meta::metadata(ctx, &conn, req, 9);
    let out = tokio::time::timeout(Duration::from_secs(30), call).await;
    let topics = out
        .expect("no request waits for a sub-cluster that hangs")?
        .topics;
    let row = |t: kafka_protocol::messages::metadata_response::MetadataResponseTopic| {
        let name = t.name.expect("a name").0.to_string();
        (name, t.error_code, t.partitions.len())
    };
    Some(topics.into_iter().map(row).collect())
}

fn row(name: &str, error: i16, partitions: usize) -> (String, i16, usize) {
    (name.into(), error, partitions)
}

fn creates(two: &Two) -> usize {
    let calls = two.calls.lock().unwrap();
    calls.iter().filter(|p| *p == "/api/v1/configure").count()
}

/// The topics of the sub-cluster that is down stay as they were, as Kafka names a
/// topic that is offline. One that nobody knows may be there: the client asks
/// again, and it is not created.
#[tokio::test]
async fn the_topics_go_on_while_a_sub_cluster_is_down() {
    let (two, ctx) = door(whole());
    let both = vec![row("events", NONE, 6), row("orders", NONE, 4)];
    assert_eq!(metadata(&ctx, &[]).await, Some(both.clone()));

    *two.list.lock().unwrap() = partial();
    ctx.topics.invalidate();
    let named = metadata(&ctx, &["orders", "events", "unknown"]).await;
    let unknown = row("unknown", LEADER_NOT_AVAILABLE, 0);
    let want = vec![row("orders", NONE, 4), row("events", NONE, 6), unknown];
    assert_eq!(named, Some(want));
    assert_eq!(metadata(&ctx, &[]).await, Some(both), "every topic");
    assert_eq!(creates(&two), 0, "nothing was created");

    let of = |name| {
        let part = FetchPartition::default().with_partition(0);
        FetchTopic::default()
            .with_topic(topic(name))
            .with_partitions(vec![part])
    };
    let req = FetchRequest::default().with_topics(vec![of("orders"), of("unknown")]);
    let (out, _hold) = fetch::fetch(&ctx, &conn(), req, 4).await;
    let error = |i: usize| out.responses[i].partitions[0].error_code;
    assert_eq!((error(0), error(1)), (NONE, NOT_LEADER_OR_FOLLOWER));

    let new = CreatableTopic::default()
        .with_name(topic("unknown"))
        .with_num_partitions(2);
    let req = CreateTopicsRequest::default().with_topics(vec![new]);
    let out = admin::create_topics(&ctx, &conn(), req, 5).await;
    assert_eq!(out.topics[0].error_code, REQUEST_TIMED_OUT);
    let more = CreatePartitionsTopic::default()
        .with_name(topic("unknown"))
        .with_count(3);
    let req = CreatePartitionsRequest::default().with_topics(vec![more]);
    let out = admin::create_partitions(&ctx, &conn(), req).await;
    assert_eq!(out.results[0].error_code, REQUEST_TIMED_OUT);
    assert_eq!(creates(&two), 0, "nothing was created");

    // It answers again: what nobody has is unknown, and is created on first use.
    *two.list.lock().unwrap() = whole();
    ctx.topics.invalidate();
    let named = metadata(&ctx, &["unknown"]).await;
    assert_eq!(named, Some(vec![row("unknown", NONE, 1)]));
    assert_eq!(creates(&two), 1);
}

/// A topic of a sub-cluster that answered is in no list while it is on its way
/// to another one. It stays, too, until a list is whole. One that was deleted
/// here does not.
#[tokio::test]
async fn a_topic_that_is_moving_stays() {
    let (two, ctx) = door(whole());
    let (events, orders) = (row("events", NONE, 6), row("orders", NONE, 4));
    let both = Some(vec![events, orders.clone()]);
    assert_eq!(metadata(&ctx, &[]).await, both);
    let none = json!({"queues": [], "incomplete": true, "subClustersMissing": [1]});
    *two.list.lock().unwrap() = (200, none);
    for _ in 0..2 {
        ctx.topics.invalidate();
        assert_eq!(metadata(&ctx, &[]).await, both);
    }
    let req = DeleteTopicsRequest::default().with_topic_names(vec![topic("events")]);
    let out = admin::delete_topics(&ctx, &conn(), req, 5).await;
    assert_eq!(out.responses[0].error_code, NONE);
    assert_eq!(metadata(&ctx, &[]).await, Some(vec![orders]));
}

/// A node that started while a sub-cluster was down cannot name every topic. An
/// answer without some of them reads as "those are deleted", so who asks for all
/// of them gets none, and asks again. A topic that is up is served by name.
#[tokio::test]
async fn every_topic_is_not_named_while_some_are_not_known() {
    let (two, ctx) = door(partial());
    let named = metadata(&ctx, &["orders", "events"]).await;
    let events = row("events", LEADER_NOT_AVAILABLE, 0);
    assert_eq!(named, Some(vec![row("orders", NONE, 4), events]));
    assert_eq!(metadata(&ctx, &[]).await, None);
    assert_eq!(creates(&two), 0, "nothing was created");
    // Nor when the list fails. A caller that may read no topic has none.
    for (status, want) in [(503, None), (403, Some(vec![]))] {
        let (_two, ctx) = door((status, json!({"error": "no"})));
        assert_eq!(metadata(&ctx, &[]).await, want, "{status}");
    }
}

/// A list that waits for a sub-cluster that hangs is made once, beside the
/// requests: they are served from the last one meanwhile.
#[tokio::test]
async fn no_request_waits_for_a_list_that_hangs() {
    let (two, ctx) = door(whole());
    assert!(metadata(&ctx, &["orders"]).await.is_some());
    two.hangs.store(true, SeqCst);
    two.calls.lock().unwrap().clear();
    ctx.topics.invalidate();
    for _ in 0..3 {
        let named = metadata(&ctx, &["orders", "events"]).await;
        let want = vec![row("orders", NONE, 4), row("events", NONE, 6)];
        assert_eq!(named, Some(want));
    }
    let lists = two.calls.lock().unwrap().len();
    assert_eq!(lists, 1, "one list under way");
}
