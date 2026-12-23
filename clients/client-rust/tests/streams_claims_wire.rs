//! A stream's runner and the 404s of the claim routes (broker 2.7).
//!
//! A broker without the routes names them missing, and the runner keeps the
//! idle flush it had before claims. Any other 404 is about the query, and
//! passes: the broker does not find it now, as while its namespace moves to
//! another sub-cluster.
//!
//! These run against [`support::FakeBroker`] and need no stack.

mod support;

use std::collections::BTreeMap;
use std::sync::Mutex;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use queen_mq::streams::{RunOptions, Stream, StreamHandle};
use queen_mq::{Config, Queen};
use serde_json::{json, Value};
use support::{FakeBroker, Hit, Reply};

const SWEEP: &str = "/streams/v1/state/partitions";
const CLAIM: &str = "/streams/v1/claim";
const CYCLE: &str = "/streams/v1/cycle";

/// One message of partition `p1` (id 7), long past, as a pop answers it.
const ONE_MESSAGE: &str = concat!(
    r#"{"success":true,"queue":"src","partition":"p1","partitionId":"7","leaseId":"L1","consumerGroup":"streams.s","messages":["#,
    r#"{"id":"0198f0aa-0000-7000-8000-000000000001","transactionId":"t-1","traceId":null,"data":{"n":1},"producerSub":null,"#,
    r#""createdAt":"2026-11-12T10:00:00.000Z","partitionId":"7","partition":"p1","leaseId":"L1","consumerGroup":"streams.s","deliveryAttempt":1,"offset":41}"#,
    r#"],"partitionsClaimed":1}"#
);

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("a clock after 1970")
        .as_millis() as i64
}

/// A broker that runs one stream and keeps its state, all of it in partition
/// `p1`. It answers each of `pops` once, and then nothing. `missing` may
/// answer the `n`-th call (from 0) of a claim route in its place.
async fn stream_broker(
    state: BTreeMap<String, Value>,
    pops: Vec<&'static str>,
    missing: impl Fn(&str, usize) -> Option<Reply> + Send + Sync + 'static,
) -> FakeBroker {
    let state = Mutex::new(state);
    let pops = Mutex::new(pops);
    let calls = Mutex::new(BTreeMap::<String, usize>::new());
    FakeBroker::start_with(move |_, hit| {
        let route = hit.route();
        if route == SWEEP || route == CLAIM {
            let mut calls = calls.lock().unwrap();
            let n = calls.entry(route.to_string()).or_insert(0);
            *n += 1;
            if let Some(reply) = missing(route, *n - 1) {
                return reply;
            }
        }
        let answer = match route {
            "/streams/v1/queries" => json!({"success": true, "query_id": "q-1", "fresh": true}),
            SWEEP if state.lock().unwrap().is_empty() => json!({"success": true, "partitions": []}),
            SWEEP => json!({
                "success": true,
                "partitions": [{"partition_id": "7", "partition": "p1", "queue": "src"}],
            }),
            CLAIM => json!({
                "success": true, "lease_id": "claim-lease", "lease_seconds": 30, "now_ms": now_ms(),
                "partitions": [{"partition_id": "7", "partition": "p1", "status": "claimed"}],
            }),
            "/streams/v1/state/get" => {
                let mut rows = Vec::new();
                for (key, value) in state.lock().unwrap().iter() {
                    rows.push(json!({"key": key, "value": value}));
                }
                json!({"success": true, "rows": rows})
            }
            CYCLE => {
                let body = hit.json();
                let mut state = state.lock().unwrap();
                for op in body["state_ops"].as_array().into_iter().flatten() {
                    let key = op["key"].as_str().unwrap_or_default().to_string();
                    if op["type"] == "delete" {
                        state.remove(&key);
                    } else {
                        state.insert(key, op["value"].clone());
                    }
                }
                json!({"success": true})
            }
            r if r.starts_with("/api/v1/pop") => {
                let next = pops.lock().unwrap().pop();
                return match next {
                    Some(body) => Reply::ok(body),
                    None => Reply::status(204),
                };
            }
            _ => return Reply::status(404),
        };
        Reply::ok(answer.to_string())
    })
    .await
}

fn client(broker: &FakeBroker) -> Queen {
    Queen::connect(Config::new(broker.url()).retry_attempts(1)).expect("fake broker url")
}

fn hits_to(broker: &FakeBroker, route: &str) -> Vec<Hit> {
    let mut hits = broker.hits();
    hits.retain(|h| h.route() == route);
    hits
}

/// Sessions with a gap of 3 s, looked at every 100 ms, counted into `out`.
async fn run_sessions(queen: &Queen) -> StreamHandle {
    Stream::from(queen.queue("src"))
        .window_session(3)
        .idle_flush_ms(100)
        .aggregate_count("count")
        .to(queen.queue("out"))
        .run(
            queen,
            RunOptions::new("s").max_wait(Duration::from_millis(50)),
        )
        .await
        .expect("run")
}

/// The first cycle that `wanted` takes, within 20 s.
async fn cycle_where(broker: &FakeBroker, wanted: impl Fn(&Value) -> bool) -> Value {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        for hit in hits_to(broker, CYCLE) {
            let cycle = hit.json();
            if wanted(&cycle) {
                return cycle;
            }
        }
        assert!(Instant::now() < deadline, "the window never closed");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// A runner before this one left a session open, and no message comes. The
/// broker does not find the query on the first two sweeps and claims. Until
/// 2026-12-23 one such answer was taken for a broker without the routes:
/// claims off for good, and the session never closed.
#[tokio::test]
async fn a_404_for_the_query_is_asked_again_and_the_claims_stay_on() {
    let last = now_ms() - 10_000;
    let open = json!({"acc": {"count": 2}, "sessionStart": last, "lastEventTime": last});
    let state = BTreeMap::from([("sess:3\u{1f}open\u{1f}p1".to_string(), open)]);
    let broker = stream_broker(state, Vec::new(), |_, n| {
        (n < 2).then(|| Reply::json(404, r#"{"error":"not found"}"#))
    })
    .await;
    let queen = client(&broker);
    let handle = run_sessions(&queen).await;
    let close = cycle_where(&broker, |_| true).await;
    let errors = handle.metrics().errors;
    handle.stop().await.expect("stop");

    assert_eq!(close["ack"]["leaseId"], "claim-lease", "{close}");
    assert_eq!(close["ack"]["count"], 0, "{close}");
    assert_eq!(close["push_items"][0]["payload"]["count"], 2.0, "{close}");
    let sweeps = hits_to(&broker, SWEEP);
    assert_eq!(sweeps.len(), 3, "asked again until it was answered");
    for sweep in sweeps {
        let body = sweep.json();
        assert!(body["untouched_for_ms"].is_null(), "not all: {body}");
    }
    assert_eq!(hits_to(&broker, CLAIM).len(), 3);
    assert_eq!(errors, 4, "each 404 is counted");
}

/// What every broker since 1.0 answers on a route it does not have: claims go
/// off at the first call, with no error, and the flush of recent partitions
/// closes the session, in a cycle without an ack.
#[tokio::test]
async fn a_broker_without_the_claim_routes_gets_the_idle_flush_of_before() {
    let broker = stream_broker(BTreeMap::new(), vec![ONE_MESSAGE], |route, _| {
        let missing = json!({"error": "not found", "code": "no_such_route", "path": route});
        Some(Reply::json(404, missing.to_string()))
    })
    .await;
    let queen = client(&broker);
    let handle = run_sessions(&queen).await;
    let close = cycle_where(&broker, |c| c["ack"].is_null()).await;
    let errors = handle.metrics().errors;
    handle.stop().await.expect("stop");

    assert_eq!(close["push_items"][0]["payload"]["count"], 1.0, "{close}");
    assert_eq!(hits_to(&broker, SWEEP).len(), 1, "asked once");
    assert_eq!(hits_to(&broker, CLAIM).len(), 0);
    assert_eq!(errors, 0, "an older broker is not an error");
}
