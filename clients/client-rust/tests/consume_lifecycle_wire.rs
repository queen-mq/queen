//! consume() and consume_batch() own what they start:
//!
//! - a handler that panics fails its message like one that returned an error:
//!   the message is nacked and the consumer goes on;
//! - nothing they spawn outlives them: dropping the consume future (a timeout,
//!   the losing branch of a `select!`, an aborted parent task) stops their
//!   workers and the workers' lease renewals;
//! - a lease renewal stops once the broker says the lease is gone.
//!
//! Driven against the fake broker, so every request the client sends after it
//! should have stopped is counted.

mod support;

use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use queen_mq::{Config, ConsumeSummary, Queen, QueueBuilder, StopReason};
use serde_json::json;
use support::{FakeBroker, Hit, Reply};

/// Every pop answers one message under lease `L1`; acks succeed and extends
/// answer `extend`.
async fn broker_extending_with(extend: &'static str) -> FakeBroker {
    FakeBroker::start_with(move |_, h: &Hit| {
        if h.route().ends_with("/extend") {
            Reply::ok(extend)
        } else if h.route().starts_with("/api/v1/ack") {
            Reply::ok(
                r#"[{"index":0,"transactionId":"t","success":true,"error":null,"leaseReleased":true,"dlq":false,"noop":false}]"#,
            )
        } else {
            Reply::ok(
                json!({"messages":[{"id":"m","transactionId":"t","partitionId":"p","partition":"Default",
                    "leaseId":"L1","consumerGroup":"g","createdAt":"2026-12-02T10:00:00Z","data":{}}]})
                .to_string(),
            )
        }
    })
    .await
}

async fn broker() -> FakeBroker {
    broker_extending_with(r#"{"leaseId":"L1","success":true,"renewed":1}"#).await
}

fn consumer(client: &Queen) -> QueueBuilder {
    client.queue("orders").group("g").wait(false)
}

async fn panic_now() -> Result<(), String> {
    panic!("the handler panicked")
}

/// The requests the consumer sent to `route` (a suffix) after `t`.
fn sent_after(broker: &FakeBroker, t: Instant, route: &str) -> Vec<Hit> {
    broker
        .hits()
        .into_iter()
        .filter(|h| h.at > t && h.route().ends_with(route))
        .collect()
}

#[tokio::test]
async fn a_handler_panic_is_nacked_and_the_consumer_goes_on() {
    let broker = broker().await;
    let client = Queen::connect(Config::new(broker.url())).unwrap();
    let first = AtomicBool::new(true);
    let summary = consumer(&client)
        .limit(3)
        .consume(move |_| {
            let panics = first.swap(false, Ordering::SeqCst);
            async move {
                if panics {
                    panic!("the first call panicked");
                }
                Ok::<(), String>(())
            }
        })
        .await
        .expect("a handler panic fails its message, not the consumer");
    assert_eq!(
        (summary.processed, summary.acked, summary.nacked),
        (3, 2, 1),
        "the panicking message is nacked and the next two are handled"
    );
    assert_eq!(summary.stopped_by, StopReason::Limit);

    let nack = broker
        .hits()
        .into_iter()
        .map(|h| h.json())
        .find(|b| b["status"] == "failed")
        .expect("no nack was sent for the message whose handler panicked");
    assert_eq!(
        nack["error"], "handler panicked: the first call panicked",
        "the nack carries the panic's text, which the DLQ row records"
    );
}

#[tokio::test]
async fn a_handler_panic_in_consume_batch_nacks_the_batch() {
    let broker = broker().await;
    let client = Queen::connect(Config::new(broker.url())).unwrap();
    let first = AtomicBool::new(true);
    let summary = consumer(&client)
        .limit(2)
        .consume_batch(move |_| {
            let panics = first.swap(false, Ordering::SeqCst);
            async move {
                if panics {
                    panic!("the first batch panicked");
                }
                Ok::<(), String>(())
            }
        })
        .await
        .expect("a handler panic fails its batch, not the consumer");
    assert_eq!(
        (summary.processed, summary.acked, summary.nacked),
        (2, 1, 1)
    );

    let nack = broker
        .hits()
        .into_iter()
        .map(|h| h.json())
        .find(|b| b["acknowledgments"][0]["status"] == "failed")
        .expect("no nack was sent for the batch whose handler panicked");
    assert_eq!(
        nack["acknowledgments"][0]["error"],
        "handler panicked: the first batch panicked"
    );
}

/// The report's first case: with `renew_lease`, a handler panic left the
/// renewal running for the life of the process, and the claim was never
/// redelivered. Extends of `L1` in 500 ms (five renewal intervals), after
/// 100 ms of grace for an extend that was already on the wire when the
/// consume returned.
async fn extends_after(
    broker: &FakeBroker,
    consuming: impl Future<Output = queen_mq::Result<ConsumeSummary>>,
) -> usize {
    let out = consuming.await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    let from = Instant::now();
    tokio::time::sleep(Duration::from_millis(500)).await;
    let extends = sent_after(broker, from, "/extend").len();
    let summary = out.expect("a handler panic fails its message, not the consumer");
    assert_eq!(summary.nacked, 1);
    extends
}

#[tokio::test]
async fn a_panic_in_consume_leaves_no_lease_renewal_running() {
    let broker = broker().await;
    let client = Queen::connect(Config::new(broker.url())).unwrap();
    let q = consumer(&client)
        .limit(1)
        .renew_lease(Duration::from_millis(100));
    let extends = extends_after(&broker, q.consume(|_| panic_now())).await;
    assert_eq!(
        extends, 0,
        "consume() has returned, yet lease L1 was extended {extends} times in 500 ms"
    );
}

#[tokio::test]
async fn a_panic_in_consume_batch_leaves_no_lease_renewal_running() {
    let broker = broker().await;
    let client = Queen::connect(Config::new(broker.url())).unwrap();
    let q = consumer(&client)
        .limit(1)
        .renew_lease(Duration::from_millis(100));
    let extends = extends_after(&broker, q.consume_batch(|_| panic_now())).await;
    assert_eq!(
        extends, 0,
        "consume_batch() has returned, yet lease L1 was extended {extends} times in 500 ms"
    );
}

/// Drive `consuming` until the handler has been called `calls` times, then
/// drop it, the way the losing branch of a `select!` is dropped.
async fn drop_after(consuming: impl Future, calls: &AtomicUsize, times: usize) {
    let handled = async {
        while calls.load(Ordering::SeqCst) < times {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::select! {
        _ = consuming => panic!("nothing stops this consumer by itself"),
        _ = tokio::time::timeout(Duration::from_secs(5), handled) => {}
    }
    assert!(
        calls.load(Ordering::SeqCst) >= times,
        "the handler did not run {times} times in 5 s, so this proves nothing"
    );
}

/// What a consumer whose future is gone still does: requests sent and handler
/// calls in 500 ms, after 200 ms of grace for a request that was already on
/// the wire when it stopped.
async fn still_running(broker: &FakeBroker, calls: &AtomicUsize) -> (usize, usize) {
    tokio::time::sleep(Duration::from_millis(200)).await;
    let (sent, handled) = (broker.hit_count(), calls.load(Ordering::SeqCst));
    tokio::time::sleep(Duration::from_millis(500)).await;
    (
        broker.hit_count() - sent,
        calls.load(Ordering::SeqCst) - handled,
    )
}

#[tokio::test]
async fn dropping_the_consume_future_stops_its_workers() {
    let broker = broker().await;
    let client = Queen::connect(Config::new(broker.url())).unwrap();
    let q = consumer(&client).concurrency(2);
    let calls = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&calls);
    let consuming = q.consume(move |_| {
        let counted = Arc::clone(&counted);
        async move {
            counted.fetch_add(1, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(20)).await;
            Ok::<(), String>(())
        }
    });
    drop_after(consuming, &calls, 2).await;
    drop(q);
    drop(client);

    let (requests, handled) = still_running(&broker, &calls).await;
    assert_eq!(
        (requests, handled),
        (0, 0),
        "the consume() future and the client are gone, yet in 500 ms its workers sent {requests} \
         requests and ran the handler {handled} times"
    );
}

#[tokio::test]
async fn dropping_the_consume_batch_future_stops_its_workers() {
    let broker = broker().await;
    let client = Queen::connect(Config::new(broker.url())).unwrap();
    let q = consumer(&client).concurrency(2);
    let calls = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&calls);
    let consuming = q.consume_batch(move |_| {
        let counted = Arc::clone(&counted);
        async move {
            counted.fetch_add(1, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(20)).await;
            Ok::<(), String>(())
        }
    });
    drop_after(consuming, &calls, 2).await;
    drop(q);
    drop(client);

    let (requests, handled) = still_running(&broker, &calls).await;
    assert_eq!(
        (requests, handled),
        (0, 0),
        "the consume_batch() future and the client are gone, yet in 500 ms its workers sent \
         {requests} requests and ran the handler {handled} times"
    );
}

/// A worker aborted in the middle of a handler takes its lease renewal with
/// it. Aborting the worker alone is not enough: the renewal is its own task.
#[tokio::test]
async fn dropping_the_consume_future_mid_handler_stops_its_lease_renewal() {
    let broker = broker().await;
    let client = Queen::connect(Config::new(broker.url())).unwrap();
    let q = consumer(&client).renew_lease(Duration::from_millis(100));
    let calls = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&calls);
    let consuming = q.consume(move |_| {
        counted.fetch_add(1, Ordering::SeqCst);
        // A handler that never finishes: the claim is renewed until the end.
        std::future::pending::<Result<(), String>>()
    });
    drop_after(consuming, &calls, 1).await;
    drop(q);
    drop(client);

    let (requests, _) = still_running(&broker, &calls).await;
    assert_eq!(
        requests, 0,
        "the consume() future is gone, yet lease L1 was still being extended ({requests} \
         requests in 500 ms): its messages would not come back until the process exits"
    );
}

/// A lease the broker no longer has (expired, or released by an ack or nack)
/// cannot be renewed: one refusal ends the renewal, in both answer shapes.
#[tokio::test]
async fn a_lease_renewal_stops_when_the_broker_says_the_lease_is_gone() {
    for refusal in [
        r#"{"leaseId":"L1","success":false,"renewed":0}"#,
        r#"[{"index":0,"leaseId":"L1","success":false,"error":"lease not found"}]"#,
    ] {
        let broker = broker_extending_with(refusal).await;
        let client = Queen::connect(Config::new(broker.url())).unwrap();
        let started = Instant::now();
        consumer(&client)
            .limit(1)
            .renew_lease(Duration::from_millis(100))
            .consume(|_| async {
                tokio::time::sleep(Duration::from_millis(650)).await;
                Ok::<(), String>(())
            })
            .await
            .expect("the handler succeeded");
        let extends = sent_after(&broker, started, "/extend").len();
        assert_eq!(
            extends, 1,
            "the broker answered {refusal}, yet the renewal asked {extends} times in 650 ms"
        );
    }
}

/// An error whose `Display` panics. Its text is taken after the handler has
/// returned, outside the catch around the handler, so this is a panic that
/// still ends a worker's task.
struct DisplayPanics;

impl std::fmt::Display for DisplayPanics {
    fn fmt(&self, _: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        panic!("the error's Display panicked")
    }
}

/// A worker that ends in a panic stops the others: consume() returns it at
/// once, not when the other workers happen to stop.
#[tokio::test]
async fn a_panic_outside_the_handler_stops_every_worker() {
    let broker = broker().await;
    let client = Queen::connect(Config::new(broker.url())).unwrap();
    let first = AtomicBool::new(true);
    let q = consumer(&client).concurrency(2);
    let consuming = q.consume(move |_| {
        let fails = first.swap(false, Ordering::SeqCst);
        async move {
            tokio::time::sleep(Duration::from_millis(10)).await;
            if fails {
                Err(DisplayPanics)
            } else {
                Ok(())
            }
        }
    });
    let out = tokio::time::timeout(Duration::from_secs(2), consuming)
        .await
        .expect("one worker panicked, yet consume() ran on with the other for 2 s");
    let err = out.expect_err("the worker's panic is the consumer's error");
    assert!(err.to_string().contains("panicked"), "{err}");
}
