//! What a node says of a call while its copy of the tenant's catalog is old and
//! the home, which has no leader for a moment, does not let it read a new one.
//!
//! Group 0 is the tenant's home.

use std::fmt::Debug;

use super::super::cross_sim::{configure, place};
use super::given_names::{reads_the_list, router_with, Reached};
use super::restored_queues::{done, has_queue, listed};
use super::*;
use crate::rsm::facade::{KvReq, TimersReq, TxnReq};

/// What became of a call: its error, or its refusal.
type Outcome = Result<(), String>;

fn error(e: impl Debug) -> String {
    format!("{e:?}")
}

/// Whether `r` says that the call is to be sent again.
fn again(out: &Outcome) -> bool {
    matches!(out, Err(e) if e.contains("Retry"))
}

/// One call of each kind that must find all it names in one group. Each names
/// two things, and by the catalog as it is now both are in group 1.
async fn each_kind(r: &dyn Rsm) -> Vec<(&'static str, Outcome)> {
    let stream = sums_registered(r, "orders", "sums").await;
    let put = |ns: &str| json!({"op": "put", "ns": ns, "key": "k", "value": 1, "forever": true});
    let ops = vec![put("billing"), put("shop")];
    let kv = r.kv(ctx(), KvReq { ops }).await;
    let timer = |queue: &str| {
        json!({"op": "schedule", "queue": queue, "timerKey": "due", "txn": "due",
               "delayMs": 60_000, "payload": "e30="})
    };
    let timers = TimersReq {
        ops: vec![timer("orders"), timer("sums")],
        producer_sub: None,
    };
    let timers = r.timers_apply(ctx(), timers).await;
    let entries = json!({"entries": [{"queue": "orders"}, {"queue": "sums"}]});
    let changed = asked(r, "POST", "/api/v1/partitions/changed", &entries).await;
    // A step across groups cannot make a group forget its place.
    let body = json!({
        "operations": [{"type": "push", "items": [item("sums", "p0", 1)]}],
        "positions": [{"queue": "orders", "partition": "p0", "consumerGroup": "g",
                       "offset": null}],
    });
    let raw = body.to_string().into_bytes();
    let transaction = match r.transaction(ctx(), TxnReq { raw }).await {
        Ok(out) if out.committed => Ok(()),
        Ok(out) => Err(out.body),
        Err(e) => Err(error(e)),
    };
    vec![
        ("a stream's registration", stream.map(drop)),
        ("a KV call", kv.map(drop).map_err(error)),
        ("a timer call", timers.map(drop).map_err(error)),
        ("a read of what changed", changed.map(drop)),
        ("a transaction", transaction),
    ]
}

/// A node knows one of the two things that a call names, and has not heard of
/// the other one yet, which it then takes to be in the home. So it reads the
/// catalog again before it says that they are in two groups. When it cannot, it
/// does not know: the call is to be sent again. Until 2026-12-25 it was refused
/// for good (`cross_namespace`; Jepsen mv-streams-lz-kill, while two of the
/// home's three nodes were down). A transaction was refused by the old copy
/// even while the catalog could be read.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_call_is_refused_only_by_a_catalog_read_for_it() {
    let dir = scratch("unread-refused");
    let gs = open_groups(&dir, 50).await;
    grant_streams(&gs).await;
    let other = router_of(&gs);
    place(&other, "billing", 1).await;
    let home = Reached::of(&gs[0]);
    let unread = home.unread.clone();
    let r = router_with(&gs, 0, home);
    reads_the_list(&r).await;
    unread.store(true, Ordering::Relaxed);
    place(&other, "shop", 1).await;
    for queue in ["orders", "sums"] {
        configure(&other, queue, "billing").await;
    }
    push(&other, json!([item("orders", "p0", 1)]))
        .await
        .expect("push");
    // The home names the group of the one queue that `r` asks it for.
    done(&r, "GET", "/api/v1/status/queues/orders", Value::Null).await;

    let mut outcomes = each_kind(&r).await;
    outcomes.retain(|(_, out)| !again(out));
    assert_eq!(outcomes, [], "not to be sent again");

    unread.store(false, Ordering::Relaxed);
    let mut outcomes = each_kind(&r).await;
    outcomes.retain(|(_, out)| out.is_err());
    assert_eq!(outcomes, [], "refused");
    drop((r, other));
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// Where a namespace is, for one who asks and for a change that goes there:
/// not by an old copy either. Until 2026-12-25 a node that could not read the
/// catalog said of a namespace of group 1 that none had placed it, and that it
/// was in the home. An alias was then written in the home only, not in the
/// namespace's own group; and the topics of a Kafka bucket that is in group 2
/// were to be found in the home.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_namespace_is_not_looked_for_where_an_old_catalog_says() {
    let dir = scratch("unread-place");
    let gs = open_groups(&dir, 50).await;
    let other = router_of(&gs);
    let home = Reached::of(&gs[0]);
    let unread = home.unread.clone();
    let r = router_with(&gs, 0, home);
    reads_the_list(&r).await;
    unread.store(true, Ordering::Relaxed);
    place(&other, "shop", 1).await;
    place(&other, "kafka-1", 2).await;

    let aliases = json!({"kv": ["prices"]});
    let what_it_says = || async {
        let shop = "/api/v1/namespaces/shop";
        let said = asked(&r, "GET", shop, &Value::Null).await;
        let put = asked(&r, "PUT", "/api/v1/namespaces/shop/aliases", &aliases).await;
        let bucket = r.ensure_kafka_bucket(TENANT, 1).await;
        (said, put, bucket)
    };
    let (said, put, bucket) = what_it_says().await;
    let mut outcomes = vec![
        ("where it is", said.map(|v| v.to_string())),
        ("an alias", put.map(|v| v.to_string())),
        ("a bucket", bucket.map(error).map_err(error)),
    ];
    outcomes.retain(|(_, out)| !again(&out.clone().map(drop)));
    assert_eq!(outcomes, [], "not to be sent again");
    assert_eq!(listed(&gs[0]), [""; 0], "and nothing is written");

    unread.store(false, Ordering::Relaxed);
    let (said, put, bucket) = what_it_says().await;
    let said = said.expect("where it is");
    assert_eq!(
        (&said["group"], &said["declared"]),
        (&json!(1), &json!(true))
    );
    put.expect("an alias");
    for g in [0, 1] {
        assert_eq!(listed(&gs[g]), ["alias/kv/prices in shop"], "group {g}");
    }
    let bucket = bucket.expect("a bucket's place");
    assert_eq!(bucket, Some(("kafka-1".to_string(), 2)));
    drop((r, other));
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A namespace came back to the home, and a node that has not heard of it asks
/// the home to list the namespace's new queue as one that lives elsewhere. The
/// home says no, as it lives there. So the node reads the catalog and makes the
/// queue in the home; when it cannot, the configure is to be sent again. Until
/// 2026-12-25 the home's no was then the answer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_queue_of_a_namespace_that_came_home_is_not_refused() {
    let dir = scratch("unread-home");
    let gs = open_groups(&dir, 50).await;
    let other = router_of(&gs);
    place(&other, "billing", 1).await;
    let home = Reached::of(&gs[0]);
    let unread = home.unread.clone();
    let r = router_with(&gs, 0, home);
    reads_the_list(&r).await;
    unread.store(true, Ordering::Relaxed);
    moves(&gs, "m-home", 1, 0).await;

    let body = json!({"queue": "orders", "namespace": "billing"});
    let out = asked(&r, "POST", "/api/v1/configure", &body).await;
    assert!(again(&out.clone().map(drop)), "{out:?}");
    unread.store(false, Ordering::Relaxed);
    let out = asked(&r, "POST", "/api/v1/configure", &body).await;
    out.expect("a configure");
    let has: Vec<bool> = gs.iter().map(|g| has_queue(g, "orders")).collect();
    assert_eq!(has, [true, false, false]);
    drop((r, other));
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// Two nodes place one bucket of Kafka topics at the same time, each in another
/// group. The home takes the other node's, and has no leader when this one asks
/// where the bucket is then. Until 2026-12-25 it went by the list from before:
/// the bucket's topics were to be found in the home, where they are not.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bucket_that_another_node_placed_first_is_not_looked_for_in_the_home() {
    let dir = scratch("unread-bucket");
    let gs = open_groups(&dir, 50).await;
    let other = Arc::new(router_of(&gs));
    let home = Reached::of(&gs[0]);
    let unread = home.unread.clone();
    let r = {
        let (other, unread) = (other.clone(), unread.clone());
        let home = home.changing(move |home, cx, op| {
            let (other, unread) = (other.clone(), unread.clone());
            Box::pin(async move {
                place(&*other, "kafka-1", 2).await;
                let out = home.catalog_change(cx, op).await;
                unread.store(true, Ordering::Relaxed);
                out
            })
        });
        router_with(&gs, 0, home)
    };
    let bucket = r.ensure_kafka_bucket(TENANT, 1).await;
    assert!(unread.load(Ordering::Relaxed), "this node placed it too");
    assert!(again(&bucket.map(drop).map_err(error)));

    unread.store(false, Ordering::Relaxed);
    let bucket = r.ensure_kafka_bucket(TENANT, 1).await;
    let bucket = bucket.expect("a bucket's place");
    assert_eq!(bucket, Some(("kafka-1".to_string(), 2)));
    drop((r, other));
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}
