//! `completedRetentionSeconds` waits for the queues that read a queue: a
//! message leaves once every link to it is gone, also a link that a reading of
//! history (`start: "all"`) wrote long after the message.
//!
//! Until 2026-12-31 the source went by the stamps of the links alone. A link of
//! a reading has the time it was written at, so the source took its message for
//! as young, and removed it before anybody had read it through the reader.

use super::history_once::{config, half_read, say};
use super::*;
use crate::rsm::effect::{Effect, RouteCfg};
use crate::rsm::store::TypedReads;

const TENANT: &str = crate::config::DEFAULT_TENANT;

/// Longer than the second of slack a reader's own links are given.
const PAST_SLACK: Duration = Duration::from_millis(1_200);

/// A node that judges its partitions every 20 ms, not every 5 s.
async fn open(tag: &str) -> (RaftFacade, PathBuf) {
    let dir = scratch(tag);
    let facade = crate::rsm::tests::rowless::open(&dir);
    reads_version_8(&facade).await;
    (facade, dir)
}

async fn set(facade: &RaftFacade, queue: &str, options: Value) {
    let (status, out) = configure(facade, json!({"queue": queue, "options": options})).await;
    assert_eq!(status, 200, "{queue}: {out}");
    assert_ne!(out["catchingUp"], true, "{queue}: {out}");
}

/// Consumed messages leave after a second.
fn keeps_a_second() -> Value {
    json!({"dedupWindowSeconds": 0, "retentionEnabled": true, "completedRetentionSeconds": 1})
}

/// The youngest stamp this node has applied.
fn youngest(facade: &RaftFacade) -> i64 {
    facade.applied_stamps_for_test().1
}

/// The stamp before which `queue` lets go of its consumed messages, ten
/// seconds from now.
fn lets_go_before(facade: &RaftFacade, queue: &str) -> i64 {
    let now = youngest(facade) + 10_000_000;
    facade
        .retention_cutoffs_for_test(TENANT, queue, now)
        .and_then(|c| c.log_cut())
        .expect("completed retention")
}

/// `(log_start, the oldest live stamp)` of `queue`'s one partition.
fn kept(facade: &RaftFacade, queue: &str) -> (u64, Option<i64>) {
    facade.with_store_for_test(|r| {
        let pid = r.pid_of(TENANT, queue, "p0").unwrap().expect("a partition");
        let p = r.partition(pid).unwrap().expect("its row");
        Ok((p.log_start, p.oldest_live_at_us))
    })
}

async fn until(what: &str, mut is: impl FnMut() -> bool) {
    let end = std::time::Instant::now() + Duration::from_secs(30);
    while !is() {
        assert!(std::time::Instant::now() < end, "never: {what}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// The whole of it: messages consumed at the source, then a queue that reads
/// them from the beginning, and nobody reads that one for a while.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_message_read_as_history_is_there_until_it_is_consumed() {
    let (facade, _dir) = open("held-e2e").await;
    set(&facade, "he-src", json!({"dedupWindowSeconds": 0})).await;
    say(&facade, "he-src", 0..3).await;
    assert_eq!(drain(&facade, "he-src").await.len(), 3);
    tokio::time::sleep(PAST_SLACK).await;
    set(&facade, "he-rd", json!({"from": "he-src", "start": "all"})).await;
    set(&facade, "he-src", keeps_a_second()).await;

    // Several rounds of retention.
    tokio::time::sleep(Duration::from_secs(4)).await;
    assert_eq!(kept(&facade, "he-src").0, 0, "removed before it was read");
    let got = drain(&facade, "he-rd").await;
    assert_eq!(got.len(), 3, "{got:?}");

    // The hold ends with the links.
    until("the source lets go", || kept(&facade, "he-src").0 == 3).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn everything_is_held_while_history_is_read() {
    let (facade, _dir) = open("held-reading").await;
    set(&facade, "hr-src", keeps_a_second()).await;
    let before = youngest(&facade);
    say(&facade, "hr-src", 0..3).await;
    assert!(lets_go_before(&facade, "hr-src") > youngest(&facade));
    // It has got to the second message, and has linked none of the others.
    half_read(&facade, "hr-src", "hr-rd", 1).await;
    assert!(lets_go_before(&facade, "hr-src") <= before);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_link_from_history_holds_a_message_older_than_itself() {
    let (facade, _dir) = open("held-links").await;
    set(&facade, "hl-src", keeps_a_second()).await;
    let before = youngest(&facade);
    say(&facade, "hl-src", 0..3).await;
    tokio::time::sleep(PAST_SLACK).await;
    set(&facade, "hl-rd", json!({"from": "hl-src", "start": "all"})).await;
    assert!(lets_go_before(&facade, "hl-src") <= before);
    // A live link after them does not end the hold, and holds by its own age
    // once they are gone.
    tokio::time::sleep(PAST_SLACK).await;
    say(&facade, "hl-src", 3..4).await;
    let live = youngest(&facade);
    assert!(lets_go_before(&facade, "hl-src") <= before);
    // It keeps what its source keeps.
    assert_eq!(drain(&facade, "hl-rd").await.len(), 4);
    until("the reader is empty", || kept(&facade, "hl-rd").1.is_none()).await;
    until("the hold ends", || lets_go_before(&facade, "hl-src") > live).await;
}

/// `r1` reads `src` and `r2` reads `r1`. A link in `r2` names the message in
/// `src`, and `r1`, done with its own, keeps it for `r2`.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_readers_reader_holds_the_first_queues_messages() {
    let (facade, _dir) = open("held-chain").await;
    set(&facade, "hc-src", json!({"dedupWindowSeconds": 0})).await;
    say(&facade, "hc-src", 0..3).await;
    assert_eq!(drain(&facade, "hc-src").await.len(), 3);
    tokio::time::sleep(PAST_SLACK).await;
    for (reader, from) in [("hc-r1", "hc-src"), ("hc-r2", "hc-r1")] {
        set(&facade, reader, json!({"from": from, "start": "all"})).await;
    }
    set(&facade, "hc-src", keeps_a_second()).await;
    // A change of a queue's settings reaches its readers, and theirs only
    // with the next change of the reader.
    set(&facade, "hc-r1", json!({})).await;
    assert_eq!(drain(&facade, "hc-r1").await.len(), 3);
    tokio::time::sleep(Duration::from_secs(4)).await;
    assert_eq!(kept(&facade, "hc-src").0, 0, "r2 has not read them");
    assert_eq!(drain(&facade, "hc-r2").await.len(), 3);
    until("the source lets go", || kept(&facade, "hc-src").0 == 3).await;
}

/// A floor read a moment ago is used again only for what it knew.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_floor_just_read_does_not_let_newer_links_down() {
    let (facade, _dir) = open("held-cached").await;
    set(&facade, "hf-src", keeps_a_second()).await;
    let first = youngest(&facade);
    say(&facade, "hf-src", 0..1).await;
    set(&facade, "hf-live", json!({"from": "hf-src"})).await;
    tokio::time::sleep(PAST_SLACK).await;

    // Read with nothing in the reader; then a message comes.
    assert!(lets_go_before(&facade, "hf-src") > first);
    say(&facade, "hf-src", 1..2).await;
    assert!(
        lets_go_before(&facade, "hf-src") <= youngest(&facade),
        "a message pushed since"
    );

    // Then a queue that reads from the beginning.
    set(&facade, "hf-all", json!({"from": "hf-src", "start": "all"})).await;
    assert!(
        lets_go_before(&facade, "hf-src") <= first,
        "a reader made since"
    );
}

/// The same for a link of a transaction, which can name a message of any age.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_floor_just_read_knows_no_later_link_of_a_transaction() {
    let (facade, _dir) = open("held-cached-link").await;
    set(&facade, "ht-src", keeps_a_second()).await;
    set(&facade, "ht-to", keeps_a_second()).await;
    let before = youngest(&facade);
    say(&facade, "ht-src", 0..2).await;
    let options = PopOptions {
        max_parts: 1,
        ..Default::default()
    };
    let p = pop(&facade, "ht-src", None, options).await.expect("a pop");
    let got = messages(&p);
    assert_eq!(got.len(), 2, "{got:?}");
    let link = |m: &Value| {
        json!({"operations": [{"type": "link", "queue": "ht-to", "partition": "p0", "from": {
            "partitionId": m["partitionId"], "offset": m["offset"],
            "transactionId": m["transactionId"]}}]})
    };
    assert_eq!(txn(&facade, link(&got[0])).await["success"], true);
    assert!(lets_go_before(&facade, "ht-src") <= before);
    assert_eq!(drain(&facade, "ht-to").await.len(), 1);
    until("its link is gone", || kept(&facade, "ht-to").1.is_none()).await;
    until("the hold ends", || {
        lets_go_before(&facade, "ht-src") > youngest(&facade) - 9_000_000
    })
    .await;
    assert_eq!(txn(&facade, link(&got[1])).await["success"], true);
    assert!(lets_go_before(&facade, "ht-src") <= before);
}

/// What the scanner found in a snapshot from before a reading of history says
/// nothing of what that reading has linked since.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_proposal_from_before_a_reading_is_dropped() {
    use crate::rsm::retention_scan::{still_good, Proposal, ScanShared};
    let (facade, _dir) = open("held-proposal").await;
    set(&facade, "hp-src", keeps_a_second()).await;
    set(&facade, "hp-live", json!({"from": "hp-src"})).await;
    say(&facade, "hp-src", 0..3).await;
    let applied = || facade.applied_stamps_for_test().0;
    let good = |as_of_us: i64| {
        facade.with_store_for_test(|r| {
            let pid = r.pid_of(TENANT, "hp-src", "p0").unwrap().expect("p0");
            let found = Proposal::Watermark {
                pid,
                log_start: 3,
                txns_start: 0,
                rows: None,
            };
            let scan = ScanShared::new(&crate::rsm::maintenance::Config::default());
            let ov = crate::rsm::planner::Overlay::new(0, 0);
            let good = still_good(r, &ov, &scan, vec![(as_of_us, found)])?;
            Ok(good.len())
        })
    };
    let before = applied();
    assert_eq!(good(before), 1, "a live reader");
    set(&facade, "hp-all", json!({"from": "hp-src", "start": "all"})).await;
    assert_eq!(good(before), 0, "it was read as history since");
    assert_eq!(good(applied()), 1, "found with that reader in view");
}

/// The instant is in the bytes of a route as one more mark, so a node of
/// 3.0.0-rc.1 reads them; a route without one has the bytes it had.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn the_instant_travels_as_a_mark() {
    let (facade, _dir) = open("held-bytes").await;
    set(&facade, "hb-src", json!({"dedupWindowSeconds": 0})).await;
    say(&facade, "hb-src", 0..2).await;
    half_read(&facade, "hb-src", "hb-rd", 1).await;
    let cfg = config(&facade, "hb-rd").await;
    let route = cfg.route().expect("a reader").clone();
    assert!(route.history_us > 0 && route.marks.len() == 1, "{route:?}");
    let bytes = |route: RouteCfg| {
        let mut cfg = cfg.clone();
        cfg.route = Some(Box::new(route));
        crate::rsm::store::rows::queue_encode(&cfg)
    };
    let mut as_marks = route.clone();
    as_marks.marks.push((u64::MAX, route.history_us as u64));
    as_marks.history_us = 0;
    assert_eq!(bytes(route.clone()), bytes(as_marks));
    let back = crate::rsm::store::rows::queue_decode(&bytes(route.clone())).expect("a row");
    assert_eq!(back.route(), Some(&route));
    let sent = Effect::QueueUpsert {
        tenant: TENANT.to_string(),
        queue: "hb-rd".to_string(),
        cfg: back,
    };
    assert_eq!(sent.version(), crate::rsm::effect::VERSION_8);
}
