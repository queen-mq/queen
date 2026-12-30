//! A dead letter is kept as its queue keeps its messages: encrypted when the
//! message is, or when the queue encrypts by the time it fails. The node that
//! takes the ack sends the message's stored bytes, and the leader encrypts what
//! comes in clear. The list and the replay open it. (A timer's dead letter:
//! `timers::payload`. An ack taken by a node that is behind:
//! `read_own_writes::changes::leader`. On each planning thread:
//! `keep_overlay`.)
//!
//! Until 2026-12-30 the node that took the ack decrypted the message before
//! the dead letter was filed. Its text went in clear into the raft log and the
//! dead-letter table of every node, for a queue configured to encrypt at rest.

use super::*;
use crate::config::DEFAULT_TENANT;
use crate::encryption::Encryption;
use crate::rsm::batcher::BatcherConfig;
use crate::rsm::effect::Effect;
use crate::rsm::store::TypedReads;

/// What must not be found on a disk, and what is in clear on purpose, by which
/// a search of the same files is known to find something.
const SECRET: &str = "4111-1111-1111-1111";
const PUBLIC: &str = "5500-0000-0000-0004";

fn key() -> std::sync::Arc<Encryption> {
    Encryption::for_test([7; 32])
}

/// No `QUEEN_ENCRYPTION_KEY`.
fn no_key() -> std::sync::Arc<Encryption> {
    std::sync::Arc::new(Encryption::disabled_for_test())
}

/// A node with the key, as a broker has it: where it takes and answers
/// requests, and in its planner.
async fn keyed(tag: &str) -> (RaftFacade, PathBuf) {
    let dir = scratch(tag);
    let mut cfg = BatcherConfig {
        maintenance_every_ms: 0,
        ..BatcherConfig::from_env()
    };
    cfg.plan.encryption = key();
    let facade = RaftFacade::open_with(&build_ctx(&dir), cfg).expect("open facade");
    reads_version_8(&facade).await;
    (facade, dir)
}

async fn encrypts(facade: &RaftFacade, queue: &str, on: bool) {
    let body = json!({"queue":queue,"options":{"encryptionEnabled":on,"retryLimit":0}});
    let (status, out) = configure(facade, body).await;
    assert!(status < 300, "{out}");
}

async fn pay(facade: &RaftFacade, queue: &str, txn: &str, card: &str) {
    let item = json!({"queue":queue,"partition":"p","transactionId":txn,
        "payload":{"card":card},"headers":{"k":"v"}});
    let out = push(facade, json!([item])).await;
    assert_eq!(out[0]["status"], "queued", "{out}");
}

/// The payload of the one dead letter with this transaction id, as stored.
async fn stored(facade: &RaftFacade, txn: &str) -> Vec<u8> {
    for _ in 0..400 {
        let mut rows = facade.dlq_rows();
        rows.retain(|r| r.txn == txn);
        if let Some(row) = rows.pop() {
            assert!(rows.is_empty(), "{txn} is filed twice");
            return row.payload;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    panic!("no dead letter of {txn}");
}

/// The payload that [`pay`] sends for this card.
fn text(card: &str) -> Vec<u8> {
    json!({ "card": card }).to_string().into_bytes()
}

/// It is encrypted, once, and holds this card.
fn assert_sealed(payload: &[u8], card: &str) {
    let shown = String::from_utf8_lossy(payload);
    assert!(!shown.contains(card), "in clear: {shown}");
    let open = key().decrypt_payload_bytes(payload).expect("an envelope");
    assert_eq!(open, text(card), "{}", String::from_utf8_lossy(&open));
}

/// The dead letter with this transaction id, as the list shows it.
async fn listed_dead(facade: &RaftFacade, queue: &str, txn: &str) -> Value {
    let query = format!("queue={queue}");
    let (status, d) = api(facade, "GET", "/api/v1/dlq", Some(&query), Value::Null).await;
    assert_eq!(status, 200, "{d}");
    let row = messages(&d).into_iter().find(|m| m["transactionId"] == txn);
    row.unwrap_or_else(|| panic!("{txn} is not listed: {d}"))
}

/// Sends a dead letter again, into `to`; the message, as its consumer gets it.
async fn replayed(facade: &RaftFacade, dead: &Value, to: &str) -> Value {
    let path = format!("/api/v1/dlq/{}/replay", dead["id"].as_str().expect("id"));
    let (status, out) = api(facade, "POST", &path, None, json!({"queue":to})).await;
    assert_eq!(status, 200, "{out}");
    let mut got = drain(facade, to).await;
    let txn = format!("dlq:{}", dead["id"].as_str().expect("id"));
    got.retain(|m| m["transactionId"] == txn);
    assert_eq!(got.len(), 1, "{got:?}");
    got.remove(0)
}

/// How many files under `dir` hold `text`.
fn files_with(dir: &Path, text: &str) -> usize {
    let mut n = 0;
    for entry in std::fs::read_dir(dir).expect("a folder") {
        let path = entry.expect("an entry").path();
        if path.is_dir() {
            n += files_with(&path, text);
        } else if let Ok(bytes) = std::fs::read(&path) {
            n += usize::from(bytes.windows(text.len()).any(|w| w == text.as_bytes()));
        }
    }
    n
}

/// Neither the dead-letter table nor any file of the node has the text of an
/// encrypted queue's dead letter. The list has it, and so does its consumer
/// after a replay, into a queue that encrypts and into one that does not.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn an_encrypted_queues_dead_letter_is_never_on_disk_in_clear() {
    let (facade, dir) = keyed("dlqsecret").await;
    encrypts(&facade, "cards", true).await;
    encrypts(&facade, "plain", false).await;
    pay(&facade, "cards", "c1", SECRET).await;
    pay(&facade, "plain", "p1", PUBLIC).await;
    give_up(&facade, "cards", "billing").await;
    give_up(&facade, "plain", "billing").await;

    assert_sealed(&stored(&facade, "c1").await, SECRET);
    let clear = stored(&facade, "p1").await;
    assert_eq!(clear, text(PUBLIC), "its queue is in clear");

    let dead = listed_dead(&facade, "cards", "c1").await;
    assert_eq!(dead["data"]["card"], SECRET, "{dead}");
    assert_eq!(dead["headers"], json!({"k":"v"}), "{dead}");
    let again = replayed(&facade, &dead, "cards").await;
    assert_eq!(again["data"]["card"], SECRET, "{again}");
    assert_eq!(again["headers"], json!({"k":"v"}), "{again}");

    facade.shutdown().await;
    assert!(
        files_with(&dir, PUBLIC) > 0,
        "the search finds a clear text"
    );
    assert_eq!(files_with(&dir, SECRET), 0, "in clear on disk");
    let _ = std::fs::remove_dir_all(&dir);
}

/// A dead letter sent into a queue that does not encrypt is stored there as
/// that queue stores its messages.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn an_encrypted_dead_letter_is_opened_for_a_queue_in_clear() {
    let (mut facade, dir) = keyed("dlqtoclear").await;
    encrypts(&facade, "cards", true).await;
    pay(&facade, "cards", "c1", SECRET).await;
    give_up(&facade, "cards", "billing").await;
    stored(&facade, "c1").await;
    let dead = listed_dead(&facade, "cards", "c1").await;
    // Read by a node without the key: what the queue holds, not what the
    // broker opens on the way out.
    let path = format!("/api/v1/dlq/{}/replay", dead["id"].as_str().expect("id"));
    let (status, out) = api(&facade, "POST", &path, None, json!({"queue":"plain"})).await;
    assert_eq!(status, 200, "{out}");
    facade.set_encryption_for_test(no_key());
    let got = drain(&facade, "plain").await;
    assert_eq!(got.len(), 1, "{got:?}");
    assert_eq!(got[0]["data"]["card"], SECRET, "{got:?}");

    facade.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// The queue decides by what it is when the message fails: one pushed in clear
/// is filed encrypted once its queue encrypts, also for a group that filters
/// it and through a queue that reads it. One pushed encrypted stays so after
/// the queue stopped.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_dead_letter_follows_its_message_and_its_queue() {
    let (facade, dir) = keyed("dlqswitched").await;
    encrypts(&facade, "cards", false).await;
    let (status, out) = configure(
        &facade,
        json!({"queue":"vip","options":{"from":"cards","where":"headers.k = 'v'","retryLimit":0}}),
    )
    .await;
    assert!(status < 300, "{out}");
    let filter = || group_options(Some("headers.k = 'v'"), "all");
    pop(&facade, "cards", Some("filters"), filter())
        .await
        .expect("register");
    pay(&facade, "cards", "early", SECRET).await;
    encrypts(&facade, "cards", true).await;
    give_up(&facade, "cards", "billing").await;
    assert_sealed(&stored(&facade, "early").await, SECRET);
    purge(&facade, "cards").await;

    // The filtered group and the reading queue hold links, and are no queues
    // that encrypt themselves.
    for (queue, group, options) in [
        ("cards", "filters", filter()),
        ("vip", "billing", group_options(None, "all")),
    ] {
        let m = next(&facade, queue, group, options).await;
        assert_eq!(m["data"]["card"], SECRET, "{m:?}");
        fail(&facade, group, &m).await;
        assert_sealed(&stored(&facade, "early").await, SECRET);
        purge(&facade, queue).await;
    }

    pay(&facade, "cards", "late", SECRET).await;
    encrypts(&facade, "cards", false).await;
    let got = messages(
        &pop(
            &facade,
            "cards",
            Some("billing"),
            group_options(None, "all"),
        )
        .await
        .expect("pop"),
    );
    let late = got
        .iter()
        .find(|m| m["transactionId"] == "late")
        .expect("late");
    fail(&facade, "billing", late).await;
    assert_sealed(&stored(&facade, "late").await, SECRET);
    let dead = listed_dead(&facade, "cards", "late").await;
    assert_eq!(dead["data"]["card"], SECRET, "{dead}");

    facade.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// The one message that `queue` has for `group`, once it is there.
async fn next(facade: &RaftFacade, queue: &str, group: &str, options: PopOptions) -> Value {
    for _ in 0..200 {
        let popped = pop(facade, queue, Some(group), options.clone()).await;
        let mut m = messages(&popped.expect("pop"));
        if let Some(message) = m.pop() {
            assert!(m.is_empty(), "{group} on {queue}: {m:?}");
            return message;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("{group} gets nothing of {queue}");
}

/// Deletes the dead letters of `queue`, and waits until this node has none.
async fn purge(facade: &RaftFacade, queue: &str) {
    let query = format!("queue={queue}");
    let (status, out) = api(facade, "DELETE", "/api/v1/dlq", Some(&query), Value::Null).await;
    assert_eq!(status, 200, "{out}");
    for _ in 0..400 {
        if facade.dlq_rows().is_empty() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    panic!("a dead letter of {queue} is left");
}

/// The ack with which `group` gives message `m` up.
fn gives_up(group: &str, m: &Value, status: &str) -> Value {
    json!({"type":"ack","consumerGroup":group,"transactionId":m["transactionId"],
        "partitionId":m["partitionId"],"leaseId":m["leaseId"],
        "status":status,"error":"poison"})
}

async fn fail(facade: &RaftFacade, group: &str, m: &Value) {
    fail_as(facade, group, m, "dlq").await;
}

async fn fail_as(facade: &RaftFacade, group: &str, m: &Value, status: &str) {
    let raw = json!({"acknowledgments":[gives_up(group, m, status)],"consumerGroup":group});
    let req = AckReq {
        queue: None,
        group: group.into(),
        raw: raw.to_string().into_bytes(),
    };
    let out = facade.ack(ctx(), req).await.expect("ack");
    assert_eq!(parse(&out.body)[0]["dlq"], true, "{}", out.body);
}

/// The ways in which the ack of a message that failed comes.
const WAYS: [&str; 4] = ["dlq", "failed", "a step", "a step that pushes"];

/// `billing` gives up the messages of `cards`, one in each of [`WAYS`], which
/// they are named after: each is filed encrypted.
async fn give_up_in_every_way(facade: &RaftFacade) {
    for way in WAYS {
        // A message given up ends its batch: the next pop has what is left.
        let all = group_options(None, "all");
        let left = pop(facade, "cards", Some("billing"), all).await;
        let m = messages(&left.expect("pop")).remove(0);
        assert_eq!(m["transactionId"], way, "{m}");
        if let "dlq" | "failed" = way {
            fail_as(facade, "billing", &m, way).await;
        } else {
            let mut operations = vec![gives_up("billing", &m, "dlq")];
            if way == "a step that pushes" {
                operations.push(json!({"type":"push","items":[{"queue":"next","payload":{}}]}));
            }
            let done = txn(facade, json!({ "operations": operations })).await;
            assert_eq!(done["success"], true, "{way}: {done}");
        }
        assert_sealed(&stored(facade, way).await, SECRET);
    }
}

/// The node that takes the ack sends the message's stored bytes. A leader of an
/// older release, or one without the key, files what it is sent: no text of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn the_node_that_takes_the_ack_sends_no_text() {
    // Its planner, which is the leader's part, has no key.
    let (mut facade, dir) = open("dlqkeyless").await;
    facade.set_encryption_for_test(key());
    encrypts(&facade, "cards", true).await;
    for way in WAYS {
        pay(&facade, "cards", way, SECRET).await;
    }
    give_up_in_every_way(&facade).await;

    facade.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// Messages stored before their queue encrypted, which fail at a node without
/// the key: the leader encrypts what is filed.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_message_stored_in_clear_is_filed_encrypted_in_every_way() {
    let (mut facade, dir) = keyed("dlqways").await;
    facade.set_encryption_for_test(no_key());
    encrypts(&facade, "cards", false).await;
    for way in WAYS {
        pay(&facade, "cards", way, SECRET).await;
    }
    encrypts(&facade, "cards", true).await;
    give_up_in_every_way(&facade).await;

    facade.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A node of an older release sends the text of what it files. The leader
/// encrypts it when its queue encrypts, and leaves the rest of the command as
/// it came: a dead letter encrypted already, one without a body, and those of a
/// queue in clear.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn what_an_older_node_sends_in_clear_is_encrypted_by_the_leader() {
    let (facade, dir) = keyed("dlqolder").await;
    encrypts(&facade, "cards", true).await;
    encrypts(&facade, "plain", false).await;
    pay(&facade, "cards", "a card", PUBLIC).await;
    pay(&facade, "plain", "a card", PUBLIC).await;
    let sealed = key().encrypt(&text(SECRET)).expect("a key");
    let dead = |queue: &str, txn: &str, payload: &[u8]| Effect::DlqInsert {
        dlq_id: crate::util::uuidv7_bytes(),
        tenant: DEFAULT_TENANT.to_string(),
        queue: queue.to_string(),
        pid: facade
            .with_store_for_test(|r| r.pid_of(DEFAULT_TENANT, queue, "p"))
            .expect("its partition"),
        group: "billing".to_string(),
        offset: 0,
        message_id: Some([7; 16]),
        txn: txn.to_string(),
        payload: payload.to_vec(),
        error: "poison".to_string(),
        retry_count: 0,
        failed_at_us: 1,
        headers: Vec::new(),
    };
    let command = vec![
        dead("plain", "in-clear", &text(PUBLIC)),
        dead("cards", "text", &text(SECRET)),
        dead("cards", "encrypted", &sealed),
        dead("cards", "no-body", b""),
        dead("plain", "in-clear-too", &text(PUBLIC)),
        dead("cards", "text-too", &text(SECRET)),
    ];
    let sent = facade.submit_effects_for_test(&ctx(), command).await;
    sent.expect("filed");
    for txn in ["text", "text-too"] {
        assert_sealed(&stored(&facade, txn).await, SECRET);
    }
    assert_eq!(stored(&facade, "encrypted").await, sealed);
    assert_eq!(stored(&facade, "no-body").await, b"");
    for txn in ["in-clear", "in-clear-too"] {
        assert_eq!(stored(&facade, txn).await, text(PUBLIC), "{txn}");
    }

    facade.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A queue that reads a queue that reads `cards`, and a filtered group of the
/// first of them: what they file is as secret as the message their links lead
/// to. Their own sources are queues in clear.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_reader_of_a_reader_files_as_the_first_source_says() {
    let (facade, dir) = keyed("dlqchain").await;
    encrypts(&facade, "cards", false).await;
    for (queue, from) in [("paid", "cards"), ("big", "paid")] {
        let options = json!({"from":from,"retryLimit":0});
        let (status, out) = configure(&facade, json!({"queue":queue,"options":options})).await;
        assert!(status < 300, "{out}");
    }
    let filter = || group_options(Some("headers.k = 'v'"), "all");
    pop(&facade, "paid", Some("filters"), filter())
        .await
        .expect("register");
    pay(&facade, "cards", "early", SECRET).await;
    encrypts(&facade, "cards", true).await;
    for (queue, group, options) in [
        ("big", "billing", group_options(None, "all")),
        ("paid", "filters", filter()),
    ] {
        let m = next(&facade, queue, group, options).await;
        fail(&facade, group, &m).await;
        assert_sealed(&stored(&facade, "early").await, SECRET);
        purge(&facade, queue).await;
    }

    facade.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// No node has the key: the queue keeps its messages in clear although it is
/// set to encrypt, and its dead letters too, as before. Once there is a key the
/// list still shows such a dead letter, as it does those that a node filed
/// until 2026-12-30, and a replay stores its message encrypted.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn without_a_key_a_dead_letter_is_filed_as_its_message_is_stored() {
    let (mut facade, dir) = open("dlqnokeyatall").await;
    facade.set_encryption_for_test(no_key());
    encrypts(&facade, "cards", true).await;
    pay(&facade, "cards", "c1", SECRET).await;
    give_up(&facade, "cards", "billing").await;
    assert_eq!(stored(&facade, "c1").await, text(SECRET));

    facade.set_encryption_for_test(key());
    let dead = listed_dead(&facade, "cards", "c1").await;
    assert_eq!(dead["data"]["card"], SECRET, "{dead}");
    let path = format!("/api/v1/dlq/{}/replay", dead["id"].as_str().expect("id"));
    let (status, out) = api(&facade, "POST", &path, None, Value::Null).await;
    assert_eq!(status, 200, "{out}");
    facade.set_encryption_for_test(no_key());
    let got = drain(&facade, "cards").await;
    assert_eq!(got[0]["data"]["card"], SECRET, "stored in clear: {got:?}");
    assert_sealed(got[1]["data"].to_string().as_bytes(), SECRET);

    facade.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// Past the dead-letter budget an encrypted queue's dead letter is filed with
/// no body, as any queue's: there is nothing to encrypt, and a replay of it is
/// refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_dead_letter_without_its_body_stays_without_one() {
    let (facade, dir) = keyed("dlqnobody").await;
    facade.engine_for_test().dlq_budget.set_max_for_test(2_000);
    encrypts(&facade, "cards", true).await;
    pay(&facade, "cards", "big", &SECRET.repeat(200)).await;
    give_up(&facade, "cards", "billing").await;
    assert_eq!(stored(&facade, "big").await, b"");
    let dead = listed_dead(&facade, "cards", "big").await;
    assert_eq!(dead["data"], Value::Null, "{dead}");
    let path = format!("/api/v1/dlq/{}/replay", dead["id"].as_str().expect("id"));
    let (status, out) = api(&facade, "POST", &path, None, Value::Null).await;
    assert_eq!((status, &out["code"]), (409, &json!("no_body")), "{out}");

    facade.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A node without the key shows what is stored, and sends a dead letter again
/// as it is, still marked encrypted: the consumer of a node with the key gets
/// the message, not its envelope.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_replay_through_a_node_without_the_key_keeps_the_message() {
    let (mut facade, dir) = keyed("dlqnokey").await;
    encrypts(&facade, "cards", true).await;
    pay(&facade, "cards", "c1", SECRET).await;
    give_up(&facade, "cards", "billing").await;
    stored(&facade, "c1").await;

    facade.set_encryption_for_test(no_key());
    let dead = listed_dead(&facade, "cards", "c1").await;
    assert!(dead["data"]["authTag"].is_string(), "{dead}");
    let path = format!("/api/v1/dlq/{}/replay", dead["id"].as_str().expect("id"));
    let (status, out) = api(&facade, "POST", &path, None, Value::Null).await;
    assert_eq!(status, 200, "{out}");
    let (status, out) = api(&facade, "POST", &path, None, Value::Null).await;
    assert_eq!(status, 404, "it was sent again: {out}");

    facade.set_encryption_for_test(key());
    let got = drain(&facade, "cards").await;
    let txn = format!("dlq:{}", dead["id"].as_str().expect("id"));
    let again = got.iter().find(|m| m["transactionId"] == txn);
    let again = again.unwrap_or_else(|| panic!("not sent again: {got:?}"));
    assert_eq!(again["data"]["card"], SECRET, "{again}");

    facade.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// The list says of each dead letter whether it is stored encrypted, as it does
/// of a message: a node with the key shows its text.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn the_list_says_which_dead_letters_are_stored_encrypted() {
    let (mut facade, dir) = keyed("dlqflag").await;
    encrypts(&facade, "cards", true).await;
    encrypts(&facade, "plain", false).await;
    pay(&facade, "cards", "c1", SECRET).await;
    pay(&facade, "plain", "p1", PUBLIC).await;
    give_up(&facade, "cards", "billing").await;
    give_up(&facade, "plain", "billing").await;
    for (key, opens) in [(key(), true), (no_key(), false)] {
        facade.set_encryption_for_test(key);
        let dead = listed_dead(&facade, "cards", "c1").await;
        assert_eq!(dead["isEncrypted"], true, "{dead}");
        assert_eq!(dead["data"]["card"] == SECRET, opens, "{dead}");
        let dead = listed_dead(&facade, "plain", "p1").await;
        assert_eq!(dead["isEncrypted"], false, "{dead}");
        assert_eq!(dead["data"]["card"], PUBLIC, "{dead}");
    }

    facade.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

mod planned {
    //! What a leader makes of a command, where no answer of a node shows it.

    use super::super::super::planner_harness::{
        cursor_row, effects, item, push_cfg, qcfg, rid, txn, Cell, Cmd, TENANT,
    };
    use super::*;
    use base64::engine::general_purpose::STANDARD as B64;
    use base64::Engine as _;

    use crate::namespaces::{cross_prep_key, CROSS_KV_NS};
    use crate::rsm::effect::{Pid, QueueConfig, VERSION_10};
    use crate::rsm::planner::catalog::{CatalogCommand, CatalogOp};
    use crate::rsm::planner::cross::Consumption;
    use crate::rsm::planner::keycheck::planned_bytes;
    use crate::rsm::planner::timers::{parse_timer_ops, TimerFireConfig, TimersCommand};
    use crate::rsm::planner::{Plan, PlanConfig, PushCommand};
    use crate::rsm::store::Store;

    const STEP: &str = "01a29300-0000-7000-8000-000000000001";

    /// Queue `cards`, which encrypts, with a message; its partition.
    fn cards(tag: &str) -> (Cell, Pid) {
        let mut c = Cell::new(tag);
        let version = u32::from(VERSION_10);
        c.run(&[effects(1, vec![Effect::ClusterVersionSet { version }])]);
        let cfg = QueueConfig {
            encryption_enabled: true,
            ..qcfg()
        };
        c.run(&[push_cfg(2, "cards", "p", &["c1"], cfg)]);
        let pid = c.pid_of("cards", "p").expect("a partition");
        (c, pid)
    }

    /// What the engine makes of the ack that gives that message up.
    fn dead(pid: Pid, payload: Vec<u8>) -> Vec<Effect> {
        let group = "billing".to_string();
        let row = cursor_row(0);
        vec![
            Effect::CursorSet {
                pid,
                group: group.clone(),
                row,
            },
            Effect::DlqInsert {
                dlq_id: crate::util::uuidv7_bytes(),
                tenant: TENANT.to_string(),
                queue: "cards".to_string(),
                pid,
                group,
                offset: 0,
                message_id: Some([7; 16]),
                txn: "c1".to_string(),
                payload,
                error: "poison".to_string(),
                retry_count: 0,
                failed_at_us: 1,
                headers: Vec::new(),
            },
        ]
    }

    fn payload_of(effects: &[Effect]) -> &[u8] {
        let dead = effects.iter().find_map(|e| match e {
            Effect::DlqInsert { payload, .. } => Some(payload),
            _ => None,
        });
        dead.expect("a dead letter")
    }

    /// The prepare of a step's part here, of an ack that made these rows, and
    /// its finish.
    fn prepare(c: &Cell, id: u64, acked: Vec<Effect>) -> Cmd {
        let mut part = txn(3);
        part.extra_effects = acked;
        let op = CatalogOp::CrossPrepare {
            step: STEP.to_string(),
            body: "{}".to_string(),
            cmd: postcard::to_allocvec(&part).expect("a part"),
            deadline_us: c.now() + 30_000_000,
            groups: vec![0, 1],
            decider: Some(1),
        };
        catalog(id, op)
    }

    fn finish(id: u64) -> Cmd {
        let op = CatalogOp::CrossFinish {
            step: STEP.to_string(),
            commit: true,
            cmd: postcard::to_allocvec(&txn(3)).expect("a part"),
        };
        catalog(id, op)
    }

    fn catalog(id: u64, op: CatalogOp) -> Cmd {
        Cmd::Catalog(CatalogCommand {
            request_id: rid(id),
            tenant: TENANT.to_string(),
            op,
        })
    }

    /// The part of a transaction over two sub-clusters lies in the KV state of
    /// every node from its prepare to its finish, its dead letters with it:
    /// encrypted there too, and once in all. One that a leader without the key
    /// prepared is encrypted by the finish.
    #[test]
    fn a_step_over_two_sub_clusters_keeps_its_dead_letter_encrypted() {
        for (tag, prepared_by) in [("dlq-step", key()), ("dlq-step-keyless", no_key())] {
            let (mut c, pid) = cards(tag);
            let keyless = !prepared_by.is_enabled();
            c.plan_cfg.encryption = prepared_by;
            let plan = c.one(prepare(&c, 4, dead(pid, text(SECRET))));
            assert!(matches!(plan, Ok(Plan::Logged { .. })), "{plan:?}");
            let lies = c.node.store().read(|r| {
                let row = r.kv(TENANT, CROSS_KV_NS, &cross_prep_key(STEP))?;
                Ok(row.expect("the part").value)
            });
            let lies: Value = serde_json::from_slice(&lies.expect("a read")).expect("JSON");
            let rows = lies["consumption"].as_str().expect("its acks' rows");
            let rows = B64.decode(rows).expect("base64");
            let rows: Consumption = postcard::from_bytes(&rows).expect("its acks' rows");
            match keyless {
                true => assert_eq!(payload_of(&rows.effects), text(SECRET)),
                false => assert_sealed(payload_of(&rows.effects), SECRET),
            }

            c.plan_cfg.encryption = key();
            match c.one(finish(5)) {
                Ok(Plan::Logged { effects, .. }) => assert_sealed(payload_of(&effects), SECRET),
                other => panic!("not finished: {other:?}"),
            }
            assert_sealed(&c.dlq_rows()[0].payload, SECRET);
        }
    }

    /// The finish of a step that the other sub-cluster committed is never
    /// refused for its size: dead letters that were prepared in clear are longer
    /// than an entry may be once they are encrypted, and are filed.
    #[test]
    fn a_step_finishes_however_long_its_dead_letters_became() {
        let (mut c, pid) = cards("dlq-step-longer");
        c.plan_cfg.entry_max_bytes = 6_000;
        c.plan_cfg.encryption = no_key();
        let mut acked = dead(pid, text(SECRET));
        acked.extend((1..20).map(|_| dead(pid, text(SECRET)).remove(1)));
        let plan = c.one(prepare(&c, 4, acked));
        assert!(matches!(plan, Ok(Plan::Logged { .. })), "{plan:?}");

        c.plan_cfg.encryption = key();
        match c.one(finish(5)) {
            Ok(Plan::Logged { mut effects, .. }) => {
                effects.retain(|e| matches!(e, Effect::DlqInsert { .. }));
                let size = planned_bytes(&effects);
                assert!(size > c.plan_cfg.entry_max_bytes, "{size}");
            }
            other => panic!("prepared for good: {other:?}"),
        }
        let filed = c.dlq_rows();
        assert_eq!(filed.len(), 20);
        for row in &filed {
            assert_sealed(&row.payload, SECRET);
        }
    }

    /// An encrypted dead letter is a third longer than its text, and an entry
    /// that is too long never reaches the other nodes: a checkpoint and a
    /// transaction are measured with their dead letters as they are logged,
    /// whoever encrypted them, and a step's part as it lies in the KV state. In
    /// clear, which is how a leader without the key files them, the same ones
    /// fit.
    #[test]
    fn what_files_a_dead_letter_is_measured_with_it_encrypted() {
        let pad = text(&"4".repeat(1_500));
        let sealed = key().encrypt(&pad).expect("a key");
        for (payload, key) in [(&pad, key()), (&sealed, key()), (&pad, no_key())] {
            let (mut c, pid) = cards("dlq-too-large");
            let fits = !key.is_enabled();
            c.plan_cfg.encryption = key;
            let part = prepare(&c, 9, dead(pid, payload.clone()));
            let step = |id: u64, pushes: Vec<PushCommand>| {
                let mut step = txn(id);
                step.extra_effects = dead(pid, payload.clone());
                step.pushes = pushes;
                Cmd::Txn(step)
            };
            let push = PushCommand {
                request_id: rid(6),
                tenant: TENANT.to_string(),
                queue: "next".to_string(),
                partition: "p".to_string(),
                items: vec![item("n1")],
                create_cfg: qcfg(),
                links: Default::default(),
            };
            c.plan_cfg.entry_max_bytes = 2_048;
            for cmd in [
                effects(5, dead(pid, payload.clone())),
                step(7, vec![]),
                step(8, vec![push]),
            ] {
                match c.one(cmd) {
                    Ok(Plan::Logged { .. }) if fits => {}
                    Err(refused) if !fits => assert_eq!(refused.code, "too_large", "{refused:?}"),
                    other => panic!("it fits: {fits}, and {other:?}"),
                }
            }
            c.plan_cfg.entry_max_bytes = PlanConfig::default().entry_max_bytes;
            c.plan_cfg.step_part_max_bytes = 2_500;
            match c.one(part) {
                Ok(Plan::Logged { .. }) if fits => {}
                Ok(Plan::Refused(refused)) if !fits => {
                    let why = &refused.message;
                    assert!(why.starts_with("cross_step_too_large"), "{refused:?}");
                }
                other => panic!("it fits: {fits}, and {other:?}"),
            }
            assert_eq!(c.dlq_rows().len(), if fits { 3 } else { 0 });
            assert_eq!(c.pid_of("next", "p").is_some(), fits);
        }
    }

    /// The same for a timer that could not fire: one whose dead letter does not
    /// fit an entry waits, and nothing of it is lost.
    #[test]
    fn a_timer_whose_dead_letter_does_not_fit_an_entry_waits() {
        let (mut c, _) = cards("dlq-timer-too-large");
        let pad = text(&"4".repeat(1_500));
        let op = json!({"op":"schedule","queue":"cards","timerKey":"t","delayMs":1,"txn":"t",
            "payload":B64.encode(&pad)});
        let ops = parse_timer_ops(&[op], None).expect("a timer");
        c.run(&[Cmd::Timers(TimersCommand {
            request_id: rid(3),
            tenant: TENANT.to_string(),
            ops,
        })]);
        let fire = TimerFireConfig {
            max_attempts: 1,
            fail_queue: Some("cards".to_string()),
            ..TimerFireConfig::default()
        };
        c.plan_cfg.encryption = key();
        c.plan_cfg.entry_max_bytes = 2_048;
        c.advance(60_000_000);
        let (_, report, _) = c.run_fire(&[], Some(&fire));
        assert_eq!((report.dead_lettered, report.backed_off), (0, 1));
        let timer = |c: &Cell| c.node.store().read(|r| r.timer(TENANT, "cards", "t"));
        assert!(timer(&c).expect("a read").is_some(), "the timer is lost");

        c.plan_cfg.entry_max_bytes = 4_096;
        c.advance(60_000_000);
        let (_, report, _) = c.run_fire(&[], Some(&fire));
        assert_eq!((report.dead_lettered, report.backed_off), (1, 0));
        assert!(timer(&c).expect("a read").is_none());
        let open = key().decrypt_payload_bytes(&c.dlq_rows()[0].payload);
        assert_eq!(open, Some(pad));
    }
}
