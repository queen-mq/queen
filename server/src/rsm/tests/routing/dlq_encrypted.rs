//! A dead letter is stored as its message is: encrypted when the message is,
//! or when its queue encrypts by the time it fails. The list and the replay
//! open it. (A timer's dead letter: `timers::payload`.)
//!
//! Until 2026-12-30 the node that took the ack decrypted the message before
//! the dead letter was filed. Its text went in clear into the raft log and the
//! dead-letter table of every node, for a queue configured to encrypt at rest.

use super::*;
use crate::encryption::Encryption;

/// What must not be found on a disk, and what is in clear on purpose, by which
/// a search of the same files is known to find something.
const SECRET: &str = "4111-1111-1111-1111";
const PUBLIC: &str = "5500-0000-0000-0004";

fn key() -> std::sync::Arc<Encryption> {
    Encryption::for_test([7; 32])
}

async fn keyed(tag: &str) -> (RaftFacade, PathBuf) {
    let (mut facade, dir) = open(tag).await;
    facade.set_encryption_for_test(key());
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

/// It is encrypted, and holds this card.
fn assert_sealed(payload: &[u8], card: &str) {
    let text = String::from_utf8_lossy(payload);
    assert!(!text.contains(card), "in clear: {text}");
    let open = key().decrypt_payload_bytes(payload).expect("an envelope");
    assert_eq!(open, json!({"card":card}).to_string().into_bytes());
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
    let clear = json!({"card":PUBLIC}).to_string().into_bytes();
    assert_eq!(stored(&facade, "p1").await, clear, "its queue is in clear");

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
    facade.set_encryption_for_test(std::sync::Arc::new(Encryption::disabled_for_test()));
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
    let (status, out) = api(
        &facade,
        "DELETE",
        "/api/v1/dlq",
        Some("queue=cards"),
        Value::Null,
    )
    .await;
    assert_eq!(status, 200, "{out}");

    // The filtered group and the reading queue hold links, and are no queues
    // that encrypt themselves.
    for (queue, group) in [("cards", "filters"), ("vip", "billing")] {
        let options = if group == "filters" {
            filter()
        } else {
            group_options(None, "all")
        };
        let mut m = Vec::new();
        for _ in 0..200 {
            m = messages(
                &pop(&facade, queue, Some(group), options.clone())
                    .await
                    .expect("pop"),
            );
            if !m.is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(m.len(), 1, "{group} on {queue}: {m:?}");
        assert_eq!(m[0]["data"]["card"], SECRET, "{m:?}");
        fail(&facade, group, &m[0]).await;
        assert_sealed(&stored(&facade, "early").await, SECRET);
        let query = format!("queue={queue}");
        let (status, out) = api(&facade, "DELETE", "/api/v1/dlq", Some(&query), Value::Null).await;
        assert_eq!(status, 200, "{out}");
        for _ in 0..400 {
            if facade.dlq_rows().is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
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

async fn fail(facade: &RaftFacade, group: &str, m: &Value) {
    let raw = json!({"acknowledgments":[{"transactionId":m["transactionId"],
        "partitionId":m["partitionId"],"leaseId":m["leaseId"],
        "status":"dlq","error":"poison"}],"consumerGroup":group});
    let req = AckReq {
        queue: None,
        group: group.into(),
        raw: raw.to_string().into_bytes(),
    };
    let out = facade.ack(ctx(), req).await.expect("ack");
    assert_eq!(parse(&out.body)[0]["dlq"], true, "{}", out.body);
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

    facade.set_encryption_for_test(std::sync::Arc::new(Encryption::disabled_for_test()));
    let dead = listed_dead(&facade, "cards", "c1").await;
    assert!(dead["data"]["authTag"].is_string(), "{dead}");
    let path = format!("/api/v1/dlq/{}/replay", dead["id"].as_str().expect("id"));
    let (status, out) = api(&facade, "POST", &path, None, Value::Null).await;
    assert_eq!(status, 200, "{out}");

    facade.set_encryption_for_test(key());
    let got = drain(&facade, "cards").await;
    let txn = format!("dlq:{}", dead["id"].as_str().expect("id"));
    let again = got.iter().find(|m| m["transactionId"] == txn);
    let again = again.unwrap_or_else(|| panic!("not sent again: {got:?}"));
    assert_eq!(again["data"]["card"], SECRET, "{again}");

    facade.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}
