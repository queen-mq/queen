//! A timer's payload is one JSON document, as a pushed message's is: a pop
//! writes it into its answer as it is stored. A schedule with other bytes is
//! refused, and what a node of an older release took is delivered as a JSON
//! string. (In a step across namespaces: `moving/timer_payload.rs`.)
//!
//! Until 2026-12-23 nothing looked at the payload. Once a timer with other
//! bytes had fired, the answer of the pop that took its message was not JSON,
//! and the consumer could not read the messages beside it either.

use super::super::retry::until_answered;
use super::moved::wall_us;
use super::switch::{PATIENCE, Q, TOMORROW};
use super::*;
use crate::encryption::Encryption;
use crate::frames::{check_headers, pack_frames, unpack_frames_ref, zstd_compress, FrameIn};
use crate::rsm::facade::TxnReq;
use crate::rsm::planner::timers::PAYLOAD_NOT_JSON;
use crate::rsm::qlog::set::QLogReader;

/// Bytes that are not one JSON document: a text, a blank, two documents, half
/// of one, and no text at all.
const NOT_JSON: [&[u8]; 5] = [b"hi", b" ", b"{} {}", b"{\"a\":", &[0xff, 0x00, 0x80]];

/// A schedule of timer `key` with these bytes as its payload.
fn with_bytes(key: &str, delay_ms: i64, payload: &[u8]) -> Value {
    let mut op = sched_op(Q, key, delay_ms, &format!("tx-{key}"), "");
    op["payload"] = json!(base64::engine::general_purpose::STANDARD.encode(payload));
    op
}

/// What the node answers to a call with these timer `ops`.
async fn sends(f: &RaftFacade, ops: &[Value]) -> Result<Vec<Value>, RsmError> {
    let req = TimersReq {
        ops: ops.to_vec(),
        producer_sub: None,
    };
    let out = until_answered(ctx(), |cx| f.timers_apply(cx, req.clone())).await;
    out.map(|out| out.results)
}

/// The code and the text with which the node refuses such a call.
async fn refused(f: &RaftFacade, ops: &[Value]) -> (String, String) {
    match sends(f, ops).await {
        Err(RsmError::Rejected { code, message }) => (code, message),
        other => panic!("{ops:?}: {other:?}"),
    }
}

/// The first `n` messages of the queue, as a consumer gets them: each answer
/// has to be JSON.
async fn popped(f: &RaftFacade, n: usize) -> Vec<Value> {
    let end = Instant::now() + PATIENCE;
    let mut got = pop_all(f, Q).await;
    while got.len() < n {
        assert!(Instant::now() < end, "{} of {n} came", got.len());
        tokio::time::sleep(Duration::from_millis(10)).await;
        got.extend(pop_all(f, Q).await);
    }
    got
}

/// A schedule whose payload is not JSON is refused, with a code of its own, in
/// a call and in a transaction, and nothing that came with it is written.
/// Before, both took it.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_payload_that_is_not_json_is_refused() {
    let dir = scratch("payload-refused");
    let f = RaftFacade::open_with(&build_ctx(&dir), fast_cfg()).expect("open");
    for payload in NOT_JSON {
        let ops = [
            sched_op(Q, "good", TOMORROW, "tx-good", "{}"),
            with_bytes("bad", TOMORROW, payload),
        ];
        let (code, message) = refused(&f, &ops).await;
        assert_eq!(code, PAYLOAD_NOT_JSON, "{payload:?}: {message}");
        assert!(message.contains("timer `bad`"), "{message}");

        let bundle = json!({
            "kv": [{"op": "put", "ns": "notes", "key": "n", "value": 1, "forever": true}],
            "timers": ops,
        });
        let raw = bundle.to_string().into_bytes();
        let req = TxnReq { raw };
        let out = until_answered(ctx(), |cx| f.transaction(cx, req.clone())).await;
        let out = out.expect("an answer");
        assert_eq!((out.status, out.committed), (400, false), "{}", out.body);
        let body: Value = serde_json::from_str(&out.body).expect("a JSON answer");
        assert_eq!(body["reason"], PAYLOAD_NOT_JSON, "{payload:?}: {body}");
    }
    let written = f.with_store_for_test(|r| {
        let timer = r.timer("default", Q, "good")?.is_some();
        Ok(timer || r.kv("default", "notes", "n")?.is_some())
    });
    assert!(!written, "a part of what was refused");

    f.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// Every JSON document is taken and delivered as it was sent, and an empty
/// payload as `null`. This held before too. Of a compressed payload the
/// document inside counts, and one that is not JSON is refused there as well.
/// Before, it was taken.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_payload_that_is_json_is_delivered_as_it_was_sent() {
    let dir = scratch("payload-json");
    let f = RaftFacade::open_with(&build_ctx(&dir), fast_cfg()).expect("open");
    let compressed = |plain: &[u8]| {
        let mut op = with_bytes("compressed", -1_000, &zstd_compress(plain, 3));
        op["payloadZstd"] = json!(true);
        op
    };
    let (code, message) = refused(&f, &[compressed(b"hi")]).await;
    assert_eq!(code, PAYLOAD_NOT_JSON, "{message}");

    let ops = [
        with_bytes("text", -5_000, b"\"hi\""),
        with_bytes("spaces", -4_000, b" [1, 2] "),
        with_bytes("null", -3_000, b"null"),
        with_bytes("empty", -2_000, b""),
        compressed(b"{\"n\":1}"),
    ];
    let said = sends(&f, &ops).await.expect("taken");
    assert!(said.iter().all(|v| v["ok"] == true), "{said:?}");
    let got = popped(&f, ops.len()).await;
    let data: Vec<Value> = got.iter().map(|m| m["data"].clone()).collect();
    let sent = [
        json!("hi"),
        json!([1, 2]),
        Value::Null,
        Value::Null,
        json!({"n": 1}),
    ];
    assert_eq!(data, sent);

    f.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A timer that is due since `late_ms`, as a node of an older release stored
/// it: with whatever bytes its client sent.
fn taken_before(late_ms: i64, txn: &str, payload: &[u8], encrypted: bool) -> Effect {
    let headers = check_headers(&json!({"kind": "note"})).expect("headers");
    let frame = pack_frames(&[FrameIn {
        message_id: [7; 16],
        txn,
        trace_id: None,
        producer_sub: Some("svc"),
        payload,
        encrypted,
        headers: Some(headers.as_slice()),
        link: None,
    }]);
    let timer = TimerRow {
        frame,
        encrypted,
        ..row(wall_us() - late_ms * 1_000, txn)
    };
    Effect::TimerUpsert {
        tenant: "default".into(),
        queue: Q.into(),
        key: txn.into(),
        row: timer,
    }
}

/// What an older release stored is delivered as a JSON string of its text, with
/// all else that the message had, and one that is encrypted at rest stays so.
/// Before, the answer that held such a message was not JSON: the consumer lost
/// the messages beside it as well.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_payload_that_an_older_release_took_is_delivered_as_a_string() {
    let dir = scratch("payload-stored");
    let key = Encryption::for_test([7; 32]);
    let mut cfg = fast_cfg();
    cfg.plan.encryption = key.clone();
    let f = RaftFacade::open_with(&build_ctx(&dir), cfg).expect("open");
    let secret = key.encrypt(b"\xffhush").expect("a key");
    let timers = vec![
        taken_before(4_000, "tx-0", b"{\"n\":0}", false),
        taken_before(3_000, "tx-1", b"\"hi\" \xff", false),
        taken_before(2_000, "tx-2", &secret, true),
        taken_before(1_000, "tx-3", b"{\"n\":3}", false),
    ];
    let stored = f.submit_effects_for_test(&ctx(), timers).await;
    stored.expect("four timers");

    let got = popped(&f, 4).await;
    let data = [
        json!({"n": 0}),
        json!("\"hi\" \u{fffd}"),
        json!("\u{fffd}hush"),
        json!({"n": 3}),
    ];
    assert_eq!(got.len(), data.len(), "{got:?}");
    for (i, (message, data)) in got.iter().zip(&data).enumerate() {
        assert_eq!(&message["data"], data, "{message}");
        assert_eq!(message["transactionId"], format!("tx-{i}"), "{message}");
        assert_eq!(message["producerSub"], "svc", "{message}");
        assert_eq!(message["headers"], json!({"kind": "note"}), "{message}");
    }

    let pid = f.with_store_for_test(|r| r.pid_of("default", Q, "Default"));
    let log = f.engine_for_test().log_reader().expect("a queue log");
    let queue = QLogReader::queue_id_of("default", Q);
    let record = log.read_owned(queue, pid.expect("a partition"), 2);
    let record = record.expect("a read").expect("a message");
    let frames = unpack_frames_ref(&record.payload).expect("frames");
    let hush = &frames[(2 - record.base_offset) as usize];
    assert!(hush.encrypted, "stored in clear");
    let open = key.decrypt_payload_bytes(hush.payload).expect("opened");
    assert_eq!(open, data[2].to_string().into_bytes());

    f.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A timer that could not fire is filed as its message would have been
/// stored: encrypted when its queue encrypts, also one scheduled before it
/// did. Until 2026-12-30 that one was filed in clear.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_dead_timer_of_an_encrypted_queue_is_filed_encrypted() {
    let dir = scratch("payload-dead");
    let key = Encryption::for_test([7; 32]);
    let mut cfg = fast_cfg();
    cfg.plan.encryption = key.clone();
    cfg.timer_fire.fail_queue = Some(Q.into());
    cfg.timer_fire.max_attempts = 1;
    let mut f = RaftFacade::open_with(&build_ctx(&dir), cfg).expect("open");
    f.set_encryption_for_test(key.clone());
    const SOON: i64 = 1_500;
    let early = sched_op(Q, "early", SOON, "tx-early", r#"{"card":1}"#);
    let said = sends(&f, &[early]).await.expect("taken");
    assert_eq!(said[0]["ok"], true, "{said:?}");
    let req = crate::rsm::facade::ApiReq {
        method: "POST".into(),
        path: "/api/v1/configure".into(),
        query: None,
        body: json!({"queue":Q,"options":{"encryptionEnabled":true}})
            .to_string()
            .into_bytes(),
    };
    let out = f.api(ctx(), req).await.expect("configured");
    assert!(out.status < 300, "{}", out.body);
    let late = sched_op(Q, "late", 0, "tx-late", r#"{"card":2}"#);
    let said = sends(&f, &[late]).await.expect("taken");
    assert_eq!(said[0]["ok"], true, "{said:?}");

    let end = Instant::now() + PATIENCE;
    let mut dead = f.dlq_rows();
    while dead.len() < 2 {
        assert!(Instant::now() < end, "filed: {dead:?}");
        tokio::time::sleep(Duration::from_millis(10)).await;
        dead = f.dlq_rows();
    }
    for (txn, clear) in [("tx-early", r#"{"card":1}"#), ("tx-late", r#"{"card":2}"#)] {
        let row = dead.iter().find(|r| r.txn == txn).expect(txn);
        let open = key.decrypt_payload_bytes(&row.payload);
        assert_eq!(open.as_deref(), Some(clear.as_bytes()), "{row:?}");
    }

    f.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}
